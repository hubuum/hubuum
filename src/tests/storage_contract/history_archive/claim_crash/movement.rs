//! Exercise normal lifecycle claim and publication under a protected runtime.
use super::super::{http, task::process_archive_request};
use super::*;
use hubuum_domain::TaskId;
mod interruption;
pub(super) mod measurement;
mod migration;
pub(super) mod retirement_audit;

#[rstest::rstest]
#[case::manual(false)]
#[case::scheduled(true)]
#[actix_web::test]
async fn lifecycle_worker_publishes_its_assigned_warm_version_before_waiting_for_retirement(
    #[case] scheduled_first: bool,
) {
    let observations = Arc::new(Observations::default());
    let storage = StorageHandle::from_registered_backend_with_observer(
        MemoryStorage::new(),
        observations.clone(),
    );
    let fixture = Fixture::with_storage(storage.clone()).await;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(fixture.root.join("provider"))
        .unwrap();
    assert_worker_publishes(&fixture, storage, scheduled_first, None, &observations).await;
}

/// Exercise the installed native write and replay gates while the real worker
/// still has a verified claim. Each fault rolls back before normal publication.
pub(super) async fn assert_native_worker_publishes(
    fixture: &Fixture,
    runtime: StorageHandle,
    admin: &PostgresPool,
    observations: &Arc<Observations>,
) {
    use diesel_async::SimpleAsyncConnection;
    #[derive(QueryableByName)]
    struct ProbeCoverage {
        #[diesel(sql_type = sql_types::Bool)]
        valid: bool,
    }
    // This database and its independent repository stay paired for the entire
    // crash test. Exercise clean first-lease retirement before injecting failures.
    Box::pin(measurement::assert_unblocked_retirement(
        fixture,
        runtime.clone(),
    ))
    .await;
    Box::pin(interruption::resume_published(
        fixture,
        runtime.clone(),
        admin,
    ))
    .await;
    Box::pin(interruption::cancel_interrupted(fixture, &runtime, admin)).await;
    with_connection(admin, async |c| {
        c.batch_execute(r#"
            CREATE TABLE public.archive_lease_probe(fault text PRIMARY KEY);
            CREATE FUNCTION public.probe_archive_lease() RETURNS trigger
                LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $probe$
            DECLARE manifest jsonb := convert_from(NEW.material,'UTF8')::jsonb;
                task integer := (manifest #>> '{movement,task}')::integer; fault text; replacement uuid;
            BEGIN
                IF task IS NULL THEN RETURN NULL; END IF;
                IF public.hubuum_history_producer_execution(NEW.publication_id,NEW.producer_id,NEW.producer_ownership) IS NOT TRUE THEN
                    RAISE EXCEPTION 'Original archive worker lost its lease before the probe'; END IF;
                FOREACH fault IN ARRAY ARRAY['cancelled','lease_expired','deadline_elapsed','replaced','omitted'] LOOP
                    BEGIN
                        CASE fault
                            WHEN 'cancelled' THEN UPDATE public.tasks SET cancel_requested_at=clock_timestamp() AT TIME ZONE 'UTC' WHERE id=task;
                            WHEN 'lease_expired' THEN UPDATE public.tasks SET lease_expires_at=clock_timestamp() AT TIME ZONE 'UTC' WHERE id=task;
                            WHEN 'deadline_elapsed' THEN UPDATE public.tasks SET execution_deadline_at=clock_timestamp() AT TIME ZONE 'UTC' WHERE id=task;
                            WHEN 'replaced' THEN
                                replacement := gen_random_uuid();
                                UPDATE public.tasks SET lease_token=replacement WHERE id=task;
                                UPDATE hubuum_control.task_execution_claims SET lease_token=replacement WHERE task_id=task;
                            WHEN 'omitted' THEN NULL;
                        END CASE;
                        IF fault<>'omitted' AND public.hubuum_history_producer_execution(NEW.publication_id,NEW.producer_id,NEW.producer_ownership) THEN
                            RAISE EXCEPTION 'Productive replay accepted %',fault; END IF;
                        BEGIN
                            PERFORM hubuum_control.require_live_archive_movement(NEW.capture_id,
                                CASE WHEN fault='omitted' THEN manifest-'movement' ELSE manifest END);
                        EXCEPTION WHEN object_not_in_prerequisite_state THEN
                            RAISE SQLSTATE 'ZP001'; -- revert the injected fault
                        END;
                        RAISE EXCEPTION 'Live archive write accepted %',fault;
                    EXCEPTION WHEN SQLSTATE 'ZP001' THEN NULL;
                    END;
                    INSERT INTO public.archive_lease_probe VALUES (fault);
                END LOOP;
                -- Even after the queue slot is released, the unsettled producer still
                -- owns its version. Roll the simulated terminal task back afterwards.
                BEGIN
                    UPDATE public.tasks SET status='failed',finished_at=clock_timestamp() AT TIME ZONE 'UTC',
                        lease_token=NULL,lease_expires_at=NULL WHERE id=task;
                    BEGIN
                        INSERT INTO public.tasks(kind,status,request_payload,discovery_metadata)
                            SELECT kind,'queued',request_payload,discovery_metadata FROM public.tasks WHERE id=task;
                    EXCEPTION WHEN object_not_in_prerequisite_state THEN
                        IF SQLERRM <> 'hubuum_archive_movement_pending' THEN RAISE; END IF;
                        RAISE SQLSTATE 'ZP001';
                    END;
                    RAISE EXCEPTION 'Ending the task released an outstanding archive producer';
                EXCEPTION WHEN SQLSTATE 'ZP001' THEN NULL;
                END;
                INSERT INTO public.archive_lease_probe VALUES ('replacement_admission');
                RETURN NULL;
            END $probe$;
            REVOKE ALL ON FUNCTION public.probe_archive_lease() FROM PUBLIC;
            CREATE TRIGGER probe_archive_lease AFTER UPDATE OF verified_manifest_digest ON hubuum_control.history_archive_publication_claims
                FOR EACH ROW WHEN (OLD.verified_manifest_digest IS NULL AND NEW.verified_manifest_digest IS NOT NULL)
                EXECUTE FUNCTION public.probe_archive_lease();
        "#).await?;
        Ok::<_, PostgresStorageError>(())
    }).await.unwrap();
    assert_worker_publishes(fixture, runtime.clone(), false, Some(admin), observations).await;
    with_connection(admin, async |c| {
        let coverage = sql_query("SELECT count(*)=6 AS valid FROM public.archive_lease_probe")
            .get_result::<ProbeCoverage>(c)
            .await?;
        assert!(
            coverage.valid,
            "Expected all six lease and assignment checks"
        );
        c.batch_execute(
            "DROP TRIGGER probe_archive_lease ON hubuum_control.history_archive_publication_claims;
            DROP FUNCTION public.probe_archive_lease(); DROP TABLE public.archive_lease_probe;",
        )
        .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
    for retired in [false, true] {
        Box::pin(migration::verify_durable_assignment(
            fixture,
            runtime.clone(),
            retired,
            Some(admin),
            observations,
        ))
        .await;
    }
}

async fn submit_over_http(
    context: AppContext,
    target: StorageRecordIdentity,
    bearer: &str,
    expected_statuses: [u16; 2],
    observations: &Observations,
) -> crate::models::TaskResponse {
    let (origin, server) = http::listen(context);
    let url = format!("{origin}/api/v1/admin/history-lifecycle/archive-runs");
    let handle = server.handle();
    let server = actix_web::rt::spawn(server);
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(std::time::Duration::from_secs(20))
        .build()
        .unwrap();
    let submit = || async {
        let response = client
            .post(&url)
            .bearer_auth(bearer)
            .json(&target)
            .send()
            .await?;
        let status = response.status();
        let body = response.bytes().await?;
        Ok::<_, reqwest::Error>((status, body))
    };
    let expected = observations.settlements() + 2;
    let (first, second) = tokio::join!(submit(), submit());
    // The driver and producer finish on the Actix worker. Keep it alive until
    // both HTTP publications have released their native ownership.
    observations.wait_for_settlements(expected).await;
    handle.stop(true).await;
    server.await.unwrap().unwrap();
    let (first, second) = (first.unwrap(), second.unwrap());
    let mut statuses = [first.0.as_u16(), second.0.as_u16()];
    statuses.sort_unstable();
    assert_eq!(
        statuses, expected_statuses,
        "Archive submissions returned {:?} and {:?}",
        first.1, second.1
    );
    let first: crate::models::TaskResponse = serde_json::from_slice(&first.1).unwrap();
    let second: crate::models::TaskResponse = serde_json::from_slice(&second.1).unwrap();
    assert_eq!(first.id, second.id);
    assert!(first.task_identity.is_some());
    assert_eq!(first.task_identity, second.task_identity);
    first
}

async fn assert_worker_publishes(
    fixture: &Fixture,
    runtime: StorageHandle,
    scheduled_first: bool,
    admin: Option<&PostgresPool>,
    observations: &Arc<Observations>,
) {
    // The persisted failure summary is intentionally sanitized. Capture worker
    // warnings in the test output so a failed lifecycle transition is diagnosable.
    let _diagnostics = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::WARN)
            .finish(),
    );
    let root = fixture.root.canonicalize().unwrap();
    let mut source =
        archive_source_for_policy(runtime.clone(), &root, Some(fixture), TimeDelta::hours(1)).await;
    let target = source.capture.hot().unwrap().identity();
    let key = HistoryPolicyKey::new(
        StorageIdentityHistoryKind::Collection,
        HistoryPolicyScope::Collection {
            identity: target.resource(),
        },
    )
    .unwrap();
    let scan = fixture
        .storage
        .scan_history_lifecycle(HistoryLifecycleScan::new(key, 1000).unwrap())
        .await
        .unwrap();
    let snapshot = fixture.storage.capture_history_lifecycle().await.unwrap();
    let selected = scan
        .candidates()
        .iter()
        .filter_map(|candidate| {
            snapshot
                .select_warm_archive(candidate, source.location.destination())
                .unwrap()
        })
        .find(|member| member.sample().target() == target)
        .expect("selected closed version");

    let user = owner_user(&runtime, &source.fixture).await;
    // A denied request predating the handoff must release its own reader.
    // The independent fixture pin still has to delay removal below.
    let subject = runtime
        .get_authentication_identity(user.principal_id)
        .await
        .unwrap()
        .into_parts()
        .0;
    let denied = AppContext::new(source.storage.clone(), Arc::new(MockTreetopBackend::new()));
    let admitted = observations.publication_admissions();
    let settled = observations.settlements();
    let request = HistoryArchiveRequest::collection(
        source.fixture.collection.id(),
        HistoryArchivePoint::Exact {
            version: target.version(),
        },
        Utc::now() + TimeDelta::hours(1),
    );
    assert!(matches!(
        HistoryArchiveQuery::capture(&denied, &subject, None, request).await,
        Err(ApiError::Forbidden(_))
    ));
    assert_eq!(observations.publication_admissions(), admitted + 1);
    assert_eq!(observations.settlements(), settled + 1);

    let policy = Arc::new(MockTreetopBackend::new());
    policy.add_admin_rule(source.fixture.owned_group.as_ref().unwrap().id().id());
    policy.add_rule(MockAllowRule {
        group_id: source.fixture.owned_group.as_ref().unwrap().id().id(),
        action: crate::models::Permissions::ReadCollection,
        resource_kind: ResourceKind::Collection,
        resource_id: None,
        attrs: ResourceFields {
            collection_id: Some(source.fixture.collection.id().id()),
            ..Default::default()
        },
    });
    let config = format!(
        "{}={}",
        String::from(source.location.destination()),
        root.join("provider").display()
    )
    .parse()
    .unwrap();
    let context = AppContext::new(source.storage.clone(), policy);
    let other = Destination::new(DestinationId::generate(), prefix("other-warm")).unwrap();
    source.store.register_destination(&other).await.unwrap();
    let other_config = format!(
        "{}={}",
        String::from(other.id()),
        root.join("provider").display()
    )
    .parse()
    .unwrap();
    let other_worker = context
        .clone()
        .with_history_archive_filesystems(Some(&other_config), std::slice::from_ref(&config))
        .await
        .unwrap();
    let hot_only_worker = context.clone();
    let context = context
        .with_history_archive_filesystems(Some(&config), &[])
        .await
        .unwrap();
    let application = source.storage.admit_application_work().await.unwrap();
    let scope = StorageExecutionScope::default().with_application_access(application);
    let scheduled = source
        .storage
        .run_in_scope(
            scope.clone(),
            crate::tasks::history::run(&source.storage, async {
                for _ in 0..32 {
                    let candidates = source
                        .storage
                        .discover_history_warm_archive_tasks(source.location.destination())
                        .await?;
                    assert!(candidates.len() <= HistoryWarmArchiveSubmission::SCAN_ROWS);
                    if let Some(request) = candidates
                        .into_iter()
                        .find(|request| request.target() == target)
                    {
                        return Ok(request);
                    }
                }
                panic!("Scheduled discovery missed the closed fixture version");
            }),
        )
        .await
        .unwrap();
    let submit_scheduled = || {
        source.storage.run_in_scope(
            scope.clone(),
            crate::tasks::history::run(&source.storage, async {
                Ok(source
                    .storage
                    .submit_history_warm_archive_task(scheduled.clone())
                    .await?)
            }),
        )
    };
    let expected_statuses = if scheduled_first {
        assert!(submit_scheduled().await.unwrap().created());
        [200, 200]
    } else {
        [200, 202]
    };
    let submitted = submit_over_http(
        context.clone(),
        target,
        &user.raw_token,
        expected_statuses,
        observations,
    )
    .await;
    let id = TaskId::new(submitted.id).unwrap();
    let task = runtime.get_task_access(id).await.unwrap().into_parts().0;
    let assignment = HistoryWarmArchiveTask::decode(task.request_payload().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(assignment.sample(), selected.sample());
    let review = fixture
        .storage
        .review_history_archive_destination(
            source.location.destination(),
            source.permit.application().fence(),
        )
        .await
        .unwrap();
    assert!(review.contains(ArchiveDestinationReference::RetainedPolicy));
    assert!(review.contains(ArchiveDestinationReference::MovementTask));
    let policy_record = snapshot
        .control()
        .authority()
        .policies()
        .records()
        .iter()
        .find(|p| HistoryPolicyReference::from(*p) == *selected.sample().policy())
        .unwrap();
    let coalesced = submit_scheduled().await.unwrap();
    assert!(!coalesced.created());
    assert_eq!(coalesced.task().id(), task.id());
    assert!(
        !crate::tasks::qualify_history_expiry_iteration(&hot_only_worker)
            .await
            .unwrap()
    );
    assert!(
        !crate::tasks::qualify_history_expiry_iteration(&other_worker)
            .await
            .unwrap()
    );
    assert!(
        crate::tasks::qualify_history_expiry_iteration(&context)
            .await
            .unwrap()
    );
    let stored = runtime
        .get_task_access(task.id())
        .await
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(
        stored.status(),
        StorageTaskStatus::Waiting,
        "{:?}",
        stored.summary()
    );
    assert_eq!(
        stored.checkpoint(),
        Some(&assignment.publication_checkpoint().unwrap())
    );
    let response = crate::services::tasks::task_from_storage(stored.clone())
        .unwrap()
        .to_response()
        .unwrap();
    assert_eq!(
        json!(response.progress)["observation"]["wait_operation"],
        "warm_source_retirement"
    );
    let catalog = source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            source
                .storage
                .history_archive_catalog(target.resource(), &source.permit),
        )
        .await
        .unwrap();
    let archived = catalog
        .versions()
        .iter()
        .find(|entry| entry.identity() == target)
        .unwrap();
    assert_eq!(archived.location().identity(), assignment.location());
    let inventory = archive_inventory(fixture, target).await;
    source
        .storage
        .run_in_scope(
            source.permit.execution_scope().clone(),
            Box::pin(retirement_audit::check_published_phases(
                &source,
                &assignment,
                submitted.task_identity.unwrap(),
                serde_json::from_value(inventory["settled_handoff"]["publication"].clone())
                    .unwrap(),
            )),
        )
        .await;
    assert_eq!(
        inventory["settled_handoff"]["movement"],
        json!({
            "task_identity": submitted.task_identity.unwrap(),
            "trigger": if scheduled_first { "scheduled" } else { "manual" },
            "initiator": if scheduled_first { policy_record.principal() } else { assignment.principal() },
            "policy": selected.sample().policy(),
        })
    );
    let check_retirement = async |source: &ArchiveSource, admin: &PostgresPool, waiting: bool| {
        let current = fixture.storage.capture_history_lifecycle().await.unwrap();
        let candidate = scan
            .candidates()
            .iter()
            .find(|member| member.target() == target)
            .unwrap();
        let review = current
            .select_warm_archive(candidate, assignment.location().destination())
            .unwrap()
            .unwrap();
        super::retired_source::check_worker_retirement_window(
            source,
            admin,
            &catalog,
            submitted.task_identity.unwrap(),
            &review,
            waiting,
        )
        .await;
    };
    if let Some(admin) = admin {
        check_retirement(&source, admin, true).await;
        // Rewind just the queue to its authentic pre-claim shape. The protected
        // handoff still owns the file and its original execution deadline.
        let changed = with_connection(admin, async |c| {
            sql_query(
                "UPDATE public.tasks SET status='queued',task_checkpoint=NULL,wait_token=NULL,
                    attempt_count=0,started_at=NULL,execution_deadline_at=NULL
                    WHERE id=$1 AND status='waiting'",
            )
            .bind::<sql_types::Integer, _>(id.id())
            .execute(c)
            .await
            .map_err(PostgresStorageError::from)
        })
        .await
        .unwrap();
        assert_eq!(changed, 1);
        assert!(
            crate::tasks::qualify_history_expiry_iteration(&context)
                .await
                .unwrap()
        );
        let resumed = runtime.get_task_access(id).await.unwrap().into_parts().0;
        assert_eq!(
            resumed.status(),
            StorageTaskStatus::Waiting,
            "{:?}",
            resumed.summary()
        );
        assert_eq!(resumed.checkpoint(), stored.checkpoint());
        assert!(resumed.control().deadline().unwrap() <= stored.control().deadline().unwrap());
        let after = archive_inventory(fixture, target).await;
        assert_eq!(after["settled_handoff"], inventory["settled_handoff"]);
    }
    source
        .store
        .published_manifest(archived.location())
        .await
        .unwrap();
    settle_reader(&source.storage, source.owner.take().unwrap()).await;
    if admin.is_some() || scheduled_first {
        // A later reader can use the settled catalog. Its lifetime must not
        // indefinitely postpone retiring this version on a busy deployment.
        let application = source.storage.admit_application_work().await.unwrap();
        let later = source
            .storage
            .run_in_scope(
                StorageExecutionScope::default().with_application_access(application),
                source.storage.admit_history_archive_execution(),
            )
            .await
            .unwrap();
        if let Some(admin) = admin {
            check_retirement(&source, admin, false).await;
            assert_worker_retires_and_recovers(&source.storage, &context, admin, id, &assignment)
                .await;
        } else {
            // Use the ordinary destination poll and worker dispatch on the memory adapter.
            let due = stored.updated_at() + HistoryWarmArchiveTask::RETIREMENT_RECHECK_INTERVAL;
            if let Ok(remaining) = (due - Utc::now()).to_std() {
                sleep(remaining).await;
            }
            assert!(
                crate::tasks::qualify_history_expiry_iteration(&context)
                    .await
                    .unwrap()
            );
            let task = runtime.get_task_access(id).await.unwrap().into_parts().0;
            assert_eq!(
                task.status(),
                StorageTaskStatus::Succeeded,
                "{:?}",
                task.summary()
            );
            assert_eq!(task.progress().succeeded(), 1);
        }
        let retired = archive_inventory(fixture, target).await;
        assert_eq!(
            retired["source_retirement"]["publication"],
            inventory["settled_handoff"]["publication"]
        );
        assert_eq!(retired["source_retirement"]["authorization_retained"], true);
        assert!(retired["retained_source_captures"].as_u64().unwrap() > 0);
        source
            .storage
            .run_in_scope(
                later.permit().execution_scope().clone(),
                retirement_audit::check_committed_fact(
                    &source,
                    &assignment,
                    submitted.task_identity.unwrap(),
                    &retired["source_retirement"],
                    admin,
                    fixture,
                    user.principal_id,
                ),
            )
            .await;
        let user = source
            .storage
            .run_in_scope(
                later.permit().execution_scope().clone(),
                source
                    .storage
                    .get_authentication_identity(user.principal_id),
            )
            .await
            .unwrap()
            .into_parts()
            .0;
        let row = source.capture.hot().unwrap();
        for point in [
            HistoryArchivePoint::Exact {
                version: target.version(),
            },
            HistoryArchivePoint::AsOf {
                at: row.valid_from(),
            },
        ] {
            let request = HistoryArchiveRequest::collection(
                row.collection().id(),
                point,
                Utc::now() + TimeDelta::hours(1),
            );
            super::retired_source::assert_archived_row(&context, &user, request, row).await;
        }
        source
            .storage
            .run_in_scope(
                later.permit().execution_scope().clone(),
                http::enable_password(&source.storage, user.name()),
            )
            .await;
        settle_reader(&source.storage, later).await;
        let group = source.fixture.owned_group.as_ref().unwrap().id().id();
        let reader = Arc::new(MockTreetopBackend::new());
        reader.add_task_read_rule(group, None);
        reader.add_rule(MockAllowRule {
            group_id: group,
            action: crate::models::Permissions::ReadCollection,
            resource_kind: ResourceKind::Collection,
            resource_id: None,
            attrs: ResourceFields {
                collection_id: Some(row.collection().id().id()),
                name: Some(row.collection().name().to_owned()),
                ..Default::default()
            },
        });
        let reader_context = AppContext::new(source.storage.clone(), reader)
            .with_history_archive_filesystems(Some(&config), &[])
            .await
            .unwrap();
        // Poll the returning client and archive worker independently of the lifecycle
        // worker's call stack, as they run after the original worker has settled.
        let observer = runtime.clone();
        let observations = Arc::clone(observations);
        let name = user.name().to_owned();
        let row = row.clone();
        actix_web::rt::spawn(async move {
            assert_retired_query_downloads(&observer, &reader_context, &name, &row, &observations)
                .await;
        })
        .await
        .unwrap();
    }
    if !scheduled_first {
        assert_scheduled_backlog(&source, &context, policy_record, &runtime).await;
    }
    source.lifetime.release();
}

/// Submit after the lifecycle worker removed the primary row. The submitting
/// session ends before the standard worker claims the query.
async fn assert_retired_query_downloads(
    observer: &StorageHandle,
    context: &AppContext,
    name: &str,
    row: &HistoryArchiveRow,
    observations: &Observations,
) {
    let admitted = observations.publication_admissions();
    let settled = observations.settlements();
    let (origin, server) = http::listen(context.clone());
    let api = http::Api::new(origin);
    let handle = server.handle();
    let server = actix_web::rt::spawn(server);
    for point in [
        HistoryArchivePoint::Exact {
            version: row.identity().version(),
        },
        HistoryArchivePoint::AsOf {
            at: row.valid_from(),
        },
    ] {
        let query = HistoryArchiveTaskQuery::new(row.collection().id(), point.clone());
        let (session, reference) = api.submit_and_logout(name, &query).await;
        let before = observer
            .get_task_access(reference.id)
            .await
            .unwrap()
            .into_parts()
            .0;
        let after = process_archive_request(observer, context, &before).await;
        assert_eq!(
            after.status(),
            StorageTaskStatus::Succeeded,
            "{:?}",
            after.summary()
        );
        let output = api
            .discover(&session, name, &reference)
            .await
            .error_for_status()
            .unwrap();
        let document: serde_json::Value = output.json().await.unwrap();
        assert_eq!(document["capture_id"], json!(reference.task_identity));
        assert_eq!(
            document["selection"]["resource"],
            json!(row.identity().resource())
        );
        assert_eq!(document["selection"]["point"], json!(point));
        assert_eq!(
            document["coverage"],
            json!(HistoryArchiveCoverageState::Complete)
        );
        assert_eq!(
            document["row"],
            json!({
                "version": row.identity().version(),
                "valid_from": row.valid_from(),
                "valid_to": row.valid_to(),
                "collection": crate::models::Collection::from(row.collection().clone()),
            })
        );
    }
    // Receiving the final result can precede the server's release of the socket
    // and its archive owner. Drain this scenario's admissions before shutdown.
    let new_admissions = observations.publication_admissions() - admitted;
    observations
        .wait_for_settlements(settled + new_admissions)
        .await;
    handle.stop(true).await;
    server.await.unwrap().unwrap();
}

async fn set_wait_age(admin: &PostgresPool, id: TaskId, seconds: i64) {
    assert_eq!(
        with_connection(admin, async |c| {
            sql_query(
                "UPDATE public.tasks SET archive_wait_started_at=
                (clock_timestamp() AT TIME ZONE 'UTC') - $2 * interval '1 second',
                updated_at=clock_timestamp() AT TIME ZONE 'UTC'
                WHERE id=$1 AND status='waiting' AND archive_wait_started_at IS NOT NULL",
            )
            .bind::<sql_types::Integer, _>(id.id())
            .bind::<sql_types::BigInt, _>(seconds)
            .execute(c)
            .await
            .map_err(PostgresStorageError::from)
        })
        .await
        .unwrap(),
        1
    );
}

async fn make_retirement_due(admin: &PostgresPool, id: TaskId) {
    set_wait_age(
        admin,
        id,
        HistoryWarmArchiveTask::RETIREMENT_RECHECK_INTERVAL.num_seconds() + 1,
    )
    .await;
}

async fn assert_worker_retires_and_recovers(
    storage: &StorageHandle,
    context: &AppContext,
    admin: &PostgresPool,
    id: TaskId,
    assignment: &HistoryWarmArchiveTask,
) {
    let poll = |destination| {
        StorageTaskClaimRequest::new(
            TaskWorkerId::generate(),
            StorageTaskLeaseDuration::from_milliseconds(60000).unwrap(),
        )
        .with_kinds(TaskWorkerKinds::new(&[StorageTaskKind::HistoryExpiry]).unwrap())
        .with_warm_archive_destination(destination)
    };
    let destination = context.history_archive_readers().filesystem_destination();
    set_wait_age(admin, id, 0).await;
    crate::tasks::history::run(storage, async {
        assert!(storage.claim_next_task(poll(destination)).await?.is_none());
        Ok(())
    })
    .await
    .unwrap();
    make_retirement_due(admin, id).await;
    // A crash after the real worker removes the source leaves its task checkpoint intact.
    let claim = crate::tasks::history::run(storage, async {
        for other in [None, Some(DestinationId::generate())] {
            assert!(storage.claim_next_task(poll(other)).await?.is_none());
            assert_eq!(
                storage.get_task_access(id).await?.into_parts().0.status(),
                StorageTaskStatus::Waiting
            );
        }
        Ok(storage.claim_next_task(poll(destination)).await?.unwrap())
    })
    .await
    .unwrap();
    assert_eq!(claim.task().id(), id);
    assert_eq!(claim.lease().retired_warm_source(), None);
    let (execution, _stop) =
        hubuum_task_core::TaskExecutionContext::new(std::time::Duration::from_secs(60)).unwrap();
    let scope = StorageExecutionScope::default()
        .with_application_access(storage.admit_application_work().await.unwrap())
        .with_task_execution(Some(execution))
        .with_task_lease(claim.lease().clone());
    retirement_audit::set_retirement_index(admin, false).await;
    let refused = storage
        .run_in_scope(
            scope.clone(),
            context.history_archive_readers().retire_selected(
                storage,
                assignment,
                claim.task().identity().unwrap(),
            ),
        )
        .await;
    retirement_audit::set_retirement_index(admin, true).await;
    assert!(refused.is_err());
    retirement_audit::check_hot_row_survived(admin, assignment.sample().target()).await;
    assert!(
        storage
            .run_in_scope(
                scope,
                context.history_archive_readers().retire_selected(
                    storage,
                    assignment,
                    claim.task().identity().unwrap()
                )
            )
            .await
            .unwrap()
    );

    crate::tasks::history::run(storage, async {
        let published = claim.task().checkpoint().unwrap();
        assert_eq!(published.format(), "hubuum.history_archive_published");
        assert!(
            storage
                .renew_task_lease(
                    claim.lease().clone(),
                    StorageTaskLeaseDuration::from_milliseconds(1).unwrap()
                )
                .await?
        );
        sleep(std::time::Duration::from_millis(20)).await;
        let requeued = storage
            .recover_expired_task_leases(100)
            .await?
            .into_iter()
            .find(|task| task.id() == id)
            .unwrap();
        assert_eq!(requeued.status(), StorageTaskStatus::Queued);
        assert_eq!(requeued.checkpoint(), Some(published));
        Ok(())
    })
    .await
    .unwrap();
    assert!(
        crate::tasks::qualify_history_expiry_iteration(context)
            .await
            .unwrap()
    );
    let task = crate::tasks::history::run(storage, async {
        Ok(storage.get_task_access(id).await?.into_parts().0)
    })
    .await
    .unwrap();
    assert_eq!(
        task.status(),
        StorageTaskStatus::Succeeded,
        "{:?}",
        task.summary()
    );
    assert!(task.checkpoint().is_none());
    let progress = task.progress();
    assert_eq!(
        (
            progress.processed(),
            progress.succeeded(),
            progress.failed()
        ),
        (1, 1, 0)
    );
}

pub(super) async fn settle_reader(storage: &StorageHandle, reader: HistoryArchiveExecutionOwner) {
    let drained = reader
        .after_drained(ready(Ok(())), ready(Ok(())))
        .await
        .unwrap();
    storage
        .settle_history_producer(drained.producer())
        .await
        .unwrap();
    storage
        .settle_history_publication(drained.into_publication())
        .await
        .unwrap();
}

/// Close more versions than fit one poll. The scheduler has to cross a page
/// boundary and revisit the version that was open during the preceding pass.
async fn assert_scheduled_backlog(
    source: &ArchiveSource,
    context: &AppContext,
    policy: &HistoryPolicyRecord,
    fixture_storage: &StorageHandle,
) {
    use std::collections::BTreeSet;
    let storage = &source.storage;
    let id = source.fixture.collection.id();
    let application = storage.admit_application_work().await.unwrap();
    let scope = StorageExecutionScope::default().with_application_access(application);
    let poll = || {
        storage.run_in_scope(
            scope.clone(),
            crate::services::deletion_recovery::history_expiry::submit_periodic(context),
        )
    };
    poll().await.unwrap();
    let mut expected = BTreeSet::new();
    for index in 0..=HistoryWarmArchiveSubmission::SCAN_ROWS {
        let version = fixture_storage
            .resolve_logical_identity(StorageIdentityTarget::Resource {
                kind: StorageIdentityResourceKind::Collection,
                id: id.into(),
            })
            .await
            .unwrap()
            .subject()
            .and_then(StorageIdentitySubject::record_identity)
            .unwrap();
        expected.insert(version.version());
        fixture_storage
            .collection_store()
            .update_collection(
                id,
                StorageCollectionUpdate::new(None, Some(format!("scheduled version {index}"))),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
        if index == 0 && storage.descriptor().kind() == StorageBackendKind::Postgres {
            let request = HistoryWarmArchiveSubmission::scheduled(
                version,
                source.location.destination(),
                policy,
            )
            .unwrap();
            storage
                .run_in_scope(
                    scope.clone(),
                    crate::tasks::history::run(
                        storage,
                        assert_overlapping_admissions_reuse_assignment(storage, request),
                    ),
                )
                .await
                .unwrap();
        }
    }
    let mut found = BTreeSet::new();
    let mut scheduled_tasks = std::collections::BTreeMap::new();
    let initial = fixture_storage.task_policy().await.unwrap();
    let kind = initial.policy().for_kind(StorageTaskKind::HistoryExpiry);
    assert_eq!(kind.principal_outstanding().get(), 1);
    let mut expanded = None;
    for _ in 0..32 {
        poll().await.unwrap();
        let query = StorageTaskListQuery::new(
            None,
            Some(StorageTaskKind::HistoryExpiry),
            Some(StorageTaskStatus::Queued),
            QueryOptions::new(vec![], vec![], Some(100), None, false).unwrap(),
        );
        let (tasks, _) = fixture_storage
            .list_tasks(query)
            .await
            .unwrap()
            .into_parts();
        let previous = found.len();
        for task in tasks {
            let task = fixture_storage
                .get_task_access(task.id())
                .await
                .unwrap()
                .into_parts()
                .0;
            let Some(work) = task
                .request_payload()
                .and_then(|raw| HistoryWarmArchiveTask::decode(raw).unwrap())
            else {
                continue;
            };
            if expected.contains(&work.sample().target().version()) {
                assert_eq!(
                    work.origin(),
                    &HistoryExpiryOrigin::Scheduled {
                        policy: Some(policy.into()),
                        initiator: Some(policy.principal()),
                    }
                );
                found.insert(work.sample().target().version());
                scheduled_tasks.insert(task.id(), task);
            }
        }
        assert!(found.len() - previous <= HistoryWarmArchiveSubmission::SCAN_ROWS);
        if previous == 1 && expanded.is_none() {
            // A scheduled principal has one outstanding slot by default. Make
            // room in this fixture and require the next passes to revisit work.
            assert_eq!(found.len(), 1);
            let room = TaskCapacityLimit::new(expected.len() as u64).unwrap();
            let policy = initial.policy().clone().with_kind(TaskKindCapacity::new(
                StorageTaskKind::HistoryExpiry,
                kind.capacity(),
                room,
            ));
            expanded = Some(
                fixture_storage
                    .replace_task_policy(StorageTaskPolicyUpdate::new(initial.revision(), policy))
                    .await
                    .unwrap()
                    .revision(),
            );
        }
        if found == expected {
            break;
        }
    }
    if let Some(revision) = expanded {
        fixture_storage
            .replace_task_policy(StorageTaskPolicyUpdate::new(
                revision,
                initial.policy().clone(),
            ))
            .await
            .unwrap();
    }
    assert_eq!(
        found, expected,
        "Scheduled admission must reach all eligible closed versions"
    );
    // These queued jobs belong to this backlog fixture. Release their scheduled
    // principal's slots before the next scenario uses the shared native database.
    for task in scheduled_tasks.into_values() {
        let cancelled = fixture_storage
            .request_task_cancellation(StorageTaskCancellationRequest::new(
                &task,
                EventContext::system(),
            ))
            .await
            .unwrap();
        assert_eq!(cancelled.into_task().status(), StorageTaskStatus::Cancelled);
    }
}

async fn assert_overlapping_admissions_reuse_assignment(
    storage: &StorageHandle,
    request: HistoryWarmArchiveSubmission,
) -> Result<(), ApiError> {
    use hubuum_storage_postgres::{PostgresFaultController, PostgresFaultPoint};
    let pause =
        PostgresFaultController::pausing(PostgresFaultPoint::WarmArchiveBeforeAdmissionLock);
    let delayed = pause.run(storage.submit_history_warm_archive_task(request.clone()));
    let winner = async {
        pause.wait_until_reached().await;
        let result = storage.submit_history_warm_archive_task(request).await;
        pause.resume();
        result
    };
    let (delayed, winner) = timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(delayed, winner)
    })
    .await
    .expect("overlapping archive admissions must finish");
    let (delayed, winner) = (delayed?, winner?);
    assert!(winner.created());
    assert!(!delayed.created());
    assert_eq!(delayed.task().id(), winner.task().id());
    Ok(())
}
