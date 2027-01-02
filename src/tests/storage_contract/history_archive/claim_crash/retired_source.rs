//! Exercise a deliberately purged source in the isolated split-role claim database.
use super::*;
use diesel_async::SimpleAsyncConnection;
use hubuum_storage_postgres::with_transaction;

#[derive(QueryableByName)]
struct Record {
    #[diesel(sql_type=sql_types::Jsonb)]
    record: serde_json::Value,
}

/// Exercise native retirement with a genuine worker handoff on either side
/// of the original reader's confirmed release.
pub(super) async fn check_worker_retirement_window(
    source: &ArchiveSource,
    admin: &PostgresPool,
    catalog: &HistoryArchiveCatalog,
    run: hubuum_domain::TaskIdentity,
    selection: &HistoryWarmArchiveSelection,
    waiting_for_reader: bool,
) {
    let handoff: HistoryArchiveHandoffRecord = with_connection(admin, async |c| {
        let found = sql_query(
            "SELECT record FROM hubuum_control.history_archive_reconciled_handoffs
            WHERE record #>> '{manifest,movement,run}'=$1",
        )
        .bind::<sql_types::Text, _>(run.to_string())
        .get_result::<Record>(c)
        .await?;
        Ok::<_, PostgresStorageError>(serde_json::from_value(found.record).unwrap())
    })
    .await
    .unwrap();
    let (location, intent) = handoff.retained_artifact().unwrap();
    let bytes = source
        .store
        .verify_retained_publication(&location, intent)
        .await
        .unwrap();
    let row = source.capture.hot().unwrap();
    let projection =
        HistoryArchiveRetiredSource::from_primary(row, &handoff, &bytes, catalog, selection)
            .unwrap();
    if waiting_for_reader {
        // The original reader is still registered and the filesystem receipt is
        // genuine. Neither confers the worker's lease to remove the hot row.
        let readback =
            HistoryWarmArchiveReadback::verify(handoff.publication().clone(), bytes).unwrap();
        source
            .storage
            .run_in_scope(source.permit.execution_scope().clone(), async {
                let review = source
                    .storage
                    .review_warm_archive_retirement(&source.permit)
                    .await;
                assert!(review.is_err_and(|error| error.kind() == StorageErrorKind::Conflict));
                let removal = source
                    .storage
                    .retire_warm_archive_source(&readback, &source.permit)
                    .await;
                assert_eq!(removal.unwrap_err().kind(), StorageErrorKind::Conflict);
            })
            .await;
    }
    let material = json!(projection);
    let source_id = row.identity();
    with_transaction(admin, async |c| {
        let stage = |value| {
            sql_query(
                "INSERT INTO hubuum_control.history_archive_retired_sources
            (resource_uuid, version_uuid, publication_id, material, history_id)
            SELECT $1,$2,$3,$4,history_id FROM public.collections_history
            WHERE logical_identity #>> '{subject,version}'=$2::text",
            )
            .bind::<sql_types::Uuid, _>(Uuid::from_bytes(*source_id.resource().as_bytes()))
            .bind::<sql_types::Uuid, _>(Uuid::from_bytes(*source_id.version().as_bytes()))
            .bind::<sql_types::Uuid, _>(handoff.manifest().publication_id())
            .bind::<sql_types::Jsonb, _>(value)
        };
        let cutoff = handoff.manifest().movement_resume_cutoff();
        if waiting_for_reader {
            c.batch_execute("SAVEPOINT active_reader").await?;
            let refused = stage(material).execute(c).await.unwrap_err();
            assert!(refused.to_string().contains("waiting for readers admitted before handoff"), "{refused}");
            c.batch_execute("ROLLBACK TO SAVEPOINT active_reader").await?;
            return Ok::<_, PostgresStorageError>(());
        }
        for (field, invalid) in [
            ("recheck_at", json!(null)),
            ("recheck_at", json!(cutoff + TimeDelta::seconds(1))),
            (
                "selected_at",
                json!(source.capture.captured_at() - TimeDelta::seconds(1)),
            ),
            ("selected_at", json!(cutoff)),
        ] {
            c.batch_execute("SAVEPOINT retirement_window").await?;
            let mut changed = material.clone();
            changed[field] = invalid;
            let error = stage(changed).execute(c).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("within the original movement window"),
                "{error}"
            );
            c.batch_execute(
                "ROLLBACK TO SAVEPOINT retirement_window; RELEASE SAVEPOINT retirement_window",
            )
            .await?;
        }
        // An open version may acquire restore ancestry after the worker's
        // review. Recheck this dependency on DELETE, even after a valid stage.
        c.batch_execute("SAVEPOINT restored_dependency").await?;
        assert_eq!(stage(material.clone()).execute(c).await?, 1);
        let descendant = serde_json::from_value::<StorageIdentityEvidence>(row.payload()["logical_identity"].clone())
            .unwrap().at_restore_baseline(VersionIdentity::generate()).unwrap();
        // Only the restore writer may install ancestry. Return to ordinary
        // enforcement before attempting the physical removal.
        c.batch_execute("SET LOCAL hubuum.restore_identities='on'").await?;
        let changed = sql_query("UPDATE public.collections_history SET logical_identity=$2
            WHERE logical_identity #>> '{subject,identity,identity}'=$1 AND valid_to IS NULL")
            .bind::<sql_types::Text, _>(source_id.resource().to_string())
            .bind::<sql_types::Jsonb, _>(json!(descendant)).execute(c).await?;
        assert_eq!(changed, 1);
        c.batch_execute("SET LOCAL hubuum.restore_identities='off'").await?;
        let remove = || sql_query("DELETE FROM public.collections_history WHERE logical_identity #>> '{subject,version}'=$1")
            .bind::<sql_types::Text, _>(source_id.version().to_string());
        let refused = remove().execute(c).await.unwrap_err();
        assert!(refused.to_string().contains("requires a new retention or dependency review"), "{refused}");
        c.batch_execute("ROLLBACK TO SAVEPOINT restored_dependency; RELEASE SAVEPOINT restored_dependency")
            .await?;
        // Pause between a valid stage and DELETE until the database clock
        // reaches the issued cutoff. Physical removal must still roll back.
        c.batch_execute("SAVEPOINT valid_window").await?;
        let until = diesel::select(diesel::dsl::sql::<sql_types::Timestamptz>(
            "clock_timestamp() + interval '1 second'",
        )).get_result::<chrono::DateTime<Utc>>(c).await?;
        assert!(until < cutoff);
        let mut shortened = material.clone();
        shortened["recheck_at"] = json!(until);
        assert_eq!(stage(shortened).execute(c).await?, 1);
        sql_query("SELECT pg_sleep_until($1)").bind::<sql_types::Timestamptz, _>(until)
            .execute(c).await?;
        let refused = remove().execute(c).await.unwrap_err();
        assert!(refused.to_string().contains("requires a new retention or dependency review"), "{refused}");
        c.batch_execute("ROLLBACK TO SAVEPOINT valid_window")
            .await?;
        // Leave the source untouched. Only the ordinary worker performs the successful removal.
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
}

pub(super) async fn install_policy(
    fixture: &Fixture,
    collection: ResourceIdentity,
    destination: DestinationId,
) {
    let snapshot = fixture.storage.capture_history_lifecycle().await.unwrap();
    let key = HistoryPolicyKey::new(
        StorageIdentityHistoryKind::Collection,
        HistoryPolicyScope::Collection {
            identity: collection,
        },
    )
    .unwrap();
    let policy = HistoryPolicyChange::new(
        key,
        HistoryPolicyRevision::new(0).unwrap(),
        HistoryPolicyBinding::Indefinite,
        HistoryPolicyApplication::Prospective,
    )
    .unwrap()
    .with_warm_archive(HistoryWarmArchiveBinding::Archive {
        destination,
        trigger: HistoryExpiryTrigger::Age {
            age_seconds: HistoryRetentionSeconds::new(0).unwrap(),
            deleted_age_seconds: None,
        },
    })
    .unwrap();
    let change = snapshot
        .control()
        .apply(
            HistoryPolicyApplyRequest::new(policy, None),
            PrincipalIdentity::generate(),
            snapshot.fence(),
            snapshot.observed_at(),
        )
        .unwrap();
    fixture
        .storage
        .commit_history_lifecycle(change)
        .await
        .unwrap();
    crate::services::deletion_recovery::checkpoint(
        &fixture.storage,
        &fixture.directory,
        &fixture.key,
        false,
    )
    .await
    .unwrap();
}

pub(super) async fn read_after_hot_removal(
    source: &ArchiveSource,
    admin: &PostgresPool,
    catalog: &HistoryArchiveCatalog,
    fixture: &Fixture,
) {
    let row = source.capture.hot().unwrap();
    let id = row.identity();
    let resource = Uuid::from_bytes(*id.resource().as_bytes());
    let version = Uuid::from_bytes(*id.version().as_bytes());
    let publication = source.permit.producer().parent().id();
    let before = archive_inventory(fixture, id).await;
    assert!(before.get("source_retirement").is_none());
    let snapshot = source.storage.capture_history_lifecycle().await.unwrap();
    let handoff: HistoryArchiveHandoffRecord = with_connection(admin, async |c| {
        let record = sql_query("SELECT record FROM hubuum_control.history_archive_reconciled_handoffs WHERE publication_id=$1")
            .bind::<sql_types::Uuid,_>(publication).get_result::<Record>(c).await?;
        Ok::<_, PostgresStorageError>(serde_json::from_value(record.record).unwrap())
    }).await.unwrap();
    let (reference, intent_digest) = handoff.retained_artifact().unwrap();
    let readback = FilesystemArtifactStore::open_existing(
        fixture.root.canonicalize().unwrap().join("provider"),
    )
    .await
    .unwrap()
    .verify_retained_publication(&reference, intent_digest)
    .await
    .unwrap();
    with_transaction(admin, async |c| {
        let record = sql_query("SELECT record FROM hubuum_control.history_archive_reconciled_handoffs WHERE publication_id=$1 FOR SHARE")
            .bind::<sql_types::Uuid,_>(publication).get_result::<Record>(c).await?;
        let handoff = serde_json::from_value(record.record).unwrap();
        #[derive(QueryableByName)]
        struct Candidate {
            #[diesel(sql_type=sql_types::Jsonb)]
            evidence: serde_json::Value,
            #[diesel(sql_type=sql_types::Timestamptz)]
            valid_to: chrono::DateTime<Utc>,
            #[diesel(sql_type=sql_types::Bool)]
            dependency: bool,
        }
        let native = sql_query("SELECT logical_identity AS evidence, valid_to, public.hubuum_history_expiry_dependency('collection',logical_identity) AS dependency
            FROM public.collections_history WHERE logical_identity #>> '{subject,version}'=$1 AND valid_to IS NOT NULL AND op<>'D'")
            .bind::<sql_types::Text,_>(version.to_string()).get_result::<Candidate>(c).await?;
        let candidate = HistoryExpiryCandidate::from_evidence(StorageIdentityHistoryKind::Collection, &serde_json::from_value(native.evidence).unwrap(),
            Some(HistoryRetentionAnchor::Closed(native.valid_to)), native.dependency).unwrap().unwrap();
        let selection = snapshot.select_warm_archive(&candidate, source.location.destination()).unwrap().expect("applied collection policy selects this closed source");
        let projection = HistoryArchiveRetiredSource::from_primary(row, &handoff, &readback, catalog, &selection)?;
        let insert = "INSERT INTO hubuum_control.history_archive_retired_sources(resource_uuid,version_uuid,publication_id,material,history_id) SELECT $1,$2,$3,$4,history_id FROM public.collections_history WHERE logical_identity #>> '{subject,version}'=$2::text";
        let stage = |material| sql_query(insert)
            .bind::<sql_types::Uuid,_>(resource).bind::<sql_types::Uuid,_>(version)
            .bind::<sql_types::Uuid,_>(publication).bind::<sql_types::Jsonb,_>(material);
        let material = json!(projection);
        for (field, stale, expected) in [
            ("catalog_generation", json!(0), "Archive removal catalog changed"),
            ("policy", json!({"key": {"family":"collection","scope":{"kind":"deployment"}}, "revision":"0"}), "Archive removal lifecycle authority changed"),
        ] {
            c.batch_execute("SAVEPOINT stale_retirement").await?;
            let mut changed = material.clone();
            changed[field] = stale;
            let error = stage(changed).execute(c).await.unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
            c.batch_execute("ROLLBACK TO SAVEPOINT stale_retirement").await?;
        }
        // Split-role storage must preserve the original mutation even when the
        // archive worker stages the removal under a different actor.
        let original_mutation = sql_query("SELECT jsonb_build_array(op,actor_kind,actor_id,initiator_user_id,task_id) AS record FROM public.collections_history WHERE logical_identity #>> '{subject,version}'=$1")
            .bind::<sql_types::Text,_>(version.to_string()).get_result::<Record>(c).await?.record;
        stage(material).execute(c).await?;
        // A concurrent policy or catalog writer cannot invalidate the selection
        // between staging the projection and committing the physical removal.
        with_connection(admin, async |other| {
            for table in ["deletion_authority","application_control","history_lifecycle_control","history_archive_catalogs"] {
                let predicate = if table == "history_archive_catalogs" { format!("resource='{resource}'") } else { "id=1".to_owned() };
                other.batch_execute(&format!("DO $$ BEGIN
                    BEGIN PERFORM 1 FROM hubuum_control.{table} WHERE {predicate} FOR UPDATE NOWAIT;
                    EXCEPTION WHEN lock_not_available THEN RETURN; END;
                    RAISE EXCEPTION 'archive retirement did not pin {table}'; END $$")).await?;
            }
            Ok::<_, PostgresStorageError>(())
        }).await?;
        // The staged projection cannot commit unless this transaction physically
        // removes the matching native row. A failed check rolls back to the savepoint.
        c.batch_execute("SAVEPOINT check_missing_removal").await?;
        let premature = c.batch_execute("SET CONSTRAINTS ALL IMMEDIATE").await.unwrap_err();
        assert!(matches!(premature, diesel::result::Error::DatabaseError(diesel::result::DatabaseErrorKind::ForeignKeyViolation, _)));
        c.batch_execute("ROLLBACK TO SAVEPOINT check_missing_removal").await?;
        c.batch_execute("SAVEPOINT changed_actor").await?;
        sql_query("UPDATE public.collections_history SET actor_kind=CASE WHEN actor_kind='user' THEN 'system' ELSE 'user' END WHERE logical_identity #>> '{subject,version}'=$1")
            .bind::<sql_types::Text,_>(version.to_string()).execute(c).await?;
        let changed = sql_query("DELETE FROM public.collections_history WHERE logical_identity #>> '{subject,version}'=$1")
            .bind::<sql_types::Text,_>(version.to_string()).execute(c).await.unwrap_err();
        assert!(changed.to_string().contains("History mutation attribution changed"), "{changed}");
        c.batch_execute("ROLLBACK TO SAVEPOINT changed_actor").await?;
        let removed = sql_query("DELETE FROM public.collections_history WHERE logical_identity #>> '{subject,identity,identity}'=$1 AND logical_identity #>> '{subject,version}'=$2 AND valid_from=$3 AND valid_to=$4")
            .bind::<sql_types::Text,_>(resource.to_string()).bind::<sql_types::Text,_>(version.to_string())
            .bind::<sql_types::Timestamptz,_>(row.valid_from()).bind::<sql_types::Timestamptz,_>(row.valid_to().unwrap())
            .execute(c).await?;
        assert_eq!(removed,1);
        let retained_mutation = sql_query("SELECT jsonb_build_array(op,actor_kind,actor_id,initiator_user_id,task_id) AS record FROM hubuum_control.history_archive_retired_sources WHERE publication_id=$1")
            .bind::<sql_types::Uuid,_>(publication).get_result::<Record>(c).await?.record;
        assert_eq!(retained_mutation, original_mutation);
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();

    let after_removal = archive_inventory(fixture, id).await;
    let policy = &after_removal["source_retirement"]["policy"];
    assert_eq!(
        policy["key"]["scope"],
        json!({"kind":"collection","identity":id.resource()})
    );
    assert_eq!(
        after_removal["source_retirement"]["publication"],
        json!(publication)
    );
    assert_eq!(
        after_removal["source_retirement"]["authorization_retained"],
        true
    );
    assert_ne!(
        before["inventory_fingerprint"],
        after_removal["inventory_fingerprint"]
    );

    let permit = source.storage.admit_application_work().await.unwrap();
    let work = source
        .storage
        .run_in_scope(
            StorageExecutionScope::default().with_application_access(permit),
            source.storage.admit_history_archive_execution(),
        )
        .await
        .unwrap();
    let scope = work.permit().execution_scope().clone();
    let (owner, subject, current_name) = source
        .storage
        .run_in_scope(scope.clone(), async {
            let owner = owner_user(&source.storage, &source.fixture).await;
            let subject = source
                .storage
                .get_authentication_identity(owner.principal_id)
                .await
                .unwrap()
                .into_parts()
                .0;
            let current_name = prefix("retired_source_current");
            source
                .storage
                .collection_store()
                .update_collection(
                    row.collection().id(),
                    StorageCollectionUpdate::new(Some(current_name.clone()), None),
                    &EventContext::system(),
                )
                .await
                .unwrap()
                .into_value();
            (owner, subject, current_name)
        })
        .await;
    let provider = fixture.root.canonicalize().unwrap().join("provider");
    let config = format!(
        "{}={}",
        String::from(source.location.destination()),
        provider.display()
    )
    .parse()
    .unwrap();
    let context_for = |name| {
        let policy = Arc::new(MockTreetopBackend::new());
        policy.add_rule(MockAllowRule {
            group_id: source.fixture.owned_group.as_ref().unwrap().id().id(),
            action: crate::models::Permissions::ReadCollection,
            resource_kind: ResourceKind::Collection,
            resource_id: None,
            attrs: ResourceFields {
                collection_id: Some(row.collection().id().id()),
                name,
                ..Default::default()
            },
        });
        AppContext::new(source.storage.clone(), policy)
    };
    let denied = context_for(Some(current_name))
        .with_history_archive_filesystems(Some(&config), &[])
        .await
        .unwrap();
    let allowed = context_for(None)
        .with_history_archive_filesystems(Some(&config), &[])
        .await
        .unwrap();
    for point in [
        HistoryArchivePoint::Exact {
            version: id.version(),
        },
        HistoryArchivePoint::AsOf {
            at: row.valid_from(),
        },
    ] {
        let request = HistoryArchiveCaptureRequest::new(
            source.capture.principal(),
            HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                id.resource(),
                point.clone(),
            ),
            catalog.generation(),
            Utc::now() + TimeDelta::hours(1),
        );
        let review = source
            .storage
            .run_in_scope(
                work.permit().execution_scope().clone(),
                source
                    .storage
                    .review_history_archive_task(request, work.permit()),
            )
            .await
            .unwrap();
        assert_eq!(review.authorization(), source.capture.authorization());
        let read = || {
            HistoryArchiveRequest::collection(
                row.collection().id(),
                point.clone(),
                Utc::now() + TimeDelta::hours(1),
            )
        };
        assert!(matches!(
            HistoryArchiveQuery::capture(&denied, &subject, None, read()).await,
            Err(ApiError::Forbidden(_))
        ));
        assert_archived_row(&allowed, &subject, read(), row).await;
    }
    let before_erasure = archive_inventory(fixture, id).await;
    with_connection(admin, async |c| {
        sql_query(
            "DELETE FROM hubuum_control.history_archive_retired_sources WHERE publication_id=$1",
        )
        .bind::<sql_types::Uuid, _>(publication)
        .execute(c)
        .await
        .map_err(PostgresStorageError::from)
    })
    .await
    .unwrap();
    let audit = archive_inventory(fixture, id).await;
    assert_eq!(audit["settled_handoff"]["publication"], json!(publication));
    assert_eq!(
        audit["source_retirement"]["publication"],
        json!(publication)
    );
    assert_eq!(audit["source_retirement"]["authorization_retained"], false);
    assert_eq!(&audit["source_retirement"]["policy"], policy);
    assert!(audit["source_retirement"]["retired_at"].is_string());
    assert_eq!(
        audit["source_retirement"]["retired_at"],
        after_removal["source_retirement"]["retired_at"]
    );
    assert_ne!(
        audit["inventory_fingerprint"],
        before_erasure["inventory_fingerprint"]
    );
    let request = HistoryArchiveRequest::collection(
        row.collection().id(),
        HistoryArchivePoint::Exact {
            version: id.version(),
        },
        Utc::now() + TimeDelta::hours(1),
    );
    let HistoryArchiveAdmission::Captured(query) =
        HistoryArchiveQuery::capture(&allowed, &subject, None, request)
            .await
            .unwrap()
    else {
        panic!("Unexpected budget rejection")
    };
    let view = HistoryArchiveQuery::execute(*query, &allowed, &subject, None)
        .await
        .unwrap()
        .access(&allowed, &subject, None)
        .await
        .unwrap();
    assert_eq!(view.coverage(), HistoryArchiveCoverageState::Unavailable);
    assert!(view.row().is_none());
    source
        .storage
        .run_in_scope(scope, delete_backend_user(&source.storage, owner))
        .await;
    let drained = work
        .after_drained(ready(Ok(())), ready(Ok(())))
        .await
        .unwrap();
    source
        .storage
        .settle_history_producer(drained.producer())
        .await
        .unwrap();
    source
        .storage
        .settle_history_publication(drained.into_publication())
        .await
        .unwrap();
}

pub(super) async fn assert_archived_row(
    context: &AppContext,
    subject: &impl crate::traits::AuthzSubject,
    request: HistoryArchiveRequest,
    expected: &HistoryArchiveRow,
) {
    let HistoryArchiveAdmission::Captured(query) =
        HistoryArchiveQuery::capture(context, subject, None, request)
            .await
            .unwrap()
    else {
        panic!("Small retired source exceeded the archive budget")
    };
    let view = HistoryArchiveQuery::execute(*query, context, subject, None)
        .await
        .unwrap()
        .access(context, subject, None)
        .await
        .unwrap();
    assert_eq!(view.coverage(), HistoryArchiveCoverageState::Complete);
    assert_eq!(view.row(), Some(expected));
    view.finish_in_process(&storage_handle(context))
        .await
        .unwrap();
}
