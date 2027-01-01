//! Exercise warm preparation and delayed retrieval across API and worker restarts.
mod process;
use super::super::super::http::{self, Api, Login, Reference};
use super::*;
use crate::permissions::LocalPermissionBackend;
use crate::services::archive::ARCHIVE_EXAMPLES;
use base64::{Engine, engine::general_purpose::STANDARD};
use hubuum_domain::TaskId;
use hubuum_storage_core::artifacts::{ArtifactCleanupBatch, ArtifactId};
use hubuum_storage_postgres::test_support::{IsolatedRestoreTarget, age_isolated_archive_wait};
use hubuum_storage_postgres::{PostgresPool, PostgresStorageError, with_connection};
use process::{ArchiveProcesses, RuntimePhase};
use reqwest::StatusCode;
use sha2::{Digest, Sha256};
use std::time::Duration;

#[derive(Clone, Copy)]
enum Preparation {
    Warm,
    Provider,
}

#[actix_web::test]
async fn fresh_login_discovers_warm_result_prepared_after_logout() {
    reconnect(Preparation::Warm, TimeDelta::zero()).await;
}

#[actix_web::test]
async fn fresh_login_discovers_and_downloads_the_delayed_result() {
    reconnect(Preparation::Provider, TimeDelta::zero()).await;
}

#[actix_web::test]
#[ignore = "requires a dedicated PostgreSQL fixture and 48 elapsed hours or synchronized test clocks"]
async fn next_day_login_downloads_the_original_warm_result() {
    reconnect(Preparation::Warm, TimeDelta::hours(25)).await;
}

#[actix_web::test]
#[ignore = "requires a dedicated PostgreSQL fixture and 48 elapsed hours or synchronized test clocks"]
async fn next_day_login_downloads_the_original_delayed_result() {
    reconnect(Preparation::Provider, TimeDelta::hours(25)).await;
}

async fn wait_until(when: chrono::DateTime<Utc>, pool: &PostgresPool) {
    use diesel::{dsl::sql, select, sql_types::Timestamptz};
    use diesel_async::RunQueryDsl;

    // Only advance an isolated fixture's wall clocks between API/worker lifetimes.
    // This also runs unchanged against real elapsed time.
    eprintln!("Waiting for archive qualification clock {when}");
    while Utc::now() < when {
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let database_now = with_connection(pool, async |connection| {
        Ok::<_, PostgresStorageError>(
            select(sql::<Timestamptz>("clock_timestamp()"))
                .get_result::<chrono::DateTime<Utc>>(connection)
                .await?,
        )
    })
    .await
    .unwrap();
    assert!(
        database_now >= when,
        "PostgreSQL clock is still {database_now}"
    );
    assert!((Utc::now() - database_now).abs() < TimeDelta::seconds(5));
}

async fn physical_blocks(pool: &PostgresPool, artifact: ArtifactId) -> i64 {
    use diesel::{ExpressionMethods, QueryDsl};
    use diesel_async::RunQueryDsl;
    use hubuum_storage_postgres::schema::artifact_chunks;

    with_connection(pool, async |connection| {
        Ok::<_, PostgresStorageError>(
            artifact_chunks::table
                .filter(
                    artifact_chunks::artifact_id.eq(uuid::Uuid::from_bytes(*artifact.as_bytes())),
                )
                .count()
                .get_result(connection)
                .await?,
        )
    })
    .await
    .unwrap()
}

struct SubmittedArchive {
    processes: ArchiveProcesses,
    source: HistoryArchiveRetrievalSource,
    version: VersionIdentity,
    original: Login,
    reference: Reference,
    release: chrono::DateTime<Utc>,
    pool: PostgresPool,
}

async fn enable_local_reader(ctx: &TestContext) {
    http::enable_password(&ctx.storage, ctx.subject.name()).await;
    ctx.storage
        .apply_local_collection_grant(StorageAuthorizationGrantMutation::new(
            StorageAuthorizationGrantKey::new(
                ctx.fixture.collection.id(),
                ctx.fixture.owned_group.as_ref().unwrap().id(),
            ),
            [StorageAuthorizationPermission::ReadCollection],
            false,
            EventContext::system(),
        ))
        .await
        .unwrap()
        .into_value();
}

async fn with_parked_archive(test: impl AsyncFnOnce(&TestContext, SubmittedArchive)) {
    with_archive_request(Preparation::Provider, test).await;
}

async fn with_archive_request(
    preparation: Preparation,
    test: impl AsyncFnOnce(&TestContext, SubmittedArchive),
) {
    let runtime_url = crate::test_support::archive_test_runtime_database_url();
    let migration_url = crate::test_support::archive_test_migration_database_url();
    let isolated = IsolatedRestoreTarget::new(
        &migration_url,
        &hubuum_storage_postgres::test_support::integration_test_database_url(),
    )
    .unwrap();
    let pool = crate::test_support::postgres_test_pool(&migration_url, 2);
    with_isolated_archive_backend(StorageBackendKind::Postgres, &runtime_url, async |ctx| {
        let username = ctx.subject.name();
        enable_local_reader(ctx).await;
        let (source, point) = published(ctx).await;
        let HistoryArchivePoint::Exact { version } = point else {
            unreachable!()
        };
        let release = Utc::now();
        let processes = ArchiveProcesses::new(source.reference().identity().destination(), release);
        let query = HistoryArchiveTaskQuery::new(ctx.fixture.collection.id(), point);
        let phase = match preparation {
            Preparation::Warm => RuntimePhase::Read,
            Preparation::Provider => RuntimePhase::Submit,
        };
        let (original, reference) = processes
            .with_api(phase, async |api| {
                api.submit_and_logout(username, &query).await
            })
            .await;
        // The submitting session and API process have both ended. Warm work
        // stays queued until its first claim, without a provider checkpoint.
        if matches!(preparation, Preparation::Provider) {
            assert_eq!(
                processes.dispatched_blocks(),
                source.manifest().block_count() as usize
            );
            processes.worker(RuntimePhase::Park(reference.id)).await;
            age_isolated_archive_wait(
                &pool,
                &isolated,
                reference.task_identity,
                HistoryArchiveRetrievalObservation::Restoring,
                1,
            )
            .await
            .unwrap();
        }

        test(
            ctx,
            SubmittedArchive {
                processes,
                source,
                version,
                original,
                reference,
                release,
                pool,
            },
        )
        .await;
    })
    .await;
}

async fn reconnect(preparation: Preparation, delay: TimeDelta) {
    with_archive_request(preparation, async |ctx, submitted| {
        let SubmittedArchive {
            processes,
            source,
            version,
            original,
            reference,
            release,
            pool,
        } = submitted;
        let username = ctx.subject.name();
        match preparation {
            Preparation::Warm => {
                processes
                    .worker(RuntimePhase::PrepareWarm(reference.id))
                    .await;
                assert_eq!(processes.dispatched_blocks(), 0);
                let inventory = pin_operator(ctx)
                    .history_archive_copy_history(
                        StorageRecordIdentity::new(ctx.resource, version),
                        ctx.permit.fence(),
                    )
                    .await
                    .unwrap();
                assert!(inventory.retrieval_attempts().is_empty());
                let scope = Some(ctx.fixture.collection.id());
                let stable = reference.task_identity;
                let waits =
                    request_audit_facts(ctx, stable, "lifecycle.data_request.provider_wait", scope)
                        .await;
                assert!(waits.is_empty());
                let facts =
                    request_audit_facts(ctx, stable, "lifecycle.data_request.preparing", scope)
                        .await;
                let [prepared] = facts.as_slice() else {
                    panic!("expected one direct preparation")
                };
                assert_eq!(prepared["operation_revision"], "2");
                assert_eq!(
                    prepared["attribution"]["initiator_principal_uuid"],
                    json!(ctx.principal)
                );
            }
            Preparation::Provider => {
                processes.worker(RuntimePhase::Deliver(reference.id)).await;
                assert_eq!(
                    processes.dispatched_blocks(),
                    source.manifest().block_count() as usize
                );
            }
        }
        let publication = ctx
            .with_archive(ctx.storage.history_archive_task_result(
                reference.task_identity,
                ctx.principal,
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            publication.expires_at() - publication.ready_at(),
            TimeDelta::hours(48)
        );

        assert_ne!(source.reference(), publication.reference());
        let store = ctx.storage.artifact_store();
        let original_digest = *ctx
            .with_archive(hubuum_artifacts::ArtifactReader::open(
                store.as_ref(),
                publication.reference(),
            ))
            .await
            .unwrap()
            .manifest()
            .stream_digest();
        if !delay.is_zero() {
            wait_until(publication.ready_at() + delay, &pool).await;
            assert!(Utc::now() > publication.ready_at() + TimeDelta::hours(24));
            assert!(Utc::now() > release + TimeDelta::hours(1));
        }
        processes
            .with_api(RuntimePhase::Read, async |api| {
                // Discover the request without a saved task ID. Compare the
                // returned identity with the receipt only after discovery.
                let output = api
                    .discover_from(
                        "/api/v1/tasks?kind=archive_query",
                        &original,
                        username,
                        &reference,
                    )
                    .await;
                assert_eq!(output.status(), StatusCode::OK);
                for header in ["cache-control", "content-encoding", "accept-ranges"] {
                    assert_eq!(
                        output.headers()[header].to_str().unwrap(),
                        ARCHIVE_EXAMPLES["download_headers"][header]
                    );
                }
                for (header, expected) in [
                    ("x-hubuum-result-ready-at", publication.ready_at()),
                    ("x-hubuum-result-expires-at", publication.expires_at()),
                ] {
                    assert_eq!(
                        chrono::DateTime::parse_from_rfc3339(
                            output.headers()[header].to_str().unwrap()
                        )
                        .unwrap(),
                        expected
                    );
                }
                let digest = output.headers()["content-digest"]
                    .to_str()
                    .unwrap()
                    .to_owned();
                let bytes = output.bytes().await.unwrap();
                assert_eq!(<[u8; 32]>::from(Sha256::digest(&bytes)), original_digest);
                assert_eq!(
                    digest,
                    format!("sha-256=:{}:", STANDARD.encode(original_digest))
                );
                let document: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(document["row"]["version"], json!(version));
                assert_eq!(document["capture_id"], json!(reference.task_identity));
            })
            .await;
        if !delay.is_zero() {
            wait_until(publication.expires_at(), &pool).await;
            processes
                .with_api(RuntimePhase::Read, async |api| {
                    let fresh = api.login(username).await;
                    let task: serde_json::Value = api
                        .get(&format!("/api/v1/tasks/{}", reference.id.id()), &fresh)
                        .await
                        .error_for_status()
                        .unwrap()
                        .json()
                        .await
                        .unwrap();
                    assert_eq!(
                        task["archive_result"],
                        json!({"state":"expired","expires_at":publication.expires_at()})
                    );
                    let path =
                        crate::models::task::TaskLinks::archive_output(reference.task_identity);
                    let response = api.get(&path, &fresh).await;
                    assert_eq!(response.status(), StatusCode::NOT_FOUND);
                    assert_eq!(
                        ARCHIVE_EXAMPLES["invalidation"]["result_expired"],
                        json!({"method": "GET", "status": response.status().as_u16()})
                    );
                })
                .await;

            // HTTP expiry hides the result before the worker removes its bytes.
            let operator = pin_operator(ctx);
            let target = StorageRecordIdentity::new(ctx.resource, version);
            let inventory = || operator.history_archive_copy_history(target, ctx.permit.fence());
            let expired_copy = publication.reference().identity().artifact();
            let before = inventory().await.unwrap();
            assert_eq!(before.result_copies(), &[expired_copy]);
            assert_eq!(
                before.retrieval_attempts().len(),
                match preparation {
                    Preparation::Warm => 0,
                    Preparation::Provider => source.manifest().block_count() as usize,
                }
            );
            let stored_blocks = physical_blocks(&pool, expired_copy).await;
            assert!(stored_blocks > 0);
            for _ in 0..64 {
                if inventory().await.unwrap().result_copies().is_empty() {
                    break;
                }
                assert_ne!(
                    store.cleanup_batch().await.unwrap(),
                    ArtifactCleanupBatch::Idle
                );
            }
            let after = inventory().await.unwrap();
            assert!(after.result_copies().is_empty());
            assert_eq!(before.retrieval_attempts(), after.retrieval_attempts());
            assert_eq!(physical_blocks(&pool, expired_copy).await, 0);
            assert_ne!(
                before.inventory_fingerprint(),
                after.inventory_fingerprint()
            );
            assert_eq!(before.locations(), after.locations());
            assert_eq!(after.current_location(), Some(source.reference()));
            ctx.with_archive(hubuum_artifacts::verify(store.as_ref(), source.manifest()))
                .await
                .unwrap();
        }
    })
    .await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RevokeAt {
    WhileWaiting,
    AfterPublication,
}

#[rstest]
#[case::before_worker_publication(RevokeAt::WhileWaiting)]
#[case::before_fresh_download(RevokeAt::AfterPublication)]
#[actix_web::test]
async fn delayed_result_rechecks_revoked_access_across_processes(#[case] revoke_at: RevokeAt) {
    with_parked_archive(async |ctx, parked| {
        let SubmittedArchive {
            processes,
            source,
            version,
            reference,
            ..
        } = parked;
        let result = || {
            ctx.with_archive(ctx.storage.history_archive_task_result(
                reference.task_identity,
                ctx.principal,
                &ctx.archive_permit,
            ))
        };
        let operator = pin_operator(ctx);
        let target = StorageRecordIdentity::new(ctx.resource, version);
        let inventory = || operator.history_archive_copy_history(target, ctx.permit.fence());
        let waiting = inventory().await.unwrap();
        let blocks = source.manifest().block_count() as usize;
        assert!(blocks > 0);
        assert_eq!(waiting.retrieval_attempts().len(), blocks);
        if revoke_at == RevokeAt::AfterPublication {
            processes.worker(RuntimePhase::Deliver(reference.id)).await;
        }
        let published = result().await.unwrap();
        assert_eq!(published.is_some(), revoke_at == RevokeAt::AfterPublication);
        ctx.storage
            .remove_group_member(
                ctx.user.principal_id,
                ctx.fixture.owned_group.as_ref().unwrap().id(),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
        if revoke_at == RevokeAt::WhileWaiting {
            processes
                .worker(RuntimePhase::FailWaiting(reference.id))
                .await;
        }
        assert_eq!(result().await.unwrap(), published);
        let after = inventory().await.unwrap();
        assert_eq!(after.retrieval_attempts(), waiting.retrieval_attempts());
        assert_eq!(
            after.result_copies().len(),
            usize::from(published.is_some())
        );
        assert_eq!(processes.dispatched_blocks(), blocks);
        processes
            .with_api(RuntimePhase::Read, async |api| {
                let fresh = api.login(ctx.subject.name()).await;
                // The submitter still owns the task. Only access to the source was revoked.
                let task = api
                    .get(&format!("/api/v1/tasks/{}", reference.id.id()), &fresh)
                    .await;
                assert_eq!(task.status(), StatusCode::OK);
                let task: serde_json::Value = task.json().await.unwrap();
                assert_eq!(task["task_identity"], json!(reference.task_identity));
                assert!(task.get("archive_result").is_none());
                let path = crate::models::task::TaskLinks::archive_output(reference.task_identity);
                let response = api.get(&path, &fresh).await;
                assert_eq!(
                    response.status(),
                    match revoke_at {
                        RevokeAt::WhileWaiting => StatusCode::NOT_FOUND,
                        RevokeAt::AfterPublication => StatusCode::FORBIDDEN,
                    }
                );
                if revoke_at == RevokeAt::AfterPublication {
                    assert_eq!(
                        ARCHIVE_EXAMPLES["invalidation"]["access_revoked"],
                        json!({"method": "GET", "status": response.status().as_u16()})
                    );
                }
                assert!(response.headers().get("content-digest").is_none());
                let body: serde_json::Value = response.json().await.unwrap();
                assert!(body["error"].is_string());
                assert!(body.get("row").is_none());
            })
            .await;
    })
    .await;
}

#[actix_web::test]
async fn cancelling_a_parked_task_still_delivers_the_shared_retrieval_to_its_other_task() {
    with_parked_archive(async |ctx, parked| {
        let SubmittedArchive {
            processes,
            source,
            version,
            reference,
            ..
        } = parked;
        let name = ctx.subject.name();
        let target = StorageRecordIdentity::new(ctx.resource, version);
        let operator = pin_operator(ctx);
        let inventory = || operator.history_archive_copy_history(target, ctx.permit.fence());
        let before = inventory().await.unwrap();
        let blocks = source.manifest().block_count() as usize;
        assert!(blocks > 0);
        assert_eq!(before.retrieval_attempts().len(), blocks);

        let query = HistoryArchiveTaskQuery::new(
            ctx.fixture.collection.id(),
            HistoryArchivePoint::Exact { version },
        );
        let (original, other) = processes
            .with_api(RuntimePhase::Submit, async |api| {
                api.submit_and_logout(name, &query).await
            })
            .await;
        assert_ne!(other.task_identity, reference.task_identity);
        let cancel_path = format!("/api/v1/tasks/{}/cancel", reference.id.id());
        let cancelled_output =
            crate::models::task::TaskLinks::archive_output(reference.task_identity);
        processes
            .with_api(RuntimePhase::Read, async |api| {
                let session = api.login(name).await;
                let waiting: serde_json::Value = api
                    .get(&format!("/api/v1/tasks/{}", reference.id.id()), &session)
                    .await
                    .error_for_status()
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                let progress = &waiting["progress"]["observation"];
                assert_eq!(progress["wait_reason"], "awaiting_resume");
                assert_eq!(progress["wait_operation"], "archive_retrieval");
                for _ in 0..2 {
                    let response = api.cancel(&cancel_path, &session).await;
                    assert_eq!(response.status(), StatusCode::OK);
                    let task: serde_json::Value = response.json().await.unwrap();
                    assert_eq!(task["task_identity"], json!(reference.task_identity));
                    assert_eq!(task["status"], "cancelled");
                    assert_eq!(task["archive_result"], json!({"state":"not_produced"}));
                }
                assert_eq!(
                    api.get(&cancelled_output, &session).await.status(),
                    StatusCode::NOT_FOUND
                );
            })
            .await;

        processes
            .worker(RuntimePhase::DeliverQueued(other.id))
            .await;
        processes
            .with_api(RuntimePhase::Read, async |api| {
                let output = api.discover(&original, name, &other).await;
                assert_eq!(output.status(), StatusCode::OK);
                let document: serde_json::Value = output.json().await.unwrap();
                assert_eq!(document["row"]["version"], json!(version));
                assert_eq!(document["capture_id"], json!(other.task_identity));
                let session = api.login(name).await;
                assert_eq!(
                    api.get(&cancelled_output, &session).await.status(),
                    StatusCode::NOT_FOUND
                );
            })
            .await;
        let after = inventory().await.unwrap();
        assert_eq!(after.retrieval_attempts(), before.retrieval_attempts());
        assert_eq!(after.result_copies().len(), 1);
        assert_eq!(processes.dispatched_blocks(), blocks);
    })
    .await;
}

#[actix_web::test]
#[ignore = "requires a dedicated PostgreSQL fixture and 48 elapsed hours or synchronized test clocks"]
async fn a_restarted_worker_cannot_deliver_after_the_original_archive_request_expires() {
    with_parked_archive(async |ctx, parked| {
        let SubmittedArchive {
            processes,
            source,
            reference,
            pool,
            version,
            ..
        } = parked;
        let storage = storage_handle(&ctx.context);
        let permissions = Arc::new(LocalPermissionBackend::new(storage.clone(), "admin".into()));
        let context = AppContext::new(storage, permissions);
        let id = uuid::Uuid::from_bytes(*reference.task_identity.as_bytes());
        let inspect = || {
            HistoryArchiveQuery::retrieval_status(
                &context,
                &ctx.subject,
                None,
                id,
                ctx.archive_work.as_ref().unwrap(),
            )
        };
        let waiting = inspect().await.unwrap();
        assert_eq!(waiting.state(), HistoryArchiveRetrievalState::Waiting);
        let until = waiting.request_expires_at();
        assert_eq!(until - waiting.captured_at(), TimeDelta::hours(48));
        let target = StorageRecordIdentity::new(ctx.resource, version);
        let operator = pin_operator(ctx);
        let inventory = || operator.history_archive_copy_history(target, ctx.permit.fence());
        let before = inventory().await.unwrap();

        wait_until(until, &pool).await;
        let status = inspect().await.unwrap();
        assert_eq!(status.state(), HistoryArchiveRetrievalState::SourceExpired);
        assert_eq!(status.request_expires_at(), until);
        assert!(status.source_readable_until().is_none());
        processes
            .worker(RuntimePhase::FailWaiting(reference.id))
            .await;
        processes
            .with_api(RuntimePhase::Read, async |api| {
                let session = api.login(ctx.subject.name()).await;
                let response = api
                    .get(&format!("/api/v1/tasks/{}", reference.id.id()), &session)
                    .await;
                assert_eq!(response.status(), StatusCode::OK);
                let task: serde_json::Value = response.json().await.unwrap();
                assert_eq!(task["status"], "failed");
                let path = crate::models::task::TaskLinks::archive_output(reference.task_identity);
                let response = api.get(&path, &session).await;
                assert_eq!(response.status(), StatusCode::NOT_FOUND);
                assert!(response.headers().get("content-digest").is_none());
            })
            .await;
        let after = inventory().await.unwrap();
        assert!(after.result_copies().is_empty());
        assert_eq!(after.retrieval_attempts(), before.retrieval_attempts());
        assert_eq!(
            processes.dispatched_blocks(),
            source.manifest().block_count() as usize
        );
    })
    .await;
}
