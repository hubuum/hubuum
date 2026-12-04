//! Exercise delayed retrieval across API and worker process restarts.
mod process;
use super::*;
use crate::permissions::LocalPermissionBackend;
use base64::{Engine, engine::general_purpose::STANDARD};
use hubuum_domain::TaskId;
use hubuum_storage_core::artifacts::{ArtifactCleanupBatch, ArtifactId};
use hubuum_storage_postgres::test_support::{IsolatedRestoreTarget, age_isolated_archive_wait};
use hubuum_storage_postgres::{PostgresPool, PostgresStorageError, with_connection};
use process::{ArchiveProcesses, RuntimePhase};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::time::Duration;

#[derive(Deserialize)]
struct Login {
    session_id: uuid::Uuid,
    access_token: String,
}

#[derive(Deserialize)]
struct Reference {
    id: TaskId,
    task_identity: TaskIdentity,
}

struct Api {
    client: Client,
    origin: String,
}

impl Api {
    fn new(origin: String) -> Self {
        Self {
            client: Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(30))
                .build()
                .unwrap(),
            origin,
        }
    }

    async fn login(&self, name: &str) -> Login {
        let credentials =
            json!({"client_id": "archive-reconnect", "name": name, "password": "testpassword"});
        self.client
            .post(format!("{}/api/v1/auth/login", self.origin))
            .json(&credentials)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    async fn get(&self, path: &str, session: &Login) -> reqwest::Response {
        self.client
            .get(format!("{}{path}", self.origin))
            .bearer_auth(&session.access_token)
            .send()
            .await
            .unwrap()
    }

    async fn submit_and_logout(
        &self,
        name: &str,
        query: &HistoryArchiveTaskQuery,
    ) -> (Login, Reference) {
        let session = self.login(name).await;
        let submission = self
            .client
            .post(format!("{}/api/v1/archive-queries", self.origin))
            .bearer_auth(&session.access_token)
            .header("Idempotency-Key", prefix("delayed_reconnect"))
            .json(query)
            .send()
            .await
            .unwrap();
        let status = submission.status();
        let body = submission.bytes().await.unwrap();
        assert_eq!(
            status,
            StatusCode::ACCEPTED,
            "{}",
            String::from_utf8_lossy(&body)
        );
        let reference = serde_json::from_slice(&body).unwrap();
        let logout = self
            .client
            .post(format!("{}/api/v1/auth/logout", self.origin))
            .bearer_auth(&session.access_token)
            .send()
            .await
            .unwrap();
        assert_eq!(logout.status(), StatusCode::OK);
        (session, reference)
    }

    async fn discover(
        &self,
        original: &Login,
        username: &str,
        reference: &Reference,
    ) -> reqwest::Response {
        let uuid = uuid::Uuid::from_bytes(*reference.task_identity.as_bytes());
        let path = format!("/api/v1/tasks?task_identity={uuid}");
        assert_eq!(
            self.get(&path, original).await.status(),
            StatusCode::UNAUTHORIZED
        );
        let fresh = self.login(username).await;
        assert_ne!(fresh.session_id, original.session_id);
        let tasks: Vec<serde_json::Value> = self
            .get(&path, &fresh)
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let [task] = tasks.as_slice() else {
            panic!("expected exactly the original task")
        };
        assert_eq!(task["id"], json!(reference.id));
        assert_eq!(task["task_identity"], json!(reference.task_identity));
        assert_eq!(task["status"], "succeeded");
        self.get(task["links"]["archive_output"].as_str().unwrap(), &fresh)
            .await
    }
}

#[actix_web::test]
async fn fresh_login_discovers_and_downloads_the_delayed_result() {
    reconnect(TimeDelta::zero()).await;
}

#[actix_web::test]
#[ignore = "requires a dedicated PostgreSQL fixture and 48 elapsed hours or synchronized test clocks"]
async fn next_day_login_downloads_the_original_delayed_result() {
    reconnect(TimeDelta::hours(25)).await;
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

struct ParkedArchive {
    processes: ArchiveProcesses,
    source: HistoryArchiveRetrievalSource,
    version: VersionIdentity,
    original: Login,
    reference: Reference,
    release: chrono::DateTime<Utc>,
    pool: PostgresPool,
}

async fn with_parked_archive(test: impl AsyncFnOnce(&TestContext, ParkedArchive)) {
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
        let changed = ctx
            .storage
            .reset_local_password(StorageLocalPasswordReset::new(
                username,
                crate::tests::TEST_USER_PASSWORD_HASH.as_str(),
                EventContext::system(),
            ))
            .await
            .unwrap()
            .into_value();
        assert_eq!(changed, 1);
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
        let (source, point) = published(ctx).await;
        let HistoryArchivePoint::Exact { version } = point else {
            unreachable!()
        };
        let release = Utc::now();
        let processes = ArchiveProcesses::new(source.reference().identity().destination(), release);
        let query = HistoryArchiveTaskQuery::new(ctx.fixture.collection.id(), point);
        let (original, reference) = processes
            .with_api(RuntimePhase::Submit, async |api| {
                api.submit_and_logout(username, &query).await
            })
            .await;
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

        test(
            ctx,
            ParkedArchive {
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

async fn reconnect(delay: TimeDelta) {
    with_parked_archive(async |ctx, parked| {
        let ParkedArchive {
            processes,
            source,
            version,
            original,
            reference,
            release,
            pool,
        } = parked;
        let username = ctx.subject.name();
        processes.worker(RuntimePhase::Deliver(reference.id)).await;
        assert_eq!(
            processes.dispatched_blocks(),
            source.manifest().block_count() as usize
        );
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
                let output = api.discover(&original, username, &reference).await;
                assert_eq!(output.status(), StatusCode::OK);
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
                    let path =
                        crate::models::task::TaskLinks::archive_output(reference.task_identity);
                    let response = api.get(&path, &fresh).await;
                    assert_eq!(response.status(), StatusCode::NOT_FOUND);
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
                source.manifest().block_count() as usize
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
        let ParkedArchive {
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
                let path = crate::models::task::TaskLinks::archive_output(reference.task_identity);
                let response = api.get(&path, &fresh).await;
                assert_eq!(
                    response.status(),
                    match revoke_at {
                        RevokeAt::WhileWaiting => StatusCode::NOT_FOUND,
                        RevokeAt::AfterPublication => StatusCode::FORBIDDEN,
                    }
                );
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
        let ParkedArchive {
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
                for _ in 0..2 {
                    let response = api
                        .client
                        .post(format!("{}{cancel_path}", api.origin))
                        .bearer_auth(&session.access_token)
                        .json(&json!({}))
                        .send()
                        .await
                        .unwrap();
                    assert_eq!(response.status(), StatusCode::OK);
                    let task: serde_json::Value = response.json().await.unwrap();
                    assert_eq!(task["task_identity"], json!(reference.task_identity));
                    assert_eq!(task["status"], "cancelled");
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
        let ParkedArchive {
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
