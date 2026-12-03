//! Exercise delayed retrieval through two independent loopback API listeners.
use super::*;
use crate::middlewares::{actor_context, history_publication, reject_during_maintenance};
use actix_web::{App, HttpServer, middleware::from_fn, web};
use base64::{Engine, engine::general_purpose::STANDARD};
use hubuum_domain::TaskId;
use hubuum_storage_core::artifacts::{ArtifactCleanupBatch, ArtifactId};
use hubuum_storage_postgres::test_support::{IsolatedRestoreTarget, age_isolated_archive_wait};
use hubuum_storage_postgres::{PostgresPool, PostgresStorageError, with_connection};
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

async fn with_api<T>(context: AppContext, request: impl AsyncFnOnce(&Api) -> T) -> T {
    let server = HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(context.clone()))
            .wrap(from_fn(actor_context))
            .wrap(from_fn(history_publication::transmit))
            .wrap(from_fn(reject_during_maintenance))
            .configure(crate::api::config)
    })
    .on_connect(history_publication::on_connect)
    .disable_signals()
    .workers(1)
    .bind(("127.0.0.1", 0))
    .unwrap();
    let origin = format!("http://{}", server.addrs()[0]);
    let server = server.run();
    let handle = server.handle();
    let server = actix_web::rt::spawn(server);
    let api = Api {
        client: Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap(),
        origin,
    };
    let outcome = AssertUnwindSafe(request(&api)).catch_unwind().await;
    drop(api);
    handle.stop(true).await;
    server.await.unwrap().unwrap();
    match outcome {
        Ok(result) => result,
        Err(panic) => resume_unwind(panic),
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

async fn reconnect(delay: TimeDelta) {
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
        let (source, point) = published(ctx).await;
        let HistoryArchivePoint::Exact { version } = point else {
            unreachable!()
        };
        let release = Utc::now();
        let requests = Arc::new(DelayedRetrievals {
            ready_at: release,
            issued: Default::default(),
        });
        let context_for = |runtime: &RuntimeRegistration, reply| {
            let storage = ctx.storage.clone().with_runtime_owner(runtime.owner());
            let provider = DelayedArchiveProvider {
                requests: requests.clone(),
                store: storage.artifact_store(),
                reply,
            };
            task_reader_context(ctx, storage).with_archive_retrieval_provider(
                source.reference().identity().destination(),
                Arc::new(provider),
            )
        };

        let api_runtime = ctx.storage.register_runtime().await.unwrap();
        let submitting = context_for(
            &api_runtime,
            ProviderReply::At(release - TimeDelta::minutes(1)),
        );
        let query = HistoryArchiveTaskQuery::new(ctx.fixture.collection.id(), point);
        let (original, reference) = with_api(submitting, async |api| {
            api.submit_and_logout(username, &query).await
        })
        .await;
        ctx.storage.unregister_runtime(api_runtime).await.unwrap();
        assert_eq!(
            requests.issued.lock().unwrap().len(),
            source.manifest().block_count() as usize
        );

        let (queued, _) = ctx
            .storage
            .get_task_access(reference.id)
            .await
            .unwrap()
            .into_parts();
        let runtime = ctx.storage.register_runtime().await.unwrap();
        let worker = context_for(&runtime, ProviderReply::At(release - TimeDelta::minutes(1)));
        let waiting = process_archive_request(ctx, &worker, &queued).await;
        assert_eq!(waiting.status(), StorageTaskStatus::Waiting);
        ctx.storage.unregister_runtime(runtime).await.unwrap();
        age_isolated_archive_wait(
            &pool,
            &isolated,
            reference.task_identity,
            HistoryArchiveRetrievalObservation::Restoring,
            1,
        )
        .await
        .unwrap();

        let runtime = ctx.storage.register_runtime().await.unwrap();
        let worker = context_for(&runtime, ProviderReply::At(release));
        let finished = process_archive_request(ctx, &worker, &waiting).await;
        assert_eq!(
            finished.status(),
            StorageTaskStatus::Succeeded,
            "{:?}",
            finished.summary()
        );
        ctx.storage.unregister_runtime(runtime).await.unwrap();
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
        let runtime = ctx.storage.register_runtime().await.unwrap();
        let reading =
            task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
        with_api(reading, async |api| {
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
        ctx.storage.unregister_runtime(runtime).await.unwrap();
        if !delay.is_zero() {
            wait_until(publication.expires_at(), &pool).await;
            let runtime = ctx.storage.register_runtime().await.unwrap();
            let reading =
                task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
            with_api(reading, async |api| {
                let fresh = api.login(username).await;
                let path = crate::models::task::TaskLinks::archive_output(reference.task_identity);
                let response = api.get(&path, &fresh).await;
                assert_eq!(response.status(), StatusCode::NOT_FOUND);
            })
            .await;
            ctx.storage.unregister_runtime(runtime).await.unwrap();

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
