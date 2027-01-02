//! The production login and logout endpoints run on each side of the restart.
//! Timeline preparation and access stay inside the private service.
use super::*;
use crate::services::archive::{
    HistoryArchiveTimeline, PreparedTimeline, TimelineCursor, TimelinePredicate,
};
use std::num::NonZeroUsize;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Continuation {
    username: String,
    previous_session: Uuid,
    id: Uuid,
    cursor: TimelineCursor,
    last_version: VersionIdentity,
    until: chrono::DateTime<Utc>,
}

async fn sign_in(
    context: &AppContext,
    username: &str,
) -> (Api, Login, actix_web::dev::ServerHandle) {
    let (origin, server) = http::listen(context.clone());
    let handle = server.handle();
    actix_web::rt::spawn(server);
    let api = Api::new(origin);
    let session = api.login(username).await;
    (api, session, handle)
}

#[actix_web::test]
async fn fresh_login_continues_the_original_timeline_after_api_restart() {
    let url = archive_test_runtime_database_url();
    with_isolated_archive_backend(StorageBackendKind::Postgres, &url, async |ctx| {
        enable_local_reader(ctx).await;
        let first = ctx.closed().await;
        let last = ctx.closed().await;
        let descriptor = ctx.descriptor(&last, false, vec![]).await;
        let processes =
            ArchiveProcesses::new(descriptor.location().identity().destination(), Utc::now());
        ctx.publish(descriptor).await;
        let storage = storage_handle(&ctx.context);
        let context = AppContext::new(
            storage.clone(),
            Arc::new(LocalPermissionBackend::new(storage, "admin".into())),
        );
        let username = ctx.subject.name();
        let (api, original, handle) = sign_in(&context, username).await;
        let subject = original.principal(&context).await;
        let window = HistoryArchiveCatalogWindow::new(
            ctx.resource,
            first.valid_from(),
            last.valid_to().unwrap(),
        )
        .unwrap();
        let prepared = HistoryArchiveTimeline::capture(
            &context,
            &subject,
            None,
            ctx.fixture.collection.id(),
            window,
            TimelinePredicate::All,
            Utc::now() + TimeDelta::hours(48),
        )
        .await
        .unwrap()
        .execute(&context, &subject, None)
        .await
        .unwrap();
        let page = prepared
            .page(&context, &subject, None, None, NonZeroUsize::MIN)
            .await
            .unwrap();
        assert_eq!(page.rows(), &[first]);
        let continuation = Continuation {
            username: username.to_owned(),
            previous_session: original.session_id(),
            id: page.request_id(),
            cursor: page.next_cursor().unwrap().clone(),
            last_version: last.identity().version(),
            until: page.available_until(),
        };
        prepared.checkpoint(&context, &subject, None).await.unwrap();
        api.logout(&original).await;
        assert_eq!(
            api.get("/api/v1/tasks", &original).await.status(),
            StatusCode::UNAUTHORIZED
        );
        handle.stop(true).await;
        // No bearer token, source material, runtime binding or task owner
        // crosses the process boundary.
        fs::write(
            processes.root.0.join("continuation"),
            serde_json::to_vec(&continuation).unwrap(),
        )
        .unwrap();
        processes.worker(RuntimePhase::ReadTimeline).await;
        assert_eq!(processes.dispatched_blocks(), 0);
    })
    .await;
}

pub(super) async fn resume(context: &AppContext, root: &Path) {
    let request: Continuation =
        serde_json::from_slice(&fs::read(root.join("continuation")).unwrap()).unwrap();
    let (api, fresh, handle) = sign_in(context, &request.username).await;
    assert_ne!(fresh.session_id(), request.previous_session);
    let subject = fresh.principal(context).await;
    let result = PreparedTimeline::reopen(context, &subject, None, request.id)
        .await
        .unwrap();
    let page = result
        .page(
            context,
            &subject,
            None,
            Some(&request.cursor),
            NonZeroUsize::MIN,
        )
        .await
        .unwrap();
    let [last] = page.rows() else {
        panic!("only the archived second version should remain")
    };
    assert_eq!(last.identity().version(), request.last_version);
    assert_eq!(page.request_id(), request.id);
    assert_eq!(page.available_until(), request.until);
    assert!(page.next_cursor().is_none());
    result.finish_in_process().await.unwrap();
    api.logout(&fresh).await;
    handle.stop(true).await;
}
