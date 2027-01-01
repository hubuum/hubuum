//! A lost reply or a temporary change in protection cannot authorize another edit.
use super::*;
use crate::models::history_lifecycle::HistoryPolicyScopeRequest;
use actix_web::{App, http::StatusCode, test, web};
use hubuum_domain::GroupId;
use hubuum_events_core::EventContext;
use hubuum_storage_core::{GroupMembershipStorage, StorageUserCreate, UserStorage};
use serde_json::{Value, json};

async fn other_admin(fixture: &Fixture) -> String {
    let storage = storage_handle(&fixture.context);
    let event = EventContext::system();
    let user = storage
        .create_user(StorageUserCreate::new(
            None,
            "other-reviewer",
            "test-hash",
            None,
            None,
            event.clone(),
        ))
        .await
        .unwrap()
        .into_value();
    let id = PrincipalId::new(user.into_parts().id().id()).unwrap();
    let _ = storage
        .add_group_member(id, GroupId::new(1).unwrap(), &event)
        .await
        .unwrap();
    fixture.bearer_for(id, false).await
}

async fn create_and_release_hold(fixture: &Fixture) {
    let identity = Uuid::new_v4();
    create_hold(
        &fixture.context,
        &fixture.admin,
        &fixture.options,
        HistoryRetentionHoldRequest {
            identity,
            family: StorageIdentityHistoryKind::Object,
            scope: HistoryPolicyScopeRequest::Deployment,
            expected_authority_revision: HistoryAuthorityRevision::new(0).unwrap(),
            expires_at: None,
        },
    )
    .await
    .unwrap();
    release_hold(
        &fixture.context,
        &fixture.admin,
        &fixture.options,
        identity,
        HistoryAuthorityRevision::new(1).unwrap(),
    )
    .await
    .unwrap();
}

#[derive(Clone, Copy)]
enum Attempt {
    LostReply,
    ChangedBinding,
    OtherAdmin,
    UnknownReview,
    ReleasedHold,
}

#[rstest::rstest]
#[case::lost_reply(Attempt::LostReply, StatusCode::CONFLICT, "stale_preview")]
#[case::changed_binding(Attempt::ChangedBinding, StatusCode::CONFLICT, "preview_mismatch")]
#[case::other_admin(Attempt::OtherAdmin, StatusCode::NOT_FOUND, "preview_not_found")]
#[case::unknown_review(Attempt::UnknownReview, StatusCode::NOT_FOUND, "preview_not_found")]
#[case::released_hold(Attempt::ReleasedHold, StatusCode::CONFLICT, "stale_preview")]
#[actix_web::test]
async fn invalidated_review_preserves_protected_authority(
    #[case] attempt: Attempt,
    #[case] status: StatusCode,
    #[case] reason: &str,
) {
    // Check the bounded API error labels even when this test runs in isolation.
    crate::observability::metrics::init().unwrap();
    let fixture = Fixture::new().await;
    let issued = preview(&fixture.context, &fixture.admin, fixture.proposal())
        .await
        .unwrap();
    if matches!(attempt, Attempt::ReleasedHold) {
        // The policy revision and active hold set both return to the original
        // values. The review must still detect the intervening authority change.
        create_and_release_hold(&fixture).await;
    } else {
        apply(
            &fixture.context,
            &fixture.admin,
            &fixture.options,
            HistoryPolicyApplyRequest::new(
                issued.proposal().clone(),
                Some(issued.reference().clone()),
            ),
        )
        .await
        .unwrap();
    }
    let mut body = json!({"proposal": issued.proposal(), "review": issued.reference()});
    match attempt {
        Attempt::UnknownReview => body["review"]["preview_id"] = json!(Uuid::new_v4()),
        Attempt::ChangedBinding => body["proposal"]["binding"] = json!({"kind": "disabled_expiry"}),
        _ => {}
    }
    let bearer = if matches!(attempt, Attempt::OtherAdmin) {
        other_admin(&fixture).await
    } else {
        fixture.bearer(false).await
    };
    let storage = storage_handle(&fixture.context);
    let before = storage.capture_history_lifecycle().await.unwrap();
    let app = test::init_service(
        App::new()
            .app_data(web::Data::new(fixture.context.clone()))
            .configure(crate::api::config),
    )
    .await;
    let response = test::TestRequest::put()
        .uri("/api/v1/admin/history-lifecycle/policies")
        .insert_header(("Authorization", format!("Bearer {bearer}")))
        .set_json(body)
        .send_request(&app)
        .await;
    assert_eq!(response.status(), status);
    assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
    let rejected: Value = test::read_body_json(response).await;
    assert_eq!(rejected["reason"], reason);
    assert_eq!(
        storage.capture_history_lifecycle().await.unwrap().control(),
        before.control()
    );
    let protected = session(&fixture.options).await.unwrap();
    assert_eq!(
        protected.checkpoint().history_lifecycle(),
        Some(before.control().authority())
    );
}

#[rstest::rstest]
#[case::before_commit(false, "protected")]
#[case::after_commit(true, "pending")]
#[actix_web::test]
async fn policy_protection_failure_requires_inspection_before_retry(
    #[case] after_commit: bool,
    #[case] protection: &str,
) {
    crate::observability::metrics::init().unwrap();
    let observer = Arc::new(HideRecovery::after("commit_history_lifecycle"));
    let storage = StorageHandle::from_registered_backend_with_observer(
        hubuum_storage_memory::MemoryStorage::new(),
        observer.clone(),
    );
    let fixture = Fixture::with_storage(storage).await;
    let issued = preview(&fixture.context, &fixture.admin, fixture.proposal())
        .await
        .unwrap();
    let bearer = fixture.bearer(false).await;
    let app = test::init_service(
        App::new()
            .app_data(web::Data::new(fixture.context.clone()))
            .configure(crate::api::config),
    )
    .await;
    let directory = fixture.root.join("repository");
    // Block the initial writer session or interrupt publication only after
    // the reviewed policy has committed. Both outcomes need the same guidance.
    let writer = if after_commit {
        *observer.directory.lock().unwrap() = Some(directory.clone());
        None
    } else {
        Some(session(&fixture.options).await.unwrap())
    };
    let response = test::TestRequest::put()
        .uri("/api/v1/admin/history-lifecycle/policies")
        .insert_header(("Authorization", format!("Bearer {bearer}")))
        .set_json(json!({"proposal": issued.proposal(), "review": issued.reference()}))
        .send_request(&app)
        .await;
    drop(writer);
    if after_commit {
        fs::remove_file(&directory).unwrap();
        fs::rename(directory.with_extension("withheld"), &directory).unwrap();
    }
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
    assert!(!response.headers().contains_key("retry-after"));
    let body: Value = test::read_body_json(response).await;
    assert_eq!(
        body,
        json!({
            "error": "Service Unavailable",
            "reason": "history_policy_protection_unavailable",
            "message": "Independent protection could not be confirmed. The policy may have changed. Inspect the current authority before retrying."
        })
    );

    let inspection = test::TestRequest::get()
        .uri("/api/v1/admin/history-lifecycle/policies")
        .insert_header(("Authorization", format!("Bearer {bearer}")))
        .send_request(&app)
        .await;
    assert_eq!(inspection.status(), StatusCode::OK);
    let page: Value = test::read_body_json(inspection).await;
    assert_eq!(page["protection"], protection);
    assert_eq!(page["protected_authority_revision"], Value::Null);
    assert_eq!(
        page["records"].as_array().unwrap().len(),
        usize::from(after_commit)
    );
    if after_commit {
        assert_eq!(
            page["records"][0]["review"]["reference"],
            json!(issued.reference())
        );
    }
}
