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
