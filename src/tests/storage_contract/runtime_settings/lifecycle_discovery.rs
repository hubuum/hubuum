use super::*;
use crate::models::Token;
use crate::models::history_lifecycle::HISTORY_LIFECYCLE_MAX_REQUEST_BYTES;
use hubuum_storage_core::{HistoryPolicyPreview, HistoryPreviewImpact};

const DISCOVERY: &str = "/api/v1/config/lifecycle";

async fn lookup(backend: &StorageHandle, token: &str) -> Value {
    let response = send(
        backend,
        Some(token),
        test::TestRequest::get().uri(DISCOVERY),
    )
    .await;
    assert_eq!(response.status(), http::StatusCode::OK);
    assert_eq!(
        response.headers().get(http::header::CACHE_CONTROL).unwrap(),
        "no-store"
    );
    test::read_body_json(response).await
}

#[actix_web::test]
async fn anonymous_discovery_requires_authentication_and_prevents_caching() {
    let response = send(
        &StorageHandle::memory(),
        None,
        test::TestRequest::get().uri(DISCOVERY),
    )
    .await;
    assert_eq!(response.status(), http::StatusCode::UNAUTHORIZED);
    assert_eq!(
        response.headers().get(http::header::CACHE_CONTROL).unwrap(),
        "no-store"
    );
}

#[rstest::rstest]
#[case::ordinary_user(false)]
#[case::scoped_admin(true)]
#[actix_web::test]
async fn restricted_credentials_see_only_public_operations(#[case] scoped: bool) {
    let backend = StorageHandle::memory();
    let token = if scoped {
        scoped_admin_token(&backend).await
    } else {
        create_backend_user(&backend, &prefix("discovery_user"))
            .await
            .raw_token
    };
    assert_eq!(
        lookup(&backend, &token).await,
        json!({
            "task_discovery": "available",
            "task_identity_precondition": "available",
            "archive_queries": {"exact_version":"unsupported", "as_of":"unsupported",
                                "timeline":"unsupported", "predicate":"unsupported"}
        })
    );
}

#[actix_web::test]
async fn unscoped_service_administrator_can_discover_only_receipt_access() {
    let backend = StorageHandle::memory();
    let operator = admin(&backend).await;
    let account = backend
        .create_service_account(StorageServiceAccountCreate::new(
            prefix("discovery_service"),
            "lifecycle discovery",
            group_id(1),
            Some(operator.principal_id),
            EventContext::system(),
        ))
        .await
        .unwrap()
        .into_value();
    let principal = principal_id(account.id().id());
    let _ = backend
        .add_group_member(principal, group_id(1), &EventContext::system())
        .await
        .unwrap();
    let raw = prefix("discovery_service_token");
    let _ = backend
        .create_token(StorageTokenCreate::new(
            principal,
            StorageTokenDigest::legacy_unidentified(Token::storage_hash_from_raw(&raw)),
            StorageTokenIssuancePolicy::try_new(24, 24).unwrap(),
            EventContext::system(),
        ))
        .await
        .unwrap();
    let body = lookup(&backend, &raw).await;
    assert_eq!(body["erasure_receipt"], "unconfigured");
    assert_eq!(body["archive_catalog_preview"], "unsupported");
    assert!(body.get("history_management").is_none());
}

#[rstest::rstest]
#[case::without_protection(false, "unconfigured")]
#[case::with_protection(true, "available")]
#[actix_web::test]
async fn administrator_discovery_reflects_effective_limits_and_configuration(
    #[case] protected: bool,
    #[case] expected: &str,
) {
    let backend = StorageHandle::memory();
    let user = admin(&backend).await;
    let mut app_context = context(&backend).get_ref().clone();
    if protected {
        let options = serde_json::from_value(json!({
            "directory": "/private/discovery-test-repository", "key": "/private/discovery-test-key"
        }))
        .unwrap();
        app_context = app_context.with_history_retention(options);
    }
    let mut config = RunningConfig::from(&integration_test_config().unwrap());
    config.history_archive_filesystem_configured = protected;
    config.history_archive_filesystem_readers = 2;
    let app = test::init_service(
        App::new()
            .app_data(Data::new(app_context))
            .app_data(Data::new(config))
            .configure(crate::api::config),
    )
    .await;
    let response = test::TestRequest::get()
        .uri(DISCOVERY)
        .insert_header((
            http::header::AUTHORIZATION,
            format!("Bearer {}", user.raw_token),
        ))
        .send_request(&app)
        .await;
    assert_eq!(response.status(), http::StatusCode::OK);
    let body: Value = test::read_body_json(response).await;
    assert_eq!(body["erasure_receipt"], expected);
    assert_eq!(
        body["history_management"],
        json!({
            "list_policies": "available", "list_warm_filesystems": "available", "preview_warm_migration": "unsupported", "run_warm_migration": "unsupported", "inspect": "available", "preview_policy": "available",
            "apply_policy": expected, "manage_holds": expected, "size_accounting": expected,
            "run_hot_expiry": "disabled", "cold_retrieval": "disabled",
            "warm_filesystem_configured": protected, "warm_filesystem_readers": 2, "max_request_bytes": HISTORY_LIFECYCLE_MAX_REQUEST_BYTES,
            "max_preview_rows": HistoryPreviewImpact::MAX_SCANNED, "max_preview_samples": HistoryPreviewImpact::MAX_SAMPLES,
            "preview_lifetime_seconds": HistoryPolicyPreview::LIFETIME_SECONDS
        })
    );
}

#[actix_web::test]
async fn discovery_rechecks_revoked_administration_on_the_same_token() {
    let backend = StorageHandle::memory();
    let user = admin(&backend).await;
    assert!(
        lookup(&backend, &user.raw_token)
            .await
            .get("history_management")
            .is_some()
    );
    let _ = backend
        .remove_group_member(user.principal_id, group_id(1), &EventContext::system())
        .await
        .unwrap();
    let updated = lookup(&backend, &user.raw_token).await;
    assert!(updated.get("erasure_receipt").is_none());
    assert!(updated.get("history_management").is_none());
}

#[actix_web::test]
async fn deployment_policy_can_hide_discovery_from_a_local_administrator() {
    use crate::permissions::test_support::MockTreetopBackend;
    let backend = StorageHandle::memory();
    let local_admin = admin(&backend).await;
    let app = test::init_service(
        App::new()
            .app_data(Data::new(AppContext::new(
                backend,
                Arc::new(MockTreetopBackend::new()),
            )))
            .app_data(running_config())
            .configure(crate::api::config),
    )
    .await;
    let response = test::TestRequest::get()
        .uri(DISCOVERY)
        .insert_header((
            http::header::AUTHORIZATION,
            format!("Bearer {}", local_admin.raw_token),
        ))
        .send_request(&app)
        .await;
    assert_eq!(response.status(), http::StatusCode::OK);
    let body: Value = test::read_body_json(response).await;
    assert_eq!(body["task_discovery"], "available");
    assert!(body.get("history_management").is_none());
    assert!(body.get("erasure_receipt").is_none());
}

#[rstest::rstest]
#[case::anonymous("anonymous", http::StatusCode::UNAUTHORIZED)]
#[case::ordinary("user", http::StatusCode::FORBIDDEN)]
#[case::scoped_admin("scoped", http::StatusCode::FORBIDDEN)]
#[actix_web::test]
async fn warm_filesystem_discovery_requires_unscoped_human_administration(
    #[case] credential: &str,
    #[case] expected: http::StatusCode,
) {
    let backend = StorageHandle::memory();
    let token = match credential {
        "user" => Some(
            create_backend_user(&backend, &prefix("destination_reader"))
                .await
                .raw_token,
        ),
        "scoped" => Some(scoped_admin_token(&backend).await),
        _ => None,
    };
    let response = send(
        &backend,
        token.as_deref(),
        test::TestRequest::get()
            .uri("/api/v1/admin/history-lifecycle/warm-filesystems?after=malformed"),
    )
    .await;
    assert_eq!(response.status(), expected);
}

#[rstest::rstest]
#[case::zero("limit=0")]
#[case::too_many("limit=101")]
#[case::malformed("after=invalid")]
#[case::nil("after=00000000-0000-0000-0000-000000000000")]
#[actix_web::test]
async fn warm_filesystem_discovery_rejects_invalid_pages(#[case] query: &str) {
    let backend = StorageHandle::memory();
    let user = admin(&backend).await;
    let response = send(
        &backend,
        Some(&user.raw_token),
        test::TestRequest::get().uri(&format!(
            "/api/v1/admin/history-lifecycle/warm-filesystems?{query}"
        )),
    )
    .await;
    assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
    let body: Value = test::read_body_json(response).await;
    assert!(
        body["message"]
            .as_str()
            .is_some_and(|message| message.contains("filesystem"))
    );
}
