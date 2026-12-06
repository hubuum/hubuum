use std::sync::atomic::{AtomicUsize, Ordering};

use hubuum_storage_postgres::diesel_async_prelude::*;
use hubuum_storage_postgres::with_transaction;
use rstest::rstest;

use super::tests::issue_login_token;
use super::*;
use crate::events::EventContext;
use crate::models::{LoginUser, NewUser, UpdateUser, UserID};
use crate::storage::{ExternalIdentityStorage, StorageExternalUserSync, storage_handle};
use crate::tests::{TestContext, app_context};

#[actix_web::test]
async fn verified_password_cannot_issue_a_token_after_reset() {
    let context = TestContext::new().await;
    let app = app_context(&context.pool);
    let name = context.normal_user.name(&context.pool).await.unwrap();
    let authenticated = login(
        app.get_ref(),
        LoginUser {
            identity_scope: None,
            name: name.clone(),
            password: "testpassword".into(),
        }
        .validate()
        .unwrap(),
    )
    .await
    .unwrap();
    crate::services::identity::reset_local_password(
        app.get_ref(),
        &name,
        "replacement-password".into(),
    )
    .await
    .unwrap();
    let error = issue_login_token(app.get_ref(), &authenticated, EventContext::system())
        .await
        .err()
        .unwrap();
    assert!(matches!(error, ApiError::Unauthorized(_)));
}

#[rstest]
#[case::create("create")]
#[case::update("update")]
#[case::reset("reset")]
#[actix_web::test]
async fn empty_password_changes_are_rejected_before_persistence(#[case] operation: &str) {
    let context = TestContext::new().await;
    let result = match operation {
        "create" => NewUser {
            identity_scope: None,
            name: context.scoped_name("empty_password"),
            password: String::new(),
            proper_name: None,
            email: None,
        }
        .save_without_events(&context.pool)
        .await
        .map(|_| ()),
        "update" => UpdateUser {
            password: Some(String::new()),
            proper_name: None,
            email: None,
        }
        .save_without_events(UserID::new(context.normal_user.id).unwrap(), &context.pool)
        .await
        .map(|_| ()),
        "reset" => {
            let name = context.normal_user.name(&context.pool).await.unwrap();
            crate::services::identity::reset_local_password(&context.pool, &name, String::new())
                .await
                .map(|_| ())
        }
        _ => unreachable!(),
    };
    assert!(matches!(result, Err(ApiError::BadRequest(_))));
}

#[derive(Clone, Copy)]
enum RefreshFailure {
    Unavailable,
    Rejected,
    Protocol,
    Config,
}

struct FailingDirectory {
    failure: RefreshFailure,
    calls: Arc<AtomicUsize>,
    gate: Option<Arc<DirectoryGate>>,
}

#[derive(Default)]
struct DirectoryGate {
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl AuthProviderBackend for FailingDirectory {
    fn authenticate<'a>(
        &'a self,
        _storage: &'a crate::storage::StorageHandle,
        _revision: ResourceRevision,
        _login: ValidatedLogin,
    ) -> AuthProviderFuture<'a, StorageUser> {
        Box::pin(async { Err(auth_failure()) })
    }

    fn refresh<'a>(&'a self, _state: &'a ExternalUserState) -> AuthProviderRefreshFuture<'a> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if let Some(gate) = &self.gate {
                gate.started.notify_one();
                gate.release.notified().await;
            }
            Err(match self.failure {
                RefreshFailure::Unavailable => AuthProviderError::Unavailable("offline".into()),
                RefreshFailure::Rejected => AuthProviderError::AuthenticationFailed,
                RefreshFailure::Protocol => {
                    AuthProviderError::Protocol("invalid directory response".into())
                }
                RefreshFailure::Config => {
                    AuthProviderError::Config("invalid service credentials".into())
                }
            })
        })
    }
}

fn directory_registry(
    scope: &str,
    failure: RefreshFailure,
    calls: Arc<AtomicUsize>,
    gate: Option<Arc<DirectoryGate>>,
) -> AuthProviderRegistry {
    let mut registry =
        AuthProviderRegistry::from_config(AuthProvidersConfig { ldap: vec![] }).unwrap();
    registry.revision = Some(ResourceRevision::INITIAL);
    registry
        .register(RegisteredAuthProvider {
            ldap_namespace: None,
            name: scope.to_owned(),
            kind: "ldap".into(),
            display_order: 100,
            refresh_policy: Some(RefreshPolicy::new(300, 3600).unwrap()),
            backend: Box::new(FailingDirectory {
                failure,
                calls,
                gate,
            }),
        })
        .unwrap();
    registry
}

#[actix_web::test]
async fn two_replicas_share_one_due_directory_lookup() {
    use actix_web::ResponseError;

    let context = TestContext::new().await;
    let first = storage_handle(&context.pool);
    let second = storage_handle(&context.pool);
    let scope = context.scoped_name("competing_replicas");
    let principal: PrincipalId = first
        .sync_external_user(
            ResourceRevision::INITIAL,
            StorageExternalUserSync::builder(&scope, "ldap", "subject", "alice").build(),
        )
        .await
        .unwrap()
        .into_value()
        .id()
        .into();
    with_transaction(&context.pool, async |connection| {
        diesel::sql_query("UPDATE principals SET last_sync_success_at = now() - interval '10 minutes', last_sync_attempted_at = now() - interval '10 minutes' WHERE id = $1")
            .bind::<diesel::sql_types::Integer, _>(principal.id()).execute(connection).await?;
        Ok::<_, diesel::result::Error>(())
    }).await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(DirectoryGate::default());
    let owner = directory_registry(
        &scope,
        RefreshFailure::Unavailable,
        calls.clone(),
        Some(gate.clone()),
    );
    let peer = directory_registry(&scope, RefreshFailure::Unavailable, calls.clone(), None);
    let observed = first
        .get_external_principal_state(principal)
        .await
        .unwrap()
        .unwrap();
    let (result, _) = tokio::join!(
        refresh_principal_with_registry(&first, principal, observed.clone(), &owner),
        async {
            gate.started.notified().await;
            let error = refresh_principal_with_registry(&second, principal, observed, &peer)
                .await
                .unwrap_err();
            let response = error.error_response();
            assert_eq!(response.status().as_u16(), 503);
            assert_eq!(response.headers().get("Retry-After").unwrap(), "1");
            gate.release.notify_one();
        }
    );
    result.unwrap();
    assert_eq!(calls.as_ref().load(Ordering::Relaxed), 1);
    with_transaction(&context.pool, async |connection| {
        diesel::sql_query("DELETE FROM principals WHERE id = $1")
            .bind::<diesel::sql_types::Integer, _>(principal.id())
            .execute(connection)
            .await?;
        diesel::sql_query("DELETE FROM identity_scopes WHERE name = $1")
            .bind::<diesel::sql_types::Text, _>(&scope)
            .execute(connection)
            .await?;
        Ok::<_, diesel::result::Error>(())
    })
    .await
    .unwrap();
}

#[rstest]
#[case::outage(RefreshFailure::Unavailable, true)]
#[case::missing_or_disabled(RefreshFailure::Rejected, false)]
#[case::protocol_error(RefreshFailure::Protocol, false)]
#[case::configuration_error(RefreshFailure::Config, false)]
#[actix_web::test]
async fn only_temporary_outages_allow_cached_authority(
    #[case] failure: RefreshFailure,
    #[case] allowed: bool,
) {
    let context = TestContext::new().await;
    let storage = storage_handle(&context.pool);
    let scope = context.scoped_name("refresh_denial");
    let user = storage
        .sync_external_user(
            ResourceRevision::INITIAL,
            StorageExternalUserSync::builder(&scope, "ldap", "subject", "alice").build(),
        )
        .await
        .unwrap()
        .into_value();
    let calls = Arc::new(AtomicUsize::new(0));
    let registry = directory_registry(&scope, failure, calls.clone(), None);
    with_transaction(&context.pool, async |connection| {
        diesel::sql_query("UPDATE principals SET last_sync_success_at = now() - interval '10 minutes', last_sync_attempted_at = now() - interval '10 minutes' WHERE id = $1")
            .bind::<diesel::sql_types::Integer, _>(user.id().id()).execute(connection).await?;
        Ok::<_, diesel::result::Error>(())
    }).await.unwrap();
    for _ in 0..2 {
        assert_eq!(
            refresh_principal_with_registry(
                &storage,
                user.id().into(),
                storage
                    .get_external_principal_state(user.id().into())
                    .await
                    .unwrap()
                    .unwrap(),
                &registry
            )
            .await
            .is_ok(),
            allowed
        );
    }
    assert_eq!(
        calls.as_ref().load(Ordering::Relaxed),
        1,
        "backoff must not turn a rejection into cached access"
    );
    with_transaction(&context.pool, async |connection| {
        diesel::sql_query("DELETE FROM principals WHERE id = $1")
            .bind::<diesel::sql_types::Integer, _>(user.id().id())
            .execute(connection)
            .await?;
        diesel::sql_query("DELETE FROM identity_scopes WHERE name = $1")
            .bind::<diesel::sql_types::Text, _>(&scope)
            .execute(connection)
            .await?;
        Ok::<_, diesel::result::Error>(())
    })
    .await
    .unwrap();
}

#[rstest]
#[case::current("/api/v1/auth/logout", false)]
#[case::all("/api/v1/auth/logout_all", true)]
#[actix_web::test]
async fn local_logout_revokes_session_when_provider_authority_is_unavailable(
    #[case] path: &str,
    #[case] revoke_other: bool,
) {
    use crate::tests::api_operations::post_request;
    use actix_web::http::StatusCode;
    let context = TestContext::new().await;
    let app = app_context(&context.pool);
    let scope = context.scoped_name("logout_offline");
    let credential = StorageUser::from(
        storage_handle(&context.pool)
            .sync_external_user(
                ResourceRevision::INITIAL,
                StorageExternalUserSync::builder(&scope, "ldap", "subject", "alice").build(),
            )
            .await
            .unwrap()
            .into_value(),
    );
    let login = AuthenticatedLogin {
        user: crate::services::identity::user_from_storage(credential.clone()),
        credential,
        identity_scope: scope.clone(),
        provider_kind: "ldap".into(),
        authentication_revision: Some(ResourceRevision::INITIAL),
    };
    let event = EventContext::system();
    let issued = issue_login_token(app.get_ref(), &login, event.clone())
        .await
        .unwrap();
    let other = issue_login_token(app.get_ref(), &login, event)
        .await
        .unwrap();
    assert!(
        refresh_principal_if_needed(&context.pool, login.user.id)
            .await
            .is_err()
    );
    let result = post_request(
        &context.pool,
        issued.token().as_str(),
        path,
        &serde_json::json!({}),
    )
    .await;
    let revoked =
        crate::services::authentication::authenticate_bearer_token(&context.pool, issued.token())
            .await
            .is_err();
    let other_revoked =
        crate::services::authentication::authenticate_bearer_token(&context.pool, other.token())
            .await
            .is_err();
    with_transaction(&context.pool, async |connection| {
        diesel::sql_query("DELETE FROM principals WHERE id=$1")
            .bind::<diesel::sql_types::Integer, _>(login.user.id)
            .execute(connection)
            .await?;
        diesel::sql_query("DELETE FROM identity_scopes WHERE name=$1")
            .bind::<diesel::sql_types::Text, _>(&scope)
            .execute(connection)
            .await?;
        Ok::<_, diesel::result::Error>(())
    })
    .await
    .unwrap();
    assert_eq!(result.status(), StatusCode::OK);
    assert!(revoked);
    assert_eq!(other_revoked, revoke_other);
}
