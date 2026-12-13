//! Resolve a Keycloak access token to an already admitted human. A presented
//! token never provisions an account, supplies groups or creates a session.
use hubuum_auth_oidc::{OidcError, delegated::PresentedAccessToken};
use hubuum_domain::{ExternalIdentity, IdentityScopeName};
use hubuum_storage_core::{
    AuthenticationStorage, ExternalIdentityStorage, RuntimeSettingsStorage,
    StorageAuthenticationPrincipal, StorageBrowserProviderDefinition, StorageRuntimeSettingsGroup,
};

use crate::errors::ApiError;
use crate::models::user::auth_failure;
use crate::permissions::AppContext;
use crate::storage::storage_handle;

pub(crate) async fn resolve(
    context: &AppContext,
    token: PresentedAccessToken<'_>,
) -> Result<StorageAuthenticationPrincipal, ApiError> {
    let storage = storage_handle(context);
    storage
        .applied_runtime_settings()
        .ensure_security_current()?;
    let settings = storage.load_runtime_settings().await?;
    let revision = settings
        .record(StorageRuntimeSettingsGroup::Authentication)
        .revision();
    let mut candidates = settings
        .authentication()
        .ok_or_else(auth_failure)?
        .providers()
        .iter()
        .filter_map(|provider| {
            let StorageBrowserProviderDefinition::Oidc(definition) =
                provider.browser_definition()?
            else {
                return None;
            };
            (provider.enabled() && token.matches(definition)).then_some((provider, definition))
        });
    let (provider, definition) = candidates.next().ok_or_else(auth_failure)?;
    if candidates.next().is_some() {
        return Err(auth_failure());
    }
    let private_targets = crate::config::get_config()?.auth_runtime_allow_private_targets;
    let subject = token
        .verify(definition, private_targets)
        .await
        .map_err(|error| match error {
            OidcError::Unavailable => {
                ApiError::ServiceUnavailable("Delegated verification keys unavailable".into())
            }
            _ => auth_failure(),
        })?;
    let scope = IdentityScopeName::new(provider.name()).map_err(|_| auth_failure())?;
    let identity = ExternalIdentity::oidc(
        provider.id().ok_or_else(auth_failure)?,
        scope,
        definition,
        subject,
    )
    .map_err(|_| auth_failure())?;
    let principal = storage
        .find_external_identity(identity)
        .await?
        .ok_or_else(auth_failure)?;
    crate::auth::refresh_principal_if_needed(context, principal.id()).await?;
    let (principal, human) = storage
        .get_authentication_identity(principal)
        .await?
        .into_parts();
    if human.is_none_or(|user| user.anonymized_at().is_some()) {
        return Err(auth_failure());
    }
    let current = storage.load_runtime_settings().await?;
    if current
        .record(StorageRuntimeSettingsGroup::Authentication)
        .revision()
        != revision
    {
        return Err(auth_failure());
    }
    if !token.current(chrono::Utc::now().timestamp()) {
        return Err(auth_failure());
    }
    Ok(principal)
}
