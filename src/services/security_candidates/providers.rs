use hubuum_domain::IdentityScopeName;
use hubuum_secrets::{SecretName, SecretValue};
use hubuum_storage_core::{
    RUNTIME_AUTHENTICATION_PASSWORD_ENVELOPE_FIELD, StorageAuthenticationProviderKind as Kind,
    StorageBrowserProviderDefinition, StorageProviderIdentityBinding,
};

use super::*;
use crate::models::security_candidate::{
    BrowserProviderConfiguration, BrowserProviderKind, BrowserProviderRequest,
    ProviderCredentialInput,
};

fn same_browser_credential_destination(old: &Value, new: &Value) -> bool {
    [
        "profile",
        "issuer",
        "authorization_endpoint",
        "token_endpoint",
        "client_id",
        "client_authentication",
    ]
    .iter()
    .all(|key| old.get(key) == new.get(key))
}

pub(super) fn check_candidate_authority(
    selection: &[SecurityCandidateProviderRequest],
    current: Option<&StorageAuthenticationProviders>,
    deployment: &crate::auth::AuthProvidersConfig,
    release: bool,
    locks: &[String],
    fresh: bool,
) -> Result<(), ApiError> {
    use crate::models::runtime_settings::RuntimeAuthenticationProviderRequest as Ldap;
    use SecurityCandidateProviderRequest::{Browser, Ldap as Directory};
    for name in locks {
        let old = current.and_then(|all| all.providers().iter().find(|p| p.name() == name));
        let file = deployment.ldap.iter().any(|p| p.ldap.scope == *name);
        let proposed = selection.iter().find(|p| p.identity().0 == name);
        let unchanged = if release {
            old.is_none_or(|p| p.configuration().is_none() && p.enabled() == file)
        } else {
            match (old, proposed) {
                (None, None) => !file,
                (None, Some(Directory(Ldap::Deployment { enabled, .. }))) => file && *enabled,
                (Some(old), Some(Directory(Ldap::Deployment { enabled, .. }))) => {
                    old.kind() == Kind::Ldap
                        && old.configuration().is_none()
                        && *enabled == old.enabled()
                }
                (
                    Some(old),
                    Some(Directory(Ldap::Runtime {
                        configuration,
                        enabled,
                        ..
                    })),
                ) => {
                    old.kind() == Kind::Ldap
                        && old.enabled() == *enabled
                        && old.configuration().is_some_and(|previous| {
                            let mut sanitized = previous.clone();
                            if let Some(fields) = sanitized.as_object_mut() {
                                fields.remove(RUNTIME_AUTHENTICATION_PASSWORD_ENVELOPE_FIELD);
                                if configuration.get("bind_password_ref").is_none() {
                                    fields.remove("bind_password_ref");
                                }
                            }
                            &sanitized == configuration
                                && configuration.get("bind_password").is_none()
                        })
                }
                (Some(old), Some(Browser(input))) if old.enabled() == input.enabled => {
                    match (&input.kind, &input.configuration, old.browser_definition()) {
                        (
                            BrowserProviderKind::Oidc,
                            Some(BrowserProviderConfiguration::Oidc {
                                definition,
                                credential: ProviderCredentialInput::Keep,
                            }),
                            Some(StorageBrowserProviderDefinition::Oidc(active)),
                        ) => definition == active,
                        (
                            BrowserProviderKind::Oauth,
                            Some(BrowserProviderConfiguration::Oauth {
                                definition,
                                credential: ProviderCredentialInput::Keep,
                            }),
                            Some(StorageBrowserProviderDefinition::Oauth(active)),
                        ) => definition == active,
                        _ => false,
                    }
                }
                _ => false,
            }
        };
        if !unchanged {
            return Err(ApiError::Forbidden(
                "Provider is locked by deployment policy".into(),
            ));
        }
    }
    let assigns_alias = selection.iter().any(|request| match request {
        Directory(Ldap::Runtime { configuration, .. }) => configuration
            .get("bind_password_ref")
            .and_then(Value::as_str)
            .is_some(),
        Browser(input) => matches!(
            &input.configuration,
            Some(
                BrowserProviderConfiguration::Oidc {
                    credential: ProviderCredentialInput::Reference { .. },
                    ..
                } | BrowserProviderConfiguration::Oauth {
                    credential: ProviderCredentialInput::Reference { .. },
                    ..
                }
            )
        ),
        _ => false,
    });
    if assigns_alias && !fresh {
        return Err(ApiError::Forbidden("Assigning a deployment secret reference requires the acting local administrator's fresh admin_password".into()));
    }
    Ok(())
}

fn ldap_directory(
    provider: &StorageAuthenticationProvider,
    deployment: &crate::auth::AuthProvidersConfig,
) -> Result<Option<String>, ApiError> {
    if let Some(config) = provider.configuration() {
        let definition: crate::auth::ConfiguredLdapScope =
            serde_json::from_value(config.clone())
                .map_err(|_| ApiError::BadRequest("Invalid LDAP directory definition".into()))?;
        return definition.directory_namespace().map(Some);
    }
    deployment
        .ldap
        .iter()
        .find(|p| p.ldap.scope == provider.name())
        .map(|p| p.directory_namespace())
        .transpose()
}

pub(super) fn pin_directory(
    provider: StorageAuthenticationProvider,
    previous: Option<&StorageAuthenticationProvider>,
    bound: Option<&StorageProviderIdentityBinding>,
    deployment: &crate::auth::AuthProvidersConfig,
) -> Result<StorageAuthenticationProvider, ApiError> {
    if provider.kind() != Kind::Ldap {
        return Ok(provider);
    }
    let proposed = ldap_directory(&provider, deployment)?;
    let pinned = bound
        .filter(|b| b.namespace() != b.name())
        .map(|b| b.namespace().to_owned());
    // A missing, disabled deployment reference retains its durable namespace.
    let Some(proposed) =
        proposed.or_else(|| (!provider.enabled()).then(|| pinned.clone()).flatten())
    else {
        if provider.enabled() {
            return Err(ApiError::BadRequest(
                "LDAP directory definition unavailable".into(),
            ));
        }
        return Ok(provider);
    };
    let prior = match previous {
        Some(previous) => ldap_directory(previous, deployment)?,
        None => deployment
            .ldap
            .iter()
            .find(|p| p.ldap.scope == provider.name())
            .map(|p| p.directory_namespace())
            .transpose()?,
    };
    if pinned
        .as_ref()
        .or(prior.as_ref())
        .is_some_and(|expected| *expected != proposed)
        || (bound.is_some() && pinned.is_none() && prior.is_none())
    {
        return Err(ApiError::Conflict(
            "LDAP directory identity is immutable; configure a new scope for a different directory"
                .into(),
        ));
    }
    provider.with_ldap_namespace(proposed).map_err(invalid)
}

pub(super) async fn prepare_browser(
    context: &AppContext,
    input: BrowserProviderRequest,
    current: Option<&StorageAuthenticationProviders>,
) -> Result<StorageAuthenticationProvider, ApiError> {
    let name = IdentityScopeName::new(input.name.clone()).map_err(invalid)?;
    let bound = context
        .backend()
        .authentication_provider_binding(name)
        .await?;
    let previous = current.and_then(|providers| {
        providers
            .providers()
            .iter()
            .find(|provider| provider.name() == input.name)
    });
    let existing_id = bound
        .as_ref()
        .map(StorageProviderIdentityBinding::id)
        .or_else(|| previous.and_then(StorageAuthenticationProvider::id));
    let id =
        match (existing_id, input.provider_id) {
            (Some(expected), Some(actual)) if expected == actual => actual,
            (None, None) => Uuid::new_v4(),
            _ => return Err(ApiError::BadRequest(
                "Existing provider IDs are immutable; omit provider_id only for a new definition"
                    .into(),
            )),
        };
    let kind = match input.kind {
        BrowserProviderKind::Oidc => Kind::Oidc,
        BrowserProviderKind::Oauth => Kind::Oauth,
    };
    if previous.is_some_and(|provider| provider.kind() != kind) {
        return Err(ApiError::Conflict(
            "Provider kind is immutable; use a new scope".into(),
        ));
    }
    if matches!(input.source, SecurityConfigurationSource::Deployment) || input.adopt_deployment {
        return Err(ApiError::BadRequest(
            "No deployment browser provider is registered; create a runtime definition".into(),
        ));
    }
    let definition = input
        .configuration
        .ok_or_else(|| ApiError::BadRequest("Runtime browser definition required".into()))?;
    let (mut configuration, credential) = match (input.kind, definition) {
        (
            BrowserProviderKind::Oidc,
            BrowserProviderConfiguration::Oidc {
                definition,
                credential,
            },
        ) => (serde_json::to_value(definition)?, credential),
        (
            BrowserProviderKind::Oauth,
            BrowserProviderConfiguration::Oauth {
                definition,
                credential,
            },
        ) => (serde_json::to_value(definition)?, credential),
        _ => {
            return Err(ApiError::BadRequest(
                "Definition does not match provider kind".into(),
            ));
        }
    };
    if matches!(credential, ProviderCredentialInput::Keep)
        && let Some(old) = previous.and_then(StorageAuthenticationProvider::configuration)
        && old.get("protected_credential").is_some()
        && !same_browser_credential_destination(old, &configuration)
    {
        return Err(ApiError::BadRequest(
            "A changed provider destination or client requires a replacement credential".into(),
        ));
    }
    let fields = configuration
        .as_object_mut()
        .expect("typed provider object");
    let protected = match credential {
        ProviderCredentialInput::Keep => previous
            .and_then(StorageAuthenticationProvider::configuration)
            .and_then(|value| value.get("protected_credential"))
            .cloned(),
        ProviderCredentialInput::Clear => None,
        ProviderCredentialInput::Reference { alias } => {
            SecretName::new(alias.clone())
                .map_err(|_| ApiError::BadRequest("Invalid provider secret alias".into()))?;
            Some(json!({"alias": alias}))
        }
        ProviderCredentialInput::Replace { value } => {
            let plaintext = SecretValue::new(value.into_bytes())
                .map_err(|_| ApiError::BadRequest("Invalid provider credential".into()))?;
            let reference = crate::config::get_config()?
                .runtime_settings_encryption_key_ref
                .clone()
                .ok_or_else(|| {
                    ApiError::BadRequest("Runtime credential encryption key is required".into())
                })?;
            let key = crate::secrets::resolve_runtime_settings_key(&reference, None)
                .await
                .map_err(|_| {
                    ApiError::ServiceUnavailable("Runtime credential key unavailable".into())
                })?;
            let envelope = crate::runtime_settings_secrets::encrypt(
                reference,
                crate::runtime_settings_secrets::ALIAS_KEY_VERSION.into(),
                &key,
                &format!("authentication:{id}:client_secret"),
                &plaintext,
            )
            .map_err(|_| {
                ApiError::ServiceUnavailable("Provider credential encryption failed".into())
            })?;
            Some(json!({"envelope": envelope}))
        }
    };
    if input.enabled && protected.is_none() {
        return Err(ApiError::BadRequest(
            "Enabled browser provider requires a credential".into(),
        ));
    }
    if let Some(protected) = protected {
        fields.insert("protected_credential".into(), protected);
    }
    let provider = StorageAuthenticationProvider::try_new(input.name, kind, configuration)
        .map_err(invalid)?
        .with_id(id)
        .map_err(invalid)?
        .with_enabled(input.enabled);
    let namespace = StorageProviderIdentityBinding::from_provider(&provider).map_err(invalid)?;
    if bound.is_some_and(|bound| bound != namespace) {
        return Err(ApiError::Conflict(
            "Provider identity namespace is immutable; use a new scope".into(),
        ));
    }
    Ok(provider)
}

pub(crate) async fn browser_secret(
    provider: &StorageAuthenticationProvider,
) -> Result<Option<SecretValue>, ApiError> {
    let Some(credential) = provider
        .configuration()
        .and_then(|config| config.get("protected_credential"))
    else {
        return Ok(None);
    };
    if let Some(alias) = credential.get("alias").and_then(Value::as_str) {
        let secret = crate::secrets::resolve_browser_provider_secret(provider.kind(), alias)
            .await
            .map_err(|_| ApiError::ServiceUnavailable("Provider secret unavailable".into()))?;
        return SecretValue::new(secret.value().expose().to_vec())
            .map(Some)
            .map_err(invalid);
    }
    let envelope: crate::runtime_settings_secrets::EncryptedSecret =
        serde_json::from_value(credential.get("envelope").cloned().ok_or_else(|| {
            ApiError::ServiceUnavailable("Invalid protected provider credential".into())
        })?)
        .map_err(|_| {
            ApiError::ServiceUnavailable("Invalid protected provider credential".into())
        })?;
    let key = crate::secrets::resolve_runtime_settings_key(envelope.key_ref(), None)
        .await
        .map_err(|_| ApiError::ServiceUnavailable("Provider credential key unavailable".into()))?;
    crate::runtime_settings_secrets::decrypt(
        &envelope,
        &key,
        &format!(
            "authentication:{}:client_secret",
            provider
                .id()
                .ok_or_else(|| ApiError::ServiceUnavailable("Provider ID missing".into()))?
        ),
    )
    .map(Some)
    .map_err(|_| ApiError::ServiceUnavailable("Provider credential unavailable".into()))
}

pub(super) fn browser_endpoints(
    provider: &StorageAuthenticationProvider,
) -> Result<Vec<String>, ApiError> {
    match provider.browser_definition() {
        Some(StorageBrowserProviderDefinition::Oidc(definition)) => {
            Ok(vec![definition.issuer().as_str().into()])
        }
        Some(StorageBrowserProviderDefinition::Oauth(definition)) => Ok(definition
            .endpoints()
            .iter()
            .map(|endpoint| endpoint.as_str().into())
            .collect()),
        None => Err(ApiError::BadRequest(
            "Validated browser provider required".into(),
        )),
    }
}

pub(super) async fn screen_endpoint(endpoint: &str) -> Result<(), ApiError> {
    let parts = hubuum_outbound_http::validate_outbound_url(endpoint)
        .map_err(|_| ApiError::BadRequest("Invalid authentication endpoint".into()))?;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        hubuum_outbound_http::screen_host(
            parts.host(),
            parts.port(),
            crate::config::get_config()?.auth_runtime_allow_private_targets,
            false,
        ),
    )
    .await
    .map_err(|_| {
        ApiError::ServiceUnavailable("Authentication endpoint resolution timed out".into())
    })?
    .map_err(|_| {
        ApiError::BadRequest(
            "Authentication destination is not permitted by deployment policy".into(),
        )
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    fn directory(name: &str, url: &str) -> StorageAuthenticationProvider {
        StorageAuthenticationProvider::try_new(name, Kind::Ldap, json!({
            "scope":name, "url":url, "user_base_dn":"dc=example", "user_filter":"(uid={username})",
        })).unwrap()
    }

    #[rstest]
    #[case("issuer")]
    #[case("authorization_endpoint")]
    #[case("token_endpoint")]
    #[case("client_id")]
    #[case("client_authentication")]
    #[case("profile")]
    fn saved_credentials_are_bound_to_the_receiving_client(#[case] field: &str) {
        let old = json!({(field):"original"});
        let mut proposed = old.clone();
        proposed[field] = json!("replacement");
        assert!(!same_browser_credential_destination(&old, &proposed));
    }

    #[rstest]
    #[case::unchanged("https://identity.example/token", true)]
    #[case::new_token_endpoint("https://identity.example/v2/token", false)]
    #[tokio::test]
    async fn oauth_candidate_keeps_its_credential_only_for_the_original_client(
        #[case] token_endpoint: &str,
        #[case] expected: bool,
    ) {
        use crate::{permissions::LocalPermissionBackend, storage::StorageHandle};
        use std::sync::Arc;

        let id = Uuid::new_v4();
        let mut definition = json!({
            "profile":"json_user", "authorization_endpoint":"https://identity.example/authorize",
            "token_endpoint":"https://identity.example/token", "profile_endpoint":"https://identity.example/user",
            "client_id":"hubuum", "client_authentication":"client_secret_post", "scopes":[],
            "subject_pointer":"/id", "subject_type":"string", "name_pointer":"/name",
            "membership":{"mode":"local_only","refresh_interval_seconds":300,"max_stale_seconds":900},
            "admission":{"mode":"existing_only"}
        });
        let mut stored = definition.clone();
        stored["protected_credential"] = json!({"alias":"oauth-test"});
        let active = StorageAuthenticationProvider::try_new("company", Kind::Oauth, stored)
            .unwrap()
            .with_id(id)
            .unwrap();
        let selection = StorageAuthenticationProviders::try_new(vec![active]).unwrap();
        definition["credential"] = json!({"action":"keep"});
        definition["token_endpoint"] = json!(token_endpoint);
        let request = serde_json::from_value(json!({
            "name":"company", "kind":"oauth", "enabled":true, "source":"runtime",
            "provider_id":id, "configuration":definition
        }))
        .unwrap();
        let storage = StorageHandle::memory();
        let local = LocalPermissionBackend::new(storage.clone(), "admin".into());
        let context = AppContext::new(storage, Arc::new(local));
        match prepare_browser(&context, request, Some(&selection)).await {
            Ok(provider) => assert!(
                expected
                    && provider.configuration().unwrap()["protected_credential"]
                        == json!({"alias":"oauth-test"})
            ),
            Err(ApiError::BadRequest(reason)) => {
                assert!(!expected && reason.contains("replacement credential"))
            }
            Err(error) => panic!("unexpected candidate result {error}"),
        }
    }

    #[test]
    fn removed_ldap_scope_keeps_its_directory_identity() {
        let file = crate::auth::AuthProvidersConfig { ldap: vec![] };
        let id = Uuid::new_v4();
        let old = pin_directory(
            directory("staff", "ldaps://a.example").with_id(id).unwrap(),
            None,
            None,
            &file,
        )
        .unwrap();
        let bound = StorageProviderIdentityBinding::from_provider(&old).unwrap();
        assert!(
            pin_directory(
                directory("staff", "ldaps://b.example").with_id(id).unwrap(),
                None,
                Some(&bound),
                &file
            )
            .is_err()
        );
    }

    #[rstest]
    #[case(false, false)]
    #[case(true, true)]
    fn assigning_a_secret_reference_requires_fresh_authority(
        #[case] fresh: bool,
        #[case] allowed: bool,
    ) {
        let request = serde_json::from_value(json!({"name":"staff","kind":"ldap","enabled":true,
            "source":"runtime","configuration":{"bind_password_ref":"directory"}}))
        .unwrap();
        assert_eq!(
            check_candidate_authority(
                &[request],
                None,
                &crate::auth::AuthProvidersConfig { ldap: vec![] },
                false,
                &[],
                fresh
            )
            .is_ok(),
            allowed
        );
    }
    #[test]
    fn a_locked_directory_change_is_rejected_in_the_pure_preflight() {
        let old =
            StorageAuthenticationProviders::try_new(vec![directory("staff", "ldaps://a.example")])
                .unwrap();
        let request = serde_json::from_value(json!({"name":"staff","kind":"ldap","enabled":true,
            "source":"runtime","configuration": directory("staff","ldaps://b.example").configuration()})).unwrap();
        assert!(
            check_candidate_authority(
                &[request],
                Some(&old),
                &crate::auth::AuthProvidersConfig { ldap: vec![] },
                false,
                &["staff".into()],
                true
            )
            .is_err()
        );
    }
}
