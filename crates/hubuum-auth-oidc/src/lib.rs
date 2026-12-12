//! OIDC protocol adapter. Protocol types and upstream credentials stay private.
use std::{
    future::Future,
    sync::{Arc, OnceLock},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

use chrono::{DateTime, Utc};
use hubuum_auth_core::{
    ExternalAuthenticationContext, ExternalIdentityProfile, ExternalSubject,
    FreshExternalAuthentication, FreshExternalAuthenticationRequest, MembershipClaims,
    VerifiedExternalAuthentication,
};
use hubuum_domain::{
    MembershipClaimSource, OidcProfile, OidcProviderDefinition, ProviderMembership,
};
use hubuum_secrets::SecretValue;
use oauth2::{AuthType, RevocationUrl, StandardRevocableToken, basic::BasicClient};
use openidconnect::{
    AccessTokenHash, AuthorizationCode, ClaimsVerificationError, ClientId, ClientSecret, CsrfToken,
    HttpRequest, HttpResponse, Nonce, NonceVerifier, OAuth2TokenResponse, PkceCodeVerifier,
    RedirectUrl, RefreshToken, Scope, SignatureVerificationError, TokenResponse,
    core::CoreAuthenticationFlow,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::debug;
use url::Url;

pub use hubuum_auth_core::protocol::ProtocolError as OidcError;
use hubuum_auth_core::protocol::{CodeState, Transport, profile};

mod apple;
pub mod delegated;
mod documents;
mod signing;
use signing::{Client, Metadata, ProviderTokenResponse, SigningAlgorithm};

// Protocol errors control renewal and stale-authority policy. Only log fixed
// categories here. SDK errors may contain claims, URLs or entire grants.
fn diagnosed(error: OidcError, reason: &'static str) -> OidcError {
    debug!(reason, "OIDC provider check failed");
    error
}

fn claims_error(error: ClaimsVerificationError) -> OidcError {
    let reason = match error {
        ClaimsVerificationError::InvalidNonce(_) => "invalid_nonce",
        ClaimsVerificationError::Expired(_) => "expired_id_token",
        ClaimsVerificationError::InvalidAudience(_) => "invalid_audience",
        ClaimsVerificationError::InvalidIssuer(_) => "invalid_issuer",
        ClaimsVerificationError::SignatureVerification(
            SignatureVerificationError::NoMatchingKey,
        ) => "no_matching_key",
        ClaimsVerificationError::SignatureVerification(_) => "invalid_signature",
        _ => "invalid_id_token_claims",
    };
    diagnosed(OidcError::InvalidResponse, reason)
}

fn needs_userinfo(definition: &OidcProviderDefinition) -> bool {
    matches!(
        definition.membership(),
        ProviderMembership::ProviderGroups {
            claim_source: MembershipClaimSource::Userinfo,
            ..
        }
    )
}

/// Selected by trusted server configuration, never from callback parameters.
pub struct OidcAdapter {
    definition: OidcProviderDefinition,
    credential: Credential,
    callback: RedirectUrl,
    transport: Transport,
}

enum Credential {
    Shared(SecretValue),
    Apple(Box<apple::AppleKey>),
}

struct Discovered {
    client: Client,
    userinfo: Option<String>,
    response_issuer: bool,
}

impl OidcAdapter {
    pub fn new(
        definition: OidcProviderDefinition,
        secret: SecretValue,
        callback: &hubuum_domain::BrowserCallbackUrl,
        allow_private_targets: bool,
    ) -> Result<Self, OidcError> {
        if secret.len() > 16 * 1024 || secret.expose_utf8().is_err() {
            return Err(OidcError::Configuration);
        }
        let credential = if definition.profile() == OidcProfile::Apple {
            let url = Url::parse(callback.as_str()).map_err(|_| OidcError::Configuration)?;
            if url.scheme() != "https"
                || url
                    .domain()
                    .is_none_or(|host| !host.contains('.') || host.ends_with(".localhost"))
            {
                return Err(OidcError::Configuration);
            }
            Credential::Apple(Box::new(apple::AppleKey::parse(secret.expose())?))
        } else {
            // A misassigned signing-key alias must never become a shared secret.
            if secret
                .expose_utf8()
                .map_err(|_| OidcError::Configuration)?
                .contains("-----BEGIN PRIVATE KEY-----")
            {
                return Err(OidcError::Configuration);
            }
            Credential::Shared(secret)
        };
        Ok(Self {
            definition,
            credential,
            callback: RedirectUrl::new(callback.as_str().to_owned())
                .map_err(|_| OidcError::Configuration)?,
            transport: Transport::new(allow_private_targets),
        })
    }

    async fn discover(&self) -> Result<Discovered, OidcError> {
        self.discover_with_keys(documents::Purpose::Interactive)
            .await
    }

    async fn discover_with_keys(
        &self,
        purpose: documents::Purpose,
    ) -> Result<Discovered, OidcError> {
        tokio::time::timeout(Duration::from_secs(15), self.discover_inner(purpose))
            .await
            .map_err(|_| diagnosed(OidcError::Unavailable, "discovery_timeout"))?
            .map_err(discovery_error)
    }

    async fn metadata_document(&self) -> Result<Arc<Value>, OidcError> {
        let url = format!(
            "{}/.well-known/openid-configuration",
            self.definition.issuer().as_str().trim_end_matches('/')
        );
        documents::fetch(self.transport, &url, documents::Purpose::Interactive, None)
            .await
            .map_err(|error| {
                let reason = match error {
                    OidcError::InvalidResponse => "invalid_metadata_response",
                    _ => "metadata_fetch_failed",
                };
                diagnosed(error, reason)
            })
            .map_err(discovery_error)
    }

    fn client_secret(&self) -> Result<ClientSecret, OidcError> {
        match &self.credential {
            Credential::Shared(value) => Ok(ClientSecret::new(
                value
                    .expose_utf8()
                    .map_err(|_| OidcError::Configuration)?
                    .to_owned(),
            )),
            Credential::Apple(key) => {
                key.assertion(self.definition.client_id(), Utc::now().timestamp())
            }
        }
    }

    fn auth_type(&self) -> AuthType {
        match self.credential {
            Credential::Apple(_) => AuthType::RequestBody,
            Credential::Shared(_) => AuthType::BasicAuth,
        }
    }

    async fn discover_inner(
        &self,
        key_purpose: documents::Purpose,
    ) -> Result<Discovered, OidcError> {
        let document = self.metadata_document().await?;
        validate_metadata(&document, &self.definition)?;
        for name in [
            "authorization_endpoint",
            "token_endpoint",
            "jwks_uri",
            "userinfo_endpoint",
            "revocation_endpoint",
            "end_session_endpoint",
        ] {
            if let Some(endpoint) = document.get(name).and_then(Value::as_str) {
                let parts = hubuum_outbound_http::validate_outbound_url(endpoint)
                    .map_err(|_| OidcError::Configuration)?;
                hubuum_outbound_http::screen_host(
                    parts.host(),
                    parts.port(),
                    self.transport.allow_private_targets(),
                    false,
                )
                .await
                .map_err(|error| {
                    if error.is_dns_failure() {
                        diagnosed(OidcError::Unavailable, "endpoint_dns_failure")
                    } else {
                        diagnosed(OidcError::Configuration, "endpoint_disallowed")
                    }
                })?;
            }
        }
        let metadata: Metadata = serde_json::from_value(document.as_ref().clone())
            .map_err(|_| diagnosed(OidcError::InvalidResponse, "invalid_metadata"))?;
        let keys = documents::fetch(
            self.transport,
            metadata.jwks_uri().as_str(),
            key_purpose,
            None,
        )
        .await
        .map_err(|error| diagnosed(error, "jwks_fetch_failed"))?;
        let jwks = signing::verification_keys(
            keys.as_ref().clone(),
            metadata.id_token_signing_alg_values_supported(),
            self.definition.signing_algorithms(),
        )
        .map_err(|error| diagnosed(error, "unusable_jwks"))?;
        Ok(Discovered {
            client: Client::from_provider_metadata(
                metadata.set_jwks(jwks),
                ClientId::new(self.definition.client_id().to_owned()),
                Some(self.client_secret()?),
            )
            .set_auth_type(self.auth_type())
            .set_redirect_uri(self.callback.clone()),
            userinfo: document
                .get("userinfo_endpoint")
                .and_then(Value::as_str)
                .map(str::to_owned),
            response_issuer: document.get("authorization_response_iss_parameter_supported")
                == Some(&Value::Bool(true)),
        })
    }

    /// Discovery and all discovered destinations are validated before redirecting.
    pub async fn check_configuration(&self) -> Result<(), OidcError> {
        self.discover().await.map(|_| ())
    }

    pub async fn begin(
        &self,
        interaction: hubuum_domain::InteractionId,
        fresh: bool,
    ) -> Result<Authorization, OidcError> {
        let discovered = self.discover().await?;
        self.authorize(&discovered, interaction, fresh)
    }

    fn authorize(
        &self,
        discovered: &Discovered,
        interaction: hubuum_domain::InteractionId,
        fresh: bool,
    ) -> Result<Authorization, OidcError> {
        let profile = self.definition.profile();
        if fresh && !profile.supports_fresh_authentication() {
            return Err(OidcError::Configuration);
        }
        let code_state = CodeState::new(interaction);
        let challenge = code_state.challenge();
        let state = code_state.state().to_owned();
        let mut request = discovered
            .client
            .authorize_url(
                CoreAuthenticationFlow::AuthorizationCode,
                move || CsrfToken::new(state),
                Nonce::new_random,
            )
            .set_pkce_challenge(challenge)
            .add_extra_param(
                "response_mode",
                if profile == OidcProfile::Apple {
                    "form_post"
                } else {
                    "query"
                },
            );
        if profile == OidcProfile::Google && self.definition.retain_refresh_tokens() {
            request = request
                .add_extra_param("access_type", "offline")
                .add_extra_param("prompt", "consent");
        }
        for scope in self
            .definition
            .scopes()
            .iter()
            .filter(|scope| scope.as_str() != "openid")
        {
            request = request.add_scope(Scope::new(scope.clone()));
        }
        if fresh {
            request = request.set_max_age(Duration::ZERO);
        }
        let (url, _state, nonce) = request.url();
        Ok(Authorization {
            url: url.to_string(),
            pending: PendingLogin {
                code_state,
                nonce: nonce.secret().to_owned(),
                issuer: self.definition.issuer().as_str().to_owned(),
                client_id: self.definition.client_id().to_owned(),
                callback: self.callback.as_str().to_owned(),
                response_issuer: discovered.response_issuer,
            },
        })
    }

    pub async fn exchange(
        &self,
        accepted: AcceptedCallback,
        context: &ExternalAuthenticationContext,
    ) -> Result<Authentication, OidcError> {
        tokio::time::timeout(
            Duration::from_secs(25),
            self.exchange_inner(accepted, context),
        )
        .await
        .map_err(|_| OidcError::Unavailable)?
    }

    async fn exchange_inner(
        &self,
        accepted: AcceptedCallback,
        context: &ExternalAuthenticationContext,
    ) -> Result<Authentication, OidcError> {
        self.check_pending(&accepted.pending)?;
        let discovered = self.discover().await?;
        let grant = GrantResponse::default();
        let response = discovered
            .client
            .exchange_code(AuthorizationCode::new(accepted.code))
            .map_err(|_| OidcError::Configuration)?
            .set_pkce_verifier(PkceCodeVerifier::new(
                accepted.pending.code_state.verifier().to_owned(),
            ))
            .request_async(&|request| grant.clone().inspect(self.transport.send(request)))
            .await;
        let response = grant.decode(response)?;
        let rotated = self.rotated_keys(&discovered, &response).await?;
        self.verify_with_name(
            rotated.as_ref().unwrap_or(&discovered),
            response,
            &accepted.pending.nonce,
            context,
            None,
            accepted.apple_name,
        )
        .await
    }

    /// The application serializes rotation and destroys the previous credential
    /// on any ambiguous exchange. This method never retries a refresh token.
    pub async fn refresh(
        &self,
        retained: RetainedCredentials,
        context: &ExternalAuthenticationContext,
        submitting: impl Fn() -> bool + Clone + Sync,
    ) -> Result<Authentication, OidcError> {
        if retained.issuer != self.definition.issuer().as_str()
            || retained.client_id != self.definition.client_id()
        {
            return Err(OidcError::Denied);
        }
        let discovered = self.discover().await?;
        let transport = self.transport;
        self.refresh_using(&discovered, retained, context, move |request| {
            transport.send_with_dispatch(request, submitting.clone())
        })
        .await
    }

    async fn refresh_using<F>(
        &self,
        discovered: &Discovered,
        retained: RetainedCredentials,
        context: &ExternalAuthenticationContext,
        send: impl Fn(HttpRequest) -> F,
    ) -> Result<Authentication, OidcError>
    where
        F: Future<Output = Result<HttpResponse, OidcError>>,
    {
        let grant = GrantResponse::default();
        let response = discovered
            .client
            .exchange_refresh_token(&retained.refresh.0)
            .map_err(|_| OidcError::Configuration)?
            .request_async(&|request| grant.clone().inspect(send(request)))
            .await;
        let response = grant.decode(response)?;
        let rotated = self.rotated_keys(discovered, &response).await?;
        self.verify_refresh(
            rotated.as_ref().unwrap_or(discovered),
            response,
            retained,
            context,
        )
        .await
    }

    // Only a response from the configured token endpoint can request this refresh.
    // Never replay the already submitted authorization code or refresh token.
    async fn rotated_keys(
        &self,
        discovered: &Discovered,
        response: &ProviderTokenResponse,
    ) -> Result<Option<Discovered>, OidcError> {
        let token = response
            .id_token()
            .ok_or_else(|| diagnosed(OidcError::InvalidResponse, "missing_id_token"))?;
        let algorithm = token
            .signing_alg()
            .map_err(|_| diagnosed(OidcError::InvalidResponse, "invalid_signing_algorithm"))?;
        if self
            .definition
            .signing_algorithms()
            .iter()
            .any(|a| &SigningAlgorithm::from(a) == algorithm)
            && matches!(
                token.signing_key(&discovered.client.id_token_verifier()),
                Err(SignatureVerificationError::NoMatchingKey)
            )
        {
            return self
                .discover_with_keys(documents::Purpose::InteractiveKeyMiss)
                .await
                .map(Some);
        }
        Ok(None)
    }

    async fn verify_refresh(
        &self,
        discovered: &Discovered,
        response: ProviderTokenResponse,
        retained: RetainedCredentials,
        context: &ExternalAuthenticationContext,
    ) -> Result<Authentication, OidcError> {
        let mut authentication = self
            .verify(
                discovered,
                response,
                &retained.nonce,
                context,
                Some((&retained.subject, retained.auth_time)),
            )
            .await?;
        authentication.credentials.get_or_insert(retained);
        Ok(authentication)
    }

    async fn verify(
        &self,
        discovered: &Discovered,
        response: ProviderTokenResponse,
        nonce: &str,
        context: &ExternalAuthenticationContext,
        expected: Option<(&str, Option<DateTime<Utc>>)>,
    ) -> Result<Authentication, OidcError> {
        self.verify_with_name(discovered, response, nonce, context, expected, None)
            .await
    }

    async fn verify_with_name(
        &self,
        discovered: &Discovered,
        response: ProviderTokenResponse,
        nonce: &str,
        context: &ExternalAuthenticationContext,
        expected: Option<(&str, Option<DateTime<Utc>>)>,
        apple_name: Option<String>,
    ) -> Result<Authentication, OidcError> {
        let bearer = response
            .token_type()
            .as_ref()
            .eq_ignore_ascii_case("bearer");
        let access = response.access_token().secret();
        let valid_access = if bearer {
            valid_bearer(access)
        } else {
            valid_token(access)
        };
        if !valid_access {
            return Err(diagnosed(
                OidcError::InvalidResponse,
                "invalid_access_token",
            ));
        }
        let refresh = response
            .refresh_token()
            .cloned()
            .map(RetainedRefreshToken::try_from)
            .transpose()?;
        let token = response.id_token().ok_or(OidcError::InvalidResponse)?;
        let algorithm = token
            .signing_alg()
            .map_err(|_| OidcError::InvalidResponse)?;
        if !self
            .definition
            .signing_algorithms()
            .iter()
            .any(|configured| &SigningAlgorithm::from(configured) == algorithm)
        {
            return Err(diagnosed(
                OidcError::InvalidResponse,
                "disallowed_signing_algorithm",
            ));
        }
        let now = Utc::now();
        // The verifier also enforces the issuer's advertised signing algorithms.
        let verifier = discovered
            .client
            .id_token_verifier()
            .set_issue_time_verifier_fn(move |issued| {
                if issued > now + chrono::Duration::seconds(60) {
                    Err("future issue time".into())
                } else {
                    Ok(())
                }
            });
        let nonce = Nonce::new(nonce.to_owned());
        let claims = token
            .claims(&verifier, |received: Option<&Nonce>| {
                // OIDC Core 12.2 permits omission only in a refresh response. Any
                // supplied nonce must still match the original authentication.
                if expected.is_some() && received.is_none() {
                    Ok(())
                } else {
                    (&nonce).verify(received)
                }
            })
            .map_err(claims_error)?;
        if claims.issuer().as_str() != self.definition.issuer().as_str()
            || claims.audiences().len() != 1
            || claims.audiences()[0].as_str() != self.definition.client_id()
            || claims
                .authorized_party()
                .is_some_and(|party| party.as_str() != self.definition.client_id())
            || claims.expiration() <= claims.issue_time()
            || expected.is_some_and(|(subject, auth_time)| {
                subject != claims.subject().as_str()
                    || claims
                        .auth_time()
                        .is_some_and(|supplied| Some(supplied) != auth_time)
            })
        {
            return Err(diagnosed(OidcError::Denied, "inconsistent_id_token_claims"));
        }
        if let Some(expected_hash) = claims.access_token_hash() {
            let hash = AccessTokenHash::from_token(
                response.access_token(),
                token
                    .signing_alg()
                    .map_err(|_| OidcError::InvalidResponse)?,
                token
                    .signing_key(&verifier)
                    .map_err(|_| OidcError::InvalidResponse)?,
            )
            .map_err(|_| OidcError::InvalidResponse)?;
            if &hash != expected_hash {
                return Err(diagnosed(
                    OidcError::InvalidResponse,
                    "access_token_hash_mismatch",
                ));
            }
        }
        // CoreIdToken retains the original signing input. Decoding that payload
        // preserves duplicate custom members until the strict JSON parser sees them.
        let compact = token.to_string();
        let payload = compact
            .split('.')
            .nth(1)
            .ok_or(OidcError::InvalidResponse)?;
        let bytes = URL_SAFE_NO_PAD
            .decode(payload)
            .map_err(|_| OidcError::InvalidResponse)?;
        let id_document = profile::parse(&bytes)?;
        // Apple's verified-email flag can be a string. Keep strict decoding
        // for the standard boolean claims on all other issuers.
        if ["email_verified", "phone_number_verified"]
            .iter()
            .any(|field| {
                id_document.get(field).is_some_and(|value| {
                    value.is_string()
                        && !(self.definition.profile() == OidcProfile::Apple
                            && *field == "email_verified")
                })
            })
        {
            return Err(OidcError::InvalidResponse);
        }
        let id_memberships =
            self.membership_claims(&id_document, MembershipClaimSource::IdToken, now, false)?;
        // UserInfo is requested only when the configured membership source needs
        // it; its subject must match the signed ID token exactly.
        let userinfo = if needs_userinfo(&self.definition) {
            if !bearer {
                return Err(OidcError::Configuration);
            }
            let endpoint = discovered
                .userinfo
                .as_ref()
                .ok_or(OidcError::Configuration)?;
            let request = openidconnect::http::Request::builder()
                .uri(endpoint)
                .header("accept", "application/json")
                .header("authorization", format!("Bearer {access}"))
                .body(Vec::new())
                .map_err(|_| OidcError::InvalidResponse)?;
            let reply = self.transport.send_userinfo(request).await?;
            Some(userinfo_profile(&reply, claims.subject().as_str())?)
        } else {
            None
        };
        let profile = ExternalIdentityProfile::new(
            ExternalSubject::new(claims.subject().as_str())
                .map_err(|_| OidcError::InvalidResponse)?,
            if self.definition.profile() == OidcProfile::Apple {
                apple_name
            } else {
                id_document
                    .get("preferred_username")
                    .or_else(|| id_document.get("name"))
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
            },
            claims.email().map(|value| value.as_str().to_owned()),
        )
        .map_err(|_| OidcError::InvalidResponse)?;
        let memberships = match userinfo.as_ref() {
            Some((document, paginated)) => {
                self.membership_claims(document, MembershipClaimSource::Userinfo, now, *paginated)?
            }
            None => id_memberships,
        };
        let authentication = context
            .verified_oidc(self.definition.issuer().as_str(), profile, memberships, now)
            .map_err(OidcError::from)?;
        let credentials = refresh.map(|refresh| RetainedCredentials {
            refresh,
            nonce: nonce.secret().to_owned(),
            subject: claims.subject().as_str().to_owned(),
            issuer: self.definition.issuer().as_str().to_owned(),
            client_id: self.definition.client_id().to_owned(),
            auth_time: expected.map_or_else(|| claims.auth_time(), |(_, original)| original),
        });
        Ok(Authentication {
            authentication,
            auth_time: claims.auth_time(),
            credentials,
        })
    }

    fn membership_claims<'a>(
        &self,
        document: &'a Value,
        source: MembershipClaimSource,
        now: DateTime<Utc>,
        paginated: bool,
    ) -> Result<MembershipClaims<'a>, OidcError> {
        if document
            .get("nbf")
            .is_some_and(|value| value.as_i64().is_none_or(|nbf| nbf > now.timestamp()))
        {
            return Err(OidcError::InvalidResponse);
        }
        if paginated {
            return Ok(MembershipClaims::Incomplete);
        }
        if document.get("_claim_names").is_none() && document.get("_claim_sources").is_none() {
            return Ok(MembershipClaims::Complete { source, document });
        }
        if let ProviderMembership::ProviderGroups {
            claim_source,
            claim_pointer,
            ..
        } = self.definition.membership()
            && *claim_source == source
            && let Some(root) = claim_pointer.split('/').nth(1)
            && document.pointer(&format!("/_claim_names/{root}")).is_some()
        {
            return Ok(MembershipClaims::Incomplete);
        }
        Err(OidcError::InvalidResponse)
    }

    fn check_pending(&self, pending: &PendingLogin) -> Result<(), OidcError> {
        if pending.issuer != self.definition.issuer().as_str()
            || pending.client_id != self.definition.client_id()
            || pending.callback != self.callback.as_str()
        {
            return Err(OidcError::Denied);
        }
        Ok(())
    }

    pub async fn revoke(&self, credentials: RetainedCredentials) -> Result<bool, OidcError> {
        if credentials.issuer != self.definition.issuer().as_str()
            || credentials.client_id != self.definition.client_id()
        {
            return Err(OidcError::Denied);
        }
        let document = self.metadata_document().await?;
        self.revoke_from_metadata(&document, credentials.refresh.0, |request| {
            self.transport.send(request)
        })
        .await
    }

    async fn revoke_from_metadata<F: Future<Output = Result<HttpResponse, OidcError>>>(
        &self,
        document: &Value,
        refresh: RefreshToken,
        send: impl Fn(HttpRequest) -> F + Sync,
    ) -> Result<bool, OidcError> {
        validate_issuer(document, &self.definition).map_err(discovery_error)?;
        let Some(value) = document.get("revocation_endpoint") else {
            return Ok(false);
        };
        let url = value.as_str().ok_or(OidcError::Configuration)?;
        check_destination(self.definition.profile(), "revocation_endpoint", url)?;
        let url = RevocationUrl::from_url(endpoint(url)?);
        BasicClient::new(ClientId::new(self.definition.client_id().to_owned()))
            .set_client_secret(self.client_secret()?)
            .set_auth_type(self.auth_type())
            .set_revocation_url(url)
            .revoke_token(StandardRevocableToken::RefreshToken(refresh))
            .map_err(|_| OidcError::Configuration)?
            .request_async(&send)
            .await
            .map_err(|_| OidcError::Unavailable)?;
        Ok(true)
    }
}

pub struct Authorization {
    url: String,
    pending: PendingLogin,
}
impl Authorization {
    pub fn into_parts(self) -> (String, PendingLogin) {
        (self.url, self.pending)
    }
}

/// Serialize only into the application's encrypted, interaction-bound storage.
/// The application also binds browser cookie, revision, deadline and single use.
#[derive(Serialize, Deserialize)]
pub struct PendingLogin {
    #[serde(flatten)]
    code_state: CodeState,
    nonce: String,
    issuer: String,
    client_id: String,
    callback: String,
    response_issuer: bool,
}
impl PendingLogin {
    pub fn state(&self) -> &str {
        self.code_state.state()
    }
    pub fn protectable(&self) -> Result<SecretValue, OidcError> {
        serialize_secret(self)
    }
    pub fn restore(secret: &SecretValue) -> Result<Self, OidcError> {
        serde_json::from_slice(secret.expose()).map_err(|_| OidcError::Denied)
    }
    pub fn accept(
        self,
        state: &str,
        issuer: Option<&str>,
        code: Option<&str>,
        error: Option<&str>,
    ) -> Result<AcceptedCallback, OidcError> {
        if self.issuer == OidcProfile::APPLE_ISSUER {
            return Err(OidcError::Denied);
        }
        self.correlate(state, issuer, code, error)
    }

    pub fn accept_apple_form(
        self,
        state: &str,
        issuer: Option<&str>,
        code: Option<&str>,
        error: Option<&str>,
        user: Option<&str>,
    ) -> Result<AcceptedCallback, OidcError> {
        if self.issuer != OidcProfile::APPLE_ISSUER {
            return Err(OidcError::Denied);
        }
        let mut accepted = self.correlate(state, issuer, code, error)?;
        accepted.apple_name = user.map(apple::display_name).transpose()?.flatten();
        Ok(accepted)
    }

    fn correlate(
        self,
        state: &str,
        issuer: Option<&str>,
        code: Option<&str>,
        error: Option<&str>,
    ) -> Result<AcceptedCallback, OidcError> {
        let code = self.code_state.accept(state, code, error)?;
        if issuer.is_some_and(|issuer| issuer != self.issuer)
            || self.response_issuer && issuer.is_none()
        {
            return Err(OidcError::Denied);
        }
        Ok(AcceptedCallback {
            pending: self,
            code,
            apple_name: None,
        })
    }
}
pub struct AcceptedCallback {
    pending: PendingLogin,
    code: String,
    apple_name: Option<String>,
}

// RFC 6749, Appendix A.12 and A.17. Opaque tokens may include ASCII spaces.
fn valid_token(value: &str) -> bool {
    !value.trim().is_empty() && value.bytes().all(|byte| (b' '..=b'~').contains(&byte))
}

// RFC 6750 §2.1 permits padding only at the end of a bearer credential.
fn valid_bearer(value: &str) -> bool {
    let token = value.trim_end_matches('=');
    !token.is_empty()
        && token.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'+' | b'/')
        })
}

#[derive(Serialize, Deserialize)]
#[serde(try_from = "RefreshToken")]
struct RetainedRefreshToken(RefreshToken);

impl TryFrom<RefreshToken> for RetainedRefreshToken {
    type Error = OidcError;

    fn try_from(token: RefreshToken) -> Result<Self, Self::Error> {
        if !valid_token(token.secret()) {
            return Err(diagnosed(
                OidcError::InvalidResponse,
                "invalid_refresh_token",
            ));
        }
        Ok(Self(token))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetainedCredentials {
    refresh: RetainedRefreshToken,
    nonce: String,
    subject: String,
    issuer: String,
    client_id: String,
    auth_time: Option<DateTime<Utc>>,
}
impl RetainedCredentials {
    pub fn protectable(&self) -> Result<SecretValue, OidcError> {
        serialize_secret(self)
    }
    pub fn restore(secret: &SecretValue) -> Result<Self, OidcError> {
        serde_json::from_slice(secret.expose()).map_err(|_| OidcError::Denied)
    }
}

pub struct Authentication {
    authentication: VerifiedExternalAuthentication,
    auth_time: Option<DateTime<Utc>>,
    credentials: Option<RetainedCredentials>,
}
impl Authentication {
    pub fn proof(&self) -> &VerifiedExternalAuthentication {
        &self.authentication
    }
    pub fn into_parts(self) -> (VerifiedExternalAuthentication, Option<RetainedCredentials>) {
        (self.authentication, self.credentials)
    }
    pub fn fresh(
        self,
        request: FreshExternalAuthenticationRequest,
    ) -> Result<FreshExternalAuthentication, OidcError> {
        self.fresh_with_credentials(request).map(|(proof, _)| proof)
    }
    pub fn fresh_with_credentials(
        self,
        request: FreshExternalAuthenticationRequest,
    ) -> Result<(FreshExternalAuthentication, Option<RetainedCredentials>), OidcError> {
        let proof = request
            .verify(self.authentication, self.auth_time, Utc::now())
            .map_err(|_| OidcError::Denied)?;
        Ok((proof, self.credentials))
    }
}

fn serialize_secret(value: &impl Serialize) -> Result<SecretValue, OidcError> {
    SecretValue::new(serde_json::to_vec(value).map_err(|_| OidcError::InvalidResponse)?)
        .map_err(|_| OidcError::InvalidResponse)
}
fn endpoint(value: &str) -> Result<Url, OidcError> {
    let url = Url::parse(value).map_err(|_| OidcError::Configuration)?;
    if value.len() > 2048
        || value.chars().any(|c| c.is_whitespace() || c.is_control())
        || url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.query().is_some()
    {
        return Err(OidcError::Configuration);
    }
    Ok(url)
}
fn userinfo_profile(
    reply: &openidconnect::HttpResponse,
    signed_subject: &str,
) -> Result<(Value, bool), OidcError> {
    if reply.status() != openidconnect::http::StatusCode::OK {
        return Err(OidcError::Denied);
    }
    if !profile::has_json_content_type(reply.headers()) {
        return Err(OidcError::Unavailable);
    }
    let document = profile::parse(reply.body())?;
    if document.get("sub").and_then(Value::as_str) != Some(signed_subject) {
        return Err(OidcError::Denied);
    }
    Ok((document, profile::paginated(reply.headers())?))
}

fn validate_issuer(value: &Value, definition: &OidcProviderDefinition) -> Result<(), OidcError> {
    if value.get("issuer").and_then(Value::as_str) != Some(definition.issuer().as_str()) {
        return Err(diagnosed(OidcError::InvalidResponse, "issuer_mismatch"));
    }
    Ok(())
}

fn check_destination(profile: OidcProfile, name: &str, endpoint: &str) -> Result<(), OidcError> {
    let pinned = match (profile, name) {
        (OidcProfile::Standard, _) => return Ok(()),
        (OidcProfile::Apple, "authorization_endpoint") => {
            "https://appleid.apple.com/auth/authorize"
        }
        (OidcProfile::Apple, "token_endpoint") => "https://appleid.apple.com/auth/token",
        (OidcProfile::Apple, "jwks_uri") => "https://appleid.apple.com/auth/keys",
        (OidcProfile::Apple, "revocation_endpoint") => "https://appleid.apple.com/auth/revoke",
        (OidcProfile::Google, "authorization_endpoint") => {
            "https://accounts.google.com/o/oauth2/v2/auth"
        }
        (OidcProfile::Google, "token_endpoint") => "https://oauth2.googleapis.com/token",
        (OidcProfile::Google, "jwks_uri") => "https://www.googleapis.com/oauth2/v3/certs",
        (OidcProfile::Google, "revocation_endpoint") => "https://oauth2.googleapis.com/revoke",
        (OidcProfile::Google, "userinfo_endpoint") => {
            "https://openidconnect.googleapis.com/v1/userinfo"
        }
        _ => return Err(OidcError::Configuration),
    };
    if endpoint != pinned {
        return Err(OidcError::Configuration);
    }
    Ok(())
}

fn validate_metadata(value: &Value, definition: &OidcProviderDefinition) -> Result<(), OidcError> {
    validate_issuer(value, definition)?;
    if value
        .get("authorization_response_iss_parameter_supported")
        .is_some_and(|supported| !supported.is_boolean())
    {
        return Err(diagnosed(
            OidcError::InvalidResponse,
            "invalid_issuer_capability",
        ));
    }
    for (name, required) in [
        ("authorization_endpoint", true),
        ("token_endpoint", true),
        ("jwks_uri", true),
        ("userinfo_endpoint", needs_userinfo(definition)),
        ("revocation_endpoint", false),
        ("end_session_endpoint", false),
    ] {
        if required || value.get(name).is_some() {
            value
                .get(name)
                .and_then(Value::as_str)
                .ok_or(OidcError::Configuration)
                .and_then(|target| {
                    endpoint(target)?;
                    check_destination(definition.profile(), name, target)
                })
                .inspect_err(|_| debug!(field = name, "Missing or invalid OIDC endpoint"))?;
        }
    }
    // Apple omits challenge metadata. Still send S256 and the verifier,
    // and require a matching signed nonce on every authorization exchange.
    // An explicit list excluding S256 is never accepted.
    let apple = definition.profile() == OidcProfile::Apple;
    for (name, required, supported_by_default) in [
        ("code_challenge_methods_supported", "S256", apple),
        ("response_types_supported", "code", false),
        (
            "response_modes_supported",
            if apple { "form_post" } else { "query" },
            !apple,
        ),
        (
            "token_endpoint_auth_methods_supported",
            if apple {
                "client_secret_post"
            } else {
                "client_secret_basic"
            },
            !apple,
        ),
    ] {
        let supported = match value.get(name) {
            None => supported_by_default,
            Some(Value::Array(items)) => {
                items.iter().all(Value::is_string)
                    && items.iter().any(|item| item.as_str() == Some(required))
            }
            _ => false,
        };
        if !supported {
            debug!(field = name, "Unsupported OIDC capability");
            return Err(OidcError::Configuration);
        }
    }
    let advertised = value
        .get("id_token_signing_alg_values_supported")
        .and_then(Value::as_array)
        .ok_or_else(|| diagnosed(OidcError::Configuration, "invalid_signing_algorithms"))?;
    if !definition.signing_algorithms().iter().any(|algorithm| {
        let name = algorithm.as_str();
        advertised.iter().any(|value| value.as_str() == Some(name))
    }) {
        return Err(diagnosed(
            OidcError::Configuration,
            "no_common_signing_algorithm",
        ));
    }
    Ok(())
}
// Discovery and JWKS are provider-level requests. Neither submits a user grant.
fn discovery_error(error: OidcError) -> OidcError {
    match error {
        OidcError::Configuration => OidcError::Configuration,
        _ => OidcError::Unavailable,
    }
}

type TokenError = openidconnect::RequestTokenError<
    OidcError,
    openidconnect::StandardErrorResponse<openidconnect::core::CoreErrorResponseType>,
>;

/// Check the wire envelope independently of the SDK, which accepts unknown
/// members and decodes the ID token while deserializing the response.
#[derive(Clone, Default)]
struct GrantResponse {
    envelope: Arc<OnceLock<Result<(), OidcError>>>,
}

impl GrantResponse {
    async fn inspect(
        self,
        pending: impl Future<Output = Result<HttpResponse, OidcError>>,
    ) -> Result<HttpResponse, OidcError> {
        let reply = pending.await?;
        let success = reply.status() == openidconnect::http::StatusCode::OK;
        if success
            || serde_json::from_slice::<Value>(reply.body()).is_ok_and(|doc| has_grant_field(&doc))
        {
            self.envelope
                .get_or_init(|| {
                    if !success {
                        return Err(OidcError::InvalidResponse);
                    }
                    validate_grant_envelope(&reply)
                })
                .clone()?;
        }
        Ok(reply)
    }

    fn decode(
        self,
        response: Result<ProviderTokenResponse, TokenError>,
    ) -> Result<ProviderTokenResponse, OidcError> {
        match self.envelope.get() {
            Some(Ok(())) => response.map_err(|error| match error {
                openidconnect::RequestTokenError::Parse(..) => {
                    diagnosed(OidcError::InvalidResponse, "invalid_grant_response")
                }
                other => token_error(other),
            }),
            Some(Err(error)) => Err(error.clone()),
            None => response.map_err(token_error),
        }
    }
}

fn has_grant_field(document: &Value) -> bool {
    ["access_token", "id_token", "refresh_token"]
        .iter()
        .any(|key| document.get(key).is_some())
}

fn validate_grant_envelope(reply: &HttpResponse) -> Result<(), OidcError> {
    let body = reply.body();
    let document = profile::parse(body).map_err(|_| {
        // An unreadable response provides no identity decision. Use the lenient
        // parser only to distinguish a malformed grant from a gateway error.
        if serde_json::from_slice::<Value>(body).is_ok_and(|doc| has_grant_field(&doc)) {
            OidcError::InvalidResponse
        } else {
            OidcError::Unavailable
        }
    })?;
    if !has_grant_field(&document) {
        return Err(OidcError::Unavailable);
    }
    if document.get("error").is_some() {
        return Err(diagnosed(OidcError::InvalidResponse, "contradictory_grant"));
    }
    if !profile::has_json_content_type(reply.headers()) {
        return Err(diagnosed(
            OidcError::Unavailable,
            "invalid_grant_media_type",
        ));
    }
    // The SDK decodes null and omission as None. Only omission permits reuse.
    if document.get("refresh_token") == Some(&Value::Null) {
        return Err(diagnosed(OidcError::InvalidResponse, "null_refresh_token"));
    }
    Ok(())
}

fn token_error(error: TokenError) -> OidcError {
    use openidconnect::core::CoreErrorResponseType::*;
    match error {
        openidconnect::RequestTokenError::Request(OidcError::InvalidResponse) => {
            OidcError::Unavailable
        }
        openidconnect::RequestTokenError::Request(error) => error,
        openidconnect::RequestTokenError::ServerResponse(response) => match response.error() {
            InvalidGrant => OidcError::Denied,
            InvalidClient | UnauthorizedClient | InvalidRequest | InvalidScope
            | UnsupportedGrantType => OidcError::Configuration,
            Extension(_) => OidcError::Unavailable,
        },
        // An empty or unparseable endpoint response contains no grant decision.
        _ => OidcError::Unavailable,
    }
}

#[cfg(test)]
mod tests;
