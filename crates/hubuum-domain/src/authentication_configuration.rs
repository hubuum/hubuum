//! Validated, non-secret configuration shared across authentication boundaries.
use std::collections::BTreeMap;

use crate::external_authentication::Namespace;
use serde::{Deserialize, Serialize};
use url::Url;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticationConfigurationError(&'static str);
impl std::fmt::Display for AuthenticationConfigurationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for AuthenticationConfigurationError {}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "openapi", schema(value_type = String, format = "uri", max_length = 2048))]
pub struct AuthenticationEndpoint(String);
impl TryFrom<String> for AuthenticationEndpoint {
    type Error = AuthenticationConfigurationError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        let url = Url::parse(&value)
            .map_err(|_| AuthenticationConfigurationError("Invalid authentication endpoint"))?;
        if value.len() > 2048
            || value.chars().any(|c| c.is_whitespace() || c.is_control())
            || url.scheme() != "https"
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || url.query().is_some()
        {
            return Err(AuthenticationConfigurationError(
                "Authentication endpoints require HTTPS without userinfo, query or fragment",
            ));
        }
        Ok(Self(value))
    }
}
impl AuthenticationEndpoint {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum ProviderClientAuthentication {
    ClientSecretBasic,
    ClientSecretPost,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum ProviderAdmission {
    ExistingOnly,
    ProvisionWithoutGrants,
    SubjectAllowlist { subjects: Vec<String> },
}
impl ProviderAdmission {
    fn validate(&self) -> Result<(), AuthenticationConfigurationError> {
        if let Self::SubjectAllowlist { subjects } = self {
            validate_strings(subjects, 1000, 255)?;
            if subjects.is_empty() {
                return Err(AuthenticationConfigurationError(
                    "Subject allowlist must not be empty",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum MembershipClaimSource {
    IdToken,
    Userinfo,
    Profile,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum MembershipKeyMode {
    FullPath,
    ImmutableId,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum ProviderMembership {
    LocalOnly {
        refresh_interval_seconds: u32,
        max_stale_seconds: u32,
    },
    ProviderGroups {
        refresh_interval_seconds: u32,
        max_stale_seconds: u32,
        claim_source: MembershipClaimSource,
        claim_pointer: String,
        key_mode: MembershipKeyMode,
    },
}
impl ProviderMembership {
    fn validate(&self, oidc: bool) -> Result<(), AuthenticationConfigurationError> {
        let (interval, stale) = match self {
            Self::LocalOnly {
                refresh_interval_seconds,
                max_stale_seconds,
            } => (*refresh_interval_seconds, *max_stale_seconds),
            Self::ProviderGroups {
                refresh_interval_seconds,
                max_stale_seconds,
                claim_source,
                claim_pointer,
                ..
            } => {
                validate_pointer(claim_pointer)?;
                if oidc == (*claim_source == MembershipClaimSource::Profile) {
                    return Err(AuthenticationConfigurationError(
                        "Membership claim source does not match provider kind",
                    ));
                }
                (*refresh_interval_seconds, *max_stale_seconds)
            }
        };
        if interval == 0 || stale < interval || interval > 300 || stale > 900 {
            return Err(AuthenticationConfigurationError(
                "Membership freshness must satisfy 1 <= interval <= 300 and interval <= max_stale <= 900",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum OidcSigningAlgorithm {
    RS256,
    ES256,
    #[serde(rename = "ML-DSA-44")]
    MlDsa44,
    #[serde(rename = "ML-DSA-65")]
    MlDsa65,
    #[serde(rename = "ML-DSA-87")]
    MlDsa87,
}

impl OidcSigningAlgorithm {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::RS256 => "RS256",
            Self::ES256 => "ES256",
            Self::MlDsa44 => "ML-DSA-44",
            Self::MlDsa65 => "ML-DSA-65",
            Self::MlDsa87 => "ML-DSA-87",
        }
    }
}

/// Opt-in Keycloak resource-server policy for existing OIDC humans.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DelegatedBearerPolicy {
    audience: String,
    allowed_client_ids: Vec<String>,
}

impl DelegatedBearerPolicy {
    fn validate(&self, login_client: &str) -> Result<(), AuthenticationConfigurationError> {
        validate_text(&self.audience, 255)?;
        validate_strings(&self.allowed_client_ids, 32, 255)?;
        if self.audience.trim().is_empty()
            || self.audience == login_client
            || self.allowed_client_ids.is_empty()
            || self
                .allowed_client_ids
                .iter()
                .any(|v| v.trim().is_empty() || v == login_client || v == &self.audience)
        {
            return Err(AuthenticationConfigurationError(
                "Delegated access requires a dedicated API audience and distinct calling clients",
            ));
        }
        Ok(())
    }

    pub fn audience(&self) -> &str {
        &self.audience
    }
    pub fn allows_client(&self, client: &str) -> bool {
        self.allowed_client_ids.iter().any(|id| id == client)
    }
}

/// Only canonical issuers select provider-specific protocol behavior.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OidcProfile {
    Standard,
    Google,
    Apple,
}

impl OidcProfile {
    pub const GOOGLE_ISSUER: &str = "https://accounts.google.com";
    pub const APPLE_ISSUER: &str = "https://appleid.apple.com";

    pub fn for_issuer(issuer: &str) -> Self {
        match issuer {
            Self::GOOGLE_ISSUER => Self::Google,
            Self::APPLE_ISSUER => Self::Apple,
            _ => Self::Standard,
        }
    }

    pub fn supports_fresh_authentication(self) -> bool {
        self == Self::Standard
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "OidcDefinitionInput")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct OidcProviderDefinition {
    issuer: AuthenticationEndpoint,
    client_id: String,
    client_authentication: ProviderClientAuthentication,
    scopes: Vec<String>,
    #[cfg_attr(feature = "openapi", schema(min_items = 1, max_items = 5))]
    signing_algorithms: Vec<OidcSigningAlgorithm>,
    membership: ProviderMembership,
    admission: ProviderAdmission,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    retain_refresh_tokens: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delegated_bearer: Option<DelegatedBearerPolicy>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OidcDefinitionInput {
    issuer: AuthenticationEndpoint,
    client_id: String,
    client_authentication: ProviderClientAuthentication,
    scopes: Vec<String>,
    signing_algorithms: Vec<OidcSigningAlgorithm>,
    membership: ProviderMembership,
    admission: ProviderAdmission,
    #[serde(default)]
    retain_refresh_tokens: bool,
    #[serde(default)]
    delegated_bearer: Option<DelegatedBearerPolicy>,
}
impl TryFrom<OidcDefinitionInput> for OidcProviderDefinition {
    type Error = AuthenticationConfigurationError;
    fn try_from(value: OidcDefinitionInput) -> Result<Self, Self::Error> {
        validate_text(&value.client_id, 255)?;
        validate_strings(&value.scopes, 32, 128)?;
        let profile = OidcProfile::for_issuer(value.issuer.as_str());
        let authentication = match profile {
            OidcProfile::Apple => ProviderClientAuthentication::ClientSecretPost,
            _ => ProviderClientAuthentication::ClientSecretBasic,
        };
        if value.client_authentication != authentication {
            return Err(AuthenticationConfigurationError(
                "OIDC requires client_secret_basic except for Apple, which requires client_secret_post",
            ));
        }
        if profile != OidcProfile::Standard {
            let profile_scope = if profile == OidcProfile::Apple {
                "name"
            } else {
                "profile"
            };
            if !matches!(value.membership, ProviderMembership::LocalOnly { .. })
                || value.delegated_bearer.is_some()
                || value.signing_algorithms != [OidcSigningAlgorithm::RS256]
                || value
                    .scopes
                    .iter()
                    .any(|scope| !["openid", "email", profile_scope].contains(&scope.as_str()))
            {
                return Err(AuthenticationConfigurationError(
                    "Direct Google and Apple login requires local_only, RS256, identity scopes and no delegated access",
                ));
            }
        }
        if !value.scopes.iter().any(|scope| scope == "openid")
            || value.signing_algorithms.is_empty()
            || value.signing_algorithms.len() > 5
            || value
                .signing_algorithms
                .iter()
                .enumerate()
                .any(|(i, algorithm)| value.signing_algorithms[..i].contains(algorithm))
        {
            return Err(AuthenticationConfigurationError(
                "OIDC requires openid and unique supported signing algorithms",
            ));
        }
        if let Some(policy) = &value.delegated_bearer {
            policy.validate(&value.client_id)?;
            if !value
                .signing_algorithms
                .contains(&OidcSigningAlgorithm::RS256)
            {
                return Err(AuthenticationConfigurationError(
                    "Delegated Keycloak access requires RS256",
                ));
            }
        }
        value.membership.validate(true)?;
        value.admission.validate()?;
        Ok(Self {
            issuer: value.issuer,
            client_id: value.client_id,
            client_authentication: value.client_authentication,
            scopes: value.scopes,
            signing_algorithms: value.signing_algorithms,
            membership: value.membership,
            admission: value.admission,
            retain_refresh_tokens: value.retain_refresh_tokens,
            delegated_bearer: value.delegated_bearer,
        })
    }
}
impl OidcProviderDefinition {
    pub fn profile(&self) -> OidcProfile {
        OidcProfile::for_issuer(self.issuer.as_str())
    }
    pub fn delegated_bearer(&self) -> Option<&DelegatedBearerPolicy> {
        self.delegated_bearer.as_ref()
    }
    pub fn retain_refresh_tokens(&self) -> bool {
        self.retain_refresh_tokens
    }
    pub fn scopes(&self) -> &[String] {
        &self.scopes
    }
    pub fn signing_algorithms(&self) -> &[OidcSigningAlgorithm] {
        &self.signing_algorithms
    }
    pub fn membership(&self) -> &ProviderMembership {
        &self.membership
    }
    pub fn admission(&self) -> &ProviderAdmission {
        &self.admission
    }
    pub fn issuer(&self) -> &AuthenticationEndpoint {
        &self.issuer
    }
    pub fn client_id(&self) -> &str {
        &self.client_id
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum OAuthProfile {
    Github,
    JsonUser,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum OAuthSubjectType {
    String,
    Integer,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "OAuthDefinitionInput")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct OAuthProviderDefinition {
    profile: OAuthProfile,
    authorization_endpoint: AuthenticationEndpoint,
    token_endpoint: AuthenticationEndpoint,
    profile_endpoint: AuthenticationEndpoint,
    client_id: String,
    client_authentication: ProviderClientAuthentication,
    scopes: Vec<String>,
    subject_pointer: String,
    subject_type: OAuthSubjectType,
    name_pointer: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    profile_headers: BTreeMap<String, String>,
    membership: ProviderMembership,
    admission: ProviderAdmission,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OAuthDefinitionInput {
    profile: OAuthProfile,
    authorization_endpoint: AuthenticationEndpoint,
    token_endpoint: AuthenticationEndpoint,
    profile_endpoint: AuthenticationEndpoint,
    client_id: String,
    client_authentication: ProviderClientAuthentication,
    scopes: Vec<String>,
    subject_pointer: String,
    subject_type: OAuthSubjectType,
    name_pointer: String,
    #[serde(default)]
    profile_headers: BTreeMap<String, String>,
    membership: ProviderMembership,
    admission: ProviderAdmission,
}
impl TryFrom<OAuthDefinitionInput> for OAuthProviderDefinition {
    type Error = AuthenticationConfigurationError;
    fn try_from(value: OAuthDefinitionInput) -> Result<Self, Self::Error> {
        validate_text(&value.client_id, 255)?;
        validate_strings(&value.scopes, 32, 128)?;
        if value.scopes.iter().any(|scope| {
            !scope.bytes().all(|byte| {
                byte == b'!' || (b'#'..=b'[').contains(&byte) || (b']'..=b'~').contains(&byte)
            })
        }) {
            return Err(AuthenticationConfigurationError(
                "OAuth scopes must be individual ASCII scope tokens",
            ));
        }
        validate_pointer(&value.subject_pointer)?;
        validate_pointer(&value.name_pointer)?;
        if value.profile_headers.len() > 8 {
            return Err(AuthenticationConfigurationError("Too many profile headers"));
        }
        for (name, value) in &value.profile_headers {
            if !(matches!(name.as_str(), "accept" | "user-agent") || name.starts_with("x-"))
                || name.len() > 64
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
                || name.starts_with("x-forwarded-")
            {
                return Err(AuthenticationConfigurationError(
                    "Unsupported profile header",
                ));
            }
            validate_text(value, 512)?;
        }
        value.membership.validate(false)?;
        value.admission.validate()?;
        if value.profile == OAuthProfile::Github
            && (value.authorization_endpoint.as_str() != "https://github.com/login/oauth/authorize"
                || value.token_endpoint.as_str() != "https://github.com/login/oauth/access_token"
                || value.profile_endpoint.as_str() != "https://api.github.com/user"
                || value.subject_pointer != "/id"
                || value.subject_type != OAuthSubjectType::Integer
                || value.name_pointer != "/login"
                || !matches!(value.membership, ProviderMembership::LocalOnly { .. })
                || !value.profile_headers.is_empty()
                || value.client_authentication != ProviderClientAuthentication::ClientSecretPost)
        {
            return Err(AuthenticationConfigurationError(
                "GitHub profile requires its pinned endpoints, integer /id and client_secret_post",
            ));
        }
        Ok(Self {
            profile: value.profile,
            authorization_endpoint: value.authorization_endpoint,
            token_endpoint: value.token_endpoint,
            profile_endpoint: value.profile_endpoint,
            client_id: value.client_id,
            client_authentication: value.client_authentication,
            scopes: value.scopes,
            subject_pointer: value.subject_pointer,
            subject_type: value.subject_type,
            name_pointer: value.name_pointer,
            profile_headers: value.profile_headers,
            membership: value.membership,
            admission: value.admission,
        })
    }
}
impl OAuthProviderDefinition {
    pub fn profile(&self) -> &OAuthProfile {
        &self.profile
    }
    pub fn client_authentication(&self) -> &ProviderClientAuthentication {
        &self.client_authentication
    }
    pub fn scopes(&self) -> &[String] {
        &self.scopes
    }
    pub fn profile_headers(&self) -> &BTreeMap<String, String> {
        &self.profile_headers
    }

    pub fn subject_pointer(&self) -> &str {
        &self.subject_pointer
    }
    pub fn subject_type(&self) -> &OAuthSubjectType {
        &self.subject_type
    }
    pub fn name_pointer(&self) -> &str {
        &self.name_pointer
    }
    pub fn membership(&self) -> &ProviderMembership {
        &self.membership
    }
    pub fn admission(&self) -> &ProviderAdmission {
        &self.admission
    }
    pub fn endpoints(&self) -> [&AuthenticationEndpoint; 3] {
        [
            &self.authorization_endpoint,
            &self.token_endpoint,
            &self.profile_endpoint,
        ]
    }
    pub fn client_id(&self) -> &str {
        &self.client_id
    }
    pub fn identity_namespace(&self) -> String {
        // Encode component boundaries so delimiters in a URL path or JSON
        // Pointer cannot make distinct upstream identities share a binding.
        use sha2::{Digest, Sha256};
        use std::fmt::Write;
        // Header names cannot contain ':' and values cannot contain newlines.
        // BTreeMap order is stable and the binding never exposes header values.
        let mut headers = Sha256::new();
        for (name, value) in &self.profile_headers {
            headers.update(name.as_bytes());
            headers.update(b":");
            headers.update(value.as_bytes());
            headers.update(b"\n");
        }
        let mut digest = String::with_capacity(64);
        for byte in headers.finalize() {
            write!(digest, "{byte:02x}").expect("writing to a string");
        }
        serde_json::to_string(&(
            self.profile_endpoint.as_str(),
            &self.subject_pointer,
            &self.subject_type,
            digest,
        ))
        .expect("OAuth identity components are serializable")
    }
}

/// Persisted browser identity namespace, preserving either the exact OIDC
/// issuer or the canonical OAuth profile tuple. Legacy tuples can be read for
/// restore, while newly issued identities always bind the profile headers.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BrowserIdentityNamespace(Namespace);

impl BrowserIdentityNamespace {
    pub fn from_identity(identity: &crate::ExternalIdentity) -> Self {
        Self(identity.browser_namespace().clone())
    }

    pub fn as_str(&self) -> &str {
        match &self.0 {
            Namespace::Oidc(value) | Namespace::OAuth(value) => value,
        }
    }

    pub fn is_oauth(&self) -> bool {
        matches!(self.0, Namespace::OAuth(_))
    }
}

impl TryFrom<String> for BrowserIdentityNamespace {
    type Error = AuthenticationConfigurationError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.len() > 8 * 1024 {
            return Err(AuthenticationConfigurationError(
                "Identity namespace exceeds its limit",
            ));
        }
        if AuthenticationEndpoint::try_from(value.clone()).is_ok() {
            return Ok(Self(Namespace::Oidc(value)));
        }
        #[derive(Serialize, Deserialize)]
        #[serde(untagged)]
        enum Components {
            Headers(
                AuthenticationEndpoint,
                String,
                OAuthSubjectType,
                crate::InteractionDigest,
            ),
            Legacy(AuthenticationEndpoint, String, OAuthSubjectType),
        }
        let components: Components = serde_json::from_str(&value)
            .map_err(|_| AuthenticationConfigurationError("Invalid browser identity namespace"))?;
        let (Components::Headers(_, pointer, _, _) | Components::Legacy(_, pointer, _)) =
            &components;
        validate_pointer(pointer)?;
        if serde_json::to_string(&components).expect("namespace tuple is serializable") != value {
            return Err(AuthenticationConfigurationError(
                "OAuth identity namespace must be canonical",
            ));
        }
        Ok(Self(Namespace::OAuth(value)))
    }
}

impl From<BrowserIdentityNamespace> for String {
    fn from(value: BrowserIdentityNamespace) -> Self {
        match value.0 {
            Namespace::Oidc(value) | Namespace::OAuth(value) => value,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "AuthorizationConnectionInput")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AuthorizationConnection {
    url: AuthenticationEndpoint,
    connect_timeout_ms: u64,
    request_timeout_ms: u64,
    trust_profile_id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthorizationConnectionInput {
    url: AuthenticationEndpoint,
    connect_timeout_ms: u64,
    request_timeout_ms: u64,
    trust_profile_id: String,
}
impl TryFrom<AuthorizationConnectionInput> for AuthorizationConnection {
    type Error = AuthenticationConfigurationError;
    fn try_from(value: AuthorizationConnectionInput) -> Result<Self, Self::Error> {
        validate_text(&value.trust_profile_id, 64)?;
        if value.connect_timeout_ms == 0
            || value.connect_timeout_ms > value.request_timeout_ms
            || value.request_timeout_ms > 60_000
        {
            return Err(AuthenticationConfigurationError(
                "Connection timeouts must satisfy 1 <= connect <= request <= 60000 milliseconds",
            ));
        }
        Ok(Self {
            url: value.url,
            connect_timeout_ms: value.connect_timeout_ms,
            request_timeout_ms: value.request_timeout_ms,
            trust_profile_id: value.trust_profile_id,
        })
    }
}
impl AuthorizationConnection {
    pub fn url(&self) -> &AuthenticationEndpoint {
        &self.url
    }
    pub const fn connect_timeout_ms(&self) -> u64 {
        self.connect_timeout_ms
    }
    pub const fn request_timeout_ms(&self) -> u64 {
        self.request_timeout_ms
    }
    pub fn trust_profile_id(&self) -> &str {
        &self.trust_profile_id
    }
}

fn validate_text(value: &str, maximum: usize) -> Result<(), AuthenticationConfigurationError> {
    if value.is_empty() || value.len() > maximum || value.chars().any(char::is_control) {
        return Err(AuthenticationConfigurationError(
            "Provider value is empty, too long or contains control characters",
        ));
    }
    Ok(())
}
fn validate_strings(
    values: &[String],
    count: usize,
    maximum: usize,
) -> Result<(), AuthenticationConfigurationError> {
    if values.len() > count {
        return Err(AuthenticationConfigurationError(
            "Provider list exceeds its limit",
        ));
    }
    for (index, value) in values.iter().enumerate() {
        validate_text(value, maximum)?;
        if values[..index].contains(value) {
            return Err(AuthenticationConfigurationError(
                "Provider list contains duplicate values",
            ));
        }
    }
    Ok(())
}
fn validate_pointer(value: &str) -> Result<(), AuthenticationConfigurationError> {
    validate_text(value, 255)?;
    if !value.starts_with('/') || value.split('/').count() > 17 {
        return Err(AuthenticationConfigurationError(
            "Provider field must be a bounded JSON Pointer",
        ));
    }
    let mut bytes = value.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'~' && !matches!(bytes.next(), Some(b'0' | b'1')) {
            return Err(AuthenticationConfigurationError(
                "Invalid JSON Pointer escape",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
