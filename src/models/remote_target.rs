use crate::config::runtime::current as get_config;
use hubuum_storage_core::StorageIdentityEvidence;
use percent_encoding::percent_decode_str;
use std::{fmt, str::FromStr};

use chrono::NaiveDateTime;
use hubuum_outbound_http::{OutboundHeaderName, OutboundUrlParts, validate_outbound_url};
use hubuum_templates::{TemplateBatch, TemplateExecution, TemplateLimits};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::config::{DEFAULT_EXPORT_TEMPLATE_FUEL, DEFAULT_EXPORT_TEMPLATE_RECURSION_LIMIT};
use crate::errors::ApiError;
use crate::models::search::{FilterField, SortParam};
use crate::models::{
    CollectionID, HubuumClassID, HubuumClassRelationID, HubuumObjectID, HubuumObjectRelationID,
    REDACTED_DEBUG_VALUE, ResourceRevision, redacted_debug_option,
};
use crate::pagination::{CursorPaginated, CursorValue};

pub use hubuum_domain::RemoteTargetId as RemoteTargetID;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RemoteHttpMethod {
    Get,
    Post,
    Patch,
    Delete,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RemoteTargetSubjectType {
    Collection,
    Class,
    Object,
    ClassRelation,
    ObjectRelation,
}

impl RemoteTargetSubjectType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Collection => "collection",
            Self::Class => "class",
            Self::Object => "object",
            Self::ClassRelation => "class_relation",
            Self::ObjectRelation => "object_relation",
        }
    }
}

impl FromStr for RemoteTargetSubjectType {
    type Err = ApiError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "collection" => Ok(Self::Collection),
            "class" => Ok(Self::Class),
            "object" => Ok(Self::Object),
            "class_relation" => Ok(Self::ClassRelation),
            "object_relation" => Ok(Self::ObjectRelation),
            _ => Err(ApiError::BadRequest(format!(
                "Unsupported remote target subject type: '{value}'"
            ))),
        }
    }
}

impl RemoteHttpMethod {
    pub const ALL: &'static [Self] = &[Self::Get, Self::Post, Self::Patch, Self::Delete];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Post => "post",
            Self::Patch => "patch",
            Self::Delete => "delete",
        }
    }
}

impl FromStr for RemoteHttpMethod {
    type Err = ApiError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "get" => Ok(Self::Get),
            "post" => Ok(Self::Post),
            "patch" => Ok(Self::Patch),
            "delete" => Ok(Self::Delete),
            _ => Err(ApiError::BadRequest(format!(
                "Unsupported remote HTTP method: '{value}'"
            ))),
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RemoteAuthConfig {
    #[default]
    None,
    BearerSecret {
        secret: String,
    },
    BasicSecret {
        username: String,
        secret: String,
    },
    ApiKeySecret {
        header: String,
        secret: String,
    },
}

impl RemoteAuthConfig {
    pub(crate) fn uses_server_credentials(&self) -> bool {
        !matches!(self, Self::None)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ApprovedPath {
    /// The template has no substitutions in its path; the rendered path must
    /// match it exactly.
    Exact(String),
    /// Keep every literal byte preceding the first substitution.
    Prefix(String),
}

/// The HTTPS authority, path boundary and query layout approved for these credentials.
pub(crate) struct CredentialBoundDestination {
    host: String,
    port: u16,
    path: ApprovedPath,
    query: Option<Vec<(String, Option<String>)>>,
}

impl CredentialBoundDestination {
    pub(crate) fn from_template(template: &str) -> Result<Self, ApiError> {
        let rest = template.strip_prefix("https://").ok_or_else(|| {
            ApiError::BadRequest(
                "Credential-bearing targets require a literal HTTPS host and port in url_template"
                    .to_string(),
            )
        })?;
        let authority = rest
            .split(['/', '?', '#'])
            .next()
            .filter(|authority| !authority.contains(['{', '}', '\\']))
            .ok_or_else(|| {
                ApiError::BadRequest(
                    "Credential-bearing targets require a literal HTTPS host and port in url_template"
                        .to_string(),
                )
            })?;
        let parts = validate_outbound_url(&format!("https://{authority}/")).map_err(|_| {
            ApiError::BadRequest(
                "Credential-bearing targets require a literal HTTPS host and port without URL credentials"
                    .to_string(),
            )
        })?;
        // Parse literal pieces with the same URL library as dispatch. Replace
        // expressions first so their contents cannot be mistaken for URL syntax.
        const SLOT: &str = "hubuum-credential-url-slot";
        if template.contains(SLOT) || template.contains("{%") || template.contains("{#") {
            return Err(ApiError::BadRequest("Credential URL templates must use a literal path and query layout with expression substitutions".into()));
        }
        let mut layout = String::new();
        let mut tail = template;
        while let Some((literal, expression)) = tail.split_once("{{") {
            let (_, rest) = expression
                .split_once("}}")
                .ok_or_else(|| ApiError::BadRequest("Unclosed credential URL expression".into()))?;
            layout.push_str(literal);
            layout.push_str(SLOT);
            tail = rest;
        }
        layout.push_str(tail);
        let layout = validate_outbound_url(&layout)
            .map_err(|_| ApiError::BadRequest("Invalid credential URL template".into()))?;
        if rendered_path_escapes(layout.original_path()) {
            return Err(ApiError::BadRequest(
                "Credential URL path contains an ambiguous segment".into(),
            ));
        }
        let query = layout
            .query()
            .map(|query| {
                query
                    .split('&')
                    .map(|pair| {
                        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                        if key.contains(SLOT) {
                            return Err(ApiError::BadRequest(
                                "Credential URL query names must be literal".into(),
                            ));
                        }
                        Ok((
                            key.to_owned(),
                            (!value.contains(SLOT)).then(|| value.to_owned()),
                        ))
                    })
                    .collect::<Result<Vec<_>, ApiError>>()
            })
            .transpose()?;
        Ok(Self {
            host: parts.host().to_owned(),
            port: parts.port(),
            path: ApprovedPath::from_template_path(layout.path(), SLOT),
            query,
        })
    }

    pub(crate) fn validate_rendered(&self, parts: &OutboundUrlParts) -> Result<(), ApiError> {
        if parts.host() != self.host || parts.port() != self.port {
            return Err(ApiError::Forbidden(
                "Rendered destination differs from the credential owner's approved origin"
                    .to_string(),
            ));
        }
        let path = parts.path();
        if rendered_path_escapes(parts.original_path()) {
            return Err(ApiError::Forbidden(
                "Rendered destination contains a path escape".to_string(),
            ));
        }
        let approved = match &self.path {
            ApprovedPath::Exact(expected) => path == expected,
            ApprovedPath::Prefix(prefix) => path.starts_with(prefix),
        };
        let query_matches = match (&self.query, parts.query()) {
            (None, None) => true,
            (Some(expected), Some(actual)) => {
                let mut pairs = actual.split('&');
                expected.iter().all(|(key, value)| {
                    pairs.next().is_some_and(|pair| {
                        let (name, rendered) = pair.split_once('=').unwrap_or((pair, ""));
                        name == key && value.as_deref().is_none_or(|literal| literal == rendered)
                    })
                }) && pairs.next().is_none()
            }
            _ => false,
        };
        if !approved || !query_matches {
            return Err(ApiError::Forbidden(
                "Rendered destination differs from the credential owner's approved path or query"
                    .to_string(),
            ));
        }
        Ok(())
    }
}

impl ApprovedPath {
    fn from_template_path(path_template: &str, slot: &str) -> Self {
        match path_template.find(slot) {
            None => Self::Exact(path_template.to_string()),
            Some(index) => Self::Prefix(path_template[..index].to_owned()),
        }
    }
}

/// Reject dot segments and encoded separators that a downstream server could
/// decode into a path escape.
fn rendered_path_escapes(path: &str) -> bool {
    path.split('/').any(|segment| {
        let decoded = percent_decode_str(segment).collect::<Vec<_>>();
        matches!(decoded.as_slice(), b"." | b"..")
            || decoded.iter().any(|byte| matches!(byte, b'/' | b'\\' | 0))
    })
}

impl fmt::Debug for RemoteAuthConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => formatter.write_str("None"),
            Self::BearerSecret { .. } => formatter
                .debug_struct("BearerSecret")
                .field("secret", &REDACTED_DEBUG_VALUE)
                .finish(),
            Self::BasicSecret { username, .. } => formatter
                .debug_struct("BasicSecret")
                .field("username", username)
                .field("secret", &REDACTED_DEBUG_VALUE)
                .finish(),
            Self::ApiKeySecret { header, .. } => formatter
                .debug_struct("ApiKeySecret")
                .field("header", header)
                .field("secret", &REDACTED_DEBUG_VALUE)
                .finish(),
        }
    }
}

macro_rules! impl_redacted_remote_target_debug {
    ($target:ty, $($field:ident),+ $(,)?) => {
        impl fmt::Debug for $target {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                let mut debug = formatter.debug_struct(stringify!($target));
                $(debug.field(stringify!($field), &self.$field);)+
                debug
                    .field("configuration", &REDACTED_DEBUG_VALUE)
                    .finish()
            }
        }
    };
}

macro_rules! impl_redacted_remote_call_result_debug {
    ($target:ty, $($field:ident),+ $(,)?) => {
        impl fmt::Debug for $target {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                let mut debug = formatter.debug_struct(stringify!($target));
                $(debug.field(stringify!($field), &self.$field);)+
                debug
                    .field("rendered_url", &REDACTED_DEBUG_VALUE)
                    .field("response_headers", &REDACTED_DEBUG_VALUE)
                    .field("response_body_preview", &REDACTED_DEBUG_VALUE)
                    .field("error", &redacted_debug_option(&self.error))
                    .finish()
            }
        }
    };
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct RemoteTarget {
    pub id: i32,
    pub collection_id: i32,
    pub class_id: Option<i32>,
    pub name: String,
    pub description: String,
    pub method: RemoteHttpMethod,
    pub url_template: String,
    pub headers_template: serde_json::Value,
    pub body_template: Option<String>,
    pub auth_config: RemoteAuthConfig,
    pub allowed_subject_types: Vec<RemoteTargetSubjectType>,
    pub timeout_ms: i32,
    pub enabled: bool,
    pub created_at: NaiveDateTime,
    pub updated_at: NaiveDateTime,
    pub revision: ResourceRevision,
}

impl_redacted_remote_target_debug!(
    RemoteTarget,
    id,
    collection_id,
    class_id,
    name,
    description,
    method,
    allowed_subject_types,
    timeout_ms,
    enabled,
    created_at,
    updated_at,
);

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct NewRemoteTarget {
    pub collection_id: CollectionID,
    pub class_id: Option<HubuumClassID>,
    pub name: String,
    pub description: String,
    pub method: RemoteHttpMethod,
    pub url_template: String,
    #[serde(default = "empty_json_object")]
    pub headers_template: serde_json::Value,
    pub body_template: Option<String>,
    #[serde(default)]
    pub auth_config: RemoteAuthConfig,
    pub allowed_subject_types: Vec<RemoteTargetSubjectType>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: i32,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

impl_redacted_remote_target_debug!(
    NewRemoteTarget,
    collection_id,
    class_id,
    name,
    description,
    method,
    allowed_subject_types,
    timeout_ms,
    enabled,
);

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct UpdateRemoteTarget {
    pub collection_id: Option<CollectionID>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_double_option"
    )]
    #[schema(value_type = Option<i32>)]
    pub class_id: Option<Option<HubuumClassID>>,
    pub name: Option<String>,
    pub description: Option<String>,
    pub method: Option<RemoteHttpMethod>,
    pub url_template: Option<String>,
    pub headers_template: Option<serde_json::Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_double_option"
    )]
    #[schema(value_type = Option<String>)]
    pub body_template: Option<Option<String>>,
    pub auth_config: Option<RemoteAuthConfig>,
    pub allowed_subject_types: Option<Vec<RemoteTargetSubjectType>>,
    pub timeout_ms: Option<i32>,
    pub enabled: Option<bool>,
}

impl_redacted_remote_target_debug!(
    UpdateRemoteTarget,
    collection_id,
    class_id,
    name,
    description,
    method,
    allowed_subject_types,
    timeout_ms,
    enabled,
);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct RemoteTargetInvokeRequest {
    pub subject: RemoteInvocationSubject,
    #[serde(default)]
    pub parameters: RemoteInvocationParameters,
    #[serde(default)]
    pub body_override: RemoteInvocationBodyOverride,
}

#[derive(Clone, Serialize, PartialEq, Eq, ToSchema)]
#[serde(transparent)]
pub struct RemoteInvocationParameters(serde_json::Value);

impl fmt::Debug for RemoteInvocationParameters {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("RemoteInvocationParameters")
            .field(&REDACTED_DEBUG_VALUE)
            .finish()
    }
}

impl RemoteInvocationParameters {
    pub fn new(value: serde_json::Value) -> Result<Self, ApiError> {
        if value.is_object() {
            Ok(Self(value))
        } else {
            Err(ApiError::BadRequest(
                "parameters must be a JSON object".to_string(),
            ))
        }
    }

    pub fn into_value(self) -> serde_json::Value {
        self.0
    }
}

impl Default for RemoteInvocationParameters {
    fn default() -> Self {
        Self(serde_json::json!({}))
    }
}

impl<'de> Deserialize<'de> for RemoteInvocationParameters {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        Self::new(value).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Serialize, PartialEq, Eq, ToSchema)]
#[serde(transparent)]
pub struct RemoteInvocationBodyOverride(serde_json::Value);

impl fmt::Debug for RemoteInvocationBodyOverride {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("RemoteInvocationBodyOverride")
            .field(&REDACTED_DEBUG_VALUE)
            .finish()
    }
}

impl RemoteInvocationBodyOverride {
    pub fn new(value: serde_json::Value) -> Result<Self, ApiError> {
        if value.is_object() {
            Ok(Self(value))
        } else {
            Err(ApiError::BadRequest(
                "body_override must be a JSON object".to_string(),
            ))
        }
    }

    pub fn into_value(self) -> serde_json::Value {
        self.0
    }
}

impl Default for RemoteInvocationBodyOverride {
    fn default() -> Self {
        Self(serde_json::json!({}))
    }
}

impl<'de> Deserialize<'de> for RemoteInvocationBodyOverride {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        Self::new(value).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RemoteInvocationSubject {
    Collection {
        collection_id: CollectionID,
    },
    Class {
        class_id: HubuumClassID,
    },
    Object {
        class_id: HubuumClassID,
        object_id: HubuumObjectID,
    },
    ClassRelation {
        relation_id: HubuumClassRelationID,
    },
    ObjectRelation {
        relation_id: HubuumObjectRelationID,
    },
}

impl RemoteInvocationSubject {
    pub fn subject_type(&self) -> RemoteTargetSubjectType {
        match self {
            Self::Collection { .. } => RemoteTargetSubjectType::Collection,
            Self::Class { .. } => RemoteTargetSubjectType::Class,
            Self::Object { .. } => RemoteTargetSubjectType::Object,
            Self::ClassRelation { .. } => RemoteTargetSubjectType::ClassRelation,
            Self::ObjectRelation { .. } => RemoteTargetSubjectType::ObjectRelation,
        }
    }

    pub fn subject_id(&self) -> i32 {
        match self {
            Self::Collection { collection_id } => collection_id.id(),
            Self::Class { class_id } => class_id.id(),
            Self::Object { object_id, .. } => object_id.id(),
            Self::ClassRelation { relation_id } => relation_id.id(),
            Self::ObjectRelation { relation_id } => relation_id.id(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoredRemoteCallTaskPayload {
    pub target_id: RemoteTargetID,
    #[serde(default)]
    pub target_revision: Option<ResourceRevision>,
    pub subject: RemoteInvocationSubject,
    pub parameters: RemoteInvocationParameters,
    pub body_override: RemoteInvocationBodyOverride,
}

impl StoredRemoteCallTaskPayload {
    pub(crate) fn validate_target_revision(
        &self,
        revision: ResourceRevision,
    ) -> Result<(), ApiError> {
        if self.target_revision != Some(revision) {
            return Err(ApiError::Conflict(
                "Remote target changed or this invocation predates revision binding; submit a new invocation".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct RemoteTemplateContext {
    value: serde_json::Value,
}

impl fmt::Debug for RemoteTemplateContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RemoteTemplateContext")
            .finish_non_exhaustive()
    }
}

impl RemoteTemplateContext {
    pub fn new(value: serde_json::Value) -> Result<Self, ApiError> {
        if value.is_object() {
            Ok(Self { value })
        } else {
            Err(ApiError::InternalServerError(
                "remote template context must be a JSON object".to_string(),
            ))
        }
    }

    pub fn insert(
        &mut self,
        key: impl Into<String>,
        value: serde_json::Value,
    ) -> Result<(), ApiError> {
        let object = self.value.as_object_mut().ok_or_else(|| {
            ApiError::InternalServerError("remote template context is not an object".to_string())
        })?;
        object.insert(key.into(), value);
        Ok(())
    }

    pub fn into_value(self) -> serde_json::Value {
        self.value
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct RemoteCallResult {
    pub id: i32,
    pub task_id: i32,
    pub target_id: Option<i32>,
    pub subject_type: String,
    pub subject_id: i32,
    pub method: String,
    pub rendered_url: String,
    pub response_status: Option<i32>,
    pub response_headers: Option<serde_json::Value>,
    pub response_body_preview: Option<String>,
    pub duration_ms: i32,
    pub success: bool,
    pub error: Option<String>,
    pub created_at: NaiveDateTime,
}

impl_redacted_remote_call_result_debug!(
    RemoteCallResult,
    id,
    task_id,
    target_id,
    subject_type,
    subject_id,
    method,
    response_status,
    duration_ms,
    success,
    created_at,
);

impl UpdateRemoteTarget {
    pub(crate) fn changes_binding(&self) -> bool {
        self.collection_id.is_some()
            || self.class_id.is_some()
            || self.method.is_some()
            || self.url_template.is_some()
            || self.headers_template.is_some()
            || self.body_template.is_some()
            || self.auth_config.is_some()
            || self.allowed_subject_types.is_some()
    }

    pub(crate) fn requires_credential_owner(&self, existing: &RemoteTarget) -> bool {
        (existing.auth_config.uses_server_credentials()
            || self
                .auth_config
                .as_ref()
                .is_some_and(RemoteAuthConfig::uses_server_credentials))
            && (self.changes_binding() || self.enabled == Some(true))
    }

    pub fn is_empty(&self) -> bool {
        self.collection_id.is_none()
            && self.class_id.is_none()
            && self.name.is_none()
            && self.description.is_none()
            && self.method.is_none()
            && self.url_template.is_none()
            && self.headers_template.is_none()
            && self.body_template.is_none()
            && self.auth_config.is_none()
            && self.allowed_subject_types.is_none()
            && self.timeout_ms.is_none()
            && self.enabled.is_none()
    }
}

/// Raw definition fields, collected at the API or persisted-data boundary.
pub struct RemoteTargetDefinition<'a> {
    pub class_id: Option<i32>,
    pub url_template: &'a str,
    pub headers_template: &'a serde_json::Value,
    pub body_template: Option<&'a str>,
    pub auth_config: &'a RemoteAuthConfig,
    pub allowed_subject_types: &'a [RemoteTargetSubjectType],
    pub timeout_ms: i32,
}

pub struct ValidatedRemoteTargetDefinition<'a> {
    input: RemoteTargetDefinition<'a>,
    templates: RemoteTemplateSources,
}

impl fmt::Debug for ValidatedRemoteTargetDefinition<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValidatedRemoteTargetDefinition")
            .finish_non_exhaustive()
    }
}

impl ValidatedRemoteTargetDefinition<'_> {
    pub fn input(&self) -> &RemoteTargetDefinition<'_> {
        &self.input
    }
    pub(crate) fn templates(&self) -> &RemoteTemplateSources {
        &self.templates
    }
}

impl<'a> RemoteTargetDefinition<'a> {
    pub async fn validate(self) -> Result<ValidatedRemoteTargetDefinition<'a>, ApiError> {
        let Self {
            class_id,
            url_template,
            headers_template,
            body_template,
            auth_config,
            allowed_subject_types,
            timeout_ms,
        } = self;
        if timeout_ms <= 0 {
            return Err(ApiError::BadRequest(
                "timeout_ms must be greater than 0".to_string(),
            ));
        }
        let templates =
            RemoteTemplateSources::new(url_template, headers_template, body_template, auth_config)?;
        let headers = &templates.headers;
        let (recursion_limit, fuel) = remote_template_limits();
        let limits = TemplateLimits::new(recursion_limit, fuel);
        let mut batch = TemplateBatch::new(0);
        let sources = std::iter::once(("url_template", url_template))
            .chain(body_template.map(|body| ("body_template", body)))
            .chain(
                headers
                    .iter()
                    .map(|(_, source)| ("header template", source)),
            );
        let mut labels = Vec::new();
        for (label, source) in sources {
            batch
                .push(TemplateExecution::new("template", source, limits))
                .map_err(|error| ApiError::BadRequest(format!("Invalid {label}: {error}")))?;
            labels.push(label);
        }
        batch.validate().await.map_err(|error| {
            let label = error
                .template_index()
                .and_then(|index| labels.get(index))
                .copied()
                .unwrap_or("template batch");
            ApiError::BadRequest(format!("Invalid {label}: {error}"))
        })?;
        validate_allowed_subject_types(allowed_subject_types)?;
        validate_class_scope(class_id, allowed_subject_types)?;
        Ok(ValidatedRemoteTargetDefinition {
            input: self,
            templates,
        })
    }
}

pub fn validate_class_scope(
    class_id: Option<i32>,
    allowed_subject_types: &[RemoteTargetSubjectType],
) -> Result<(), ApiError> {
    let allows_objects = allowed_subject_types.contains(&RemoteTargetSubjectType::Object);
    match (allows_objects, class_id) {
        (true, None) => Err(ApiError::BadRequest(
            "class_id is required when allowed_subject_types includes 'object'".to_string(),
        )),
        (false, Some(_)) => Err(ApiError::BadRequest(
            "class_id is only valid when allowed_subject_types includes 'object'".to_string(),
        )),
        _ => Ok(()),
    }
}

pub fn validate_allowed_subject_types(
    allowed_subject_types: &[RemoteTargetSubjectType],
) -> Result<(), ApiError> {
    if allowed_subject_types.is_empty() {
        return Err(ApiError::BadRequest(
            "allowed_subject_types must include at least one subject type".to_string(),
        ));
    }
    let mut seen = std::collections::HashSet::new();
    for subject_type in allowed_subject_types {
        if !seen.insert(*subject_type) {
            return Err(ApiError::BadRequest(format!(
                "allowed_subject_types contains duplicate '{}'",
                subject_type.as_str()
            )));
        }
    }
    Ok(())
}

impl RemoteTarget {
    pub fn allows_subject_type(&self, subject_type: RemoteTargetSubjectType) -> bool {
        self.allowed_subject_types.contains(&subject_type)
    }
}

/// Validated remote header names, string sources and count, shared by target
/// validation and execution. Owned sources travel with the validated target.
pub(crate) struct RemoteHeaderTemplates {
    templates: Vec<(String, String)>,
}

impl RemoteHeaderTemplates {
    pub(crate) fn new(value: &serde_json::Value) -> Result<Self, ApiError> {
        let object = value.as_object().ok_or_else(|| {
            ApiError::BadRequest("headers_template must be a JSON object".to_string())
        })?;
        if object.len() > 128 {
            return Err(ApiError::BadRequest(
                "remote calls support at most 128 headers".into(),
            ));
        }
        let mut templates = Vec::with_capacity(object.len());
        for (name, value) in object {
            if name.trim().is_empty() {
                return Err(ApiError::BadRequest(
                    "header names must not be empty".to_string(),
                ));
            }
            OutboundHeaderName::new(name)
                .map_err(|error| ApiError::BadRequest(error.to_string()))?;
            let source = value.as_str().ok_or_else(|| {
                ApiError::BadRequest("header template values must be strings".to_string())
            })?;
            templates.push((name.clone(), source.to_owned()));
        }
        Ok(Self { templates })
    }

    pub(crate) fn to_value(&self) -> serde_json::Value {
        serde_json::Value::Object(
            self.iter()
                .map(|(name, source)| {
                    (
                        name.to_owned(),
                        serde_json::Value::String(source.to_owned()),
                    )
                })
                .collect(),
        )
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, &str)> + '_ {
        self.templates
            .iter()
            .map(|(name, source)| (name.as_str(), source.as_str()))
    }
}

/// Structural template and credential-origin proofs carried into rendering.
pub(crate) struct RemoteTemplateSources {
    url: String,
    headers: RemoteHeaderTemplates,
    body: Option<String>,
    destination: Option<CredentialBoundDestination>,
}

impl RemoteTemplateSources {
    pub(crate) fn new(
        url: &str,
        headers: &serde_json::Value,
        body: Option<&str>,
        auth: &RemoteAuthConfig,
    ) -> Result<Self, ApiError> {
        validate_auth_config(auth)?;
        let destination = auth
            .uses_server_credentials()
            .then(|| CredentialBoundDestination::from_template(url))
            .transpose()?;
        Ok(Self {
            url: url.to_owned(),
            headers: RemoteHeaderTemplates::new(headers)?,
            body: body.map(str::to_owned),
            destination,
        })
    }
    pub(crate) fn url(&self) -> &str {
        &self.url
    }
    pub(crate) fn headers(&self) -> &RemoteHeaderTemplates {
        &self.headers
    }
    pub(crate) fn body(&self) -> Option<&str> {
        self.body.as_deref()
    }
    pub(crate) fn validate_destination(&self, parts: &OutboundUrlParts) -> Result<(), ApiError> {
        if let Some(destination) = &self.destination {
            destination.validate_rendered(parts)?;
        }
        Ok(())
    }
}

fn validate_auth_config(auth_config: &RemoteAuthConfig) -> Result<(), ApiError> {
    let valid_secret = |secret: &str| {
        !secret.trim().is_empty()
            && secret
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    };
    let secret = match auth_config {
        RemoteAuthConfig::None => return Ok(()),
        RemoteAuthConfig::ApiKeySecret { header, secret } => {
            OutboundHeaderName::new(header)
                .map_err(|error| ApiError::BadRequest(error.to_string()))?;
            secret
        }
        RemoteAuthConfig::BearerSecret { secret }
        | RemoteAuthConfig::BasicSecret { secret, .. } => secret,
    };

    if valid_secret(secret) {
        Ok(())
    } else {
        Err(ApiError::BadRequest(
            "remote auth secret references must contain only letters, numbers, and underscores"
                .to_string(),
        ))
    }
}

pub(crate) fn remote_template_limits() -> (usize, u64) {
    get_config()
        .map(|config| {
            (
                config.export_template_recursion_limit,
                config.export_template_fuel,
            )
        })
        .unwrap_or((
            DEFAULT_EXPORT_TEMPLATE_RECURSION_LIMIT,
            DEFAULT_EXPORT_TEMPLATE_FUEL,
        ))
}

fn deserialize_double_option<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Some(Option::<T>::deserialize(deserializer)?))
}

fn empty_json_object() -> serde_json::Value {
    serde_json::json!({})
}

fn default_timeout_ms() -> i32 {
    10_000
}

fn default_enabled() -> bool {
    true
}

impl CursorPaginated for RemoteTarget {
    fn supports_sort(field: &FilterField) -> bool {
        matches!(
            field,
            FilterField::Id
                | FilterField::Name
                | FilterField::Description
                | FilterField::CollectionId
                | FilterField::CreatedAt
                | FilterField::UpdatedAt
                | FilterField::Revision
        )
    }

    fn cursor_value(&self, field: &FilterField) -> Result<CursorValue, ApiError> {
        match field {
            FilterField::Id => Ok(CursorValue::Integer(self.id as i64)),
            FilterField::Name => Ok(CursorValue::String(self.name.clone())),
            FilterField::Description => Ok(CursorValue::String(self.description.clone())),
            FilterField::CollectionId => Ok(CursorValue::Integer(self.collection_id as i64)),
            FilterField::CreatedAt => Ok(CursorValue::DateTime(self.created_at)),
            FilterField::UpdatedAt => Ok(CursorValue::DateTime(self.updated_at)),
            FilterField::Revision => Ok(CursorValue::Integer(self.revision.get())),
            _ => Err(ApiError::BadRequest(format!(
                "Unsupported sort field '{}' for remote targets",
                field
            ))),
        }
    }

    fn default_sort() -> Vec<SortParam> {
        vec![SortParam {
            field: FilterField::Id,
            descending: false,
        }]
    }

    fn tie_breaker_sort() -> Vec<SortParam> {
        Self::default_sort()
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use rstest::rstest;

    #[rstest]
    #[case::path("https://service.example/hook/{{ parameters.id }}", true)]
    #[case::query("https://service.example?asset={{ object.id }}", true)]
    #[case::port("https://service.example:8443/hook", true)]
    #[case::host("https://{{ parameters.host }}/hook", false)]
    #[case::suffix("https://service.example{{ parameters.suffix }}/hook", false)]
    #[case::port_template("https://service.example:{{ parameters.port }}/hook", false)]
    #[case::scheme("{{ parameters.url }}", false)]
    #[case::credentials("https://user:password@service.example/hook", false)]
    #[case::backslash("https://service.example\\@elsewhere.example/hook", false)]
    #[case::http("http://service.example/hook", false)]
    fn credential_destination_requires_literal_authority(
        #[case] template: &str,
        #[case] valid: bool,
    ) {
        assert_eq!(
            CredentialBoundDestination::from_template(template).is_ok(),
            valid
        );
    }

    #[rstest]
    #[case::same_origin("https://service.example/other", true)]
    #[case::default_port("https://service.example:443/hook", true)]
    #[case::other_host("https://elsewhere.example/hook", false)]
    #[case::other_port("https://service.example:8443/hook", false)]
    #[case::userinfo("https://service.example@elsewhere.example/hook", false)]
    #[case::downgrade("http://service.example/hook", false)]
    fn rendered_credential_destination_stays_on_approved_origin(
        #[case] url: &str,
        #[case] valid: bool,
    ) {
        let destination = CredentialBoundDestination::from_template(
            "https://service.example/{{ parameters.path }}",
        )
        .unwrap();
        let accepted = validate_outbound_url(url)
            .is_ok_and(|parts| destination.validate_rendered(&parts).is_ok());
        assert_eq!(accepted, valid);
    }

    use super::*;

    #[rstest]
    #[case::same_path("https://service.example/api/objects/42", true)]
    #[case::below_prefix("https://service.example/api/objects/42/details", true)]
    #[case::undeclared_query("https://service.example/api/objects/42?expand=1", false)]
    #[case::sibling_endpoint("https://service.example/admin/users", false)]
    #[case::dot_segment("https://service.example/api/objects/../admin", false)]
    #[case::encoded_slash("https://service.example/api/objects/..%2fadmin", false)]
    #[case::encoded_dot_segment("https://service.example/api/objects/%2e%2e/admin", false)]
    #[case::encoded_backslash("https://service.example/api/objects/..%5cadmin", false)]
    fn rendered_credential_destination_stays_below_approved_path(
        #[case] url: &str,
        #[case] valid: bool,
    ) {
        let destination = CredentialBoundDestination::from_template(
            "https://service.example/api/objects/{{ parameters.id }}",
        )
        .unwrap();
        let accepted = validate_outbound_url(url)
            .is_ok_and(|parts| destination.validate_rendered(&parts).is_ok());
        assert_eq!(accepted, valid);
    }

    #[rstest]
    #[case("https://service.example/items/record-42", true)]
    #[case("https://service.example/items/other-42", false)]
    fn credential_path_preserves_a_literal_partial_segment(
        #[case] url: &str,
        #[case] expected: bool,
    ) {
        let destination = CredentialBoundDestination::from_template(
            "https://service.example/items/record-{{ parameters.id }}",
        )
        .unwrap();
        assert_eq!(
            destination
                .validate_rendered(&validate_outbound_url(url).unwrap())
                .is_ok(),
            expected
        );
    }

    #[rstest]
    #[case::value("https://service.example/caf%C3%A9/item?asset=42&mode=read", true)]
    #[case::static_parameter("https://service.example/caf%C3%A9/item?asset=42&mode=write", false)]
    #[case::extra_parameter(
        "https://service.example/caf%C3%A9/item?asset=42&mode=read&extra=1",
        false
    )]
    fn declared_query_preserves_fixed_fields(#[case] url: &str, #[case] expected: bool) {
        let destination = CredentialBoundDestination::from_template(
            "https://service.example/café/{{ object.id }}?asset={{ object.id }}&mode=read",
        )
        .unwrap();
        assert_eq!(
            destination
                .validate_rendered(&validate_outbound_url(url).unwrap())
                .is_ok(),
            expected
        );
    }

    #[rstest]
    #[case::exact("https://service.example/hook", true)]
    #[case::exact_with_unapproved_query("https://service.example/hook?asset=2", false)]
    #[case::extra_segment("https://service.example/hook/extra", false)]
    #[case::prefix_collision("https://service.example/hook2", false)]
    fn literal_path_without_substitutions_is_exact(#[case] url: &str, #[case] valid: bool) {
        let destination =
            CredentialBoundDestination::from_template("https://service.example/hook").unwrap();
        let accepted = validate_outbound_url(url)
            .is_ok_and(|parts| destination.validate_rendered(&parts).is_ok());
        assert_eq!(accepted, valid);
    }

    #[rstest]
    #[case::maximum(128, true)]
    #[case::excessive(129, false)]
    #[test]
    fn remote_header_count_is_validated_before_execution(
        #[case] count: usize,
        #[case] accepted: bool,
    ) {
        let headers = serde_json::Value::Object(
            (0..count)
                .map(|index| (format!("X-{index}"), serde_json::json!("{{ value }}")))
                .collect(),
        );

        assert_eq!(RemoteHeaderTemplates::new(&headers).is_ok(), accepted);
    }

    #[test]
    fn remote_http_method_parses_supported_methods() {
        assert_eq!(
            RemoteHttpMethod::from_str("get").unwrap(),
            RemoteHttpMethod::Get
        );
        assert_eq!(
            RemoteHttpMethod::from_str("post").unwrap(),
            RemoteHttpMethod::Post
        );
        assert!(RemoteHttpMethod::from_str("put").is_err());
    }

    #[tokio::test]
    async fn target_parts_validate_templates_and_auth_references() {
        assert!(
            RemoteTargetDefinition {
                class_id: Some(1),
                url_template: "https://example.com/{{ object.id }}",
                headers_template: &serde_json::json!({ "X-Object": "{{ object.name }}" }),
                body_template: Some("{\"id\": {{ object.id }}}"),
                auth_config: &RemoteAuthConfig::BearerSecret {
                    secret: "servicenow_token".to_string(),
                },
                allowed_subject_types: &[RemoteTargetSubjectType::Object],
                timeout_ms: 1000
            }
            .validate()
            .await
            .is_ok()
        );

        assert!(
            RemoteTargetDefinition {
                class_id: Some(1),
                url_template: "https://example.com/{{",
                headers_template: &serde_json::json!({}),
                body_template: None,
                auth_config: &RemoteAuthConfig::None,
                allowed_subject_types: &[RemoteTargetSubjectType::Object],
                timeout_ms: 1000
            }
            .validate()
            .await
            .is_err()
        );
        assert!(
            RemoteTargetDefinition {
                class_id: Some(1),
                url_template: "https://example.com",
                headers_template: &serde_json::json!([]),
                body_template: None,
                auth_config: &RemoteAuthConfig::None,
                allowed_subject_types: &[RemoteTargetSubjectType::Object],
                timeout_ms: 1000
            }
            .validate()
            .await
            .is_err()
        );
        assert!(
            RemoteTargetDefinition {
                class_id: Some(1),
                url_template: "https://example.com",
                headers_template: &serde_json::json!({ "Invalid Header": "{{ object.id }}" }),
                body_template: None,
                auth_config: &RemoteAuthConfig::None,
                allowed_subject_types: &[RemoteTargetSubjectType::Object],
                timeout_ms: 1000
            }
            .validate()
            .await
            .is_err()
        );
        assert!(
            RemoteTargetDefinition {
                class_id: Some(1),
                url_template: "https://example.com",
                headers_template: &serde_json::json!({}),
                body_template: None,
                auth_config: &RemoteAuthConfig::ApiKeySecret {
                    header: "X-API-Key".to_string(),
                    secret: "bad-secret".to_string(),
                },
                allowed_subject_types: &[RemoteTargetSubjectType::Object],
                timeout_ms: 1000
            }
            .validate()
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn curated_filters_are_accepted_in_templates() {
        // The `tojson` filter is documented for remote targets; validation must accept it.
        assert!(
            RemoteTargetDefinition {
                class_id: Some(1),
                url_template: "https://example.com/{{ object.id }}",
                headers_template: &serde_json::json!({ "X-Object": "{{ object.name }}" }),
                body_template: Some("{\"data\": {{ object.data | tojson }}}"),
                auth_config: &RemoteAuthConfig::None,
                allowed_subject_types: &[RemoteTargetSubjectType::Object],
                timeout_ms: 1000
            }
            .validate()
            .await
            .is_ok()
        );
    }

    #[test]
    fn object_targets_require_class_scope() {
        assert!(
            validate_class_scope(None, &[RemoteTargetSubjectType::Object])
                .unwrap_err()
                .to_string()
                .contains("class_id is required")
        );
        assert!(
            validate_class_scope(Some(1), &[RemoteTargetSubjectType::Class])
                .unwrap_err()
                .to_string()
                .contains("class_id is only valid")
        );
        assert!(validate_class_scope(Some(1), &[RemoteTargetSubjectType::Object]).is_ok());
        assert!(validate_class_scope(None, &[RemoteTargetSubjectType::Class]).is_ok());
    }

    #[test]
    fn api_key_header_name_is_validated() {
        // A valid header name passes.
        assert!(
            validate_auth_config(&RemoteAuthConfig::ApiKeySecret {
                header: "X-API-Key".to_string(),
                secret: "inventory_api_key".to_string(),
            })
            .is_ok()
        );

        // An invalid header name is rejected at validation time, not at invocation.
        assert!(
            validate_auth_config(&RemoteAuthConfig::ApiKeySecret {
                header: "Invalid Header".to_string(),
                secret: "inventory_api_key".to_string(),
            })
            .is_err()
        );
    }

    #[tokio::test]
    async fn transport_controlled_header_template_is_rejected() {
        let error = RemoteTargetDefinition {
            class_id: Some(1),
            url_template: "https://example.com",
            headers_template: &serde_json::json!({ "Host": "internal.example" }),
            body_template: None,
            auth_config: &RemoteAuthConfig::None,
            allowed_subject_types: &[RemoteTargetSubjectType::Object],
            timeout_ms: 1000,
        }
        .validate()
        .await
        .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("controlled by the HTTP transport")
        );
    }

    #[test]
    fn transport_controlled_api_key_header_is_rejected() {
        let error = validate_auth_config(&RemoteAuthConfig::ApiKeySecret {
            header: "Proxy-Authorization".to_string(),
            secret: "inventory_api_key".to_string(),
        })
        .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("controlled by the HTTP transport")
        );
    }

    #[test]
    fn remote_auth_debug_redacts_secret_references() {
        let cases = [
            RemoteAuthConfig::BearerSecret {
                secret: "bearer-secret-reference".to_string(),
            },
            RemoteAuthConfig::BasicSecret {
                username: "integration-user".to_string(),
                secret: "basic-secret-reference".to_string(),
            },
            RemoteAuthConfig::ApiKeySecret {
                header: "x-api-key".to_string(),
                secret: "api-key-secret-reference".to_string(),
            },
        ];

        for auth in cases {
            let debug = format!("{auth:?}");

            assert!(debug.contains(REDACTED_DEBUG_VALUE));
            assert!(!debug.contains("secret-reference"));
        }
    }

    #[test]
    fn remote_target_debug_redacts_all_outbound_configuration() {
        let target = NewRemoteTarget {
            collection_id: CollectionID::new(1).unwrap(),
            class_id: None,
            name: "inventory-hook".to_string(),
            description: "Inventory integration".to_string(),
            method: RemoteHttpMethod::Post,
            url_template: "https://example.invalid/hook?key=url-secret".to_string(),
            headers_template: serde_json::json!({"authorization": "header-secret"}),
            body_template: Some("body-secret".to_string()),
            auth_config: RemoteAuthConfig::BearerSecret {
                secret: "auth-secret-reference".to_string(),
            },
            allowed_subject_types: vec![RemoteTargetSubjectType::Object],
            timeout_ms: 1_000,
            enabled: true,
        };

        let debug = format!("{target:?}");

        assert!(debug.contains("inventory-hook"));
        assert!(debug.contains(REDACTED_DEBUG_VALUE));
        for secret in [
            "url-secret",
            "header-secret",
            "body-secret",
            "auth-secret-reference",
        ] {
            assert!(!debug.contains(secret));
        }
    }

    #[test]
    fn remote_invocation_debug_redacts_parameters_body_and_context() {
        let payload = StoredRemoteCallTaskPayload {
            target_id: RemoteTargetID::new(1).unwrap(),
            target_revision: Some(ResourceRevision::INITIAL),
            subject: RemoteInvocationSubject::Collection {
                collection_id: CollectionID::new(2).unwrap(),
            },
            parameters: RemoteInvocationParameters::new(serde_json::json!({
                "token": "parameter-secret"
            }))
            .unwrap(),
            body_override: RemoteInvocationBodyOverride::new(serde_json::json!({
                "password": "body-override-secret"
            }))
            .unwrap(),
        };
        let context = RemoteTemplateContext::new(serde_json::json!({
            "private": "context-secret"
        }))
        .unwrap();

        let payload_debug = format!("{payload:?}");
        let context_debug = format!("{context:?}");

        assert!(payload_debug.contains(REDACTED_DEBUG_VALUE));
        assert!(!payload_debug.contains("parameter-secret"));
        assert!(!payload_debug.contains("body-override-secret"));
        assert!(!context_debug.contains("context-secret"));
    }

    #[test]
    fn remote_call_result_debug_redacts_url_headers_and_body() {
        let result = RemoteCallResult {
            id: 1,
            task_id: 1,
            target_id: Some(2),
            subject_type: "object".to_string(),
            subject_id: 3,
            method: "post".to_string(),
            rendered_url: "https://example.invalid/hook?key=result-url-secret".to_string(),
            response_status: Some(200),
            response_headers: Some(serde_json::json!({
                "set-cookie": "result-header-secret"
            })),
            response_body_preview: Some("result-body-secret".to_string()),
            duration_ms: 12,
            success: true,
            error: Some("result-error-secret".to_string()),
            created_at: chrono::NaiveDate::from_ymd_opt(2026, 8, 10)
                .and_then(|date| date.and_hms_opt(12, 0, 0))
                .expect("static test timestamp must be valid"),
        };

        let debug = format!("{result:?}");

        assert!(debug.contains("response_status: Some(200)"));
        assert!(debug.contains(REDACTED_DEBUG_VALUE));
        assert!(!debug.contains("result-url-secret"));
        assert!(!debug.contains("result-header-secret"));
        assert!(!debug.contains("result-body-secret"));
        assert!(!debug.contains("result-error-secret"));
    }
}

#[derive(serde::Serialize, Clone, ToSchema)]
pub struct RemoteTargetHistory {
    #[serde(skip)]
    #[schema(ignore)]
    pub(crate) logical_identity: Option<StorageIdentityEvidence>,
    pub id: i32,
    pub collection_id: i32,
    pub class_id: Option<i32>,
    pub name: String,
    pub description: String,
    pub method: String,
    pub url_template: String,
    pub headers_template: serde_json::Value,
    pub body_template: Option<String>,
    pub auth_config: serde_json::Value,
    pub allowed_subject_types: serde_json::Value,
    pub timeout_ms: i32,
    pub enabled: bool,
    pub created_at: chrono::NaiveDateTime,
    pub updated_at: chrono::NaiveDateTime,
    pub op: String,
    pub valid_from: chrono::DateTime<chrono::Utc>,
    pub valid_to: Option<chrono::DateTime<chrono::Utc>>,
    pub actor_id: Option<i32>,
    pub history_id: i64,
    pub actor_kind: Option<String>,
    pub initiator_user_id: Option<i32>,
    pub task_id: Option<i32>,
    pub revision: ResourceRevision,
}

impl_redacted_remote_target_debug!(
    RemoteTargetHistory,
    id,
    collection_id,
    class_id,
    name,
    description,
    method,
    allowed_subject_types,
    timeout_ms,
    enabled,
    created_at,
    updated_at,
    op,
    valid_from,
    valid_to,
    actor_id,
    history_id,
    actor_kind,
    initiator_user_id,
    task_id,
);

impl CursorPaginated for RemoteTargetHistory {
    fn supports_sort(field: &FilterField) -> bool {
        matches!(field, FilterField::HistoryId | FilterField::Revision)
    }

    fn cursor_value(&self, field: &FilterField) -> Result<CursorValue, ApiError> {
        Ok(match field {
            FilterField::HistoryId => CursorValue::Integer(self.history_id),
            FilterField::Revision => CursorValue::Integer(self.revision.get()),
            other => {
                return Err(ApiError::BadRequest(format!(
                    "Field '{other}' is not orderable for history"
                )));
            }
        })
    }

    fn default_sort() -> Vec<SortParam> {
        vec![SortParam {
            field: FilterField::HistoryId,
            descending: true,
        }]
    }

    fn tie_breaker_sort() -> Vec<SortParam> {
        Self::default_sort()
    }
}
