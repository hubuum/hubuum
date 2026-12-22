use actix_web::error::JsonPayloadError;
use actix_web::{
    HttpMessage, HttpRequest, HttpResponse, HttpResponseBuilder, Responder,
    body::BoxBody,
    http::{StatusCode, header, header::HeaderValue},
};
use chrono::{NaiveDate, NaiveDateTime};
use hubuum_budget::{ByteLimit, LimitedWriter};
use hubuum_storage_core::{ApiRequestPolicy, ApiRequestRejection};
use serde::Serialize;
use utoipa::ToSchema;

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::LazyLock;
use tracing::debug;

use crate::api::etag::RevisionedResource;
use crate::errors::ApiError;
use crate::models::search::QueryOptions;
use crate::models::{IssuedToken, ObjectsByClass};
use crate::pagination::{CursorPaginated, effective_page_limit, finalize_page, pagination_headers};

static NO_CONTENT_STATUS_CODES: LazyLock<HashSet<StatusCode>> = LazyLock::new(|| {
    let mut m = HashSet::new();
    m.insert(StatusCode::NO_CONTENT);
    m.insert(StatusCode::RESET_CONTENT);
    m.insert(StatusCode::NOT_MODIFIED);
    m
});

#[derive(Serialize, ToSchema)]
#[schema(example = api_error_response_example)]
pub struct ApiErrorResponse {
    /// Machine-readable reason for errors with a client recovery flow.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Whether an admission rejection can be retried after capacity or control recovers.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
    pub error: String,
    pub message: String,
}

#[derive(Serialize, ToSchema)]
#[schema(example = message_response_example)]
pub struct MessageResponse {
    message: String,
}

impl MessageResponse {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

#[derive(Serialize, ToSchema)]
#[schema(example = login_response_example)]
pub struct LoginResponse {
    /// Raw bearer token, shown only in this issuance response.
    token: String,
    /// Authoritative expiry persisted for the newly issued token.
    expires_at: NaiveDateTime,
}

impl LoginResponse {
    pub fn new(token: impl Into<String>, expires_at: NaiveDateTime) -> Self {
        Self {
            token: token.into(),
            expires_at,
        }
    }

    pub fn from_issued(token: &IssuedToken) -> Self {
        Self::new(token.get_token(), token.expires_at())
    }
}

#[derive(Serialize, ToSchema)]
#[schema(example = counts_response_example)]
pub struct CountsResponse {
    pub total_objects: i64,
    pub total_classes: i64,
    pub total_collections: i64,
    pub objects_per_class: Vec<ObjectsByClass>,
}

fn api_error_response_example() -> ApiErrorResponse {
    ApiErrorResponse {
        reason: None,
        retryable: None,
        error: "Unauthorized".to_string(),
        message: "Authentication failure".to_string(),
    }
}

fn message_response_example() -> MessageResponse {
    MessageResponse::new("Token is valid.")
}

fn login_response_example() -> LoginResponse {
    LoginResponse::new(
        "eyJhbGciOi...example-token",
        NaiveDate::from_ymd_opt(2026, 7, 26)
            .and_then(|date| date.and_hms_opt(12, 0, 0))
            .expect("example token expiry must be valid"),
    )
}

fn counts_response_example() -> CountsResponse {
    CountsResponse {
        total_objects: 42,
        total_classes: 7,
        total_collections: 3,
        objects_per_class: vec![ObjectsByClass {
            hubuum_class_id: 1,
            count: 6,
        }],
    }
}

pub enum ApiResponse<T> {
    Json {
        data: T,
        status: StatusCode,
        headers: Option<HashMap<String, String>>,
    },
    Empty {
        status: StatusCode,
        headers: Option<HashMap<String, String>>,
    },
    Created {
        data: T,
        location: ResponseLocation,
    },
}

impl<T> ApiResponse<T> {
    pub fn new(data: T, status: StatusCode) -> Self {
        Self::Json {
            data,
            status,
            headers: None,
        }
    }

    pub fn new_with_headers(data: T, status: StatusCode, headers: HashMap<String, String>) -> Self {
        Self::Json {
            data,
            status,
            headers: Some(headers),
        }
    }

    pub fn new_no_store(data: T, status: StatusCode) -> Self {
        Self::Json {
            data,
            status,
            headers: Some(HashMap::from([(
                header::CACHE_CONTROL.to_string(),
                "no-store".to_string(),
            )])),
        }
    }

    pub fn new_private_no_store(data: T, status: StatusCode) -> Self {
        Self::Json {
            data,
            status,
            headers: Some(HashMap::from([(
                header::CACHE_CONTROL.to_string(),
                "private, no-store".to_string(),
            )])),
        }
    }

    pub fn ok(data: T) -> Self {
        Self::new(data, StatusCode::OK)
    }

    pub fn accepted(data: T) -> Self {
        Self::new(data, StatusCode::ACCEPTED)
    }

    pub fn revisioned(data: T, status: StatusCode) -> Result<Self, ApiError>
    where
        T: RevisionedResource,
    {
        let etag = data.entity_tag()?;
        Ok(Self::new_with_etag(data, status, etag))
    }

    pub fn new_with_resource_etag<R>(
        data: T,
        status: StatusCode,
        resource: &R,
    ) -> Result<Self, ApiError>
    where
        R: RevisionedResource,
    {
        Ok(Self::new_with_etag(data, status, resource.entity_tag()?))
    }

    pub fn new_with_etag(data: T, status: StatusCode, etag: impl ToString) -> Self {
        Self::new_with_headers(data, status, etag_header(etag))
    }

    pub fn ok_revisioned(data: T) -> Result<Self, ApiError>
    where
        T: RevisionedResource,
    {
        Self::revisioned(data, StatusCode::OK)
    }

    pub fn accepted_revisioned(data: T) -> Result<Self, ApiError>
    where
        T: RevisionedResource,
    {
        Self::revisioned(data, StatusCode::ACCEPTED)
    }

    pub fn created(data: T, location: ResponseLocation) -> Self {
        Self::Created { data, location }
    }

    pub fn created_revisioned(data: T, location: ResponseLocation) -> Result<Self, ApiError>
    where
        T: RevisionedResource,
    {
        let mut headers = location_header(location);
        headers.insert(header::ETAG.to_string(), data.entity_tag()?.to_string());
        Ok(Self::Json {
            data,
            status: StatusCode::CREATED,
            headers: Some(headers),
        })
    }

    pub fn accepted_at(data: T, location: ResponseLocation) -> Self {
        Self::Json {
            data,
            status: StatusCode::ACCEPTED,
            headers: Some(location_header(location)),
        }
    }

    pub fn paginated_items(
        data: T,
        next_cursor: &Option<String>,
        total_count: i64,
        effective_limit: usize,
        no_store: bool,
    ) -> Self {
        let mut headers = pagination_headers(next_cursor, total_count, effective_limit);
        if no_store {
            headers.insert(
                header::CACHE_CONTROL.to_string(),
                "private, no-store".to_string(),
            );
        }
        Self::Json {
            data,
            status: StatusCode::OK,
            headers: Some(headers),
        }
    }
}

impl<T> ApiResponse<Vec<T>>
where
    T: CursorPaginated,
{
    pub fn paginated(
        data: Vec<T>,
        total_count: i64,
        query_options: &QueryOptions,
    ) -> Result<Self, ApiError> {
        let page = finalize_page(data, query_options)?;
        let effective_limit = effective_page_limit(query_options)?;
        Ok(Self::Json {
            data: page.items,
            status: StatusCode::OK,
            headers: Some(pagination_headers(
                &page.next_cursor,
                total_count,
                effective_limit,
            )),
        })
    }
}

impl<U> ApiResponse<Vec<U>> {
    pub fn mapped_paginated<T, F>(
        data: Vec<T>,
        total_count: i64,
        query_options: &QueryOptions,
        map: F,
    ) -> Result<Self, ApiError>
    where
        T: CursorPaginated,
        F: FnOnce(Vec<T>) -> Vec<U>,
    {
        let page = finalize_page(data, query_options)?;
        let effective_limit = effective_page_limit(query_options)?;
        Ok(Self::Json {
            data: map(page.items),
            status: StatusCode::OK,
            headers: Some(pagination_headers(
                &page.next_cursor,
                total_count,
                effective_limit,
            )),
        })
    }
}

impl ApiResponse<()> {
    pub fn ok_empty() -> Self {
        Self::new((), StatusCode::OK)
    }

    pub fn created_empty() -> Self {
        Self::new((), StatusCode::CREATED)
    }

    pub fn no_content() -> Self {
        Self::Empty {
            status: StatusCode::NO_CONTENT,
            headers: None,
        }
    }

    pub fn no_content_with_etag(etag: impl ToString) -> Self {
        Self::Empty {
            status: StatusCode::NO_CONTENT,
            headers: Some(etag_header(etag)),
        }
    }

    pub fn not_found_empty() -> Self {
        Self::new((), StatusCode::NOT_FOUND)
    }
}

fn etag_header(etag: impl ToString) -> HashMap<String, String> {
    HashMap::from([(header::ETAG.to_string(), etag.to_string())])
}

impl ApiResponse<MessageResponse> {
    pub fn message(message: impl Into<String>) -> Self {
        Self::ok(MessageResponse::new(message))
    }
}

/// The configured publication allowance captured by expensive-request admission.
#[derive(Clone, Copy)]
pub(crate) struct AdmittedResponseLimit(ByteLimit);

impl AdmittedResponseLimit {
    const MAX_BYTES: usize = 16 * 1024 * 1024;

    pub(crate) fn from_policy(policy: &ApiRequestPolicy) -> Self {
        let bytes = policy.output_bytes().bytes().min(Self::MAX_BYTES as u64);
        Self(ByteLimit::new(bytes as usize))
    }

    pub(crate) fn body_limit(self, response: &HttpResponse) -> usize {
        // Fixed admission errors must survive even a one-byte result allowance.
        // Only the server's typed rejection can select this path.
        if matches!(
            response
                .error()
                .and_then(|error| error.as_error::<ApiError>()),
            Some(ApiError::ApiRequestAdmission(_))
        ) {
            Self::MAX_BYTES
        } else {
            self.0.bytes()
        }
    }
}

fn json_response(
    req: &HttpRequest,
    builder: &mut HttpResponseBuilder,
    data: impl Serialize,
) -> HttpResponse {
    let Some(limit) = req.extensions().get::<AdmittedResponseLimit>().copied() else {
        return builder.json(data);
    };
    let mut writer = LimitedWriter::new(Vec::new(), limit.0);
    if let Err(error) = serde_json::to_writer(&mut writer, &data) {
        return if writer.budget().exceeded() {
            HttpResponse::from_error(ApiError::ApiRequestAdmission(
                ApiRequestRejection::OutputBytes,
            ))
        } else {
            HttpResponse::from_error(JsonPayloadError::Serialize(error))
        };
    }
    let mut response = builder.body(writer.into_inner());
    if !response.headers().contains_key(header::CONTENT_TYPE) {
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
    }
    response
}

impl<T: Serialize> Responder for ApiResponse<T> {
    type Body = BoxBody;

    #[tracing::instrument(name = "http.response.serialize", skip_all)]
    fn respond_to(self, req: &HttpRequest) -> HttpResponse<Self::Body> {
        match self {
            Self::Json {
                data,
                status,
                headers,
            } => {
                let mut response_builder = HttpResponse::build(status);
                insert_headers(&mut response_builder, headers);

                if NO_CONTENT_STATUS_CODES.contains(&status) {
                    debug!(message = "Empty result requested", status = ?status);
                    response_builder.finish()
                } else {
                    json_response(req, &mut response_builder, data)
                }
            }
            Self::Empty { status, headers } => {
                let mut response_builder = HttpResponse::build(status);
                insert_headers(&mut response_builder, headers);
                response_builder.finish()
            }
            Self::Created { data, location } => json_response(
                req,
                HttpResponse::Created().insert_header((header::LOCATION, location.as_str())),
                data,
            ),
        }
    }
}

fn insert_headers(
    response_builder: &mut actix_web::HttpResponseBuilder,
    headers: Option<HashMap<String, String>>,
) {
    if let Some(headers) = headers {
        for (key, value) in headers {
            debug!(message = "Adding response header", key = key);
            response_builder.insert_header((key, value));
        }
    }
}

fn location_header(location: ResponseLocation) -> HashMap<String, String> {
    HashMap::from([(header::LOCATION.to_string(), location.as_str().to_string())])
}

pub struct ResponseLocation(String);

impl ResponseLocation {
    pub fn new(value: impl Into<String>) -> Result<Self, ApiError> {
        let value = value.into();
        if !value.starts_with('/') {
            return Err(ApiError::InternalServerError(
                "Response location must be an absolute path".to_string(),
            ));
        }
        HeaderValue::from_str(&value).map_err(|_| {
            ApiError::InternalServerError(
                "Response location must be a valid header value".to_string(),
            )
        })?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logger::{HubuumLoggingFormat, test_support::JsonLogWriter};
    use actix_web::test as actix_test;
    use tracing_subscriber::layer::SubscriberExt;

    #[rstest::rstest]
    #[case::policy_below_ceiling(127, 127)]
    #[case::policy_at_ceiling(16 * 1024 * 1024, 16 * 1024 * 1024)]
    #[case::policy_above_ceiling(32 * 1024 * 1024, 16 * 1024 * 1024)]
    fn publication_uses_the_smaller_of_the_owner_policy_and_result_ceiling(
        #[case] configured: u64,
        #[case] expected: usize,
    ) {
        let policy = ApiRequestPolicy::default()
            .with_output_bytes(hubuum_storage_core::TaskByteLimit::new(configured).unwrap());
        assert_eq!(
            AdmittedResponseLimit::from_policy(&policy).body_limit(&HttpResponse::Ok().finish()),
            expected
        );
    }

    #[rstest::rstest]
    #[case::typed_admission_error(true)]
    #[case::ordinary_error(false)]
    #[actix_web::test]
    async fn a_small_result_policy_preserves_only_the_typed_rejection(#[case] typed: bool) {
        use actix_web::body::to_bytes_limited;
        let limit = AdmittedResponseLimit(ByteLimit::new(1));
        let response = if typed {
            HttpResponse::from_error(ApiError::ApiRequestAdmission(
                ApiRequestRejection::Candidates,
            ))
        } else {
            HttpResponse::PayloadTooLarge().body("ordinary body")
        };
        let allowed = limit.body_limit(&response);
        let body = to_bytes_limited(response.into_body(), allowed).await;
        if typed {
            let payload: serde_json::Value =
                serde_json::from_slice(&body.unwrap().unwrap()).unwrap();
            assert_eq!(payload["reason"], "api_capacity_candidates");
        } else {
            assert!(body.is_err());
        }
    }

    #[actix_web::test]
    async fn admitted_json_stops_consuming_results_at_the_first_oversized_write() {
        use serde::ser::SerializeSeq;
        use std::cell::Cell;

        struct Rows<'a>(&'a Cell<usize>);
        impl Serialize for Rows<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut seq = serializer.serialize_seq(None)?;
                for _ in 0..1_000 {
                    self.0.set(self.0.get() + 1);
                    seq.serialize_element("é")?;
                }
                seq.end()
            }
        }

        let request = actix_test::TestRequest::default().to_http_request();
        request
            .extensions_mut()
            .insert(AdmittedResponseLimit(ByteLimit::new(8)));
        let visited = Cell::new(0);
        let response = ApiResponse::ok(Rows(&visited)).respond_to(&request);
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(visited.get(), 2);
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["reason"], "api_capacity_output_bytes");
    }

    #[actix_web::test]
    async fn admitted_json_at_the_exact_limit_preserves_bytes_and_headers() {
        let request = actix_test::TestRequest::default().to_http_request();
        let value = ["é", "quoted\""];
        let expected = serde_json::to_vec(&value).unwrap();
        request
            .extensions_mut()
            .insert(AdmittedResponseLimit(ByteLimit::new(expected.len())));
        let response = ApiResponse::new_with_headers(
            value,
            StatusCode::OK,
            HashMap::from([(
                "content-type".to_owned(),
                "application/example+json".to_owned(),
            )]),
        )
        .respond_to(&request);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/example+json"
        );
        assert_eq!(
            actix_web::body::to_bytes(response.into_body())
                .await
                .unwrap()
                .as_ref(),
            expected
        );
    }

    #[test]
    fn response_header_debug_log_omits_the_value() {
        crate::logger::test_support::ensure_test_tracing_baseline();
        let header_name = "x-sensitive-response-data";
        let header_value = "secret-pagination-cursor";
        let writer = JsonLogWriter::default();
        let subscriber = tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(writer.clone())
                .event_format(HubuumLoggingFormat),
        );
        let request = actix_test::TestRequest::default().to_http_request();

        let response = tracing::subscriber::with_default(subscriber, || {
            ApiResponse::new_with_headers(
                (),
                StatusCode::OK,
                HashMap::from([(header_name.to_string(), header_value.to_string())]),
            )
            .respond_to(&request)
        });

        assert_eq!(
            response.headers().get(header_name),
            Some(&HeaderValue::from_static(header_value))
        );

        let logs = writer.raw_output();
        assert!(logs.contains("Adding response header"));
        assert!(logs.contains(header_name));
        assert!(!logs.contains(header_value));
    }
}

#[derive(Serialize, ToSchema)]
pub struct ApiRequestAdmissionErrorResponse {
    pub error: String,
    pub reason: hubuum_storage_core::ApiRequestRejection,
    pub retryable: bool,
    pub message: String,
}
