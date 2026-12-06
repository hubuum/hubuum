use std::collections::HashMap;

use actix_web::{
    HttpRequest, HttpResponse, Responder, get,
    http::{Method, StatusCode},
    post, web,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use hubuum_domain::TaskIdentity;
use hubuum_storage_core::{HistoryArchiveExecutionPermit, HistoryArchiveTaskQuery};

use crate::api::{
    locations,
    response::{ApiErrorResponse, ApiResponse},
};
use crate::errors::ApiError;
use crate::extractors::Authenticated;
use crate::models::task::{TaskDetailsExpiredResponse, TaskLinks};
use crate::permissions::AppContext;
use crate::services::archive::{
    ArchiveDownloadBody, ArchiveTaskDocument, ArchiveTaskReference, ArchiveTaskSubmission,
};
use crate::tasks::{ensure_task_worker_running, idempotency_key_from_headers};

pub(crate) fn matches_request(method: &Method, path: &str) -> bool {
    let path = path.trim_end_matches('/');
    (method == Method::POST
        && matches!(
            path,
            "/api/v1/archive-queries"
                | "/api/v1/admin/history-lifecycle/archive-catalog-preview"
                | "/api/v1/admin/history-lifecycle/warm-migration-preview"
                | "/api/v1/admin/history-lifecycle/warm-migration-runs"
        ))
        || (method == Method::GET
            && path
                .strip_prefix("/api/v1/archive-queries/")
                .and_then(|suffix| suffix.strip_suffix("/output"))
                .is_some_and(|id| !id.is_empty() && !id.contains('/')))
}

#[utoipa::path(post, path = "/api/v1/archive-queries", tag = "history", security(("bearer_auth" = [])),
    params(("Idempotency-Key" = String, Header, description = "Required stable key for this principal and query.")),
    request_body = HistoryArchiveTaskQuery,
    responses(
        (status = 202, description = "Original or newly accepted collection archive task", body = ArchiveTaskReference,
            headers(("Location" = String, description = "Authorized task status URL"), ("Link" = String, description = "Result URL keyed by stable task UUID"))),
        (status = 400, description = "Invalid query or missing idempotency key", body = ApiErrorResponse),
        (status = 401, description = "Authentication required", body = ApiErrorResponse),
        (status = 403, description = "Insufficient collection or task authority", body = ApiErrorResponse),
        (status = 404, description = "Collection or original request unavailable", body = ApiErrorResponse),
        (status = 409, description = "Key reused or the reviewed selection changed", body = ApiErrorResponse),
        (status = 410, description = "Recognized submission with expired task details", body = TaskDetailsExpiredResponse),
        (status = 413, description = "Query body exceeds 4096 bytes", body = ApiErrorResponse),
        (status = 429, description = "Admission capacity exhausted", body = ApiErrorResponse),
        (status = 503, description = "Archive execution, transport, or recovery authority unavailable", body = ApiErrorResponse)
    ))]
#[post("")]
pub(crate) async fn submit(
    request: HttpRequest,
    context: AppContext,
    requestor: Authenticated,
    permit: web::ReqData<HistoryArchiveExecutionPermit>,
    query: web::Json<HistoryArchiveTaskQuery>,
) -> Result<impl Responder, ApiError> {
    let key = idempotency_key_from_headers(request.headers())?
        .ok_or_else(|| ApiError::BadRequest("Archive queries require an Idempotency-Key".into()))?;
    let task = ArchiveTaskSubmission::new(query.into_inner(), key)
        .submit_with_permit(
            &context,
            &requestor.principal,
            requestor.token_meta.id(),
            requestor.scopes(),
            &permit,
        )
        .await?;
    ensure_task_worker_running(context);
    let location = locations::task(task.id().id())?;
    let result = format!(
        "<{}>; rel=\"related\"",
        TaskLinks::archive_output(task.identity())
    );
    Ok(ApiResponse::new_with_headers(
        task,
        StatusCode::ACCEPTED,
        HashMap::from([
            ("Location".into(), location.as_str().into()),
            ("Link".into(), result),
            ("Cache-Control".into(), "no-store".into()),
        ]),
    ))
}

#[utoipa::path(get, path = "/api/v1/archive-queries/{task_identity}/output", tag = "history", security(("bearer_auth" = [])),
    params(("task_identity" = TaskIdentity, Path, description = "Stable UUID from archive submission or task discovery")),
    responses(
        (status = 200, description = "Complete verified JSON document for the original selection", body = ArchiveTaskDocument,
            headers(("Content-Length" = i64, description = "Number of bytes in the identity-encoded document"),
                ("Content-Digest" = String, description = "SHA-256 of the complete response body"),
                ("X-Hubuum-Result-Ready-At" = String, description = "UTC publication time"),
                ("X-Hubuum-Result-Expires-At" = String, description = "UTC expiry"))),
        (status = 401, description = "Authentication required", body = ApiErrorResponse),
        (status = 403, description = "Current or captured collection authority is insufficient", body = ApiErrorResponse),
        (status = 404, description = "Unknown, pending, expired or otherwise unavailable result", body = ApiErrorResponse),
        (status = 429, description = "Request capacity exhausted", body = ApiErrorResponse),
        (status = 500, description = "Stored result failed integrity verification", body = ApiErrorResponse),
        (status = 503, description = "Execution or transport unavailable", body = ApiErrorResponse)
    ))]
#[get("/{task_identity}/output")]
pub(crate) async fn output(
    context: AppContext,
    requestor: Authenticated,
    permit: web::ReqData<HistoryArchiveExecutionPermit>,
    task: web::Path<TaskIdentity>,
) -> Result<impl Responder, ApiError> {
    let body = ArchiveDownloadBody::read(
        &context,
        &requestor.principal,
        requestor.scopes(),
        task.into_inner(),
        &permit,
    )
    .await?;
    let digest = STANDARD.encode(body.digest);
    Ok(HttpResponse::Ok()
        .content_type("application/json")
        .insert_header(("Cache-Control", "private, no-store, no-transform"))
        .insert_header(("Content-Encoding", "identity"))
        .insert_header(("Accept-Ranges", "none"))
        .insert_header(("Content-Digest", format!("sha-256=:{digest}:")))
        .insert_header(("X-Hubuum-Result-Ready-At", body.ready_at.to_rfc3339()))
        .insert_header(("X-Hubuum-Result-Expires-At", body.expires_at.to_rfc3339()))
        .body(body.bytes))
}
