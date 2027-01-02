use crate::api::response::{ApiErrorResponse, ApiResponse};
use crate::extractors::AccessEventContext;
use crate::extractors::ExpectedTaskIdentity;
use crate::models::TaskDetailsExpiredResponse;
use crate::services::tasks::TaskSubmissionOperation;
use actix_web::{HttpRequest, Responder, get, http::StatusCode, post, web};

use super::tasks::discovery;
use crate::api::locations as api_locations;
use crate::errors::ApiError;
use crate::extractors::Authenticated;
use crate::models::search::parse_query_parameter;
use crate::models::{
    ImportRequest, ImportTaskResultResponse, TaskID, TaskKind, TaskResponse, TokenID,
};
use crate::pagination::prepare_db_pagination;
use crate::permissions::AppContext;
use crate::services::import_payload::PreparedImportPayload;
use crate::services::tasks::{
    TaskSubmission, TaskSubmissionAttempt, list_import_results, load_authorized_import,
    task_scope_snapshot,
};
use crate::tasks::{ensure_task_worker_running, idempotency_key_from_headers};

#[utoipa::path(
    post,
    path = "/api/v1/imports",
    tag = "imports",
    security(("bearer_auth" = [])),
    params(
        ("Idempotency-Key" = Option<String>, Header, description = "Supply once, 1–255 bytes. Reuse the same key and payload to recover a submission while its receipt is retained."),
        ("X-Hubuum-Credential-Approval" = Option<String>, Header, description = "Required for any import carrying password or password_hash, including dry runs")),
    request_body = ImportRequest,
    responses(
        (status = 202, description = "Import task accepted", body = TaskResponse, headers(("Location" = String, description = "Task status URL for the accepted or recognized submission"))),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 410, description = "Submission recognized; no new work created and task details expired. Do not resubmit with a new key.", body = TaskDetailsExpiredResponse, headers(("Cache-Control" = String, description = "no-store; no automatic retry is implied"))),
        (status = 409, description = "A protected request changed (idempotency_key_conflict), evidence was erased (idempotency_key_reserved) or an older submission cannot be verified (legacy_request_unverifiable)", body = ApiErrorResponse, headers(("Cache-Control" = String, description = "no-store for protected request conflicts; no Retry-After"))),
        (status = 429, description = "Shared task admission or byte capacity exhausted", body = ApiErrorResponse),
        (status = 503, description = "Task identity, control reconciliation or credential import encryption unavailable", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 403, description = "Forbidden", body = ApiErrorResponse)
    )
)]
#[post("")]
pub async fn create_import(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
    import_request: web::Json<ImportRequest>,
) -> Result<impl Responder, ApiError> {
    let import_request = import_request.into_inner();
    let items = import_request.admit_items()?;
    let actor = requestor.principal.id();
    let mut original = serde_json::to_value(&import_request)?;
    let legacy_hash = crate::tasks::request_hash(&original)?;
    let mut attempt = TaskSubmissionAttempt::prepare(
        &context,
        &requestor.principal,
        idempotency_key_from_headers(req.headers())?,
        TaskSubmissionOperation::Import,
        &mut original,
        Some(&legacy_hash),
        requestor.scopes().is_some(),
    )
    .await?;
    let prepared =
        PreparedImportPayload::prepare(&import_request, actor, original, &legacy_hash).await;
    // Backfilled imports can carry the original digest or the keyed digest of
    // an encrypted submission. Only keyed fingerprints reach protected storage.
    if let Ok(prepared) = &prepared
        && let Some(hash) = prepared.credential_fingerprint()
    {
        attempt.include_import_fingerprint(&context, hash)?;
    }
    let mut task = if let Some(task) = attempt.lookup(&context, &requestor.principal).await? {
        task
    } else {
        import_request.validate().await?;
        let (import_request, approval) = if import_request.contains_credentials() {
            let approved = super::credential_approvals::approve_request(
                &context,
                &requestor,
                &req,
                crate::models::credential_approval::CredentialOperation::ImportCredentials {
                    import: Box::new(import_request),
                },
            )
            .await?;
            let (import, claim) = crate::services::credential_approvals::approved_import(
                approved,
                &requestor.event_context(&req),
            )?;
            (*import, Some(claim))
        } else {
            (import_request, None)
        };

        let (payload, hash) = prepared?.into_payload(&import_request)?;
        let snapshot = task_scope_snapshot(
            Some(TokenID::new(requestor.token_meta.id().id())?),
            requestor.scopes(),
        );

        attempt
            .submit(
                &context,
                &requestor.principal,
                TaskSubmission::new(TaskKind::Import, actor, payload, items.task_items())
                    .request_hash(Some(hash))
                    .scope_snapshot(snapshot)
                    .approval(approval),
            )
            .await?
    };

    // An idempotency key can resolve to a task submitted under a broader scope.
    discovery::redact(&context, &requestor, std::slice::from_mut(&mut task)).await?;
    let response = task.to_response()?;

    Ok(ApiResponse::accepted_at(
        response,
        api_locations::task(task.id)?,
    ))
}

#[utoipa::path(
    get,
    path = "/api/v1/imports/{task_id}",
    tag = "imports",
    security(("bearer_auth" = [])),
    params(
        ("task_id" = i32, Path, description = "Import task ID")
    ),
    responses(
        (status = 200, description = "Import task projection", body = TaskResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 403, description = "Forbidden", body = ApiErrorResponse),
        (status = 404, description = "Import task not found", body = ApiErrorResponse)
    )
)]
#[get("/{task_id}")]
pub async fn get_import(
    context: AppContext,
    requestor: Authenticated,
    task_id: web::Path<TaskID>,
) -> Result<impl Responder, ApiError> {
    ensure_task_worker_running(context.clone());
    let mut task = load_authorized_import(
        &context,
        &requestor.principal,
        task_id.into_inner(),
        requestor.scopes(),
    )
    .await?;
    discovery::redact(&context, &requestor, std::slice::from_mut(&mut task)).await?;
    Ok(ApiResponse::new(task.to_response()?, StatusCode::OK))
}

#[utoipa::path(
    get,
    path = "/api/v1/imports/{task_id}/results",
    tag = "imports",
    security(("bearer_auth" = [])),
    params(
        ("X-Hubuum-Expected-Task-Identity" = Option<uuid::Uuid>, Header, description = "Require the original task UUID. Discover task_identity_precondition before use. Missing or changed identity returns 404."),
        ("task_id" = i32, Path, description = "Import task ID")
    ),
    responses(
        (status = 200, description = "Import item results", body = [ImportTaskResultResponse]),
        (status = 400, description = "Invalid or duplicate task identity precondition", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 403, description = "Forbidden", body = ApiErrorResponse),
        (status = 404, description = "Import task not found", body = ApiErrorResponse)
    )
)]
#[get("/{task_id}/results")]
pub async fn get_import_results(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
    task_id: web::Path<TaskID>,
    expected: ExpectedTaskIdentity,
) -> Result<impl Responder, ApiError> {
    ensure_task_worker_running(context.clone());
    let task_id = task_id.into_inner();
    let task =
        load_authorized_import(&context, &requestor.principal, task_id, requestor.scopes()).await?;
    expected.check(task.identity)?;
    let params = parse_query_parameter(req.query_string())?;
    let search_params = prepare_db_pagination::<ImportTaskResultResponse>(&params)?;
    let (results, total_count) =
        list_import_results(&context, &task, requestor.scopes(), search_params).await?;
    let results = results
        .into_iter()
        .map(ImportTaskResultResponse::from)
        .collect::<Vec<_>>();
    ApiResponse::paginated(results, total_count, &params)
}
