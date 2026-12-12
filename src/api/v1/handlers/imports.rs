use crate::api::response::{ApiErrorResponse, ApiResponse};
use crate::config::runtime::current as get_config;
use crate::extractors::AccessEventContext;
use actix_web::{HttpRequest, Responder, get, http::StatusCode, post, web};

use super::tasks::discovery;
use crate::api::locations as api_locations;
use crate::config::DEFAULT_IMPORT_MAX_ACTIVE_TASKS_PER_USER;
use crate::errors::ApiError;
use crate::extractors::Authenticated;
use crate::models::search::parse_query_parameter;
use crate::models::{
    ImportRequest, ImportTaskResultResponse, TaskID, TaskKind, TaskResponse, TokenID,
};
use crate::pagination::prepare_db_pagination;
use crate::permissions::AppContext;
use crate::services::import_payload;
use crate::services::tasks::{
    TaskSubmission, list_import_results, load_authorized_import, submit_task, task_scope_snapshot,
};
use crate::tasks::{ensure_task_worker_running, idempotency_key_from_headers, kick_task_worker};

#[utoipa::path(
    post,
    path = "/api/v1/imports",
    tag = "imports",
    security(("bearer_auth" = [])),
    params(("X-Hubuum-Credential-Approval" = Option<String>, Header, description = "Required for any import carrying password or password_hash, including dry runs")),
    request_body = ImportRequest,
    responses(
        (status = 202, description = "Import task accepted", body = TaskResponse),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 409, description = "Conflict", body = ApiErrorResponse),
        (status = 429, description = "Too many active import tasks", body = ApiErrorResponse),
        (status = 503, description = "Credential import encryption key unavailable", body = ApiErrorResponse),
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
    ensure_task_worker_running(context.clone());

    let import_request = import_request.into_inner();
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
        let (import_request, approval) = crate::services::credential_approvals::approved_import(
            approved,
            &requestor.event_context(&req),
        )?;
        (import_request, Some(approval))
    } else {
        (import_request, None)
    };
    let actor = requestor.principal.id();
    let (payload, hash) = import_payload::prepare(&import_request, actor).await?;
    let idempotency_key = idempotency_key_from_headers(req.headers())?;
    let snapshot = task_scope_snapshot(
        Some(TokenID::new(requestor.token_meta.id().id())?),
        requestor.scopes(),
    );

    let mut task = submit_task(
        &context,
        TaskSubmission::new(
            TaskKind::Import,
            actor,
            payload,
            import_request.total_items(),
            max_active_import_tasks_per_user(),
        )
        .idempotency_key(idempotency_key)
        .request_hash(Some(hash))
        .scope_snapshot(snapshot)
        .approval(approval),
    )
    .await?;

    // An idempotency key can resolve to a task submitted under a broader scope.
    discovery::redact(&context, &requestor, std::slice::from_mut(&mut task)).await?;
    let response = task.to_response()?;
    kick_task_worker(context.clone());

    Ok(ApiResponse::accepted_at(
        response,
        api_locations::task(task.id)?,
    ))
}

fn max_active_import_tasks_per_user() -> usize {
    get_config()
        .map(|config| config.import_max_active_tasks_per_user)
        .unwrap_or(DEFAULT_IMPORT_MAX_ACTIVE_TASKS_PER_USER)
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
        ("task_id" = i32, Path, description = "Import task ID")
    ),
    responses(
        (status = 200, description = "Import item results", body = [ImportTaskResultResponse]),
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
) -> Result<impl Responder, ApiError> {
    ensure_task_worker_running(context.clone());
    let task_id = task_id.into_inner();
    let task =
        load_authorized_import(&context, &requestor.principal, task_id, requestor.scopes()).await?;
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
