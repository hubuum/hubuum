use crate::api::response::{ApiErrorResponse, ApiResponse};
use actix_web::{HttpRequest, HttpResponse, Responder, get, http::StatusCode, post, web};

use crate::api::locations as api_locations;
use crate::errors::ApiError;
use crate::extractors::Authenticated;
use crate::models::{
    ExportContentType, ExportJsonResponse, ExportMeta, ExportOutputLookup, ExportRequest,
    ExportTaskOutput, ExportWarning, TaskID, TaskResponse, TokenID,
};
use crate::permissions::AppContext;
use crate::services::exports::{ExportTaskSubmission, submit_export_task};
use crate::services::tasks::{export_output, export_output_summary, load_authorized_export};
use crate::tasks::{ensure_task_worker_running, idempotency_key_from_headers, kick_task_worker};

const EXPORT_WARNINGS_HEADER: &str = "X-Hubuum-Export-Warnings";
const EXPORT_TRUNCATED_HEADER: &str = "X-Hubuum-Export-Truncated";

fn render_export_task_output(output: ExportTaskOutput) -> Result<HttpResponse, ApiError> {
    let content_type = ExportContentType::from_mime(&output.content_type)?;
    let _meta: ExportMeta = serde_json::from_value(output.meta_json)?;
    let warnings: Vec<ExportWarning> = serde_json::from_value(output.warnings_json)?;
    let mut response = HttpResponse::build(StatusCode::OK);
    response.insert_header((EXPORT_WARNINGS_HEADER, warnings.len().to_string()));
    response.insert_header((EXPORT_TRUNCATED_HEADER, output.truncated.to_string()));

    response
        .insert_header(("Cache-Control", "private, no-store"))
        .insert_header(("X-Content-Type-Options", "nosniff"));
    match content_type {
        ExportContentType::ApplicationJson => {
            let body: ExportJsonResponse =
                serde_json::from_value(output.json_output.ok_or_else(|| {
                    ApiError::InternalServerError(
                        "Stored export JSON output is missing".to_string(),
                    )
                })?)?;
            Ok(response.json(body))
        }
        ExportContentType::TextHtml => {
            // Rendered templates contain author-controlled markup. Serve them in a
            // sandboxed, script-free document so template content can never act with
            // the API or frontend origin.
            response
                .content_type(content_type.as_mime())
                .insert_header(("Content-Disposition", "inline"))
                .insert_header((
                    "Content-Security-Policy",
                    "sandbox; default-src 'none'; style-src 'unsafe-inline'; img-src data:; base-uri 'none'; form-action 'none'",
                ));
            Ok(response.body(output.text_output.ok_or_else(|| {
                ApiError::InternalServerError("Stored export text output is missing".to_string())
            })?))
        }
        ExportContentType::TextPlain | ExportContentType::TextCsv => {
            response.content_type(content_type.as_mime());
            Ok(response.body(output.text_output.ok_or_else(|| {
                ApiError::InternalServerError("Stored export text output is missing".to_string())
            })?))
        }
    }
}

#[utoipa::path(
    post,
    path = "/api/v1/exports",
    tag = "exports",
    security(("bearer_auth" = [])),
    request_body = ExportRequest,
    responses(
        (status = 202, description = "Export task accepted", body = TaskResponse),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 403, description = "Forbidden", body = ApiErrorResponse),
        (status = 409, description = "Conflict", body = ApiErrorResponse),
        (status = 429, description = "Too many active export tasks", body = ApiErrorResponse)
    )
)]
#[post("")]
pub async fn run_export(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
    export: web::Json<ExportRequest>,
) -> Result<impl Responder, ApiError> {
    let export = export.into_inner();
    let submission = ExportTaskSubmission::for_token(
        export,
        TokenID::new(requestor.token_meta.id().id())?,
        requestor.scopes(),
    )
    .idempotency_key(idempotency_key_from_headers(req.headers())?);
    let mut task = submit_export_task(&context, &requestor.principal, submission).await?;
    super::tasks::discovery::redact(&context, &requestor, std::slice::from_mut(&mut task)).await?;

    let output = crate::services::tasks::export_output_summary(
        &context,
        crate::models::TaskID::new(task.id)?,
    )
    .await?;
    let response = task.to_response_with_export_output(output.as_ref())?;
    kick_task_worker(context.clone());

    Ok(ApiResponse::accepted_at(
        response,
        api_locations::task(task.id)?,
    ))
}

#[utoipa::path(
    get,
    path = "/api/v1/exports/{task_id}",
    tag = "exports",
    security(("bearer_auth" = [])),
    params(
        ("task_id" = i32, Path, description = "Export task ID")
    ),
    responses(
        (status = 200, description = "Export task projection", body = TaskResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Export task not found", body = ApiErrorResponse)
    )
)]
#[get("/{task_id}")]
pub async fn get_export(
    context: AppContext,
    requestor: Authenticated,
    task_id: web::Path<TaskID>,
) -> Result<impl Responder, ApiError> {
    ensure_task_worker_running(context.clone());
    let task_id = task_id.into_inner();
    let mut task =
        load_authorized_export(&context, &requestor.principal, task_id, requestor.scopes()).await?;
    super::tasks::discovery::redact(&context, &requestor, std::slice::from_mut(&mut task)).await?;
    let output = export_output_summary(&context, task_id).await?;
    Ok(ApiResponse::new(
        task.to_response_with_export_output(output.as_ref())?,
        StatusCode::OK,
    ))
}

#[utoipa::path(
    get,
    path = "/api/v1/exports/{task_id}/output",
    tag = "exports",
    security(("bearer_auth" = [])),
    params(
        ("task_id" = i32, Path, description = "Export task ID")
    ),
    responses(
        (
            status = 200,
            description = "Stored export output",
            content(
                (ExportJsonResponse = "application/json"),
                (String = "text/plain"),
                (String = "text/html"),
                (String = "text/csv")
            )
        ),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 403, description = "Token scope does not cover the stored export", body = ApiErrorResponse),
        (status = 404, description = "Export output not found", body = ApiErrorResponse),
        (status = 410, description = "Export output expired", body = ApiErrorResponse)
    )
)]
#[get("/{task_id}/output")]
pub async fn get_export_output(
    context: AppContext,
    requestor: Authenticated,
    task_id: web::Path<TaskID>,
) -> Result<impl Responder, ApiError> {
    ensure_task_worker_running(context.clone());
    let task_id = task_id.into_inner();
    let mut task =
        load_authorized_export(&context, &requestor.principal, task_id, requestor.scopes()).await?;
    super::tasks::discovery::redact(&context, &requestor, std::slice::from_mut(&mut task)).await?;
    if !task.discovery_authorized {
        return Err(ApiError::NotFound("Export output not found".into()));
    }
    match export_output(&context, &task, requestor.scopes()).await? {
        ExportOutputLookup::Available(output) => render_export_task_output(output),
        ExportOutputLookup::Expired { expires_at } => Err(ApiError::Gone(format!(
            "Export output expired at {expires_at} UTC"
        ))),
        ExportOutputLookup::Missing => {
            Err(ApiError::NotFound("Export output not found".to_string()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{ExportScope, ExportScopeKind};

    fn text_export_output(meta_truncated: bool, output_truncated: bool) -> ExportTaskOutput {
        ExportTaskOutput {
            content_type: ExportContentType::TextPlain.as_mime().to_string(),
            json_output: None,
            text_output: Some("ok".to_string()),
            meta_json: serde_json::to_value(ExportMeta {
                count: 1,
                truncated: meta_truncated,
                scope: ExportScope {
                    kind: ExportScopeKind::ObjectsInClass,
                    class_id: Some(1),
                    object_id: None,
                },
                content_type: ExportContentType::TextPlain,
            })
            .unwrap(),
            warnings_json: serde_json::json!([]),
            truncated: output_truncated,
        }
    }

    fn html_export_output() -> ExportTaskOutput {
        ExportTaskOutput {
            content_type: ExportContentType::TextHtml.as_mime().to_string(),
            json_output: None,
            text_output: Some("<p>ok</p>".to_string()),
            meta_json: serde_json::to_value(ExportMeta {
                count: 1,
                truncated: false,
                scope: ExportScope {
                    kind: ExportScopeKind::ObjectsInClass,
                    class_id: Some(1),
                    object_id: None,
                },
                content_type: ExportContentType::TextHtml,
            })
            .unwrap(),
            warnings_json: serde_json::json!([]),
            truncated: false,
        }
    }

    #[test]
    fn html_export_output_is_sandboxed_and_not_sniffed() {
        let response = render_export_task_output(html_export_output()).unwrap();

        let headers = response.headers();
        assert_eq!(
            headers.get("content-type").unwrap().to_str().unwrap(),
            "text/html"
        );
        assert_eq!(headers.get("x-content-type-options").unwrap(), "nosniff");
        assert_eq!(headers.get("content-disposition").unwrap(), "inline");
        let csp = headers
            .get("content-security-policy")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(csp.starts_with("sandbox;"));
        assert!(csp.contains("default-src 'none'"));
    }

    #[test]
    fn plain_export_is_private_and_not_sniffed() {
        let response = render_export_task_output(text_export_output(false, false)).expect("render");
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .expect("cache policy"),
            "private, no-store"
        );
        assert_eq!(
            response
                .headers()
                .get("x-content-type-options")
                .expect("content policy"),
            "nosniff"
        );
    }

    #[test]
    fn text_export_output_headers_use_persisted_truncated_column() {
        let response = render_export_task_output(text_export_output(false, true)).unwrap();

        assert_eq!(
            response
                .headers()
                .get(EXPORT_TRUNCATED_HEADER)
                .unwrap()
                .to_str()
                .unwrap(),
            "true"
        );
    }
}
