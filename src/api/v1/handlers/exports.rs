use crate::api::response::{ApiErrorResponse, ApiResponse};
use crate::extractors::ExpectedTaskIdentity;
use crate::models::TaskDetailsExpiredResponse;
use crate::services::tasks::TaskSubmissionAttempt;
use crate::services::tasks::TaskSubmissionOperation;
use actix_web::http::header::{CACHE_CONTROL, HeaderValue};
use actix_web::{HttpRequest, HttpResponse, Responder, get, http::StatusCode, post, web};

use crate::api::locations as api_locations;
use crate::errors::ApiError;
use crate::extractors::Authenticated;
use crate::models::{
    ExportContentType, ExportJsonResponse, ExportMeta, ExportOutputLookup, ExportRequest,
    ExportTaskOutput, ExportWarning, TaskID, TaskResponse, TokenID,
};
use crate::permissions::AppContext;
use crate::services::artifacts::{OutputDownload, download};
use crate::services::exports::ExportTaskSubmission;
use crate::services::tasks::{export_output, export_output_summary, load_authorized_export};
use crate::storage::StorageContext;
use crate::tasks::{ensure_task_worker_running, idempotency_key_from_headers};

const EXPORT_WARNINGS_HEADER: &str = "X-Hubuum-Export-Warnings";
const EXPORT_TRUNCATED_HEADER: &str = "X-Hubuum-Export-Truncated";

fn inline_export_bytes(output: ExportTaskOutput) -> Result<web::Bytes, ApiError> {
    let content_type = ExportContentType::from_mime(&output.content_type)?;
    let _meta: ExportMeta = serde_json::from_value(output.meta_json)?;
    match content_type {
        ExportContentType::ApplicationJson => {
            let body: ExportJsonResponse =
                serde_json::from_value(output.json_output.ok_or_else(|| {
                    ApiError::InternalServerError("Stored export JSON output is missing".into())
                })?)?;
            Ok(serde_json::to_vec(&body)?.into())
        }
        ExportContentType::TextPlain | ExportContentType::TextHtml | ExportContentType::TextCsv => {
            Ok(output
                .text_output
                .ok_or_else(|| {
                    ApiError::InternalServerError("Stored export text output is missing".into())
                })?
                .into())
        }
    }
}

async fn render_export_task_output(
    context: &impl StorageContext,
    mut output: ExportTaskOutput,
) -> Result<HttpResponse, ApiError> {
    let warnings: Vec<ExportWarning> =
        serde_json::from_value(std::mem::take(&mut output.warnings_json))?;
    let mut response = HttpResponse::Ok();
    response
        .insert_header(("X-Content-Type-Options", "nosniff"))
        .content_type(output.content_type.as_str())
        .insert_header((EXPORT_WARNINGS_HEADER, warnings.len().to_string()))
        .insert_header((EXPORT_TRUNCATED_HEADER, output.truncated.to_string()));
    let html = ExportContentType::from_mime(&output.content_type)? == ExportContentType::TextHtml;
    if html {
        response.insert_header(("Content-Disposition", "inline"))
            .insert_header(("Content-Security-Policy", "sandbox; default-src 'none'; style-src 'unsafe-inline'; img-src data:; base-uri 'none'; form-action 'none'"));
    }
    let body = match output.artifact_reference.take() {
        Some(reference) => download(context, reference).await?,
        None => OutputDownload::inline(inline_export_bytes(output)?),
    };
    let mut response = body.respond(&mut response);
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    Ok(response)
}

#[utoipa::path(
    post,
    path = "/api/v1/exports",
    tag = "exports",
    security(("bearer_auth" = [])),
    params(("Idempotency-Key" = Option<String>, Header, description = "Supply once, 1–255 bytes. Reuse the same key and payload to recover a submission while its receipt is retained.")),
    request_body = ExportRequest,
    responses(
        (status = 202, description = "Export task accepted", body = TaskResponse, headers(("Location" = String, description = "Task status URL for the accepted or recognized submission"))),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 403, description = "Forbidden", body = ApiErrorResponse),
        (status = 410, description = "Submission recognized; no new work created and task details expired. Do not resubmit with a new key.", body = TaskDetailsExpiredResponse, headers(("Cache-Control" = String, description = "no-store; no automatic retry is implied"))),
        (status = 409, description = "A protected request changed (idempotency_key_conflict), evidence was erased (idempotency_key_reserved) or an older submission cannot be verified (legacy_request_unverifiable)", body = ApiErrorResponse, headers(("Cache-Control" = String, description = "no-store for protected request conflicts; no Retry-After"))),
        (status = 429, description = "Shared task admission or byte capacity exhausted", body = ApiErrorResponse),
        (status = 503, description = "Task identity or control reconciliation unavailable", body = ApiErrorResponse)
    )
)]
#[post("")]
pub async fn run_export(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
    export: web::Json<ExportRequest>,
) -> Result<impl Responder, ApiError> {
    let submission = ExportTaskSubmission::new(export.into_inner(), None)?;
    let attempt = TaskSubmissionAttempt::prepare(
        &context,
        &requestor.principal,
        idempotency_key_from_headers(req.headers())?,
        TaskSubmissionOperation::Export,
        submission.export(),
        Some(submission.legacy_digest()),
        requestor.scopes().is_some(),
    )
    .await?;
    let mut task = if let Some(task) = attempt.lookup(&context, &requestor.principal).await? {
        task
    } else {
        submission
            .submit(
                &context,
                &requestor.principal,
                attempt,
                TokenID::new(requestor.token_meta.id().id())?,
                requestor.scopes(),
            )
            .await?
    };
    super::tasks::discovery::redact(&context, &requestor, std::slice::from_mut(&mut task)).await?;

    let output = crate::services::tasks::export_output_summary(
        &context,
        crate::models::TaskID::new(task.id)?,
    )
    .await?;
    let response = task.to_response_with_export_output(output.as_ref())?;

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
        ("X-Hubuum-Expected-Task-Identity" = Option<uuid::Uuid>, Header, description = "Require the original task UUID. Discover task_identity_precondition before use. Missing or changed identity returns 404."),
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
            ),
            headers(
                ("X-Hubuum-Export-Warnings" = i32, description = "Number of export warnings"),
                ("X-Hubuum-Export-Truncated" = bool, description = "Whether the export was truncated at the configured limit"),
                ("Content-Length" = u64, description = "Exact byte count of the complete output"),
                ("Content-Digest" = String, description = "RFC 9530 SHA-256 digest of the complete response content"),
                ("Cache-Control" = String, description = "no-store")
            )
        ),
        (status = 400, description = "Invalid or duplicate task identity precondition", body = ApiErrorResponse),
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
    expected: ExpectedTaskIdentity,
) -> Result<impl Responder, ApiError> {
    ensure_task_worker_running(context.clone());
    let task_id = task_id.into_inner();
    let mut task =
        load_authorized_export(&context, &requestor.principal, task_id, requestor.scopes()).await?;
    expected.check(task.identity)?;
    super::tasks::discovery::redact(&context, &requestor, std::slice::from_mut(&mut task)).await?;
    if !task.discovery_authorized {
        return Err(ApiError::NotFound("Export output not found".into()));
    }
    match export_output(&context, &task, requestor.scopes()).await? {
        ExportOutputLookup::Available(output) => render_export_task_output(&context, output).await,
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
    use crate::storage::StorageHandle;
    use base64::{Engine, engine::general_purpose::STANDARD};
    use rstest::rstest;
    use sha2::{Digest, Sha256};

    fn text_export_output(meta_truncated: bool, output_truncated: bool) -> ExportTaskOutput {
        ExportTaskOutput {
            artifact_reference: None,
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
            artifact_reference: None,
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

    #[actix_web::test]
    async fn html_export_output_is_sandboxed_and_not_sniffed() {
        let response = render_export_task_output(&StorageHandle::memory(), html_export_output())
            .await
            .unwrap();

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

    #[actix_web::test]
    async fn plain_export_is_private_and_not_sniffed() {
        let response =
            render_export_task_output(&StorageHandle::memory(), text_export_output(false, false))
                .await
                .expect("render");
        assert_eq!(
            response.headers().get("cache-control").unwrap(),
            "private, no-store"
        );
        assert_eq!(
            response.headers().get("x-content-type-options").unwrap(),
            "nosniff"
        );
    }

    #[rstest]
    #[case::json(ExportContentType::ApplicationJson)]
    #[case::text(ExportContentType::TextPlain)]
    #[actix_web::test]
    async fn inline_digest_covers_the_exact_serialized_output(#[case] kind: ExportContentType) {
        let mut output = text_export_output(false, false);
        output.content_type = kind.as_mime().into();
        let expected = if kind == ExportContentType::ApplicationJson {
            let stored =
                serde_json::json!({"warnings": [], "meta": output.meta_json, "items": ["é"]});
            output.json_output = Some(stored.clone());
            serde_json::to_vec(&serde_json::from_value::<ExportJsonResponse>(stored).unwrap())
                .unwrap()
        } else {
            output.text_output = Some("é\n".into());
            "é\n".as_bytes().to_vec()
        };
        let response = render_export_task_output(&StorageHandle::memory(), output)
            .await
            .unwrap();
        assert_eq!(
            response
                .headers()
                .get("Content-Digest")
                .unwrap()
                .to_str()
                .unwrap(),
            format!("sha-256=:{}:", STANDARD.encode(Sha256::digest(&expected)))
        );
        assert_eq!(
            response
                .headers()
                .get("Content-Length")
                .unwrap()
                .to_str()
                .unwrap(),
            expected.len().to_string()
        );
        assert_eq!(
            actix_web::body::to_bytes(response.into_body())
                .await
                .unwrap()
                .as_ref(),
            expected
        );
    }

    #[actix_web::test]
    async fn text_export_output_headers_use_persisted_truncated_column() {
        let response =
            render_export_task_output(&StorageHandle::memory(), text_export_output(false, true))
                .await
                .unwrap();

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
