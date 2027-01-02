use actix_web::{
    HttpRequest, Responder, error::JsonPayloadError, get, http::StatusCode, post, put, web,
};
use hubuum_storage_core::{
    HistoryExpiryTaskAdmission, HistoryPolicyPreview, HistoryPolicyRecord, HistoryPolicyReference,
    HistoryPolicyRevision, HistoryRetentionHold, HistorySizeAccounting, StorageRecordIdentity,
};

use crate::api::response::ApiErrorResponse;
use crate::api::response::ApiResponse;
use crate::errors::ApiError;
use crate::extractors::AdminAccess;
use crate::extractors::Authenticated;
use crate::models::history_lifecycle::{
    HistoryLifecycleInspection, HistoryLifecycleInspectionRequest,
    HistoryLifecycleOperationResponse, HistoryPolicyApplicationRequest, HistoryPolicyListRequest,
    HistoryPolicyPage, HistoryPolicyPreviewRequest, HistoryRetentionHoldReleaseRequest,
    HistoryRetentionHoldRequest,
};
use crate::models::lifecycle_capabilities::{WarmFilesystemListRequest, WarmFilesystemPage};
use crate::permissions::AppContext;
use crate::services::deletion_recovery::history_policy;
use hubuum_storage_core::{
    HistoryArchiveCatalogWindow, HistoryArchiveCatalogWindowReview, HistoryArchiveExecutionPermit,
    HistoryArchiveMigrationConfirmation, HistoryArchiveMigrationPreview,
    HistoryArchiveMigrationSelection,
};

#[utoipa::path(get, path = "/api/v1/admin/history-lifecycle/warm-filesystems", tag = "admin", security(("bearer_auth" = [])),
    params(("after" = Option<String>, Query, format = "uuid", description = "Exclusive destination UUID on this replica."),
           ("limit" = Option<u16>, Query, minimum = 1, maximum = 100, description = "Maximum destinations per page. Defaults to 100.")),
    responses((status = 200, description = "Registered warm filesystem UUIDs and effective read or publication roles on this replica.", body = WarmFilesystemPage),
              (status = 400, description = "Invalid cursor or limit", body = ApiErrorResponse),
              (status = 401, description = "Authentication required", body = ApiErrorResponse),
              (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse)))]
#[get("/warm-filesystems")]
pub async fn warm_filesystems(
    context: AppContext,
    _admin: AdminAccess,
    request: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let query = web::Query::<WarmFilesystemListRequest>::from_query(request.query_string())
        .map_err(|_| ApiError::BadRequest("Invalid warm filesystem cursor or page size".into()))?;
    Ok(ApiResponse::new_no_store(
        query.page(context.history_archive_readers())?,
        StatusCode::OK,
    ))
}

#[utoipa::path(get, path = "/api/v1/admin/history-lifecycle/policies", tag = "admin", security(("bearer_auth" = [])),
    params(("after_revision" = Option<HistoryPolicyRevision>, Query, description = "Exclusive revision cursor. Defaults to 0."),
           ("limit" = Option<u16>, Query, minimum = 1, maximum = 100, description = "Maximum revisions per page. Defaults to 100.")),
    responses((status = 400, description = "Invalid cursor or page limit", body = ApiErrorResponse), (status = 200, description = "Bounded immutable policy revisions", body = HistoryPolicyPage), (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse)))]
#[get("/policies")]
pub async fn policies(
    context: AppContext,
    admin: AdminAccess,
    query: web::Query<HistoryPolicyListRequest>,
) -> Result<impl Responder, ApiError> {
    Ok(ApiResponse::new_no_store(
        history_policy::list(
            &context,
            &admin,
            query.into_inner(),
            context.history_retention(),
        )
        .await?,
        StatusCode::OK,
    ))
}

#[utoipa::path(post, path = "/api/v1/admin/history-lifecycle/inspect", tag = "admin", security(("bearer_auth" = [])), request_body = HistoryLifecycleInspectionRequest, responses((status = 200, description = "Bounded effective sources, original anchors, deadlines and blockers; samples contain no retained payloads", body = HistoryLifecycleInspection), (status = 400, description = "Invalid scope or limits", body = ApiErrorResponse), (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse), (status = 404, description = "Unknown history policy scope", body = ApiErrorResponse), (status = 409, description = "Authority changed during the scan. Retry the inspection.", body = ApiErrorResponse)))]
#[post("/inspect")]
pub async fn inspect(
    context: AppContext,
    admin: AdminAccess,
    request: web::Json<HistoryLifecycleInspectionRequest>,
) -> Result<impl Responder, ApiError> {
    let scan = request.into_inner().resolve(&context).await?;
    Ok(ApiResponse::new_no_store(
        history_policy::inspect(&context, &admin, scan).await?,
        StatusCode::OK,
    ))
}

#[utoipa::path(post, path = "/api/v1/admin/history-lifecycle/accounting", tag = "admin", security(("bearer_auth" = [])), request_body = HistoryPolicyReference, responses((status = 200, description = "Complete bounded compact-JSON-v1 accounting and independently protected pressure transition; authorizes no deletion", body = HistorySizeAccounting), (status = 400, description = "Unknown revision or policy without a size trigger", body = ApiErrorResponse), (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse), (status = 503, description = "Incomplete accounting, exhausted budget or independent protection unavailable", body = ApiErrorResponse)))]
#[post("/accounting")]
pub async fn accounting(
    context: AppContext,
    admin: AdminAccess,
    request: web::Json<HistoryPolicyReference>,
) -> Result<impl Responder, ApiError> {
    Ok(ApiResponse::new_no_store(
        history_policy::observe_size(&context, &admin, request.into_inner()).await?,
        StatusCode::OK,
    ))
}

#[utoipa::path(post, path = "/api/v1/admin/history-lifecycle/runs", tag = "admin", security(("bearer_auth" = [])), request_body = HistoryLifecycleInspectionRequest, responses((status = 202, description = "Bounded expiry task admitted", body = crate::models::TaskResponse), (status = 200, description = "Existing task for this exact stable family/scope; original initiation preserved", body = crate::models::TaskResponse), (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse), (status = 503, description = "Expiry runtime is unqualified or capacity unavailable", body = ApiErrorResponse)))]
#[post("/runs")]
pub async fn run(
    context: AppContext,
    admin: AdminAccess,
    request: web::Json<HistoryLifecycleInspectionRequest>,
) -> Result<impl Responder, ApiError> {
    let scan = request.into_inner().resolve(&context).await?;
    let admission =
        crate::services::deletion_recovery::history_expiry::submit_manual(&context, &admin, scan)
            .await?;
    task_response(admission)
}

#[utoipa::path(post, path = "/api/v1/admin/history-lifecycle/archive-runs", tag = "admin", security(("bearer_auth" = [])), request_body = StorageRecordIdentity, responses(
    (status = 202, description = "Archive task created for the exact closed collection version and its current warm policy", body = crate::models::TaskResponse),
    (status = 200, description = "Existing active archive task retains its original initiator and destination", body = crate::models::TaskResponse),
    (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse),
    (status = 409, description = "The source is unavailable, already archived, reserved by an unsettled archive producer, or ineligible under current policy", body = ApiErrorResponse),
    (status = 429, description = "Task capacity exhausted", body = ApiErrorResponse),
    (status = 503, description = "A qualified runtime and registered destination are required", body = ApiErrorResponse)
))]
#[post("/archive-runs")]
pub async fn archive_run(
    context: AppContext,
    admin: AdminAccess,
    request: web::Json<StorageRecordIdentity>,
) -> Result<impl Responder, ApiError> {
    let admission = crate::services::deletion_recovery::history_expiry::submit_manual_archive(
        &context,
        &admin,
        request.into_inner(),
    )
    .await?;
    task_response(admission)
}

fn task_response(admission: HistoryExpiryTaskAdmission) -> Result<impl Responder, ApiError> {
    let status = if admission.created() {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    let response =
        crate::services::tasks::task_from_storage(admission.task().clone())?.to_response()?;
    Ok(ApiResponse::new_no_store(response, status))
}

#[utoipa::path(post, path = "/api/v1/admin/history-lifecycle/policy-previews", tag = "admin", security(("bearer_auth" = [])), request_body = HistoryPolicyPreviewRequest, responses((status = 200, description = "Issued principal/revision-bound review with fixed expiry and bounded impact coverage; reserves no execution capacity", body = HistoryPolicyPreview), (status = 400, description = "Invalid proposed policy", body = ApiErrorResponse), (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse), (status = 404, description = "Unknown history policy scope", body = ApiErrorResponse), (status = 409, description = "Policy or hold protection changed, or the preview expired before issuance", body = ApiErrorResponse), (status = 429, description = "History policy preview capacity exhausted", body = ApiErrorResponse)))]
#[post("/policy-previews")]
pub async fn preview(
    context: AppContext,
    admin: AdminAccess,
    request: web::Json<HistoryPolicyPreviewRequest>,
) -> Result<impl Responder, ApiError> {
    let proposal = request.into_inner().change.resolve(&context).await?;
    Ok(ApiResponse::new_no_store(
        history_policy::preview(&context, &admin, proposal).await?,
        StatusCode::OK,
    ))
}

#[utoipa::path(put, path = "/api/v1/admin/history-lifecycle/policies", tag = "admin", security(("bearer_auth" = [])), request_body = HistoryPolicyApplicationRequest, responses((status = 200, description = "Exact immutable applied policy, independently protected; physical expiry is a separate operation", body = HistoryPolicyRecord), (status = 400, description = "Malformed change or missing retrospective review", body = ApiErrorResponse), (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse), (status = 404, description = "Unknown or inaccessible review", body = ApiErrorResponse), (status = 409, description = "stale_preview, preview_expired or preview_mismatch; inspect current authority before reviewing again", body = ApiErrorResponse), (status = 503, description = "history_policy_protection_unavailable means the policy may already be committed. Inspect the current authority before retrying.", body = ApiErrorResponse)))]
#[put("/policies")]
pub async fn apply(
    context: AppContext,
    admin: AdminAccess,
    request: web::Json<HistoryPolicyApplicationRequest>,
) -> Result<impl Responder, ApiError> {
    let request = request.into_inner().resolve(&context).await?;
    Ok(ApiResponse::new_no_store(
        history_policy::apply(&context, &admin, context.history_retention(), request).await?,
        StatusCode::OK,
    ))
}

#[utoipa::path(post, path = "/api/v1/admin/history-lifecycle/holds", tag = "admin", security(("bearer_auth" = [])), request_body = HistoryRetentionHoldRequest, responses((status = 200, description = "Independently protected hold, preserving original creation and expiry clocks on retry", body = HistoryRetentionHold), (status = 400, description = "Invalid hold", body = ApiErrorResponse), (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse), (status = 409, description = "Changed authority or reused hold identity", body = ApiErrorResponse), (status = 503, description = "Independent recovery protection unavailable", body = ApiErrorResponse)))]
#[post("/holds")]
pub async fn create_hold(
    context: AppContext,
    admin: AdminAccess,
    request: web::Json<HistoryRetentionHoldRequest>,
) -> Result<impl Responder, ApiError> {
    Ok(ApiResponse::new_no_store(
        history_policy::create_hold(
            &context,
            &admin,
            context.history_retention(),
            request.into_inner(),
        )
        .await?,
        StatusCode::OK,
    ))
}

#[utoipa::path(post, path = "/api/v1/admin/history-lifecycle/holds/{hold_id}/release", tag = "admin", security(("bearer_auth" = [])), params(("hold_id" = String, Path, description = "Stable hold UUID")), request_body = HistoryRetentionHoldReleaseRequest, responses((status = 200, description = "Independently protected hold release", body = HistoryRetentionHold), (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse), (status = 404, description = "Hold not found", body = ApiErrorResponse), (status = 409, description = "Changed authority", body = ApiErrorResponse), (status = 503, description = "Independent recovery protection unavailable", body = ApiErrorResponse)))]
#[post("/holds/{hold_id}/release")]
pub async fn release_hold(
    context: AppContext,
    admin: AdminAccess,
    identity: web::Path<uuid::Uuid>,
    request: web::Json<HistoryRetentionHoldReleaseRequest>,
) -> Result<impl Responder, ApiError> {
    Ok(ApiResponse::new_no_store(
        history_policy::release_hold(
            &context,
            &admin,
            context.history_retention(),
            identity.into_inner(),
            request.expected_authority_revision,
        )
        .await?,
        StatusCode::OK,
    ))
}

#[utoipa::path(get, path = "/api/v1/admin/history-lifecycle/operations/{operation_id}", tag = "admin", security(("bearer_auth" = [])), params(("operation_id" = String, Path, description = "Exact lifecycle audit operation/receipt UUID")), responses((status = 200, description = "Retained policy, hold or review evidence with original scope and clocks", body = HistoryLifecycleOperationResponse), (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse), (status = 404, description = "Operation evidence unavailable", body = ApiErrorResponse)))]
#[get("/operations/{operation_id}")]
pub async fn operation(
    context: AppContext,
    admin: AdminAccess,
    identity: web::Path<uuid::Uuid>,
) -> Result<impl Responder, ApiError> {
    Ok(ApiResponse::new_no_store(
        HistoryLifecycleOperationResponse::try_from(
            history_policy::operation(&context, &admin, identity.into_inner()).await?,
        )?,
        StatusCode::OK,
    ))
}
/// Preview closed archive versions for one resource.
///
/// Select versions whose validity overlaps the half-open interval from `from` to `until`.
/// The operator can confirm the returned fingerprint during offline erasure review.
/// An empty selection covers only the current archive catalog for this resource.
/// The interval summary lists gaps in that catalog or identifies overlapping versions.
#[utoipa::path(post, path = "/api/v1/admin/history-lifecycle/archive-catalog-preview", tag = "admin", security(("bearer_auth" = [])),
    request_body = HistoryArchiveCatalogWindow, responses(
        (status = 200, description = "Exact versions in the current archive catalog overlapping the window", body = HistoryArchiveCatalogWindowReview, headers(("Cache-Control" = String, description = "no-store"))),
        (status = 400, description = "Invalid resource or time window", body = ApiErrorResponse),
        (status = 401, description = "Authentication required", body = ApiErrorResponse),
        (status = 403, description = "Unscoped runtime administrator required", body = ApiErrorResponse),
        (status = 413, description = "Request exceeds 16 KiB or the window selects more than 1,000 versions."),
        (status = 503, description = "Archive execution or transport unavailable.")
    ))]
#[post("/archive-catalog-preview")]
pub async fn archive_catalog_preview(
    context: AppContext,
    requestor: Authenticated,
    permit: web::ReqData<HistoryArchiveExecutionPermit>,
    window: web::Json<HistoryArchiveCatalogWindow>,
) -> Result<impl Responder, ApiError> {
    let administrator = requestor.into_runtime_admin(&context).await?;
    let selection = crate::services::deletion_recovery::preview_archive_catalog_window(
        &context,
        &administrator,
        window.into_inner(),
        &permit,
    )
    .await?;
    Ok(ApiResponse::new_no_store(selection, StatusCode::OK))
}

#[utoipa::path(post, path = "/api/v1/admin/history-lifecycle/warm-migration-preview", tag = "admin", security(("bearer_auth" = [])),
    request_body = HistoryArchiveMigrationSelection,
    responses((status = 200, description = "Current catalog locations, uncovered intervals and overlap status for the requested window. The source reader and active replacement must be registered on this replica.", body = HistoryArchiveMigrationPreview, headers(("Cache-Control" = String, description = "no-store"))),
              (status = 400, description = "Invalid window or matching source and replacement", body = ApiErrorResponse),
              (status = 401, description = "Authentication required", body = ApiErrorResponse),
              (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse),
              (status = 404, description = "Source filesystem is not registered on this replica", body = ApiErrorResponse),
              (status = 409, description = "Replacement is not active or the archive fence changed", body = ApiErrorResponse),
              (status = 413, description = "More than 1,000 versions intersect the window, or the request budget was exceeded", body = ApiErrorResponse),
              (status = 503, description = "Archive execution or transport unavailable", body = ApiErrorResponse)))]
#[post("/warm-migration-preview")]
pub async fn warm_migration_preview(
    context: AppContext,
    administrator: AdminAccess,
    permit: web::ReqData<HistoryArchiveExecutionPermit>,
    selection: web::Json<HistoryArchiveMigrationSelection>,
) -> Result<impl Responder, ApiError> {
    let review = crate::services::deletion_recovery::preview_archive_migration(
        &context,
        &administrator,
        selection.into_inner(),
        &permit,
    )
    .await?;
    Ok(ApiResponse::new_no_store(review, StatusCode::OK))
}

#[utoipa::path(post, path = "/api/v1/admin/history-lifecycle/warm-migration-runs", tag = "admin", security(("bearer_auth" = [])),
    request_body = HistoryArchiveMigrationConfirmation,
    responses((status = 202, description = "Transfer admitted for the reviewed source versions", body = crate::models::TaskResponse),
              (status = 200, description = "Original active transfer for this administrator and exact assignment", body = crate::models::TaskResponse),
              (status = 400, description = "Invalid selector or fingerprint", body = ApiErrorResponse),
              (status = 401, description = "Authentication required", body = ApiErrorResponse),
              (status = 403, description = "Unscoped human administrator required", body = ApiErrorResponse),
              (status = 404, description = "Source filesystem is unregistered", body = ApiErrorResponse),
              (status = 409, description = "The reviewed catalog, source frames, effective policy or destination no longer permits this transfer", body = ApiErrorResponse),
              (status = 413, description = "Archive confirmation exceeded its bounded work allowance", body = ApiErrorResponse),
              (status = 429, description = "Admission capacity exhausted", body = ApiErrorResponse),
              (status = 503, description = "Protected online execution or archive transport unavailable", body = ApiErrorResponse)))]
#[post("/warm-migration-runs")]
pub async fn warm_migration_run(
    context: AppContext,
    administrator: AdminAccess,
    permit: web::ReqData<HistoryArchiveExecutionPermit>,
    confirmation: web::Json<HistoryArchiveMigrationConfirmation>,
) -> Result<impl Responder, ApiError> {
    task_response(
        crate::services::deletion_recovery::confirm_archive_migration(
            &context,
            &administrator,
            confirmation.into_inner(),
            &permit,
        )
        .await?,
    )
}

pub fn config(config: &mut web::ServiceConfig) {
    config.app_data(
        web::JsonConfig::default()
            .limit(crate::models::history_lifecycle::HISTORY_LIFECYCLE_MAX_REQUEST_BYTES)
            .error_handler(|error, request| match error {
                JsonPayloadError::OverflowKnownLength { .. }
                | JsonPayloadError::Overflow { .. } => {
                    crate::observability::metrics::extraction_failure("json");
                    ApiError::PayloadTooLarge("History lifecycle request exceeds 16 KiB".into())
                        .into()
                }
                other => crate::errors::json_error_handler(other, request),
            }),
    );
    config
        .service(warm_filesystems)
        .service(policies)
        .service(inspect)
        .service(accounting)
        .service(run)
        .service(archive_run)
        .service(archive_catalog_preview)
        .service(warm_migration_preview)
        .service(warm_migration_run)
        .service(preview)
        .service(apply)
        .service(create_hold)
        .service(release_hold)
        .service(operation);
}
