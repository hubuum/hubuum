use actix_web::{Responder, get, http::StatusCode, web};
use uuid::Uuid;

use crate::api::response::{ApiErrorResponse, ApiResponse};
use crate::errors::ApiError;
use crate::extractors::Authenticated;
use crate::models::lifecycle_receipt::ErasureReceipt;
use crate::permissions::AppContext;
use crate::services::deletion_recovery::erasure_receipt;

#[utoipa::path(
    get, path = "/api/v1/lifecycle-receipts/{receipt_uuid}", tag = "admin",
    security(("bearer_auth" = [])),
    params(("receipt_uuid" = Uuid, Path, description = "Original offline erasure intent UUID")),
    responses(
        (status = 200, description = "Retention-independent status of the declared managed copies", body = ErasureReceipt),
        (status = 401, description = "Authentication required", body = ApiErrorResponse),
        (status = 404, description = "No visible erasure receipt", body = ApiErrorResponse),
        (status = 503, description = "Independent recovery evidence is unavailable or requires recovery", body = ApiErrorResponse)
    )
)]
#[get("/{receipt_uuid}")]
pub async fn get_receipt(
    context: AppContext,
    requestor: Authenticated,
    receipt: web::Path<Uuid>,
) -> Result<impl Responder, ApiError> {
    let hidden = || ApiError::NotFound("Erasure receipt was not found".into());
    let administrator =
        requestor
            .into_runtime_admin(&context)
            .await
            .map_err(|error| match error {
                ApiError::Forbidden(_) => hidden(),
                other => other,
            })?;
    let receipt = erasure_receipt(&context, &administrator, receipt.into_inner())
        .await?
        .ok_or_else(hidden)?;
    Ok(ApiResponse::new_no_store(receipt, StatusCode::OK))
}
