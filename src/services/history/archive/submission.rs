use hubuum_domain::{TaskId, TaskIdentity, TokenId};
use hubuum_storage_core::{
    HistoryArchiveKeyResolution, HistoryArchiveReceiptReview, HistoryArchiveRetrievalAccess,
    HistoryArchiveSubmissionKey, HistoryArchiveTaskQuery,
};
use hubuum_task_core::IdempotencyKey;

use super::*;
use crate::models::TaskKind;
use crate::services::artifacts::error as artifact_error;
use crate::services::tasks::{
    TaskSubmission, TaskSubmissionAttempt, TaskSubmissionOperation, task_scope_snapshot,
};
use crate::tasks::request_hash;

/// Stable identifiers released only after checking the admitted task's original source.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct ArchiveTaskReference {
    id: TaskId,
    #[serde(rename = "task_identity")]
    identity: TaskIdentity,
}

impl ArchiveTaskReference {
    pub const fn id(&self) -> TaskId {
        self.id
    }
    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }
}

pub struct ArchiveTaskSubmission {
    query: HistoryArchiveTaskQuery,
    key: IdempotencyKey,
}

impl ArchiveTaskSubmission {
    pub fn new(query: HistoryArchiveTaskQuery, key: IdempotencyKey) -> Self {
        Self { query, key }
    }

    /// Run admission under the caller's original archive producer. Returning a reference
    /// requires both current authority and the historical scope retained with the task.
    pub async fn submit<S: AuthzSubject + ?Sized>(
        self,
        context: &AppContext,
        subject: &S,
        token_id: TokenId,
        scopes: Option<&TokenScope>,
        owner: &HistoryArchiveExecutionOwner,
    ) -> Result<ArchiveTaskReference, ApiError> {
        self.submit_with_permit(context, subject, token_id, scopes, owner.permit())
            .await
    }

    pub(crate) async fn submit_with_permit<S: AuthzSubject + ?Sized>(
        self,
        context: &AppContext,
        subject: &S,
        token_id: TokenId,
        scopes: Option<&TokenScope>,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<ArchiveTaskReference, ApiError> {
        let storage = storage_handle(context);
        let scope = permit.reenter_scope(&storage.current_execution_scope())?;
        storage
            .run_in_scope(scope, async {
                let collection = self.query.collection();
                let resource = collection_resource(&storage, collection).await?;
                authorize(context, subject, scopes, collection, resource, None).await?;
                let actor = principal(context, subject).await?;
                let payload = serde_json::to_value(&self.query)?;
                let digest = request_hash(&payload)?;
                let attempt = TaskSubmissionAttempt::prepare(
                    context,
                    subject,
                    Some(self.key),
                    TaskSubmissionOperation::ArchiveQuery,
                    &self.query,
                    Some(&digest),
                    scopes.is_some(),
                )
                .await?;
                let replay = ArchiveReplay {
                    context,
                    subject,
                    scopes,
                    permit,
                    resource,
                    query: &self.query,
                    key: attempt.archive_key(subject.validated_principal_id()?, &self.query)?,
                };
                let lookup = replay.lookup().await?;
                if let ArchiveLookup::Existing(reference) = lookup {
                    return Ok(reference);
                }

                let outcome = async {
                    if matches!(lookup, ArchiveLookup::Receipt(_))
                        && let Some(task) = attempt
                            .lookup(context, subject)
                            .await
                            .map_err(replay_access_error)?
                    {
                        return Ok(task);
                    }
                    let catalog = storage.history_archive_catalog(resource, permit).await?;
                    let request = HistoryArchiveCaptureRequest::with_default_lifetime(
                        actor,
                        HistoryArchiveSelection::new(
                            StorageBackupHistorySection::CollectionHistory,
                            resource,
                            self.query.point().clone(),
                        ),
                        catalog.generation(),
                    );
                    let request = request.for_retained_read();
                    let member = request.retained_member(&catalog);
                    let mut review = storage.review_history_archive_task(request, permit).await?;
                    authorize(
                        context,
                        subject,
                        scopes,
                        collection,
                        resource,
                        review.authorization(),
                    )
                    .await?;
                    if principal(context, subject).await? != actor {
                        return Err(archive_unavailable());
                    }
                    let provider =
                        context
                            .archive_retrieval_provider()
                            .and_then(|(destination, provider)| {
                                let member = member?;
                                (member.location().identity().destination() == *destination
                                    && review
                                        .authorization()
                                        .is_some_and(|facts| facts.identity() == member.identity()))
                                .then_some((member.location(), provider))
                            });
                    if let Some((reference, provider)) = provider {
                        review = review.with_retrieval(
                            provider.plan(reference).await.map_err(artifact_error)?,
                        );
                    }
                    let submission = TaskSubmission::new(
                        TaskKind::ArchiveQuery,
                        subject.validated_principal_id()?,
                        payload,
                        1,
                    )
                    .request_hash(Some(digest))
                    .scope_snapshot(task_scope_snapshot(Some(token_id), scopes));
                    let (task, dispatch) = attempt
                        .submit_with_review(context, subject, submission, Some((review, permit)))
                        .await?;
                    if let Some((reference, provider)) = provider
                        && !dispatch.is_empty()
                    {
                        let blocks = dispatch.len();
                        let receipts = provider.dispatch(reference, dispatch).await.unwrap_or_default();
                        if receipts.len() < blocks {
                            tracing::warn!(blocks, confirmed = receipts.len(), "Archive restore dispatch requires provider observation");
                        }
                        for receipt in receipts {
                            if storage.confirm_history_archive_dispatch(&receipt, permit).await.is_err() {
                                tracing::warn!("Archive dispatch confirmation unavailable, physical reservation retained");
                            }
                        }
                    }
                    Ok(task)
                }
                .await;
                let task = match outcome {
                    Ok(task) => task,
                    Err(ApiError::IdempotencyConflict) => {
                        return match replay.lookup().await? {
                            ArchiveLookup::Existing(reference) => Ok(reference),
                            _ => Err(archive_unavailable()),
                        };
                    }
                    Err(ApiError::TaskDetailsExpired(response)) => {
                        let ArchiveLookup::Receipt(Some(proof)) = replay.lookup().await? else {
                            return Err(archive_unavailable());
                        };
                        if response.task_identity() != proof.task() {
                            return Err(archive_unavailable());
                        }
                        replay
                            .authorize_expired(
                                proof,
                                HistoryArchiveKeyResolution::ResolveReceipt(Some(proof)),
                            )
                            .await
                            .map_err(replay_access_error)?;
                        return Err(ApiError::TaskDetailsExpired(response));
                    }
                    Err(
                        ApiError::LegacyTaskRequestUnverifiable | ApiError::IdempotencyKeyReserved,
                    ) => {
                        return Err(archive_unavailable());
                    }
                    Err(error) => return Err(error),
                };
                let identity = task.identity.ok_or_else(archive_unavailable)?;
                let snapshot = replay.original(identity).await?;
                let reference = replay.reference(&snapshot, identity)?;
                if reference.id().id() != task.id {
                    return Err(archive_unavailable());
                }
                Ok(reference)
            })
            .await
    }
}

enum ArchiveLookup {
    Fresh,
    Receipt(Option<HistoryArchiveReceiptReview>),
    Existing(ArchiveTaskReference),
}

struct ArchiveReplay<'a, S: ?Sized> {
    context: &'a AppContext,
    subject: &'a S,
    scopes: Option<&'a TokenScope>,
    permit: &'a HistoryArchiveExecutionPermit,
    resource: ResourceIdentity,
    query: &'a HistoryArchiveTaskQuery,
    key: HistoryArchiveSubmissionKey,
}

impl<S: AuthzSubject + ?Sized> ArchiveReplay<'_, S> {
    async fn original(
        &self,
        identity: TaskIdentity,
    ) -> Result<HistoryArchiveRetrievalSnapshot, ApiError> {
        HistoryArchiveQuery::authorized_retrieval(
            self.context,
            self.subject,
            self.scopes,
            Uuid::from_bytes(*identity.as_bytes()),
            self.permit,
            HistoryArchiveRetrievalAccess::Inspect,
        )
        .await
        .map_err(replay_access_error)
    }

    fn reference(
        &self,
        snapshot: &HistoryArchiveRetrievalSnapshot,
        identity: TaskIdentity,
    ) -> Result<ArchiveTaskReference, ApiError> {
        let capture = snapshot.capture();
        if snapshot.collection() != self.query.collection()
            || capture.selection().resource() != self.resource
            || capture.selection().point() != self.query.point()
        {
            return Err(archive_unavailable());
        }
        Ok(ArchiveTaskReference {
            id: capture.task_id().ok_or_else(archive_unavailable)?,
            identity,
        })
    }

    async fn authorize_expired(
        &self,
        proof: HistoryArchiveReceiptReview,
        expected: HistoryArchiveKeyResolution,
    ) -> Result<(), ApiError> {
        if principal(self.context, self.subject).await? != proof.principal() {
            return Err(archive_unavailable());
        }
        authorize_retained_source(
            self.context,
            self.subject,
            self.scopes,
            proof.task(),
            proof.scope(),
            self.permit,
        )
        .await?;
        if storage_handle(self.context)
            .lookup_history_archive_submission(&self.key, self.permit)
            .await?
            != expected
        {
            return Err(archive_unavailable());
        }
        Ok(())
    }

    async fn lookup(&self) -> Result<ArchiveLookup, ApiError> {
        let storage = storage_handle(self.context);
        let lookup = || storage.lookup_history_archive_submission(&self.key, self.permit);
        let key = lookup().await?;
        let identity = match key {
            HistoryArchiveKeyResolution::Fresh => return Ok(ArchiveLookup::Fresh),
            HistoryArchiveKeyResolution::ResolveReceipt(proof) => {
                return Ok(ArchiveLookup::Receipt(proof));
            }
            HistoryArchiveKeyResolution::ChangedExpired(proof) => {
                crate::services::tasks::authorize_receipt(
                    self.context,
                    self.subject,
                    proof.principal(),
                    proof.task(),
                )
                .await
                .map_err(replay_access_error)?;
                self.authorize_expired(proof, key)
                    .await
                    .map_err(replay_access_error)?;
                return Err(ApiError::IdempotencyConflict);
            }
            HistoryArchiveKeyResolution::Unavailable => return Err(archive_unavailable()),
            HistoryArchiveKeyResolution::MatchingLegacy(id)
            | HistoryArchiveKeyResolution::Changed(id) => id,
        };
        let snapshot = self.original(identity).await?;
        if snapshot.capture().task_id().is_none() || lookup().await? != key {
            return Err(archive_unavailable());
        }
        if matches!(key, HistoryArchiveKeyResolution::Changed(_)) {
            return Err(ApiError::IdempotencyConflict);
        }
        self.reference(&snapshot, identity)
            .map(ArchiveLookup::Existing)
    }
}

fn replay_access_error(error: ApiError) -> ApiError {
    match error {
        ApiError::Forbidden(_) | ApiError::NotFound(_) => archive_unavailable(),
        other => other,
    }
}

#[test]
fn accepted_example_links_to_the_original_task_and_result() {
    use crate::{api::locations, models::task::TaskLinks};
    use actix_web::http::StatusCode;
    use serde_json::json;

    let reference = ArchiveTaskReference {
        id: TaskId::new(34).unwrap(),
        identity: serde_json::from_value(
            ARCHIVE_EXAMPLES["documents"]["complete_row"]["capture_id"].clone(),
        )
        .unwrap(),
    };
    let location = locations::task(reference.id().id()).unwrap();
    let output = TaskLinks::archive_output(reference.identity());
    assert_eq!(
        ARCHIVE_EXAMPLES["accepted"],
        json!({
            "status": StatusCode::ACCEPTED.as_u16(),
            "headers": {
                "location": location.as_str(),
                "link": format!("<{output}>; rel=\"related\""),
                "cache-control": "no-store"
            },
            "body": reference
        })
    );
}
