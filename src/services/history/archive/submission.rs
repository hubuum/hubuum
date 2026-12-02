use chrono::{Duration, Utc};
use hubuum_domain::{TaskId, TaskIdentity, TokenId};
use hubuum_storage_core::{
    HistoryArchiveKeyResolution, HistoryArchiveReceiptReview, HistoryArchiveRetrievalAccess,
    HistoryArchiveSubmissionKey, HistoryArchiveTaskQuery,
};
use hubuum_task_core::IdempotencyKey;

use super::*;
use crate::models::TaskKind;
use crate::services::tasks::{
    TaskSubmission, TaskSubmissionAttempt, TaskSubmissionOperation, task_scope_snapshot,
};
use crate::tasks::request_hash;

/// Stable identifiers released only after checking the admitted task's original source.
pub struct ArchiveTaskReference {
    id: TaskId,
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
        let storage = storage_handle(context);
        let permit = owner.permit();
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
                    let request = HistoryArchiveCaptureRequest::new(
                        actor,
                        HistoryArchiveSelection::new(
                            StorageBackupHistorySection::CollectionHistory,
                            resource,
                            self.query.point().clone(),
                        ),
                        catalog.generation(),
                        Utc::now() + Duration::hours(48),
                    );
                    let review = storage.review_history_archive_task(request, permit).await?;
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
                        return Err(unavailable());
                    }
                    let submission = TaskSubmission::new(
                        TaskKind::ArchiveQuery,
                        subject.validated_principal_id()?,
                        payload,
                        1,
                    )
                    .request_hash(Some(digest))
                    .scope_snapshot(task_scope_snapshot(Some(token_id), scopes));
                    attempt
                        .submit_with_review(context, subject, submission, Some((review, permit)))
                        .await
                }
                .await;
                let task = match outcome {
                    Ok(task) => task,
                    Err(ApiError::IdempotencyConflict) => {
                        return match replay.lookup().await? {
                            ArchiveLookup::Existing(reference) => Ok(reference),
                            _ => Err(unavailable()),
                        };
                    }
                    Err(ApiError::TaskDetailsExpired(response)) => {
                        let ArchiveLookup::Receipt(Some(proof)) = replay.lookup().await? else {
                            return Err(unavailable());
                        };
                        if response.task_identity() != proof.task() {
                            return Err(unavailable());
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
                    Err(ApiError::LegacyTaskRequestUnverifiable) => return Err(unavailable()),
                    Err(error) => return Err(error),
                };
                let identity = task.identity.ok_or_else(unavailable)?;
                let snapshot = replay.original(identity).await?;
                let reference = replay.reference(&snapshot, identity)?;
                if reference.id().id() != task.id {
                    return Err(unavailable());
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
            return Err(unavailable());
        }
        Ok(ArchiveTaskReference {
            id: capture.task_id().ok_or_else(unavailable)?,
            identity,
        })
    }

    async fn authorize_expired(
        &self,
        proof: HistoryArchiveReceiptReview,
        expected: HistoryArchiveKeyResolution,
    ) -> Result<(), ApiError> {
        let scope = proof.scope();
        let storage = storage_handle(self.context);
        let actor = principal(self.context, self.subject).await?;
        if actor != proof.principal() {
            return Err(unavailable());
        }
        let resource = collection_resource(&storage, scope.collection()).await?;
        let catalog = storage
            .history_archive_catalog(resource, self.permit)
            .await?;
        let request = HistoryArchiveCaptureRequest::new(
            actor,
            HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                resource,
                scope.point(),
            ),
            catalog.generation(),
            Utc::now() + Duration::hours(48),
        );
        let review = || storage.review_history_archive_task(request.clone(), self.permit);
        let original = review().await?;
        if !proof.matches(&original) {
            return Err(unavailable());
        }
        authorize(
            self.context,
            self.subject,
            self.scopes,
            scope.collection(),
            resource,
            original.authorization(),
        )
        .await?;
        if principal(self.context, self.subject).await? != actor
            || !proof.matches(&review().await?)
            || storage
                .lookup_history_archive_submission(&self.key, self.permit)
                .await?
                != expected
        {
            return Err(unavailable());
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
            HistoryArchiveKeyResolution::Unavailable => return Err(unavailable()),
            HistoryArchiveKeyResolution::MatchingLegacy(id)
            | HistoryArchiveKeyResolution::Changed(id) => id,
        };
        let snapshot = self.original(identity).await?;
        if snapshot.capture().task_id().is_none() || lookup().await? != key {
            return Err(unavailable());
        }
        if matches!(key, HistoryArchiveKeyResolution::Changed(_)) {
            return Err(ApiError::IdempotencyConflict);
        }
        self.reference(&snapshot, identity)
            .map(ArchiveLookup::Existing)
    }
}

fn unavailable() -> ApiError {
    ApiError::NotFound("History request unavailable".into())
}

fn replay_access_error(error: ApiError) -> ApiError {
    match error {
        ApiError::Forbidden(_) | ApiError::NotFound(_) => unavailable(),
        other => other,
    }
}
