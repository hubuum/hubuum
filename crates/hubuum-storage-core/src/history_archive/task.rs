use super::*;
use crate::{
    StorageIdentityResourceKind, StorageTaskCreateRequest, StorageTaskKind, TaskExplicitTarget,
    TaskMetadataDetails, TaskOutputMetadata,
};
use crate::{TaskReceipt, TaskReceiptActivation, TaskReceiptBinding, TaskSubmissionLookup};
use hubuum_domain::{IdentityReference, PrincipalId, TaskIdentity, canonical_json_sha256};
use hubuum_task_core::IdempotencyKey;

/// Original collection and point submitted by the caller. Provider and catalog
/// state are captured by storage, never accepted from the request payload.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct HistoryArchiveTaskQuery {
    collection_id: CollectionId,
    point: HistoryArchivePoint,
}

impl HistoryArchiveTaskQuery {
    pub const fn new(collection_id: CollectionId, point: HistoryArchivePoint) -> Self {
        Self {
            collection_id,
            point,
        }
    }
    /// Recover the original query only from a complete payload matching its stored digest.
    pub fn from_stored_payload(
        payload: &Value,
        digest: Option<&str>,
    ) -> Result<Self, StorageError> {
        let digest = digest.ok_or_else(|| invalid("Archive task query is missing its digest"))?;
        let query =
            Self::deserialize(payload).map_err(|_| invalid("Invalid archive task query"))?;
        if canonical_json_sha256(payload).map_err(|_| invalid("Cannot hash archive task query"))?
            != digest
        {
            return Err(invalid("Archive task digest does not match its query"));
        }
        Ok(query)
    }

    pub const fn collection(&self) -> CollectionId {
        self.collection_id
    }
    pub const fn point(&self) -> &HistoryArchivePoint {
        &self.point
    }
}

/// Select the installation's active key namespace. This lookup never admits or activates a task.
pub struct HistoryArchiveSubmissionKey {
    principal: PrincipalId,
    key: IdempotencyKey,
    digest: String,
    binding: Option<TaskReceiptBinding>,
}

pub enum HistoryArchiveKeySource<'a> {
    Legacy {
        principal: PrincipalId,
        key: &'a IdempotencyKey,
        digest: &'a str,
    },
    Protected(&'a TaskSubmissionLookup),
}

/// A retained identity still requires authorization through its pinned archive source.
/// Receipt processing owns activation, expiry and handling of unverifiable older submissions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryArchiveKeyResolution {
    Fresh,
    MatchingLegacy(TaskIdentity),
    Changed(TaskIdentity),
    ChangedExpired(HistoryArchiveReceiptReview),
    Unavailable,
    ResolveReceipt(Option<HistoryArchiveReceiptReview>),
}

/// Original receipt identity and immutable source commitment from a matching protected key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryArchiveReceiptReview {
    task: TaskIdentity,
    generation: crate::TaskReceiptGeneration,
    principal: PrincipalIdentity,
    scope: HistoryArchiveReceiptScope,
}

impl HistoryArchiveReceiptReview {
    pub const fn task(self) -> TaskIdentity {
        self.task
    }
    pub const fn principal(self) -> PrincipalIdentity {
        self.principal
    }

    fn from_receipt(receipt: &TaskReceipt) -> Option<Self> {
        Some(Self {
            task: receipt.reference().task(),
            generation: receipt.reference().generation(),
            principal: receipt.reference().submission().principal(),
            scope: receipt.archive_scope()?,
        })
    }

    pub const fn scope(self) -> HistoryArchiveReceiptScope {
        self.scope
    }
    pub fn matches(self, observation: &HistoryArchiveTaskReview) -> bool {
        self.scope.matches_review(self.task, observation)
    }
}

impl HistoryArchiveReceiptScope {
    pub fn matches_review(
        self,
        task: TaskIdentity,
        observation: &HistoryArchiveTaskReview,
    ) -> bool {
        let request = &observation.request;
        self == HistoryArchiveReceiptScope::observe(
            task,
            request.principal,
            self.collection(),
            request.selection(),
            observation.authorization(),
            observation.source.execution.history,
            observation.source.execution.generation,
        )
    }
}

impl HistoryArchiveSubmissionKey {
    pub fn new(
        principal: PrincipalId,
        key: IdempotencyKey,
        query: &HistoryArchiveTaskQuery,
        binding: Option<TaskReceiptBinding>,
    ) -> Result<Self, StorageError> {
        let payload =
            serde_json::to_value(query).map_err(|_| invalid("Cannot encode archive query"))?;
        let digest =
            canonical_json_sha256(&payload).map_err(|_| invalid("Cannot hash archive query"))?;
        if binding
            .as_ref()
            .is_some_and(|value| value.lookup().kind() != StorageTaskKind::ArchiveQuery)
        {
            return Err(invalid("Archive query requires an archive receipt binding"));
        }
        Ok(Self {
            principal,
            key,
            digest,
            binding,
        })
    }

    pub fn source(
        &self,
        activation: &TaskReceiptActivation,
    ) -> Result<HistoryArchiveKeySource<'_>, StorageError> {
        match activation {
            TaskReceiptActivation::Disabled => Ok(HistoryArchiveKeySource::Legacy {
                principal: self.principal,
                key: &self.key,
                digest: &self.digest,
            }),
            TaskReceiptActivation::Backfilling { .. } => Err(StorageError::unavailable(
                "Protected task receipt backfill is incomplete",
            )),
            TaskReceiptActivation::Protected { key_fingerprint } => self
                .binding
                .as_ref()
                .filter(|binding| binding.key_fingerprint() == key_fingerprint)
                .map(|binding| HistoryArchiveKeySource::Protected(binding.lookup()))
                .ok_or_else(|| {
                    StorageError::unavailable(
                        "Archive submission requires the active receipt signing key",
                    )
                }),
        }
    }
}

impl HistoryArchiveKeyResolution {
    /// A complete adapter observed that the original task details have been purged.
    pub fn after_detail_purge(self, receipt: &TaskReceipt) -> Self {
        if self == Self::Changed(receipt.reference().task())
            && let Some(proof) = HistoryArchiveReceiptReview::from_receipt(receipt)
        {
            Self::ChangedExpired(proof)
        } else {
            self
        }
    }

    pub fn from_legacy(task: TaskIdentity, matches_digest: bool) -> Self {
        if matches_digest {
            Self::MatchingLegacy(task)
        } else {
            Self::Changed(task)
        }
    }

    pub fn from_erased_key(reserved: crate::ErasedReceiptReservation, now: DateTime<Utc>) -> Self {
        if reserved.predecessor_protected() && now >= reserved.expires_at() {
            Self::ResolveReceipt(None)
        } else {
            // The original collection scope has been erased and cannot authorize replay.
            Self::Unavailable
        }
    }

    pub fn from_receipt(
        lookup: &TaskSubmissionLookup,
        receipt: Option<&TaskReceipt>,
        now: DateTime<Utc>,
    ) -> Self {
        let Some(receipt) = receipt else {
            return Self::Fresh;
        };
        if receipt.reference().submission() != lookup.identity() {
            return Self::Unavailable;
        }
        if receipt.expires_at().is_some_and(|until| until <= now) {
            return Self::ResolveReceipt(None);
        }
        if receipt.kind() != StorageTaskKind::ArchiveQuery {
            return Self::Unavailable;
        }
        if lookup.can_compare(receipt.fingerprint())
            && !lookup.matches(receipt.kind(), receipt.fingerprint())
        {
            return Self::Changed(receipt.reference().task());
        }
        let proof = HistoryArchiveReceiptReview::from_receipt(receipt)
            .filter(|_| lookup.matches(receipt.kind(), receipt.fingerprint()));
        Self::ResolveReceipt(proof)
    }
}

#[derive(Clone, Debug)]
pub(super) struct ReviewedArchiveSource {
    pub(super) authorization: Option<HistoryArchiveAuthorization>,
    pub(super) execution: HistoryArchiveExecutionBinding,
}

/// Historical authorization facts for one selection under the original archive execution.
/// Review exposes neither the row nor a provider location and reserves no task or source pin.
pub struct HistoryArchiveTaskReview {
    request: HistoryArchiveCaptureRequest,
    source: ReviewedArchiveSource,
    retrieval: Option<HistoryArchiveRetrievalPlan>,
}

impl HistoryArchiveTaskReview {
    /// Complete adapters supply the source observed by their bounded primary lookup.
    pub fn from_observation(
        request: HistoryArchiveCaptureRequest,
        authorization: Option<HistoryArchiveAuthorization>,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Self, StorageError> {
        if request.selection().family() != StorageBackupHistorySection::CollectionHistory
            || authorization.as_ref().is_some_and(|facts| {
                facts.identity().resource() != request.selection().resource()
                    || matches!(request.selection().point(), HistoryArchivePoint::Exact { version } if *version != facts.identity().version())
            })
        {
            return Err(invalid("Archive task review differs from the selected collection history"));
        }
        Ok(Self {
            request,
            retrieval: None,
            source: ReviewedArchiveSource {
                authorization,
                execution: permit.binding(),
            },
        })
    }

    pub fn authorization(&self) -> Option<&HistoryArchiveAuthorization> {
        self.source.authorization.as_ref()
    }

    pub fn with_retrieval(mut self, plan: HistoryArchiveRetrievalPlan) -> Self {
        self.retrieval = Some(plan);
        self
    }

    /// Admit only the selection and historical facts checked by the caller.
    pub fn into_admission(
        self,
        submission: StorageTaskCreateRequest,
    ) -> Result<HistoryArchiveTaskAdmission, StorageError> {
        let mut admission = HistoryArchiveTaskAdmission::new(submission, self.request)?;
        admission.retrieval = self.retrieval;
        admission.capture.reviewed_source = Some((admission.collection, self.source));
        Ok(admission)
    }
}

/// A single keyed submission whose discovery target, payload and source selection agree.
pub struct HistoryArchiveTaskAdmission {
    collection: CollectionId,
    submission: StorageTaskCreateRequest,
    capture: HistoryArchiveCaptureRequest,
    retrieval: Option<HistoryArchiveRetrievalPlan>,
}

impl HistoryArchiveTaskAdmission {
    pub fn new(
        submission: StorageTaskCreateRequest,
        capture: HistoryArchiveCaptureRequest,
    ) -> Result<Self, StorageError> {
        let query = HistoryArchiveTaskQuery::from_stored_payload(
            submission.request_payload(),
            submission.request_hash(),
        )?;
        if submission.kind() != StorageTaskKind::ArchiveQuery
            || submission.total_items() != 1
            || submission.idempotency_key().is_none()
            || submission.approval().is_some()
            || submission.remote_invocation().is_some()
            || capture.selection.family() != StorageBackupHistorySection::CollectionHistory
            || query.point() != capture.selection.point()
            || !matches!(submission.metadata().map(|m| m.details()), Some(TaskMetadataDetails::ArchiveQuery {
                target: Some(TaskExplicitTarget::Collection { collection_id }),
                output: TaskOutputMetadata::NotProduced,
            }) if *collection_id == query.collection())
            || submission
                .receipt_binding()
                .is_some_and(|binding| binding.lookup().identity().principal() != capture.principal)
        {
            return Err(invalid(
                "Archive task requires one keyed collection query with matching source and discovery identities",
            ));
        }
        Ok(Self {
            submission,
            capture: capture.for_retained_read(),
            collection: query.collection(),
            retrieval: None,
        })
    }

    /// Complete adapters verify the original review owner before resolving the key or
    /// creating a task. A retry under a new execution must obtain its own review.
    pub fn into_parts(
        self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<
        (
            StorageTaskCreateRequest,
            HistoryArchiveCaptureRequest,
            Option<HistoryArchiveRetrievalPlan>,
        ),
        StorageError,
    > {
        if self
            .capture
            .reviewed_source
            .as_ref()
            .is_some_and(|(_, source)| source.execution != permit.binding())
        {
            return Err(StorageError::unavailable(
                "Historical task review belongs to another archive execution",
            ));
        }
        Ok((self.submission, self.capture, self.retrieval))
    }
}

/// A storage transaction releases dispatch grants only for newly reserved physical versions.
#[derive(Debug)]
pub struct HistoryArchiveTaskOutcome {
    task: crate::StorageTaskSubmissionOutcome,
    dispatch: Vec<HistoryArchiveRetrievalAttempt>,
}

impl HistoryArchiveTaskOutcome {
    pub fn from_committed(
        task: crate::StorageTaskSubmissionOutcome,
        dispatch: Vec<HistoryArchiveRetrievalAttempt>,
    ) -> Self {
        Self { task, dispatch }
    }
    pub fn into_parts(
        self,
    ) -> (
        crate::StorageTaskSubmissionOutcome,
        Vec<HistoryArchiveRetrievalAttempt>,
    ) {
        (self.task, self.dispatch)
    }
}

impl crate::StorageTaskSubmissionOutcome {
    /// Only a newly created task can enroll blocks under this original producer.
    pub fn new_archive_capture(&self) -> Result<Option<Uuid>, StorageError> {
        let identity = match self {
            Self::CreatedReady(task) => task
                .identity()
                .ok_or_else(|| invalid("Admitted archive task lacks a stable identity"))?,
            Self::PendingProtection(ticket) => ticket.receipt().task(),
            Self::DuplicatePendingProtection(_)
            | Self::DuplicateAvailable(_)
            | Self::DuplicateDetailsExpired(_)
            | Self::ExpiryProtectionRequired(_)
            | Self::LegacyUnverifiable(_) => return Ok(None),
        };
        Ok(Some(Uuid::from_bytes(*identity.as_bytes())))
    }
}

impl HistoryArchiveCapture {
    pub const fn task_id(&self) -> Option<TaskId> {
        self.task_id
    }

    /// Bind the storage observation to the same execution and optional logical task.
    /// Only a reviewed task admission carries a collection authorized for later replay.
    pub fn capture_for_execution(
        mut request: HistoryArchiveCaptureRequest,
        catalog: &HistoryArchiveCatalog,
        permit: &HistoryArchiveExecutionPermit,
        input: HistoryArchiveInput,
        now: DateTime<Utc>,
        task: Option<(TaskId, &StorageIdentityEvidence)>,
    ) -> Result<Self, StorageError> {
        let collection = request.reviewed_source.as_ref().map(|(id, _)| *id);
        let movement = request.movement.take();
        let group = request.read_group;
        if group.is_some() && (task.is_some() || movement.is_some() || collection.is_some()) {
            return Err(StorageError::conflict(
                "Grouped archive reads require independent collection captures",
            ));
        }
        if let Some(review) = &movement
            && (review.execution != permit.binding()
                || review.reviewed_at.is_none_or(|at| at > now)
                || task.is_some()
                || collection.is_some()
                || request.retained_read)
        {
            return Err(StorageError::conflict(
                "Archive movement belongs to another worker or operation",
            ));
        }
        let mut capture = Self::observe(request, catalog, permit.application(), input, now)?;
        if let Some(group) = group {
            capture.read_budget_root = Some(group.existing_root.unwrap_or(capture.id));
            capture.execution = Some(permit.binding());
            if !capture.can_read_retained(now) {
                return Err(StorageError::unavailable(
                    "Archive read group requires a readable retained frame",
                ));
            }
            capture.validate()?;
        } else {
            capture = capture.bind_execution(permit)?;
        }
        if let Some(review) = movement {
            review.movement.validate_capture(&capture)?;
            capture.movement = Some(review.movement);
            capture.validate()?;
        }
        match task {
            Some((id, evidence)) => capture.bind_task(id, evidence, collection),
            None => Ok(capture),
        }
    }

    pub const fn receipt_scope(&self) -> Option<HistoryArchiveReceiptScope> {
        self.receipt_scope
    }

    /// Bind to the logical owner and collection actually recorded by the task
    /// writer. Integer IDs or a source selected before admission are insufficient.
    fn bind_task(
        mut self,
        task_id: TaskId,
        evidence: &StorageIdentityEvidence,
        reviewed_collection: Option<CollectionId>,
    ) -> Result<Self, StorageError> {
        let identity = self.task_identity(evidence)?;
        if self
            .task_id
            .is_some_and(|id| id != task_id || self.id != identity)
        {
            return Err(StorageError::conflict(
                "Archive capture cannot change tasks",
            ));
        }
        self.task_id = Some(task_id);
        self.id = identity;
        let scope = reviewed_collection
            .map(|collection| HistoryArchiveReceiptScope::from_capture(&self, collection))
            .transpose()?;
        if self.receipt_scope.is_some() && self.receipt_scope != scope {
            return Err(invalid(
                "Archive task cannot replace its reviewed receipt scope",
            ));
        }
        self.receipt_scope = scope;
        Ok(self)
    }
    /// Match the retained row's subject, owner and collection after runtime replacement.
    pub fn matches_task(&self, id: TaskId, evidence: &StorageIdentityEvidence) -> bool {
        self.task_id == Some(id)
            && self
                .task_identity(evidence)
                .is_ok_and(|identity| identity == self.id)
    }
    fn task_identity(&self, evidence: &StorageIdentityEvidence) -> Result<Uuid, StorageError> {
        evidence
            .archive_task_identity(self.principal, self.selection.resource())
            .map(|identity| Uuid::from_bytes(*identity.as_bytes()))
    }
}

impl StorageIdentityEvidence {
    /// Recover the stable task only if its submitter and collection match the source.
    pub fn archive_task_identity(
        &self,
        principal: PrincipalIdentity,
        resource: ResourceIdentity,
    ) -> Result<TaskIdentity, StorageError> {
        let Some(crate::StorageIdentitySubject::Task {
            identity: IdentityReference::Known { identity },
        }) = self.subject()
        else {
            return Err(StorageError::conflict(
                "Archive task has no stable identity",
            ));
        };
        if self.principal_reference("/submitted_by") != Some(principal)
            || self.resource_reference(
                "/discovery_metadata/data/target/collection_id",
                StorageIdentityResourceKind::Collection,
            ) != Some(resource)
        {
            return Err(StorageError::conflict(
                "Archive task source or submitting principal changed before admission",
            ));
        }
        Ok(identity)
    }
}
