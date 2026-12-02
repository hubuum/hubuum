use super::*;
use crate::{
    StorageCapturedIdentity, StorageIdentityResourceKind, StorageTaskCreateRequest,
    StorageTaskKind, TaskExplicitTarget, TaskMetadataDetails, TaskOutputMetadata,
};
use crate::{TaskReceipt, TaskReceiptActivation, TaskReceiptBinding, TaskSubmissionLookup};
use hubuum_domain::{IdentityReference, PrincipalId, TaskIdentity, canonical_json_sha256};
use hubuum_task_core::IdempotencyKey;

/// Original collection and point submitted by the caller. Provider and catalog
/// state are captured by storage, never accepted from the request payload.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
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
    Unavailable,
    ResolveReceipt,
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
    pub fn from_legacy(task: TaskIdentity, matches_digest: bool) -> Self {
        if matches_digest {
            Self::MatchingLegacy(task)
        } else {
            Self::Changed(task)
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
            return Self::ResolveReceipt;
        }
        if receipt.kind() != StorageTaskKind::ArchiveQuery {
            return Self::Unavailable;
        }
        if lookup.can_compare(receipt.fingerprint())
            && !lookup.matches(receipt.kind(), receipt.fingerprint())
        {
            return Self::Changed(receipt.reference().task());
        }
        Self::ResolveReceipt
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
            source: ReviewedArchiveSource {
                authorization,
                execution: permit.binding(),
            },
        })
    }

    pub fn authorization(&self) -> Option<&HistoryArchiveAuthorization> {
        self.source.authorization.as_ref()
    }

    /// Admit only the selection and historical facts checked by the caller.
    pub fn into_admission(
        self,
        submission: StorageTaskCreateRequest,
    ) -> Result<HistoryArchiveTaskAdmission, StorageError> {
        let mut request = self.request;
        request.reviewed_source = Some(self.source);
        HistoryArchiveTaskAdmission::new(submission, request)
    }
}

/// A single keyed submission whose discovery target, payload and source selection agree.
pub struct HistoryArchiveTaskAdmission {
    submission: StorageTaskCreateRequest,
    capture: HistoryArchiveCaptureRequest,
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
        })
    }

    /// Complete adapters verify the original review owner before resolving the key or
    /// creating a task. A retry under a new execution must obtain its own review.
    pub fn into_parts(
        self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(StorageTaskCreateRequest, HistoryArchiveCaptureRequest), StorageError> {
        if self
            .capture
            .reviewed_source
            .as_ref()
            .is_some_and(|source| source.execution != permit.binding())
        {
            return Err(StorageError::unavailable(
                "Historical task review belongs to another archive execution",
            ));
        }
        Ok((self.submission, self.capture))
    }
}

impl HistoryArchiveCapture {
    pub const fn task_id(&self) -> Option<TaskId> {
        self.task_id
    }

    /// Bind to the logical owner and collection actually recorded by the task
    /// writer. Integer IDs or a source selected before admission are insufficient.
    pub fn bind_task(
        mut self,
        task_id: TaskId,
        evidence: &StorageIdentityEvidence,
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
        let refs = evidence.references();
        let Some(crate::StorageIdentitySubject::Task {
            identity: IdentityReference::Known { identity },
        }) = evidence.subject()
        else {
            return Err(StorageError::conflict(
                "Archive task has no stable identity",
            ));
        };
        if !matches!(refs.get("/submitted_by"), Some(StorageCapturedIdentity::Principal { reference: IdentityReference::Known { identity } }) if *identity == self.principal)
            || !matches!(refs.get("/discovery_metadata/data/target/collection_id"), Some(StorageCapturedIdentity::Resource { family: StorageIdentityResourceKind::Collection, reference: IdentityReference::Known { identity } }) if *identity == self.selection.resource())
        {
            return Err(StorageError::conflict(
                "Archive task source or submitting principal changed before admission",
            ));
        }
        Ok(Uuid::from_bytes(*identity.as_bytes()))
    }
}
