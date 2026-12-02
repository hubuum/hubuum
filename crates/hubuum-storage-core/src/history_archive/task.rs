use super::*;
use crate::{
    StorageCapturedIdentity, StorageIdentityResourceKind, StorageTaskCreateRequest,
    StorageTaskKind, TaskExplicitTarget, TaskMetadataDetails, TaskOutputMetadata,
};
use hubuum_domain::IdentityReference;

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
    pub const fn collection(&self) -> CollectionId {
        self.collection_id
    }
    pub const fn point(&self) -> &HistoryArchivePoint {
        &self.point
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
        let query: HistoryArchiveTaskQuery =
            serde_json::from_value(submission.request_payload().clone())
                .map_err(|_| invalid("Invalid archive task query"))?;
        if submission.kind() != StorageTaskKind::ArchiveQuery
            || submission.total_items() != 1
            || submission.idempotency_key().is_none()
            || submission.request_hash().is_none()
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

    pub fn into_parts(self) -> (StorageTaskCreateRequest, HistoryArchiveCaptureRequest) {
        (self.submission, self.capture)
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
