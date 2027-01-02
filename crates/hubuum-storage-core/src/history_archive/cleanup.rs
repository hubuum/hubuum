//! Offline reconciliation of a single interrupted publication.
use super::*;
use crate::{
    HistoryExpiryOrigin, HistoryPolicyReference, HistoryPublicationGeneration, HistoryReviewFence,
    RuntimeIsolationDomain,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryArchiveCleanupRequest {
    publication: Uuid,
    fence: ApplicationFence,
    isolation: RuntimeIsolationDomain,
}
impl HistoryArchiveCleanupRequest {
    pub fn new(
        publication: Uuid,
        fence: ApplicationFence,
        isolation: RuntimeIsolationDomain,
    ) -> Result<Self, StorageError> {
        if publication.is_nil() {
            return Err(invalid("A publication ID is required for cleanup"));
        }
        Ok(Self {
            publication,
            fence,
            isolation,
        })
    }
    pub const fn publication(&self) -> Uuid {
        self.publication
    }
    pub const fn fence(&self) -> ApplicationFence {
        self.fence
    }
    pub const fn isolation(&self) -> &RuntimeIsolationDomain {
        &self.isolation
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct HistoryArchiveRecoveryAttempt {
    request: HistoryArchiveCleanupRequest,
    manifest: HistoryArchivePublicationManifest,
    encoded_intent: Vec<u8>,
    ownership: [Uuid; 2],
    verified_manifest_digest: Option<[u8; 32]>,
}
impl HistoryArchiveRecoveryAttempt {
    /// Complete adapter boundary. The transaction must check process isolation,
    /// quarantined application, native parent/child ownership and capture pin.
    pub fn from_retained(
        request: &HistoryArchiveCleanupRequest,
        manifest: HistoryArchivePublicationManifest,
        capture: &HistoryArchiveCapture,
        encoded_intent: Vec<u8>,
        ownership: [Uuid; 2],
        verified_manifest_digest: Option<[u8; 32]>,
    ) -> Result<Self, StorageError> {
        if request.publication != manifest.publication_id()
            || request.fence.incarnation() == manifest.original_history().incarnation()
            || !manifest.execution_matches_fence(capture.fence)
            || ownership.iter().any(Uuid::is_nil)
            || encoded_intent.is_empty()
            || encoded_intent.len() + manifest.retained_manifest_bytes()?
                > HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES + 128
        {
            return Err(StorageError::unavailable(
                "Unresolved original archive claim or recovery fence",
            ));
        }
        manifest.validate_retained_capture(capture)?;
        Ok(Self {
            request: request.clone(),
            manifest,
            encoded_intent,
            ownership,
            verified_manifest_digest,
        })
    }
    pub(crate) fn matches_ownership(&self, tokens: [Uuid; 2]) -> bool {
        self.ownership == tokens
    }
    pub fn request(&self) -> &HistoryArchiveCleanupRequest {
        &self.request
    }
    pub fn manifest(&self) -> &HistoryArchivePublicationManifest {
        &self.manifest
    }
    /// Expected output retained before physical promotion. The provider phase
    /// and the catalog must be checked independently during reconciliation.
    pub fn verified_reference(&self) -> Option<ArtifactReference> {
        self.verified_manifest_digest
            .map(|digest| ArtifactReference::from_catalog(self.manifest.location().clone(), digest))
    }
    pub fn encoded_intent(&self) -> &[u8] {
        &self.encoded_intent
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct HistoryArchiveCleanupClaim(HistoryArchiveRecoveryAttempt);

impl HistoryArchiveCleanupClaim {
    pub fn from_retained(
        request: &HistoryArchiveCleanupRequest,
        manifest: HistoryArchivePublicationManifest,
        capture: &HistoryArchiveCapture,
        encoded_intent: Vec<u8>,
        ownership: [Uuid; 2],
        verified_manifest_digest: Option<[u8; 32]>,
        copies: &HistoryArchiveCopyHistory,
    ) -> Result<Self, StorageError> {
        if copies.target() != manifest.identity() || copies.fence() != request.fence() {
            return Err(StorageError::conflict(
                "Archive copy observation differs from the original target or recovery fence",
            ));
        }
        if copies
            .locations()
            .iter()
            .any(|copy| copy.identity() == manifest.location())
        {
            return Err(StorageError::conflict(
                "A retained archive location still names the claimed filesystem attempt",
            ));
        }
        Ok(Self(HistoryArchiveRecoveryAttempt::from_retained(
            request,
            manifest,
            capture,
            encoded_intent,
            ownership,
            verified_manifest_digest,
        )?))
    }

    pub fn request(&self) -> &HistoryArchiveCleanupRequest {
        self.0.request()
    }
    pub fn manifest(&self) -> &HistoryArchivePublicationManifest {
        self.0.manifest()
    }
    pub fn verified_reference(&self) -> Option<ArtifactReference> {
        self.0.verified_reference()
    }
    pub fn encoded_intent(&self) -> &[u8] {
        self.0.encoded_intent()
    }
    pub fn after_cleanup(
        self,
        evidence: &crate::artifacts::ArtifactCleanupReceipt,
    ) -> Result<HistoryArchiveCleanupSettlement, StorageError> {
        if evidence.encoded_intent() != self.encoded_intent() {
            return Err(StorageError::conflict(
                "Physical cleanup receipt differs from the retained intent",
            ));
        }
        Ok(HistoryArchiveCleanupSettlement(self))
    }
}

/// The exact obligation and recovery fence covered by physical cleanup.
pub struct HistoryArchiveCleanupSettlement(HistoryArchiveCleanupClaim);
impl HistoryArchiveCleanupSettlement {
    pub(crate) fn attempt(&self) -> &HistoryArchiveRecoveryAttempt {
        &self.0.0
    }

    pub fn claim(&self) -> &HistoryArchiveCleanupClaim {
        &self.0
    }
}

/// Offline observation of the handoff for this publication ID. Only the original
/// isolated deployment may confirm a previously reconciled ID.
pub enum HistoryArchiveHandoffStatus {
    Unrecorded,
    Published(Box<HistoryArchiveRetainedHandoff>),
    Reconciled,
}

/// The original transaction's receipt and the matching member of the current catalog.
#[derive(Clone, Eq, PartialEq)]
pub struct HistoryArchiveRetainedHandoff {
    attempt: HistoryArchiveRecoveryAttempt,
    committed_generation: HistoryArchiveCatalogGeneration,
    observed_generation: HistoryArchiveCatalogGeneration,
    descriptor: HistoryArchiveDescriptor,
}

impl HistoryArchiveRetainedHandoff {
    pub fn from_catalog(
        attempt: HistoryArchiveRecoveryAttempt,
        capture: &HistoryArchiveCapture,
        committed_generation: HistoryArchiveCatalogGeneration,
        catalog: &HistoryArchiveCatalog,
    ) -> Result<Self, StorageError> {
        let conflict = || {
            StorageError::conflict("Committed archive handoff differs from the retained catalog")
        };
        let manifest = attempt.manifest();
        manifest.validate_retained_capture(capture)?;
        let reference = attempt.verified_reference().ok_or_else(conflict)?;
        if manifest.generation().value().checked_add(1) != Some(committed_generation.value())
            || catalog.generation().value() < committed_generation.value()
            || catalog.resource() != manifest.identity().resource()
        {
            return Err(conflict());
        }
        let row = capture.hot().ok_or_else(conflict)?;
        let (Some(descriptor), false) =
            catalog.member_in_interval(row.identity(), row.valid_from(), row.valid_to())
        else {
            return Err(conflict());
        };
        let expected =
            HistoryArchiveDescriptor::new(row, Vec::new(), descriptor.format_version(), reference)?;
        if descriptor != &expected {
            return Err(conflict());
        }
        Ok(Self {
            attempt,
            committed_generation,
            observed_generation: catalog.generation(),
            descriptor: expected,
        })
    }

    pub fn attempt(&self) -> &HistoryArchiveRecoveryAttempt {
        &self.attempt
    }
    pub fn reference(&self) -> &ArtifactReference {
        self.descriptor.location()
    }
    pub const fn committed_generation(&self) -> HistoryArchiveCatalogGeneration {
        self.committed_generation
    }
    pub fn after_readback(
        self,
        evidence: &crate::artifacts::ArtifactPublicationReceipt,
        format_version: u16,
        frame: &HistoryArchiveFrame<'_>,
    ) -> Result<HistoryArchiveHandoffSettlement, StorageError> {
        if self.attempt.encoded_intent() != evidence.encoded_intent()
            || self.reference() != evidence.reference()
            || self.descriptor.format_version() != format_version
            || !self.descriptor.matches_frame(frame)?
        {
            return Err(StorageError::conflict(
                "Published filesystem evidence differs from the recorded handoff",
            ));
        }
        Ok(HistoryArchiveHandoffSettlement(self))
    }
}

pub struct HistoryArchiveHandoffSettlement(HistoryArchiveRetainedHandoff);
impl HistoryArchiveHandoffSettlement {
    pub fn handoff(&self) -> &HistoryArchiveRetainedHandoff {
        &self.0
    }
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum HandoffOrigin {
    Recovery(ApplicationFence),
    LiveProducer(Uuid),
}

/// Durable handoff evidence after release of the original producer and capture pin.
#[derive(Clone, Serialize, Deserialize)]
#[serde(from = "StoredHandoff")]
pub struct HistoryArchiveHandoffRecord {
    #[serde(flatten)]
    publication: HistoryArchiveSettledPublication,
    isolation: RuntimeIsolationDomain,
}

// The persisted object has one flat origin discriminator. Decode it in one
// pass so unknown fields remain errors for both the full and worker projections.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredHandoff {
    manifest: HistoryArchivePublicationManifest,
    intent_digest: [u8; 32],
    verified_digest: [u8; 32],
    generation: HistoryArchiveCatalogGeneration,
    #[serde(flatten)]
    origin: HandoffOrigin,
    isolation: RuntimeIsolationDomain,
    reconciled_at: DateTime<Utc>,
}

impl From<StoredHandoff> for HistoryArchiveHandoffRecord {
    fn from(stored: StoredHandoff) -> Self {
        Self {
            isolation: stored.isolation,
            publication: HistoryArchiveSettledPublication {
                manifest: stored.manifest,
                intent_digest: stored.intent_digest,
                verified_digest: stored.verified_digest,
                generation: stored.generation,
                origin: stored.origin,
                reconciled_at: stored.reconciled_at,
            },
        }
    }
}

/// Immutable publication evidence accessible to its assigned retirement worker.
/// The offline isolation identity remains in the recovery record.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryArchiveSettledPublication {
    manifest: HistoryArchivePublicationManifest,
    intent_digest: [u8; 32],
    verified_digest: [u8; 32],
    generation: HistoryArchiveCatalogGeneration,
    #[serde(flatten)]
    origin: HandoffOrigin,
    reconciled_at: DateTime<Utc>,
}

/// Protected attribution for one settled publication, safe for an operator's exact-version report.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct HistoryArchiveHandoffAudit {
    publication: Uuid,
    catalog_generation: HistoryArchiveCatalogGeneration,
    history_fence: HistoryReviewFence,
    publication_generation: HistoryPublicationGeneration,
    settled_at: DateTime<Utc>,
    settled_by: HandoffSettlementPath,
    destination_still_catalogued: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    movement: Option<MovementAttribution>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
struct MovementAttribution {
    task_identity: TaskIdentity,
    trigger: &'static str,
    initiator: PrincipalIdentity,
    policy: HistoryPolicyReference,
}

impl MovementAttribution {
    fn from_assignment(task_identity: TaskIdentity, assignment: &HistoryWarmArchiveTask) -> Self {
        Self {
            task_identity,
            trigger: match assignment.origin() {
                HistoryExpiryOrigin::Manual { .. } => "manual",
                HistoryExpiryOrigin::Scheduled { .. } => "scheduled",
            },
            initiator: assignment.principal(),
            policy: assignment.sample().policy().clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum HandoffSettlementPath {
    LiveProducer,
    Recovery,
}

impl HistoryArchiveSettledPublication {
    pub(super) const fn settled_at(&self) -> DateTime<Utc> {
        self.reconciled_at
    }

    pub const fn manifest(&self) -> &HistoryArchivePublicationManifest {
        &self.manifest
    }

    fn settlement_path(&self) -> Option<HandoffSettlementPath> {
        match self.origin {
            HandoffOrigin::Recovery(fence)
                if fence.incarnation() != self.manifest.original_history().incarnation() =>
            {
                Some(HandoffSettlementPath::Recovery)
            }
            HandoffOrigin::LiveProducer(id) if id == self.manifest.producer_id() => {
                Some(HandoffSettlementPath::LiveProducer)
            }
            _ => None,
        }
    }

    fn coherent(&self) -> bool {
        self.manifest.generation().value().checked_add(1) == Some(self.generation.value())
            && self.intent_digest != [0; 32]
            && self.verified_digest != [0; 32]
    }

    pub fn source_receipt(&self) -> Result<HistoryArchiveSourceReceipt, StorageError> {
        if !self.coherent() || self.settlement_path().is_none() {
            return Err(StorageError::conflict(
                "Archive source requires a settled handoff",
            ));
        }
        Ok(self
            .manifest
            .source_receipt(self.generation, self.verified_digest))
    }

    /// Coordinates for read-only verification after the original capture and claim are released.
    pub fn retained_artifact(&self) -> Result<(ArtifactReference, [u8; 32]), StorageError> {
        Ok((self.source_receipt()?.location, self.intent_digest))
    }

    pub(super) fn source_after_readback(
        &self,
        evidence: &crate::artifacts::ArtifactPublicationReceipt,
    ) -> Result<HistoryArchiveSourceReceipt, StorageError> {
        let receipt = self.source_receipt()?;
        if receipt.location != *evidence.reference()
            || self.intent_digest != <[u8; 32]>::from(Sha256::digest(evidence.encoded_intent()))
        {
            return Err(StorageError::conflict(
                "Retirement requires readback of the original published archive",
            ));
        }
        if self.manifest.movement_task().is_some() {
            self.manifest.publication_response(evidence)?;
        }
        Ok(receipt)
    }

    pub(super) fn audit(
        &self,
        target: StorageRecordIdentity,
        current: Option<&ArtifactReference>,
    ) -> Result<HistoryArchiveHandoffAudit, StorageError> {
        let settled_by = self
            .settlement_path()
            .filter(|_| self.coherent() && self.manifest.identity() == target)
            .ok_or_else(|| {
                StorageError::conflict("Invalid archive handoff evidence for selected version")
            })?;
        Ok(HistoryArchiveHandoffAudit {
            publication: self.manifest.publication_id(),
            catalog_generation: self.generation,
            history_fence: self.manifest.original_history(),
            publication_generation: self.manifest.publication_generation(),
            settled_at: self.reconciled_at,
            settled_by,
            movement: self
                .manifest
                .movement_task()
                .map(|(_, run, assignment)| MovementAttribution::from_assignment(run, assignment)),
            destination_still_catalogued: current.is_some_and(|reference| {
                reference.identity() == self.manifest.location()
                    && reference.manifest_digest() == &self.verified_digest
            }),
        })
    }
}

impl HistoryArchiveHandoffRecord {
    pub const fn publication(&self) -> &HistoryArchiveSettledPublication {
        &self.publication
    }

    pub const fn manifest(&self) -> &HistoryArchivePublicationManifest {
        self.publication.manifest()
    }

    pub fn retained_artifact(&self) -> Result<(ArtifactReference, [u8; 32]), StorageError> {
        self.publication.retained_artifact()
    }

    pub fn source_receipt(&self) -> Result<HistoryArchiveSourceReceipt, StorageError> {
        self.publication.source_receipt()
    }

    pub(super) fn audit(
        &self,
        target: StorageRecordIdentity,
        current: Option<&ArtifactReference>,
    ) -> Result<HistoryArchiveHandoffAudit, StorageError> {
        self.publication.audit(target, current)
    }

    pub fn from_settlement(
        settlement: &HistoryArchiveHandoffSettlement,
        now: DateTime<Utc>,
    ) -> Self {
        let handoff = settlement.handoff();
        let attempt = handoff.attempt();
        Self {
            publication: HistoryArchiveSettledPublication {
                manifest: attempt.manifest().clone(),
                intent_digest: Sha256::digest(attempt.encoded_intent()).into(),
                verified_digest: *handoff.reference().manifest_digest(),
                generation: handoff.committed_generation(),
                origin: HandoffOrigin::Recovery(attempt.request().fence()),
                reconciled_at: now,
            },
            isolation: attempt.request().isolation().clone(),
        }
    }

    pub fn from_live(
        completion: &HistoryArchiveLiveHandoff,
        generation: HistoryArchiveCatalogGeneration,
        isolation: RuntimeIsolationDomain,
        now: DateTime<Utc>,
    ) -> Self {
        let request = completion.request();
        Self {
            publication: HistoryArchiveSettledPublication {
                manifest: request.manifest().clone(),
                intent_digest: *request.intent().digest(),
                verified_digest: *completion.descriptor().location().manifest_digest(),
                generation,
                origin: HandoffOrigin::LiveProducer(completion.permit().producer().id()),
                reconciled_at: now,
            },
            isolation,
        }
    }

    pub fn confirm_live(&self, completion: &HistoryArchiveLiveHandoff) -> Result<(), StorageError> {
        let request = completion.request();
        if !matches!(self.publication.origin, HandoffOrigin::LiveProducer(id) if id == completion.permit().producer().id())
            || self.publication.manifest != *request.manifest()
            || self.publication.intent_digest != *request.intent().digest()
            || self.publication.verified_digest
                != *completion.descriptor().location().manifest_digest()
            || self
                .publication
                .manifest
                .generation()
                .value()
                .checked_add(1)
                != Some(self.publication.generation.value())
        {
            return Err(StorageError::conflict(
                "Completed handoff differs from the original producer",
            ));
        }
        Ok(())
    }

    /// A retry under the same offline isolation may read the original completion
    /// after a recovery-fence rotation. It issues no new physical work.
    pub fn confirm(&self, request: &HistoryArchiveCleanupRequest) -> Result<(), StorageError> {
        let original = self.publication.manifest.original_history().incarnation();
        if self.publication.settlement_path().is_none()
            || !self.publication.coherent()
            || self.publication.manifest.publication_id() != request.publication()
            || request.fence().incarnation() == original
            || !self.isolation.same_lock(request.isolation())
        {
            return Err(StorageError::conflict(
                "Reconciled archive handoff belongs to a different publication or isolation domain",
            ));
        }
        Ok(())
    }
}
