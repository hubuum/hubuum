//! Fixed recovery metadata for one captured closed version. This is not an
//! admission, ownership, authorization, or physical completion capability.
use super::*;
use crate::artifacts::{ArtifactIdentity, ArtifactPublicationReceipt, VerifiedArtifact};
use std::fmt;

/// Reserve this upper bound before issuing segment work. One captured row is
/// at most 4 MiB; the claimed segment also bounds its header and index. The
/// application producer must enforce this physical ceiling, not just record it.
pub const HISTORY_ARCHIVE_PUBLICATION_BYTES: u64 = 16 * 1024 * 1024;
pub const HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES: usize = 256 * 1024;

/// Persisted immutable recovery coordinates, without payload, names or tokens.
/// The adapter must compare these with the original retained capture under the
/// actual execution permit before it commits a claim and returns usable work.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "PublicationInput")]
pub struct HistoryArchivePublicationManifest {
    capture: Uuid,
    principal: PrincipalIdentity,
    selection: HistoryArchiveSelection,
    generation: HistoryArchiveCatalogGeneration,
    captured_at: DateTime<Utc>,
    available_until: DateTime<Utc>,
    execution: HistoryArchiveExecutionBinding,
    identity: StorageRecordIdentity,
    valid_from: DateTime<Utc>,
    valid_to: DateTime<Utc>,
    source_bytes: u64,
    source_digest: [u8; 32],
    authorization_digest: [u8; 32],
    location: ArtifactIdentity,
    #[serde(skip_serializing_if = "Option::is_none")]
    movement: Option<super::movement::HistoryArchiveMovement>,
    #[serde(skip_serializing_if = "Option::is_none")]
    live_publication_commitment: Option<[u8; 32]>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicationInput {
    capture: Uuid,
    principal: PrincipalIdentity,
    selection: HistoryArchiveSelection,
    generation: HistoryArchiveCatalogGeneration,
    captured_at: DateTime<Utc>,
    available_until: DateTime<Utc>,
    execution: HistoryArchiveExecutionBinding,
    identity: StorageRecordIdentity,
    valid_from: DateTime<Utc>,
    valid_to: DateTime<Utc>,
    source_bytes: u64,
    source_digest: [u8; 32],
    authorization_digest: [u8; 32],
    location: ArtifactIdentity,
    movement: Option<super::movement::HistoryArchiveMovement>,
    live_publication_commitment: Option<[u8; 32]>,
}
impl TryFrom<PublicationInput> for HistoryArchivePublicationManifest {
    type Error = StorageError;
    fn try_from(raw: PublicationInput) -> Result<Self, Self::Error> {
        let value = Self {
            capture: raw.capture,
            principal: raw.principal,
            selection: raw.selection,
            generation: raw.generation,
            captured_at: raw.captured_at,
            available_until: raw.available_until,
            execution: raw.execution,
            identity: raw.identity,
            valid_from: raw.valid_from,
            valid_to: raw.valid_to,
            source_bytes: raw.source_bytes,
            source_digest: raw.source_digest,
            authorization_digest: raw.authorization_digest,
            location: raw.location,
            movement: raw.movement,
            live_publication_commitment: raw.live_publication_commitment,
        };
        value.validate()?;
        Ok(value)
    }
}
impl fmt::Debug for HistoryArchivePublicationManifest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HistoryArchivePublicationManifest")
            .field("capture", &self.capture)
            .field("identity", &self.identity)
            .field("generation", &self.generation)
            .field("source_bytes", &self.source_bytes)
            .finish_non_exhaustive()
    }
}
impl HistoryArchivePublicationManifest {
    pub fn from_capture(
        capture: &HistoryArchiveCapture,
        permit: &HistoryArchiveExecutionPermit,
        location: ArtifactIdentity,
        now: DateTime<Utc>,
    ) -> Result<Self, StorageError> {
        capture.validate_execution(permit)?;
        if now < capture.captured_at
            || capture.coverage(now) != HistoryArchiveCoverageState::Complete
            || permit
                .execution_deadline()
                .is_some_and(|deadline| now >= deadline)
        {
            return Err(StorageError::unavailable(
                "Archive publication capture is unavailable",
            ));
        }
        Self::from_bound_capture(capture, permit.binding(), location)
    }

    fn from_bound_capture(
        capture: &HistoryArchiveCapture,
        execution: HistoryArchiveExecutionBinding,
        location: ArtifactIdentity,
    ) -> Result<Self, StorageError> {
        let row = capture.hot().ok_or_else(|| {
            StorageError::unavailable("Archive publication requires a retained primary version")
        })?;
        let valid_to = row.valid_to().ok_or_else(|| {
            StorageError::unavailable("Archive publication requires a closed version")
        })?;
        let facts = capture.authorization().ok_or_else(|| {
            StorageError::unavailable("Archive publication lacks original authorization facts")
        })?;
        let bytes = history_archive_encoded_bytes(row, HISTORY_ARCHIVE_ROW_BYTES)?;
        let value = Self {
            capture: capture.id,
            principal: capture.principal,
            selection: capture.selection.clone(),
            generation: capture.generation,
            captured_at: capture.captured_at,
            available_until: capture.available_until,
            execution,
            identity: row.identity(),
            valid_from: row.valid_from(),
            valid_to,
            source_bytes: bytes.len() as u64,
            source_digest: Sha256::digest(bytes).into(),
            authorization_digest: Sha256::digest(history_archive_encoded_bytes(
                facts,
                HISTORY_ARCHIVE_CAPTURE_BYTES,
            )?)
            .into(),
            location,
            movement: capture.movement.clone(),
            live_publication_commitment: None,
        };
        value.validate()?;
        Ok(value)
    }
    pub fn with_live_publication_commitment(
        mut self,
        commitment: [u8; 32],
    ) -> Result<Self, StorageError> {
        self.live_publication_commitment = Some(commitment);
        self.validate()?;
        Ok(self)
    }

    pub(super) fn publication_response(
        &self,
        publication: &ArtifactPublicationReceipt,
    ) -> Result<[u8; 32], StorageError> {
        publication
            .completion_response(self.live_publication_commitment)
            .ok_or_else(|| {
                StorageError::conflict(
                    "Filesystem publication response differs from the original claim",
                )
            })
    }

    fn validate(&self) -> Result<(), StorageError> {
        if let Some(movement) = &self.movement {
            movement.validate_source(
                &self.selection,
                self.identity,
                self.valid_to,
                self.captured_at,
                self.available_until,
                &self.execution,
            )?;
            if movement.assignment().location() != &self.location
                || movement.assignment().principal() != self.principal
            {
                return Err(invalid(
                    "Archive movement differs from its assigned artifact attempt or initiator",
                ));
            }
        }
        if self.capture.is_nil()
            || self.selection.family() != StorageBackupHistorySection::CollectionHistory
            || self.selection.resource() != self.identity.resource()
            || self.valid_from >= self.valid_to
            || self.available_until <= self.captured_at
            || self.available_until > self.captured_at + Duration::hours(48)
            || self
                .execution
                .deadline
                .is_some_and(|deadline| deadline <= self.captured_at)
            || self.live_publication_commitment == Some([0; 32])
            || self.source_bytes == 0
            || self.source_bytes > HISTORY_ARCHIVE_ROW_BYTES as u64
            || self.source_digest == [0; 32]
            || self.authorization_digest == [0; 32]
            || !self.execution.is_well_formed()
        {
            return Err(invalid("Invalid archive publication manifest"));
        }
        let matches = match self.selection.point() {
            HistoryArchivePoint::Exact { version } => *version == self.identity.version(),
            HistoryArchivePoint::AsOf { at } => self.valid_from <= *at && *at < self.valid_to,
        };
        if !matches {
            return Err(invalid(
                "Publication selection differs from original interval",
            ));
        }
        history_archive_encoded_size(self, HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES)?;
        Ok(())
    }
    /// Reconstruct only from the original retained capture. No current name,
    /// integer lookup, renewed deadline, or replacement permit can repair it.
    pub fn validate_capture(
        &self,
        capture: &HistoryArchiveCapture,
        permit: &HistoryArchiveExecutionPermit,
        now: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let mut expected = Self::from_capture(capture, permit, self.location.clone(), now)?;
        expected.live_publication_commitment = self.live_publication_commitment;
        if self != &expected {
            return Err(StorageError::unavailable(
                "Archive publication differs from original capture",
            ));
        }
        Ok(())
    }
    pub fn validate_execution(
        &self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        self.validate()?;
        if self.execution != permit.binding() {
            return Err(StorageError::unavailable(
                "Publication belongs to a different original producer",
            ));
        }
        Ok(())
    }
    pub(super) fn validate_retained_capture(
        &self,
        capture: &HistoryArchiveCapture,
    ) -> Result<(), StorageError> {
        let execution = capture
            .execution
            .clone()
            .ok_or_else(|| StorageError::unavailable("Original capture execution is missing"))?;
        let mut expected = Self::from_bound_capture(capture, execution, self.location.clone())?;
        expected.live_publication_commitment = self.live_publication_commitment;
        if self != &expected {
            return Err(StorageError::unavailable(
                "Retained capture differs from the claimed publication",
            ));
        }
        Ok(())
    }
    pub(super) fn execution_matches_fence(&self, fence: ApplicationFence) -> bool {
        self.execution.valid_for(fence)
    }
    fn matches_authorization(
        &self,
        facts: &HistoryArchiveAuthorization,
    ) -> Result<bool, StorageError> {
        let digest: [u8; 32] = Sha256::digest(history_archive_encoded_bytes(facts, 4096)?).into();
        Ok(facts.identity() == self.identity && digest == self.authorization_digest)
    }

    pub(super) fn verify_source(
        &self,
        row: &HistoryArchiveRow,
        facts: &HistoryArchiveAuthorization,
    ) -> Result<(), StorageError> {
        let bytes = history_archive_encoded_bytes(row, HISTORY_ARCHIVE_ROW_BYTES)?;
        if row.identity() != self.identity
            || row.valid_from() != self.valid_from
            || row.valid_to() != Some(self.valid_to)
            || bytes.len() as u64 != self.source_bytes
            || <[u8; 32]>::from(Sha256::digest(bytes)) != self.source_digest
            || !self.matches_authorization(facts)?
        {
            return Err(StorageError::conflict(
                "Archive retirement differs from its original source",
            ));
        }
        Ok(())
    }

    pub(super) fn source_receipt(
        &self,
        generation: HistoryArchiveCatalogGeneration,
        digest: [u8; 32],
    ) -> HistoryArchiveSourceReceipt {
        HistoryArchiveSourceReceipt {
            original_image: Some(self.original_history().incarnation()),
            read_image: None,
            migration: None,
            publication: self.publication_id(),
            identity: self.identity,
            valid_from: self.valid_from,
            valid_to: self.valid_to,
            generation,
            location: ArtifactReference::from_catalog(self.location.clone(), digest),
            authorization_digest: self.authorization_digest,
        }
    }

    pub fn movement_task(&self) -> Option<(TaskId, TaskIdentity, &HistoryWarmArchiveTask)> {
        self.movement.as_ref().map(|movement| {
            let (id, run) = movement.owner();
            (id, run, movement.assignment())
        })
    }

    /// The governing movement rule recorded by a leased lifecycle capture.
    pub fn movement_policy(&self) -> Option<&crate::HistoryPolicyReference> {
        self.movement
            .as_ref()
            .map(|movement| movement.assignment().sample().policy())
    }

    /// Earlier handoffs lacking the task's storage deadline can prove publication,
    /// but cannot authorize more execution after restoring a pristine queue row.
    pub fn movement_resume_cutoff(&self) -> DateTime<Utc> {
        self.execution_deadline().min(
            self.movement
                .as_ref()
                .and_then(|movement| movement.task_deadline)
                .unwrap_or(self.captured_at),
        )
    }

    pub const fn publication_id(&self) -> Uuid {
        self.execution.parent
    }
    pub const fn producer_id(&self) -> Uuid {
        self.execution.child
    }
    pub const fn original_history(&self) -> crate::HistoryReviewFence {
        self.execution.history
    }
    pub const fn publication_generation(&self) -> crate::HistoryPublicationGeneration {
        self.execution.generation
    }
    pub const fn principal(&self) -> PrincipalIdentity {
        self.principal
    }
    pub const fn capture(&self) -> Uuid {
        self.capture
    }
    pub const fn location(&self) -> &ArtifactIdentity {
        &self.location
    }
    pub const fn identity(&self) -> StorageRecordIdentity {
        self.identity
    }
    pub const fn generation(&self) -> HistoryArchiveCatalogGeneration {
        self.generation
    }
    pub const fn available_until(&self) -> DateTime<Utc> {
        self.available_until
    }
    /// Fixed execution cutoff from the admitted scope, capped by the original
    /// capture's availability. Neither reload nor recovery may recompute it.
    pub fn execution_deadline(&self) -> DateTime<Utc> {
        self.execution
            .deadline
            .unwrap_or(self.available_until)
            .min(self.available_until)
    }
    pub const fn source_bytes(&self) -> u64 {
        self.source_bytes
    }
    /// Opaque pre-I/O request binding. This is not an expected encoded artifact
    /// manifest digest and does not replace independent artifact verification.
    pub fn request_commitment(&self) -> Result<[u8; 32], StorageError> {
        Ok(Sha256::digest(history_archive_encoded_bytes(
            self,
            HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES,
        )?)
        .into())
    }
    /// Canonical retained metadata plus a fixed ledger-row allowance. This is
    /// logical accounting, not a measurement of allocator/RSS overhead.
    pub fn retained_manifest_bytes(&self) -> Result<usize, StorageError> {
        Ok(history_archive_encoded_size(self, HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES)? + 128)
    }
    pub const fn reserved_artifact_bytes(&self) -> u64 {
        HISTORY_ARCHIVE_PUBLICATION_BYTES
    }
}

/// Affine evidence that the adapter committed this fixed publication claim.
/// Drop does not release its reservation. This is not provider ownership,
/// publication/cleanup completion, authorization, or a transport receipt.
pub struct HistoryArchivePublicationClaim {
    request: super::HistoryArchivePublicationRequest,
    permit: HistoryArchiveExecutionPermit,
}
impl fmt::Debug for HistoryArchivePublicationClaim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HistoryArchivePublicationClaim")
            .field("manifest", self.request.manifest())
            .finish_non_exhaustive()
    }
}
impl HistoryArchivePublicationClaim {
    /// Trusted complete-adapter boundary, invoked only after commit. A future
    /// physical producer must additionally establish exclusive provider ownership.
    pub fn from_committed(
        request: super::HistoryArchivePublicationRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Self, StorageError> {
        request.manifest().validate_execution(permit)?;
        Ok(Self {
            request,
            permit: permit.clone(),
        })
    }
    pub const fn manifest(&self) -> &HistoryArchivePublicationManifest {
        self.request.manifest()
    }
    /// Bind independently checked output to this exact attempted object and its
    /// original reservation. The producer must verify through its owned session.
    pub fn verified_checkpoint(
        &self,
        verified: &VerifiedArtifact,
    ) -> Result<HistoryArchiveVerifiedCheckpoint<'_>, StorageError> {
        let artifact = verified.manifest();
        let limits = self.request.intent().limits();
        if artifact.identity() != self.manifest().location()
            || artifact.block_bytes() != limits.block_bytes()
            || artifact.byte_size() == 0
            || artifact.byte_size() > limits.artifact_bytes()
            || artifact.block_count() > limits.blocks()
            || artifact.encoded_len() > limits.manifest_bytes() as usize
        {
            return Err(StorageError::conflict(
                "Verified archive differs from its claimed location or limits",
            ));
        }
        Ok(HistoryArchiveVerifiedCheckpoint {
            claim: self,
            manifest_digest: artifact.manifest_digest(),
        })
    }
    pub const fn request(&self) -> &super::HistoryArchivePublicationRequest {
        &self.request
    }
    pub const fn permit(&self) -> &HistoryArchiveExecutionPermit {
        &self.permit
    }
}

/// Intended output of the original claimed producer. Recording this value
/// preserves evidence for recovery and grants no authority to expose bytes.
pub struct HistoryArchiveVerifiedCheckpoint<'a> {
    claim: &'a HistoryArchivePublicationClaim,
    manifest_digest: [u8; 32],
}

impl HistoryArchiveVerifiedCheckpoint<'_> {
    pub const fn claim(&self) -> &HistoryArchivePublicationClaim {
        self.claim
    }

    pub const fn manifest_digest(&self) -> &[u8; 32] {
        &self.manifest_digest
    }
}

/// A published provider reference verified against the fixed output and original capture.
/// Construct this after the provider has published the owned attempt and its reader has
/// reopened the same reference. Only the storage transaction can install the descriptor.
pub struct HistoryArchiveCatalogHandoff<'a> {
    checkpoint: HistoryArchiveVerifiedCheckpoint<'a>,
    descriptor: HistoryArchiveDescriptor,
}

impl<'a> HistoryArchiveCatalogHandoff<'a> {
    pub fn from_published(
        claim: &'a HistoryArchivePublicationClaim,
        capture: &HistoryArchiveCapture,
        verified: &VerifiedArtifact,
        reference: &ArtifactReference,
        format_version: u16,
        now: DateTime<Utc>,
    ) -> Result<Self, StorageError> {
        claim
            .manifest()
            .validate_capture(capture, claim.permit(), now)?;
        let checkpoint = claim.verified_checkpoint(verified)?;
        if capture.archive().is_some() || reference != &verified.reference() {
            return Err(StorageError::conflict(
                "Archive handoff differs from the original attempt",
            ));
        }
        let row = capture
            .hot()
            .ok_or_else(|| StorageError::unavailable("Original archive row is missing"))?;
        let descriptor =
            HistoryArchiveDescriptor::new(row, Vec::new(), format_version, reference.clone())?;
        Ok(Self {
            checkpoint,
            descriptor,
        })
    }

    pub const fn checkpoint(&self) -> &HistoryArchiveVerifiedCheckpoint<'a> {
        &self.checkpoint
    }

    pub const fn descriptor(&self) -> &HistoryArchiveDescriptor {
        &self.descriptor
    }

    /// Bind the joined producer and the provider's positive release evidence to this handoff.
    pub fn after_drained(
        self,
        drained: HistoryArchiveExecutionSettlement,
        publication: &ArtifactPublicationReceipt,
    ) -> Result<HistoryArchiveLiveHandoff, StorageError> {
        let claim = self.checkpoint.claim();
        if drained.producer().context() != claim.permit().producer()
            || publication.encoded_intent() != claim.request().intent().encoded()
            || publication.reference() != self.descriptor.location()
        {
            return Err(StorageError::conflict(
                "Archive completion differs from the original producer or published copy",
            ));
        }
        let provider_response = claim.manifest().publication_response(publication)?;
        Ok(HistoryArchiveLiveHandoff {
            provider_response,
            request: claim.request().clone(),
            permit: claim.permit().clone(),
            descriptor: self.descriptor,
        })
    }

    /// A retry returns the current catalog while the original member remains unambiguous.
    pub fn catalog_after(
        &self,
        current: &HistoryArchiveCatalog,
        recorded: Option<HistoryArchiveCatalogGeneration>,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        let manifest = self.checkpoint.claim().manifest();
        if let Some(generation) = recorded {
            verify_committed_member(manifest, &self.descriptor, current, generation)?;
            return Ok(current.clone());
        }
        if current.resource() != manifest.identity().resource()
            || current.member_in_interval(
                self.descriptor.identity(),
                self.descriptor.valid_from(),
                Some(self.descriptor.valid_to()),
            ) != (None, false)
        {
            return Err(StorageError::conflict(
                "Claimed archive version has a conflicting resource, location or validity interval",
            ));
        }
        current.publish(manifest.generation(), vec![self.descriptor.clone()])
    }
}

/// The original producer has joined and its filesystem driver verified the terminal publication.
pub struct HistoryArchiveLiveHandoff {
    provider_response: [u8; 32],
    request: HistoryArchivePublicationRequest,
    permit: HistoryArchiveExecutionPermit,
    descriptor: HistoryArchiveDescriptor,
}

impl HistoryArchiveLiveHandoff {
    /// Supply only to the original live settlement transaction.
    pub const fn provider_response(&self) -> &[u8; 32] {
        &self.provider_response
    }

    pub const fn request(&self) -> &HistoryArchivePublicationRequest {
        &self.request
    }

    pub const fn permit(&self) -> &HistoryArchiveExecutionPermit {
        &self.permit
    }

    pub const fn descriptor(&self) -> &HistoryArchiveDescriptor {
        &self.descriptor
    }

    pub fn verify_catalog(
        &self,
        catalog: &HistoryArchiveCatalog,
        recorded: HistoryArchiveCatalogGeneration,
    ) -> Result<(), StorageError> {
        verify_committed_member(self.request.manifest(), &self.descriptor, catalog, recorded)
    }
}

fn verify_committed_member(
    manifest: &HistoryArchivePublicationManifest,
    descriptor: &HistoryArchiveDescriptor,
    catalog: &HistoryArchiveCatalog,
    recorded: HistoryArchiveCatalogGeneration,
) -> Result<(), StorageError> {
    if catalog.resource() == manifest.identity().resource()
        && catalog.generation().value() >= recorded.value()
        && manifest.generation().value().checked_add(1) == Some(recorded.value())
        && catalog.member_in_interval(
            descriptor.identity(),
            descriptor.valid_from(),
            Some(descriptor.valid_to()),
        ) == (Some(descriptor), false)
    {
        Ok(())
    } else {
        Err(StorageError::conflict(
            "Archive handoff receipt differs from the current catalog",
        ))
    }
}
