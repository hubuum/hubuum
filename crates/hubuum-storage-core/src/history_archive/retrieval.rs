use std::{collections::BTreeSet, fmt};

mod resume;
pub use resume::*;
mod poll;
pub use poll::{HistoryArchiveRetrievalObservation, HistoryArchiveRetrievalPoll};

use chrono::{DateTime, Utc};
use hubuum_domain::PrincipalIdentity;
use uuid::Uuid;

use super::{HistoryArchiveCapture, HistoryArchiveCoverageState, HistoryArchiveExecutionPermit};
use crate::StorageError;
use crate::artifacts::{ArtifactError, ArtifactManifest, ArtifactReference, ArtifactResult};

/// Compute the content commitment once, and derive every admitted ordinal and
/// byte charge from that same manifest. Admission compares it with the capture.
pub struct HistoryArchiveRetrievalSource {
    manifest: ArtifactManifest,
    reference: ArtifactReference,
}

impl HistoryArchiveRetrievalSource {
    pub fn new(manifest: ArtifactManifest) -> Self {
        let reference = ArtifactReference::from_catalog(
            manifest.identity().clone(),
            manifest.manifest_digest(),
        );
        Self {
            manifest,
            reference,
        }
    }
    pub fn manifest(&self) -> &ArtifactManifest {
        &self.manifest
    }
    pub fn reference(&self) -> &ArtifactReference {
        &self.reference
    }
    pub fn block(
        &self,
        ordinal: u32,
        physical: [u8; 32],
        ticket: Vec<u8>,
    ) -> Result<HistoryArchiveRetrievalBlock, StorageError> {
        let bytes = self.manifest.block_length(ordinal).ok_or_else(|| {
            StorageError::invalid_input("Archive retrieval ordinal is outside the manifest")
        })?;
        if physical == [0; 32] || ticket.is_empty() {
            return Err(StorageError::invalid_input(
                "Invalid archive retrieval block",
            ));
        }
        if ticket.len() > HistoryArchiveRetrievalBlock::MAX_TICKET_BYTES {
            return Err(StorageError::input_too_large(
                "Archive retrieval ticket exceeds the byte limit",
            ));
        }
        Ok(HistoryArchiveRetrievalBlock {
            reference: self.reference.clone(),
            ordinal,
            physical,
            bytes,
            ticket,
        })
    }
}

/// One private, version-specific provider ticket and its physical byte charge.
/// The provider adapter supplies these fields together from the published manifest.
#[derive(Clone, Eq, PartialEq)]
pub struct HistoryArchiveRetrievalBlock {
    reference: ArtifactReference,
    ordinal: u32,
    physical: [u8; 32],
    bytes: u32,
    ticket: Vec<u8>,
}

impl fmt::Debug for HistoryArchiveRetrievalBlock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HistoryArchiveRetrievalBlock")
            .field("ordinal", &self.ordinal)
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl HistoryArchiveRetrievalBlock {
    pub const MAX_TICKET_BYTES: usize = 8192;
    pub const fn reference(&self) -> &ArtifactReference {
        &self.reference
    }
    pub const fn ordinal(&self) -> u32 {
        self.ordinal
    }
    pub const fn physical_identity(&self) -> &[u8; 32] {
        &self.physical
    }
    pub const fn byte_size(&self) -> u32 {
        self.bytes
    }
    pub fn ticket(&self) -> &[u8] {
        &self.ticket
    }
}

/// Consumer admission must still match the original live capture when committed.
#[derive(Clone, Debug)]
pub struct HistoryArchiveRetrievalRequest {
    capture: Uuid,
    principal: PrincipalIdentity,
    block: HistoryArchiveRetrievalBlock,
}

impl HistoryArchiveRetrievalRequest {
    pub fn for_capture(
        capture: &HistoryArchiveCapture,
        block: HistoryArchiveRetrievalBlock,
    ) -> Result<Self, StorageError> {
        if !capture
            .archive()
            .is_some_and(|descriptor| descriptor.location() == block.reference())
        {
            return Err(StorageError::conflict(
                "Retrieval block differs from the captured archive",
            ));
        }
        Ok(Self {
            capture: capture.id(),
            principal: capture.principal(),
            block,
        })
    }
    pub fn validate_capture(
        &self,
        capture: &HistoryArchiveCapture,
        permit: &HistoryArchiveExecutionPermit,
        now: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        capture.validate_execution(permit)?;
        if self.capture != capture.id()
            || self.principal != capture.principal()
            || permit
                .execution_deadline()
                .is_some_and(|deadline| now >= deadline)
            || !capture
                .archive()
                .is_some_and(|descriptor| descriptor.location() == self.block.reference())
            || capture.coverage(now) != HistoryArchiveCoverageState::Complete
        {
            return Err(StorageError::unavailable(
                "Archive retrieval capture unavailable",
            ));
        }
        Ok(())
    }
    pub const fn capture(&self) -> Uuid {
        self.capture
    }
    pub const fn principal(&self) -> PrincipalIdentity {
        self.principal
    }
    pub const fn block(&self) -> &HistoryArchiveRetrievalBlock {
        &self.block
    }
}

/// Only the transaction that first commits a physical intent may dispatch it.
/// A retry receives the existing identity for reconciliation, including after
/// a committed admission whose reply never reached the worker.
#[derive(Debug, Eq, PartialEq)]
pub enum HistoryArchiveRetrievalAdmission {
    New(HistoryArchiveRetrievalAttempt),
    Joined(Uuid),
}

#[derive(Debug, Eq, PartialEq)]
pub struct HistoryArchiveRetrievalAttempt {
    id: Uuid,
    block: HistoryArchiveRetrievalBlock,
}

impl HistoryArchiveRetrievalAdmission {
    /// Trusted storage-adapter boundary. Return only after the transaction commits.
    pub fn from_committed(
        id: Uuid,
        block: &HistoryArchiveRetrievalBlock,
        created: bool,
    ) -> Result<Self, StorageError> {
        if id.is_nil() {
            return Err(StorageError::unavailable(
                "Missing archive retrieval intent identity",
            ));
        }
        if created {
            Ok(Self::New(HistoryArchiveRetrievalAttempt {
                id,
                block: block.clone(),
            }))
        } else {
            Ok(Self::Joined(id))
        }
    }
    pub fn id(&self) -> Uuid {
        match self {
            Self::New(attempt) => attempt.id,
            Self::Joined(id) => *id,
        }
    }
}

impl HistoryArchiveRetrievalAttempt {
    pub const fn block(&self) -> &HistoryArchiveRetrievalBlock {
        &self.block
    }
    pub const fn id(&self) -> Uuid {
        self.id
    }
    pub const fn physical_identity(&self) -> &[u8; 32] {
        self.block.physical_identity()
    }
    /// Compare the complete admitted publication, ordinal, physical version,
    /// byte charge and private ticket before issuing a provider request.
    pub fn matches(&self, block: &HistoryArchiveRetrievalBlock) -> bool {
        self.block == *block
    }
}

/// Positive acknowledgement from the provider adapter after the original
/// dispatch grant is consumed. An ambiguous reply cannot produce a receipt.
#[derive(Debug)]
pub struct HistoryArchiveDispatchReceipt {
    attempt: HistoryArchiveRetrievalAttempt,
    observed: HistoryArchiveRetrievalObservation,
}

impl HistoryArchiveRetrievalAttempt {
    pub fn confirm_dispatch(
        self,
        observed: HistoryArchiveRetrievalObservation,
    ) -> Result<HistoryArchiveDispatchReceipt, StorageError> {
        use HistoryArchiveRetrievalObservation::*;
        match observed {
            Archived | Restoring | Direct | Temporary { .. } => Ok(HistoryArchiveDispatchReceipt {
                attempt: self,
                observed,
            }),
            Missing | Corrupt | Unavailable => Err(StorageError::invalid_input(
                "Provider dispatch lacks a verified observation of the original version",
            )),
        }
    }
}

impl HistoryArchiveDispatchReceipt {
    pub const fn id(&self) -> Uuid {
        self.attempt.id()
    }
    pub const fn block(&self) -> &HistoryArchiveRetrievalBlock {
        self.attempt.block()
    }
    pub const fn observed(&self) -> HistoryArchiveRetrievalObservation {
        self.observed
    }
}

/// All physical bindings of one immutable publication, in manifest order.
/// Admission either subscribes the new task to every block or rolls back.
#[derive(Debug)]
pub struct HistoryArchiveRetrievalPlan {
    blocks: Vec<HistoryArchiveRetrievalBlock>,
}

impl HistoryArchiveRetrievalPlan {
    pub fn from_manifest(
        source: &HistoryArchiveRetrievalSource,
        mut bind: impl FnMut(u32) -> ArtifactResult<HistoryArchiveRetrievalBlock>,
    ) -> ArtifactResult<Self> {
        let count = source.manifest().block_count();
        // A complete request must fit the shared physical-attempt ledger.
        if !(1..=1024).contains(&count) {
            return Err(ArtifactError::Limit(
                "Archive retrieval exceeds the block reservation limit".into(),
            ));
        }
        let mut blocks = Vec::with_capacity(count as usize);
        let mut identities = BTreeSet::new();
        for ordinal in 0..count {
            let block = bind(ordinal)?;
            if block.reference() != source.reference()
                || block.ordinal() != ordinal
                || !identities.insert(*block.physical_identity())
            {
                return Err(ArtifactError::Corrupt(
                    "Archive retrieval binding differs from its manifest".into(),
                ));
            }
            blocks.push(block);
        }
        Ok(Self { blocks })
    }

    pub fn into_requests(
        self,
        capture: &HistoryArchiveCapture,
        permit: &HistoryArchiveExecutionPermit,
        now: DateTime<Utc>,
    ) -> Result<Vec<HistoryArchiveRetrievalRequest>, StorageError> {
        if capture.task_id().is_none() {
            return Err(StorageError::conflict(
                "Retrieval plan requires an admitted archive task",
            ));
        }
        self.blocks
            .into_iter()
            .map(|block| {
                let request = HistoryArchiveRetrievalRequest::for_capture(capture, block)?;
                request.validate_capture(capture, permit, now)?;
                Ok(request)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::artifacts::{ArtifactIdentity, ArtifactLimits, DestinationId, ManifestBuilder};
    use rstest::rstest;

    fn two_blocks() -> HistoryArchiveRetrievalSource {
        let limits = ArtifactLimits::builder()
            .block_bytes(4)
            .artifact_bytes(8)
            .blocks(2)
            .build()
            .unwrap();
        let mut builder =
            ManifestBuilder::new(ArtifactIdentity::new(DestinationId::generate()), limits);
        builder.push(b"abcd").unwrap();
        builder.push(b"e").unwrap();
        HistoryArchiveRetrievalSource::new(builder.finish().unwrap())
    }

    #[rstest]
    #[case::full(0, 4)]
    #[case::short_final(1, 1)]
    fn reservations_charge_the_actual_manifest_length(#[case] ordinal: u32, #[case] bytes: u32) {
        assert_eq!(
            two_blocks()
                .block(ordinal, [1; 32], vec![1])
                .unwrap()
                .byte_size(),
            bytes
        );
    }

    #[rstest]
    #[case::after_last(2,[1;32],1)]
    #[case::missing_identity(0,[0;32],1)]
    #[case::missing_ticket(0,[1;32],0)]
    #[case::too_large(0,[1;32],8193)]
    fn invalid_reservations_fail_before_admission(
        #[case] ordinal: u32,
        #[case] physical: [u8; 32],
        #[case] size: usize,
    ) {
        assert!(
            two_blocks()
                .block(ordinal, physical, vec![1; size])
                .is_err()
        );
    }
}
