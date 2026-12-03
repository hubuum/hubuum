use std::fmt;

use chrono::{DateTime, Duration, Utc};
use uuid::Uuid;

use super::{HistoryArchiveRetrievalBlock, StorageError};
use crate::artifacts::{ArtifactLimits, ArtifactReference};

/// Physical metadata from a provider read. A readable observation alone cannot
/// authorize or publish a result for any consumer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryArchiveRetrievalObservation {
    Archived,
    Restoring,
    Direct,
    Temporary { until: DateTime<Utc> },
    Missing,
    Corrupt,
    Unavailable,
}

impl HistoryArchiveRetrievalObservation {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Archived => "archived",
            Self::Restoring => "restoring",
            Self::Direct => "direct",
            Self::Temporary { .. } => "temporary",
            Self::Missing => "missing",
            Self::Corrupt => "corrupt",
            Self::Unavailable => "unavailable",
        }
    }

    pub const fn readable_until(self) -> Option<DateTime<Utc>> {
        match self {
            Self::Temporary { until } => Some(until),
            _ => None,
        }
    }

    pub fn next_poll(self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self {
            Self::Missing | Self::Corrupt | Self::Direct => None,
            Self::Temporary { until } if until > now => Some(until),
            _ => Some(now + HistoryArchiveRetrievalPoll::RECHECK_INTERVAL),
        }
    }
}

/// A single observation lease. Reopening the private ticket never grants
/// permission to send another restore or to release data to a principal.
pub struct HistoryArchiveRetrievalPoll {
    attempt: Uuid,
    nonce: Uuid,
    block: HistoryArchiveRetrievalBlock,
}

impl fmt::Debug for HistoryArchiveRetrievalPoll {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HistoryArchiveRetrievalPoll")
            .field("attempt", &self.attempt)
            .field("block", &self.block)
            .finish_non_exhaustive()
    }
}

impl HistoryArchiveRetrievalPoll {
    pub const LEASE_SECONDS: i64 = 120;
    pub const MAX_POLLS: i32 = 672;
    pub const RECHECK_INTERVAL: Duration = Duration::minutes(15);

    /// Adapter boundary for the committed lease and immutable stored binding.
    /// The retained block can only be compared with a reopened publication.
    pub fn from_storage(
        attempt: Uuid,
        nonce: Uuid,
        reference: ArtifactReference,
        ordinal: u32,
        physical: [u8; 32],
        bytes: u32,
        ticket: Vec<u8>,
    ) -> Result<Self, StorageError> {
        let limits = ArtifactLimits::format_ceiling();
        if attempt.is_nil()
            || nonce.is_nil()
            || ordinal >= limits.blocks()
            || !(1..=limits.block_bytes()).contains(&bytes)
            || physical == [0; 32]
            || ticket.is_empty()
            || ticket.len() > HistoryArchiveRetrievalBlock::MAX_TICKET_BYTES
        {
            return Err(StorageError::unavailable(
                "Invalid retained archive retrieval poll",
            ));
        }
        Ok(Self {
            attempt,
            nonce,
            block: HistoryArchiveRetrievalBlock {
                reference,
                ordinal,
                physical,
                bytes,
                ticket,
            },
        })
    }

    pub const fn attempt(&self) -> Uuid {
        self.attempt
    }
    pub const fn lease_token(&self) -> Uuid {
        self.nonce
    }
    pub fn reference(&self) -> &ArtifactReference {
        self.block.reference()
    }
    pub fn ticket(&self) -> &[u8] {
        self.block.ticket()
    }
    pub fn ordinal(&self) -> u32 {
        self.block.ordinal()
    }
    pub fn byte_size(&self) -> u32 {
        self.block.byte_size()
    }
    pub fn physical_identity(&self) -> &[u8; 32] {
        self.block.physical_identity()
    }
    pub fn matches(&self, block: &HistoryArchiveRetrievalBlock) -> bool {
        self.block == *block
    }
}
