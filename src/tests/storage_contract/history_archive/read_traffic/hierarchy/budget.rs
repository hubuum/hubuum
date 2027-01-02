//! Sequential planning model only. Per-pin storage reservations stay intact.
use hubuum_artifacts::ArtifactLimits;
use hubuum_budget::ByteLimit;
use hubuum_storage_core::{HISTORY_ARCHIVE_READ_ATTEMPT_BYTES, HISTORY_ARCHIVE_READ_BYTES};
use serde_json::{Value, json};

const TASK_BYTES: usize = HISTORY_ARCHIVE_READ_BYTES as usize;

fn manifest_bytes() -> usize {
    ArtifactLimits::format_ceiling().manifest_bytes() as usize
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct BudgetLimited;

/// Only one operation may use the shared input allowance at a time.
pub(super) struct ReadBudget {
    limit: ByteLimit,
    charged: usize,
    peak: usize,
    stopped: bool,
}

impl Default for ReadBudget {
    fn default() -> Self {
        Self::new(ByteLimit::new(TASK_BYTES))
    }
}

impl ReadBudget {
    pub(super) fn new(limit: ByteLimit) -> Self {
        assert!(limit.bytes() <= TASK_BYTES);
        Self {
            limit,
            charged: 0,
            peak: 0,
            stopped: false,
        }
    }

    pub(super) fn manifest(&mut self) -> Result<Reservation<'_>, BudgetLimited> {
        self.start(manifest_bytes())
    }

    pub(super) fn attempt(&mut self) -> Result<Reservation<'_>, BudgetLimited> {
        self.start(HISTORY_ARCHIVE_READ_ATTEMPT_BYTES)
    }

    fn start(&mut self, ceiling: usize) -> Result<Reservation<'_>, BudgetLimited> {
        if self.stopped {
            return Err(BudgetLimited);
        }
        // Debit before the first await. Cancellation, a rejected preflight or
        // any early return leaves the group stopped, even for a smaller request.
        self.stopped = true;
        self.charged = self
            .charged
            .checked_add(ceiling)
            .filter(|&total| total <= self.limit.bytes())
            .ok_or(BudgetLimited)?;
        self.peak = self.peak.max(self.charged);
        Ok(Reservation {
            group: self,
            ceiling,
        })
    }

    pub(super) fn charged(&self) -> usize {
        self.charged
    }

    pub(super) fn report(&self) -> Value {
        assert!(!self.stopped);
        json!({
            "model":"sequential_precharge", "limit_bytes":self.limit.bytes(),
            "peak_reserved_bytes":self.peak, "settled_bytes":self.charged,
            "manifest_ceiling_bytes":manifest_bytes(),
            "attempt_ceiling_bytes":HISTORY_ARCHIVE_READ_ATTEMPT_BYTES
        })
    }
}

#[must_use]
pub(super) struct Reservation<'a> {
    group: &'a mut ReadBudget,
    ceiling: usize,
}

impl Reservation<'_> {
    /// Return only the unspent part of this operation's precharge.
    pub(super) fn settle(self, bytes: usize) -> Result<(), BudgetLimited> {
        let unspent = self.ceiling.checked_sub(bytes).ok_or(BudgetLimited)?;
        self.group.charged -= unspent;
        self.group.stopped = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::exact(manifest_bytes(), true)]
    #[case::one_short(manifest_bytes() - 1, false)]
    fn discovery_requires_the_entire_manifest_envelope(#[case] limit: usize, #[case] fits: bool) {
        let mut group = ReadBudget::new(ByteLimit::new(limit));
        assert_eq!(group.manifest().is_ok(), fits);
    }

    #[test]
    fn abandoned_attempt_keeps_the_precharge_and_stops_the_group() {
        let mut group = ReadBudget::default();
        group.manifest().unwrap().settle(165).unwrap();
        {
            let _pending = group.attempt().unwrap();
        }
        assert!(group.manifest().is_err());
        assert_eq!(group.charged(), 165 + HISTORY_ARCHIVE_READ_ATTEMPT_BYTES);
    }

    #[test]
    fn invalid_settlement_does_not_release_capacity() {
        let mut group = ReadBudget::default();
        assert_eq!(
            group.manifest().unwrap().settle(usize::MAX),
            Err(BudgetLimited)
        );
        assert!(group.attempt().is_err());
        assert_eq!(group.charged(), manifest_bytes());
    }
}
