use chrono::{DateTime, Utc};
use hubuum_domain::{CollectionId, PrincipalIdentity, TaskId};
use uuid::Uuid;

use super::{
    HistoryArchiveCapture, HistoryArchiveExecutionPermit, HistoryArchiveRetrievalObservation,
    StorageError,
};

/// A new login can inspect an attached request. An actual read must first
/// debit the same capture-wide budget used by the original reader.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryArchiveRetrievalAccess {
    Inspect,
    /// An authorized worker may enter preparation under the original task lease.
    PrepareTask,
    ReserveRead,
    /// Detach this consumer and retain its cancellation until capture reclamation.
    Withdraw,
}

pub const HISTORY_ARCHIVE_READ_ATTEMPT_BYTES: usize = 16 * 1024 * 1024;

/// Aggregate only the original consumer's attached blocks. A readable block
/// still requires an integrity-checked segment read before a row exists.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryArchiveRetrievalState {
    Readable {
        until: Option<DateTime<Utc>>,
    },
    /// A task can prepare the pinned source without a provider subscription.
    Preparing,
    Waiting,
    Unavailable,
    TemporaryCopyExpired,
    Missing,
    Corrupt,
    SourceExpired,
    /// The owner withdrew its subscription to every shared block.
    Withdrawn,
}

impl HistoryArchiveRetrievalState {
    pub fn from_observation(
        observation: Option<HistoryArchiveRetrievalObservation>,
        exhausted: bool,
        now: DateTime<Utc>,
    ) -> Self {
        use HistoryArchiveRetrievalObservation as Observation;
        match observation {
            Some(Observation::Corrupt) => Self::Corrupt,
            Some(Observation::Missing) => Self::Missing,
            Some(Observation::Temporary { until }) if until <= now => Self::TemporaryCopyExpired,
            Some(Observation::Temporary { until }) => Self::Readable { until: Some(until) },
            Some(Observation::Direct) => Self::Readable { until: None },
            // A transport failure schedules another observation within the original budget.
            _ if exhausted => Self::Unavailable,
            _ => Self::Waiting,
        }
    }

    pub fn combine(self, other: Self) -> Self {
        use HistoryArchiveRetrievalState::*;
        match (self, other) {
            (Withdrawn, _) | (_, Withdrawn) => Withdrawn,
            (SourceExpired, _) | (_, SourceExpired) => SourceExpired,
            (Corrupt, _) | (_, Corrupt) => Corrupt,
            (Missing, _) | (_, Missing) => Missing,
            (TemporaryCopyExpired, _) | (_, TemporaryCopyExpired) => TemporaryCopyExpired,
            (Unavailable, _) | (_, Unavailable) => Unavailable,
            (Waiting, _) | (_, Waiting) => Waiting,
            (Preparing, _) | (_, Preparing) => Preparing,
            (Readable { until: a }, Readable { until: b }) => Readable {
                until: a.into_iter().chain(b).min(),
            },
        }
    }
}

pub struct HistoryArchiveRetrievalSnapshot {
    collection: CollectionId,
    capture: HistoryArchiveCapture,
    state: HistoryArchiveRetrievalState,
}

impl HistoryArchiveRetrievalSnapshot {
    /// The adapter verified the subscription or its retained withdrawal under a
    /// current registered reader. The original producer binding is immutable.
    pub fn from_subscription(
        capture: HistoryArchiveCapture,
        id: Uuid,
        principal: PrincipalIdentity,
        state: HistoryArchiveRetrievalState,
        permit: &HistoryArchiveExecutionPermit,
        now: DateTime<Utc>,
    ) -> Result<Self, StorageError> {
        if capture.task_id().is_some() || state == HistoryArchiveRetrievalState::Preparing {
            return Err(StorageError::unavailable(
                "Archive task binding is required",
            ));
        }
        let collection = capture
            .authorization()
            .ok_or_else(|| StorageError::unavailable("Archive authorization is unavailable"))?
            .collection();
        Self::validated(capture, id, principal, collection, state, permit, now)
    }

    /// Storage has locked the original visible task and checked its owner, target,
    /// receipt activation and cancellation state alongside its source pin.
    pub fn from_task(
        capture: HistoryArchiveCapture,
        id: Uuid,
        principal: PrincipalIdentity,
        collection: CollectionId,
        state: HistoryArchiveRetrievalState,
        permit: &HistoryArchiveExecutionPermit,
        now: DateTime<Utc>,
    ) -> Result<Self, StorageError> {
        if capture.task_id().is_none()
            || capture
                .authorization()
                .is_some_and(|facts| facts.collection() != collection)
        {
            return Err(StorageError::unavailable("Archive task source changed"));
        }
        Self::validated(capture, id, principal, collection, state, permit, now)
    }

    fn validated(
        capture: HistoryArchiveCapture,
        id: Uuid,
        principal: PrincipalIdentity,
        collection: CollectionId,
        state: HistoryArchiveRetrievalState,
        permit: &HistoryArchiveExecutionPermit,
        now: DateTime<Utc>,
    ) -> Result<Self, StorageError> {
        let subscribed = capture.task_id().is_none()
            || !matches!(
                state,
                HistoryArchiveRetrievalState::Preparing | HistoryArchiveRetrievalState::Withdrawn
            );
        let epoch = permit.producer().parent().epoch();
        if capture.id != id
            || capture.principal != principal
            || capture.fence != permit.application().fence()
            || capture.execution.as_ref().is_none_or(|original| {
                original.history != epoch.history() || original.generation != epoch.generation()
            })
            || permit
                .execution_deadline()
                .is_some_and(|deadline| now >= deadline)
            || (subscribed
                && (capture.archive.is_none()
                    || capture.authorization.is_none()
                    || capture.coverage != super::HistoryArchiveCoverageState::Complete))
        {
            return Err(StorageError::unavailable(
                "Original archive retrieval is unavailable",
            ));
        }
        let state =
            if state != HistoryArchiveRetrievalState::Withdrawn && now >= capture.available_until {
                HistoryArchiveRetrievalState::SourceExpired
            } else {
                state
            };
        Ok(Self {
            capture,
            state,
            collection,
        })
    }
    pub const fn collection(&self) -> CollectionId {
        self.collection
    }

    /// An unobserved direct source still needs a verified read before delivery.
    pub fn preparation_until(&self) -> Option<DateTime<Utc>> {
        if self.state == HistoryArchiveRetrievalState::Preparing {
            Some(self.capture.available_until())
        } else {
            self.readable_until()
        }
    }
    pub const fn capture(&self) -> &HistoryArchiveCapture {
        &self.capture
    }
    pub fn into_capture(self) -> HistoryArchiveCapture {
        self.capture
    }
    /// The latest permitted exposure across all blocks and the original source.
    pub fn readable_until(&self) -> Option<DateTime<Utc>> {
        let HistoryArchiveRetrievalState::Readable { until } = self.state else {
            return None;
        };
        let source = self.capture.available_until();
        Some(until.map_or(source, |copy| copy.min(source)))
    }
    pub const fn state(&self) -> HistoryArchiveRetrievalState {
        self.state
    }

    pub fn validate_task_wait(&self, task: TaskId) -> Result<(), StorageError> {
        if self.capture.task_id() != Some(task)
            || self.state != HistoryArchiveRetrievalState::Waiting
        {
            return Err(StorageError::conflict(
                "Archive task is no longer waiting for the provider",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;
    use rstest::rstest;

    #[rstest]
    #[case::retry_due(false, HistoryArchiveRetrievalState::Waiting)]
    #[case::last_poll_spent(true, HistoryArchiveRetrievalState::Unavailable)]
    fn an_unreachable_provider_waits_for_its_remaining_polls(
        #[case] exhausted: bool,
        #[case] expected: HistoryArchiveRetrievalState,
    ) {
        assert_eq!(
            HistoryArchiveRetrievalState::from_observation(
                Some(HistoryArchiveRetrievalObservation::Unavailable),
                exhausted,
                DateTime::UNIX_EPOCH,
            ),
            expected
        );
    }

    #[rstest]
    #[case::after_one_day(25, true)]
    #[case::last_hour(47, true)]
    #[case::actual_expiry(48, false)]
    fn earliest_temporary_block_bounds_the_whole_read(#[case] hours: i64, #[case] readable: bool) {
        let ready = DateTime::UNIX_EPOCH;
        let now = ready + Duration::hours(hours);
        let first = ready + Duration::hours(48);
        let state = [None, Some(first + Duration::days(1)), Some(first)]
            .into_iter()
            .map(|until| {
                let observation = until
                    .map_or(HistoryArchiveRetrievalObservation::Direct, |until| {
                        HistoryArchiveRetrievalObservation::Temporary { until }
                    });
                HistoryArchiveRetrievalState::from_observation(Some(observation), false, now)
            })
            .reduce(HistoryArchiveRetrievalState::combine)
            .unwrap();
        let expected = if readable {
            HistoryArchiveRetrievalState::Readable { until: Some(first) }
        } else {
            HistoryArchiveRetrievalState::TemporaryCopyExpired
        };
        assert_eq!(state, expected);
    }
}
