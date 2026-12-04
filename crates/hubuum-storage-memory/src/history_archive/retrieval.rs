use super::*;
use chrono::{DateTime, Duration, Utc};

#[derive(Clone)]
struct Attempt {
    id: Uuid,
    fence: ApplicationFence,
    block: HistoryArchiveRetrievalBlock,
    admitted_at: DateTime<Utc>,
    polls: i32,
    lease: Option<PollLease>,
    observed: Option<(DateTime<Utc>, HistoryArchiveRetrievalObservation)>,
}

#[derive(Clone)]
struct PollLease {
    worker: Uuid,
    nonce: Uuid,
    until: DateTime<Utc>,
}

impl Attempt {
    fn due(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        if self.polls >= HistoryArchiveRetrievalPoll::MAX_POLLS
            || self.lease.as_ref().is_some_and(|lease| lease.until > now)
        {
            return None;
        }
        let due = match self.observed {
            None => self.admitted_at,
            Some((recorded, observation)) => observation.next_poll(recorded)?,
        };
        (due <= now).then_some(due)
    }
}

#[derive(Clone, Default)]
pub(super) struct Reservations {
    attempts: BTreeMap<[u8; 32], Attempt>,
    consumers: BTreeMap<(Uuid, u32), (PrincipalIdentity, [u8; 32])>,
    withdrawn: BTreeSet<Uuid>,
    bytes: u64,
}

impl Reservations {
    pub(super) fn inventory(&self) -> Result<HistoryArchiveRetrievalInventory, StorageError> {
        HistoryArchiveRetrievalInventory::from_attempts(
            self.attempts
                .values()
                .map(|attempt| (attempt.block.reference().identity().clone(), attempt.id)),
        )
    }

    pub(super) fn claim(
        &mut self,
        destination: DestinationId,
        permit: &HistoryArchiveExecutionPermit,
        now: DateTime<Utc>,
    ) -> Result<Option<HistoryArchiveRetrievalPoll>, StorageError> {
        if permit
            .execution_deadline()
            .is_some_and(|deadline| deadline <= now)
        {
            return Err(StorageError::unavailable(
                "Archive observation worker expired",
            ));
        }
        let next = self
            .attempts
            .values_mut()
            .filter(|a| {
                a.fence == permit.application().fence()
                    && a.block.reference().identity().destination() == destination
            })
            .filter_map(|a| a.due(now).map(|due| ((due, a.id), a)))
            .min_by_key(|(key, _)| *key);
        let Some((_, attempt)) = next else {
            return Ok(None);
        };
        let nonce = Uuid::new_v4();
        let block = &attempt.block;
        let poll = HistoryArchiveRetrievalPoll::from_storage(
            attempt.id,
            nonce,
            block.reference().clone(),
            block.ordinal(),
            *block.physical_identity(),
            block.byte_size(),
            block.ticket().to_vec(),
        )?;
        attempt.polls += 1;
        attempt.lease = Some(PollLease {
            worker: permit.producer().id(),
            nonce,
            until: now + Duration::seconds(HistoryArchiveRetrievalPoll::LEASE_SECONDS),
        });
        Ok(Some(poll))
    }

    pub(super) fn record(
        &mut self,
        poll: &HistoryArchiveRetrievalPoll,
        observation: HistoryArchiveRetrievalObservation,
        permit: &HistoryArchiveExecutionPermit,
        now: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let attempt = self
            .attempts
            .get_mut(poll.physical_identity())
            .filter(|a| {
                a.id == poll.attempt()
                    && a.fence == permit.application().fence()
                    && poll.matches(&a.block)
                    && permit
                        .execution_deadline()
                        .is_none_or(|deadline| now < deadline)
                    && a.lease.as_ref().is_some_and(|lease| {
                        lease.worker == permit.producer().id()
                            && lease.nonce == poll.lease_token()
                            && now < lease.until
                    })
            })
            .ok_or_else(|| StorageError::conflict("Archive retrieval observation lease changed"))?;
        attempt.observed = Some((now, observation));
        attempt.lease = None;
        Ok(())
    }
    pub(super) fn is_withdrawn(&self, id: Uuid) -> bool {
        self.withdrawn.contains(&id)
    }

    pub(super) fn subscription_state(
        &self,
        capture: &HistoryArchiveCapture,
        fence: ApplicationFence,
        now: DateTime<Utc>,
    ) -> Result<Option<HistoryArchiveRetrievalState>, StorageError> {
        if self.is_withdrawn(capture.id()) {
            return Ok(Some(HistoryArchiveRetrievalState::Withdrawn));
        }
        let slots = self
            .consumers
            .range((capture.id(), 0)..=(capture.id(), u32::MAX));
        let mut slots = slots.peekable();
        if slots.peek().is_none() {
            return Ok(None);
        }
        let mut state = HistoryArchiveRetrievalState::Readable { until: None };
        for ((_, ordinal), (actor, physical)) in slots {
            let attempt = self
                .attempts
                .get(physical)
                .filter(|a| {
                    a.fence == fence
                        && *actor == capture.principal()
                        && a.block.ordinal() == *ordinal
                        && capture
                            .archive()
                            .is_some_and(|d| d.location() == a.block.reference())
                })
                .ok_or_else(|| {
                    StorageError::unavailable("Archive retrieval subscription changed")
                })?;
            let exhausted = attempt.polls >= HistoryArchiveRetrievalPoll::MAX_POLLS
                && attempt
                    .lease
                    .as_ref()
                    .is_none_or(|lease| lease.until <= now);
            state = state.combine(HistoryArchiveRetrievalState::from_observation(
                attempt.observed.map(|(_, observation)| observation),
                exhausted,
                now,
            ));
        }
        Ok(Some(state))
    }

    pub(super) fn withdraw(&mut self, capture: Uuid) {
        if self.withdrawn.insert(capture) {
            self.detach(capture);
        }
    }

    pub(super) fn reclaim(&mut self, capture: Uuid) {
        if !self.withdrawn.remove(&capture) {
            self.detach(capture);
        }
    }

    fn detach(&mut self, capture: Uuid) {
        let slots = (capture, 0)..=(capture, u32::MAX);
        while let Some((&key, _)) = self.consumers.range(slots.clone()).next() {
            self.consumers.remove(&key);
        }
    }

    pub(super) fn reserve(
        &mut self,
        request: &HistoryArchiveRetrievalRequest,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveRetrievalAdmission, StorageError> {
        let block = request.block();
        let physical = *block.physical_identity();
        let key = (request.capture(), block.ordinal());
        let existing = self.attempts.get(&physical);
        let changed = || StorageError::conflict("Archive retrieval admission changed");
        if self.withdrawn.contains(&request.capture()) {
            return Err(changed());
        }
        if existing.is_some_and(|attempt| attempt.fence != fence || &attempt.block != block) {
            return Err(changed());
        }
        if let Some((principal, attached)) = self.consumers.get(&key) {
            if *principal != request.principal() || *attached != physical {
                return Err(changed());
            }
            return Ok(HistoryArchiveRetrievalAdmission::Joined(
                existing.ok_or_else(changed)?.id,
            ));
        }
        if self.consumers.len() >= 65_536
            || (existing.is_none()
                && (self.attempts.len() >= HistoryArchiveRetrievalInventory::MAX_ATTEMPTS
                    || self.bytes + u64::from(block.byte_size()) > 1_073_741_824))
        {
            return Err(StorageError::unavailable(
                "Archive retrieval reservation capacity exhausted",
            ));
        }
        let created = existing.is_none();
        let id = if let Some(attempt) = existing {
            attempt.id
        } else {
            let id = Uuid::new_v4();
            self.attempts.insert(
                physical,
                Attempt {
                    id,
                    fence,
                    block: block.clone(),
                    admitted_at: Utc::now(),
                    polls: 0,
                    lease: None,
                    observed: None,
                },
            );
            self.bytes += u64::from(block.byte_size());
            id
        };
        self.consumers.insert(key, (request.principal(), physical));
        HistoryArchiveRetrievalAdmission::from_committed(id, block, created)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    fn waiting_attempt(now: DateTime<Utc>) -> Attempt {
        use hubuum_storage_core::HistoryArchiveRetrievalSource;
        use hubuum_storage_core::artifacts::{
            ArtifactIdentity, ArtifactLimits, DestinationId, ManifestBuilder,
        };
        let mut builder = ManifestBuilder::new(
            ArtifactIdentity::new(DestinationId::generate()),
            ArtifactLimits::default(),
        );
        builder.push(b"original").unwrap();
        let source = HistoryArchiveRetrievalSource::new(builder.finish().unwrap());
        Attempt {
            id: Uuid::new_v4(),
            fence: ApplicationFence::new(Uuid::new_v4(), 0).unwrap(),
            block: source.block(0, [1; 32], vec![1]).unwrap(),
            admitted_at: now,
            polls: 0,
            lease: None,
            observed: None,
        }
    }

    #[rstest]
    #[case::lease_held(119, 1, false)]
    #[case::lease_expired(120, 1, true)]
    #[case::exhausted_even_after_crash(121, HistoryArchiveRetrievalPoll::MAX_POLLS, false)]
    fn abandoned_worker_can_be_replaced_only_within_the_poll_budget(
        #[case] elapsed: i64,
        #[case] polls: i32,
        #[case] due: bool,
    ) {
        let now = DateTime::UNIX_EPOCH;
        let mut attempt = waiting_attempt(now);
        attempt.polls = polls;
        attempt.lease = Some(PollLease {
            worker: Uuid::new_v4(),
            nonce: Uuid::new_v4(),
            until: now + Duration::seconds(HistoryArchiveRetrievalPoll::LEASE_SECONDS),
        });
        assert_eq!(attempt.due(now + Duration::seconds(elapsed)).is_some(), due);
    }

    #[rstest]
    #[case::after_one_day(86_401, false)]
    #[case::last_second(172_799, false)]
    #[case::at_expiry(172_800, true)]
    fn temporary_copy_is_due_for_observation_at_the_actual_provider_deadline(
        #[case] elapsed: i64,
        #[case] due: bool,
    ) {
        let now = DateTime::UNIX_EPOCH;
        let mut attempt = waiting_attempt(now);
        attempt.observed = Some((
            now,
            HistoryArchiveRetrievalObservation::Temporary {
                until: now + Duration::hours(48),
            },
        ));
        assert_eq!(attempt.due(now + Duration::seconds(elapsed)).is_some(), due);
    }

    #[rstest]
    #[case::withdrawn_first(true)]
    #[case::expired_first(false)]
    fn reclaim_releases_only_the_departing_captures_slots(#[case] withdraw_first: bool) {
        let mut reservations = Reservations::default();
        let departing = Uuid::new_v4();
        let survivor = Uuid::new_v4();
        let principal = PrincipalIdentity::generate();
        let attempt = [5; 32];
        for (capture, ordinal) in [(departing, 0), (departing, 9), (survivor, 9)] {
            reservations
                .consumers
                .insert((capture, ordinal), (principal, attempt));
        }
        if withdraw_first {
            reservations.withdraw(departing);
            assert_eq!(reservations.consumers.len(), 1);
            assert!(reservations.withdrawn.contains(&departing));
        }
        reservations.reclaim(departing);
        assert_eq!(
            reservations.consumers,
            BTreeMap::from([((survivor, 9), (principal, attempt))])
        );
        assert!(reservations.withdrawn.is_empty());
    }
}
