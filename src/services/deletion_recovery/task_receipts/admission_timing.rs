//! Timings refer only to a single group. Futures can finish out of queue
//! order, and the sum of their individual waits can exceed the group duration.
use std::time::{Duration, Instant};

use hubuum_storage_core::TaskActivationOutcome;

use super::ApiError;

pub(super) enum GroupSource {
    Covered,
    Published,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum TicketOutcome {
    Activated,
    AlreadyActive,
    DetailsExpired,
    Failed,
}

impl From<&Result<TaskActivationOutcome, ApiError>> for TicketOutcome {
    fn from(result: &Result<TaskActivationOutcome, ApiError>) -> Self {
        match result {
            Ok(TaskActivationOutcome::Activated(_)) => Self::Activated,
            Ok(TaskActivationOutcome::AlreadyActive(_)) => Self::AlreadyActive,
            Ok(TaskActivationOutcome::DetailsExpired(_)) => Self::DetailsExpired,
            Err(_) => Self::Failed,
        }
    }
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

#[derive(Clone, Copy)]
pub(super) struct GroupClock {
    dispatch: Instant,
    setup_us: u64,
}

impl GroupClock {
    pub(super) fn at_dispatch(started: Instant) -> Self {
        let dispatch = Instant::now();
        Self {
            dispatch,
            setup_us: micros(dispatch.duration_since(started)),
        }
    }

    pub(super) fn report(self, source: GroupSource, observations: &[TicketObservation]) {
        let source = match source {
            GroupSource::Covered => "covered",
            GroupSource::Published => "published",
        };
        let mut summary = GroupSummary::default();
        for ticket in observations {
            summary.add(ticket);
        }
        tracing::debug!(
            target: "hubuum::task_admission",
            message = "Task admission group completed",
            source,
            tickets = observations.len(),
            activated = summary.activated,
            already_active = summary.already_active,
            details_expired = summary.details_expired,
            failed = summary.failed,
            setup_us = self.setup_us,
            first_us = summary.first_us,
            last_us = summary.last_us,
            total_us = self.setup_us.saturating_add(summary.last_us),
            slowest_us = summary.slowest_us,
            ticket_total_us = summary.ticket_total_us,
        );
    }
}

pub(super) struct TicketObservation {
    pub(super) outcome: TicketOutcome,
    finished_us: u64,
    duration_us: u64,
}

impl TicketObservation {
    pub(super) fn complete(
        result: &Result<TaskActivationOutcome, ApiError>,
        clock: Option<(GroupClock, Instant)>,
    ) -> Self {
        let (finished_us, duration_us) = clock.map_or((0, 0), |(group, started)| {
            let end = Instant::now();
            (
                micros(end.duration_since(group.dispatch)),
                micros(end.duration_since(started)),
            )
        });
        Self {
            outcome: result.into(),
            finished_us,
            duration_us,
        }
    }
}

#[derive(Default)]
struct GroupSummary {
    activated: usize,
    already_active: usize,
    details_expired: usize,
    failed: usize,
    first_us: u64,
    last_us: u64,
    slowest_us: u64,
    ticket_total_us: u64,
}

impl GroupSummary {
    fn add(&mut self, ticket: &TicketObservation) {
        if self.activated + self.already_active + self.details_expired + self.failed == 0 {
            self.first_us = ticket.finished_us;
        }
        match ticket.outcome {
            TicketOutcome::Activated => self.activated += 1,
            TicketOutcome::AlreadyActive => self.already_active += 1,
            TicketOutcome::DetailsExpired => self.details_expired += 1,
            TicketOutcome::Failed => self.failed += 1,
        }
        self.first_us = self.first_us.min(ticket.finished_us);
        self.last_us = self.last_us.max(ticket.finished_us);
        self.slowest_us = self.slowest_us.max(ticket.duration_us);
        self.ticket_total_us = self.ticket_total_us.saturating_add(ticket.duration_us);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completion_times_are_independent_of_ticket_order_and_duration() {
        let mut summary = GroupSummary::default();
        for (outcome, finished_us, duration_us) in [
            (TicketOutcome::AlreadyActive, 30, 10),
            (TicketOutcome::Activated, 25, 24),
            (TicketOutcome::Failed, 12, 9),
        ] {
            summary.add(&TicketObservation {
                outcome,
                finished_us,
                duration_us,
            });
        }
        assert_eq!((summary.first_us, summary.last_us), (12, 30));
        assert_eq!((summary.slowest_us, summary.ticket_total_us), (24, 43));
    }
}
