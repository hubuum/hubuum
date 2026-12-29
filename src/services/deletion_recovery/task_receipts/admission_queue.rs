//! The queue is a leaf in the lock order. No queue lock or callback escapes this
//! module. Enqueue releases the queue before a caller can wait for publication,
//! and a publisher takes an owned batch before doing any more I/O.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::Mutex;
use tokio::time::{Instant, sleep_until};

use super::{ADMISSION_COALESCING_WINDOW, MAX_WAITING_ADMISSIONS_PER_BATCH, WaitingAdmission};

const SHORT_WINDOW: Duration = Duration::from_millis(2);

#[derive(Default)]
pub(super) struct AdmissionQueue {
    waiting: Mutex<VecDeque<(Instant, WaitingAdmission)>>,
    reserving: AtomicUsize,
}

// This process-local count only hints that a batch may grow. It cannot
// authorize a ticket or change the storage and repository lock budgets.
struct Reservation<'a>(&'a AtomicUsize);

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(super) enum BatchSelection {
    Waiting,
    TimedOut { wait_started: Instant },
}

impl AdmissionQueue {
    pub(super) fn track_reservation(&self) -> impl Drop + '_ {
        self.reserving.fetch_add(1, Ordering::Relaxed);
        Reservation(&self.reserving)
    }

    fn gather_window(&self, waiting: usize) -> Duration {
        if waiting == 0 || waiting >= MAX_WAITING_ADMISSIONS_PER_BATCH {
            Duration::ZERO
        } else if waiting <= 2 && self.reserving.load(Ordering::Relaxed) == 0 {
            SHORT_WINDOW
        } else {
            ADMISSION_COALESCING_WINDOW
        }
    }

    pub(super) async fn gather(&self, waiting: usize) {
        let started = Instant::now();
        let window = self.gather_window(waiting);
        if window.is_zero() {
            return;
        }
        sleep_until(started + window).await;
        // A lone reservation can be the front of a burst. Give new arrivals
        // the remainder of the original window, never another full window.
        if window == SHORT_WINDOW
            && self.gather_window(self.len().await) == ADMISSION_COALESCING_WINDOW
        {
            sleep_until(started + ADMISSION_COALESCING_WINDOW).await;
        }
    }

    pub(super) async fn enqueue(&self, admission: WaitingAdmission) {
        let mut waiting = self.waiting.lock().await;
        // A blocked publisher must not retain an accumulating history of
        // HTTP requests whose callers have already disconnected.
        waiting.retain(|(_, admission)| !admission.result.is_closed());
        waiting.push_back((Instant::now(), admission));
    }

    pub(super) async fn len(&self) -> usize {
        self.waiting.lock().await.len()
    }

    pub(super) async fn take_batch(&self, selection: BatchSelection) -> Vec<WaitingAdmission> {
        let mut batch: Vec<WaitingAdmission> = Vec::new();
        let mut waiting = self.waiting.lock().await;
        while let Some((queued_at, next)) = waiting.front() {
            if next.result.is_closed() {
                waiting.pop_front();
                continue;
            }
            // A late arrival can benefit from a verified session, but it did
            // not have a full chance to acquire a lock that was never granted.
            if matches!(selection, BatchSelection::TimedOut { wait_started } if *queued_at > wait_started)
            {
                break;
            }
            if batch.len() == MAX_WAITING_ADMISSIONS_PER_BATCH
                || batch
                    .first()
                    .is_some_and(|first| !first.storage.same_instance(&next.storage))
            {
                break;
            }
            let (_, admission) = waiting.pop_front().expect("nonempty admission queue");
            batch.push(admission);
        }
        batch
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;

    use futures_util::poll;
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::empty(0, Duration::ZERO)]
    #[case::isolated(1, SHORT_WINDOW)]
    #[case::pair(2, SHORT_WINDOW)]
    #[case::burst(3, ADMISSION_COALESCING_WINDOW)]
    #[case::nearly_full(31, ADMISSION_COALESCING_WINDOW)]
    #[case::full(32, Duration::ZERO)]
    #[case::backlogged(33, Duration::ZERO)]
    fn gather_time_depends_on_ready_reservations(
        #[case] waiting: usize,
        #[case] expected: Duration,
    ) {
        assert_eq!(AdmissionQueue::default().gather_window(waiting), expected);
    }

    #[test]
    fn overlapping_reservations_extend_the_window_until_the_last_guard_drops() {
        let queue = AdmissionQueue::default();
        let first = queue.track_reservation();
        let second = queue.track_reservation();
        drop(first);
        assert_eq!(queue.gather_window(1), ADMISSION_COALESCING_WINDOW);
        drop(second);
        assert_eq!(queue.gather_window(1), SHORT_WINDOW);
    }

    #[tokio::test]
    async fn cancelling_a_reservation_restores_the_short_window() {
        let queue = AdmissionQueue::default();
        let reserving = async {
            let _reservation = queue.track_reservation();
            pending::<()>().await;
        };
        let mut reservation = Box::pin(reserving);
        assert!(poll!(&mut reservation).is_pending());
        assert_eq!(queue.gather_window(2), ADMISSION_COALESCING_WINDOW);
        drop(reservation);
        assert_eq!(queue.gather_window(2), SHORT_WINDOW);
    }
}
