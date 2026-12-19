//! The queue is a leaf in the lock order. No guard or callback escapes this
//! module. Enqueue releases the queue before a caller can wait for publication,
//! and a publisher takes an owned batch before doing any more I/O.

use std::collections::VecDeque;

use hubuum_storage_core::TaskAdmissionTicket;
use tokio::sync::Mutex;
use tokio::time::Instant;

use super::{
    CheckpointSession, MAX_WAITING_ADMISSIONS_PER_BATCH, WaitingAdmission, admission_is_captured,
};

#[derive(Default)]
pub(super) struct AdmissionQueue {
    waiting: Mutex<VecDeque<(Instant, WaitingAdmission)>>,
}

pub(super) enum BatchSelection<'a> {
    Verified(&'a CheckpointSession),
    TimedOut { wait_started: Instant },
    Failed,
}

impl AdmissionQueue {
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

    pub(super) async fn take_batch(&self, selection: BatchSelection<'_>) -> Vec<WaitingAdmission> {
        let mut batch: Vec<WaitingAdmission> = Vec::new();
        let captured = |ticket: &TaskAdmissionTicket| matches!(selection, BatchSelection::Verified(session) if admission_is_captured(session, ticket));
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
            // Another publisher may already have protected the oldest requests.
            // Finish that prefix without forcing a new publication for arrivals
            // behind it. Leave the first uncaptured request at the queue head so
            // later protected requests cannot continually overtake it.
            if batch.first().is_some_and(|first| captured(&first.ticket)) && !captured(&next.ticket)
            {
                break;
            }
            let (_, admission) = waiting.pop_front().expect("nonempty admission queue");
            batch.push(admission);
        }
        batch
    }
}
