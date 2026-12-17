//! The queue is a leaf in the lock order. No guard or callback escapes this
//! module. Enqueue releases the queue before a caller can wait for publication,
//! and a publisher takes an owned batch before doing any more I/O.

use std::collections::VecDeque;

use hubuum_storage_core::TaskAdmissionTicket;
use tokio::sync::Mutex;

use super::{
    CheckpointSession, MAX_WAITING_ADMISSIONS_PER_BATCH, WaitingAdmission, admission_is_captured,
};

#[derive(Default)]
pub(super) struct AdmissionQueue {
    waiting: Mutex<VecDeque<WaitingAdmission>>,
}

impl AdmissionQueue {
    pub(super) async fn enqueue(&self, admission: WaitingAdmission) {
        let mut waiting = self.waiting.lock().await;
        // A blocked publisher must not retain an accumulating history of
        // HTTP requests whose callers have already disconnected.
        waiting.retain(|admission| !admission.result.is_closed());
        waiting.push_back(admission);
    }

    pub(super) async fn len(&self) -> usize {
        self.waiting.lock().await.len()
    }

    pub(super) async fn take_batch(
        &self,
        session: Option<&CheckpointSession>,
    ) -> Vec<WaitingAdmission> {
        let mut batch: Vec<WaitingAdmission> = Vec::new();
        let captured = |ticket: &TaskAdmissionTicket| {
            session.is_some_and(|session| admission_is_captured(session, ticket))
        };
        let mut waiting = self.waiting.lock().await;
        while let Some(next) = waiting.front() {
            if next.result.is_closed() {
                waiting.pop_front();
                continue;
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
            batch.push(waiting.pop_front().expect("nonempty admission queue"));
        }
        batch
    }
}
