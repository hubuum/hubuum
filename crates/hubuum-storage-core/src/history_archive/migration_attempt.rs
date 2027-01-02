//! One immutable physical output belongs to the assigned run across retries.
use super::{
    CurrentWarmMigration, HistoryArchiveEncodedArtifactIntent, HistoryArchiveExecutionPermit,
    HistoryWarmMigrationSources, HistoryWarmMigrationTask,
};
use crate::{StorageError, StorageTask};
use chrono::{DateTime, Utc};
use hubuum_domain::TaskIdentity;

/// Source evidence and original provider bytes proposed by an executing worker.
pub struct HistoryWarmMigrationAttemptRequest {
    run: TaskIdentity,
    sources: HistoryWarmMigrationSources,
    intent: HistoryArchiveEncodedArtifactIntent,
}

impl HistoryWarmMigrationAttemptRequest {
    pub fn new(
        run: TaskIdentity,
        sources: HistoryWarmMigrationSources,
        intent: HistoryArchiveEncodedArtifactIntent,
    ) -> Self {
        Self {
            run,
            sources,
            intent,
        }
    }
    pub const fn sources(&self) -> &HistoryWarmMigrationSources {
        &self.sources
    }

    /// Complete adapters must check the native lease, reserve this exact encoded
    /// intent, and retain the original deadline before returning the attempt.
    pub fn bind(
        self,
        current: &CurrentWarmMigration<'_>,
        task: &StorageTask,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryWarmMigrationAttempt, StorageError> {
        let assignment = current.assignment();
        let scope = permit.execution_scope();
        let lease = scope.task_lease().ok_or_else(|| {
            StorageError::conflict("Migration output requires the executing task lease")
        })?;
        let deadline = task
            .control()
            .deadline()
            .ok_or_else(|| StorageError::conflict("Migration task lacks its original deadline"))?;
        let execution_end = permit.execution_deadline().ok_or_else(|| {
            StorageError::conflict("Migration producer lacks its execution deadline")
        })?;
        let deadline_bound = deadline.min(execution_end);
        let cutoff = current
            .recheck_at()
            .map_or(deadline_bound, |until| until.min(deadline_bound));
        if task.id() != lease.task_id()
            || task.identity() != Some(self.run)
            || !task.status().is_active()
            || task.control().stop_reason(current.checked_at()).is_some()
            || lease.execution_fence() != Some(permit.application().fence())
            || self.intent.identity() != assignment.location()
            || self.intent.request_commitment() != &assignment.copy_commitment()?
            || self.sources.selection() != assignment.selection()
            || self.sources.review() != assignment.review()
            || current.checked_at() >= cutoff
        {
            return Err(StorageError::conflict(
                "Migration producer differs from the original live assignment",
            ));
        }
        Ok(HistoryWarmMigrationAttempt {
            run: self.run,
            sources: self.sources,
            assignment: assignment.clone(),
            intent: self.intent,
            permit: permit.clone(),
            task_deadline: deadline,
            cutoff,
        })
    }
}

/// Durable intent reservation issued under one live producer and task lease.
pub struct HistoryWarmMigrationAttempt {
    run: TaskIdentity,
    sources: HistoryWarmMigrationSources,
    assignment: HistoryWarmMigrationTask,
    intent: HistoryArchiveEncodedArtifactIntent,
    permit: HistoryArchiveExecutionPermit,
    task_deadline: DateTime<Utc>,
    cutoff: DateTime<Utc>,
}
impl HistoryWarmMigrationAttempt {
    pub const fn sources(&self) -> &HistoryWarmMigrationSources {
        &self.sources
    }
    pub const fn run(&self) -> TaskIdentity {
        self.run
    }
    pub const fn assignment(&self) -> &HistoryWarmMigrationTask {
        &self.assignment
    }
    pub const fn intent(&self) -> &HistoryArchiveEncodedArtifactIntent {
        &self.intent
    }
    pub const fn permit(&self) -> &HistoryArchiveExecutionPermit {
        &self.permit
    }
    pub const fn task_deadline(&self) -> DateTime<Utc> {
        self.task_deadline
    }
    pub const fn cutoff(&self) -> DateTime<Utc> {
        self.cutoff
    }
}
