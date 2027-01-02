use super::*;
use hubuum_storage_core::HistoryExpiryRunTransition;
use serde_json::{Value, json};

impl MemoryTaskRecord {
    pub(super) fn requires_stop_audit(&self) -> bool {
        matches!(
            self.kind,
            StorageTaskKind::ArchiveQuery | StorageTaskKind::HistoryExpiry
        )
    }
}

impl MemoryStorage {
    pub(super) async fn request_cancellation(
        &self,
        request: StorageTaskCancellationRequest,
    ) -> Result<StorageTaskCancellationOutcome, StorageError> {
        let mut guard = self.state.write_control().await;
        let task = guard
            .tasks
            .get(&request.task_id().id())
            .filter(|task| task.deleted_at.is_none())
            .ok_or_else(|| StorageError::not_found("Task not found"))?;
        if request.identity().is_some() && guard.stored_task_identity(task)? != request.identity() {
            return Err(StorageError::not_found("Task not found"));
        }
        if task.kind != request.kind() || task.submitted_by != request.submitted_by() {
            return Err(StorageError::conflict(
                "Task ownership changed; authorize cancellation again",
            ));
        }
        if task.status.is_terminal() || task.control.cancellation().is_some() {
            return Ok(StorageTaskCancellationOutcome::new(
                guard.projected_task(request.task_id())?,
                StorageTaskCancellationChange::Unchanged,
            ));
        }
        if request
            .required_status()
            .is_some_and(|status| status != task.status)
        {
            return Err(StorageError::conflict(
                "Task status no longer matches expected_status",
            ));
        }
        let mut state = guard.clone();
        let task = state
            .tasks
            .get_mut(&request.task_id().id())
            .expect("validated task");
        let now = Utc::now();
        task.control
            .request_cancellation(StorageTaskCancellation::new(
                now,
                request.event_context().actor_user_id(),
                request.cancellation_reason().cloned(),
            ));
        task.updated_at = now;
        let task = task.clone();
        state.logical_identities.capture(&task);
        if matches!(
            task.status,
            StorageTaskStatus::Queued | StorageTaskStatus::Waiting
        ) {
            let change = if task.status == StorageTaskStatus::Waiting {
                StorageTaskCancellationChange::CancelledWaiting
            } else {
                StorageTaskCancellationChange::CancelledQueued
            };
            let task = state.finish_stopped_task_in_place(
                request.task_id(),
                now,
                Some(request.event_context()),
            )?;
            *guard = state;
            return Ok(StorageTaskCancellationOutcome::new(task, change));
        }
        if task.kind == StorageTaskKind::ArchiveQuery {
            state.withdraw_cancelled_archive_task(task.id);
        }
        let projection = state.projected_task(request.task_id())?;
        state.append_task_event_record_with_context(request.task_id(),
            StorageTaskEventInput::new("cancel_requested", "Task cancellation requested")
                .with_data(Some(serde_json::json!({"reason": "cancel_requested", "cancel_requested_by": request.event_context().actor_user_id()}))),
            Some(request.event_context()))?;
        *guard = state;
        Ok(StorageTaskCancellationOutcome::new(
            projection,
            StorageTaskCancellationChange::Requested,
        ))
    }

    pub(super) async fn admit_execution(
        &self,
        request: StorageTaskExecutionAdmission,
    ) -> Result<StorageTaskExecutionObservation, StorageError> {
        let (lease, limit) = request.into_parts();
        let mut state = self.state.write().await?;
        state.ensure_task_lease_current(&lease)?;
        let task = state
            .tasks
            .get_mut(&lease.task_id().id())
            .filter(|task| task.status.is_active() && task.lease_matches(&lease))
            .ok_or_else(invalid_task_lease)?;
        if task.control.deadline().is_none() {
            let duration = Duration::from_std(limit.duration())
                .map_err(|_| StorageError::invalid_input("Execution duration is out of range"))?;
            let started = task.started_at.unwrap_or_else(Utc::now);
            let deadline = started
                .checked_add_signed(duration)
                .ok_or_else(|| StorageError::invalid_input("Execution deadline is out of range"))?;
            task.control.admit_deadline(deadline);
        }
        Ok(StorageTaskExecutionObservation::new(
            task.control.clone(),
            Utc::now(),
        ))
    }

    pub(super) async fn poll_execution(
        &self,
        lease: StorageTaskLease,
    ) -> Result<StorageTaskExecutionObservation, StorageError> {
        let state = self.state.read_control().await;
        let task = state
            .tasks
            .get(&lease.task_id().id())
            .filter(|task| task.status.is_active() && task.lease_matches(&lease))
            .ok_or_else(invalid_task_lease)?;
        Ok(StorageTaskExecutionObservation::new(
            task.control.clone(),
            Utc::now(),
        ))
    }

    pub(super) async fn acknowledge_stop(
        &self,
        lease: StorageTaskLease,
    ) -> Result<StorageTask, StorageError> {
        let mut state = self.state.write_control().await;
        let task = state
            .tasks
            .get(&lease.task_id().id())
            .filter(|task| task.status.is_active() && task.lease_matches(&lease))
            .ok_or_else(invalid_task_lease)?;
        let now = Utc::now();
        if task.control.stop_reason(now).is_none() {
            return Err(StorageError::conflict(
                "Task has no cancellation request or expired deadline",
            ));
        }
        state.finish_stopped_task(lease.task_id(), now, None)
    }

    pub(super) async fn begin_dispatch(
        &self,
        request: StorageTaskRemoteDispatch,
    ) -> Result<(), StorageError> {
        let (lease, target) = request.into_parts();
        let mut state = self.state.write().await?;
        state.ensure_task_lease_current(&lease)?;
        let task = state
            .tasks
            .get(&lease.task_id().id())
            .filter(|task| task.status.is_active() && task.lease_matches(&lease))
            .ok_or_else(invalid_task_lease)?;
        if task.kind != StorageTaskKind::RemoteCall {
            return Err(StorageError::invalid_input(
                "Only remote-call tasks may dispatch HTTP requests",
            ));
        }
        let now = Utc::now();
        if let Some(reason) = task.control.stop_reason(now) {
            return Err(StorageError::task_stopped(reason));
        }
        let mut control = task.control.clone();
        control
            .record_remote_dispatch(now)
            .map_err(|error| StorageError::conflict(error.to_string()))?;
        let artifact = StorageRemoteCallTaskArtifact::new(
            target,
            StorageRemoteCallArtifactResponse::new(None, None, None),
            StorageRemoteCallArtifactOutcome::new(
                0,
                false,
                Some("Remote dispatch admitted; outcome is not yet known".to_string()),
            ),
        );
        state.store_remote_call_result(lease.task_id(), artifact, now, control.phase())?;
        state
            .tasks
            .get_mut(&lease.task_id().id())
            .ok_or_else(invalid_task_lease)?
            .control = control;
        Ok(())
    }
}

impl MemoryState {
    pub(super) fn require_archive_task_lease(
        &self,
        lease: Option<&StorageTaskLease>,
    ) -> Result<(), StorageError> {
        let Some(lease) = lease else { return Ok(()) };
        self.ensure_task_lease_current(lease)?;
        let task = self
            .tasks
            .get(&lease.task_id().id())
            .filter(|task| task.status.is_active() && task.lease_matches(lease))
            .ok_or_else(invalid_task_lease)?;
        if task.control.deadline().is_none() {
            return Err(StorageError::conflict(
                "Archive producer lacks its task execution deadline",
            ));
        }
        if let Some(reason) = task.control.stop_reason(Utc::now()) {
            return Err(StorageError::task_stopped(reason));
        }
        Ok(())
    }

    pub(super) fn ensure_task_lease_current(
        &self,
        lease: &StorageTaskLease,
    ) -> Result<(), StorageError> {
        if lease.execution_fence() != Some(self.application_control.fence()) {
            return Err(StorageError::unavailable(
                "Task lease belongs to a superseded application generation",
            ));
        }
        self.ensure_task_execution_allowed()
    }

    pub(super) fn ensure_task_execution_allowed(&self) -> Result<(), StorageError> {
        if !self
            .application_control
            .is_released_for(&self.deletion_control)
        {
            return Err(StorageError::unavailable(
                "Deletion recovery quarantine prevents task execution and publication",
            ));
        }
        Ok(())
    }

    pub(super) fn store_remote_call_result(
        &mut self,
        task_id: TaskId,
        artifact: StorageRemoteCallTaskArtifact,
        created_at: DateTime<Utc>,
        phase: StorageTaskExecutionPhase,
    ) -> Result<(), StorageError> {
        let (target, response, outcome) = artifact.into_parts();
        let target = target.into_parts();
        let (response_status, response_headers, response_body_preview) = response.into_parts();
        let (duration_ms, success, error) = outcome.into_parts();
        let previous = self.remote_call_results.iter().find(|row| {
            row.get("task_id").and_then(Value::as_i64) == Some(i64::from(task_id.id()))
        });
        let id = match previous
            .and_then(|row| row.get("id"))
            .and_then(Value::as_i64)
        {
            Some(id) => id,
            None => self
                .remote_call_results
                .iter()
                .filter_map(|r| r.get("id").and_then(Value::as_i64))
                .max()
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| {
                    StorageError::backend_failure(
                        "Invalid logical backup field 'remote result sequence'",
                    )
                })?,
        };
        let created_at = previous
            .and_then(|row| row.get("created_at"))
            .cloned()
            .unwrap_or(json!(created_at));
        let side_effect_state = if response_status.is_some() {
            "response_received"
        } else if matches!(phase, StorageTaskExecutionPhase::RemoteDispatched { .. }) {
            "possibly_sent"
        } else {
            "not_sent"
        };
        let evidence = previous
            .and_then(|row| row.get("logical_identity"))
            .cloned()
            .unwrap_or_else(|| {
                json!(self.logical_identities.task_outcome(
                    task_id,
                    target.target_id(),
                    Some((target.subject_type(), target.subject_id()))
                ))
            });
        let result = StorageBackupRow::try_from_value(json!({
        "logical_identity": evidence, "id": id, "task_id": task_id.id(), "target_id": target.target_id().map(RemoteTargetId::id),
        "subject_type": target.subject_type().as_str(), "subject_id": target.subject_id().id(),
        "method": target.method().map_or("unknown", |method| method.as_str()), "rendered_url": target.rendered_url(),
        "response_status": response_status, "response_headers": response_headers, "response_body_preview": response_body_preview,
        "duration_ms": duration_ms, "success": success, "error": error, "created_at": created_at,
        "side_effect_state": side_effect_state
    })).map_err(invalid_contract_value)?;
        self.remote_call_results.retain(|row| {
            row.get("task_id").and_then(Value::as_i64) != Some(i64::from(task_id.id()))
        });
        self.remote_call_results.push(result);
        Ok(())
    }

    pub(super) fn finish_stopped_task(
        &mut self,
        id: TaskId,
        now: DateTime<Utc>,
        context: Option<&EventContext>,
    ) -> Result<StorageTask, StorageError> {
        if self
            .tasks
            .get(&id.id())
            .is_some_and(MemoryTaskRecord::requires_stop_audit)
        {
            let mut next = self.clone();
            let stopped = next.finish_stopped_task_in_place(id, now, context)?;
            *self = next;
            return Ok(stopped);
        }
        self.finish_stopped_task_in_place(id, now, context)
    }

    /// Completion and failure already own a staged state. Record a racing
    /// expiry stop under the worker settling the lease.
    pub(super) fn finish_worker_stop(
        &mut self,
        id: TaskId,
        now: DateTime<Utc>,
    ) -> Result<StorageTask, StorageError> {
        let task = self.tasks.get(&id.id()).ok_or_else(invalid_task_lease)?;
        let worker = (task.kind == StorageTaskKind::HistoryExpiry).then(|| {
            EventContext::from_mutation(MutationProvenance::worker(task.initiator_principal_id, id))
                .with_trace_link(task.trace_link.clone())
        });
        self.finish_stopped_task_in_place(id, now, worker.as_ref())
    }

    /// Callers stage any state that requires an additional lifecycle audit.
    pub(super) fn finish_stopped_task_in_place(
        &mut self,
        id: TaskId,
        now: DateTime<Utc>,
        context: Option<&EventContext>,
    ) -> Result<StorageTask, StorageError> {
        let task = self.tasks.get(&id.id()).ok_or_else(invalid_task_lease)?;
        let reason = task.control.stop_reason(now).ok_or_else(|| {
            StorageError::conflict("Task has no stop request or expired deadline")
        })?;
        let kind = task.kind;
        let counts = if kind == StorageTaskKind::Import {
            let results = self.import_task_results.for_task(id);
            let processed = results
                .iter()
                .filter(|result| result.outcome() != "unattempted")
                .count();
            let failed = results
                .iter()
                .filter(|result| matches!(result.outcome(), "failed" | "stale_revision"))
                .count();
            StorageTaskResultCounts::try_new(
                i32::try_from(processed)
                    .map_err(|_| StorageError::internal("Import result count overflow"))?,
                i32::try_from(processed - failed)
                    .map_err(|_| StorageError::internal("Import result count overflow"))?,
                i32::try_from(failed)
                    .map_err(|_| StorageError::internal("Import result count overflow"))?,
            )
            .map_err(invalid_contract_value)?
        } else {
            StorageTaskResultCounts::try_new(
                task.progress.processed(),
                task.progress.succeeded(),
                task.progress.failed(),
            )
            .map_err(invalid_contract_value)?
        };
        let committed = kind == StorageTaskKind::Import
            && (matches!(
                task.control.phase(),
                StorageTaskExecutionPhase::ImportCommitted { .. }
            ) || (counts.processed() > 0 && counts.processed() == task.progress.total()));
        let status = if committed {
            if counts.failed() == 0 {
                StorageTaskStatus::Succeeded
            } else if counts.succeeded() > 0 {
                StorageTaskStatus::PartiallySucceeded
            } else {
                StorageTaskStatus::Failed
            }
        } else {
            StorageTaskStatus::Cancelled
        };
        let unattempted = task
            .progress
            .total()
            .saturating_sub(counts.processed())
            .max(0);
        let remote_possible = kind == StorageTaskKind::RemoteCall
            && (matches!(
                task.control.phase(),
                StorageTaskExecutionPhase::RemoteDispatched { .. }
            ) || (task.control.deadline().is_none()
                && (task.started_at.is_some() || task.attempt_count > 0)));
        let cancellation = task.control.cancellation().cloned();
        let summary = if committed {
            "Import effects committed before cancellation could stop execution".to_string()
        } else if kind == StorageTaskKind::Import {
            format!(
                "Task stopped: {}; {} committed/successful items, {} failed, {} unattempted",
                reason.as_str(),
                counts.succeeded(),
                counts.failed(),
                unattempted
            )
        } else if remote_possible {
            format!(
                "Task stopped: {}; remote side effects may have occurred; do not retry without reconciliation",
                reason.as_str()
            )
        } else {
            format!("Task stopped: {}", reason.as_str())
        };
        let unattempted_result = if kind == StorageTaskKind::Import && unattempted > 0 {
            let result_id = self.import_task_results.id_cursor().allocate()?;
            let result = StorageImportTaskResult::builder(
                result_id,
                id,
                "task",
                "not_attempted",
                "unattempted",
                now,
            )
            .details(Some(
                serde_json::json!({"count": unattempted, "reason": reason.as_str()}),
            ))
            .build();
            Some(result)
        } else {
            None
        };
        if status == StorageTaskStatus::Cancelled {
            if kind == StorageTaskKind::HistoryExpiry {
                let actor = context.map_or(ActorKind::System, EventContext::actor_kind);
                self.append_expiry_run_event(
                    &task.projection()?,
                    HistoryExpiryRunTransition::Stopped { reason, actor },
                    now,
                )?;
            }
            if kind == StorageTaskKind::ArchiveQuery {
                self.withdraw_cancelled_archive_task(id);
            }
            self.schema_profile_outputs.remove(&id.id());
            self.export_outputs.remove(&id.id());
            self.export_output_ids.remove(&id.id());
            self.backup_outputs.remove(&id.id());
            if let Some(class_id) = self.computed_rebuild_tasks.remove(&id.id())
                && let Some(previous) = self.computation_states.get(&class_id.id()).cloned()
            {
                let state = StorageClassComputationState::try_new(
                    class_id,
                    previous.evaluation_revision(),
                    StorageComputationRebuildState::Failed {
                        last_error: summary.clone(),
                    },
                    previous.created_at(),
                    now,
                )
                .map_err(invalid_contract_value)?;
                self.computation_states.insert(class_id.id(), state);
            }
            if let Some(work) = self.schema_work.get_mut(&id.id()) {
                let epoch = self
                    .schema_epochs
                    .get(&work.target().class_id().id())
                    .copied()
                    .unwrap_or(0);
                work.finish(StorageSchemaWorkStatus::Cancelled, epoch);
            }
        }
        if let Some(result) = unattempted_result {
            self.store_import_result(result);
        }
        if remote_possible {
            for row in &mut self.remote_call_results {
                if row.get("task_id").and_then(serde_json::Value::as_i64)
                    == Some(i64::from(id.id()))
                {
                    let mut fields = row.fields().clone();
                    fields.insert("error".into(), serde_json::json!(summary));
                    fields.insert(
                        "side_effect_state".into(),
                        serde_json::json!(if fields
                            .get("response_status")
                            .is_some_and(|value| !value.is_null())
                        {
                            "response_received"
                        } else {
                            "possibly_sent"
                        }),
                    );
                    *row = StorageBackupRow::try_from_value(serde_json::Value::Object(fields))
                        .map_err(invalid_contract_value)?;
                }
            }
        }
        let task = self
            .tasks
            .get_mut(&id.id())
            .ok_or_else(invalid_task_lease)?;
        if let Some((queue, started)) = task.archive_wait.take() {
            self.archive_waits.remove(queue, started, id);
        }
        task.status = status;
        if status == StorageTaskStatus::Cancelled {
            task.control
                .acknowledge_stop(now)
                .map_err(invalid_contract_value)?;
        }
        task.summary = Some(summary.clone());
        task.progress = StorageTaskProgress::try_new(
            task.progress.total(),
            counts.processed(),
            counts.succeeded(),
            counts.failed(),
        )
        .map_err(invalid_contract_value)?;
        task.finished_at = Some(now);
        task.updated_at = now;
        task.request_payload = None;
        task.request_redacted_at = Some(now);
        task.claim_token = None;
        task.checkpoint = None;
        task.wait_token = None;
        task.lease_expires_at = None;
        let projection = self.projected_task(id)?;
        self.append_task_event_record_with_context(id, StorageTaskEventInput::new(status.as_str(), summary).with_data(Some(serde_json::json!({
            "reason": reason.as_str(), "cancel_requested_by": cancellation.as_ref().and_then(StorageTaskCancellation::requested_by),
            "processed_items": counts.processed(), "success_items": counts.succeeded(), "failed_items": counts.failed(),
            "unattempted_items": unattempted, "remote_side_effects_possible": remote_possible, "effects_committed": committed,
        }))), context)?;
        if kind == StorageTaskKind::ArchiveQuery {
            let evidence = self
                .logical_identities
                .record_ref(StorageIdentityTarget::Task(id))?;
            let actor = context.map_or(ActorKind::System, EventContext::actor_kind);
            if let Some(event) = evidence.archive_request_stopped_event(now, reason, actor)? {
                self.append_archive_request_event(event)?;
            }
        }
        Ok(projection)
    }
}

#[cfg(test)]
mod tests {
    use hubuum_task_core::TaskExecutionLimit;

    use super::*;
    use hubuum_storage_core::{StorageTaskClaimRequest, TaskWorkerId};

    #[test]
    fn updating_a_dispatched_result_preserves_its_id_when_the_sequence_is_full() {
        let mut state = MemoryState::new();
        let task_id = TaskId::new(1).unwrap();
        let now = Utc::now();
        state.remote_call_results.push(
            StorageBackupRow::try_from_value(json!({
                "id": i64::MAX,
                "task_id": task_id.id(),
                "created_at": now
            }))
            .unwrap(),
        );
        let target = StorageRemoteCallArtifactTarget::new(
            None,
            StorageRemoteTargetSubjectType::Object,
            ResourceId::new(1).unwrap(),
            Some(StorageRemoteTargetHttpMethod::Post),
            "https://example.invalid/dispatch",
        );
        let artifact = StorageRemoteCallTaskArtifact::new(
            target,
            StorageRemoteCallArtifactResponse::new(Some(200), None, None),
            StorageRemoteCallArtifactOutcome::new(1, true, None),
        );
        state
            .store_remote_call_result(
                task_id,
                artifact,
                now,
                StorageTaskExecutionPhase::RemoteDispatched { at: now },
            )
            .unwrap();
        let [row] = state.remote_call_results.as_slice() else {
            panic!("expected a single updated result")
        };
        assert_eq!(row.get("id").and_then(Value::as_i64), Some(i64::MAX));
    }

    fn run(future: impl Future<Output = ()>) {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future);
    }

    async fn queued(storage: &MemoryStorage) -> StorageTask {
        let outcome = storage
            .create_task(
                StorageTaskCreateRequest::builder(
                    StorageTaskKind::Import,
                    PrincipalId::new(1).unwrap(),
                    serde_json::json!({}),
                    2,
                )
                .try_build()
                .unwrap(),
            )
            .await
            .unwrap();
        let StorageTaskSubmissionOutcome::CreatedReady(task) = outcome else {
            panic!("fresh unkeyed task")
        };
        task
    }

    async fn quarantine(storage: &MemoryStorage) {
        let before = storage.read_deletion_control().await.unwrap();
        let change = before
            .record_intent(
                Uuid::new_v4(),
                DeletionSubject::Version {
                    identity: serde_json::from_value(serde_json::json!(Uuid::new_v4())).unwrap(),
                },
                vec![Uuid::new_v4()],
            )
            .unwrap();
        storage.commit_deletion_control(change).await.unwrap();
    }

    #[rstest::rstest]
    #[case::admission("admission")]
    #[case::progress("progress")]
    #[case::event("event")]
    #[case::completion("completion")]
    #[tokio::test]
    async fn quarantine_fences_previously_claimed_work(#[case] operation: &str) {
        let storage = MemoryStorage::new();
        queued(&storage).await;
        let claim = storage
            .claim_next_task(StorageTaskClaimRequest::new(
                TaskWorkerId::generate(),
                StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
            ))
            .await
            .unwrap()
            .unwrap();
        let lease = claim.lease().clone();
        quarantine(&storage).await;
        let result = match operation {
            "admission" => storage
                .admit_task_execution(StorageTaskExecutionAdmission::new(
                    lease,
                    TaskExecutionLimit::from_milliseconds(60_000).unwrap(),
                ))
                .await
                .map(|_| ()),
            "progress" => storage
                .update_task_state(StorageTaskActiveUpdate::new(
                    lease,
                    StorageTaskActiveStatus::Running,
                    StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                ))
                .await
                .map(|_| ()),
            "event" => {
                storage
                    .append_task_event(StorageTaskEventAppend::new(
                        lease,
                        StorageTaskEventInput::new("running", "must remain fenced"),
                    ))
                    .await
            }
            "completion" => storage
                .complete_task(StorageTaskCompletion::new(
                    StorageTaskTerminalUpdate::new(
                        lease,
                        StorageTaskTerminalStatus::Succeeded,
                        StorageTaskResultCounts::try_new(2, 2, 0).unwrap(),
                    ),
                    StorageTaskEventInput::new("succeeded", "must remain fenced"),
                    StorageTaskCompletionPayload::Import,
                ))
                .await
                .map(|_| ()),
            _ => unreachable!(),
        };
        assert_eq!(result.unwrap_err().kind(), StorageErrorKind::Unavailable);
    }

    #[tokio::test]
    async fn quarantined_backup_completion_does_not_publish_output() {
        let storage = MemoryStorage::new();
        storage
            .create_task(
                StorageTaskCreateRequest::builder(
                    StorageTaskKind::Backup,
                    PrincipalId::new(1).unwrap(),
                    serde_json::json!({}),
                    1,
                )
                .try_build()
                .unwrap(),
            )
            .await
            .unwrap();
        let claim = storage
            .claim_next_task(StorageTaskClaimRequest::new(
                TaskWorkerId::generate(),
                StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
            ))
            .await
            .unwrap()
            .unwrap();
        quarantine(&storage).await;
        let result = storage
            .complete_task(StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    claim.lease().clone(),
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                ),
                StorageTaskEventInput::new("succeeded", "must remain fenced"),
                StorageTaskCompletionPayload::Backup(
                    StorageBackupTaskArtifact::try_new(
                        b"private backup".to_vec(),
                        Utc::now() + Duration::hours(1),
                    )
                    .unwrap(),
                ),
            ))
            .await;
        assert!(result.is_err());
        assert!(
            storage
                .state
                .read()
                .await
                .unwrap()
                .backup_outputs
                .is_empty()
        );
    }

    #[rstest::rstest]
    #[case::failure(false)]
    #[case::cancellation(true)]
    #[tokio::test]
    async fn quarantine_allows_terminal_settlement(#[case] cancelled: bool) {
        let storage = MemoryStorage::new();
        let task = queued(&storage).await;
        let claim = storage
            .claim_next_task(StorageTaskClaimRequest::new(
                TaskWorkerId::generate(),
                StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
            ))
            .await
            .unwrap()
            .unwrap();
        quarantine(&storage).await;
        let settled = if cancelled {
            storage
                .request_task_cancellation(StorageTaskCancellationRequest::new(
                    &task,
                    EventContext::system(),
                ))
                .await
                .unwrap();
            storage
                .acknowledge_task_stop(claim.lease().clone())
                .await
                .unwrap()
        } else {
            storage
                .fail_task(StorageTaskFailure::new(
                    claim.lease().clone(),
                    "Quarantine stopped execution",
                    StorageTaskEventInput::new("failed", "Quarantine stopped execution"),
                ))
                .await
                .unwrap()
        };
        assert!(settled.status().is_terminal());
    }

    #[tokio::test]
    async fn deletion_intent_fences_an_inflight_import_snapshot() {
        let storage = MemoryStorage::new();
        queued(&storage).await;
        let claim = storage
            .claim_next_task(StorageTaskClaimRequest::new(
                TaskWorkerId::generate(),
                StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
            ))
            .await
            .unwrap()
            .unwrap();
        let mut staged = storage.state.read().await.unwrap().clone();
        let generation = staged.generation.clone();
        staged.collection_ids.allocate().unwrap();
        quarantine(&storage).await;
        let result = storage
            .state
            .commit_import(&generation, staged, claim.lease())
            .await;
        assert_eq!(result.unwrap_err().kind(), StorageErrorKind::Unavailable);
    }

    #[test]
    fn queued_cancellation_prevents_claiming() {
        run(async {
            let storage = MemoryStorage::new();
            let task = queued(&storage).await;
            storage
                .request_task_cancellation(StorageTaskCancellationRequest::new(
                    &task,
                    EventContext::system(),
                ))
                .await
                .unwrap();
            let claim = storage
                .claim_next_task(StorageTaskClaimRequest::new(
                    TaskWorkerId::generate(),
                    StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
                ))
                .await
                .unwrap();
            assert!(claim.is_none());
        });
    }

    #[test]
    fn repeated_cancellation_does_not_emit_another_terminal_event() {
        run(async {
            let storage = MemoryStorage::new();
            let task = queued(&storage).await;
            let request = StorageTaskCancellationRequest::new(&task, EventContext::system());
            storage
                .request_task_cancellation(request.clone())
                .await
                .unwrap();
            let events = storage.state.read().await.unwrap().task_events.clone();
            storage.request_task_cancellation(request).await.unwrap();
            assert!(storage.state.read().await.unwrap().task_events == events);
        });
    }

    #[test]
    fn cancelled_import_snapshot_cannot_commit() {
        run(async {
            let storage = MemoryStorage::new();
            let task = queued(&storage).await;
            let claim = storage
                .claim_next_task(StorageTaskClaimRequest::new(
                    TaskWorkerId::generate(),
                    StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
                ))
                .await
                .unwrap()
                .unwrap();
            let (_, lease) = claim.into_parts();
            let mut staged = storage.state.read().await.unwrap().clone();
            let generation = staged.generation.clone();
            staged.collection_ids.allocate().unwrap();
            storage
                .request_task_cancellation(StorageTaskCancellationRequest::new(
                    &task,
                    EventContext::system(),
                ))
                .await
                .unwrap();
            let result = storage
                .state
                .commit_import(&generation, staged, &lease)
                .await;
            assert_eq!(result.unwrap_err().kind(), StorageErrorKind::TaskCancelled);
        });
    }
}
