use super::*;
use hubuum_domain::TaskIdentity;
use hubuum_storage_core::StorageTaskReadTarget;
use hubuum_storage_core::{HistoryExpiryRunTransition, StorageBackupTaskContent};
use hubuum_storage_core::{StorageExportTemplateRun, StorageExportTemplateRunTarget};

#[async_trait]
impl RemoteTargetStorage for MemoryStorage {
    async fn get_remote_target(
        &self,
        target_id: RemoteTargetId,
    ) -> Result<StorageRemoteTarget, StorageError> {
        self.state
            .read()
            .await?
            .remote_targets
            .get(&target_id.id())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!("Remote target {} was not found", target_id.id()))
            })
    }

    async fn list_remote_targets(
        &self,
        query: StorageRemoteTargetListQuery,
    ) -> Result<StoragePage<StorageRemoteTarget>, StorageError> {
        let (collection_ids, options) = query.into_parts();
        let rows = self
            .state
            .read()
            .await?
            .remote_targets
            .values()
            .filter(|target| collection_ids.contains(&target.collection_id()))
            .cloned()
            .collect();
        page(rows, &options)
    }

    async fn create_remote_target(
        &self,
        request: StorageRemoteTargetCreate,
    ) -> Result<StorageMutationOutcome<StorageRemoteTarget>, StorageError> {
        let (collection_id, name, definition, context) = request.into_parts();
        let mut state = self.state.write().await?;
        if !state.collections.contains_key(&collection_id.id()) {
            return Err(StorageError::not_found(format!(
                "Collection {} was not found",
                collection_id.id()
            )));
        }
        if state.remote_targets.values().any(|target| {
            let (_, candidate_collection_id, candidate_name, _) = target.clone().into_parts();
            candidate_collection_id == collection_id && candidate_name == name
        }) {
            return Err(StorageError::conflict(format!(
                "A remote target named '{name}' already exists in collection {}",
                collection_id.id()
            )));
        }
        state.ensure_audited_history_capacity(1)?;
        let id = state.remote_target_ids.allocate()?;
        let now = Utc::now();
        let metadata = StorageRecordMetadata::try_new(
            ResourceId::new(id).expect("memory remote target id is positive"),
            now,
            now,
            ResourceRevision::INITIAL,
        )
        .map_err(invalid_contract_value)?;
        let target = StorageRemoteTarget::new(metadata, collection_id, &name, definition);
        state.store_remote_target(id, target.clone());
        let receipt = state.append_simple_event(
            EntityType::RemoteTarget,
            id,
            Some(&name),
            Action::Created,
            &context,
            format!("Remote target '{name}' created"),
        )?;
        state.append_history(
            MemoryHistoryValue::RemoteTarget(target.clone()),
            StorageHistoryOperation::Create,
            &context,
        )?;
        Ok(StorageMutationOutcome::committed(target, receipt))
    }

    async fn update_remote_target(
        &self,
        request: StorageRemoteTargetUpdate,
    ) -> Result<StorageMutationOutcome<StorageRemoteTarget>, StorageError> {
        let (target_id, expected_revision, patch, context) = request.into_parts();
        let mut state = self.state.write().await?;
        let current = state
            .remote_targets
            .get(&target_id.id())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!("Remote target {} was not found", target_id.id()))
            })?;
        let (current_metadata, current_collection_id, current_name, current_definition) =
            current.into_parts();
        if current_metadata.revision() != expected_revision {
            return Err(StorageError::conflict(
                "Remote target changed after authorization; reload and retry",
            ));
        }
        let (current_description, current_transport, current_policy) =
            current_definition.into_parts();
        let transport = current_transport.into_parts();
        let (current_class_id, current_subject_types, current_enabled) =
            current_policy.into_parts();
        let patch = patch.into_parts();
        let collection_id = patch.collection_id().unwrap_or(current_collection_id);
        if !state.collections.contains_key(&collection_id.id()) {
            return Err(StorageError::not_found(format!(
                "Collection {} was not found",
                collection_id.id()
            )));
        }
        let name = patch.name().unwrap_or(&current_name).to_string();
        let description = patch
            .description()
            .unwrap_or(&current_description)
            .to_string();
        let class_id = patch.class_id().unwrap_or(current_class_id);
        let subject_types = patch
            .allowed_subject_types()
            .map(<[StorageRemoteTargetSubjectType]>::to_vec)
            .unwrap_or(current_subject_types);
        let enabled = patch.enabled().unwrap_or(current_enabled);
        let body_template = match patch.body_template() {
            Some(value) => value.map(ToOwned::to_owned),
            None => transport.body_template().map(ToOwned::to_owned),
        };
        let updated_transport = StorageRemoteTargetTransport::try_new(
            patch.method().unwrap_or(transport.method()),
            patch.url_template().unwrap_or(transport.url_template()),
            patch
                .headers_template()
                .cloned()
                .unwrap_or_else(|| transport.headers_template().clone()),
            body_template,
            patch
                .auth_config()
                .cloned()
                .unwrap_or_else(|| transport.auth_config().clone()),
            patch.timeout_ms().unwrap_or(transport.timeout_ms()),
        )
        .map_err(invalid_contract_value)?;
        let updated_policy = StorageRemoteTargetPolicy::try_new(class_id, subject_types, enabled)
            .map_err(invalid_contract_value)?;
        let metadata = StorageRecordMetadata::try_new(
            current_metadata.id(),
            current_metadata.created_at(),
            Utc::now(),
            current_metadata
                .revision()
                .checked_advance()
                .map_err(|error| StorageError::internal(error.to_string()))?,
        )
        .map_err(invalid_contract_value)?;
        let target = StorageRemoteTarget::new(
            metadata,
            collection_id,
            &name,
            StorageRemoteTargetDefinition::new(description, updated_transport, updated_policy),
        );
        state.ensure_audited_history_capacity(1)?;
        state.store_remote_target(target_id.id(), target.clone());
        let receipt = state.append_simple_event(
            EntityType::RemoteTarget,
            target_id.id(),
            Some(&name),
            Action::Updated,
            &context,
            format!("Remote target '{name}' updated"),
        )?;
        state.append_history(
            MemoryHistoryValue::RemoteTarget(target.clone()),
            StorageHistoryOperation::Update,
            &context,
        )?;
        Ok(StorageMutationOutcome::committed(target, receipt))
    }

    async fn delete_remote_target(
        &self,
        request: StorageRemoteTargetDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        let (target_id, context) = request.into_parts();
        let mut state = self.state.write().await?;
        let Some(target) = state.remote_targets.get(&target_id.id()).cloned() else {
            return Ok(StorageMutationOutcome::unchanged(()));
        };
        state.ensure_audited_history_capacity(1)?;
        let (_, _, name, _) = target.clone().into_parts();
        let receipt = state.append_simple_event(
            EntityType::RemoteTarget,
            target_id.id(),
            Some(&name),
            Action::Deleted,
            &context,
            format!("Remote target '{name}' deleted"),
        )?;
        state.append_history(
            MemoryHistoryValue::RemoteTarget(target),
            StorageHistoryOperation::Delete,
            &context,
        )?;
        state.remote_targets.remove(&target_id.id());
        Ok(StorageMutationOutcome::committed((), receipt))
    }

    async fn record_remote_target_invocation(
        &self,
        request: StorageRemoteTargetInvocation,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        let (target_id, task_id, subject_type, subject_id, context) = request.into_parts();
        let mut state = self.state.write().await?;
        let target = state
            .remote_targets
            .get(&target_id.id())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!("Remote target {} was not found", target_id.id()))
            })?;
        let (_, _, name, _) = target.into_parts();
        let receipt = state.append_simple_event(
            EntityType::RemoteTarget,
            target_id.id(),
            Some(&name),
            Action::Invoked,
            &context,
            format!(
                "Remote target '{name}' invoked for {} {} by task {}",
                subject_type.as_str(),
                subject_id.id(),
                task_id.id()
            ),
        )?;
        Ok(StorageMutationOutcome::committed((), receipt))
    }
}

#[async_trait]
impl TaskQueueStorage for MemoryStorage {
    async fn lookup_task_submission(
        &self,
        lookup: TaskSubmissionLookup,
    ) -> Result<TaskSubmissionResolution, StorageError> {
        self.state.read().await?.receipt_lookup(&lookup)
    }

    async fn activate_task_submission(
        &self,
        request: ProtectedTaskAdmission,
    ) -> Result<TaskActivationOutcome, StorageError> {
        self.activate_receipt(request).await
    }

    async fn create_task(
        &self,
        request: StorageTaskCreateRequest,
    ) -> Result<StorageTaskSubmissionOutcome, StorageError> {
        if request.kind() == StorageTaskKind::ArchiveQuery {
            return Err(StorageError::invalid_input(
                "Archive query admission requires an original source capture",
            ));
        }
        let mut guard = self.state.write().await?;
        let mut state = guard.clone();
        let outcome = state.create_task_on(request, None)?;
        *guard = state;
        Ok(outcome)
    }

    async fn get_task_access(&self, task_id: TaskId) -> Result<StorageTaskAccess, StorageError> {
        let state = self.state.read().await?;
        state.require_task_details(task_id)?;
        let task = state.tasks.get(&task_id.id()).ok_or_else(|| {
            StorageError::not_found(format!("Task {} was not found", task_id.id()))
        })?;
        let owner_group_id = task.submitted_by.and_then(|principal_id| {
            state
                .service_accounts
                .get(&principal_id.id())
                .map(StorageServiceAccount::owner_group_id)
        });
        Ok(StorageTaskAccess::new(
            state.task_discovery_projection(task)?,
            owner_group_id,
        ))
    }

    async fn task_review_cutoff(&self) -> Result<DateTime<Utc>, StorageError> {
        let _state = self.state.read().await?;
        Ok(Utc::now())
    }

    async fn acknowledge_tasks(&self, targets: Vec<StorageTaskReview>) -> Result<(), StorageError> {
        let mut state = self.state.write().await?;
        for target in &targets {
            if !state.task_details_visible(target.id())
                || target.identity() != Some(state.task_identity(target.id())?)
            {
                return Err(StorageError::conflict("Task changed during review"));
            }
            let current = state
                .tasks
                .get(&target.id().id())
                .filter(|task| task.deleted_at.is_none());
            if !current.is_some_and(|task| {
                task.submitted_by == target.submitted_by()
                    && task.kind == target.kind()
                    && task.finished_at == Some(target.finished_at())
                    && task.status.is_terminal()
            }) {
                return Err(StorageError::conflict("Task changed during review"));
            }
        }
        let now = Utc::now();
        for target in targets {
            state
                .tasks
                .get_mut(&target.id().id())
                .expect("checked under write lock")
                .control
                .record_acknowledgement(now);
        }
        Ok(())
    }

    async fn list_tasks(
        &self,
        query: StorageTaskListQuery,
    ) -> Result<StoragePage<StorageTask>, StorageError> {
        let search = query.search().cloned().unwrap_or_default();
        let excluded_kind = query.excluded_kind();
        let (submitted_by, kind, status, options) = query.into_parts();
        let state = self.state.read().await?;
        let rows = state
            .tasks
            .values()
            .filter(|task| task.deleted_at.is_none())
            .filter(|task| state.task_details_visible(task.id))
            .filter(|task| submitted_by.is_none_or(|value| task.submitted_by == Some(value)))
            .filter(|task| kind.is_none_or(|value| task.kind == value))
            .filter(|task| excluded_kind != Some(task.kind))
            .filter(|task| status.is_none_or(|value| task.status == value))
            .map(|task| state.task_discovery_projection(task))
            .collect::<Result<Vec<_>, _>>()?;
        page(
            rows.into_iter()
                .filter(|task| search.matches(task))
                .collect(),
            &options,
        )
    }

    async fn list_task_events(
        &self,
        query: StorageTaskChildListQuery,
    ) -> Result<StoragePage<StorageTaskEvent>, StorageError> {
        let (target, options) = query.into_parts();
        let task_id = target.id();
        let state = self.state.read().await?;
        if !state.matches_read_target(target)? {
            return Err(StorageError::not_found("Task not found"));
        }
        state.require_task_details(task_id)?;
        if !state.tasks.contains_key(&task_id.id()) {
            return Err(StorageError::not_found(format!(
                "Task {} was not found",
                task_id.id()
            )));
        }
        page(
            state
                .task_events
                .get(&task_id.id())
                .into_iter()
                .flatten()
                .filter(|event| {
                    event
                        .logical_identity()
                        .and_then(|evidence| evidence.task_reference("/entity_id"))
                        == state.task_identity(task_id).ok()
                })
                .cloned()
                .collect(),
            &options,
        )
    }

    async fn list_import_task_results(
        &self,
        query: StorageTaskChildListQuery,
    ) -> Result<StoragePage<StorageImportTaskResult>, StorageError> {
        let (target, options) = query.into_parts();
        let task_id = target.id();
        let state = self.state.read().await?;
        if !state.matches_read_target(target)? {
            return Err(StorageError::not_found("Task not found"));
        }
        state.require_task_details(task_id)?;
        if !state.tasks.contains_key(&task_id.id()) {
            return Err(StorageError::not_found(format!(
                "Task {} was not found",
                task_id.id()
            )));
        }
        page(
            state.import_task_results.for_task(task_id).to_vec(),
            &options,
        )
    }

    async fn list_export_output_summaries(
        &self,
        task_ids: Vec<TaskId>,
    ) -> Result<Vec<StorageExportOutputSummary>, StorageError> {
        let state = self.state.read().await?;
        let now = Utc::now();
        task_ids
            .into_iter()
            .filter(|task_id| state.task_outputs_visible(*task_id))
            .filter_map(|task_id| state.export_outputs.get(&task_id.id()))
            .filter(|output| output.output_expires_at() > now)
            .map(export_output_summary)
            .collect()
    }

    async fn list_backup_output_summaries(
        &self,
        task_ids: Vec<TaskId>,
    ) -> Result<Vec<StorageBackupOutputSummary>, StorageError> {
        let state = self.state.read().await?;
        let now = Utc::now();
        task_ids
            .into_iter()
            .filter(|task_id| state.task_outputs_visible(*task_id))
            .filter_map(|task_id| state.backup_outputs.get(&task_id.id()))
            .filter(|output| output.output_expires_at() > now)
            .map(backup_output_summary)
            .collect()
    }

    async fn get_export_output_summary(
        &self,
        task_id: TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageExportOutputSummary>, StorageError> {
        let state = self.state.read().await?;
        if !state.task_outputs_visible(task_id) {
            return Ok(StorageTaskOutputLookup::Missing);
        }
        let Some(output) = state.export_outputs.get(&task_id.id()) else {
            return Ok(StorageTaskOutputLookup::Missing);
        };
        if output.output_expires_at() <= Utc::now() {
            return Ok(StorageTaskOutputLookup::Expired {
                expires_at: output.output_expires_at(),
            });
        }
        Ok(StorageTaskOutputLookup::Available(export_output_summary(
            output,
        )?))
    }

    async fn get_backup_output_summary(
        &self,
        task_id: TaskId,
    ) -> Result<StorageTaskOutputLookup<StorageBackupOutputSummary>, StorageError> {
        let state = self.state.read().await?;
        if !state.task_outputs_visible(task_id) {
            return Ok(StorageTaskOutputLookup::Missing);
        }
        let Some(output) = state.backup_outputs.get(&task_id.id()) else {
            return Ok(StorageTaskOutputLookup::Missing);
        };
        if output.output_expires_at() <= Utc::now() {
            return Ok(StorageTaskOutputLookup::Expired {
                expires_at: output.output_expires_at(),
            });
        }
        Ok(StorageTaskOutputLookup::Available(backup_output_summary(
            output,
        )?))
    }

    async fn get_export_output(
        &self,
        target: StorageTaskReadTarget,
    ) -> Result<StorageTaskOutputLookup<StorageExportOutput>, StorageError> {
        let state = self.state.read().await?;
        let task_id = target.id();
        if !state.matches_read_target(target)? || !state.task_outputs_visible(task_id) {
            return Ok(StorageTaskOutputLookup::Missing);
        }
        let Some(output) = state.export_outputs.get(&task_id.id()) else {
            return Ok(StorageTaskOutputLookup::Missing);
        };
        if output.output_expires_at() <= Utc::now() {
            return Ok(StorageTaskOutputLookup::Expired {
                expires_at: output.output_expires_at(),
            });
        }
        Ok(StorageTaskOutputLookup::Available(output.clone()))
    }

    async fn get_backup_output(
        &self,
        target: StorageTaskReadTarget,
    ) -> Result<StorageTaskOutputLookup<StorageBackupOutput>, StorageError> {
        let state = self.state.read().await?;
        let task_id = target.id();
        if !state.matches_read_target(target)? || !state.task_outputs_visible(task_id) {
            return Ok(StorageTaskOutputLookup::Missing);
        }
        let Some(output) = state.backup_outputs.get(&task_id.id()) else {
            return Ok(StorageTaskOutputLookup::Missing);
        };
        if output.output_expires_at() <= Utc::now() {
            return Ok(StorageTaskOutputLookup::Expired {
                expires_at: output.output_expires_at(),
            });
        }
        Ok(StorageTaskOutputLookup::Available(output.clone()))
    }
}

#[async_trait]
impl TaskExecutionStorage for MemoryStorage {
    async fn get_schema_profile_output(
        &self,
        task_id: TaskId,
    ) -> Result<
        StorageTaskOutputLookup<hubuum_storage_core::StorageSchemaProfileArtifact>,
        StorageError,
    > {
        let state = self.state.read().await?;
        if !state.task_outputs_visible(task_id) {
            return Ok(StorageTaskOutputLookup::Missing);
        }
        Ok(match state.schema_profile_outputs.get(&task_id.id()) {
            Some(output) if output.expires_at() <= Utc::now() => StorageTaskOutputLookup::Expired {
                expires_at: output.expires_at(),
            },
            Some(output) => StorageTaskOutputLookup::Available(output.clone()),
            None => StorageTaskOutputLookup::Missing,
        })
    }
    async fn purge_expired_schema_profile_outputs(&self) -> Result<usize, StorageError> {
        let mut state = self.state.write().await?;
        state.sweep_expired_outputs(StorageTaskKind::SchemaProfiling)
    }

    async fn request_task_cancellation(
        &self,
        request: StorageTaskCancellationRequest,
    ) -> Result<StorageTaskCancellationOutcome, StorageError> {
        self.request_cancellation(request).await
    }

    async fn admit_task_execution(
        &self,
        request: StorageTaskExecutionAdmission,
    ) -> Result<StorageTaskExecutionObservation, StorageError> {
        self.admit_execution(request).await
    }

    async fn poll_task_execution(
        &self,
        lease: StorageTaskLease,
    ) -> Result<StorageTaskExecutionObservation, StorageError> {
        self.poll_execution(lease).await
    }

    async fn acknowledge_task_stop(
        &self,
        lease: StorageTaskLease,
    ) -> Result<StorageTask, StorageError> {
        self.acknowledge_stop(lease).await
    }

    async fn begin_remote_dispatch(
        &self,
        request: StorageTaskRemoteDispatch,
    ) -> Result<(), StorageError> {
        self.begin_dispatch(request).await
    }

    async fn wait_task(
        &self,
        request: StorageTaskWaitRequest,
    ) -> Result<StorageTaskWait, StorageError> {
        self.enter_wait(request).await
    }

    async fn resume_task(
        &self,
        request: StorageTaskResumeRequest,
    ) -> Result<StorageTaskResumeOutcome, StorageError> {
        self.resume_wait(request).await
    }

    async fn claim_next_task(
        &self,
        request: hubuum_storage_core::StorageTaskClaimRequest,
    ) -> Result<Option<StorageTaskClaim>, StorageError> {
        let mut state = self.state.write().await?;
        if !state
            .application_control
            .is_released_for(&state.deletion_control)
            || state.restore_coordinator.maintenance_state() != MaintenanceState::Normal
        {
            return Ok(None);
        }
        state.task_capacity = state.task_accounting_snapshot()?;
        let now = Utc::now();
        if request.kinds().contains(StorageTaskKind::ArchiveQuery) {
            state.resume_due_archive_wait(task_waits::ArchiveWaitQueue::Retrieval, now)?;
        }
        if request.kinds().contains(StorageTaskKind::HistoryExpiry)
            && let Some(destination) = request.warm_archive_destination()
        {
            state.resume_due_archive_wait(
                task_waits::ArchiveWaitQueue::Retirement(destination),
                now,
            )?;
        }
        let Some(selection) = state.select_scheduled_task(request, now)? else {
            return Ok(None);
        };
        let task_id = selection.id();
        let continuation = state.history_archive.claim_continuation(&state, task_id)?;
        let effective_checkpoint = continuation
            .as_ref()
            .and_then(|saved| saved.checkpoint.as_ref())
            .or(state.tasks[&task_id.id()].checkpoint.as_ref());
        let retired =
            state
                .history_archive
                .retired_task_source(&state, task_id, effective_checkpoint)?;
        // A restored checkpoint also consumes resident capacity. The claim,
        // deadline and scheduling turn must roll back together if it cannot fit.
        let mut guard = state;
        // A failed first-claim audit must roll back the scheduler turn, lease
        // and capacity charge even when there is no archive continuation.
        let selected = &guard.tasks[&task_id.id()];
        let first_expiry_claim =
            selected.kind == StorageTaskKind::HistoryExpiry && selected.attempt_count == 0;
        let mut staged = (continuation.is_some() || first_expiry_claim).then(|| guard.clone());
        let state = staged.as_mut().unwrap_or(&mut guard);
        let expires_at = now
            .checked_add_signed(Duration::milliseconds(
                request.lease_duration().milliseconds(),
            ))
            .ok_or_else(|| StorageError::invalid_input("Task lease duration is too large"))?;
        let attempt_count = state.tasks[&task_id.id()]
            .attempt_count
            .checked_add(1)
            .ok_or_else(|| StorageError::internal("Task attempt count exhausted"))?;
        state.charge_task_claim(task_id)?;
        let claim_token = Uuid::new_v4().to_string();
        let fence = state.application_control.fence();
        let task = state
            .tasks
            .get_mut(&task_id.id())
            .expect("selected task remains present");
        task.status = StorageTaskStatus::Validating;
        task.started_at.get_or_insert(now);
        task.updated_at = now;
        task.lease_expires_at = Some(expires_at);
        task.attempt_count = attempt_count;
        task.claim_token = Some(claim_token.clone());
        task.execution_fence = Some(fence);
        if let Some(saved) = continuation {
            task.control.cap_deadline(saved.deadline);
            task.checkpoint = saved.checkpoint;
            state.account_task_checkpoint(task_id)?;
        }
        let projection = state.projected_task(task_id)?;
        state
            .task_capacity
            .scheduler
            .assign_worker(request.worker(), task_id, claim_token.clone());
        let lease = StorageTaskLease::new(task_id, StorageTaskClaimToken::new(claim_token))
            .with_execution_fence(fence);
        let lease = match retired {
            Some(source) => lease.with_retired_warm_source(source),
            None => lease,
        };
        state.append_task_event_record(
            task_id,
            StorageTaskEventInput::new(
                StorageTaskStatus::Validating.as_str(),
                "Task claimed for validation",
            ),
        )?;
        if first_expiry_claim {
            state.append_expiry_run_event(&projection, HistoryExpiryRunTransition::Started, now)?;
        }
        let claim = StorageTaskClaim::try_new(projection, lease).map_err(invalid_contract_value)?;
        state.task_capacity.scheduler.commit_selection(selection);
        if let Some(recovered) = staged {
            *guard = recovered;
        }
        Ok(Some(claim))
    }

    async fn renew_task_lease(
        &self,
        lease: StorageTaskLease,
        lease_duration: StorageTaskLeaseDuration,
    ) -> Result<bool, StorageError> {
        let mut state = self.state.write_lease().await;
        let now = Utc::now();
        let Some(task) = state.tasks.get_mut(&lease.task_id().id()) else {
            return Ok(false);
        };
        if !task.status.is_active() || !task.lease_matches(&lease) {
            return Ok(false);
        }
        task.lease_expires_at = Some(
            now.checked_add_signed(Duration::milliseconds(lease_duration.milliseconds()))
                .ok_or_else(|| StorageError::invalid_input("Task lease duration is too large"))?,
        );
        task.updated_at = now;
        let expires = task.lease_expires_at.expect("renewed lease");
        state.task_capacity.scheduler.renew_worker(&lease, expires);
        Ok(true)
    }

    async fn recover_expired_task_leases(
        &self,
        batch_size: usize,
    ) -> Result<Vec<StorageTask>, StorageError> {
        if batch_size == 0 {
            return Ok(Vec::new());
        }
        let mut guard = self.state.write_control().await;
        let now = Utc::now();
        let task_ids = guard
            .tasks
            .values()
            .filter(|task| {
                (task.status.is_active()
                    && task
                        .lease_expires_at
                        .is_none_or(|expires_at| expires_at <= now))
                    || (matches!(
                        task.status,
                        StorageTaskStatus::Queued | StorageTaskStatus::Waiting
                    ) && task
                        .control
                        .deadline()
                        .is_some_and(|deadline| deadline <= now))
                    || (task.status == StorageTaskStatus::Queued
                        && task.receipt_admission.as_ref().is_some_and(|admission| {
                            admission.activated.is_none()
                                && admission.ticket.protection_deadline() <= now
                        }))
            })
            .take(batch_size)
            .map(|task| task.id)
            .collect::<Vec<_>>();
        guard.event_sequences.after(task_ids.len())?;
        // One task event per lease does not cover a required lifecycle audit.
        // Stage the whole batch once so a later refusal also rolls back earlier
        // settlements, without copying the backend on idle recovery polls.
        let audited_stop = task_ids.iter().any(|id| {
            let task = &guard.tasks[&id.id()];
            task.requires_stop_audit() && task.control.stop_reason(now).is_some()
        });
        let mut staged = audited_stop.then(|| guard.clone());
        let state = staged.as_mut().unwrap_or(&mut guard);
        state.task_capacity = state.task_accounting_snapshot()?;
        let mut recovered = Vec::with_capacity(task_ids.len());
        for task_id in task_ids {
            if state
                .tasks
                .get(&task_id.id())
                .is_some_and(|task| task.control.stop_reason(now).is_some())
            {
                recovered.push(state.finish_stopped_task_in_place(task_id, now, None)?);
                continue;
            }
            let has_schema_work = state.schema_work.contains_key(&task_id.id());
            let results = state.import_task_results.for_task(task_id);
            let processed = results
                .iter()
                .filter(|result| result.outcome() != "unattempted")
                .count() as i32;
            let failed = results
                .iter()
                .filter(|result| matches!(result.outcome(), "failed" | "stale_revision"))
                .count() as i32;
            let task = state
                .tasks
                .get_mut(&task_id.id())
                .expect("selected task remains present");
            if (task.kind == StorageTaskKind::SchemaValidation && has_schema_work)
                || task.kind == StorageTaskKind::HistoryExpiry
                || task.kind == StorageTaskKind::ArchiveQuery
            {
                task.status = StorageTaskStatus::Queued;
                task.lease_expires_at = None;
                task.claim_token = None;
                task.updated_at = now;
                recovered.push(state.projected_task(task_id)?);
                state.append_task_event_record(
                    task_id,
                    StorageTaskEventInput::new(
                        "queued",
                        "Work requeued after lease expiry using its durable task state",
                    ),
                )?;
                continue;
            }
            let completed_import = task.kind == StorageTaskKind::Import
                && processed > 0
                && processed == task.progress.total();
            task.status = if completed_import && failed == 0 {
                StorageTaskStatus::Succeeded
            } else if completed_import && processed > failed {
                StorageTaskStatus::PartiallySucceeded
            } else {
                StorageTaskStatus::Failed
            };
            if task.kind == StorageTaskKind::Import {
                task.progress = StorageTaskProgress::try_new(
                    task.progress.total(),
                    processed,
                    processed - failed,
                    failed,
                )
                .map_err(invalid_contract_value)?;
            }
            let status = task.status;
            let summary = if completed_import {
                "Recovered completed import from durable item results"
            } else {
                "Task worker lease expired"
            };
            task.summary = Some(summary.to_string());
            task.finished_at = Some(now);
            task.request_payload = None;
            task.request_redacted_at = Some(now);
            task.lease_expires_at = None;
            task.claim_token = None;
            task.checkpoint = None;
            task.wait_token = None;
            task.updated_at = now;
            recovered.push(state.projected_task(task_id)?);
            state.append_task_event_record(
                task_id,
                StorageTaskEventInput::new(status.as_str(), summary),
            )?;
        }
        let unsettled: Vec<_> = state
            .tasks
            .values()
            .filter(|task| task.status.is_terminal() && !task.recovery_unavailable)
            .filter(|task| {
                state
                    .task_identity(task.id)
                    .ok()
                    .and_then(|identity| state.task_control.receipt_for_task(identity))
                    .is_some_and(|receipt| {
                        matches!(receipt.outcome(), TaskReceiptOutcome::MayExecute)
                    })
            })
            .take(
                batch_size
                    .saturating_sub(recovered.len())
                    .min(TaskPurgeBudget::MAX_ROWS as usize),
            )
            .map(|task| task.id)
            .collect();
        let mut bytes = 0_u64;
        for id in unsettled {
            let size = state.tasks[&id.id()].detail_bytes()?;
            if size > TaskPurgeBudget::MAX_BYTES || bytes + size > TaskPurgeBudget::MAX_BYTES {
                break;
            }
            state.settle_task_receipt(id)?;
            bytes += size;
            recovered.push(state.projected_task(id)?);
        }
        state.task_capacity = state.task_accounting_snapshot()?;
        if let Some(committed) = staged {
            *guard = committed;
        }
        Ok(recovered)
    }

    async fn append_task_event(&self, event: StorageTaskEventAppend) -> Result<(), StorageError> {
        let (lease, event) = event.into_parts();
        let mut state = self.state.write().await?;
        state.ensure_task_lease_current(&lease)?;
        let task = state
            .tasks
            .get(&lease.task_id().id())
            .ok_or_else(invalid_task_lease)?;
        if !task.status.is_active() || !task.lease_matches(&lease) {
            return Err(invalid_task_lease());
        }
        state.append_task_event_record(lease.task_id(), event)
    }

    async fn update_task_state(
        &self,
        update: StorageTaskActiveUpdate,
    ) -> Result<StorageTask, StorageError> {
        let (lease, status, summary, counts, started_at) = update.into_parts();
        let mut state = self.state.write().await?;
        state.ensure_task_lease_current(&lease)?;
        let now = Utc::now();
        let task = state
            .tasks
            .get_mut(&lease.task_id().id())
            .ok_or_else(invalid_task_lease)?;
        if !task.status.is_active() || !task.lease_matches(&lease) {
            return Err(invalid_task_lease());
        }
        task.status = status.as_status();
        task.summary = summary;
        task.progress = StorageTaskProgress::try_new(
            task.progress.total(),
            counts.processed(),
            counts.succeeded(),
            counts.failed(),
        )
        .map_err(invalid_contract_value)?;
        task.started_at = started_at.or(task.started_at).or(Some(now));
        task.updated_at = now;
        let projection = state.projected_task(lease.task_id())?;
        state.task_capacity = state.task_accounting_snapshot()?;
        Ok(projection)
    }

    async fn complete_task(
        &self,
        completion: StorageTaskCompletion,
    ) -> Result<StorageTask, StorageError> {
        let (update, event, payload) = completion.into_parts();
        let expected_kind = payload.task_kind();
        let produces_output = !matches!(
            &payload,
            StorageTaskCompletionPayload::Import
                | StorageTaskCompletionPayload::HistoryExpiry
                | StorageTaskCompletionPayload::Reindex
                | StorageTaskCompletionPayload::SchemaValidation
        );
        let (lease, status, summary, counts, started_at) = update.into_parts();
        let publishes_archive = matches!(payload, StorageTaskCompletionPayload::ArchiveQuery(_));
        let mut guard = match &payload {
            StorageTaskCompletionPayload::ArchiveQuery(output) => {
                self.state.write_history_archive(output.permit()).await?
            }
            _ => self.state.write().await?,
        };
        guard.ensure_task_lease_current(&lease)?;
        guard.require_task_details(lease.task_id())?;
        if produces_output {
            guard.require_task_outputs(lease.task_id())?;
        }
        let mut state = guard.clone();
        let stored = state
            .tasks
            .get(&lease.task_id().id())
            .ok_or_else(invalid_task_lease)?;
        if stored.kind != expected_kind {
            return Err(StorageError::invalid_input(format!(
                "Task completion kind '{}' does not match stored task kind '{}'",
                expected_kind.as_str(),
                stored.kind.as_str()
            )));
        }
        if !stored.status.is_active() || !stored.lease_matches(&lease) {
            return Err(invalid_task_lease());
        }
        let phase = stored.control.phase();
        let now = Utc::now();
        if stored.control.stop_reason(now).is_some() {
            if let StorageTaskCompletionPayload::RemoteCall(artifact) = payload {
                state.store_remote_call_result(lease.task_id(), artifact, now, phase)?;
                state.account_task_output(lease.task_id())?;
            }
            let stopped = state.finish_worker_stop(lease.task_id(), now)?;
            *guard = state;
            return Ok(stopped);
        }
        if stored.kind == StorageTaskKind::HistoryExpiry {
            let evidence = state
                .logical_identities
                .record(StorageIdentityTarget::Task(lease.task_id()))?;
            let projected = stored.projection()?;
            let removed = if hubuum_storage_core::HistoryWarmArchiveTask::from_task(
                &projected, &evidence,
            )?
            .is_some()
            {
                if state
                    .history_archive
                    .retired_task_source(&state, lease.task_id(), projected.checkpoint())?
                    .is_none()
                {
                    return Err(StorageError::conflict(
                        "Warm archive task lacks its exact source removal receipt",
                    ));
                }
                1
            } else {
                let checkpoint = HistoryExpiryTaskCheckpoint::from_task(&projected, &evidence)
                    .map_err(invalid_contract_value)?;
                checkpoint
                    .validate_completion(&state.history_lifecycle_snapshot()?)
                    .map_err(invalid_contract_value)?;
                if !checkpoint.finished() {
                    return Err(StorageError::invalid_input(
                        "History expiry task cannot complete while its admitted batch remains pending",
                    ));
                }
                checkpoint.removed_count() as i32
            };
            if status.as_status() != StorageTaskStatus::Succeeded
                || counts.processed() != removed
                || counts.succeeded() != removed
                || counts.failed() != 0
            {
                return Err(StorageError::invalid_input(
                    "History expiry completion counts differ from exact receipts",
                ));
            }
            state.append_expiry_run_event(
                &projected,
                HistoryExpiryRunTransition::Completed,
                now,
            )?;
        }
        match payload {
            StorageTaskCompletionPayload::ArchiveQuery(output) => {
                if status.as_status() != StorageTaskStatus::Succeeded {
                    return Err(StorageError::invalid_input(
                        "Only a successful archive task can publish a result",
                    ));
                }
                let expires = state.publish_archive_task_result(&lease, &output)?;
                state
                    .tasks
                    .get_mut(&lease.task_id().id())
                    .and_then(|t| t.metadata.as_mut())
                    .ok_or_else(|| {
                        StorageError::conflict("Archive task discovery metadata is unavailable")
                    })?
                    .record_archive_result(expires)
                    .map_err(invalid_contract_value)?;
            }
            StorageTaskCompletionPayload::Import
            | StorageTaskCompletionPayload::HistoryExpiry
            | StorageTaskCompletionPayload::Reindex
            | StorageTaskCompletionPayload::SchemaValidation => {}
            StorageTaskCompletionPayload::RemoteCall(artifact) => {
                state.store_remote_call_result(lease.task_id(), artifact, now, phase)?;
            }
            StorageTaskCompletionPayload::SchemaProfiling(artifact) => {
                let task = state
                    .tasks
                    .get_mut(&lease.task_id().id())
                    .expect("validated task");
                task.metadata
                    .get_or_insert_with(|| {
                        StorageTaskMetadata::unknown(StorageTaskKind::SchemaProfiling)
                    })
                    .record_schema_profile(artifact.expires_at())
                    .map_err(invalid_contract_value)?;
                state.capture_task_output(lease.task_id());
                state
                    .schema_profile_outputs
                    .insert(lease.task_id().id(), artifact);
            }
            StorageTaskCompletionPayload::Export(artifact) => {
                let (identity, content, report, output_expires_at, durations) =
                    artifact.into_parts(now)?;
                let (template_name, content_type) = identity.into_parts();
                let (json_output, text_output, proof) = content.into_parts();
                let reference = proof
                    .as_ref()
                    .map(|proof| state.publish_task_artifact(&lease, proof, output_expires_at))
                    .transpose()?;
                let (metadata, warnings, warning_count, truncated) = report.into_parts();
                let output = StorageExportOutput::builder(
                    lease.task_id(),
                    content_type,
                    metadata,
                    warnings,
                    output_expires_at,
                    now,
                )
                .template_name(template_name)
                .output(json_output, text_output)
                .artifact_reference(reference)
                .warning_state(warning_count, truncated)
                .durations(durations)
                .try_build()
                .map_err(invalid_contract_value)?;
                let output_id = state
                    .export_output_ids
                    .values()
                    .copied()
                    .max()
                    .unwrap_or(0)
                    .checked_add(1)
                    .ok_or_else(|| StorageError::internal("Export output identifier overflow"))?;
                state
                    .export_output_ids
                    .insert(lease.task_id().id(), output_id);
                let task = state
                    .tasks
                    .get_mut(&lease.task_id().id())
                    .expect("validated task");
                {
                    let metadata = task.metadata.get_or_insert_with(|| {
                        StorageTaskMetadata::unknown(StorageTaskKind::Export)
                    });
                    metadata
                        .record_export(warning_count, truncated, output_expires_at)
                        .map_err(invalid_contract_value)?;
                }
                state.capture_task_output(lease.task_id());
                state.export_outputs.insert(lease.task_id().id(), output);
            }
            StorageTaskCompletionPayload::Backup(artifact) => {
                let (document, byte_size, sha256, output_expires_at) = artifact.into_parts(now)?;
                let output = match document {
                    StorageBackupTaskContent::Verified(proof) => {
                        let reference =
                            state.publish_task_artifact(&lease, &proof, output_expires_at)?;
                        StorageBackupOutput::from_reference(
                            lease.task_id(),
                            reference,
                            byte_size,
                            sha256,
                            output_expires_at,
                            now,
                        )
                    }
                    StorageBackupTaskContent::Inline(document) => StorageBackupOutput::try_new(
                        lease.task_id(),
                        document,
                        byte_size,
                        sha256,
                        output_expires_at,
                        now,
                    ),
                }
                .map_err(invalid_contract_value)?;
                let task = state
                    .tasks
                    .get_mut(&lease.task_id().id())
                    .expect("validated task");
                {
                    let metadata = task.metadata.get_or_insert_with(|| {
                        StorageTaskMetadata::unknown(StorageTaskKind::Backup)
                    });
                    metadata
                        .record_backup(output_expires_at)
                        .map_err(invalid_contract_value)?;
                }
                state.capture_task_output(lease.task_id());
                state.backup_outputs.insert(lease.task_id().id(), output);
            }
        }
        if produces_output {
            state.account_task_output(lease.task_id())?;
        }
        let task = state
            .tasks
            .get_mut(&lease.task_id().id())
            .expect("validated task remains present");
        task.status = status.as_status();
        task.summary = summary;
        task.progress = StorageTaskProgress::try_new(
            task.progress.total(),
            counts.processed(),
            counts.succeeded(),
            counts.failed(),
        )
        .map_err(invalid_contract_value)?;
        task.started_at = started_at.or(task.started_at).or(Some(now));
        task.finished_at = Some(now);
        task.request_payload = None;
        task.request_redacted_at = Some(now);
        task.lease_expires_at = None;
        task.claim_token = None;
        task.checkpoint = None;
        task.wait_token = None;
        task.updated_at = now;
        let projection = state.projected_task(lease.task_id())?;
        state.task_capacity = state.task_accounting_snapshot()?;
        state.append_task_event_record(lease.task_id(), event)?;
        if publishes_archive {
            let original = guard
                .tasks
                .get(&lease.task_id().id())
                .ok_or_else(invalid_task_lease)?;
            if !original.lease_matches(&lease) || original.control.stop_reason(Utc::now()).is_some()
            {
                return Err(StorageError::conflict(
                    "Archive execution stopped during publication",
                ));
            }
        }
        *guard = state;
        Ok(projection)
    }

    async fn fail_task(&self, failure: StorageTaskFailure) -> Result<StorageTask, StorageError> {
        let (lease, summary, event) = failure.into_parts();
        let mut guard = self.state.write_control().await;
        let mut state = guard.clone();
        let now = Utc::now();
        let task = state
            .tasks
            .get_mut(&lease.task_id().id())
            .ok_or_else(invalid_task_lease)?;
        if !task.status.is_active() || !task.lease_matches(&lease) {
            return Err(invalid_task_lease());
        }
        if task.control.stop_reason(now).is_some() {
            let stopped = state.finish_worker_stop(lease.task_id(), now)?;
            *guard = state;
            return Ok(stopped);
        }
        task.status = StorageTaskStatus::Failed;
        task.summary = Some(summary);
        // Expiry counts describe durable removals, even when execution fails.
        if task.kind != StorageTaskKind::HistoryExpiry {
            task.progress = StorageTaskProgress::try_new(
                task.progress.total(),
                task.progress.processed().max(1),
                task.progress.succeeded(),
                1,
            )
            .map_err(invalid_contract_value)?;
        }
        task.started_at = task.started_at.or(Some(now));
        task.finished_at = Some(now);
        task.request_payload = None;
        task.request_redacted_at = Some(now);
        task.lease_expires_at = None;
        task.claim_token = None;
        task.checkpoint = None;
        task.wait_token = None;
        task.updated_at = now;
        let projection = state.projected_task(lease.task_id())?;
        if let Some(work) = state.schema_work.get(&lease.task_id().id()) {
            let epoch = state
                .schema_epochs
                .get(&work.target().class_id().id())
                .copied()
                .unwrap_or(0);
            state
                .schema_work
                .get_mut(&lease.task_id().id())
                .expect("schema work exists")
                .finish(StorageSchemaWorkStatus::Failed, epoch);
        }
        if HistoryExpiryRunTransition::applies_to(&projection) {
            let original = guard.projected_task(lease.task_id())?;
            state.append_expiry_run_event(&original, HistoryExpiryRunTransition::Failed, now)?;
        }
        if projection.kind() == StorageTaskKind::ArchiveQuery {
            let evidence = state
                .logical_identities
                .record(StorageIdentityTarget::Task(lease.task_id()))?;
            if let Some(event) = evidence.archive_request_failed_event(now)? {
                state.append_archive_request_event(event)?;
            }
        }
        state.append_task_event_record(lease.task_id(), event)?;
        *guard = state;
        Ok(projection)
    }

    async fn purge_expired_export_outputs(&self) -> Result<usize, StorageError> {
        let mut state = self.state.write().await?;
        state.sweep_expired_outputs(StorageTaskKind::Export)
    }

    async fn purge_expired_backup_outputs(&self) -> Result<usize, StorageError> {
        let mut state = self.state.write().await?;
        state.sweep_expired_outputs(StorageTaskKind::Backup)
    }
}

#[async_trait]
impl BackupSnapshotStorage for MemoryStorage {
    async fn capture_backup_replay(
        &self,
        include_history: bool,
        budget: StorageBackupBudget,
    ) -> Result<StorageBackupReplay, StorageError> {
        let state = self.state.read().await?.clone();
        StorageBackupReplay::from_snapshot(
            crate::backup::capture(&state, include_history, self.schema_limits, budget)?,
            budget,
        )
    }
}

#[async_trait]
impl RestoreStorage for MemoryStorage {
    async fn stage_restore_artifact(
        &self,
        request: StorageRestoreStageArtifact,
    ) -> Result<StorageRestoreStatus, StorageError> {
        let (initiator, artifact, capability_hash, validation_summary, expires_at) =
            request.into_parts();
        let mut state = self.state.write_control().await;
        let now = Utc::now();
        let mut active = 0;
        let mut principal_active = 0;
        for record in state.restore_jobs.values() {
            let summary = record.job.summary();
            if summary.status() == StorageRestoreJobStatus::Confirmed
                || (summary.status() == StorageRestoreJobStatus::Validated
                    && summary.timestamps().expires_at() > now)
            {
                active += 1;
                if summary.initiator().principal_id() == initiator.principal_id()
                    && (initiator.principal_id().is_some() || summary.initiator() == &initiator)
                {
                    principal_active += 1;
                }
            }
        }
        StorageRestoreStageArtifact::check_capacity(active, principal_active)?;
        let logical_identity = state
            .logical_identities
            .restore_requester(initiator.clone().into_parts().principal_id());
        let id = RestoreJobId::new(state.restore_job_ids.next()?)
            .map_err(|error| StorageError::internal(error.to_string()))?;
        let timestamps = StorageRestoreTimestamps::try_new(expires_at, None, None, now, now)
            .map_err(invalid_contract_value)?;
        let summary = StorageRestoreJobSummary::try_new(
            id,
            StorageRestoreJobStatus::Validated,
            initiator,
            artifact.summary().clone(),
            None,
            timestamps,
        )
        .map_err(invalid_contract_value)?;
        let job = StorageRestoreArtifactJob::try_new(
            summary.clone(),
            Some(artifact),
            capability_hash.clone(),
        )
        .map_err(invalid_contract_value)?;
        state.restore_job_ids.observe(id.id());
        state.restore_jobs.insert(
            id.id(),
            MemoryRestoreRecord {
                logical_identity,
                job: job.clone(),
                validation_summary: validation_summary.clone(),
            },
        );
        StorageRestoreStatus::try_new(summary, capability_hash, validation_summary)
            .map_err(invalid_contract_value)
    }

    async fn get_restore_artifact(
        &self,
        job_id: RestoreJobId,
    ) -> Result<StorageRestoreArtifactJob, StorageError> {
        let state = self.state.read_control().await;
        state
            .restore_jobs
            .get(&job_id.id())
            .or_else(|| state.restore_receipts.get(&job_id.id()))
            .map(|record| record.job.clone())
            .ok_or_else(|| {
                StorageError::not_found(format!("Restore job {} was not found", job_id.id()))
            })
    }

    async fn get_restore_status(
        &self,
        job_id: RestoreJobId,
    ) -> Result<StorageRestoreStatus, StorageError> {
        let state = self.state.read_control().await;
        let record = state
            .restore_jobs
            .get(&job_id.id())
            .or_else(|| state.restore_receipts.get(&job_id.id()))
            .ok_or_else(|| {
                StorageError::not_found(format!("Restore job {} was not found", job_id.id()))
            })?;
        let (summary, _, capability_hash) = record.job.clone().into_parts();
        StorageRestoreStatus::try_new(summary, capability_hash, record.validation_summary.clone())
            .map_err(invalid_contract_value)
    }

    async fn expire_restore_stage(&self, job_id: RestoreJobId) -> Result<bool, StorageError> {
        let mut state = self.state.write_control().await;
        let Some(current) = state.restore_jobs.get(&job_id.id()).cloned() else {
            return Err(StorageError::not_found(format!(
                "Restore job {} was not found",
                job_id.id()
            )));
        };
        if current.job.summary().status() != StorageRestoreJobStatus::Validated
            || current.job.summary().timestamps().expires_at() > Utc::now()
        {
            return Ok(false);
        }
        let expired = transition_restore_record(
            &current,
            StorageRestoreJobStatus::Expired,
            None,
            None,
            None,
            true,
        )?;
        state.restore_jobs.insert(job_id.id(), expired);
        Ok(true)
    }

    async fn start_restore_draining(
        &self,
        request: hubuum_storage_core::StorageRestoreConfirmation,
    ) -> Result<DateTime<Utc>, StorageError> {
        let job_id = request.job_id();
        let mut guard = self.state.write_control().await;
        let mut state = guard.clone();
        if let Some(approval) = request.approval() {
            if approval.claim().restore_job_id() != Some(job_id) {
                return Err(StorageError::reauthentication_required());
            }
            state.consume_credential_claim(
                Some(approval.claim()),
                StorageCredentialOperation::ConfirmRestore,
                None,
                approval.context(),
            )?;
        }
        state.restore_coordinator.start(job_id)?;
        let current = state
            .restore_jobs
            .get(&job_id.id())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!("Restore job {} was not found", job_id.id()))
            })?;
        if current.job.summary().status() != StorageRestoreJobStatus::Validated {
            return Err(StorageError::conflict(
                "Only a validated restore can be confirmed",
            ));
        }
        if current.job.summary().timestamps().expires_at() <= Utc::now() {
            return Err(StorageError::conflict("The staged restore has expired"));
        }
        let confirmed_at = Utc::now();
        let confirmed = transition_restore_record(
            &current,
            StorageRestoreJobStatus::Confirmed,
            None,
            Some(confirmed_at),
            None,
            false,
        )?;
        state.restore_jobs.insert(job_id.id(), confirmed);
        *guard = state;
        Ok(confirmed_at)
    }

    async fn apply_restore_replay(
        &self,
        request: StorageRestoreReplayApply,
    ) -> Result<StorageRestoreCompletion, StorageError> {
        let (job_id, metadata, snapshot, source_includes_history) = request.into_parts();
        let mut state = self.state.write_control().await;
        if !state.restore_coordinator.owns(job_id) {
            return Err(StorageError::conflict(
                "The restore job does not own draining maintenance",
            ));
        }
        let current = state
            .restore_jobs
            .get(&job_id.id())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!("Restore job {} was not found", job_id.id()))
            })?;
        if current.job.summary().status() != StorageRestoreJobStatus::Confirmed {
            return Err(StorageError::conflict("The restore job is not confirmed"));
        }
        let started_at = Utc::now();
        let mut replacement = crate::backup::restore_without_repairs(
            state.runtime_settings.clone(),
            snapshot
                .with_schema_limits(self.schema_limits)?
                .into_replay()
                .materialize()?,
            state.task_accounting_snapshot()?,
            state.artifacts.clone(),
        )?;
        replacement.credential_approvals = state
            .credential_approvals
            .invalidated_for_restore(started_at);
        replacement.api_requests = state.api_requests.clone();
        replacement.history_publications = state.history_publications.clone();

        replacement.history_archive = state.history_archive.clone();
        replacement.deletion_control = state.deletion_control.clone();
        replacement.history_lifecycle = state.history_lifecycle.clone();
        replacement.task_control = state.task_control.clone();
        replacement.task_reapplication = None;
        replacement.lifecycle_baseline_incarnation = state.lifecycle_baseline_incarnation;
        replacement.application_control = ApplicationControlState::initial(&state.deletion_control);
        replacement.pending_restore = state.history_lifecycle.authority().revision().value() != 0
            || !state.deletion_control.intents().is_empty()
            || !matches!(
                state.task_control.activation(),
                TaskReceiptActivation::Disabled
            );
        replacement.restore_repairs_pending = replacement.pending_restore;
        if replacement.pending_restore {
            replacement.application_control =
                ApplicationControlState::quarantined(replacement.application_control.fence());
        } else {
            crate::backup::enqueue_restored_repairs(&mut replacement)?;
        }
        replacement.runtime_registrations = state.runtime_registrations.clone();
        // Runtime settings are deployment configuration and survive restores.
        replacement.runtime_settings.discard_candidates();
        crate::backup::append_restore_event(
            &mut replacement,
            &current,
            metadata,
            source_includes_history,
        )?;
        let finished_at = Utc::now();
        let succeeded = transition_restore_record(
            &current,
            StorageRestoreJobStatus::Succeeded,
            None,
            current
                .job
                .summary()
                .timestamps()
                .into_parts()
                .confirmed_at(),
            Some(finished_at),
            true,
        )?;
        replacement.restore_receipts.insert(job_id.id(), succeeded);
        replacement.restore_coordinator = state
            .restore_coordinator
            .after_replay(replacement.pending_restore);
        replacement.restore_job_ids = state.restore_job_ids;
        let completion = StorageRestoreCompletion::try_new(started_at, finished_at)
            .map_err(invalid_contract_value)?;
        *state = replacement;
        Ok(completion)
    }

    async fn fail_restore_and_resume(
        &self,
        request: StorageRestoreFailure,
    ) -> Result<(), StorageError> {
        let (job_id, error) = request.into_parts();
        let mut state = self.state.write_control().await;
        let current = state
            .restore_jobs
            .get(&job_id.id())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!("Restore job {} was not found", job_id.id()))
            })?;
        if matches!(
            current.job.summary().status(),
            StorageRestoreJobStatus::Succeeded
                | StorageRestoreJobStatus::Failed
                | StorageRestoreJobStatus::Expired
        ) {
            return Err(StorageError::conflict(
                "The restore job is already terminal",
            ));
        }
        let timestamp_parts = current.job.summary().timestamps().into_parts();
        let failed = transition_restore_record(
            &current,
            StorageRestoreJobStatus::Failed,
            Some(error),
            timestamp_parts.confirmed_at(),
            Some(Utc::now()),
            true,
        )?;
        state.restore_jobs.insert(job_id.id(), failed);
        state.restore_coordinator.resume(Some(job_id));
        Ok(())
    }

    async fn get_restore_coordinator_snapshot(
        &self,
    ) -> Result<StorageRestoreCoordinatorSnapshot, StorageError> {
        let state = self.state.read_control().await;
        Ok(state.restore_coordinator.snapshot(Utc::now()))
    }

    async fn resume_maintenance_without_restore(&self) -> Result<(), StorageError> {
        let mut state = self.state.write_control().await;
        if !state.pending_restore {
            state.restore_coordinator.resume(None);
        }
        Ok(())
    }

    async fn resume_terminal_restore(&self, job_id: RestoreJobId) -> Result<(), StorageError> {
        let mut state = self.state.write_control().await;
        let status = state
            .restore_jobs
            .get(&job_id.id())
            .or_else(|| state.restore_receipts.get(&job_id.id()))
            .map(|record| record.job.summary().status())
            .ok_or_else(|| {
                StorageError::not_found(format!("Restore job {} was not found", job_id.id()))
            })?;
        if matches!(
            status,
            StorageRestoreJobStatus::Succeeded
                | StorageRestoreJobStatus::Failed
                | StorageRestoreJobStatus::Expired
        ) && !state.pending_restore
        {
            state.restore_coordinator.resume(Some(job_id));
        }
        Ok(())
    }

    async fn tick_restore_coordinator(
        &self,
        instance_id: Uuid,
        local_work_is_idle: &(dyn Fn() -> bool + Send + Sync),
        expire_validated_jobs: bool,
    ) -> Result<StorageRestoreCoordinatorSnapshot, StorageError> {
        let mut state = self.state.write_control().await;
        if let Some(owner) = self.state.runtime_owner() {
            state.acknowledge_coordinator_drain(owner, local_work_is_idle)?;
        }
        let now = Utc::now();
        if expire_validated_jobs {
            let expired_ids = state
                .restore_jobs
                .iter()
                .filter_map(|(id, record)| {
                    (record.job.summary().status() == StorageRestoreJobStatus::Validated
                        && record.job.summary().timestamps().expires_at() <= now)
                        .then_some(*id)
                })
                .collect::<Vec<_>>();
            for id in expired_ids {
                let current = state
                    .restore_jobs
                    .get(&id)
                    .cloned()
                    .expect("restore selected for expiry exists");
                state.restore_jobs.insert(
                    id,
                    transition_restore_record(
                        &current,
                        StorageRestoreJobStatus::Expired,
                        None,
                        None,
                        None,
                        true,
                    )?,
                );
            }
        }
        state
            .restore_coordinator
            .heartbeat(instance_id, now, local_work_is_idle);
        Ok(state.restore_coordinator.snapshot(now))
    }

    async fn get_restore_drain_state(
        &self,
        heartbeat_cutoff: DateTime<Utc>,
    ) -> Result<StorageRestoreDrainState, StorageError> {
        let state = self.state.read_control().await;
        state.restore_coordinator.drain_state(heartbeat_cutoff)
    }

    async fn remove_restore_instance(&self, instance_id: Uuid) -> Result<(), StorageError> {
        self.state
            .write_control()
            .await
            .restore_coordinator
            .remove_instance(instance_id);
        Ok(())
    }
}

#[async_trait]
impl ExportTemplateStorage for MemoryStorage {
    async fn get_export_template(
        &self,
        template_id: ExportTemplateId,
    ) -> Result<StorageExportTemplate, StorageError> {
        self.state
            .read()
            .await?
            .export_templates
            .get(&template_id.id())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!(
                    "Export template {} was not found",
                    template_id.id()
                ))
            })
    }

    async fn get_export_template_run(
        &self,
        target: &StorageExportTemplateRunTarget,
    ) -> Result<StorageExportTemplateRun, StorageError> {
        let state = self.state.read().await?;
        let template = state
            .export_templates
            .get(&target.id().id())
            .filter(|template| {
                template.collection_id() == target.collection() && template.name() == target.name()
            })
            .ok_or_else(|| {
                StorageError::not_found(format!(
                    "Export template {} was not found",
                    target.id().id()
                ))
            })?;
        template.bounded_run(target)
    }

    async fn list_export_templates(
        &self,
        query: StorageExportTemplateListQuery,
    ) -> Result<StoragePage<StorageExportTemplate>, StorageError> {
        let (collection_ids, options) = query.into_parts();
        let rows = self
            .state
            .read()
            .await?
            .export_templates
            .values()
            .filter(|template| {
                let (_, collection_id, _, _) = (*template).clone().into_parts();
                collection_ids
                    .as_ref()
                    .is_none_or(|ids| ids.contains(&collection_id))
            })
            .cloned()
            .collect();
        page(rows, &options)
    }

    async fn list_export_templates_in_collection(
        &self,
        collection_id: CollectionId,
        exclude_template_id: Option<ExportTemplateId>,
    ) -> Result<Vec<StorageExportTemplate>, StorageError> {
        Ok(self
            .state
            .read()
            .await?
            .export_templates
            .values()
            .filter(|template| {
                let (metadata, candidate_collection_id, _, _) = (*template).clone().into_parts();
                candidate_collection_id == collection_id
                    && exclude_template_id
                        .is_none_or(|excluded| metadata.id().id() != excluded.id())
            })
            .cloned()
            .collect())
    }

    async fn create_export_template(
        &self,
        request: StorageExportTemplateCreate,
    ) -> Result<StorageMutationOutcome<StorageExportTemplate>, StorageError> {
        let (collection_id, name, definition, context) = request.into_parts();
        let mut state = self.state.write().await?;
        if !state.collections.contains_key(&collection_id.id()) {
            return Err(StorageError::not_found(format!(
                "Collection {} was not found",
                collection_id.id()
            )));
        }
        if state.export_templates.values().any(|template| {
            let (_, candidate_collection_id, candidate_name, _) = template.clone().into_parts();
            candidate_collection_id == collection_id && candidate_name == name
        }) {
            return Err(StorageError::conflict(format!(
                "An export template named '{name}' already exists in collection {}",
                collection_id.id()
            )));
        }
        state.ensure_audited_history_capacity(1)?;
        let id = state.export_template_ids.allocate()?;
        let now = Utc::now();
        let metadata = StorageRecordMetadata::try_new(
            ResourceId::new(id).expect("memory export template id is positive"),
            now,
            now,
            ResourceRevision::INITIAL,
        )
        .map_err(invalid_contract_value)?;
        let template = StorageExportTemplate::new(metadata, collection_id, &name, definition);
        state.store_export_template(id, template.clone());
        let receipt = state.append_simple_event(
            EntityType::ExportTemplate,
            id,
            Some(&name),
            Action::Created,
            &context,
            format!("Export template '{name}' created"),
        )?;
        state.append_history(
            MemoryHistoryValue::ExportTemplate(template.clone()),
            StorageHistoryOperation::Create,
            &context,
        )?;
        Ok(StorageMutationOutcome::committed(template, receipt))
    }

    async fn replace_export_template(
        &self,
        request: StorageExportTemplateReplace,
    ) -> Result<StorageMutationOutcome<StorageExportTemplate>, StorageError> {
        let (template_id, collection_id, name, definition, context) = request.into_parts();
        let mut state = self.state.write().await?;
        let current = state
            .export_templates
            .get(&template_id.id())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!(
                    "Export template {} was not found",
                    template_id.id()
                ))
            })?;
        if !state.collections.contains_key(&collection_id.id()) {
            return Err(StorageError::not_found(format!(
                "Collection {} was not found",
                collection_id.id()
            )));
        }
        let (current_metadata, ..) = current.into_parts();
        let metadata = StorageRecordMetadata::try_new(
            current_metadata.id(),
            current_metadata.created_at(),
            Utc::now(),
            current_metadata
                .revision()
                .checked_advance()
                .map_err(|error| StorageError::internal(error.to_string()))?,
        )
        .map_err(invalid_contract_value)?;
        let template = StorageExportTemplate::new(metadata, collection_id, &name, definition);
        state.ensure_audited_history_capacity(1)?;
        state.store_export_template(template_id.id(), template.clone());
        let receipt = state.append_simple_event(
            EntityType::ExportTemplate,
            template_id.id(),
            Some(&name),
            Action::Updated,
            &context,
            format!("Export template '{name}' updated"),
        )?;
        state.append_history(
            MemoryHistoryValue::ExportTemplate(template.clone()),
            StorageHistoryOperation::Update,
            &context,
        )?;
        Ok(StorageMutationOutcome::committed(template, receipt))
    }

    async fn delete_export_template(
        &self,
        request: StorageExportTemplateDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        let (template_id, context) = request.into_parts();
        let mut state = self.state.write().await?;
        let Some(template) = state.export_templates.get(&template_id.id()).cloned() else {
            return Ok(StorageMutationOutcome::unchanged(()));
        };
        state.ensure_audited_history_capacity(1)?;
        let (_, _, name, _) = template.clone().into_parts();
        let receipt = state.append_simple_event(
            EntityType::ExportTemplate,
            template_id.id(),
            Some(&name),
            Action::Deleted,
            &context,
            format!("Export template '{name}' deleted"),
        )?;
        state.append_history(
            MemoryHistoryValue::ExportTemplate(template),
            StorageHistoryOperation::Delete,
            &context,
        )?;
        state.export_templates.remove(&template_id.id());
        Ok(StorageMutationOutcome::committed((), receipt))
    }
}

impl MemoryState {
    pub(super) fn append_expiry_run_event(
        &mut self,
        task: &StorageTask,
        transition: HistoryExpiryRunTransition,
        at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        if !HistoryExpiryRunTransition::applies_to(task) {
            return Ok(());
        }
        let evidence = self
            .logical_identities
            .record_ref(StorageIdentityTarget::Task(task.id()))?;
        if let Some(event) = transition.event(task, evidence, at)? {
            self.append_retained_lifecycle_events(vec![event])?;
        }
        Ok(())
    }

    pub(super) fn create_task_on(
        &mut self,
        request: StorageTaskCreateRequest,
        archive: Option<(HistoryArchiveCaptureRequest, &HistoryArchiveExecutionPermit)>,
    ) -> Result<StorageTaskSubmissionOutcome, StorageError> {
        if !self.principals.contains_key(&request.submitted_by().id()) {
            return Err(StorageError::not_found(format!(
                "Principal {} was not found",
                request.submitted_by().id()
            )));
        }
        let idempotency_key = request.idempotency_key().map(|key| key.as_str().to_owned());
        let protected = idempotency_key.is_some()
            && !matches!(
                self.task_control.activation(),
                TaskReceiptActivation::Disabled
            );
        if protected {
            self.validate_receipt_binding(&request)?;
            let lookup = request
                .receipt_binding()
                .expect("validated receipt binding")
                .lookup();
            match self.receipt_lookup(lookup)? {
                TaskSubmissionResolution::Fresh => {}
                TaskSubmissionResolution::PendingProtection(ticket) => {
                    return Ok(StorageTaskSubmissionOutcome::DuplicatePendingProtection(
                        ticket,
                    ));
                }
                TaskSubmissionResolution::Available(task) => {
                    return Ok(StorageTaskSubmissionOutcome::DuplicateAvailable(*task));
                }
                TaskSubmissionResolution::DetailsExpired(receipt) => {
                    return Ok(StorageTaskSubmissionOutcome::DuplicateDetailsExpired(
                        receipt,
                    ));
                }
                TaskSubmissionResolution::ExpiryProtectionRequired(receipt) => {
                    return Ok(StorageTaskSubmissionOutcome::ExpiryProtectionRequired(
                        receipt,
                    ));
                }
                TaskSubmissionResolution::LegacyUnverifiable(receipt) => {
                    return Ok(StorageTaskSubmissionOutcome::LegacyUnverifiable(receipt));
                }
                TaskSubmissionResolution::ProtectionDisabled => {
                    return Err(StorageError::internal(
                        "Receipt activation changed under the state lock",
                    ));
                }
            }
        }
        if let Some(key) = idempotency_key.as_deref()
            && !protected
            && let Some(existing) = self.tasks.values().find(|task| {
                task.submitted_by == Some(request.submitted_by())
                    && task.idempotency_key.as_deref() == Some(key)
            })
        {
            if existing.kind == request.kind()
                && existing.request_hash.as_deref() == request.request_hash()
            {
                return self
                    .identified_task_projection(existing)
                    .map(StorageTaskSubmissionOutcome::DuplicateAvailable);
            }
            let message = "Idempotency-Key is already in use for a different task submission";
            return Err(if request.kind() == StorageTaskKind::ArchiveQuery {
                StorageError::idempotency_conflict(message)
            } else {
                StorageError::conflict(message)
            });
        }
        let id = TaskId::new(self.task_ids.allocate()?)
            .map_err(|error| StorageError::internal(error.to_string()))?;
        let now = Utc::now();
        let record = MemoryTaskRecord {
            checkpoint: None,
            wait_token: None,
            archive_wait: None,
            control: StorageTaskControl::new(request.kind()),
            id,
            kind: request.kind(),
            status: StorageTaskStatus::Queued,
            submitted_by: Some(request.submitted_by()),
            idempotency_key,
            request_hash: request.request_hash().map(ToOwned::to_owned),
            request_payload: Some(request.request_payload().clone()),
            metadata: request.metadata().cloned(),
            summary: None,
            progress: StorageTaskProgress::try_new(request.total_items(), 0, 0, 0)
                .map_err(invalid_contract_value)?,
            scope_snapshot: request.scope_snapshot().clone(),
            request_redacted_at: None,
            started_at: None,
            finished_at: None,
            deleted_at: None,
            deleted_by: None,
            created_at: now,
            updated_at: now,
            lease_expires_at: None,
            attempt_count: 0,
            initiator_principal_id: Some(request.submitted_by()),
            trace_link: request.trace_link().cloned(),
            claim_token: None,
            execution_fence: None,
            receipt_admission: None,
            retention_policy: None,
            details_expires_at: None,
            recovery_unavailable: false,
            invocation: request
                .remote_invocation()
                .map(|invocation| self.capture_task_invocation(invocation))
                .transpose()?,
        };
        self.store_task(id.id(), record)?;
        let archive_scope = if let Some((capture, permit)) = archive {
            let evidence = self
                .logical_identities
                .record(StorageIdentityTarget::Task(id))?;
            super::history_archive::capture_on_admission(
                self,
                capture,
                Some((id, &evidence)),
                permit,
            )?
            .receipt_scope()
        } else {
            None
        };
        let task = self.projected_task(id)?;
        let outcome = if protected {
            let receipt = TaskReceipt::admit(
                TaskReceiptAdmission::new(
                    request
                        .receipt_binding()
                        .expect("protected binding")
                        .lookup()
                        .clone(),
                    self.task_identity(id)?,
                    self.application_control.fence().incarnation(),
                    now,
                )
                .map_err(invalid_contract_value)?,
                self.task_control.policy(),
                self.task_control
                    .revision()
                    .next()
                    .map_err(invalid_contract_value)?,
            )
            .and_then(|receipt| receipt.with_archive_scope(archive_scope))
            .map_err(invalid_contract_value)?;
            let ticket = receipt.ticket().clone();
            self.task_control = self
                .task_control
                .with_receipt(receipt)
                .map_err(invalid_contract_value)?;
            self.tasks
                .get_mut(&id.id())
                .expect("created task")
                .receipt_admission = Some(crate::task_retention::MemoryTaskAdmission {
                ticket: ticket.clone(),
                activated: None,
                emit_admission_event: true,
            });
            StorageTaskSubmissionOutcome::PendingProtection(ticket)
        } else {
            self.emit_task_admission(id)?;
            StorageTaskSubmissionOutcome::CreatedReady(task)
        };
        if let Some(approval) = request.approval() {
            if request.kind() != StorageTaskKind::Import
                || approval.claim().actor_id() != request.submitted_by()
            {
                return Err(StorageError::reauthentication_required());
            }
            self.consume_credential_claim(
                Some(approval.claim()),
                StorageCredentialOperation::ImportCredentials,
                None,
                &approval.context().clone().with_task_id(id),
            )?;
        }
        Ok(outcome)
    }

    pub(super) fn projected_task(&self, id: TaskId) -> Result<StorageTask, StorageError> {
        let task = self
            .tasks
            .get(&id.id())
            .ok_or_else(|| StorageError::not_found("Task not found"))?;
        self.identified_task_projection(task)
    }

    fn matches_read_target(&self, target: StorageTaskReadTarget) -> Result<bool, StorageError> {
        let Some(expected) = target.identity() else {
            return Ok(true);
        };
        let Some(task) = self
            .tasks
            .get(&target.id().id())
            .filter(|task| task.deleted_at.is_none())
        else {
            return Ok(false);
        };
        Ok(self.stored_task_identity(task)? == Some(expected))
    }

    pub(super) fn identified_task_projection(
        &self,
        task: &MemoryTaskRecord,
    ) -> Result<StorageTask, StorageError> {
        Ok(task
            .projection()?
            .with_identity(self.stored_task_identity(task)?))
    }

    pub(super) fn stored_task_identity(
        &self,
        task: &MemoryTaskRecord,
    ) -> Result<Option<TaskIdentity>, StorageError> {
        let evidence = self
            .logical_identities
            .record_ref(StorageIdentityTarget::Task(task.id))?;
        let Some(StorageIdentitySubject::Task { identity }) = evidence.subject() else {
            return Err(StorageError::backend_failure(
                "Stored task has invalid logical identity evidence",
            ));
        };
        Ok(identity.known_identity())
    }

    pub(super) fn task_discovery_projection(
        &self,
        task: &MemoryTaskRecord,
    ) -> Result<StorageTask, StorageError> {
        let mut projection = self.identified_task_projection(task)?;
        projection.set_discovery_state(hubuum_storage_core::StorageTaskDiscoveryState::new(
            self.schema_work
                .get(&task.id.id())
                .map(|work| (work.kind(), work.status())),
            self.task_outputs_visible(task.id)
                && (self.schema_profile_outputs.contains_key(&task.id.id())
                    || self.export_outputs.contains_key(&task.id.id())
                    || self.backup_outputs.contains_key(&task.id.id())
                    || (task.kind == StorageTaskKind::ArchiveQuery
                        && task.status == StorageTaskStatus::Succeeded
                        && projection
                            .identity()
                            .is_some_and(|id| self.artifacts.has_archive_result(id)))),
        ));
        Ok(projection)
    }
}
