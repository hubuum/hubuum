use super::*;
use crate::history_lifecycle::create_lifecycle_task;
use hubuum_storage_core::{
    HistoryArchiveEncodedArtifactIntent, HistoryArchiveMigrationPlan, HistoryExpiryCandidate,
    HistoryWarmMigrationSources,
};
use hubuum_storage_core::{
    HistoryLifecycleQueuePayload, HistoryWarmMigrationTask, StorageIdentityHistoryKind,
};
use serde_json::Value;

pub(super) async fn submit(
    storage: &MemoryStorage,
    request: HistoryWarmMigrationSubmission,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<HistoryExpiryTaskAdmission, StorageError> {
    storage
        .current_execution_scope()
        .warm_archive_submission_permit()?;
    let mut guard = storage.state.write_history_archive(permit).await?;
    if guard.restore_coordinator.maintenance_state() != MaintenanceState::Normal {
        return Err(StorageError::unavailable(
            "History task admission is paused during maintenance",
        ));
    }
    entry(&guard, permit)?;
    guard.ensure_task_execution_allowed()?;
    request.validate_principal(
        &guard
            .logical_identities
            .record(StorageIdentityTarget::Principal(request.submitter()))?,
    )?;
    let sources = request.sources();
    let selection = sources.selection();
    let resource = selection.window().resource();
    let catalog = guard
        .history_archive
        .catalogs
        .get(&resource)
        .ok_or_else(|| StorageError::conflict("Reviewed migration catalog is unavailable"))?;
    let plan = selection.confirm(catalog, permit.application().fence(), sources.review())?;
    let snapshot = guard.history_lifecycle_snapshot()?;
    let candidates = current_candidates(&guard, sources, &plan)?;
    let resource_key = serde_json::to_value(resource)
        .map_err(|_| StorageError::internal("Cannot encode migration resource identity"))?;
    for task in guard
        .tasks
        .values()
        .filter(|task| task.kind == StorageTaskKind::HistoryExpiry && !task.status.is_terminal())
    {
        let Some(payload) = &task.request_payload else {
            continue;
        };
        if payload.get("action").and_then(Value::as_str) != Some("migrate_warm_history")
            || payload.pointer("/selection/window/resource") != Some(&resource_key)
        {
            continue;
        }
        let stored = guard.identified_task_projection(task)?;
        let evidence = guard
            .logical_identities
            .record(StorageIdentityTarget::Task(task.id))?;
        let work = HistoryWarmMigrationTask::from_task(&stored, &evidence)?
            .ok_or_else(|| StorageError::conflict("Active migration assignment is unavailable"))?;
        if work.principal() != request.principal()
            || stored.control().stop_reason(Utc::now()).is_some()
        {
            return Err(StorageError::conflict(
                "An existing migration still owns this catalog",
            ));
        }
        work.check_current(&plan, &snapshot, &candidates)?;
        return Ok(HistoryExpiryTaskAdmission::new(stored, false));
    }
    if guard
        .history_archive
        .migration_attempts
        .values()
        .any(|prior| prior.work.selection().window().resource() == resource)
    {
        return Err(StorageError::conflict(
            "An unsettled migration still owns this collection",
        ));
    }
    let work = HistoryWarmMigrationTask::new(
        request.principal(),
        request.output().clone(),
        &plan,
        &snapshot,
        &candidates,
    )?;
    let mut state = guard.clone();
    let task = create_lifecycle_task(
        &mut state,
        HistoryLifecycleQueuePayload::WarmMigration(&work),
        Some(request.submitter()),
        candidates.len() as i32,
        0,
    )?;
    *guard = state;
    Ok(HistoryExpiryTaskAdmission::new(task, true))
}

fn current_candidates(
    state: &MemoryState,
    sources: &HistoryWarmMigrationSources,
    plan: &HistoryArchiveMigrationPlan<'_>,
) -> Result<Vec<HistoryExpiryCandidate>, StorageError> {
    let family = StorageIdentityHistoryKind::Collection;
    sources.current_candidates(plan, |evidence| {
        Ok((
            state.history_identity_visible(family, Some(evidence)),
            state.history_candidate_has_dependency(family, evidence),
        ))
    })
}

#[derive(Clone)]
pub(super) struct RetainedAttempt {
    work: HistoryWarmMigrationTask,
    intent: HistoryArchiveEncodedArtifactIntent,
    retained_bytes: usize,
    published: Option<(HistoryArchiveCatalogGeneration, ArtifactReference)>,
    deadline: DateTime<Utc>,
    producer: Uuid,
    publication: Uuid,
}
impl RetainedAttempt {
    pub(super) fn continuation(
        &self,
        work: &HistoryWarmMigrationTask,
        queued: Option<&StorageTaskCheckpoint>,
    ) -> Result<TaskContinuation, StorageError> {
        if &self.work != work {
            return Err(StorageError::conflict(
                "Retained migration differs from the claimed assignment",
            ));
        }
        let published = self
            .published
            .as_ref()
            .map(|(generation, reference)| (*generation, reference));
        Ok(TaskContinuation {
            checkpoint: work.resume_checkpoint(queued, published)?,
            deadline: self.deadline,
        })
    }

    pub(super) fn inventory_for(
        &self,
        target: StorageRecordIdentity,
    ) -> Option<([u8; 32], Option<&ArtifactReference>)> {
        (self.work.selection().window().resource() == target.resource()
            && self
                .work
                .sources()
                .any(|source| source.identity() == target))
        .then(|| {
            (
                *self.intent.digest(),
                self.published.as_ref().map(|(_, reference)| reference),
            )
        })
    }

    pub(super) fn reference_at(
        &self,
        destination: DestinationId,
    ) -> Option<ArchiveDestinationReference> {
        let selected = self.work.selection();
        if destination != selected.source() && destination != selected.replacement() {
            return None;
        }
        Some(match &self.published {
            None => ArchiveDestinationReference::PendingPublication,
            Some(_) if destination == selected.source() => {
                ArchiveDestinationReference::MigrationSourceRetirement
            }
            Some(_) => ArchiveDestinationReference::VerifiedMigrationReplacement,
        })
    }
}
pub(super) async fn reserve(
    storage: &MemoryStorage,
    request: HistoryWarmMigrationAttemptRequest,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<HistoryWarmMigrationAttempt, StorageError> {
    storage
        .current_execution_scope()
        .warm_archive_submission_permit()?;
    let mut guard = storage.state.write_history_archive(permit).await?;
    entry(&guard, permit)?;
    guard.ensure_task_execution_allowed()?;
    if guard.restore_coordinator.maintenance_state() != MaintenanceState::Normal {
        return Err(StorageError::unavailable(
            "Migration publication is paused during maintenance",
        ));
    }
    let scope = permit.execution_scope();
    let lease = scope
        .task_lease()
        .ok_or_else(|| StorageError::conflict("Warm migration requires its worker lease"))?;
    guard.require_archive_task_lease(Some(lease))?;
    let original = guard
        .tasks
        .get(&lease.task_id().id())
        .ok_or_else(|| StorageError::conflict("Migration task no longer exists"))?;
    let task = guard.identified_task_projection(original)?;
    let evidence = guard
        .logical_identities
        .record(StorageIdentityTarget::Task(task.id()))?;
    let work = HistoryWarmMigrationTask::from_task(&task, &evidence)?.ok_or_else(|| {
        StorageError::conflict("The executing task has no reviewed warm migration")
    })?;
    let sources = request.sources();
    let catalog = guard
        .history_archive
        .catalogs
        .get(&work.selection().window().resource())
        .ok_or_else(|| StorageError::conflict("Reviewed migration catalog is unavailable"))?;
    let plan = work
        .selection()
        .confirm(catalog, permit.application().fence(), work.review())?;
    let candidates = current_candidates(&guard, sources, &plan)?;
    let snapshot = guard.history_lifecycle_snapshot()?;
    let current = work.check_current(&plan, &snapshot, &candidates)?;
    let attempt = request.bind(&current, &task, permit)?;
    let producer = permit.producer();
    let retained_bytes = history_archive_encoded_size(&work, HISTORY_ARCHIVE_BATCH_BYTES)?
        + attempt.intent().encoded().len();
    if let Some(prior) = guard.history_archive.migration_attempts.get(&attempt.run()) {
        if prior.published.is_some() {
            return Err(StorageError::conflict(
                "Migration destination is already authoritative",
            ));
        }
        if prior.work != work
            || prior.intent != *attempt.intent()
            || prior.deadline != attempt.task_deadline()
        {
            return Err(StorageError::conflict(
                "Migration attempt differs from its recorded output or original deadline",
            ));
        }
        if (prior.producer, prior.publication) != (producer.id(), producer.parent().id())
            && guard
                .history_publications
                .producer_pending(prior.publication)
        {
            return Err(StorageError::conflict(
                "The preceding migration producer has not drained",
            ));
        }
    } else if guard
        .history_archive
        .migration_attempts
        .values()
        .any(|prior| {
            prior.work.selection().window().resource() == work.selection().window().resource()
        })
    {
        return Err(StorageError::conflict(
            "An unsettled migration still owns this collection",
        ));
    } else if guard.history_archive.migration_attempts.len()
        >= HistoryPublicationRegistry::MAX_OWNERS
        || guard
            .history_archive
            .migration_attempts
            .values()
            .map(|attempt| attempt.retained_bytes)
            .sum::<usize>()
            + retained_bytes
            > HISTORY_ARCHIVE_STAGING_BYTES
    {
        return Err(StorageError::conflict(
            "Warm migration output reservation capacity is exhausted",
        ));
    }
    // Charge the original task and policy cutoff at the last productive step.
    guard.require_archive_task_lease(Some(lease))?;
    if Utc::now() >= attempt.cutoff() {
        return Err(StorageError::conflict(
            "Migration execution expired before reservation",
        ));
    }
    guard.history_archive.migration_attempts.insert(
        attempt.run(),
        RetainedAttempt {
            work,
            intent: attempt.intent().clone(),
            retained_bytes,
            published: None,
            deadline: attempt.task_deadline(),
            producer: producer.id(),
            publication: producer.parent().id(),
        },
    );
    Ok(attempt)
}

pub(super) async fn handoff(
    storage: &MemoryStorage,
    publication: &HistoryWarmMigrationPublication,
) -> Result<HistoryArchiveCatalogGeneration, StorageError> {
    storage
        .current_execution_scope()
        .warm_archive_submission_permit()?;
    let attempt = publication.attempt();
    let permit = attempt.permit();
    let mut guard = storage.state.write_history_archive(permit).await?;
    entry(&guard, permit)?;
    guard.ensure_task_execution_allowed()?;
    if guard.restore_coordinator.maintenance_state() != MaintenanceState::Normal {
        return Err(StorageError::unavailable(
            "Migration publication is paused during maintenance",
        ));
    }
    let lease = permit
        .execution_scope()
        .task_lease()
        .ok_or_else(|| StorageError::conflict("Migration requires its worker lease"))?;
    guard.require_archive_task_lease(Some(lease))?;
    let id = lease.task_id();
    let row = guard
        .tasks
        .get(&id.id())
        .ok_or_else(|| StorageError::conflict("Migration task is absent"))?;
    let evidence = guard
        .logical_identities
        .record(StorageIdentityTarget::Task(id))?;
    let stored = guard.identified_task_projection(row)?;
    let work = attempt.assignment();
    let producer = permit.producer();
    let retained = guard
        .history_archive
        .migration_attempts
        .get(&attempt.run())
        .filter(|prior| {
            &prior.work == work
                && &prior.intent == attempt.intent()
                && prior.deadline == attempt.task_deadline()
                && prior.producer == producer.id()
                && prior.publication == producer.parent().id()
        })
        .ok_or_else(|| {
            StorageError::conflict("Migration output no longer belongs to this producer")
        })?;
    if stored.identity() != Some(attempt.run())
        || stored.control().deadline() != Some(attempt.task_deadline())
        || HistoryWarmMigrationTask::from_task(&stored, &evidence)?.as_ref() != Some(work)
    {
        return Err(StorageError::conflict(
            "The migration task assignment changed",
        ));
    }
    if let Some((generation, reference)) = &retained.published {
        return (publication.reference() == reference
            && stored.checkpoint() == Some(&work.publication_checkpoint()?))
        .then_some(*generation)
        .ok_or_else(|| StorageError::conflict("Recorded migration publication differs"));
    }
    let resource = work.selection().window().resource();
    let catalog = guard
        .history_archive
        .catalogs
        .get(&resource)
        .ok_or_else(|| StorageError::conflict("Migration catalog is absent"))?;
    let plan = work
        .selection()
        .confirm(catalog, permit.application().fence(), work.review())?;
    let candidates = current_candidates(&guard, attempt.sources(), &plan)?;
    let snapshot = guard.history_lifecycle_snapshot()?;
    let current = work.check_current(&plan, &snapshot, &candidates)?;
    let update = publication.catalog_update(catalog, &current)?;
    let generation = update.catalog().generation();
    let mut transfers = Vec::new();
    for replacement in publication.replacements() {
        let key = (resource, replacement.identity().version());
        if let Some(retired) = guard.history_archive.retired_sources.get(&key) {
            let receipt = guard.history_archive.handoff_records[&retired.publication]
                .record
                .publication()
                .source_receipt()?
                .with_migrated_custody(retired.custody.clone())
                .bind_dataset(retired.dataset, guard.archive_dataset, permit.application())?;
            transfers.push((key, receipt.transfer(catalog, replacement, publication)?));
        }
    }
    let mut next = guard.clone();
    next.history_archive.commit_catalog_update(update);
    for (key, custody) in transfers {
        next.history_archive
            .retired_sources
            .get_mut(&key)
            .expect("locked retired source")
            .custody = Some(custody);
    }
    next.history_archive
        .migration_attempts
        .get_mut(&attempt.run())
        .expect("locked migration")
        .published = Some((generation, publication.reference().clone()));
    next.tasks
        .get_mut(&id.id())
        .expect("locked task")
        .checkpoint = Some(work.publication_checkpoint()?);
    next.account_task_checkpoint(id)?;
    next.require_archive_task_lease(Some(lease))?;
    if Utc::now() >= attempt.cutoff() {
        return Err(StorageError::conflict(
            "Migration execution expired before catalog handoff",
        ));
    }
    *guard = next;
    Ok(generation)
}
