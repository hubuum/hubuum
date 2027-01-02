use super::*;
use hubuum_storage_core::artifacts::{ArtifactReference, DestinationId};
use hubuum_storage_core::history_archive_encoded_size;
use hubuum_storage_core::{
    HistoryArchiveCopyCatalog, HistoryArchiveRetiredSource, HistoryArchiveSourceRetirement,
    HistoryWarmArchiveReadback,
};
use hubuum_storage_core::{HistoryArchiveDispatchReceipt, HistoryArchiveRefusalCheck};
use hubuum_storage_core::{
    HistoryArchiveHandoffRecord, HistoryArchiveHandoffSettlement, HistoryArchiveHandoffStatus,
    HistoryArchiveLiveHandoff, HistoryArchiveRecoveryAttempt, HistoryArchiveRetainedHandoff,
    HistoryArchiveRewriteInventory, HistoryArchiveRewriteTargets,
};
use hubuum_storage_core::{
    HistoryArchiveKeyResolution, HistoryArchiveKeySource, HistoryArchiveSettledPublication,
    HistoryArchiveSubmissionKey, HistoryReaderCutoff, HistoryWarmArchiveTask,
};
use hubuum_storage_core::{
    HistoryArchiveMigratedCustody, HistoryWarmMigrationAttempt, HistoryWarmMigrationAttemptRequest,
    HistoryWarmMigrationPublication,
};
use hubuum_storage_core::{HistoryArchiveMovementTransition, LifecycleAuditMembership};
use hubuum_storage_core::{
    HistoryArchiveReadyResult, HistoryArchiveRetrievalAccess, HistoryArchiveRetrievalInventory,
    HistoryArchiveRetrievalSnapshot, HistoryArchiveRetrievalState, HistoryArchiveTaskReview,
    TaskExplicitTarget,
};
use hubuum_storage_core::{
    HistoryArchiveRetrievalAdmission, HistoryArchiveRetrievalBlock,
    HistoryArchiveRetrievalObservation, HistoryArchiveRetrievalPoll,
    HistoryArchiveRetrievalRequest, HistoryArchiveTaskOutcome,
};
use hubuum_storage_core::{HistoryArchiveTimelineSnapshot, HistoryArchiveTimelineStage};
use hubuum_storage_core::{
    HistoryExpiryTaskAdmission, HistoryWarmMigrationSubmission, HistoryWarmMigrationTask,
};
use serde_json::json;
use std::num::NonZeroU64;
mod migration;
mod retrieval;
mod timeline;
use hubuum_storage_core::{
    ArchiveDestinationReference, HistoryArchiveCatalogWindow, HistoryArchiveCatalogWindowReview,
    HistoryArchiveDestinationReview,
};
pub(super) mod scheduled;

#[derive(Clone)]
pub(super) struct RetainedPublication {
    request: HistoryArchivePublicationRequest,
    verified_manifest_digest: Option<[u8; 32]>,
    catalog_generation: Option<HistoryArchiveCatalogGeneration>,
}

impl RetainedPublication {
    pub(super) fn manifest(&self) -> &HistoryArchivePublicationManifest {
        self.request.manifest()
    }
}

#[derive(Clone)]
struct SettledHandoff {
    record: HistoryArchiveHandoffRecord,
    reader_cutoff: HistoryReaderCutoff,
}

#[derive(Clone)]
struct RetiredHotSource {
    dataset: Uuid,
    custody: Option<HistoryArchiveMigratedCustody>,
    publication: Uuid,
    source: HistoryArchiveRetiredSource,
    receipt: HistoryArchiveSourceRetirement,
}

#[derive(Clone, Default)]
pub(super) struct MemoryHistoryArchive {
    scan_pages: BTreeMap<hubuum_storage_core::artifacts::DestinationId, scheduled::ScanPage>,
    catalogs: BTreeMap<ResourceIdentity, HistoryArchiveCatalog>,
    pub(super) claims: BTreeMap<Uuid, RetainedPublication>,
    pub(super) publication_claim_bytes: usize,
    handoff_records: BTreeMap<Uuid, SettledHandoff>,
    migration_attempts: BTreeMap<TaskIdentity, migration::RetainedAttempt>,
    retired_sources: BTreeMap<(ResourceIdentity, VersionIdentity), RetiredHotSource>,
    pub(super) movement_membership: BTreeMap<Uuid, LifecycleAuditMembership>,
    movement_revisions: BTreeMap<TaskIdentity, NonZeroU64>,
    task_handoffs: BTreeMap<TaskIdentity, BTreeSet<Uuid>>,
    latest_handoff: BTreeMap<(ResourceIdentity, VersionIdentity), (i64, Uuid)>,
    captures: BTreeMap<Uuid, HistoryArchiveCapture>,
    timeline_members: BTreeMap<Uuid, timeline::Member>,
    preparing_tasks: BTreeSet<Uuid>,
    historical: BTreeMap<(ResourceIdentity, VersionIdentity), BTreeSet<ArtifactReference>>,
    staging_bytes: usize,
    capture_reservations: BTreeMap<Uuid, usize>,
    retrievals: retrieval::Reservations,
}

pub(super) struct TaskContinuation {
    pub(super) checkpoint: Option<StorageTaskCheckpoint>,
    pub(super) deadline: DateTime<Utc>,
}

impl MemoryHistoryArchive {
    fn record_handoff(
        &mut self,
        record: HistoryArchiveHandoffRecord,
        reader_cutoff: HistoryReaderCutoff,
    ) {
        let manifest = record.manifest();
        let target = manifest.identity();
        let id = manifest.publication_id();
        let order = (manifest.generation().value(), id);
        let latest = self
            .latest_handoff
            .entry((target.resource(), target.version()))
            .or_insert(order);
        *latest = (*latest).max(order);
        if let Some((_, run, _)) = manifest.movement_task() {
            self.task_handoffs.entry(run).or_default().insert(id);
        }
        self.handoff_records.insert(
            id,
            SettledHandoff {
                record,
                reader_cutoff,
            },
        );
    }

    pub(super) fn claim_continuation(
        &self,
        state: &MemoryState,
        id: TaskId,
    ) -> Result<Option<TaskContinuation>, StorageError> {
        let task = &state.tasks[&id.id()];
        if task.kind != StorageTaskKind::HistoryExpiry {
            return Ok(None);
        }
        let run = state.task_identity(id)?;
        if let Some(attempt) = self.migration_attempts.get(&run) {
            let evidence = state
                .logical_identities
                .record(StorageIdentityTarget::Task(id))?;
            let stored = task.projection()?;
            let work =
                HistoryWarmMigrationTask::from_task(&stored, &evidence)?.ok_or_else(|| {
                    StorageError::conflict("Retained migration differs from the claimed task")
                })?;
            let saved = attempt.continuation(&work, stored.checkpoint())?;
            if stored.checkpoint() == saved.checkpoint.as_ref()
                && stored
                    .control()
                    .deadline()
                    .is_some_and(|end| end <= saved.deadline)
            {
                return Ok(None);
            }
            return Ok(Some(saved));
        }
        if let Some(queued) = &task.checkpoint {
            if queued.format() == HistoryWarmMigrationTask::PUBLICATION_CHECKPOINT_FORMAT {
                return Err(StorageError::conflict(
                    "Migration checkpoint has no protected publication",
                ));
            }
            return Ok(None);
        }
        let Some(publications) = self.task_handoffs.get(&run) else {
            return Ok(None);
        };
        let evidence = state
            .logical_identities
            .record(StorageIdentityTarget::Task(id))?;
        let Some(work) = HistoryWarmArchiveTask::from_task(&task.projection()?, &evidence)? else {
            return Ok(None);
        };
        let deadline = publications
            .iter()
            .map(|id| self.handoff_records[id].record.manifest())
            .filter(|manifest| manifest.movement_task() == Some((id, run, &work)))
            .map(HistoryArchivePublicationManifest::movement_resume_cutoff)
            .min();
        deadline
            .map(|at| {
                Ok(TaskContinuation {
                    checkpoint: Some(work.publication_checkpoint()?),
                    deadline: at,
                })
            })
            .transpose()
    }

    pub(super) fn retired_task_source(
        &self,
        state: &MemoryState,
        id: TaskId,
        checkpoint: Option<&StorageTaskCheckpoint>,
    ) -> Result<Option<StorageRecordIdentity>, StorageError> {
        let stored = &state.tasks[&id.id()];
        if stored.kind != StorageTaskKind::HistoryExpiry || self.retired_sources.is_empty() {
            return Ok(None);
        }
        let evidence = state
            .logical_identities
            .record(StorageIdentityTarget::Task(id))?;
        let Some(work) = HistoryWarmArchiveTask::from_task(&stored.projection()?, &evidence)?
        else {
            return Ok(None);
        };
        let target = work.sample().target();
        let Some(retired) = self
            .retired_sources
            .get(&(target.resource(), target.version()))
        else {
            return Ok(None);
        };
        let run = state.task_identity(id)?;
        let handoff = &self.handoff_records[&retired.publication].record;
        let source_exists = state.history.iter().any(|entry| {
            entry
                .logical_identity
                .subject()
                .and_then(StorageIdentitySubject::record_identity)
                == Some(target)
        });
        Ok(
            (handoff.manifest().movement_task() == Some((id, run, &work))
                && !source_exists
                && checkpoint == Some(&work.publication_checkpoint()?))
            .then_some(target),
        )
    }

    fn retired_primary(
        &self,
        dataset: Uuid,
        request: &HistoryArchiveCaptureRequest,
        catalog: &HistoryArchiveCatalog,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<hubuum_storage_core::HistoryArchiveRetiredPrimary>, StorageError> {
        let Some(member) = request.retained_member(catalog) else {
            return Ok(None);
        };
        let target = member.identity();
        let Some(retired) = self
            .retired_sources
            .get(&(target.resource(), target.version()))
        else {
            return Ok(None);
        };
        if retired.dataset != dataset {
            return Ok(None);
        }
        let receipt = self.handoff_records[&retired.publication]
            .record
            .publication()
            .source_receipt()?
            .with_migrated_custody(retired.custody.clone())
            .bind_dataset(retired.dataset, dataset, permit.application())?;
        retired
            .source
            .observe(&receipt, catalog, request.selection(), permit.application())
            .map(Some)
    }

    pub(super) fn has_catalogued_version(&self, target: StorageRecordIdentity) -> bool {
        self.catalogs
            .get(&target.resource())
            .is_some_and(|catalog| catalog.versions().iter().any(|v| v.identity() == target))
    }
    pub(super) fn warm_version_owner(
        &self,
        target: StorageRecordIdentity,
    ) -> Option<(TaskId, TaskIdentity, &HistoryWarmArchiveTask)> {
        self.claims
            .values()
            .map(RetainedPublication::manifest)
            .filter(|manifest| manifest.identity() == target)
            .find_map(HistoryArchivePublicationManifest::movement_task)
    }
    pub(super) fn receipt_scope_for_task(
        &self,
        task: hubuum_domain::TaskIdentity,
        id: TaskId,
        evidence: &StorageIdentityEvidence,
    ) -> Option<hubuum_storage_core::HistoryArchiveReceiptScope> {
        self.captures
            .get(&Uuid::from_bytes(*task.as_bytes()))
            .filter(|capture| capture.matches_task(id, evidence))
            .and_then(HistoryArchiveCapture::receipt_scope)
    }

    fn remaining_after_claim(&self, id: Uuid) -> Result<usize, StorageError> {
        let bytes = self.claims[&id].request.retained_manifest_bytes()?;
        self.publication_claim_bytes
            .checked_sub(bytes)
            .ok_or_else(|| StorageError::unavailable("Archive reservation accounting differs"))
    }
    pub(super) fn require_no_publication_claim(&self, parent: Uuid) -> Result<(), StorageError> {
        if self.claims.contains_key(&parent) {
            return Err(StorageError::unavailable(
                "Publication still owns an unfinished artifact claim",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
impl MemoryHistoryArchive {
    pub(super) fn remove_execution_binding_for_fixture(&mut self, id: Uuid) {
        let mut wire =
            serde_json::to_value(self.captures.get(&id).expect("owned fixture capture")).unwrap();
        wire.as_object_mut().unwrap().remove("execution");
        self.captures
            .insert(id, serde_json::from_value(wire).unwrap());
    }
    pub(super) fn reserved_for_fixture(&self, id: Uuid) -> u64 {
        self.captures
            .get(&id)
            .expect("fixture capture")
            .reserved_read_bytes()
    }
}

fn warm_candidate(
    state: &MemoryState,
    primary: &SelectedPrimary<'_>,
) -> Result<HistoryExpiryCandidate, StorageError> {
    let SelectedPrimary::Row { entry, .. } = primary else {
        return Err(StorageError::conflict(
            "Warm archive movement requires a closed collection version",
        ));
    };
    let closed = entry
        .valid_to
        .filter(|_| entry.operation != StorageHistoryOperation::Delete)
        .ok_or_else(|| {
            StorageError::conflict("Warm archive movement requires a closed collection version")
        })?;
    if entry.logical_identity.has_unknown_restore_source() {
        return Err(StorageError::conflict(
            "Warm archive source has unresolved restore ancestry",
        ));
    }
    HistoryExpiryCandidate::from_evidence(
        StorageIdentityHistoryKind::Collection,
        &entry.logical_identity,
        Some(HistoryRetentionAnchor::Closed(closed)),
        state.history_candidate_has_dependency(
            StorageIdentityHistoryKind::Collection,
            &entry.logical_identity,
        ),
    )
    .map_err(invalid_contract_value)?
    .ok_or_else(|| StorageError::conflict("Warm archive source has unresolved identity"))
}
fn warm_source(
    state: &MemoryState,
    target: StorageRecordIdentity,
) -> Result<SelectedPrimary<'_>, StorageError> {
    let selection = HistoryArchiveSelection::new(
        StorageBackupHistorySection::CollectionHistory,
        target.resource(),
        HistoryArchivePoint::Exact {
            version: target.version(),
        },
    );
    select_primary(state, &selection, &mut 0)
}

pub(crate) fn warm_candidate_for(
    state: &MemoryState,
    target: StorageRecordIdentity,
) -> Result<HistoryExpiryCandidate, StorageError> {
    warm_candidate(state, &warm_source(state, target)?)
}

pub(crate) fn require_publishable_warm_source(
    state: &MemoryState,
    target: StorageRecordIdentity,
) -> Result<(), StorageError> {
    match materialize_primary(warm_source(state, target)?)? {
        HistoryArchiveInput::Available(_) => Ok(()),
        _ => Err(StorageError::conflict(
            "Warm archive source is unavailable within publication limits",
        )),
    }
}

impl MemoryHistoryArchive {
    pub(super) fn reclaim_expired_inputs(
        &mut self,
        now: DateTime<Utc>,
        selected: impl Fn(&Uuid) -> bool,
    ) -> usize {
        let expired: Vec<_> = self
            .captures
            .iter()
            .filter(|(id, c)| {
                c.available_until() <= now
                    && selected(id)
                    && !self
                        .claims
                        .values()
                        .any(|claim| claim.manifest().capture() == **id)
            })
            .take(16)
            .map(|(id, _)| *id)
            .collect();
        let count = expired.len();
        for id in expired {
            if let Some(old) = self.captures.remove(&id) {
                self.timeline_members.remove(&id);
                self.retrievals.reclaim(id);
                self.preparing_tasks.remove(&id);
                if let Some(descriptor) = old.archive() {
                    let identity = descriptor.identity();
                    self.historical
                        .entry((identity.resource(), identity.version()))
                        .or_default()
                        .insert(descriptor.location().clone());
                }
                self.staging_bytes -= self
                    .capture_reservations
                    .remove(&old.id())
                    .expect("capture reservation");
            }
        }
        count
    }
}

pub(super) fn capture_on_admission(
    state: &mut MemoryState,
    mut request: HistoryArchiveCaptureRequest,
    task: Option<(TaskId, &StorageIdentityEvidence)>,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<HistoryArchiveCapture, StorageError> {
    entry(state, permit)?;
    let primary = select_primary(state, request.selection(), &mut 0)?;
    if let Some(id) = request.movement_task() {
        let task = state
            .tasks
            .get(&id.id())
            .filter(|task| task.kind == StorageTaskKind::HistoryExpiry);
        request.authorize_movement(
            (
                state.task_identity(id)?,
                task.and_then(|task| task.request_payload.as_ref()),
            ),
            task.and_then(|task| task.control.deadline())
                .ok_or_else(|| {
                    StorageError::conflict("Archive task lacks its original deadline")
                })?,
            &state.history_lifecycle_snapshot()?,
            &warm_candidate(state, &primary)?,
        )?;
    }
    let resource = request.selection().resource();
    let catalog = state
        .history_archive
        .catalogs
        .get(&resource)
        .cloned()
        .unwrap_or_else(|| HistoryArchiveCatalog::empty(resource));
    let input = if matches!(primary, SelectedPrimary::Unavailable)
        && let Some(retired) = state.history_archive.retired_primary(
            state.archive_dataset,
            &request,
            &catalog,
            permit,
        )? {
        HistoryArchiveInput::RetiredPrimary(retired)
    } else {
        materialize_primary(primary)?
    };
    let now = Utc::now();
    let capture =
        HistoryArchiveCapture::capture_for_execution(request, &catalog, permit, input, now, task)?;
    state.validate_archive_read_group(&capture, now)?;
    let capture_bytes = history_archive_encoded_size(&capture, HISTORY_ARCHIVE_CAPTURE_BYTES)? + 64;
    state.require_archive_task_lease(permit.execution_scope().task_lease())?;
    state.history_archive.reclaim_expired_inputs(now, |_| true);
    let bytes = state.history_archive.staging_bytes;
    if state.history_archive.captures.len() >= HISTORY_ARCHIVE_MAX_CAPTURES
        || bytes + capture_bytes > HISTORY_ARCHIVE_STAGING_BYTES
    {
        return Err(capture.staging_budget_error());
    }
    if state.history_archive.captures.contains_key(&capture.id()) {
        return Err(StorageError::conflict(
            "Archive capture identity already exists",
        ));
    }
    state.history_archive.staging_bytes += capture_bytes;
    state
        .history_archive
        .capture_reservations
        .insert(capture.id(), capture_bytes);
    state
        .history_archive
        .captures
        .insert(capture.id(), capture.clone());
    Ok(capture)
}

fn entry(state: &MemoryState, permit: &HistoryArchiveExecutionPermit) -> Result<(), StorageError> {
    let owner = permit.application().owner().ok_or_else(|| {
        StorageError::unavailable("Archive reads require their original registered runtime")
    })?;
    state.ensure_application_permit(permit.application())?;
    if state
        .runtime_registrations
        .get(&owner.id())
        .is_none_or(|registration| {
            registration.history_protocol != owner.history_protocol()
                || (!registration.history_protocol.supports_online()
                    && !state.history_lifecycle.authority().expiry().is_empty())
        })
    {
        return Err(StorageError::unavailable(
            "Archive runtime ownership or history protocol is unavailable",
        ));
    }
    // A lost handoff response can re-enter the original producer without a
    // write. Check the durable stop request before it can reopen provider bytes.
    if let Some(lease) = permit.execution_scope().task_lease()
        && state
            .history_archive
            .claims
            .get(&permit.producer().parent().id())
            .is_some_and(|claim| claim.manifest().movement_task().is_some())
    {
        state.require_archive_task_lease(Some(lease))?;
    }
    Ok(())
}
fn retirement_publication<'a>(
    state: &'a MemoryState,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<Option<&'a HistoryArchiveSettledPublication>, StorageError> {
    entry(state, permit)?;
    let lease = permit
        .execution_scope()
        .task_lease()
        .ok_or_else(|| StorageError::conflict("Warm archive retirement requires a task lease"))?;
    state.require_archive_task_lease(Some(lease))?;
    if !permit
        .application()
        .owner()
        .is_some_and(|owner| owner.history_protocol().supports_online())
    {
        return Ok(None);
    }
    let id = lease.task_id();
    let run = state.task_identity(id)?;
    let Some(publications) = state.history_archive.task_handoffs.get(&run) else {
        return Ok(None);
    };
    let evidence = state
        .logical_identities
        .record(StorageIdentityTarget::Task(id))?;
    let task = &state.tasks[&id.id()];
    let Some(work) = HistoryWarmArchiveTask::from_task(&task.projection()?, &evidence)? else {
        return Ok(None);
    };
    if task.checkpoint.as_ref() != Some(&work.publication_checkpoint()?)
        || expiry_pending(state, work.sample().target().resource())
    {
        return Ok(None);
    }
    let now = Utc::now();
    let mut matches = publications
        .iter()
        .map(|id| &state.history_archive.handoff_records[id])
        .filter(|handoff| {
            let manifest = handoff.record.manifest();
            manifest.movement_task() == Some((id, run, &work))
                && manifest.original_history().incarnation()
                    == permit.application().fence().incarnation()
                && now < manifest.movement_resume_cutoff()
                && !state
                    .history_publications
                    .has_readers_through(handoff.reader_cutoff)
        });
    let first = matches.next();
    if matches.next().is_some() {
        return Err(StorageError::conflict("Ambiguous warm archive handoff"));
    }
    Ok(first.map(|handoff| handoff.record.publication()))
}

fn row(entry: &MemoryHistoryEntry) -> Result<Option<HistoryArchiveRow>, StorageError> {
    let MemoryHistoryValue::Collection(collection) = &entry.value else {
        return Ok(None);
    };
    let identity = entry
        .logical_identity
        .subject()
        .and_then(StorageIdentitySubject::record_identity)
        .ok_or_else(|| StorageError::unavailable("Collection history identity is unresolved"))?;
    HistoryArchiveRow::new(identity, entry.valid_from, entry.valid_to, json!({
        "id":collection.id().id(), "name":collection.name(), "description":collection.description(),
        "created_at":collection.created_at(), "updated_at":collection.updated_at(),
        "parent_collection_id":collection.parent_collection_id().map(CollectionId::id),
        "revision":collection.revision().get(), "logical_identity":entry.logical_identity
    })).map(Some)
}
pub(super) fn expiry_pending(state: &MemoryState, resource: ResourceIdentity) -> bool {
    state
        .history_lifecycle
        .authority()
        .expiry()
        .archive_excluded_collections()
        .any(|excluded| excluded == resource)
}

enum SelectedPrimary<'a> {
    Row {
        entry: &'a MemoryHistoryEntry,
        collection: &'a StorageCollection,
        facts: HistoryArchiveAuthorization,
    },
    CompleteEmpty,
    Unavailable,
    Inaccessible,
}

/// Share the bounded resource scan between point reads and an entire publication batch.
fn scan_collection_history<'a>(
    state: &'a MemoryState,
    resource: ResourceIdentity,
    examined: &mut usize,
    mut visit: impl FnMut(
        StorageRecordIdentity,
        &'a MemoryHistoryEntry,
        &'a StorageCollection,
    ) -> Result<(), StorageError>,
) -> Result<Option<DateTime<Utc>>, StorageError> {
    if expiry_pending(state, resource) {
        return Ok(None);
    }
    let mut created_at = None;
    for collection in state.collections.values() {
        if *examined == HISTORY_ARCHIVE_MAX_VERSIONS {
            return Err(StorageError::input_too_large(
                "History scope candidate budget exceeded",
            ));
        }
        *examined += 1;
        let evidence = state
            .logical_identities
            .record(StorageIdentityTarget::Resource {
                kind: StorageIdentityResourceKind::Collection,
                id: collection.id().into(),
            })?;
        if evidence
            .subject()
            .and_then(StorageIdentitySubject::record_identity)
            .is_some_and(|id| id.resource() == resource)
        {
            created_at = Some(collection.created_at());
            break;
        }
    }
    if created_at.is_none() {
        return Ok(None);
    }
    for entry in &state.history {
        if *examined == HISTORY_ARCHIVE_MAX_VERSIONS {
            return Err(StorageError::input_too_large(
                "History capture candidate budget exceeded",
            ));
        }
        *examined += 1;
        let Some(identity) = entry
            .logical_identity
            .subject()
            .and_then(StorageIdentitySubject::record_identity)
            .filter(|id| id.resource() == resource)
        else {
            continue;
        };
        if let MemoryHistoryValue::Collection(collection) = &entry.value {
            visit(identity, entry, collection)?;
        }
    }
    Ok(created_at)
}

fn select_primary<'a>(
    state: &'a MemoryState,
    selection: &HistoryArchiveSelection,
    examined: &mut usize,
) -> Result<SelectedPrimary<'a>, StorageError> {
    if selection.family() != StorageBackupHistorySection::CollectionHistory {
        return Ok(SelectedPrimary::Inaccessible);
    }
    let mut selected = None;
    let created_at = scan_collection_history(
        state,
        selection.resource(),
        examined,
        |identity, entry, collection| {
            if selection.matches_interval(identity, entry.valid_from, entry.valid_to) {
                if selected.is_some() {
                    return Err(StorageError::backend_failure(
                        "Ambiguous collection history intervals",
                    ));
                }
                selected = Some(SelectedPrimary::Row {
                    entry,
                    collection,
                    facts: HistoryArchiveAuthorization::new(
                        collection.id(),
                        identity,
                        collection.name(),
                    )?,
                });
            }
            Ok(())
        },
    )?;
    let Some(created_at) = created_at else {
        return Ok(SelectedPrimary::Inaccessible);
    };
    Ok(selected.unwrap_or_else(|| {
        if matches!(selection.point(),HistoryArchivePoint::AsOf{at} if *at<created_at) {
            SelectedPrimary::CompleteEmpty
        } else {
            SelectedPrimary::Unavailable
        }
    }))
}

fn select(
    state: &MemoryState,
    selection: &HistoryArchiveSelection,
    examined: &mut usize,
) -> Result<HistoryArchiveInput, StorageError> {
    materialize_primary(select_primary(state, selection, examined)?)
}

fn materialize_primary(primary: SelectedPrimary<'_>) -> Result<HistoryArchiveInput, StorageError> {
    Ok(match primary {
        SelectedPrimary::Row {
            entry,
            collection,
            facts,
        } => {
            if collection.name().len() + collection.description().len() > HISTORY_ARCHIVE_ROW_BYTES
            {
                HistoryArchiveInput::BudgetLimited(facts)
            } else {
                match row(entry) {
                    Ok(Some(row)) => HistoryArchiveInput::Available(row),
                    Ok(None) => HistoryArchiveInput::Unavailable,
                    Err(error) if error.kind() == StorageErrorKind::InputTooLarge => {
                        HistoryArchiveInput::BudgetLimited(facts)
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        SelectedPrimary::CompleteEmpty => HistoryArchiveInput::CompleteEmpty,
        SelectedPrimary::Unavailable | SelectedPrimary::Inaccessible => {
            HistoryArchiveInput::Unavailable
        }
    })
}

// Recovery can settle a verified copy even if restore or erasure removed the
// original task. A reused integer ID must never receive its checkpoint.
fn movement_checkpoint(
    state: &MemoryState,
    manifest: &HistoryArchivePublicationManifest,
    live: bool,
) -> Result<Option<(i32, StorageTaskCheckpoint)>, StorageError> {
    let Some((id, run, work)) = manifest.movement_task() else {
        return Ok(None);
    };
    let task = state
        .tasks
        .get(&id.id())
        .filter(|task| !task.status.is_terminal() && task.kind == StorageTaskKind::HistoryExpiry);
    if let Some(task) = task
        && state.task_identity(id)? == run
        && task.request_payload.as_ref() == Some(&work.queue_payload()?)
        && task.attempt_count > 0
        && task.started_at.is_some()
        && task.control.deadline().is_some()
    {
        let checkpoint = work.publication_checkpoint()?;
        if task
            .checkpoint
            .as_ref()
            .is_some_and(|current| current != &checkpoint)
        {
            if !live {
                return Ok(None);
            }
            return Err(StorageError::conflict(
                "Warm archive task already has a different checkpoint",
            ));
        }
        return Ok(Some((id.id(), checkpoint)));
    }
    if live {
        return Err(StorageError::conflict(
            "Original warm archive task is unavailable",
        ));
    }
    Ok(None)
}

pub(super) fn rewrite_inventory(
    state: &MemoryState,
    targets: &HistoryArchiveRewriteTargets,
    fence: ApplicationFence,
) -> Result<HistoryArchiveRewriteInventory, StorageError> {
    let mut scan = targets.begin_inventory(fence);
    let mut snapshot = CopyInventorySnapshot::default();
    while let Some(target) = scan.next_target() {
        scan.record(copy_history_in_snapshot(
            state,
            target,
            fence,
            &mut snapshot,
        )?)?;
    }
    scan.finish()
}

impl MemoryHistoryArchive {
    pub(super) fn protected_catalog(
        &self,
        resource: ResourceIdentity,
    ) -> Option<&HistoryArchiveCatalog> {
        self.catalogs.get(&resource)
    }

    pub(super) fn plan_archive_withdrawal(
        &self,
        decision: &hubuum_storage_core::ArchiveErasureDecision,
    ) -> Result<Vec<hubuum_storage_core::HistoryArchiveCatalogUpdate>, StorageError> {
        // Validate every affected catalog before mutating this in-memory transaction.
        let resources: BTreeSet<_> = decision
            .targets()
            .iter()
            .map(|target| target.resource())
            .collect();
        let mut updates = Vec::new();
        for resource in resources {
            if let Some(catalog) = self.catalogs.get(&resource)
                && let Some(update) = decision.withdraw_from(catalog)?
            {
                updates.push(update);
            }
        }
        Ok(updates)
    }

    pub(super) fn commit_catalog_update(
        &mut self,
        update: hubuum_storage_core::HistoryArchiveCatalogUpdate,
    ) {
        let resource = update.catalog().resource();
        for (version, location) in update.displaced() {
            self.historical
                .entry((resource, *version))
                .or_default()
                .insert(location.clone());
        }
        self.catalogs.insert(resource, update.into_catalog());
    }
}

pub(super) fn copy_history(
    state: &MemoryState,
    target: StorageRecordIdentity,
    fence: ApplicationFence,
) -> Result<HistoryArchiveCopyHistory, StorageError> {
    copy_history_in_snapshot(state, target, fence, &mut CopyInventorySnapshot::default())
}

#[derive(Default)]
struct CopyInventorySnapshot {
    catalog: Option<HistoryArchiveCopyCatalog>,
    retrievals: Option<HistoryArchiveRetrievalInventory>,
}

fn copy_history_in_snapshot(
    state: &MemoryState,
    target: StorageRecordIdentity,
    fence: ApplicationFence,
    snapshot: &mut CopyInventorySnapshot,
) -> Result<HistoryArchiveCopyHistory, StorageError> {
    if state.application_control.fence() != fence {
        return Err(StorageError::conflict(
            "Archive pin observation fence changed",
        ));
    }
    let pins = state
        .history_archive
        .captures
        .values()
        .filter_map(HistoryArchiveCapture::archive)
        .filter(|descriptor| descriptor.identity() == target)
        .map(|descriptor| descriptor.location().clone());
    let reclaimed = state
        .history_archive
        .historical
        .get(&(target.resource(), target.version()))
        .into_iter()
        .flatten()
        .cloned();
    if snapshot
        .catalog
        .as_ref()
        .is_none_or(|index| index.resource() != target.resource())
    {
        let empty = HistoryArchiveCatalog::empty(target.resource());
        let catalog = state
            .history_archive
            .catalogs
            .get(&target.resource())
            .unwrap_or(&empty);
        snapshot.catalog = Some(HistoryArchiveCopyCatalog::new(catalog));
    }
    let catalog = snapshot
        .catalog
        .as_ref()
        .expect("catalog loaded for this resource");
    let migrations: Vec<_> = state
        .history_archive
        .migration_attempts
        .values()
        .filter_map(|attempt| attempt.inventory_for(target))
        .collect();
    let pending = state
        .history_archive
        .claims
        .values()
        .filter(|claim| claim.manifest().identity() == target)
        .map(|claim| claim.request.inventory_commitment())
        .chain(migrations.iter().map(|(digest, _)| *digest));
    let settled = state
        .history_archive
        .latest_handoff
        .get(&(target.resource(), target.version()))
        .map(|(_, id)| &state.history_archive.handoff_records[id].record);
    let published = migrations
        .iter()
        .filter_map(|(digest, reference)| reference.map(|reference| (reference, *digest)));
    let mut copies = HistoryArchiveCopyHistory::from_copy_catalog(
        target,
        fence,
        catalog,
        pins,
        reclaimed.chain(published.clone().map(|(reference, _)| reference.clone())),
        pending,
    )?
    .with_source_captures(
        state
            .history_archive
            .captures
            .values()
            .filter(|capture| {
                capture
                    .authorization()
                    .is_some_and(|facts| facts.identity() == target)
            })
            .map(HistoryArchiveCapture::id),
    )?
    .with_result_copies(state.artifacts.result_copies_for(target))?
    .with_settled_handoff(settled)?;
    for (reference, digest) in published {
        copies = copies.with_settled_artifact(reference.clone(), digest)?;
    }
    let copies = if copies.locations().is_empty() {
        copies
    } else {
        let index = match &mut snapshot.retrievals {
            Some(existing) => existing,
            slot @ None => slot.insert(state.history_archive.retrievals.inventory()?),
        };
        let readers = state
            .history_archive
            .captures
            .values()
            .filter_map(|capture| {
                let source = capture.archive()?.location().identity();
                Some((capture.id(), source.clone()))
            });
        copies
            .with_retrieval_inventory(index)
            .with_segment_readers(readers)?
    };
    Ok(
        match state
            .history_archive
            .retired_sources
            .get(&(target.resource(), target.version()))
        {
            Some(retired) => copies.with_source_retirement(retired.receipt.clone()),
            None => copies,
        },
    )
}

fn require_archive_recovery(
    state: &MemoryState,
    request: &HistoryArchiveCleanupRequest,
) -> Result<(), StorageError> {
    if state.application_control.fence() != request.fence()
        || state.application_control.released_revision().is_some()
        || !state.runtime_registrations.is_empty()
    {
        return Err(StorageError::unavailable(
            "Offline archive cleanup requires the same quarantined image",
        ));
    }
    Ok(())
}

fn retained_capture<'a>(
    state: &'a MemoryState,
    request: &HistoryArchiveCleanupRequest,
    claim: &RetainedPublication,
) -> Result<(&'a HistoryArchiveCapture, [Uuid; 2]), StorageError> {
    let manifest = claim.manifest();
    let capture = state
        .history_archive
        .captures
        .get(&manifest.capture())
        .filter(|_| {
            state
                .history_archive
                .claims
                .values()
                .filter(|other| other.manifest().capture() == manifest.capture())
                .count()
                == 1
        })
        .ok_or_else(|| StorageError::unavailable("Original archive capture pin is unavailable"))?;
    let ownership = state
        .history_publications
        .isolated_archive_ownership(request, manifest)?;
    Ok((capture, ownership))
}

fn cleanup_claim(
    state: &MemoryState,
    request: &HistoryArchiveCleanupRequest,
) -> Result<HistoryArchiveCleanupClaim, StorageError> {
    require_archive_recovery(state, request)?;
    let claim = state
        .history_archive
        .claims
        .get(&request.publication())
        .ok_or_else(|| StorageError::unavailable("Original archive claim is unavailable"))?;
    if claim.catalog_generation.is_some() {
        return Err(StorageError::conflict(
            "Catalogued history requires retained-copy reconciliation",
        ));
    }
    let manifest = claim.manifest();
    let (capture, ownership) = retained_capture(state, request, claim)?;
    HistoryArchiveCleanupClaim::from_retained(
        request,
        manifest.clone(),
        capture,
        claim.request.intent().encoded().to_vec(),
        ownership,
        claim.verified_manifest_digest,
        &copy_history(state, manifest.identity(), request.fence())?,
    )
}

fn handoff_status(
    state: &MemoryState,
    request: &HistoryArchiveCleanupRequest,
) -> Result<HistoryArchiveHandoffStatus, StorageError> {
    require_archive_recovery(state, request)?;
    let claim = state.history_archive.claims.get(&request.publication());
    if let Some(record) = state
        .history_archive
        .handoff_records
        .get(&request.publication())
    {
        if claim.is_some() {
            return Err(StorageError::conflict(
                "Reconciled archive still has an active claim",
            ));
        }
        record.record.confirm(request)?;
        return Ok(HistoryArchiveHandoffStatus::Reconciled);
    }
    let Some((claim, generation)) = claim.and_then(|c| c.catalog_generation.map(|g| (c, g))) else {
        return Ok(HistoryArchiveHandoffStatus::Unrecorded);
    };
    let (capture, ownership) = retained_capture(state, request, claim)?;
    let manifest = claim.manifest();
    let catalog = state
        .history_archive
        .catalogs
        .get(&manifest.identity().resource())
        .ok_or_else(|| StorageError::conflict("Published catalog is missing"))?;
    let attempt = HistoryArchiveRecoveryAttempt::from_retained(
        request,
        manifest.clone(),
        capture,
        claim.request.intent().encoded().to_vec(),
        ownership,
        claim.verified_manifest_digest,
    )?;
    let handoff =
        HistoryArchiveRetainedHandoff::from_catalog(attempt, capture, generation, catalog)?;
    Ok(HistoryArchiveHandoffStatus::Published(Box::new(handoff)))
}

fn verify_handoff_source(
    state: &MemoryState,
    permit: &HistoryArchiveExecutionPermit,
    manifest: &HistoryArchivePublicationManifest,
    descriptor: &HistoryArchiveDescriptor,
) -> Result<(), StorageError> {
    let resource = manifest.identity().resource();
    let capture = state
        .history_archive
        .captures
        .get(&manifest.capture())
        .ok_or_else(|| StorageError::unavailable("Original archive capture is unavailable"))?;
    manifest.validate_capture(capture, permit, Utc::now())?;
    if expiry_pending(state, resource) {
        return Err(StorageError::conflict(
            "Archive handoff conflicts with expiry",
        ));
    }
    let selection = HistoryArchiveSelection::new(
        StorageBackupHistorySection::CollectionHistory,
        resource,
        HistoryArchivePoint::Exact {
            version: manifest.identity().version(),
        },
    );
    let HistoryArchiveInput::Available(row) = select(state, &selection, &mut 0)? else {
        return Err(StorageError::conflict(
            "Archive handoff requires the exact retained primary version",
        ));
    };
    if !descriptor.matches_row(&row)? {
        return Err(StorageError::conflict(
            "Archive handoff differs from the retained primary version",
        ));
    }
    Ok(())
}

impl MemoryState {
    fn archive_collection(
        &self,
        id: CollectionId,
        resource: ResourceIdentity,
    ) -> Result<&StorageCollection, StorageError> {
        let missing = || StorageError::not_found("History request unavailable");
        let target = StorageIdentityTarget::Resource {
            kind: StorageIdentityResourceKind::Collection,
            id: id.into(),
        };
        let identity = self
            .logical_identities
            .record_ref(target)
            .map_err(|_| missing())?
            .subject()
            .and_then(StorageIdentitySubject::record_identity);
        self.collections
            .get(&id.id())
            .filter(|_| identity.is_some_and(|row| row.resource() == resource))
            .ok_or_else(missing)
    }

    fn check_archive_access<'a>(
        &self,
        principal: &StorageAuthorizationPrincipal,
        identity: PrincipalIdentity,
        local_admin: Option<&StorageAuthorizationGroupMembershipQuery>,
        collections: impl IntoIterator<Item = (CollectionId, ResourceIdentity, &'a str)>,
    ) -> Result<(), StorageError> {
        let missing = || StorageError::not_found("History request unavailable");
        let actor = principal.principal_id();
        let Some(StorageIdentitySubject::Principal { identity: current }) = self
            .logical_identities
            .record_ref(StorageIdentityTarget::Principal(actor))
            .map_err(|_| missing())?
            .subject()
        else {
            return Err(missing());
        };
        if !self.principals.contains_key(&actor.id())
            || current.known_identity() != Some(identity)
            || &StorageAuthorizationPrincipal::new(actor, principal_group_ids(self, actor))
                != principal
        {
            return Err(missing());
        }
        let require_grants =
            local_admin.is_some_and(|query| !self.has_authorization_group_membership(query));
        for (collection, resource, name) in collections {
            if self.archive_collection(collection, resource)?.name() != name {
                return Err(missing());
            }
            if require_grants
                && !principal_has_collection_permissions(
                    self,
                    actor,
                    collection,
                    &[StorageAuthorizationPermission::ReadCollection],
                )
            {
                return Err(StorageError::permission_denied("Permission denied"));
            }
        }
        Ok(())
    }

    fn validate_archive_read_group(
        &self,
        capture: &HistoryArchiveCapture,
        now: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let Some(id) = capture.read_budget_root() else {
            return Ok(());
        };
        let archive = &self.history_archive;
        let unavailable = || StorageError::unavailable("Archive read group unavailable");
        let root = if id == capture.id() {
            capture
        } else {
            archive.captures.get(&id).ok_or_else(unavailable)?
        };
        if archive.retrievals.is_withdrawn(id)
            || archive.retrievals.is_withdrawn(capture.id())
            || expiry_pending(self, root.selection().resource())
            || expiry_pending(self, capture.selection().resource())
        {
            return Err(unavailable());
        }
        capture.validate_read_root(root, now)
    }

    fn reserve_archive_read<T>(
        &mut self,
        id: Uuid,
        bytes: u64,
        now: DateTime<Utc>,
        result: impl FnOnce(&HistoryArchiveCapture) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let capture = self
            .history_archive
            .captures
            .get(&id)
            .expect("capture under lock");
        self.validate_archive_read_group(capture, now)?;
        let Some(root) = capture.read_budget_root() else {
            let capture = self
                .history_archive
                .captures
                .get_mut(&id)
                .expect("capture under lock");
            capture.reserve(bytes, now)?;
            return result(capture);
        };

        // Stage the pin and its result before the aggregate debit. A rejection
        // on either budget leaves both stored counters unchanged.
        let mut charged = capture.clone();
        charged.reserve(bytes, now)?;
        let observed = result(&charged)?;
        if root != id {
            self.history_archive
                .captures
                .get_mut(&root)
                .expect("validated read root under lock")
                .reserve(bytes, now)?;
        }
        self.history_archive.captures.insert(id, charged);
        Ok(observed)
    }

    fn record_archive_movement(
        &mut self,
        transition: HistoryArchiveMovementTransition<'_>,
        at: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let run = transition.run();
        let last = self
            .history_archive
            .movement_revisions
            .get(&run)
            .map_or(0, |n| n.get());
        let revision = last
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or_else(|| StorageError::unavailable("Archive movement revision exhausted"))?;
        let policy = transition.resolve_policy(self.history_lifecycle.authority().policies())?;
        let (event, membership) = transition.event(policy, revision, at)?;
        let id = event.event_id();
        self.append_archive_request_event(event)?;
        self.history_archive
            .movement_membership
            .insert(id, membership);
        self.history_archive
            .movement_revisions
            .insert(run, revision);
        Ok(())
    }

    pub(super) fn resume_archive_on(
        &mut self,
        id: Uuid,
        principal: PrincipalIdentity,
        access: HistoryArchiveRetrievalAccess,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveRetrievalSnapshot>, StorageError> {
        entry(self, permit)?;
        let archive = &self.history_archive;
        let Some(capture) = archive
            .captures
            .get(&id)
            .filter(|c| c.principal() == principal)
        else {
            return Ok(None);
        };
        let now = Utc::now();
        let task_collection = if let Some(task_id) = capture.task_id() {
            let Some(task) = self.tasks.get(&task_id.id()).filter(|task| {
                task.kind == StorageTaskKind::ArchiveQuery
                    && task.deleted_at.is_none()
                    && task.control.cancellation().is_none()
                    && !matches!(
                        task.status,
                        StorageTaskStatus::Cancelled | StorageTaskStatus::Failed
                    )
                    && self.task_outputs_visible(task_id)
                    && self.task_admission_claimable(task)
            }) else {
                return Ok(None);
            };
            let evidence = self
                .logical_identities
                .record(StorageIdentityTarget::Task(task_id))?;
            if !capture.matches_task(task_id, &evidence) {
                return Ok(None);
            }
            let Some(TaskExplicitTarget::Collection { collection_id }) =
                task.metadata.as_ref().and_then(|m| m.details().target())
            else {
                return Ok(None);
            };
            Some(collection_id)
        } else {
            None
        };
        let enrolled =
            archive
                .retrievals
                .subscription_state(capture, permit.application().fence(), now)?;
        let Some(readiness) =
            enrolled.or(task_collection.map(|_| HistoryArchiveRetrievalState::Preparing))
        else {
            return Ok(None);
        };
        if expiry_pending(self, capture.selection().resource()) {
            return Err(StorageError::unavailable("Archive source unavailable"));
        }
        let readiness = if access == HistoryArchiveRetrievalAccess::Withdraw {
            HistoryArchiveRetrievalState::Withdrawn
        } else {
            readiness
        };
        let snapshot = |capture: &HistoryArchiveCapture| match task_collection {
            Some(collection) => HistoryArchiveRetrievalSnapshot::from_task(
                capture.clone(),
                id,
                principal,
                collection,
                readiness,
                permit,
                now,
            ),
            None => HistoryArchiveRetrievalSnapshot::from_subscription(
                capture.clone(),
                id,
                principal,
                readiness,
                permit,
                now,
            ),
        };
        let observed = snapshot(capture)?;
        if access == HistoryArchiveRetrievalAccess::Withdraw {
            self.history_archive.retrievals.withdraw(id);
        } else if access == HistoryArchiveRetrievalAccess::ReserveRead
            && observed.preparation_until().is_some()
            && capture.can_read_retained(now)
        {
            let bytes = capture.read_attempt_bytes() as u64;
            return self
                .reserve_archive_read(id, bytes, now, snapshot)
                .map(Some);
        }
        if access == HistoryArchiveRetrievalAccess::PrepareTask {
            let lease = permit.execution_scope().task_lease().ok_or_else(|| {
                StorageError::conflict("Archive preparation requires an active worker lease")
            })?;
            self.require_archive_task_lease(Some(lease))?;
            if let Some(event) = observed.preparing_audit_event(lease.task_id(), now)?
                && !self.history_archive.preparing_tasks.contains(&id)
            {
                self.append_archive_request_event(event)?;
                self.history_archive.preparing_tasks.insert(id);
            }
        }
        Ok(Some(observed))
    }

    pub(super) fn archive_result_source(
        &self,
        id: TaskId,
        task: TaskIdentity,
    ) -> Result<(ResourceIdentity, Option<VersionIdentity>), StorageError> {
        let evidence = self
            .logical_identities
            .record(StorageIdentityTarget::Task(id))?;
        let pin = self
            .history_archive
            .captures
            .get(&Uuid::from_bytes(*task.as_bytes()))
            .filter(|pin| {
                pin.matches_task(id, &evidence)
                    && pin.available_until() > Utc::now()
                    && !self.history_archive.retrievals.is_withdrawn(pin.id())
                    && !expiry_pending(self, pin.selection().resource())
            })
            .ok_or_else(|| {
                StorageError::conflict("Archive result requires its available original source pin")
            })?;
        let version = pin
            .authorization()
            .map(|facts| facts.identity().version())
            .or(match *pin.selection().point() {
                HistoryArchivePoint::Exact { version } => Some(version),
                HistoryArchivePoint::AsOf { .. } => None,
            });
        Ok((pin.selection().resource(), version))
    }

    pub(super) fn withdraw_cancelled_archive_task(&mut self, id: TaskId) {
        if let Ok(identity) = self.task_identity(id) {
            let capture = Uuid::from_bytes(*identity.as_bytes());
            if self
                .history_archive
                .captures
                .get(&capture)
                .is_some_and(|pin| pin.task_id() == Some(id))
            {
                self.history_archive.retrievals.withdraw(capture);
            }
        }
    }
}

#[async_trait]
impl HistoryArchiveStorage for MemoryStorage {
    async fn handoff_history_warm_migration(
        &self,
        publication: &HistoryWarmMigrationPublication,
    ) -> Result<HistoryArchiveCatalogGeneration, StorageError> {
        migration::handoff(self, publication).await
    }

    async fn reserve_history_warm_migration_attempt(
        &self,
        request: HistoryWarmMigrationAttemptRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryWarmMigrationAttempt, StorageError> {
        migration::reserve(self, request, permit).await
    }

    async fn submit_history_warm_migration_task(
        &self,
        request: HistoryWarmMigrationSubmission,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryExpiryTaskAdmission, StorageError> {
        migration::submit(self, request, permit).await
    }

    async fn lookup_history_archive_submission(
        &self,
        key: &HistoryArchiveSubmissionKey,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveKeyResolution, StorageError> {
        let state = self.state.read_history_archive(permit).await?;
        entry(&state, permit)?;
        let result = match key.source(state.task_control.activation())? {
            HistoryArchiveKeySource::Legacy {
                principal,
                key,
                digest,
            } => {
                let Some(task) = state.tasks.values().find(|task| {
                    task.submitted_by == Some(principal)
                        && task.idempotency_key.as_deref() == Some(key.as_str())
                }) else {
                    return Ok(HistoryArchiveKeyResolution::Fresh);
                };
                if task.kind != StorageTaskKind::ArchiveQuery {
                    return Ok(HistoryArchiveKeyResolution::Unavailable);
                }
                HistoryArchiveKeyResolution::from_legacy(
                    state.task_identity(task.id)?,
                    task.request_hash.as_deref() == Some(digest),
                )
            }
            HistoryArchiveKeySource::Protected(lookup) => {
                if let Some(reserved) = state
                    .task_control
                    .reserved_keys()
                    .get(lookup.identity().protected_key())
                {
                    return Ok(HistoryArchiveKeyResolution::from_erased_key(
                        *reserved,
                        Utc::now(),
                    ));
                }
                let receipt = state.task_control.receipt(lookup.identity());
                let key = HistoryArchiveKeyResolution::from_receipt(lookup, receipt, Utc::now());
                if let HistoryArchiveKeyResolution::Changed(task) = key
                    && let Some(receipt) =
                        receipt.filter(|receipt| receipt.archive_scope().is_some())
                    && !state.tasks.values().any(|record| {
                        state.task_identity(record.id).ok() == Some(task)
                            && state.task_details_visible(record.id)
                    })
                {
                    key.after_detail_purge(receipt)
                } else {
                    key
                }
            }
        };
        Ok(result)
    }

    async fn review_history_archive_task(
        &self,
        request: HistoryArchiveCaptureRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveTaskReview, StorageError> {
        let state = self.state.read_history_archive(permit).await?;
        entry(&state, permit)?;
        let facts = match select_primary(&state, request.selection(), &mut 0)? {
            SelectedPrimary::Row { facts, .. } => Some(facts),
            SelectedPrimary::CompleteEmpty => None,
            SelectedPrimary::Unavailable => {
                let resource = request.selection().resource();
                let request = request.clone().for_retained_read();
                match state.history_archive.catalogs.get(&resource) {
                    Some(catalog) => state
                        .history_archive
                        .retired_primary(state.archive_dataset, &request, catalog, permit)?
                        .map(|source| source.authorization().clone()),
                    None => None,
                }
            }
            SelectedPrimary::Inaccessible => {
                return Err(StorageError::not_found("History request unavailable"));
            }
        };
        HistoryArchiveTaskReview::from_observation(request, facts, permit)
    }

    async fn review_warm_archive_retirement(
        &self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveSettledPublication>, StorageError> {
        let state = self.state.read_history_archive(permit).await?;
        Ok(retirement_publication(&state, permit)?.cloned())
    }

    async fn retire_warm_archive_source(
        &self,
        readback: &HistoryWarmArchiveReadback,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write_history_archive(permit).await?;
        let publication = readback.publication();
        if retirement_publication(&state, permit)? != Some(publication)
            || state
                .runtime_registrations
                .values()
                .any(|runtime| !runtime.history_protocol.supports_online())
        {
            return Err(StorageError::conflict(
                "Warm archive removal evidence changed",
            ));
        }
        let manifest = publication.manifest();
        let target = manifest.identity();
        let key = (target.resource(), target.version());
        if state.history_archive.retired_sources.contains_key(&key) {
            return Err(StorageError::conflict(
                "Warm archive source already retired",
            ));
        }
        let primary = warm_source(&state, target)?;
        let candidate = warm_candidate(&state, &primary)?;
        let HistoryArchiveInput::Available(row) = materialize_primary(primary)? else {
            return Err(StorageError::conflict(
                "Closed archive source is unavailable",
            ));
        };
        let snapshot = state.history_lifecycle_snapshot()?;
        let catalog = state
            .history_archive
            .catalogs
            .get(&target.resource())
            .ok_or_else(|| StorageError::conflict("Warm archive catalog is unavailable"))?;
        let source = readback.review_source(&row, catalog, &snapshot, &candidate)?;
        let policy = manifest
            .movement_policy()
            .ok_or_else(|| StorageError::conflict("Missing warm archive assignment"))?;
        let index = state
            .history
            .iter()
            .position(|entry| {
                entry
                    .logical_identity
                    .subject()
                    .and_then(StorageIdentitySubject::record_identity)
                    == Some(target)
            })
            .ok_or_else(|| StorageError::conflict("Closed archive source is unavailable"))?;
        let now = Utc::now();
        if !source.window_contains(now) {
            return Err(StorageError::conflict(
                "Warm archive retirement requires a current review",
            ));
        }
        state.require_archive_task_lease(permit.execution_scope().task_lease())?;
        let receipt = HistoryArchiveSourceRetirement::new(
            manifest.publication_id(),
            now,
            policy.clone(),
            true,
        )?;
        state.record_archive_movement(readback.movement_retired()?, now)?;
        state.history.remove(index);
        let dataset = state.archive_dataset;
        state.history_archive.retired_sources.insert(
            key,
            RetiredHotSource {
                dataset,
                custody: None,
                publication: manifest.publication_id(),
                source,
                receipt,
            },
        );
        Ok(())
    }

    async fn admit_history_archive_task(
        &self,
        admission: hubuum_storage_core::HistoryArchiveTaskAdmission,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveTaskOutcome, StorageError> {
        let mut guard = self.state.write_history_archive(permit).await?;
        entry(&guard, permit)?;
        let mut state = guard.clone();
        let (task, capture, plan) = admission.into_parts(permit)?;
        match state.create_task_on(task, Some((capture, permit))) {
            Ok(outcome) => {
                let mut dispatch = Vec::new();
                if let Some(plan) = plan
                    && let Some(id) = outcome.new_archive_capture()?
                {
                    let capture = state.history_archive.captures.get(&id).ok_or_else(|| {
                        StorageError::conflict("New archive task lost its source pin")
                    })?;
                    if expiry_pending(&state, capture.selection().resource()) {
                        return Err(StorageError::conflict(
                            "Archive retrieval admission changed",
                        ));
                    }
                    for request in plan.into_requests(capture, permit, Utc::now())? {
                        if let HistoryArchiveRetrievalAdmission::New(attempt) =
                            state.history_archive.retrievals.reserve(&request, permit)?
                        {
                            dispatch.push(attempt);
                        }
                    }
                }
                *guard = state;
                Ok(HistoryArchiveTaskOutcome::from_committed(outcome, dispatch))
            }
            Err(error) => {
                // A staging rejection is issued after bounded expiry cleanup and
                // before inserting the new pin. Commit only that archive state.
                if error.history_archive_budget_evidence().is_some() {
                    guard.history_archive = state.history_archive;
                }
                Err(error)
            }
        }
    }
    async fn review_history_archive_destination(
        &self,
        destination: DestinationId,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveDestinationReview, StorageError> {
        let state = self.state.read_control().await;
        if state.application_control.fence() != fence {
            return Err(StorageError::conflict(
                "Application changed during archive destination review",
            ));
        }
        let archive = &state.history_archive;
        let mut review = HistoryArchiveDestinationReview::new(destination);
        review.observe_policies(&state.history_lifecycle);
        for payload in state
            .tasks
            .values()
            .filter(|task| {
                task.kind == StorageTaskKind::HistoryExpiry
                    && !task.status.is_terminal()
                    && task.deleted_at.is_none()
            })
            .filter_map(|task| task.request_payload.as_ref())
        {
            if HistoryWarmArchiveTask::decode(payload)?
                .is_some_and(|task| task.location().destination() == destination)
                || HistoryWarmMigrationTask::decode(payload)?.is_some_and(|task| {
                    [task.selection().source(), task.selection().replacement()]
                        .contains(&destination)
                })
            {
                review.record(ArchiveDestinationReference::MovementTask);
                break;
            }
        }
        for reference in archive
            .migration_attempts
            .values()
            .filter_map(|attempt| attempt.reference_at(destination))
        {
            review.record(reference);
        }
        let mut remaining = HistoryArchiveDestinationReview::MAX_CATALOG_BYTES;
        for (index, catalog) in archive.catalogs.values().enumerate() {
            if index >= HistoryArchiveDestinationReview::MAX_CATALOGS {
                return Err(StorageError::input_too_large(
                    "Archive destination review exceeds catalog limit",
                ));
            }
            review.observe_catalog(catalog, &mut remaining)?;
            if review.contains(ArchiveDestinationReference::CurrentCatalog) {
                break;
            }
        }
        for (reference, present) in [
            (
                ArchiveDestinationReference::CapturedReader,
                archive
                    .captures
                    .values()
                    .filter_map(HistoryArchiveCapture::archive)
                    .any(|entry| entry.location().identity().destination() == destination),
            ),
            (
                ArchiveDestinationReference::HistoricalLocation,
                archive
                    .historical
                    .values()
                    .flatten()
                    .any(|location| location.identity().destination() == destination),
            ),
            (
                ArchiveDestinationReference::PendingPublication,
                archive
                    .claims
                    .values()
                    .any(|claim| claim.manifest().location().destination() == destination),
            ),
            (
                ArchiveDestinationReference::ProviderRetrieval,
                archive.retrievals.references_destination(destination),
            ),
        ] {
            if present {
                review.record(reference);
            }
        }
        Ok(review)
    }

    async fn review_history_archive_catalog_window(
        &self,
        window: HistoryArchiveCatalogWindow,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveCatalogWindowReview, StorageError> {
        let state = self.state.read_control().await;
        if state.application_control.fence() != fence {
            return Err(StorageError::conflict(
                "Application changed during archive catalog review",
            ));
        }
        match state.history_archive.protected_catalog(window.resource()) {
            Some(catalog) => window.review(catalog, fence),
            None => window.review(&HistoryArchiveCatalog::empty(window.resource()), fence),
        }
    }

    async fn history_archive_rewrite_inventory(
        &self,
        targets: &HistoryArchiveRewriteTargets,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveRewriteInventory, StorageError> {
        let state = self.state.read_control().await;
        rewrite_inventory(&state, targets, fence)
    }

    async fn history_archive_task_result(
        &self,
        task: TaskIdentity,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveReadyResult>, StorageError> {
        let state = self.state.read_history_archive(permit).await?;
        entry(&state, permit)?;
        state.ready_archive_result(task, principal)
    }

    async fn validate_history_archive_path(
        &self,
        check: &HistoryArchivePathCheck,
    ) -> Result<(), StorageError> {
        let state = self.state.read_history_archive(check.permit()).await?;
        for pin in check.pins().iter().skip(1) {
            self.state.check_archive_path_member(&state, pin.permit())?;
        }
        if check.boundary().id() != ROOT_COLLECTION_ID
            || state
                .archive_collection(check.boundary(), check.boundary_resource())?
                .parent_collection_id()
                .is_some()
        {
            return Err(StorageError::not_found("History request unavailable"));
        }
        state.check_archive_access(
            check.principal(),
            check.actor(),
            check.local_admin(),
            check
                .pins()
                .iter()
                .map(|pin| (pin.collection(), pin.resource(), pin.current_name())),
        )?;
        let now = Utc::now();
        let archive = &state.history_archive;
        for pin in check.pins() {
            let permit = pin.permit();
            entry(&state, permit)?;
            let capture = archive
                .captures
                .get(&pin.id())
                .filter(|capture| capture.principal() == check.actor())
                .ok_or_else(|| StorageError::not_found("History request unavailable"))?;
            state.validate_archive_read_group(capture, now)?;
            match archive.retrievals.subscription_state(
                capture,
                permit.application().fence(),
                now,
            )? {
                Some(readiness) => {
                    let snapshot = HistoryArchiveRetrievalSnapshot::from_subscription(
                        capture.clone(),
                        pin.id(),
                        check.actor(),
                        readiness,
                        permit,
                        now,
                    )?;
                    pin.validate(snapshot.capture(), Some(&snapshot), now)?;
                }
                None => pin.validate(capture, None, now)?,
            }
        }
        check.validate_time(Utc::now())
    }

    async fn validate_history_archive_refusal(
        &self,
        check: &HistoryArchiveRefusalCheck<'_>,
    ) -> Result<(), StorageError> {
        let state = self.state.read_history_archive(check.permit()).await?;
        entry(&state, check.permit())?;
        state.check_archive_access(
            check.principal(),
            check.actor(),
            check.local_admin(),
            [(check.collection(), check.resource(), check.current_name())],
        )?;
        if expiry_pending(&state, check.resource()) {
            return Err(StorageError::not_found("History request unavailable"));
        }
        let empty = HistoryArchiveCatalog::empty(check.resource());
        let catalog = state
            .history_archive
            .protected_catalog(check.resource())
            .unwrap_or(&empty);
        check.validate_catalog(catalog, Utc::now())
    }

    async fn validate_history_archive_timeline(
        &self,
        check: &HistoryArchiveTimelineCheck<'_>,
    ) -> Result<(), StorageError> {
        let state = self.state.read_history_archive(check.permit()).await?;
        timeline::validate(&state, check)
    }

    async fn stage_history_archive_timeline(
        &self,
        stage: &HistoryArchiveTimelineStage<'_>,
    ) -> Result<(), StorageError> {
        timeline::stage(self, stage).await
    }

    async fn load_history_archive_timeline(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveTimelineSnapshot>, StorageError> {
        let state = self.state.read_history_archive(permit).await?;
        timeline::load(&state, id, principal, permit)
    }

    async fn resume_history_archive_retrieval(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        access: HistoryArchiveRetrievalAccess,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveRetrievalSnapshot>, StorageError> {
        self.state
            .write_history_archive(permit)
            .await?
            .resume_archive_on(id, principal, access, permit)
    }

    async fn claim_history_archive_retrieval_poll(
        &self,
        destination: DestinationId,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveRetrievalPoll>, StorageError> {
        let mut state = self.state.write_history_archive(permit).await?;
        entry(&state, permit)?;
        state
            .history_archive
            .retrievals
            .claim(destination, permit, Utc::now())
    }
    async fn confirm_history_archive_dispatch(
        &self,
        receipt: &HistoryArchiveDispatchReceipt,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write_history_archive(permit).await?;
        entry(&state, permit)?;
        state
            .history_archive
            .retrievals
            .confirm(receipt, permit, Utc::now())
    }

    async fn record_history_archive_retrieval_observation(
        &self,
        poll: &HistoryArchiveRetrievalPoll,
        observation: HistoryArchiveRetrievalObservation,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write_history_archive(permit).await?;
        entry(&state, permit)?;
        state
            .history_archive
            .retrievals
            .record(poll, observation, permit, Utc::now())
    }
    async fn withdraw_history_archive_retrieval(
        &self,
        capture: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write_history_archive(permit).await?;
        entry(&state, permit)?;
        let original = state
            .history_archive
            .captures
            .get(&capture)
            .filter(|original| original.principal() == principal)
            .ok_or_else(|| StorageError::not_found("Archive retrieval capture unavailable"))?;
        original.validate_execution(permit)?;
        state.history_archive.retrievals.withdraw(capture);
        Ok(())
    }

    async fn reserve_history_archive_retrieval(
        &self,
        request: &HistoryArchiveRetrievalRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveRetrievalAdmission, StorageError> {
        let mut state = self.state.write_history_archive(permit).await?;
        entry(&state, permit)?;
        let capture = state
            .history_archive
            .captures
            .get(&request.capture())
            .filter(|capture| capture.principal() == request.principal())
            .ok_or_else(|| StorageError::not_found("Archive retrieval capture unavailable"))?;
        let now = Utc::now();
        request.validate_capture(capture, permit, now)?;
        state.validate_archive_read_group(capture, now)?;
        if expiry_pending(&state, capture.selection().resource()) {
            return Err(StorageError::conflict(
                "Archive retrieval admission changed",
            ));
        }
        state.history_archive.retrievals.reserve(request, permit)
    }

    async fn history_archive_copy_history(
        &self,
        target: StorageRecordIdentity,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveCopyHistory, StorageError> {
        let state = self.state.read_control().await;
        copy_history(&state, target, fence)
    }

    async fn complete_history_archive_handoff(
        &self,
        completion: &HistoryArchiveLiveHandoff,
    ) -> Result<(), StorageError> {
        let permit = completion.permit();
        permit.validate_scope(&self.current_execution_scope())?;
        let manifest = completion.request().manifest();
        let id = manifest.publication_id();
        let mut state = match self.state.write_history_archive(permit).await {
            Ok(state) => state,
            Err(error) => {
                let state = self.state.read_control().await;
                return match state.history_archive.handoff_records.get(&id) {
                    Some(record) if !state.history_archive.claims.contains_key(&id) => {
                        record.record.confirm_live(completion)
                    }
                    _ => Err(error),
                };
            }
        };
        entry(&state, permit)?;
        let archive = &state.history_archive;
        let missing =
            || StorageError::conflict("Original committed archive handoff is unavailable");
        let recorded = archive
            .claims
            .get(&id)
            .filter(|claim| {
                &claim.request == completion.request()
                    && claim.verified_manifest_digest.as_ref()
                        == Some(completion.descriptor().location().manifest_digest())
            })
            .and_then(|claim| claim.catalog_generation)
            .ok_or_else(missing)?;
        if archive.handoff_records.contains_key(&id) {
            return Err(StorageError::conflict(
                "Archive completion still has an active claim",
            ));
        }
        verify_handoff_source(&state, permit, manifest, completion.descriptor())?;
        let catalog = archive
            .catalogs
            .get(&manifest.identity().resource())
            .ok_or_else(missing)?;
        completion.verify_catalog(catalog, recorded)?;
        let remaining = archive.remaining_after_claim(id)?;
        state.require_archive_task_lease(permit.execution_scope().task_lease())?;
        let movement = movement_checkpoint(&state, manifest, true)?;
        let record =
            state
                .history_publications
                .complete_live_archive(completion, recorded, Utc::now())?;
        if let Some((id, checkpoint)) = movement {
            state
                .tasks
                .get_mut(&id)
                .expect("verified leased task under state lock")
                .checkpoint = Some(checkpoint);
        }
        let cutoff = state.history_publications.reader_cutoff();
        state.history_archive.record_handoff(record, cutoff);
        state.history_archive.claims.remove(&id);
        state.history_archive.publication_claim_bytes = remaining;
        Ok(())
    }

    async fn load_history_archive_handoff(
        &self,
        request: &HistoryArchiveCleanupRequest,
    ) -> Result<HistoryArchiveHandoffStatus, StorageError> {
        let state = self.state.read_control().await;
        handoff_status(&state, request)
    }

    async fn settle_history_archive_handoff(
        &self,
        settlement: HistoryArchiveHandoffSettlement,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write_control().await;
        let handoff = settlement.handoff();
        let request = handoff.attempt().request();
        let HistoryArchiveHandoffStatus::Published(current) = handoff_status(&state, request)?
        else {
            return Err(StorageError::conflict(
                "Original published handoff is unavailable",
            ));
        };
        if *current != *handoff {
            return Err(StorageError::conflict(
                "Archive handoff changed during verification",
            ));
        }
        let id = request.publication();
        let remaining = state.history_archive.remaining_after_claim(id)?;
        let movement = movement_checkpoint(&state, handoff.attempt().manifest(), false)?;
        let record = HistoryArchiveHandoffRecord::from_settlement(&settlement, Utc::now());
        state
            .history_publications
            .settle_isolated_handoff(&settlement)?;
        if let Some((id, checkpoint)) = movement {
            let task = state
                .tasks
                .get_mut(&id)
                .expect("verified archive task under state lock");
            task.control
                .cap_deadline(handoff.attempt().manifest().movement_resume_cutoff());
            task.checkpoint = Some(checkpoint);
        }
        let cutoff = state.history_publications.reader_cutoff();
        state.history_archive.record_handoff(record, cutoff);
        state.history_archive.claims.remove(&id);
        state.history_archive.publication_claim_bytes = remaining;
        Ok(())
    }

    async fn load_history_archive_cleanup(
        &self,
        request: &HistoryArchiveCleanupRequest,
    ) -> Result<HistoryArchiveCleanupClaim, StorageError> {
        let state = self.state.read_control().await;
        cleanup_claim(&state, request)
    }

    async fn settle_history_archive_cleanup(
        &self,
        settlement: HistoryArchiveCleanupSettlement,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write_control().await;
        let claim = settlement.claim();
        if cleanup_claim(&state, claim.request())? != *claim {
            return Err(StorageError::conflict(
                "Retained archive claim changed before cleanup settlement",
            ));
        }
        let id = claim.request().publication();
        let remaining = state.history_archive.remaining_after_claim(id)?;
        state
            .history_publications
            .settle_isolated_archive(&settlement)?;
        state.history_archive.claims.remove(&id);
        state.history_archive.publication_claim_bytes = remaining;
        Ok(())
    }

    async fn checkpoint_verified_history_archive(
        &self,
        checkpoint: HistoryArchiveVerifiedCheckpoint<'_>,
    ) -> Result<(), StorageError> {
        let claim = checkpoint.claim();
        let permit = claim.permit();
        let mut state = self.state.write_history_archive(permit).await?;
        entry(&state, permit)?;
        let manifest = claim.manifest();
        let capture = state
            .history_archive
            .captures
            .get(&manifest.capture())
            .ok_or_else(|| StorageError::unavailable("Original archive capture is unavailable"))?;
        manifest.validate_capture(capture, permit, Utc::now())?;
        let current = state
            .history_archive
            .catalogs
            .get(&manifest.identity().resource())
            .map(HistoryArchiveCatalog::generation)
            .unwrap_or_default();
        if current != manifest.generation()
            || expiry_pending(&state, manifest.identity().resource())
        {
            return Err(StorageError::conflict(
                "Archive catalog or expiry changed before checkpoint",
            ));
        }
        state.require_archive_task_lease(permit.execution_scope().task_lease())?;
        let retained = state
            .history_archive
            .claims
            .get(&permit.producer().parent().id())
            .filter(|retained| &retained.request == claim.request())
            .ok_or_else(|| {
                StorageError::unavailable("Original archive publication claim is unavailable")
            })?;
        if retained
            .verified_manifest_digest
            .is_some_and(|saved| saved != *checkpoint.manifest_digest())
        {
            return Err(StorageError::conflict(
                "Verified archive checkpoint differs",
            ));
        }
        if retained.verified_manifest_digest.is_none() {
            if let Some(transition) = checkpoint.movement_verified() {
                state.record_archive_movement(transition, Utc::now())?;
            }
            state
                .history_archive
                .claims
                .get_mut(&manifest.publication_id())
                .expect("original claim validated under state lock")
                .verified_manifest_digest = Some(*checkpoint.manifest_digest());
        }
        Ok(())
    }

    async fn handoff_history_archive(
        &self,
        handoff: HistoryArchiveCatalogHandoff<'_>,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        let checkpoint = handoff.checkpoint();
        let claim = checkpoint.claim();
        let permit = claim.permit();
        let manifest = claim.manifest();
        let resource = manifest.identity().resource();
        let mut state = self.state.write_history_archive(permit).await?;
        entry(&state, permit)?;
        let retained = state
            .history_archive
            .claims
            .get(&manifest.publication_id())
            .filter(|saved| {
                &saved.request == claim.request()
                    && saved.verified_manifest_digest.as_ref() == Some(checkpoint.manifest_digest())
            })
            .ok_or_else(|| {
                StorageError::conflict("Original verified archive claim is unavailable")
            })?;
        let recorded = retained.catalog_generation;
        verify_handoff_source(&state, permit, manifest, handoff.descriptor())?;
        let current = state
            .history_archive
            .catalogs
            .get(&resource)
            .cloned()
            .unwrap_or_else(|| HistoryArchiveCatalog::empty(resource));
        let next = handoff.catalog_after(&current, recorded)?;
        state.require_archive_task_lease(permit.execution_scope().task_lease())?;
        if recorded.is_none() {
            if let Some(transition) = handoff.movement_published() {
                state.record_archive_movement(transition, Utc::now())?;
            }
            state
                .history_archive
                .claims
                .get_mut(&manifest.publication_id())
                .expect("original claim locked")
                .catalog_generation = Some(next.generation());
            state
                .history_archive
                .catalogs
                .insert(resource, next.clone());
        }
        Ok(next)
    }

    async fn claim_history_archive_publication(
        &self,
        request: HistoryArchivePublicationRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchivePublicationClaim, StorageError> {
        let mut state = self.state.write_history_archive(permit).await?;
        entry(&state, permit)?;
        let parent = permit.producer().parent().id();
        if state.history_archive.claims.contains_key(&parent) {
            return Err(StorageError::conflict(
                "Publication claim is already assigned",
            ));
        }
        let capture = state
            .history_archive
            .captures
            .get(&request.manifest().capture())
            .ok_or_else(|| StorageError::unavailable("Original archive capture is unavailable"))?;
        request.validate_capture(capture, permit, Utc::now())?;
        if request.manifest().movement_task().is_some()
            && state
                .history_archive
                .warm_version_owner(request.manifest().identity())
                .is_some()
        {
            return Err(StorageError::conflict(
                "Collection version already has a warm archive producer",
            ));
        }
        if state
            .history_archive
            .claims
            .values()
            .any(|claim| claim.manifest().capture() == capture.id())
        {
            return Err(StorageError::conflict("Archive capture is already claimed"));
        }
        let retained = request.retained_manifest_bytes()?;
        let total = state
            .history_archive
            .publication_claim_bytes
            .checked_add(retained)
            .filter(|total| {
                *total
                    <= HistoryPublicationRegistry::MAX_OWNERS
                        * (HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES + 128)
            })
            .ok_or_else(|| {
                StorageError::unavailable("Publication claim metadata capacity exhausted")
            })?;
        // The outer archive write gate checked this SAME original epoch while
        // holding the state lock. Never recapture application/API authority.
        state.require_archive_task_lease(permit.execution_scope().task_lease())?;
        if let Some(transition) = request.movement_started() {
            let mut publications = state.history_publications.clone();
            publications
                .claim_archive_producer(permit.producer(), permit.producer().parent().epoch())?;
            state.record_archive_movement(transition, Utc::now())?;
            state.history_publications = publications;
        } else {
            state
                .history_publications
                .claim_archive_producer(permit.producer(), permit.producer().parent().epoch())?;
        }
        state.history_archive.publication_claim_bytes = total;
        state.history_archive.claims.insert(
            parent,
            RetainedPublication {
                request: request.clone(),
                verified_manifest_digest: None,
                catalog_generation: None,
            },
        );
        drop(state);
        HistoryArchivePublicationClaim::from_committed(request, permit)
    }

    async fn history_archive_catalog(
        &self,
        resource: ResourceIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        let state = self.state.read_history_archive(permit).await?;
        entry(&state, permit)?;
        Ok(state
            .history_archive
            .catalogs
            .get(&resource)
            .cloned()
            .unwrap_or_else(|| HistoryArchiveCatalog::empty(resource)))
    }
    async fn publish_history_archive(
        &self,
        expected: HistoryArchiveCatalogGeneration,
        descriptors: Vec<HistoryArchiveDescriptor>,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        let mut state = self.state.write_history_archive(permit).await?;
        entry(&state, permit)?;
        let resource = descriptors
            .first()
            .ok_or_else(|| StorageError::invalid_input("Empty archive publication"))?
            .identity()
            .resource();
        let current = state
            .history_archive
            .catalogs
            .get(&resource)
            .cloned()
            .unwrap_or_else(|| HistoryArchiveCatalog::empty(resource));
        let publication = current.publication(expected, descriptors.clone())?;
        // Many members of the same segment share a resource. Scan its primary
        // history once and keep references only for requested versions.
        let mut rows: BTreeMap<_, _> = descriptors
            .iter()
            .map(|descriptor| (descriptor.identity().version(), None))
            .collect();
        scan_collection_history(&state, resource, &mut 0, |identity, entry, collection| {
            if let Some(slot) = rows.get_mut(&identity.version())
                && slot.replace((entry, collection)).is_some()
            {
                return Err(StorageError::backend_failure(
                    "Ambiguous collection history intervals",
                ));
            }
            Ok(())
        })?;
        let mut bytes = history_archive_encoded_size(&descriptors, HISTORY_ARCHIVE_BATCH_BYTES)?;
        for descriptor in &descriptors {
            let (entry, collection) = rows[&descriptor.identity().version()].ok_or_else(|| {
                StorageError::conflict("Publication requires retained primary version")
            })?;
            let primary = SelectedPrimary::Row {
                entry,
                collection,
                facts: HistoryArchiveAuthorization::new(
                    collection.id(),
                    descriptor.identity(),
                    collection.name(),
                )?,
            };
            let hot = match materialize_primary(primary)? {
                HistoryArchiveInput::Available(row) => row,
                HistoryArchiveInput::BudgetLimited(_) => {
                    return Err(StorageError::input_too_large(
                        "Publication input exceeds row budget",
                    ));
                }
                _ => {
                    return Err(StorageError::conflict(
                        "Publication requires retained primary version",
                    ));
                }
            };
            bytes += history_archive_encoded_size(&hot, HISTORY_ARCHIVE_ROW_BYTES)?;
            if bytes > HISTORY_ARCHIVE_BATCH_BYTES {
                return Err(StorageError::input_too_large(
                    "Publication input exceeds batch budget",
                ));
            }
            if !descriptor.matches_row(&hot)? {
                return Err(StorageError::conflict(
                    "Catalog publication requires the exact retained primary version",
                ));
            }
        }
        state.require_archive_task_lease(permit.execution_scope().task_lease())?;
        let next = publication.catalog().clone();
        state.history_archive.commit_catalog_update(publication);
        Ok(next)
    }
    async fn capture_history_archive(
        &self,
        request: HistoryArchiveCaptureRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCapture, StorageError> {
        let mut state = self.state.write_history_archive(permit).await?;
        capture_on_admission(&mut state, request, None, permit)
    }
    async fn history_archive_capture(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveCapture>, StorageError> {
        let state = self.state.read_history_archive(permit).await?;
        entry(&state, permit)?;
        let Some(capture) = state
            .history_archive
            .captures
            .get(&id)
            .filter(|c| c.principal() == principal)
        else {
            return Ok(None);
        };
        capture.validate_access(principal, permit.application())?;
        capture.validate_execution(permit)?;
        Ok(Some(capture.clone()))
    }
    async fn reserve_history_archive_read(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        bytes: u64,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCapture, StorageError> {
        let mut state = self.state.write_history_archive(permit).await?;
        entry(&state, permit)?;
        let capture = state
            .history_archive
            .captures
            .get(&id)
            .filter(|c| c.principal() == principal)
            .ok_or_else(|| StorageError::not_found("Archive capture unavailable"))?;
        capture.validate_access(principal, permit.application())?;
        capture.validate_execution(permit)?;
        state.reserve_archive_read(id, bytes, Utc::now(), |capture| Ok(capture.clone()))
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;
    use chrono::Duration;
    use hubuum_storage_core::{
        HistoryArchiveTaskAdmission, HistoryArchiveTaskQuery, TaskOutputMetadata,
    };
    use hubuum_task_core::IdempotencyKey;

    #[rstest::rstest]
    #[case::live(false)]
    #[case::retired(true)]
    #[tokio::test]
    async fn archive_path_member_requires_live_producer(#[case] retired: bool) {
        let storage = MemoryStorage::new();
        let registration = storage.register_runtime().await.unwrap();
        let application = storage
            .capture_application_execution(Some(registration.owner()))
            .await
            .unwrap();
        let scope = StorageExecutionScope::default().with_application_access(application);
        let admit =
            || storage.run_in_scope(scope.clone(), storage.admit_history_archive_execution());
        let leaf = admit().await.unwrap();
        let member = admit().await.unwrap();
        let permit = member.permit().clone();
        let drained = member
            .after_drained(std::future::ready(Ok(())), std::future::ready(Ok(())))
            .await
            .unwrap();
        if retired {
            storage
                .settle_history_producer(drained.producer())
                .await
                .unwrap();
        }
        let observed = storage
            .run_in_scope(leaf.permit().execution_scope().clone(), async {
                let guard = storage
                    .state
                    .read_history_archive(leaf.permit())
                    .await
                    .unwrap();
                storage.state.check_archive_path_member(&guard, &permit)
            })
            .await;
        if !retired {
            storage
                .settle_history_producer(drained.producer())
                .await
                .unwrap();
        }
        storage
            .settle_history_publication(drained.into_publication())
            .await
            .unwrap();
        let leaf = leaf
            .after_drained(std::future::ready(Ok(())), std::future::ready(Ok(())))
            .await
            .unwrap();
        storage
            .settle_history_producer(leaf.producer())
            .await
            .unwrap();
        storage
            .settle_history_publication(leaf.into_publication())
            .await
            .unwrap();
        storage.unregister_runtime(registration).await.unwrap();
        assert_eq!(observed.is_err(), retired);
    }

    #[tokio::test]
    async fn reviewed_cleanup_checks_recovered_archive_membership_before_removing_history() {
        use crate::deletion_control::tests::{cleanup, fixture_on, prepare};
        use hubuum_storage_core::artifacts::ArtifactIdentity;
        let (storage, request, row) = fixture_on(MemoryStorage::new(), true).await;
        let target = request.target();
        let fence = storage.read_application_control().await.unwrap().fence();
        let reviewed = storage
            .history_archive_copy_history(target, fence)
            .await
            .unwrap();
        let request = request.with_review(reviewed.inventory_fingerprint());
        let prepared = prepare(&storage, &request).await;
        let key = (target.resource(), target.version());
        let location = ArtifactReference::from_catalog(
            ArtifactIdentity::new(DestinationId::generate()),
            [1; 32],
        );
        storage
            .state
            .write_control()
            .await
            .history_archive
            .historical
            .entry(key)
            .or_default()
            .insert(location);
        let result = storage
            .cleanup_hot_object_history(cleanup(prepared.clone(), request.clone()))
            .await;
        assert_eq!(result.unwrap_err().kind(), StorageErrorKind::Conflict);
        assert_eq!(storage.read_deletion_control().await.unwrap(), prepared);
        assert!(
            storage
                .state
                .read_control()
                .await
                .history
                .iter()
                .any(|entry| entry.id == row.id)
        );
        storage
            .state
            .write_control()
            .await
            .history_archive
            .historical
            .remove(&key);
        storage
            .cleanup_hot_object_history(cleanup(prepared, request))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn rejected_archive_task_commits_only_expired_staging_and_can_retry() {
        let storage = MemoryStorage::new();
        let actor = PrincipalId::new(1).unwrap();
        let collection = storage
            .create_collection(
                StorageCollectionCreate::new(
                    "archive staging",
                    "x".repeat(24 * 1024),
                    GroupId::new(1).unwrap(),
                    None,
                ),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value()
            .id();
        let Some(StorageIdentitySubject::Principal { identity }) = storage
            .resolve_logical_identity(StorageIdentityTarget::Principal(actor))
            .await
            .unwrap()
            .subject()
        else {
            panic!("seeded actor must have a stable principal identity");
        };
        let principal = identity.known_identity().unwrap();
        let resource = storage
            .resolve_logical_identity(StorageIdentityTarget::Resource {
                kind: StorageIdentityResourceKind::Collection,
                id: collection.into(),
            })
            .await
            .unwrap()
            .subject()
            .and_then(StorageIdentitySubject::record_identity)
            .unwrap()
            .resource();
        let registration = storage.register_runtime().await.unwrap();
        let application = storage
            .capture_application_execution(Some(registration.owner()))
            .await
            .unwrap();
        let owner = storage
            .run_in_scope(
                StorageExecutionScope::default().with_application_access(application.clone()),
                storage.admit_history_archive_execution(),
            )
            .await
            .unwrap();
        let now = Utc::now();
        let point = HistoryArchivePoint::AsOf { at: now };
        let selection = HistoryArchiveSelection::new(
            StorageBackupHistorySection::CollectionHistory,
            resource,
            point.clone(),
        );
        let catalog = HistoryArchiveCatalog::empty(resource);
        let request = |when| {
            HistoryArchiveCaptureRequest::new(
                principal,
                selection.clone(),
                catalog.generation(),
                when + Duration::hours(1),
            )
        };
        // Represent the actual 1-GiB quota with fixture charges, avoiding a GiB of payloads.
        {
            let mut state = storage.state.write_control().await;
            let archive = &mut state.history_archive;
            let live = std::iter::repeat_n((now, 4 * 1024 * 1024), 255)
                .chain([(now, 4 * 1024 * 1024 - 32 * 1024)]);
            let expired = std::iter::repeat_n((now - Duration::hours(2), 1024), 32);
            for (when, bytes) in live.chain(expired) {
                let pin = HistoryArchiveCapture::capture(
                    request(when),
                    &catalog,
                    &application,
                    HistoryArchiveInput::Unavailable,
                    when,
                )
                .unwrap();
                archive.capture_reservations.insert(pin.id(), bytes);
                archive.staging_bytes += bytes;
                archive.captures.insert(pin.id(), pin);
            }
            assert_eq!(archive.staging_bytes, HISTORY_ARCHIVE_STAGING_BYTES);
        }
        let payload =
            serde_json::to_value(HistoryArchiveTaskQuery::new(collection, point)).unwrap();
        let digest = hubuum_domain::canonical_json_sha256(&payload).unwrap();
        let submission =
            StorageTaskCreateRequest::builder(StorageTaskKind::ArchiveQuery, actor, payload, 1)
                .idempotency_key(Some(IdempotencyKey::new("retry-staging").unwrap()))
                .request_hash(Some(digest))
                .metadata(Some(
                    StorageTaskMetadata::new(TaskMetadataDetails::ArchiveQuery {
                        target: Some(TaskExplicitTarget::Collection {
                            collection_id: collection,
                        }),
                        output: TaskOutputMetadata::NotProduced,
                    })
                    .unwrap(),
                ))
                .try_build()
                .unwrap();
        let submit = || {
            storage.run_in_scope(
                owner.permit().execution_scope().clone(),
                storage.admit_history_archive_task(
                    HistoryArchiveTaskAdmission::new(submission.clone(), request(now)).unwrap(),
                    owner.permit(),
                ),
            )
        };
        let error = submit().await.unwrap_err();
        assert!(
            error.history_archive_budget_evidence().is_some(),
            "{error:?}"
        );
        let state = storage.state.read_control().await;
        assert!(state.tasks.is_empty());
        assert_eq!(state.history_archive.captures.len(), 272);
        assert_eq!(
            state.history_archive.staging_bytes,
            HISTORY_ARCHIVE_STAGING_BYTES - 16 * 1024
        );
        drop(state);
        assert!(matches!(
            submit().await.unwrap().into_parts().0,
            StorageTaskSubmissionOutcome::CreatedReady(_)
        ));
    }
}
