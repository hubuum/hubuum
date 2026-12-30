use super::*;
use hubuum_storage_core::{
    ApplicationReapplication, ApplicationWorkAdmission, ArchiveCatalogWithdrawal,
    ArchiveCatalogWithdrawalOutcome, ArchiveErasureDecision, ArchiveErasureInspection,
    ArchiveSegmentRetirementOutcome, ArchiveSegmentRetirementPlan, ArchiveSegmentRetirementRequest,
    DeletionAuditObservation, DeletionCheckpointIdentity, DeletionIntent,
    HistoryArchiveRequestEvent, HistoryArchiveRewriteInventory, HistoryArchiveRewriteTargets,
    HotObjectHistoryCleanup, HotObjectHistoryDeletion, RuntimeRegistration, StorageExecutionPermit,
    StorageIdentityResourceKind, StorageIdentitySubject, StorageIdentityTarget,
    StorageRecordIdentity,
};
use hubuum_storage_core::{
    ArchiveSurvivorCatalogBatch, ArchiveSurvivorHandoff, HistoryArchiveCatalogGeneration,
    HistoryArchiveDescriptor,
};

#[async_trait]
impl DeletionControlStorage for MemoryStorage {
    async fn observe_deletion_checkpoint(
        &self,
        observation: DeletionAuditObservation,
    ) -> Result<DeletionControlState, StorageError> {
        let mut state = self.state.write_control().await;
        if &state.deletion_control != observation.expected() {
            return Err(StorageError::conflict(
                "Deletion authority changed before checkpoint observation",
            ));
        }
        let change = state
            .deletion_control
            .record_audit_protection(
                observation.checkpoint().clone(),
                Utc::now(),
                observation.protection(),
            )
            .map_err(invalid_contract_value)?;
        let application = if observation.protection() == DeletionAuditProtection::Completion {
            state
                .application_control
                .with_completed_audit(&change)
                .map_err(invalid_contract_value)?
        } else {
            None
        };
        state.apply_deletion_authority(change.next().clone())?;
        if let Some(application) = application {
            state.application_control = application;
        }
        Ok(state.deletion_control.clone())
    }
    async fn register_runtime_isolated(
        &self,
        isolation: Option<RuntimeIsolationDomain>,
    ) -> Result<RuntimeRegistration, StorageError> {
        let mut state = self.state.write_control().await;
        state.register_runtime_protocol(isolation, HistoryRuntimeProtocol::Legacy)
    }

    async fn capture_application_execution(
        &self,
        owner: Option<RuntimeOwner>,
    ) -> Result<StorageExecutionPermit, StorageError> {
        let mut state = self.state.write_control().await;
        let permit = StorageExecutionPermit::new(owner.clone(), state.application_control.fence());
        state.ensure_application_permit(&permit)?;
        if let Some(owner) = owner
            && state.runtime_registrations[&owner.id()].drained.is_some()
        {
            state
                .runtime_registrations
                .get_mut(&owner.id())
                .expect("validated owner")
                .drained = None;
        }
        Ok(permit)
    }

    async fn capture_application_execution_with_maintenance(
        &self,
        owner: Option<RuntimeOwner>,
    ) -> Result<ApplicationWorkAdmission, StorageError> {
        if self
            .state
            .runtime_owner()
            .is_some_and(|bound| Some(bound) != owner.as_ref())
        {
            return Err(StorageError::unavailable(
                "Worker admission requires its bound runtime owner",
            ));
        }
        let inherited = self
            .current_execution_scope()
            .application_access_override()
            .cloned();
        let mut state = self.state.write_control().await;
        let permit = if let Some(permit) = inherited {
            if permit.owner() != owner.as_ref() {
                return Err(StorageError::unavailable(
                    "Inherited worker permit belongs to another runtime",
                ));
            }
            state.ensure_application_permit(&permit)?;
            permit
        } else {
            let permit =
                StorageExecutionPermit::new(owner.clone(), state.application_control.fence());
            state.ensure_application_permit(&permit)?;
            if let Some(owner) = owner
                && state.runtime_registrations[&owner.id()].drained.is_some()
            {
                state
                    .runtime_registrations
                    .get_mut(&owner.id())
                    .expect("validated owner")
                    .drained = None;
            }
            permit
        };
        Ok(ApplicationWorkAdmission::new(
            permit,
            state.restore_coordinator.maintenance_state(),
        ))
    }

    async fn read_application_control(&self) -> Result<ApplicationControlState, StorageError> {
        Ok(self.state.read_control().await.application_control.clone())
    }

    async fn acknowledge_runtime_drain(
        &self,
        owner: RuntimeOwner,
        fence: ApplicationFence,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write_control().await;
        state.require_runtime_owner(&owner)?;
        if state.application_control.fence() != fence
            || state
                .application_control
                .is_released_for(&state.deletion_control)
        {
            return Err(StorageError::conflict(
                "Application is released or its fence changed before runtime drain",
            ));
        }
        state
            .runtime_registrations
            .get_mut(&owner.id())
            .expect("validated owner")
            .drained = Some(fence);
        Ok(())
    }

    async fn reapply_deletion_decisions(
        &self,
        expected: DeletionControlState,
        fence: ApplicationFence,
        checkpoint: DeletionCheckpointIdentity,
    ) -> Result<ApplicationReapplication, StorageError> {
        let mut state = self.state.write_control().await;
        if state.deletion_control != expected || state.application_control.fence() != fence {
            return Err(StorageError::conflict(
                "Deletion authority or application changed before reapplication",
            ));
        }
        state.require_runtime_drain()?;
        state.require_history_exposure_safe()?;
        let mut next = expected.clone();
        let mut removals = BTreeSet::new();
        for (intent_id, intent) in expected.intents() {
            if intent.bindings().len() != 1 || intent.copies().len() != 1 {
                return Err(StorageError::unavailable(
                    "Unsupported or unbound deletion obligations prevent application reapplication",
                ));
            }
            let (copy, binding) = intent.bindings().first_key_value().expect("one binding");
            state.check_reviewed_archive_copies(intent, binding.target())?;
            let request = HotObjectHistoryDeletion::new(*intent_id, *copy, binding.target())
                .map_err(invalid_contract_value)?;
            let cleanup = HotObjectHistoryCleanup::new(next.clone(), request, checkpoint.clone())
                .map_err(invalid_contract_value)?;
            if let Some(index) = state.closed_object_history_copy(binding.target())? {
                removals.insert(index);
            }
            next = next
                .record_hot_object_history_removed(&cleanup, Utc::now())
                .map_err(invalid_contract_value)?
                .next()
                .clone();
        }
        let existing = state
            .application_control
            .reapplication()
            .filter(|receipt| receipt.fence() == fence)
            .cloned();
        let receipt = if let Some(receipt) = existing {
            if next != expected {
                return Err(StorageError::conflict(
                    "Reapplication receipt does not cover current copy outcomes",
                ));
            }
            receipt
        } else {
            next = next
                .record_application_reapplication()
                .map_err(invalid_contract_value)?
                .next()
                .clone();
            ApplicationReapplication::new(
                ApplicationFence::new(fence.incarnation(), next.revision())
                    .map_err(invalid_contract_value)?,
            )
        };
        let application = if state.application_control.reapplication() == Some(&receipt) {
            state.application_control.clone()
        } else {
            state
                .application_control
                .record_reapplication(receipt.clone())
                .map_err(invalid_contract_value)?
        };
        // Every target and authority transition is validated before any physical
        // removal, so a later unsupported obligation cannot partially apply.
        state.apply_deletion_authority(next)?;
        for index in removals.into_iter().rev() {
            state.history.remove(index);
        }
        state.application_control = application;
        Ok(receipt)
    }

    async fn release_application_exposure(
        &self,
        proof: ApplicationExposureProof,
        checkpoint: DeletionCheckpointIdentity,
    ) -> Result<(), StorageError> {
        let mut guard = self.state.write_control().await;
        let mut state = guard.clone();
        state.require_history_exposure_safe()?;
        state.require_history_expiry_reapplied()?;
        let receipt = proof.deletion();
        let history_required = !state.history_lifecycle.authority().expiry().is_empty();
        if (history_required && proof.history().is_none())
            || proof.history().is_some_and(|protected| {
                !protected.matches(
                    state.history_lifecycle.authority(),
                    receipt.fence(),
                    &checkpoint,
                )
            })
        {
            return Err(StorageError::conflict(
                "Protected history authority does not cover this exact exposure release",
            ));
        }
        let task_proof_required = !matches!(
            state.task_control.activation(),
            TaskReceiptActivation::Disabled
        );
        if (task_proof_required && proof.tasks().is_none())
            || proof.tasks().is_some_and(|tasks| {
                Some(tasks) != state.task_reapplication.as_ref()
                    || tasks.incarnation() != state.application_control.fence().incarnation()
                    || tasks.task_revision() != state.task_control.revision()
            })
        {
            return Err(StorageError::conflict(
                "Task retention has not been reapplied and protected for this application",
            ));
        }
        if receipt.revision() != state.deletion_control.revision()
            || !state.deletion_control.has_required_audit_completion()
        {
            return Err(StorageError::conflict(
                "Deletion authority changed before exposure release",
            ));
        }
        let released = state
            .application_control
            .release(receipt, checkpoint)
            .map_err(invalid_contract_value)?;
        if state.restore_repairs_pending {
            crate::backup::enqueue_restored_repairs(&mut state)?;
            state.restore_repairs_pending = false;
        }
        state.application_control = released;
        if state.pending_restore {
            state.restore_coordinator = state.restore_coordinator.after_replay(false);
            state.pending_restore = false;
        }
        *guard = state;
        Ok(())
    }

    async fn recover_application_control(
        &self,
        change: DeletionControlChange,
        isolation: RuntimeIsolationDomain,
    ) -> Result<ApplicationFence, StorageError> {
        let mut state = self.state.write_control().await;
        if &state.deletion_control != change.previous() {
            return Err(StorageError::conflict(
                "Deletion authority changed before isolated recovery",
            ));
        }
        if state.runtime_registrations.values().any(|registration| {
            registration
                .isolation
                .as_ref()
                .is_none_or(|original| !original.same_lock(&isolation))
        }) {
            return Err(StorageError::unavailable(
                "Unknown or different runtime isolation domains prevent recovery",
            ));
        }
        let fence = ApplicationFence::new(Uuid::new_v4(), change.next().revision())
            .map_err(invalid_contract_value)?;
        let mut publications = state.history_publications.clone();
        publications.retire_isolated(&isolation)?;
        state.apply_deletion_authority(change.next().clone())?;
        state.history_publications = publications;
        state.runtime_registrations.clear();
        state.lifecycle_capacity.invalidate_recovered_reviews();
        state.application_control = ApplicationControlState::quarantined(fence);
        state.task_reapplication = None;
        Ok(fence)
    }

    async fn unregister_runtime(
        &self,
        registration: RuntimeRegistration,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write_control().await;
        if state.runtime_registrations.contains_key(&registration.id()) {
            state.require_runtime_owner(&registration.owner())?;
            state.runtime_registrations.remove(&registration.id());
        }
        Ok(())
    }

    async fn prepare_archive_erasure(
        &self,
        expected: DeletionControlState,
        intent: Uuid,
        targets: HistoryArchiveRewriteTargets,
        review: ArchiveErasureInspection,
    ) -> Result<DeletionControlState, StorageError> {
        let mut state = self.state.write_control().await;
        if state.deletion_control != expected {
            return Err(StorageError::conflict(
                "Deletion authority changed before archive erasure",
            ));
        }
        state.require_runtime_drain()?;
        state
            .history_lifecycle
            .authority()
            .check_archive_erasure_holds(&targets, Utc::now())?;
        if expected.intents().contains_key(&intent) {
            expected
                .archive_erasure(intent)?
                .matches_inspection(&targets, &review)?;
            return Ok(expected);
        }
        let fence = state.application_control.fence();
        if let Some(window) = review.window() {
            let catalog = state
                .history_archive
                .protected_catalog(window.window().resource())
                .ok_or_else(|| {
                    StorageError::conflict("Reviewed archive catalog is no longer present")
                })?;
            window.check_catalog(catalog, fence)?;
        }
        let inventory = super::history_archive::rewrite_inventory(&state, &targets, fence)?;
        let decision = ArchiveErasureDecision::from_inventory(&targets, fence, review, inventory)?;
        let change = expected
            .record_archive_erasure(intent, decision)
            .map_err(invalid_contract_value)?;
        state.apply_deletion_authority(change.next().clone())?;
        Ok(state.deletion_control.clone())
    }

    async fn observe_archive_survivors(
        &self,
        request: &ArchiveSurvivorHandoff,
    ) -> Result<ArchiveSurvivorCatalogBatch, StorageError> {
        let state = self.state.read_control().await;
        let inventory = state.archive_withdrawal_inventory(request.withdrawal())?;
        request
            .withdrawal()
            .decision()
            .confirm_locations(inventory, request.withdrawal().fence())?;
        let empty = HistoryArchiveCatalog::empty(request.resource());
        let catalog = state
            .history_archive
            .protected_catalog(request.resource())
            .unwrap_or(&empty);
        request.observe(catalog)
    }
    async fn handoff_archive_survivors(
        &self,
        request: ArchiveSurvivorHandoff,
        expected: HistoryArchiveCatalogGeneration,
        replacements: Vec<HistoryArchiveDescriptor>,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write_control().await;
        let inventory = state.archive_withdrawal_inventory(request.withdrawal())?;
        request
            .withdrawal()
            .decision()
            .confirm_locations(inventory, request.withdrawal().fence())?;
        let empty = HistoryArchiveCatalog::empty(request.resource());
        let catalog = state
            .history_archive
            .protected_catalog(request.resource())
            .unwrap_or(&empty);
        let update = request.update(catalog, expected, replacements)?;
        state.history_archive.commit_catalog_update(update);
        Ok(())
    }
    async fn authorize_archive_segment_retirement(
        &self,
        request: ArchiveSegmentRetirementRequest,
    ) -> Result<ArchiveSegmentRetirementOutcome, StorageError> {
        let mut state = self.state.write_control().await;
        let inventory = state.archive_withdrawal_inventory(request.withdrawal())?;
        match request.plan(inventory)? {
            ArchiveSegmentRetirementPlan::ReclaimExpiredInputs(ids) => {
                let count = state
                    .history_archive
                    .reclaim_expired_inputs(Utc::now(), |id| ids.contains(id));
                ArchiveSegmentRetirementOutcome::after_input_reclamation(count)
            }
            ArchiveSegmentRetirementPlan::Authorize(approved) => {
                state.apply_deletion_authority(approved.clone())?;
                Ok(ArchiveSegmentRetirementOutcome::Authorized(approved))
            }
        }
    }

    async fn withdraw_archive_catalogs(
        &self,
        request: ArchiveCatalogWithdrawal,
    ) -> Result<ArchiveCatalogWithdrawalOutcome, StorageError> {
        let mut state = self.state.write_control().await;
        let inventory = state.archive_withdrawal_inventory(&request)?;
        let decision = request.decision();
        let fence = request.fence();
        decision.confirm_locations(inventory, fence)?;
        let updates = state.history_archive.plan_archive_withdrawal(decision)?;
        let removed = updates.iter().map(|update| update.displaced().len()).sum();
        let outcome = request
            .record_outcome(removed, Utc::now())
            .map_err(invalid_contract_value)?;
        state.apply_deletion_authority(outcome.state().clone())?;
        for update in updates {
            state.history_archive.commit_catalog_update(update);
        }
        Ok(outcome)
    }

    async fn prepare_hot_object_history_deletion(
        &self,
        expected: DeletionControlState,
        request: HotObjectHistoryDeletion,
    ) -> Result<DeletionControlState, StorageError> {
        let mut state = self.state.write_control().await;
        if state.deletion_control != expected {
            return Err(StorageError::conflict(
                "Deletion authority changed; recapture before retrying",
            ));
        }
        let inventory = request
            .requires_inventory(&expected)
            .then(|| {
                super::history_archive::copy_history(
                    &state,
                    request.target(),
                    state.application_control.fence(),
                )
            })
            .transpose()?;
        let mut change = expected
            .record_hot_object_history_intent_with_inventory(&request, inventory.as_ref())
            .map_err(|error| {
                if inventory.is_some()
                    || expected
                        .intents()
                        .get(&request.intent())
                        .is_some_and(|intent| intent.reviewed_inventory().is_some())
                {
                    StorageError::conflict(error.to_string())
                } else {
                    invalid_contract_value(error)
                }
            })?;
        let existing = state
            .deletion_control
            .intents()
            .contains_key(&request.intent());
        let row = state.closed_object_history_copy(request.target())?;
        if row.is_none() && !existing {
            return Err(StorageError::not_found(
                "The exact closed object-history copy was not found",
            ));
        }
        if !existing {
            let collection = match state.history[row.expect("new intent requires a closed row")]
                .logical_identity
                .references()
                .get("/collection_id")
            {
                Some(StorageCapturedIdentity::Resource {
                    family: StorageIdentityResourceKind::Collection,
                    reference,
                }) => reference.known_identity(),
                _ => None,
            }
            .ok_or_else(|| {
                StorageError::conflict("Historical collection identity is unresolved")
            })?;
            change = change
                .with_hot_history_audit(&request, collection, Utc::now())
                .map_err(invalid_contract_value)?;
        }
        state.apply_deletion_authority(change.next().clone())?;
        Ok(state.deletion_control.clone())
    }

    async fn cleanup_hot_object_history(
        &self,
        request: HotObjectHistoryCleanup,
    ) -> Result<DeletionControlState, StorageError> {
        let mut state = self.state.write_control().await;
        state.require_runtime_drain()?;
        if &state.deletion_control != request.expected() {
            return Err(StorageError::conflict(
                "Deletion authority changed; recapture before retrying",
            ));
        }
        let intent = &request.expected().intents()[&request.request().intent()];
        state.check_reviewed_archive_copies(intent, request.request().target())?;
        let change = state
            .deletion_control
            .record_hot_object_history_removed(&request, Utc::now())
            .map_err(invalid_contract_value)?;
        let removal = state.closed_object_history_copy(request.request().target())?;
        state.apply_deletion_authority(change.next().clone())?;
        if let Some(index) = removal {
            state.history.remove(index);
        }
        Ok(state.deletion_control.clone())
    }

    async fn capture_deletion_control(&self) -> Result<DeletionControlCapture, StorageError> {
        let state = self.state.read_control().await;
        let capture = DeletionControlCapture::new(
            state.deletion_control.clone(),
            DeletionRecoveryPosition::memory(state.deletion_control.lineage())
                .map_err(invalid_contract_value)?,
        );
        if let Some(receipt) = state
            .application_control
            .reapplication()
            .filter(|receipt| receipt.revision() == state.deletion_control.revision())
        {
            capture
                .with_reapplication(receipt.clone())
                .map_err(invalid_contract_value)
        } else {
            Ok(capture)
        }
    }

    async fn commit_deletion_control(
        &self,
        change: DeletionControlChange,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write_control().await;
        if &state.deletion_control != change.previous() {
            return Err(StorageError::conflict(
                "Deletion authority changed; recapture before retrying",
            ));
        }
        state.apply_deletion_authority(change.next().clone())
    }
}

impl MemoryState {
    fn archive_withdrawal_inventory(
        &self,
        request: &ArchiveCatalogWithdrawal,
    ) -> Result<HistoryArchiveRewriteInventory, StorageError> {
        if &self.deletion_control != request.expected() {
            return Err(StorageError::conflict(
                "Deletion authority changed before archive withdrawal",
            ));
        }
        self.require_runtime_drain()?;
        let decision = request.decision();
        let targets = HistoryArchiveRewriteTargets::try_new(decision.targets().iter().copied())?;
        self.history_lifecycle
            .authority()
            .check_archive_erasure_holds(&targets, Utc::now())?;
        let fence = self.application_control.fence();
        if fence != request.fence() {
            return Err(StorageError::conflict(
                "Application image changed before archive catalog withdrawal",
            ));
        }
        super::history_archive::rewrite_inventory(self, &targets, fence)
    }

    pub(super) fn acknowledge_coordinator_drain(
        &mut self,
        owner: &RuntimeOwner,
        local_work_is_settled: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<(), StorageError> {
        if !self
            .application_control
            .is_released_for(&self.deletion_control)
            && local_work_is_settled()
        {
            self.require_runtime_owner(owner)?;
            self.runtime_registrations
                .get_mut(&owner.id())
                .expect("validated owner")
                .drained = Some(self.application_control.fence());
        }
        Ok(())
    }

    fn require_runtime_owner(&self, owner: &RuntimeOwner) -> Result<(), StorageError> {
        if !self
            .runtime_registrations
            .get(&owner.id())
            .is_some_and(|registration| registration.ownership_token == owner.ownership_token())
        {
            return Err(StorageError::conflict(
                "Runtime registration is absent or belongs to another owner",
            ));
        }
        Ok(())
    }

    pub(super) fn ensure_application_permit(
        &self,
        permit: &StorageExecutionPermit,
    ) -> Result<(), StorageError> {
        if let Some(owner) = permit.owner() {
            // Productive work cannot use a retired runtime. Keep this execution
            // failure aligned with native admission; explicit administrative
            // ownership comparisons still report conflicts.
            self.require_runtime_owner(owner).map_err(|_| {
                StorageError::unavailable("Application runtime registration is absent or retired")
            })?;
        }
        self.application_control
            .validate_execution(&self.deletion_control, permit)
    }

    pub(super) fn require_runtime_drain(&self) -> Result<(), StorageError> {
        if self
            .runtime_registrations
            .values()
            .any(|registration| registration.drained != Some(self.application_control.fence()))
        {
            return Err(StorageError::unavailable(
                "Every registered runtime must acknowledge the exact application fence",
            ));
        }
        Ok(())
    }

    fn apply_deletion_authority(&mut self, next: DeletionControlState) -> Result<(), StorageError> {
        if self.deletion_control != next {
            next.encode().map_err(invalid_contract_value)?;
            let fence = ApplicationFence::new(
                self.application_control.fence().incarnation(),
                next.revision(),
            )
            .map_err(invalid_contract_value)?;
            let pending = next
                .new_audit_events_since(&self.deletion_control)
                .map_err(invalid_contract_value)?;
            self.append_retained_lifecycle_events(pending)?;
            self.application_control = ApplicationControlState::quarantined(fence);
            self.deletion_control = next;
        }
        Ok(())
    }

    pub(super) fn append_archive_request_event(
        &mut self,
        fact: HistoryArchiveRequestEvent,
    ) -> Result<(), StorageError> {
        let target = self
            .logical_identities
            .resource_target(StorageIdentityResourceKind::Collection, fact.collection())?;
        let current = match target {
            Some(target @ StorageIdentityTarget::Resource { id, .. }) => {
                let evidence = self.logical_identities.record_ref(target)?;
                self.collections
                    .get(&id.id())
                    .map(|collection| (collection.id(), evidence))
            }
            None => None,
            _ => {
                return Err(StorageError::backend_failure(
                    "Invalid archive audit collection correspondence",
                ));
            }
        };
        self.append_retained_lifecycle_events(vec![fact.for_current_collection(current)?])
    }
    pub(super) fn append_retained_lifecycle_events(
        &mut self,
        pending: Vec<NewEvent>,
    ) -> Result<(), StorageError> {
        let mut envelopes = Vec::with_capacity(pending.len());
        let mut sequences = self.event_sequences;
        for event in pending {
            let existing = self
                .events
                .iter()
                .map(|record| record.as_parts().0)
                .find(|record| record.event_id() == event.event_id().as_uuid());
            if existing.is_some_and(|original| {
                original.collection_id().is_some()
                    && original.collection_id() != event.collection_id()
            }) {
                return Err(StorageError::backend_failure(
                    "Retained lifecycle event scope changed",
                ));
            }
            let envelope = EventEnvelope::builder()
                .id(EventSequence::new(match existing {
                    Some(record) => record.id().get(),
                    None => sequences
                        .allocate()
                        .map_err(|_| StorageError::unavailable("Audit sequence exhausted"))?,
                })
                .map_err(|error| StorageError::backend_failure(error.to_string()))?)
                .event_id(event.event_id().as_uuid())
                .occurred_at(event.occurred_at().expect("protected audit occurrence"))
                // A retry keeps the scope under which the original fact was
                // published, including older system-only records.
                .collection_id(
                    existing.map_or(event.collection_id(), |original| original.collection_id()),
                )
                .entity_type(event.entity_type())
                .action(event.action())
                .actor_kind(event.actor_kind())
                .actor_user_id(event.actor_user_id())
                .provenance(Provenance {
                    actor: ProvenanceActor {
                        kind: Some(event.actor_kind().as_str().to_owned()),
                        principal: event
                            .actor_user_id()
                            .map(|principal_id| ProvenancePrincipal {
                                principal_id,
                                name: None,
                            }),
                    },
                    initiator: None,
                    task_id: None,
                })
                .summary(event.summary().to_owned())
                .metadata(event.metadata().clone())
                .schema_version(event.schema_version())
                .try_build()
                .map_err(|error| StorageError::backend_failure(error.to_string()))?;
            if let Some(existing) = existing {
                if existing != &envelope {
                    return Err(StorageError::backend_failure(
                        "Retained lifecycle event conflicts with canonical history",
                    ));
                }
                continue;
            }
            envelopes.push(envelope);
        }
        for envelope in envelopes {
            let identity = self.logical_identities.event(&envelope, None, None);
            self.events.push(
                StorageRecordedEvent::new(envelope, None, None).with_logical_identity(identity),
            );
        }
        self.event_sequences = sequences;
        Ok(())
    }

    fn check_reviewed_archive_copies(
        &self,
        intent: &DeletionIntent,
        target: StorageRecordIdentity,
    ) -> Result<(), StorageError> {
        if intent.reviewed_inventory().is_some() {
            super::history_archive::copy_history(self, target, self.application_control.fence())?
                .require_reviewed_hot_copy_cleanup()?;
        }
        Ok(())
    }

    fn closed_object_history_copy(
        &self,
        target: StorageRecordIdentity,
    ) -> Result<Option<usize>, StorageError> {
        for object in self.objects.values() {
            let evidence = self
                .logical_identities
                .record(StorageIdentityTarget::Resource {
                    kind: StorageIdentityResourceKind::Object,
                    id: object.id().into(),
                })?;
            if evidence
                .subject()
                .and_then(StorageIdentitySubject::record_identity)
                .is_none()
            {
                return Err(StorageError::conflict(
                    "Unresolved current object identity prevents proving deletion target absence",
                ));
            }
            if evidence
                .restore_source_versions()
                .contains(target.version())
                || (evidence.has_unknown_restore_source()
                    && evidence
                        .subject()
                        .and_then(StorageIdentitySubject::record_identity)
                        .is_some_and(|identity| {
                            identity.resource() == target.resource()
                                && identity.version() != target.version()
                        }))
            {
                return Err(StorageError::conflict(
                    "Current object restore ancestry prevents proving deletion target absence",
                ));
            }
            if evidence.subject().is_some_and(|subject| {
                matches!(subject, StorageIdentitySubject::Resource { version, .. } if version == target.version())
            }) {
                return Err(StorageError::conflict("Deletion target is a current live object version"));
            }
        }
        let mut found = None;
        for (index, entry) in self.history.iter().enumerate() {
            if matches!(entry.value, MemoryHistoryValue::Object(_))
                && (entry
                    .logical_identity
                    .restore_source_versions()
                    .contains(target.version())
                    || (entry.logical_identity.has_unknown_restore_source()
                        && entry
                            .logical_identity
                            .subject()
                            .and_then(StorageIdentitySubject::record_identity)
                            .is_some_and(|identity| {
                                identity.resource() == target.resource()
                                    && identity.version() != target.version()
                            })))
            {
                return Err(StorageError::conflict(
                    "Object-history restore ancestry prevents proving deletion target absence",
                ));
            }
            if matches!(entry.value, MemoryHistoryValue::Object(_))
                && entry
                    .logical_identity
                    .subject()
                    .and_then(StorageIdentitySubject::record_identity)
                    .is_none()
            {
                return Err(StorageError::conflict(
                    "Unresolved object-history identity prevents proving deletion target absence",
                ));
            }
            let Some(subject @ StorageIdentitySubject::Resource { version, .. }) =
                entry.logical_identity.subject()
            else {
                continue;
            };
            if version != target.version() {
                continue;
            }
            if !matches!(entry.value, MemoryHistoryValue::Object(_))
                || subject.record_identity() != Some(target)
                || entry.valid_to.is_none()
                || found.is_some()
            {
                return Err(StorageError::conflict(
                    "Object-history copy is open, ambiguous, or has different identity evidence",
                ));
            }
            self.history_lifecycle
                .authority()
                .check_object_erasure_holds(&entry.logical_identity, Utc::now())?;
            found = Some(index);
        }
        Ok(found)
    }
}

#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
mod reapplication_tests;
