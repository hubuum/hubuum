//! Stage the exact reviewed warm versions in a replacement store under its original owner.
use chrono::Utc;
use hubuum_artifacts::{
    ArtifactCreationIntent, ArtifactError, ArtifactIdentity, ArtifactLimits, ArtifactResult,
    FilesystemArtifactStore, ManifestBuilder, OwnedArtifact, OwnedArtifactAdmission,
    OwnedArtifactPhase, OwnedArtifactReceipt, OwnedArtifactResolution, OwnedArtifactStore,
    VerifiedArtifact, verify,
};
use hubuum_domain::{PrincipalId, PrincipalIdentity, TaskIdentity};
use hubuum_storage_core::{
    ArchiveInventoryFingerprint, ExecutionStorage, HISTORY_ARCHIVE_BATCH_BYTES,
    HistoryArchiveCatalogGeneration, HistoryArchiveDescriptor, HistoryArchiveEncodedArtifactIntent,
    HistoryArchiveExecutionPermit, HistoryArchiveMigrationPlan, HistoryArchiveStorage,
    HistoryWarmMigrationAttempt, HistoryWarmMigrationAttemptRequest, HistoryWarmMigrationOutput,
    HistoryWarmMigrationPublication, HistoryWarmMigrationSources, HistoryWarmMigrationSubmission,
    HistoryWarmMigrationTask,
};

use crate::errors::ApiError;
use crate::permissions::AppContext;
use crate::services::artifacts::error as artifact_error;
use crate::services::history::segments::{
    BLOCK_BYTES, HistorySegment, SegmentTimelineBudget, VerifiedCatalogWindow,
};
use crate::storage::{StorageHandle, storage_handle};
#[cfg(all(test, feature = "integration-test-support"))]
use hubuum_storage_core::HistoryArchiveMigrationSelection;

fn migration_limits() -> Result<ArtifactLimits, ApiError> {
    ArtifactLimits::builder()
        .block_bytes(BLOCK_BYTES)
        .artifact_bytes(HISTORY_ARCHIVE_BATCH_BYTES as u64)
        .build()
        .map_err(artifact_error)
}

impl super::HistoryArchiveReaders {
    pub async fn prepare_migration_submission(
        &self,
        submitter: PrincipalId,
        principal: PrincipalIdentity,
        plan: &HistoryArchiveMigrationPlan<'_>,
        budget: &mut SegmentTimelineBudget,
    ) -> Result<HistoryWarmMigrationSubmission, ApiError> {
        let (_, sources) = self.migration_sources(plan, budget).await?;
        let (_, store) = self
            .filesystem
            .as_ref()
            .ok_or_else(|| ApiError::Conflict("Migration publisher is unavailable".into()))?;
        let location = ArtifactIdentity::new(plan.selection().replacement());
        let image = plan.fence().incarnation();
        let challenge = store
            .live_publication_commitment(
                &location,
                *location.attempt().as_bytes(),
                *image.as_bytes(),
            )
            .await
            .map_err(artifact_error)?;
        let output = HistoryWarmMigrationOutput::from_registered_store(location, image, challenge)?;
        Ok(HistoryWarmMigrationSubmission::new(
            submitter, principal, sources, output,
        )?)
    }

    /// Reconstruct exactly one registered output attempt after a restart. A replica
    /// that opens a different physical root under the same destination ID cannot adopt it.
    pub async fn bound_migration_intent(
        &self,
        task: &HistoryWarmMigrationTask,
    ) -> Result<ArtifactCreationIntent, ApiError> {
        let (_, store) = self
            .filesystem
            .as_ref()
            .filter(|(id, _)| *id == task.location().destination())
            .ok_or_else(|| {
                ApiError::Conflict("Original migration publisher is unavailable".into())
            })?;
        let output = task.output();
        let operation = *task.location().attempt().as_bytes();
        let image = *output.image().as_bytes();
        let commitment = store
            .live_publication_commitment(task.location(), operation, image)
            .await
            .map_err(artifact_error)?;
        if &commitment != output.publication_commitment() {
            return Err(ApiError::Conflict(
                "Migration publisher differs from its original registered filesystem".into(),
            ));
        }
        let intent = ArtifactCreationIntent::new(
            task.location().clone(),
            migration_limits()?,
            operation,
            image,
            task.copy_commitment()?,
        )
        .map_err(artifact_error)?;
        store
            .bind_registered_intent(intent)
            .await
            .map_err(artifact_error)
    }
    /// Reserve the exact original intent while the worker still owns its task lease.
    /// The provider cannot allocate the attempt until this storage transaction commits.
    pub async fn reserve_warm_migration(
        &self,
        storage: &StorageHandle,
        run: TaskIdentity,
        work: &HistoryWarmMigrationTask,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<ReservedWarmMigration, ApiError> {
        let selection = work.selection();
        let catalog = storage
            .history_archive_catalog(selection.window().resource(), permit)
            .await?;
        let plan = selection.confirm(&catalog, permit.application().fence(), work.review())?;
        let mut budget = SegmentTimelineBudget::default();
        let (capture, sources) = self.migration_sources(&plan, &mut budget).await?;
        let intent = self.bound_migration_intent(work).await?;
        let encoded = HistoryArchiveEncodedArtifactIntent::try_new(
            intent.identity().clone(),
            intent.limits(),
            intent.encode().map_err(artifact_error)?,
            *intent.request_commitment(),
        )?;
        let attempt = storage
            .reserve_history_warm_migration_attempt(
                HistoryWarmMigrationAttemptRequest::new(run, sources, encoded),
                permit,
            )
            .await?;
        Ok(ReservedWarmMigration {
            attempt,
            capture,
            budget,
        })
    }

    /// Read the original identity and ancestry of each assigned version from its
    /// reviewed source. Storage rechecks the catalog and native policy on submission.
    async fn migration_sources(
        &self,
        plan: &HistoryArchiveMigrationPlan<'_>,
        budget: &mut SegmentTimelineBudget,
    ) -> Result<(VerifiedCatalogWindow, HistoryWarmMigrationSources), ApiError> {
        if self.filesystem_destination() != Some(plan.selection().replacement())
            || !self.serves_filesystem(plan.selection().source())
        {
            return Err(ApiError::Conflict(
                "Migration destinations changed on this replica".into(),
            ));
        }
        let capture = self
            .read_catalog_window(plan.sources(), budget, |_| Ok(true))
            .await
            .map_err(artifact_error)?;
        let sources = HistoryWarmMigrationSources::from_frames(
            plan,
            capture.rows().iter().map(|row| row.archive_frame()),
        )?;
        Ok((capture, sources))
    }
}

/// A committed worker reservation and its exact verified source frames and read budget.
pub struct ReservedWarmMigration {
    attempt: HistoryWarmMigrationAttempt,
    capture: VerifiedCatalogWindow,
    budget: SegmentTimelineBudget,
}

impl ReservedWarmMigration {
    pub const fn attempt(&self) -> &HistoryWarmMigrationAttempt {
        &self.attempt
    }

    /// A successful readback proves destination publication. The original source
    /// stays authoritative until storage commits the reviewed catalog update.
    pub async fn publish(
        self,
        context: &AppContext,
    ) -> Result<HistoryWarmMigrationPublication, ApiError> {
        let Self {
            attempt,
            capture,
            mut budget,
        } = self;
        let storage = storage_handle(context);
        let permit = attempt.permit();
        let work = attempt.assignment();
        let check_execution = || -> Result<(), ApiError> {
            permit.validate_scope(&storage.current_execution_scope())?;
            if Utc::now() >= attempt.cutoff() {
                return Err(ApiError::Gone(
                    "Warm migration reached its original cutoff".into(),
                ));
            }
            Ok(())
        };
        check_execution()?;
        let readers = context.history_archive_readers();
        let selection = work.selection();
        let catalog = storage
            .history_archive_catalog(selection.window().resource(), permit)
            .await?;
        let plan = selection.confirm(&catalog, permit.application().fence(), work.review())?;
        let intent = readers.bound_migration_intent(work).await?;
        if !readers.serves_filesystem(selection.source())
            || intent.encode().map_err(artifact_error)? != attempt.intent().encoded()
        {
            return Err(ApiError::Conflict(
                "Registered migration filesystems or reserved output changed".into(),
            ));
        }
        let (_, store) = readers.filesystem.as_ref().ok_or_else(|| {
            ApiError::Conflict("Original migration publisher is unavailable".into())
        })?;
        check_execution()?;
        let receipt = match store
            .create_owned(&intent)
            .await
            .map_err(|e| artifact_error(e.into()))?
        {
            OwnedArtifactAdmission::Created(receipt)
            | OwnedArtifactAdmission::ResumedSameOwner {
                artifact: receipt, ..
            } => receipt,
        };
        let staged = stage_replacement(
            store,
            &plan,
            capture,
            &receipt,
            &mut budget,
            &check_execution,
        )
        .await?;
        // Charge the independently reopened published stream before asking the
        // provider to read and verify every block under its filesystem lock.
        budget
            .reads()
            .consume(staged.artifact.manifest().stored_bytes() as usize)
            .map_err(|_| {
                artifact_error(ArtifactError::Limit(
                    "Published migration readback exceeds remaining read budget".into(),
                ))
            })?;
        check_execution()?;
        let published = store
            .publish_owned(&receipt, &staged.artifact)
            .await
            .map_err(|e| artifact_error(e.into()))?;
        if published != staged.artifact.reference() {
            return Err(ApiError::Conflict(
                "Published migration differs from its verified replacement".into(),
            ));
        }
        check_execution()?;
        let proof = store
            .verify_owned_publication(&intent, &published)
            .await
            .map_err(artifact_error)?;
        check_execution()?;
        Ok(HistoryWarmMigrationPublication::from_readback(
            attempt,
            staged.replacements,
            proof,
        )?)
    }
}

/// The replacement's complete bytes and catalog descriptors were checked against
/// the original assignments. Publishing these descriptors requires a current claim.
pub struct VerifiedWarmMigration {
    artifact: VerifiedArtifact,
    generation: HistoryArchiveCatalogGeneration,
    review: ArchiveInventoryFingerprint,
    replacements: Vec<HistoryArchiveDescriptor>,
}

impl VerifiedWarmMigration {
    pub const fn artifact(&self) -> &VerifiedArtifact {
        &self.artifact
    }
    pub const fn generation(&self) -> HistoryArchiveCatalogGeneration {
        self.generation
    }
    pub const fn review(&self) -> &ArchiveInventoryFingerprint {
        &self.review
    }
    pub fn replacements(&self) -> &[HistoryArchiveDescriptor] {
        &self.replacements
    }
}

/// Requires an already admitted immutable output attempt. Retrying the same
/// owner verifies its sealed or published bytes against the original sources.
#[cfg(all(test, feature = "integration-test-support"))]
pub(crate) async fn prepare_owned_warm_migration(
    context: &AppContext,
    selection: HistoryArchiveMigrationSelection,
    reviewed: &ArchiveInventoryFingerprint,
    receipt: &OwnedArtifact,
    reads: &mut SegmentTimelineBudget,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<VerifiedWarmMigration, ApiError> {
    let storage = storage_handle(context);
    let check_execution = || -> Result<(), ApiError> {
        permit.validate_scope(&storage.current_execution_scope())?;
        if permit
            .execution_deadline()
            .is_some_and(|deadline| Utc::now() >= deadline)
        {
            return Err(ApiError::Gone(
                "Archive migration execution deadline expired".into(),
            ));
        }
        Ok(())
    };
    check_execution()?;
    let catalog = storage
        .history_archive_catalog(selection.window().resource(), permit)
        .await?;
    let plan = selection.confirm(&catalog, permit.application().fence(), reviewed)?;
    let readers = context.history_archive_readers();
    let intent = receipt.intent();
    let (replacement, store) = readers
        .filesystem
        .as_ref()
        .ok_or_else(|| ApiError::Conflict("Replacement filesystem is unavailable".into()))?;
    let limits = migration_limits()?;
    if plan.selection().replacement() != *replacement
        || intent.identity().destination() != *replacement
        || !readers.serves_filesystem(plan.selection().source())
        || intent.request_commitment() != &plan.copy_commitment()
        || intent.incarnation() != plan.fence().incarnation().as_bytes()
        || intent.limits() != limits
    {
        return Err(ApiError::Conflict(
            "Migration differs from its registered source, replacement or owned attempt".into(),
        ));
    }

    let capture = readers
        .read_catalog_window(plan.sources(), reads, |_| Ok(true))
        .await
        .map_err(artifact_error)?;
    stage_replacement(store, &plan, capture, receipt, reads, &check_execution).await
}

async fn stage_replacement(
    store: &FilesystemArtifactStore,
    plan: &HistoryArchiveMigrationPlan<'_>,
    capture: VerifiedCatalogWindow,
    receipt: &OwnedArtifact,
    reads: &mut SegmentTimelineBudget,
    check_execution: &impl Fn() -> Result<(), ApiError>,
) -> Result<VerifiedWarmMigration, ApiError> {
    check_execution()?;
    let intent = receipt.intent();
    let limits = intent.limits();
    let resolve = async || -> ArtifactResult<_> {
        match store.resolve_owned(intent).await? {
            OwnedArtifactResolution::Established { artifact, phase }
                if artifact.same_binding(receipt) && artifact.intent() == intent =>
            {
                Ok(phase)
            }
            _ => Err(ArtifactError::Conflict(
                "Migration artifact owner is unavailable".into(),
            )),
        }
    };
    let phase = resolve().await.map_err(artifact_error)?;
    if phase == OwnedArtifactPhase::Fenced {
        return Err(ApiError::Conflict("Migration artifact is fenced".into()));
    }
    check_execution()?;
    let identity = intent.identity().clone();
    let (bytes, expected) = tokio::task::spawn_blocking(move || -> ArtifactResult<_> {
        let bytes = capture.migration_bytes()?;
        let mut builder = ManifestBuilder::new(identity, limits);
        for block in bytes.chunks(limits.block_bytes() as usize) {
            builder.push(block)?;
        }
        Ok((bytes, builder.finish()?))
    })
    .await
    .map_err(|_| ApiError::ServiceUnavailable("Archive migration encoding was interrupted".into()))?
    .map_err(artifact_error)?;
    reads
        .reads()
        .consume(expected.stored_bytes() as usize)
        .map_err(|_| {
            artifact_error(ArtifactError::Limit(
                "Archive migration verification exceeds remaining read budget".into(),
            ))
        })?;
    if phase == OwnedArtifactPhase::Staging {
        for (ordinal, block) in bytes.chunks(limits.block_bytes() as usize).enumerate() {
            check_execution()?;
            store
                .append_owned(receipt, ordinal as u32, block)
                .await
                .map_err(|error| artifact_error(error.into()))?;
        }
        check_execution()?;
        store
            .seal_owned(receipt, &expected)
            .await
            .map_err(|error| artifact_error(error.into()))?;
    }
    drop(bytes);
    check_execution()?;
    let session = receipt.session(store);
    let verified = verify(&session, &expected).await.map_err(artifact_error)?;
    check_execution()?;
    let segment = HistorySegment::open_verified(&session, verified.clone(), reads.reads())
        .await
        .map_err(artifact_error)?;
    let replacements = segment
        .migration_replacements(&session, plan.sources(), reads.reads())
        .await?;
    check_execution()?;
    match resolve().await.map_err(artifact_error)? {
        OwnedArtifactPhase::Sealed => {}
        OwnedArtifactPhase::Published(reference) if reference == verified.reference() => {}
        _ => {
            return Err(ApiError::Conflict(
                "Migration artifact changed before verification completed".into(),
            ));
        }
    }
    Ok(VerifiedWarmMigration {
        artifact: verified,
        generation: plan.sources().generation(),
        review: plan.fingerprint().clone(),
        replacements,
    })
}
