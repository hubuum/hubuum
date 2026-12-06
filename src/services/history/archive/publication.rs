//! Sealed filesystem staging for a single closed collection version.
use chrono::Utc;
use hubuum_artifacts::{
    ArtifactCreationIntent, ArtifactIdentity, ArtifactLimits, ArtifactManifest,
    FilesystemArtifactStore, ManifestBuilder, OwnedArtifactAdmission, OwnedArtifactPhase,
    OwnedArtifactResolution, OwnedArtifactStore, VerifiedArtifact, verify,
};
use hubuum_budget::ByteLimit;
use hubuum_domain::TaskIdentity;
use hubuum_storage_core::{
    ExecutionStorage, HISTORY_ARCHIVE_PUBLICATION_BYTES, HistoryArchiveCapture,
    HistoryArchiveCaptureRequest, HistoryArchiveCatalog, HistoryArchiveCatalogHandoff,
    HistoryArchiveEncodedArtifactIntent, HistoryArchiveExecutionOwner,
    HistoryArchiveExecutionPermit, HistoryArchiveLiveHandoff, HistoryArchivePublicationClaim,
    HistoryArchivePublicationManifest, HistoryArchivePublicationRequest, HistoryArchiveStorage,
    HistoryLifecycleStorage, StorageError,
};
use hubuum_storage_core::{HistoryWarmArchiveReadback, HistoryWarmArchiveTask};
use tokio::sync::oneshot;

use crate::errors::ApiError;
use crate::services::artifacts::error as artifact_error;
use crate::services::history::segments::{
    BLOCK_BYTES, RetainedHistorySegment, SegmentRecord, SegmentScope, VersionInterval,
    encode_claimed_record,
};
use crate::storage::StorageHandle;

/// A durable claim for a bound filesystem intent. Dropping this handle leaves
/// the physical obligation and capture pin in the recovery ledger.
pub struct ClaimedFilesystemHistory {
    storage: StorageHandle,
    claim: HistoryArchivePublicationClaim,
}

pub(crate) struct PublishedFilesystemHistory {
    verified: VerifiedArtifact,
    catalog: HistoryArchiveCatalog,
    format_version: u16,
}

pub(crate) struct DrainedFilesystemHistory {
    storage: StorageHandle,
    completion: HistoryArchiveLiveHandoff,
    catalog: HistoryArchiveCatalog,
}

impl DrainedFilesystemHistory {
    #[cfg(all(test, unix, feature = "integration-test-support"))]
    pub(crate) fn completion(&self) -> &HistoryArchiveLiveHandoff {
        &self.completion
    }

    pub(crate) async fn settle(&self) -> Result<(), ApiError> {
        let scope = self
            .completion
            .permit()
            .reenter_scope(&self.storage.current_execution_scope())?;
        self.storage
            .run_in_scope_send(
                scope,
                self.storage
                    .complete_history_archive_handoff(&self.completion),
            )
            .await?;
        Ok(())
    }
}

/// Exact bytes independently read back from this claim's sealed destination.
/// Catalog handoff still needs its own live transaction and publication fence.
pub struct SealedFilesystemHistory<'a> {
    attempt: &'a ClaimedFilesystemHistory,
    artifact: VerifiedArtifact,
}

impl SealedFilesystemHistory<'_> {
    pub fn claim(&self) -> &HistoryArchivePublicationClaim {
        self.attempt.claim()
    }
    pub fn artifact(&self) -> &VerifiedArtifact {
        &self.artifact
    }
    pub(crate) async fn publish(
        self,
        store: &FilesystemArtifactStore,
    ) -> Result<PublishedFilesystemHistory, ApiError> {
        self.attempt
            .publish_verified(store, Some(self.artifact.manifest().clone()))
            .await
    }
}

impl super::HistoryArchiveReaders {
    /// Check retained bytes at the assigned filesystem before entering the removal transaction.
    pub(crate) async fn retire_selected(
        &self,
        storage: &StorageHandle,
        task: &HistoryWarmArchiveTask,
        run: TaskIdentity,
    ) -> Result<bool, ApiError> {
        let (_, store) = self
            .filesystem
            .as_ref()
            .filter(|(destination, _)| *destination == task.location().destination())
            .ok_or_else(|| {
                ApiError::ServiceUnavailable(
                    "Selected history archive filesystem is unavailable".into(),
                )
            })?;
        let id = storage
            .current_execution_scope()
            .task_lease()
            .map(|lease| lease.task_id())
            .ok_or_else(|| {
                ApiError::Conflict("History retirement requires a leased worker".into())
            })?;
        let assignment = task.clone();
        let store = store.clone();
        let owner = storage.admit_history_archive_execution().await?;
        let permit = owner.permit().clone();
        let scope = permit.execution_scope().clone();
        let storage = storage.clone();
        // The job owns the publication until the filesystem driver returns, even
        // if the worker waiting on its join handle is cancelled.
        tokio::spawn(async move {
            let outcome = storage
                .run_in_scope_send(scope, async {
                    let Some(publication) = storage.review_warm_archive_retirement(&permit).await?
                    else {
                        return Ok(false);
                    };
                    if publication.manifest().movement_task() != Some((id, run, &assignment)) {
                        return Err(ApiError::Conflict(
                            "Settled publication differs from the authorized task".into(),
                        ));
                    }
                    let (location, intent) = publication.retained_artifact()?;
                    let receipt = store
                        .verify_retained_publication(&location, intent)
                        .await
                        .map_err(artifact_error)?;
                    let readback = HistoryWarmArchiveReadback::verify(publication, receipt)?;
                    storage
                        .retire_warm_archive_source(&readback, &permit)
                        .await?;
                    Ok::<_, ApiError>(true)
                })
                .await;
            let drained = owner
                .after_drained(std::future::ready(Ok(())), std::future::ready(Ok(())))
                .await?;
            storage.settle_history_producer(drained.producer()).await?;
            storage
                .settle_history_publication(drained.into_publication())
                .await?;
            outcome
        })
        .await
        .map_err(|error| {
            ApiError::InternalServerError(format!("Archive retirement worker stopped: {error}"))
        })?
    }

    /// Publish one selected version using the registered filesystem and the task's
    /// original execution. The task supplies its retained attempt identity on every retry.
    pub async fn publish_selected(
        &self,
        storage: &StorageHandle,
        task: &HistoryWarmArchiveTask,
        run: TaskIdentity,
    ) -> Result<HistoryArchiveCatalog, ApiError> {
        let location = task.location();
        let (destination, store) = self.filesystem.as_ref().ok_or_else(|| {
            ApiError::ServiceUnavailable(
                "Selected history archive filesystem is unavailable".into(),
            )
        })?;
        if location.destination() != *destination {
            return Err(ApiError::Conflict(
                "History movement requires its selected destination".into(),
            ));
        }
        let current = storage.current_execution_scope();
        if current.task_lease().is_none() {
            return Err(ApiError::Conflict(
                "History movement requires a leased worker".into(),
            ));
        }
        let owner = storage.admit_history_archive_execution().await?;
        let permit = owner.permit();
        let capture = storage
            .run_in_scope(permit.execution_scope().clone(), async {
                let resource = task.sample().target().resource();
                let catalog = storage.history_archive_catalog(resource, permit).await?;
                let request = HistoryArchiveCaptureRequest::for_warm_movement(
                    task,
                    run,
                    catalog.generation(),
                    permit,
                )?;
                storage.capture_history_archive(request, permit).await
            })
            .await;
        let capture = match capture {
            Ok(capture) => capture,
            Err(error) => {
                // Only synchronous adapter transactions ran above. No provider work
                // was issued, and the capture future has returned.
                let drained = owner
                    .after_drained(std::future::ready(Ok(())), std::future::ready(Ok(())))
                    .await?;
                storage.settle_history_producer(drained.producer()).await?;
                storage
                    .settle_history_publication(drained.into_publication())
                    .await?;
                return Err(error.into());
            }
        };
        ClaimedFilesystemHistory::transfer(storage, store, owner, capture, location.clone()).await
    }
}

impl ClaimedFilesystemHistory {
    /// Run one filesystem transfer under its original archive owner. Interrupted work retains
    /// the durable claim for recovery. No task or provider I/O is joined inside a transaction.
    pub async fn transfer(
        storage: &StorageHandle,
        store: &FilesystemArtifactStore,
        owner: HistoryArchiveExecutionOwner,
        capture: HistoryArchiveCapture,
        location: ArtifactIdentity,
    ) -> Result<HistoryArchiveCatalog, ApiError> {
        let transfer = Self::drain(storage, store, owner, capture, location).await?;
        transfer.settle().await?;
        Ok(transfer.catalog)
    }

    pub(crate) async fn drain(
        storage: &StorageHandle,
        store: &FilesystemArtifactStore,
        owner: HistoryArchiveExecutionOwner,
        capture: HistoryArchiveCapture,
        location: ArtifactIdentity,
    ) -> Result<DrainedFilesystemHistory, ApiError> {
        let permit = owner.permit().clone();
        let scope = permit.reenter_scope(&storage.current_execution_scope())?;
        let worker_storage = storage.clone();
        let worker_store = store.clone();
        let (report, result) = oneshot::channel();
        let producer = tokio::spawn(async move {
            let transfer = worker_storage
                .run_in_scope_send(scope, async {
                    let challenge = worker_store
                        .live_publication_commitment(
                            &location,
                            *permit.producer().id().as_bytes(),
                            *permit.application().fence().incarnation().as_bytes(),
                        )
                        .await
                        .map_err(artifact_error)?;
                    let manifest = HistoryArchivePublicationManifest::from_capture(
                        &capture,
                        &permit,
                        location,
                        Utc::now(),
                    )?
                    .with_live_publication_commitment(challenge)?;
                    let attempt = Self::reserve_manifest(
                        &worker_storage,
                        &worker_store,
                        &capture,
                        &permit,
                        manifest,
                    )
                    .await?;
                    let sealed = attempt.seal(&worker_store).await?;
                    let published = sealed.publish(&worker_store).await?;
                    Ok::<_, ApiError>((attempt, capture, published))
                })
                .await;
            report
                .send(transfer)
                .map_err(|_| StorageError::unavailable("Filesystem transfer supervisor stopped"))
        });
        let (attempt, capture, published) = match result.await {
            Ok(Ok(transfer)) => transfer,
            Ok(Err(error)) => {
                let _ = producer.await;
                return Err(error);
            }
            Err(_) => {
                let _ = producer.await;
                return Err(ApiError::ServiceUnavailable(
                    "Filesystem producer stopped before reporting its handoff".into(),
                ));
            }
        };
        let intent = ArtifactCreationIntent::decode(attempt.claim.request().intent().encoded())
            .map_err(artifact_error)?;
        let reference = published.verified.reference();
        let driver = async {
            store
                .verify_owned_publication(&intent, &reference)
                .await
                .map_err(|_| {
                    StorageError::unavailable(
                        "Filesystem driver could not verify its published copy",
                    )
                })
        };
        let joined = async {
            producer
                .await
                .map_err(|_| StorageError::unavailable("Filesystem producer did not join"))?
        };
        let (drained, receipt) = owner.after_drained_with_evidence(driver, joined).await?;
        let handoff = HistoryArchiveCatalogHandoff::from_published(
            &attempt.claim,
            &capture,
            &published.verified,
            &reference,
            published.format_version,
            Utc::now(),
        )?
        .after_drained(drained, &receipt)?;
        Ok(DrainedFilesystemHistory {
            storage: storage.clone(),
            completion: handoff,
            catalog: published.catalog,
        })
    }

    pub async fn reserve(
        storage: &StorageHandle,
        store: &FilesystemArtifactStore,
        capture: &HistoryArchiveCapture,
        permit: &HistoryArchiveExecutionPermit,
        location: ArtifactIdentity,
    ) -> Result<Self, ApiError> {
        let manifest =
            HistoryArchivePublicationManifest::from_capture(capture, permit, location, Utc::now())?;
        Self::reserve_manifest(storage, store, capture, permit, manifest).await
    }

    async fn reserve_manifest(
        storage: &StorageHandle,
        store: &FilesystemArtifactStore,
        capture: &HistoryArchiveCapture,
        permit: &HistoryArchiveExecutionPermit,
        manifest: HistoryArchivePublicationManifest,
    ) -> Result<Self, ApiError> {
        let scope = permit.reenter_scope(&storage.current_execution_scope())?;
        permit.validate_scope(&scope)?;
        if capture.archive().is_some() {
            return Err(ApiError::Conflict(
                "History version already has an archive location".into(),
            ));
        }
        let limits = ArtifactLimits::builder()
            .block_bytes(BLOCK_BYTES)
            .artifact_bytes(HISTORY_ARCHIVE_PUBLICATION_BYTES)
            .build()
            .map_err(artifact_error)?;
        let intent = ArtifactCreationIntent::new(
            manifest.location().clone(),
            limits,
            *permit.producer().id().as_bytes(),
            *permit.application().fence().incarnation().as_bytes(),
            manifest.request_commitment()?,
        )
        .map_err(artifact_error)?;
        let intent = store
            .bind_registered_intent(intent)
            .await
            .map_err(artifact_error)?;
        let encoded = HistoryArchiveEncodedArtifactIntent::try_new(
            intent.identity().clone(),
            limits,
            intent.encode().map_err(artifact_error)?,
            *intent.request_commitment(),
        )?;
        let request = HistoryArchivePublicationRequest::try_new(manifest, encoded)?;
        let claim = storage
            .run_in_scope_send(
                scope,
                storage.claim_history_archive_publication(request, permit),
            )
            .await?;
        Ok(Self {
            storage: storage.clone(),
            claim,
        })
    }

    pub fn claim(&self) -> &HistoryArchivePublicationClaim {
        &self.claim
    }

    async fn original_capture(&self) -> Result<HistoryArchiveCapture, ApiError> {
        let manifest = self.claim.manifest();
        let permit = self.claim.permit();
        let capture = self
            .storage
            .history_archive_capture(manifest.capture(), manifest.principal(), permit)
            .await?
            .ok_or_else(|| ApiError::Gone("Claimed history capture is unavailable".into()))?;
        manifest.validate_capture(&capture, permit, Utc::now())?;
        Ok(capture)
    }

    /// Make the verified filesystem copy queryable. A failed catalog transaction leaves the
    /// original claim charged and the primary version intact. The same live claim can retry
    /// after provider publication or after loss of the catalog commit response.
    pub async fn handoff(
        &self,
        store: &FilesystemArtifactStore,
    ) -> Result<HistoryArchiveCatalog, ApiError> {
        Ok(self.publish_verified(store, None).await?.catalog)
    }

    async fn publish_verified(
        &self,
        store: &FilesystemArtifactStore,
        sealed_manifest: Option<ArtifactManifest>,
    ) -> Result<PublishedFilesystemHistory, ApiError> {
        let permit = self.claim.permit();
        let scope = permit.reenter_scope(&self.storage.current_execution_scope())?;
        self.storage
            .run_in_scope_send(scope, async {
                let capture = self.original_capture().await?;
                let intent =
                    ArtifactCreationIntent::decode(self.claim.request().intent().encoded())
                        .map_err(artifact_error)?;
                let OwnedArtifactResolution::Established {
                    artifact: receipt,
                    phase,
                } = store
                    .resolve_owned(&intent)
                    .await
                    .map_err(|error| artifact_error(error.into()))?
                else {
                    return Err(ApiError::Conflict(
                        "Original filesystem archive is missing".into(),
                    ));
                };
                let published = match phase {
                    OwnedArtifactPhase::Sealed => None,
                    OwnedArtifactPhase::Published(reference) => Some(reference),
                    _ => {
                        return Err(ApiError::Conflict(
                            "Original filesystem archive is not sealed".into(),
                        ));
                    }
                };
                // A live seal owns the original expected manifest. A resumed claim
                // reconstructs it from the same fenced capture. Both paths read
                // back the physical bytes again before making them queryable.
                let (capture, manifest) = match sealed_manifest {
                    Some(manifest) => (capture, manifest),
                    None => {
                        let location = intent.identity().clone();
                        let limits = intent.limits();
                        tokio::task::spawn_blocking(move || {
                            let (_, manifest) = encode_attempt(location, limits, &capture)?;
                            Ok::<_, ApiError>((capture, manifest))
                        })
                        .await
                        .map_err(|_| {
                            ApiError::ServiceUnavailable(
                                "History segment encoding was interrupted".into(),
                            )
                        })??
                    }
                };
                let verified = verify(&receipt.session(store), &manifest)
                    .await
                    .map_err(artifact_error)?;
                let reference = if let Some(reference) = published {
                    reference
                } else {
                    self.storage
                        .checkpoint_verified_history_archive(
                            self.claim.verified_checkpoint(&verified)?,
                        )
                        .await?;
                    store
                        .publish_owned(&receipt, &verified)
                        .await
                        .map_err(|error| artifact_error(error.into()))?
                };
                if reference != verified.reference() {
                    return Err(ApiError::Conflict(
                        "Filesystem publication differs from verified history".into(),
                    ));
                }
                let mut budget = ByteLimit::new(HISTORY_ARCHIVE_PUBLICATION_BYTES as usize).start();
                let segment = RetainedHistorySegment::open(store, &reference, &mut budget)
                    .await
                    .map_err(artifact_error)?;
                let identity = self.claim.manifest().identity();
                let record = segment
                    .claimed_collection_member(store, identity, &mut budget)
                    .await
                    .map_err(artifact_error)?
                    .ok_or_else(|| {
                        ApiError::Conflict(
                            "Published archive cannot resolve the claimed collection version"
                                .into(),
                        )
                    })?;
                let handoff = HistoryArchiveCatalogHandoff::from_published(
                    &self.claim,
                    &capture,
                    &verified,
                    &reference,
                    segment.format_version(),
                    Utc::now(),
                )?;
                if !handoff
                    .descriptor()
                    .matches_frame(&record.archive_frame())?
                {
                    return Err(ApiError::Conflict(
                        "Published archive member differs from the captured history".into(),
                    ));
                }
                let catalog = self.storage.handoff_history_archive(handoff).await?;
                Ok(PublishedFilesystemHistory {
                    verified,
                    catalog,
                    format_version: segment.format_version(),
                })
            })
            .await
    }

    pub async fn seal(
        &self,
        store: &FilesystemArtifactStore,
    ) -> Result<SealedFilesystemHistory<'_>, ApiError> {
        let permit = self.claim.permit();
        let scope = permit.reenter_scope(&self.storage.current_execution_scope())?;
        permit.validate_scope(&scope)?;
        self.storage
            .run_in_scope_send(scope, async {
                let manifest = self.claim.manifest();
                let catalog = self
                    .storage
                    .history_archive_catalog(manifest.identity().resource(), permit)
                    .await?;
                if catalog.generation() != manifest.generation() {
                    return Err(ApiError::Conflict(
                        "History archive catalog changed during staging".into(),
                    ));
                }
                let capture = self.original_capture().await?;
                let intent =
                    ArtifactCreationIntent::decode(self.claim.request().intent().encoded())
                        .map_err(artifact_error)?;
                let location = intent.identity().clone();
                let limits = intent.limits();
                let (bytes, manifest) =
                    tokio::task::spawn_blocking(move || encode_attempt(location, limits, &capture))
                        .await
                        .map_err(|_| {
                            ApiError::ServiceUnavailable(
                                "History segment encoding was interrupted".into(),
                            )
                        })??;

                let check_deadline = || -> Result<(), ApiError> {
                    permit.validate_scope(&self.storage.current_execution_scope())?;
                    if Utc::now() >= self.claim.manifest().execution_deadline() {
                        return Err(ApiError::Gone("History staging deadline expired".into()));
                    }
                    Ok(())
                };
                check_deadline()?;
                let admission = store
                    .create_owned(&intent)
                    .await
                    .map_err(|error| artifact_error(error.into()))?;
                let receipt = match admission {
                    OwnedArtifactAdmission::Created(receipt)
                    | OwnedArtifactAdmission::ResumedSameOwner {
                        artifact: receipt,
                        phase: OwnedArtifactPhase::Staging,
                    } => {
                        // Identical ordinals are replayable. An ambiguous failure leaves
                        // the claim and provider state available for retry or offline cleanup.
                        for (ordinal, block) in
                            bytes.chunks(limits.block_bytes() as usize).enumerate()
                        {
                            check_deadline()?;
                            store
                                .append_owned(&receipt, ordinal as u32, block)
                                .await
                                .map_err(|error| artifact_error(error.into()))?;
                        }
                        check_deadline()?;
                        store
                            .seal_owned(&receipt, &manifest)
                            .await
                            .map_err(|error| artifact_error(error.into()))?;
                        receipt
                    }
                    OwnedArtifactAdmission::ResumedSameOwner {
                        artifact,
                        phase: OwnedArtifactPhase::Sealed,
                    } => artifact,
                    OwnedArtifactAdmission::ResumedSameOwner { .. } => {
                        return Err(ApiError::Conflict(
                            "Claimed history attempt is no longer available for staging".into(),
                        ));
                    }
                };
                drop(bytes);
                let artifact = verify(&receipt.session(store), &manifest)
                    .await
                    .map_err(artifact_error)?;
                let phase = store
                    .resolve_owned(&intent)
                    .await
                    .map_err(|error| artifact_error(error.into()))?;
                if !matches!(
                    phase,
                    OwnedArtifactResolution::Established {
                        phase: OwnedArtifactPhase::Sealed,
                        ..
                    }
                ) {
                    return Err(ApiError::Conflict(
                        "History artifact is no longer sealed".into(),
                    ));
                }
                self.storage
                    .checkpoint_verified_history_archive(self.claim.verified_checkpoint(&artifact)?)
                    .await?;
                Ok(SealedFilesystemHistory {
                    attempt: self,
                    artifact,
                })
            })
            .await
    }
}

fn encode_attempt(
    location: ArtifactIdentity,
    limits: ArtifactLimits,
    capture: &HistoryArchiveCapture,
) -> Result<(Vec<u8>, ArtifactManifest), ApiError> {
    let row = capture
        .hot()
        .ok_or_else(|| ApiError::Gone("Claimed history row is unavailable".into()))?;
    let identity = row.identity();
    let interval = VersionInterval::new(
        identity.resource(),
        identity.version(),
        row.valid_from(),
        row.valid_to()
            .ok_or_else(|| ApiError::Conflict("Claimed history interval is open".into()))?,
    )
    .map_err(artifact_error)?;
    let record = SegmentRecord::new(
        SegmentScope::new(capture.selection().family(), identity.resource()),
        interval,
        row.payload().clone(),
    );

    let bytes = encode_claimed_record(record, ByteLimit::new(limits.artifact_bytes() as usize))
        .map_err(artifact_error)?;
    let mut manifest = ManifestBuilder::new(location, limits);
    for block in bytes.chunks(limits.block_bytes() as usize) {
        manifest.push(block).map_err(artifact_error)?;
    }
    Ok((bytes, manifest.finish().map_err(artifact_error)?))
}
