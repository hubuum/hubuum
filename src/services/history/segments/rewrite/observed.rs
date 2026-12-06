//! Admit the archive inputs to an exact erasure batch before staging any output.
use std::num::NonZeroUsize;

use super::*;
use crate::errors::ApiError;
use crate::permissions::AppContext;
use crate::services::archive::HistoryArchiveReaders;
use crate::services::artifacts::error as artifact_error;
use crate::storage::storage_handle;
use hubuum_domain::ResourceIdentity;
use hubuum_storage_core::{
    ApplicationFence, ArchiveErasureInspection, ArchiveRewriteFingerprint,
    HISTORY_ARCHIVE_BATCH_BYTES, HISTORY_ARCHIVE_BATCH_ROWS, HistoryArchiveCatalog,
    HistoryArchiveCatalogGeneration, HistoryArchiveDescriptor, HistoryArchiveExecutionPermit,
    HistoryArchivePublicationBudget, HistoryArchiveRow, HistoryArchiveStorage,
    StorageBackupHistorySection,
};
use hubuum_storage_core::{
    DeletionControlState, HistoryArchiveRewriteInventory, VerifiedPriorArchiveRemoval,
};
use serde::Serialize;

/// A planning observation. A catalog handoff must recheck these generations and
/// deletion authority before replacing a published source.
pub struct ObservedArchiveRewrite {
    fence: ApplicationFence,
    catalogs: BTreeMap<ResourceIdentity, HistoryArchiveCatalogGeneration>,
    locations: Vec<ArtifactReference>,
    admitted: AdmittedRewriteSources,
    prior_removals: Vec<VerifiedPriorArchiveRemoval>,
}

/// Result of one committed catalog handoff. A remaining member requires a fresh
/// fenced observation and another step. Reader pins have their own lifetime.
pub struct SurvivorHandoffProgress {
    catalog: HistoryArchiveCatalog,
    remaining_survivors: usize,
}

impl SurvivorHandoffProgress {
    pub fn catalog(&self) -> &HistoryArchiveCatalog {
        &self.catalog
    }

    pub fn remaining_survivors(&self) -> usize {
        self.remaining_survivors
    }
}

/// Frame counts across the immutable segments in an exact review, returned only
/// after every frame and surviving dependency has been checked.
#[derive(Default, Serialize)]
pub(crate) struct VerifiedArchiveSegments {
    whole_segments: usize,
    verified_prior_removals: usize,
    #[serde(skip)]
    prior_removals: Vec<VerifiedPriorArchiveRemoval>,
    mixed_segments: usize,
    selected_frames: usize,
    surviving_frames: usize,
    read_bytes: usize,
    #[serde(skip)]
    frames: BTreeMap<ArtifactReference, NonZeroUsize>,
    #[serde(skip)]
    attempts: BTreeMap<ArtifactReference, hubuum_storage_core::ArchiveSurvivorAttempt>,
}

impl VerifiedArchiveSegments {
    pub(crate) fn into_inspection(
        self,
        review: ArchiveRewriteFingerprint,
    ) -> Result<ArchiveErasureInspection, ApiError> {
        let mut inspection = ArchiveErasureInspection::new(review, self.frames)?;
        for (source, attempt) in self.attempts {
            inspection = inspection.with_survivor_attempt(&source, attempt)?;
        }
        for removal in self.prior_removals {
            inspection = inspection.with_prior_removal(removal)?;
        }
        Ok(inspection)
    }
}

impl ObservedArchiveRewrite {
    pub const fn fence(&self) -> ApplicationFence {
        self.fence
    }

    pub fn catalogs(&self) -> &BTreeMap<ResourceIdentity, HistoryArchiveCatalogGeneration> {
        &self.catalogs
    }

    pub fn locations(&self) -> &[ArtifactReference] {
        &self.locations
    }

    pub fn for_source(
        &self,
        source: &RetainedHistorySegment,
    ) -> ArtifactResult<&SegmentRewriteSelection> {
        self.admitted.for_source(source)
    }

    pub(crate) async fn verify_contents(
        self,
        readers: &HistoryArchiveReaders,
        budget: &mut ByteBudget,
        erasure: Option<(uuid::Uuid, hubuum_storage_core::ArchiveSurvivorRestrictions)>,
    ) -> Result<VerifiedArchiveSegments, ApiError> {
        let mut verified = VerifiedArchiveSegments::default();
        // Each version takes at least a quoted UUID in a signed JSON checkpoint.
        let mut remaining =
            hubuum_storage_core::DELETION_CONTROL_MAX_BYTES / (uuid::fmt::Hyphenated::LENGTH + 2);
        for reference in &self.locations {
            let store = readers.for_reference(reference);
            let source = RetainedHistorySegment::open(store.as_ref(), reference, budget)
                .await
                .map_err(artifact_error)?;
            let selection = self.for_source(&source).map_err(artifact_error)?;
            let selected = selection.source_versions.len();
            let survivors = source.entries.len() - selected;
            let mut issuer = erasure
                .as_ref()
                .map(|(id, _)| *id)
                .zip(readers.filesystem_for_reference(reference))
                .filter(|_| survivors > 0);
            let mut versions = BTreeSet::new();
            source
                .visit_survivors(store.as_ref(), selection, budget, async |record, _| {
                    if let Some((_, restrictions)) = &erasure
                        && issuer.is_some()
                    {
                        let member = StorageRecordIdentity::new(
                            record.interval.resource,
                            record.interval.version,
                        );
                        if restrictions.permits(member, &record.dependencies) {
                            if versions.len() >= remaining {
                                return Err(ArtifactError::Limit(
                                    "Survivor membership exceeds the protected checkpoint capacity"
                                        .into(),
                                ));
                            }
                            versions.insert(member.version());
                        } else {
                            // An older decision already restricts this frame. A producer
                            // promising the full survivor set can never publish safely.
                            // Keep the physical source as an unresolved obligation.
                            issuer = None;
                        }
                    }
                    Ok(())
                })
                .await
                .map_err(artifact_error)?;
            if issuer.is_some() {
                remaining -= versions.len();
            }
            #[cfg(unix)]
            if let Some((intent, store)) = issuer {
                use hubuum_artifacts::ArtifactCreationIntent;
                use hubuum_storage_core::ArchiveSurvivorAttempt;
                let commitment = source.rewrite_commitment(selection);
                let attempt = ArtifactCreationIntent::new(
                    ArtifactIdentity::new(reference.identity().destination()),
                    HistorySegment::write_limits().map_err(artifact_error)?,
                    *intent.as_bytes(),
                    *uuid::Uuid::new_v4().as_bytes(),
                    commitment,
                )
                .map_err(artifact_error)?;
                let attempt = store
                    .bind_registered_intent(attempt)
                    .await
                    .map_err(artifact_error)?;
                verified.attempts.insert(
                    reference.clone(),
                    ArchiveSurvivorAttempt::new(
                        attempt.identity().clone(),
                        commitment,
                        attempt.encode().map_err(artifact_error)?,
                        versions,
                    )?,
                );
            }
            let frames = NonZeroUsize::new(source.entries.len())
                .ok_or_else(|| ApiError::Conflict("An inspected archive source is empty".into()))?;
            verified.frames.insert(reference.clone(), frames);
            if survivors == 0 {
                verified.whole_segments += 1;
            } else {
                verified.mixed_segments += 1;
            }
            verified.selected_frames += selected;
            verified.surviving_frames += survivors;
        }
        verified.read_bytes = budget.used();
        verified.verified_prior_removals = self.prior_removals.len();
        verified.prior_removals = self.prior_removals;
        Ok(verified)
    }

    /// Switch a bounded prefix of the still-current survivors. Each step validates
    /// the observed generation and publishes atomically. Re-observe after a lost
    /// response or partial handoff to continue from the remaining old locations.
    pub async fn handoff_published_survivors_step(
        &self,
        context: &AppContext,
        permit: &HistoryArchiveExecutionPermit,
        source: &RetainedHistorySegment,
        rewrite: &VerifiedSegmentRewrite,
        row_limit: NonZeroUsize,
        budget: &mut ByteBudget,
    ) -> Result<SurvivorHandoffProgress, ApiError> {
        let selection = self.for_source(source).map_err(artifact_error)?;
        let location = rewrite.published_reference().ok_or_else(|| {
            ApiError::Conflict("Replacement segment has not been published".into())
        })?;
        if self.fence != permit.application().fence()
            || rewrite.commitment != source.rewrite_commitment(selection)
            || location.identity().destination() != source.manifest.identity().destination()
            || source.scope.family != StorageBackupHistorySection::CollectionHistory
        {
            return Err(ApiError::Conflict(
                "Replacement does not match the admitted collection rewrite".into(),
            ));
        }
        let resource = source.scope.collection;
        let expected = self.catalogs.get(&resource).ok_or_else(|| {
            ApiError::Conflict("Collection is outside the observed rewrite".into())
        })?;
        let storage = storage_handle(context);
        let catalog = storage.history_archive_catalog(resource, permit).await?;
        if catalog.generation() != *expected {
            return Err(ApiError::Conflict(
                "Archive catalog changed; replan the rewrite".into(),
            ));
        }

        let store = context.history_archive_readers().for_reference(location);
        let output = RetainedHistorySegment::open(store.as_ref(), location, budget)
            .await
            .map_err(artifact_error)?;
        let original = ArtifactReference::from_catalog(
            source.manifest.identity().clone(),
            source.manifest.manifest_digest(),
        );
        let candidates = catalog.versions().iter().filter(|member| {
            member.location() == &original
                && !selection
                    .targets
                    .versions()
                    .contains_key(&member.identity().version())
        });
        let (additions, survivor_count) = output
            .verified_relocations(
                store.as_ref(),
                candidates,
                Some(source.format_version()),
                row_limit,
                budget,
            )
            .await?;
        if additions.is_empty() {
            return Ok(SurvivorHandoffProgress {
                catalog,
                remaining_survivors: 0,
            });
        }
        let remaining_survivors = survivor_count - additions.len();
        let catalog = storage
            .publish_history_archive(*expected, additions, permit)
            .await?;
        Ok(SurvivorHandoffProgress {
            catalog,
            remaining_survivors,
        })
    }
}

impl RetainedHistorySegment {
    pub(crate) async fn verified_relocations<'a, S: ArtifactStore + ?Sized>(
        &self,
        store: &S,
        candidates: impl IntoIterator<Item = &'a HistoryArchiveDescriptor>,
        original_format: Option<u16>,
        row_limit: NonZeroUsize,
        budget: &mut ByteBudget,
    ) -> Result<(Vec<HistoryArchiveDescriptor>, usize), ApiError> {
        let location = ArtifactReference::from_catalog(
            self.manifest.identity().clone(),
            self.manifest.manifest_digest(),
        );
        // Match current members in physical frame order to share block reads.
        // A displaced member may still exist in the replacement, but must never
        // be reintroduced into this catalog by a retry.
        let mut members = BTreeMap::new();
        for member in candidates {
            let key = self.key_width.key(member.identity().version());
            let position = self.versions.get(&key).ok_or_else(|| {
                ApiError::Conflict("Replacement omits a current catalog member".into())
            })?;
            if original_format.is_some_and(|format| member.format_version() != format)
                || members.insert(*position, member).is_some()
            {
                return Err(ApiError::Conflict(
                    "Catalog member differs from the verified rewrite source".into(),
                ));
            }
        }
        let survivor_count = members.len();
        if survivor_count == 0 {
            return Ok((Vec::new(), 0));
        }
        let mut reader = SegmentBlockReader::new(store, &self.manifest, budget);
        reader.sequential = true;
        let row_limit = row_limit.get().min(HISTORY_ARCHIVE_BATCH_ROWS);
        let mut additions = Vec::with_capacity(survivor_count.min(row_limit));
        let mut publication = HistoryArchivePublicationBudget::default();
        let mut frame_bytes = 0;
        for (position, member) in members.into_iter().take(row_limit) {
            let entry = &self.entries[position];
            if frame_bytes + entry.length as usize > HISTORY_ARCHIVE_BATCH_BYTES {
                break;
            }
            frame_bytes += entry.length as usize;
            let bytes = reader
                .range(u64::from(entry.offset), entry.length as usize)
                .await
                .map_err(artifact_error)?;
            let record = self.decode_frame(entry, &bytes).map_err(artifact_error)?;
            let replacement = member.relocate_to_frame(
                &record.archive_frame(),
                self.format_version(),
                &location,
            )?;
            let primary = HistoryArchiveRow::new(
                member.identity(),
                member.valid_from(),
                Some(member.valid_to()),
                record.payload,
            )?;
            if !publication.try_include(&replacement, &primary)? {
                break;
            }
            additions.push(replacement);
        }
        if additions.is_empty() {
            return Err(ApiError::PayloadTooLarge(
                "A survivor cannot fit one archive publication".into(),
            ));
        }
        Ok((additions, survivor_count))
    }
}

impl SegmentRewriteSelection {
    /// Observe every selected version through the privileged storage capability.
    /// Group shared segments before reading their indexes, and charge each
    /// physical selected frame and its bytes to the same batch.
    pub async fn admit_observed_archive_copies(
        &self,
        operator: &impl HistoryArchiveStorage,
        readers: &HistoryArchiveReaders,
        fence: ApplicationFence,
        expected: &ArchiveRewriteFingerprint,
        index_budget: &mut ByteBudget,
    ) -> Result<ObservedArchiveRewrite, ApiError> {
        let inventory = operator
            .history_archive_rewrite_inventory(&self.targets, fence)
            .await?;
        self.admit_reviewed_inventory(inventory, readers, fence, expected, index_budget, None)
            .await
    }

    pub(crate) async fn admit_reviewed_inventory(
        &self,
        inventory: HistoryArchiveRewriteInventory,
        readers: &HistoryArchiveReaders,
        fence: ApplicationFence,
        expected: &ArchiveRewriteFingerprint,
        index_budget: &mut ByteBudget,
        authority: Option<&DeletionControlState>,
    ) -> Result<ObservedArchiveRewrite, ApiError> {
        inventory.fingerprint().require_match(expected)?;
        let mut catalogs = BTreeMap::new();
        let mut physical =
            BTreeMap::<ArtifactIdentity, (ArtifactReference, Vec<StorageRecordIdentity>)>::new();
        let mut admission = self.start_admission();
        for observation in inventory.into_settled_observations(&self.targets, fence)? {
            let target = observation.target();
            let resource = target.resource();
            if catalogs
                .insert(resource, observation.catalog_generation())
                .is_some_and(|previous| previous != observation.catalog_generation())
            {
                return Err(ApiError::Conflict(
                    "Archive catalog changed during rewrite planning".into(),
                ));
            }
            let locations = observation.locations();
            if locations.is_empty() {
                // This exact version has no published or recorded archive copy in
                // its snapshot. Keep it in the batch's surviving-dependency checks.
                admission.unseen.remove(&target.version());
            }
            for location in locations {
                let (reference, targets) = physical
                    .entry(location.identity().clone())
                    .or_insert_with(|| (location.clone(), Vec::new()));
                if reference != location {
                    return Err(ApiError::Conflict(
                        "Archive copy observations disagree on the immutable manifest".into(),
                    ));
                }
                targets.push(target);
            }
        }
        let mut locations = Vec::with_capacity(physical.len());
        let completed = authority
            .map(DeletionControlState::completed_archive_removals)
            .unwrap_or_default();
        let mut prior_removals = Vec::new();
        for (location, targets) in physical.into_values() {
            if let Some(previous) = completed.get(&location) {
                let verified = verify_removed_source(readers, previous, &targets).await?;
                // The inventory bounds all copies (including tombstones). Only
                // extant frames require index and payload byte admission.
                for target in targets {
                    admission.unseen.remove(&target.version());
                }
                prior_removals.push(verified);
                continue;
            }
            let store = readers.for_reference(&location);
            let source = RetainedHistorySegment::open(store.as_ref(), &location, index_budget)
                .await
                .map_err(artifact_error)?;
            admission = admission
                .include(&source, targets)
                .map_err(artifact_error)?;
            locations.push(location);
        }
        Ok(ObservedArchiveRewrite {
            fence,
            catalogs,
            locations,
            prior_removals,
            admitted: admission.finish().map_err(artifact_error)?,
        })
    }
}

#[cfg(unix)]
async fn verify_removed_source(
    readers: &HistoryArchiveReaders,
    previous: &hubuum_storage_core::CompletedArchiveRemoval<'_>,
    targets: &[StorageRecordIdentity],
) -> Result<VerifiedPriorArchiveRemoval, ApiError> {
    let issuer = readers
        .filesystem_for_reference(previous.location())
        .ok_or_else(|| {
            ApiError::Conflict(
                "Select the original filesystem to verify the removed archive source".into(),
            )
        })?;
    let receipt = issuer.verify_retained_retirement(previous.location(), previous.owner(), *previous.operation().as_bytes()).await
        .map_err(|_| ApiError::Conflict("Cannot verify physical absence at the original issuer. Recover the earlier archive erasure before reviewing this selection".into()))?;
    Ok(previous.verify(&receipt, targets)?)
}

#[cfg(not(unix))]
async fn verify_removed_source(
    _: &HistoryArchiveReaders,
    _: &hubuum_storage_core::CompletedArchiveRemoval<'_>,
    _: &[StorageRecordIdentity],
) -> Result<VerifiedPriorArchiveRemoval, ApiError> {
    Err(ApiError::Conflict(
        "Verifying a retired filesystem archive requires Unix".into(),
    ))
}
