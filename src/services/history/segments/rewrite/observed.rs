//! Admit the archive inputs to an exact erasure batch before staging any output.
use super::*;
use crate::errors::ApiError;
use crate::permissions::AppContext;
use crate::services::archive::HistoryArchiveReaders;
use crate::services::artifacts::error as artifact_error;
use crate::storage::storage_handle;
use hubuum_domain::ResourceIdentity;
use hubuum_storage_core::{
    ApplicationFence, HISTORY_ARCHIVE_BATCH_ROWS, HistoryArchiveCatalog,
    HistoryArchiveCatalogGeneration, HistoryArchiveExecutionPermit, HistoryArchiveStorage,
    StorageBackupHistorySection,
};

/// A planning observation. A catalog handoff must recheck these generations and
/// deletion authority before replacing a published source.
pub struct ObservedArchiveRewrite {
    fence: ApplicationFence,
    catalogs: BTreeMap<ResourceIdentity, HistoryArchiveCatalogGeneration>,
    locations: Vec<ArtifactReference>,
    admitted: AdmittedRewriteSources,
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

    /// Switch still-current survivors of a mixed collection segment in one
    /// fenced publication. The adapter retains the displaced reference and
    /// requires the primary rows. Selected members and reader pins stay intact.
    pub async fn handoff_published_survivors(
        &self,
        context: &AppContext,
        permit: &HistoryArchiveExecutionPermit,
        source: &RetainedHistorySegment,
        rewrite: &VerifiedSegmentRewrite,
        budget: &mut ByteBudget,
    ) -> Result<HistoryArchiveCatalog, ApiError> {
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
        // Match current members in physical frame order to share block reads.
        // A displaced member may still exist in the replacement, but must never
        // be reintroduced into this catalog by a retry.
        let mut members = BTreeMap::new();
        for member in catalog.versions().iter().filter(|member| {
            member.location() == &original
                && !selection
                    .targets
                    .versions()
                    .contains_key(&member.identity().version())
        }) {
            let key = output.key_width.key(member.identity().version());
            let position = output.versions.get(&key).ok_or_else(|| {
                ApiError::Conflict("Replacement omits a current catalog member".into())
            })?;
            if member.format_version() != source.format_version()
                || members.insert(*position, member).is_some()
            {
                return Err(ApiError::Conflict(
                    "Catalog member differs from the verified rewrite source".into(),
                ));
            }
            if members.len() > HISTORY_ARCHIVE_BATCH_ROWS {
                return Err(ApiError::PayloadTooLarge(
                    "Archive rewrite exceeds the catalog publication limit".into(),
                ));
            }
        }
        if members.is_empty() {
            return Ok(catalog);
        }
        let mut reader = SegmentBlockReader::new(store.as_ref(), &output.manifest, budget);
        reader.sequential = true;
        let mut additions = Vec::with_capacity(members.len());
        for (position, member) in members {
            let entry = &output.entries[position];
            let bytes = reader
                .range(u64::from(entry.offset), entry.length as usize)
                .await
                .map_err(artifact_error)?;
            let record = output.decode_frame(entry, &bytes).map_err(artifact_error)?;
            additions.push(member.relocate_to_frame(
                &record.archive_frame(),
                output.format_version(),
                location,
            )?);
        }
        Ok(storage
            .publish_history_archive(*expected, additions, permit)
            .await?)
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
        index_budget: &mut ByteBudget,
    ) -> Result<ObservedArchiveRewrite, ApiError> {
        let mut catalogs = BTreeMap::new();
        let mut physical =
            BTreeMap::<ArtifactIdentity, (ArtifactReference, Vec<StorageRecordIdentity>)>::new();
        let mut admission = self.start_admission();
        let inventory = operator
            .history_archive_rewrite_inventory(&self.targets, fence)
            .await?;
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
        for (location, targets) in physical.into_values() {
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
            admitted: admission.finish().map_err(artifact_error)?,
        })
    }
}
