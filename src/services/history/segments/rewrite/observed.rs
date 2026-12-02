//! Admit the archive inputs to an exact erasure batch before staging any output.
use super::*;
use crate::errors::ApiError;
use crate::services::archive::HistoryArchiveReaders;
use crate::services::artifacts::error as artifact_error;
use hubuum_domain::ResourceIdentity;
use hubuum_storage_core::{
    ApplicationFence, HistoryArchiveCatalogGeneration, HistoryArchiveStorage,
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
