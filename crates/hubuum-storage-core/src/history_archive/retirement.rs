//! The erasable source projection written alongside a physical hot-row retirement.
use super::*;
use crate::{HistoryPolicyReference, HistoryWarmArchiveSelection};

/// Independent filesystem verification bound to a particular worker publication.
pub struct HistoryWarmArchiveReadback {
    publication: HistoryArchiveSettledPublication,
    evidence: crate::artifacts::ArtifactPublicationReceipt,
    response: [u8; 32],
}

impl HistoryWarmArchiveReadback {
    pub fn verify(
        publication: HistoryArchiveSettledPublication,
        evidence: crate::artifacts::ArtifactPublicationReceipt,
    ) -> Result<Self, StorageError> {
        publication.source_after_readback(&evidence)?;
        if publication.manifest().movement_task().is_none() {
            return Err(StorageError::conflict(
                "Retirement requires a worker archive assignment",
            ));
        }
        let response = publication.manifest().publication_response(&evidence)?;
        Ok(Self {
            publication,
            evidence,
            response,
        })
    }

    pub const fn publication(&self) -> &HistoryArchiveSettledPublication {
        &self.publication
    }

    pub const fn provider_response(&self) -> &[u8; 32] {
        &self.response
    }

    pub fn review_source(
        &self,
        row: &HistoryArchiveRow,
        catalog: &HistoryArchiveCatalog,
        snapshot: &crate::HistoryLifecycleSnapshot,
        candidate: &crate::HistoryExpiryCandidate,
    ) -> Result<HistoryArchiveRetiredSource, StorageError> {
        let selection = snapshot
            .select_warm_archive(
                candidate,
                self.publication.manifest().location().destination(),
            )
            .map_err(|error| StorageError::invalid_input(error.to_string()))?
            .ok_or_else(|| {
                StorageError::conflict("Current policy or dependencies prevent archive retirement")
            })?;
        HistoryArchiveRetiredSource::from_publication(
            row,
            &self.publication,
            &self.evidence,
            catalog,
            &selection,
        )
    }
}

/// Protected read state for an archived collection. Persist separately from the
/// handoff audit and remove with the archived version during erasure.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryArchiveRetiredSource {
    publication: Uuid,
    image: Uuid,
    policy: HistoryPolicyReference,
    catalog_generation: HistoryArchiveCatalogGeneration,
    selected_at: DateTime<Utc>,
    recheck_at: Option<DateTime<Utc>>,
    primary: VerifiedPrimary,
}

impl HistoryArchiveRetiredSource {
    /// Called with the locked hot row before its removal. The caller must commit
    /// this projection and the removal together under its lifecycle/reader fences.
    pub fn from_primary(
        row: &HistoryArchiveRow,
        handoff: &HistoryArchiveHandoffRecord,
        evidence: &crate::artifacts::ArtifactPublicationReceipt,
        catalog: &HistoryArchiveCatalog,
        selection: &HistoryWarmArchiveSelection,
    ) -> Result<Self, StorageError> {
        Self::from_publication(row, handoff.publication(), evidence, catalog, selection)
    }

    /// Recheck the retained bytes and the current source under a fresh selection.
    pub fn from_publication(
        row: &HistoryArchiveRow,
        handoff: &HistoryArchiveSettledPublication,
        evidence: &crate::artifacts::ArtifactPublicationReceipt,
        catalog: &HistoryArchiveCatalog,
        selection: &HistoryWarmArchiveSelection,
    ) -> Result<Self, StorageError> {
        let manifest = handoff.manifest();
        let facts = HistoryArchiveAuthorization::new(
            row.collection().id(),
            row.identity(),
            row.collection().name(),
        )?;
        manifest.verify_source(row, &facts)?;
        let descriptor = handoff
            .source_after_readback(evidence)?
            .retained_descriptor(catalog)?;
        let primary =
            VerifiedPrimary::from_observation(row, descriptor, &facts).ok_or_else(|| {
                StorageError::conflict("Archive retirement source differs from its catalog")
            })?;
        let policy = selection.sample();
        let recheck_at = match manifest.movement_task() {
            Some((_, _, assignment)) => {
                let worker_cutoff = manifest.movement_resume_cutoff();
                if selection.observed_at() < handoff.settled_at()
                    || selection.observed_at() >= worker_cutoff
                {
                    return Err(StorageError::conflict(
                        "Archive retirement requires a review after settlement and before the original cutoff",
                    ));
                }
                let policy_cutoff = assignment.retirement_cutoff(selection)?;
                Some(policy_cutoff.map_or(worker_cutoff, |policy| policy.min(worker_cutoff)))
            }
            None => selection.recheck_at(),
        };
        if selection.fence() != manifest.original_history()
            || policy.target() != row.identity()
            || Some(policy.closed_at()) != row.valid_to()
            || policy.destination() != manifest.location().destination()
        {
            return Err(StorageError::conflict(
                "Archive retirement differs from the selected policy, source, destination or fence",
            ));
        }
        Ok(Self {
            publication: manifest.publication_id(),
            image: selection.fence().incarnation(),
            policy: policy.policy().clone(),
            catalog_generation: catalog.generation(),
            selected_at: selection.observed_at(),
            recheck_at,
            primary,
        })
    }

    pub fn window_contains(&self, now: DateTime<Utc>) -> bool {
        self.selected_at <= now && self.recheck_at.is_none_or(|cutoff| now < cutoff)
    }

    pub fn authorization(&self) -> &HistoryArchiveAuthorization {
        &self.primary.authorization
    }

    /// Resolve only the publication that actually took custody of the original
    /// source. An arbitrary catalog member cannot supply authorization facts.
    pub fn observe(
        &self,
        receipt: &HistoryArchiveSourceReceipt,
        catalog: &HistoryArchiveCatalog,
        selection: &HistoryArchiveSelection,
        permit: &StorageExecutionPermit,
    ) -> Result<HistoryArchiveRetiredPrimary, StorageError> {
        let descriptor = receipt.retained_descriptor(catalog)?;
        let facts_digest: [u8; 32] =
            Sha256::digest(history_archive_encoded_bytes(self.authorization(), 4096)?).into();
        let image = permit.fence().incarnation();
        if !receipt.covers_image(self.image, image)
            || self.publication != receipt.publication
            || selection.family() != StorageBackupHistorySection::CollectionHistory
            || !self.primary.matches(descriptor, selection)
            || facts_digest != receipt.authorization_digest
        {
            return Err(StorageError::conflict(
                "Retired history differs from its verified publication",
            ));
        }
        Ok(HistoryArchiveRetiredPrimary {
            primary: self.primary.clone(),
            location: descriptor.location().clone(),
            generation: catalog.generation(),
            image,
        })
    }
}

/// The protected successor of one original hot-row handoff. A verified migration
/// can change its current location without changing the original authorization.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryArchiveMigratedCustody {
    publication: Uuid,
    identity: StorageRecordIdentity,
    original: ArtifactReference,
    location: ArtifactReference,
    generation: HistoryArchiveCatalogGeneration,
    run: TaskIdentity,
}

/// Read-side projection of immutable handoff evidence. A registered runtime
/// needs neither the original producer's execution binding nor its isolation domain.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryArchiveSourceReceipt {
    #[serde(default)]
    pub(super) original_image: Option<Uuid>,
    #[serde(skip)]
    pub(super) read_image: Option<Uuid>,
    pub(super) publication: Uuid,
    pub(super) identity: StorageRecordIdentity,
    pub(super) valid_from: DateTime<Utc>,
    pub(super) valid_to: DateTime<Utc>,
    pub(super) generation: HistoryArchiveCatalogGeneration,
    pub(super) location: ArtifactReference,
    pub(super) authorization_digest: [u8; 32],
    #[serde(default)]
    pub(super) migration: Option<HistoryArchiveMigratedCustody>,
}

impl HistoryArchiveSourceReceipt {
    /// Bind a new reader after control recovery on the same application data.
    /// Complete adapters load both dataset identities in the protected snapshot
    /// containing the removal and original handoff. Logical replacement rotates
    /// the active dataset even when it restores identical collection identities.
    pub fn bind_dataset(
        mut self,
        retired_dataset: Uuid,
        active_dataset: Uuid,
        permit: &StorageExecutionPermit,
    ) -> Result<Self, StorageError> {
        if retired_dataset.is_nil() || retired_dataset != active_dataset {
            return Err(StorageError::conflict(
                "Retired history belongs to a different application dataset",
            ));
        }
        self.read_image = Some(permit.fence().incarnation());
        Ok(self)
    }

    fn covers_image(&self, retired: Uuid, active: Uuid) -> bool {
        match self.original_image {
            Some(original) => original == retired && self.read_image.unwrap_or(original) == active,
            None => retired == active,
        }
    }

    pub fn with_migrated_custody(mut self, custody: Option<HistoryArchiveMigratedCustody>) -> Self {
        self.migration = custody;
        self
    }

    /// The caller already holds the old catalog and validated the complete update.
    pub fn transfer(
        &self,
        before: &HistoryArchiveCatalog,
        replacement: &HistoryArchiveDescriptor,
        published: &HistoryWarmMigrationPublication,
    ) -> Result<HistoryArchiveMigratedCustody, StorageError> {
        let previous = self.retained_descriptor(before)?;
        if !previous.same_relocated_version(replacement)
            || previous.location().identity().destination()
                != published.attempt().assignment().selection().source()
            || published.reference() != replacement.location()
            || self.identity != replacement.identity()
        {
            return Err(StorageError::conflict(
                "Migration cannot take custody of this original handoff",
            ));
        }
        Ok(HistoryArchiveMigratedCustody {
            publication: self.publication,
            identity: self.identity,
            original: self.location.clone(),
            location: replacement.location().clone(),
            generation: before.generation().successor()?,
            run: published.attempt().run(),
        })
    }

    fn retained_descriptor<'a>(
        &self,
        catalog: &'a HistoryArchiveCatalog,
    ) -> Result<&'a HistoryArchiveDescriptor, StorageError> {
        let (location, generation) = match &self.migration {
            None => (&self.location, self.generation),
            Some(custody)
                if custody.publication == self.publication
                    && custody.identity == self.identity
                    && custody.original == self.location
                    && custody.generation.value() > self.generation.value() =>
            {
                (&custody.location, custody.generation)
            }
            Some(_) => {
                return Err(StorageError::conflict(
                    "Migrated custody differs from the original handoff",
                ));
            }
        };
        let (member, overlaps) =
            catalog.member_in_interval(self.identity, self.valid_from, Some(self.valid_to));
        member
            .filter(|member| {
                self.generation.value() > 0
                    && catalog.generation().value() >= generation.value()
                    && catalog.resource() == self.identity.resource()
                    && !overlaps
                    && member.valid_from() == self.valid_from
                    && member.valid_to() == self.valid_to
                    && member.supported_format()
                    && member.dependencies().is_empty()
                    && member.location() == location
            })
            .ok_or_else(|| StorageError::conflict("Verified archive handoff is no longer readable"))
    }
}

/// Bounded evidence produced after checking protected source and handoff state.
pub struct HistoryArchiveRetiredPrimary {
    pub(super) primary: VerifiedPrimary,
    pub(super) location: ArtifactReference,
    pub(super) generation: HistoryArchiveCatalogGeneration,
    pub(super) image: Uuid,
}

impl HistoryArchiveRetiredPrimary {
    pub fn authorization(&self) -> &HistoryArchiveAuthorization {
        &self.primary.authorization
    }
}
