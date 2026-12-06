//! Original restore ancestry extracted from the frames named by the reviewed catalog.
use chrono::{DateTime, Utc};
use hubuum_domain::{PrincipalId, PrincipalIdentity};
use serde::Deserialize;

use super::{
    ArchiveInventoryFingerprint, HistoryArchiveFrame, HistoryArchiveMigrationPlan,
    HistoryArchiveMigrationSelection, HistoryWarmMigrationOutput,
};
use crate::{
    HistoryExpiryCandidate, HistoryRetentionAnchor, StorageError, StorageIdentityEvidence,
    StorageIdentityHistoryKind, StorageIdentitySubject,
};

/// Non-wire source evidence bounded by the catalog window. Dependencies and deletion
/// visibility still require the adapter's live inspection of these original identities.
pub struct HistoryWarmMigrationSources {
    selection: HistoryArchiveMigrationSelection,
    review: ArchiveInventoryFingerprint,
    commitment: [u8; 32],
    members: Vec<(StorageIdentityEvidence, DateTime<Utc>)>,
}

impl HistoryWarmMigrationSources {
    pub fn from_frames<'a>(
        plan: &HistoryArchiveMigrationPlan<'_>,
        frames: impl IntoIterator<Item = HistoryArchiveFrame<'a>>,
    ) -> Result<Self, StorageError> {
        let sources = plan.sources().members();
        if sources.is_empty() {
            return Err(StorageError::conflict(
                "No versions remain assigned to the migration source",
            ));
        }
        let mut frames = frames.into_iter();
        let mut members = Vec::with_capacity(sources.len());
        for source in sources {
            let frame = frames
                .next()
                .ok_or_else(|| StorageError::conflict("Migration is missing an assigned frame"))?;
            if !source.matches_frame(&frame)? {
                return Err(StorageError::conflict(
                    "Migration frame differs from its original catalog assignment",
                ));
            }
            let evidence = StorageIdentityEvidence::deserialize(&frame.payload["logical_identity"])
                .map_err(|_| {
                    StorageError::conflict("Migration frame lacks valid original identity evidence")
                })?;
            if evidence.has_unknown_restore_source()
                || evidence
                    .subject()
                    .and_then(StorageIdentitySubject::record_identity)
                    != Some(source.identity())
            {
                return Err(StorageError::conflict(
                    "Migration frame has unresolved original or restored identity",
                ));
            }
            members.push((evidence, source.valid_to()));
        }
        if frames.next().is_some() {
            return Err(StorageError::conflict(
                "Migration contains an unassigned frame",
            ));
        }
        Ok(Self {
            selection: plan.selection(),
            review: plan.fingerprint().clone(),
            commitment: plan.copy_commitment(),
            members,
        })
    }

    pub const fn selection(&self) -> HistoryArchiveMigrationSelection {
        self.selection
    }
    pub const fn review(&self) -> &ArchiveInventoryFingerprint {
        &self.review
    }
    pub fn identities(&self) -> impl ExactSizeIterator<Item = &StorageIdentityEvidence> {
        self.members.iter().map(|(evidence, _)| evidence)
    }

    /// Apply native visibility and dependency observations in original timeline order.
    pub fn current_candidates(
        &self,
        plan: &HistoryArchiveMigrationPlan<'_>,
        mut inspect: impl FnMut(&StorageIdentityEvidence) -> Result<(bool, bool), StorageError>,
    ) -> Result<Vec<HistoryExpiryCandidate>, StorageError> {
        if self.commitment != plan.copy_commitment() {
            return Err(StorageError::conflict(
                "Migration sources changed during admission",
            ));
        }
        self.members
            .iter()
            .map(|(evidence, closed)| {
                let (visible, has_dependency) = inspect(evidence)?;
                if !visible {
                    return Err(StorageError::conflict("A migration source was withdrawn"));
                }
                HistoryExpiryCandidate::from_evidence(
                    StorageIdentityHistoryKind::Collection,
                    evidence,
                    Some(HistoryRetentionAnchor::Closed(*closed)),
                    has_dependency,
                )
                .map_err(|error| StorageError::invalid_input(error.to_string()))?
                .ok_or_else(|| {
                    StorageError::conflict("The original migration scope is unavailable")
                })
            })
            .collect()
    }
}

/// A manual migration keeps the original human principal even if an integer ID is reused.
pub struct HistoryWarmMigrationSubmission {
    submitter: PrincipalId,
    principal: PrincipalIdentity,
    sources: HistoryWarmMigrationSources,
    output: HistoryWarmMigrationOutput,
}
impl HistoryWarmMigrationSubmission {
    pub fn new(
        submitter: PrincipalId,
        principal: PrincipalIdentity,
        sources: HistoryWarmMigrationSources,
        output: HistoryWarmMigrationOutput,
    ) -> Result<Self, StorageError> {
        if output.location().destination() != sources.selection().replacement() {
            return Err(StorageError::conflict(
                "Warm migration publisher differs from the reviewed destination",
            ));
        }
        Ok(Self {
            submitter,
            principal,
            sources,
            output,
        })
    }
    pub const fn output(&self) -> &HistoryWarmMigrationOutput {
        &self.output
    }
    pub const fn submitter(&self) -> PrincipalId {
        self.submitter
    }
    pub const fn principal(&self) -> PrincipalIdentity {
        self.principal
    }
    pub const fn sources(&self) -> &HistoryWarmMigrationSources {
        &self.sources
    }
    pub fn validate_principal(
        &self,
        evidence: &StorageIdentityEvidence,
    ) -> Result<(), StorageError> {
        if matches!(evidence.subject(), Some(StorageIdentitySubject::Principal { identity }) if identity.known_identity() == Some(self.principal))
        {
            Ok(())
        } else {
            Err(StorageError::conflict(
                "Warm migration initiating principal changed",
            ))
        }
    }
}
