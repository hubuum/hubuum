//! A warm migration retains its original source assignments and policy clocks across retries.
use chrono::{DateTime, Utc};
use hubuum_domain::PrincipalIdentity;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use uuid::Uuid;

use super::{
    ArchiveInventoryFingerprint, HISTORY_ARCHIVE_BATCH_BYTES, HistoryArchiveCatalogGeneration,
    HistoryArchiveDescriptor, HistoryArchiveMigrationPlan, HistoryArchiveMigrationSelection,
    history_archive_encoded_bytes, history_archive_encoded_size,
};
use crate::artifacts::{ArtifactIdentity, ArtifactReference};
use crate::{
    HistoryExpiryCandidate, HistoryExpiryManifest, HistoryLifecycleSnapshot, HistoryReviewFence,
    HistoryWarmArchiveSample, StorageCapturedIdentity, StorageError, StorageIdentityEvidence,
    StorageIdentitySubject, StorageTask, StorageTaskCheckpoint, StorageTaskKind,
    TaskMetadataDetails,
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Action {
    MigrateWarmHistory,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Member {
    source: HistoryArchiveDescriptor,
    policy: HistoryWarmArchiveSample,
}

/// The registered filesystem committed to this output identity in the original image.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "OutputInput")]
pub struct HistoryWarmMigrationOutput(OutputInput);

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct OutputInput {
    location: ArtifactIdentity,
    image: Uuid,
    publication_commitment: [u8; 32],
}

impl TryFrom<OutputInput> for HistoryWarmMigrationOutput {
    type Error = StorageError;

    fn try_from(raw: OutputInput) -> Result<Self, StorageError> {
        if raw.image.is_nil() || raw.publication_commitment == [0; 32] {
            return Err(StorageError::invalid_input(
                "Warm migration lacks its original publisher commitment",
            ));
        }
        Ok(Self(raw))
    }
}

impl HistoryWarmMigrationOutput {
    pub fn from_registered_store(
        location: ArtifactIdentity,
        image: Uuid,
        publication_commitment: [u8; 32],
    ) -> Result<Self, StorageError> {
        OutputInput {
            location,
            image,
            publication_commitment,
        }
        .try_into()
    }

    pub const fn location(&self) -> &ArtifactIdentity {
        &self.0.location
    }
    pub const fn image(&self) -> Uuid {
        self.0.image
    }
    pub const fn publication_commitment(&self) -> &[u8; 32] {
        &self.0.publication_commitment
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Assignment {
    version: u8,
    action: Action,
    principal: PrincipalIdentity,
    selection: HistoryArchiveMigrationSelection,
    review: ArchiveInventoryFingerprint,
    catalog_generation: HistoryArchiveCatalogGeneration,
    history: HistoryReviewFence,
    selected_at: DateTime<Utc>,
    recheck_at: Option<DateTime<Utc>>,
    members: Vec<Member>,
    output: HistoryWarmMigrationOutput,
}

/// Immutable queue and recovery data for one administrator's reviewed transfer.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "Assignment")]
pub struct HistoryWarmMigrationTask(Assignment);

impl TryFrom<Assignment> for HistoryWarmMigrationTask {
    type Error = StorageError;

    fn try_from(raw: Assignment) -> Result<Self, StorageError> {
        let window = raw.selection.window();
        let interval = window.interval();
        if raw.version != 4
            || raw.output.image() != raw.history.incarnation()
            || raw.output.location().destination() != raw.selection.replacement()
            || raw.catalog_generation.value() == 0
            || raw.members.is_empty()
            || raw.members.len() > HistoryExpiryManifest::MAX_MEMBERS
            || raw.recheck_at.is_some_and(|time| time <= raw.selected_at)
            || raw
                .members
                .windows(2)
                .any(|pair| pair[0].source.valid_to() > pair[1].source.valid_from())
        {
            return Err(StorageError::invalid_input(
                "Invalid warm migration assignment",
            ));
        }
        let mut seen = BTreeSet::new();
        for Member { source, policy } in &raw.members {
            policy
                .validate_selection(raw.selected_at)
                .map_err(|error| StorageError::invalid_input(error.to_string()))?;
            if !seen.insert(source.identity().version())
                || source.identity().resource() != window.resource()
                || source.location().identity().destination() != raw.selection.source()
                || !source.supported_format()
                || source.valid_from() >= interval.end
                || source.valid_to() <= interval.start
                || policy.target() != source.identity()
                || policy.closed_at() != source.valid_to()
                || policy.destination() != raw.selection.replacement()
            {
                return Err(StorageError::invalid_input(
                    "Warm migration member differs from its original assignment",
                ));
            }
        }
        history_archive_encoded_size(&raw, HISTORY_ARCHIVE_BATCH_BYTES)?;
        Ok(Self(raw))
    }
}

impl HistoryWarmMigrationTask {
    pub const PUBLICATION_CHECKPOINT_FORMAT: &'static str = "hubuum.warm_migration_published";

    /// The storage adapter supplies current native dependency observations for every
    /// original catalog member in timeline order, inside the admission transaction.
    pub fn new(
        principal: PrincipalIdentity,
        output: HistoryWarmMigrationOutput,
        plan: &HistoryArchiveMigrationPlan<'_>,
        snapshot: &HistoryLifecycleSnapshot,
        candidates: &[HistoryExpiryCandidate],
    ) -> Result<Self, StorageError> {
        let (policies, recheck_at) = select_policy(plan, snapshot, candidates)?;
        let members = plan
            .sources()
            .members()
            .iter()
            .zip(policies)
            .map(|(&source, policy)| Member {
                source: source.clone(),
                policy,
            })
            .collect();
        Assignment {
            version: 4,
            action: Action::MigrateWarmHistory,
            principal,
            selection: plan.selection(),
            review: plan.fingerprint().clone(),
            catalog_generation: plan.sources().generation(),
            history: snapshot.fence(),
            selected_at: snapshot.observed_at(),
            recheck_at,
            members,
            output,
        }
        .try_into()
    }

    /// Verify the original assignment again under live authority. An already crossed
    /// original deadline cannot be extended by a later observation.
    pub fn check_current<'a>(
        &'a self,
        plan: &HistoryArchiveMigrationPlan<'_>,
        snapshot: &HistoryLifecycleSnapshot,
        candidates: &[HistoryExpiryCandidate],
    ) -> Result<CurrentWarmMigration<'a>, StorageError> {
        let assignment = &self.0;
        let now = snapshot.observed_at();
        if assignment.selection != plan.selection()
            || &assignment.review != plan.fingerprint()
            || assignment.catalog_generation != plan.sources().generation()
            || assignment.history != snapshot.fence()
            || now < assignment.selected_at
            || assignment.recheck_at.is_some_and(|end| now >= end)
            || !plan
                .sources()
                .members()
                .iter()
                .copied()
                .eq(assignment.members.iter().map(|member| &member.source))
        {
            return Err(StorageError::conflict(
                "Warm migration requires its original catalog, authority and time window",
            ));
        }
        let (policies, current_cutoff) = select_policy(plan, snapshot, candidates)?;
        if !policies
            .iter()
            .eq(assignment.members.iter().map(|member| &member.policy))
        {
            return Err(StorageError::conflict(
                "The governing warm migration policy changed",
            ));
        }
        Ok(CurrentWarmMigration {
            assignment: self,
            checked_at: now,
            recheck_at: assignment
                .recheck_at
                .into_iter()
                .chain(current_cutoff)
                .min(),
        })
    }

    pub fn decode(payload: &Value) -> Result<Option<Self>, StorageError> {
        if payload.get("version").and_then(Value::as_u64) != Some(4) {
            return Ok(None);
        }
        Self::deserialize(payload)
            .map(Some)
            .map_err(|_| StorageError::invalid_input("Invalid version 4 warm migration assignment"))
    }

    pub fn from_task(
        task: &StorageTask,
        evidence: &StorageIdentityEvidence,
    ) -> Result<Option<Self>, StorageError> {
        let Some(work) = task
            .request_payload()
            .map(Self::decode)
            .transpose()?
            .flatten()
        else {
            return Ok(None);
        };
        if task.kind() != StorageTaskKind::HistoryExpiry
            || task.scope_snapshot().scoped()
            || evidence.has_unknown_task_restore_source()
            || !matches!(evidence.subject(), Some(StorageIdentitySubject::Task { identity }) if identity.known_identity().is_some())
            || !matches!(
                task.metadata().map(|metadata| metadata.details()),
                Some(TaskMetadataDetails::HistoryExpiry {
                    recovery_batch: None,
                    admission_scope: None
                })
            )
            || task.submitted_by().is_none()
            || !matches!(evidence.references().get("/submitted_by"), Some(StorageCapturedIdentity::Principal {reference}) if reference.known_identity() == Some(work.principal()))
        {
            return Err(StorageError::conflict(
                "Migration task identity, scope or initiating principal changed",
            ));
        }
        if let Some(checkpoint) = task.checkpoint()
            && checkpoint != &work.publication_checkpoint()?
        {
            return Err(StorageError::conflict(
                "Migration checkpoint differs from its assigned destination",
            ));
        }
        Ok(Some(work))
    }

    pub fn publication_checkpoint(&self) -> Result<StorageTaskCheckpoint, StorageError> {
        StorageTaskCheckpoint::try_new(Self::PUBLICATION_CHECKPOINT_FORMAT, 1, serde_json::json!({
            "review": self.review(), "source_generation": self.0.catalog_generation, "location":self.location(),
            "members": self.0.members.len(),
        })).map_err(|error| StorageError::invalid_input(error.to_string()))
    }

    /// Rebuild queue progress from the protected receipt on a new lease. A
    /// copied queue checkpoint alone cannot prove a catalog handoff.
    pub fn resume_checkpoint(
        &self,
        queued: Option<&StorageTaskCheckpoint>,
        published: Option<(HistoryArchiveCatalogGeneration, &ArtifactReference)>,
    ) -> Result<Option<StorageTaskCheckpoint>, StorageError> {
        let checkpoint = match published {
            Some((generation, reference))
                if generation == self.0.catalog_generation.successor()?
                    && reference.identity() == self.location() =>
            {
                Some(self.publication_checkpoint()?)
            }
            None => None,
            _ => {
                return Err(StorageError::conflict(
                    "Migration receipt differs from the reviewed catalog handoff",
                ));
            }
        };
        if queued.is_some() && queued != checkpoint.as_ref() {
            return Err(StorageError::conflict(
                "Migration queue checkpoint has no matching protected receipt",
            ));
        }
        Ok(checkpoint)
    }

    pub const fn selection(&self) -> HistoryArchiveMigrationSelection {
        self.0.selection
    }
    pub const fn review(&self) -> &ArchiveInventoryFingerprint {
        &self.0.review
    }
    pub const fn location(&self) -> &ArtifactIdentity {
        self.0.output.location()
    }
    pub const fn output(&self) -> &HistoryWarmMigrationOutput {
        &self.0.output
    }
    pub const fn principal(&self) -> PrincipalIdentity {
        self.0.principal
    }
    pub const fn history(&self) -> HistoryReviewFence {
        self.0.history
    }
    pub fn sources(&self) -> impl ExactSizeIterator<Item = &HistoryArchiveDescriptor> {
        self.0.members.iter().map(|member| &member.source)
    }
    pub fn copy_commitment(&self) -> Result<[u8; 32], StorageError> {
        let mut digest = Sha256::new();
        digest.update(b"hubuum/warm-migration-assignment/v1\0");
        digest.update(history_archive_encoded_bytes(
            self,
            HISTORY_ARCHIVE_BATCH_BYTES,
        )?);
        Ok(digest.finalize().into())
    }
}

/// Current policy and catalog agreement at the adapter's observation time.
pub struct CurrentWarmMigration<'a> {
    assignment: &'a HistoryWarmMigrationTask,
    checked_at: DateTime<Utc>,
    recheck_at: Option<DateTime<Utc>>,
}
impl CurrentWarmMigration<'_> {
    pub const fn checked_at(&self) -> DateTime<Utc> {
        self.checked_at
    }
    pub const fn recheck_at(&self) -> Option<DateTime<Utc>> {
        self.recheck_at
    }
    pub const fn assignment(&self) -> &HistoryWarmMigrationTask {
        self.assignment
    }
    pub fn permits_at(&self, now: DateTime<Utc>) -> bool {
        self.checked_at <= now && self.recheck_at.is_none_or(|cutoff| now < cutoff)
    }
}

fn select_policy(
    plan: &HistoryArchiveMigrationPlan<'_>,
    snapshot: &HistoryLifecycleSnapshot,
    candidates: &[HistoryExpiryCandidate],
) -> Result<(Vec<HistoryWarmArchiveSample>, Option<DateTime<Utc>>), StorageError> {
    let fence = snapshot.fence();
    let sources = plan.sources().members();
    if fence.incarnation() != plan.fence().incarnation()
        || fence.deletion_revision().value() != plan.fence().revision() as u64
        || sources.is_empty()
        || sources.len() != candidates.len()
    {
        return Err(StorageError::conflict(
            "Warm migration requires a current policy observation for each assigned version",
        ));
    }
    let mut policies = Vec::with_capacity(sources.len());
    let mut earliest = None;
    for (source, candidate) in sources.iter().zip(candidates) {
        let selected = snapshot
            .select_warm_archive(candidate, plan.selection().replacement())
            .map_err(|error| StorageError::invalid_input(error.to_string()))?
            .ok_or_else(|| {
                StorageError::conflict(
                    "Current policy, hold, expiry or dependency prevents migration",
                )
            })?;
        if selected.sample().target() != source.identity()
            || selected.sample().closed_at() != source.valid_to()
        {
            return Err(StorageError::conflict(
                "Warm migration policy observation differs from its original source interval",
            ));
        }
        earliest = earliest.into_iter().chain(selected.recheck_at()).min();
        policies.push(selected.sample().clone());
    }
    Ok((policies, earliest))
}
