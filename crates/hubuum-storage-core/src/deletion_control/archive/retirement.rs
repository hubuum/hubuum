//! Protected issuer challenge, permission and receipt for one immutable copy.
use super::*;
use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveSegmentRetirement {
    commitment: [u8; 32],
    authorized_revision: i64,
    withdrawal_checkpoint: DeletionCheckpointIdentity,
    #[serde(skip_serializing_if = "Option::is_none")]
    completion: Option<ArchiveSegmentRemovalReceipt>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveSegmentRemovalReceipt {
    revision: i64,
    recorded_at: DateTime<Utc>,
    authorization_checkpoint: DeletionCheckpointIdentity,
    issuer_response: [u8; 32],
}

impl ArchiveSegmentRetirement {
    pub fn commitment(&self) -> &[u8; 32] {
        &self.commitment
    }

    pub(in crate::deletion_control) fn latest_revision(&self) -> i64 {
        self.completion
            .as_ref()
            .map_or(self.authorized_revision, |r| r.revision)
    }

    pub(in crate::deletion_control) fn covers(&self, old: &Self) -> bool {
        self.commitment == old.commitment
            && self.authorized_revision == old.authorized_revision
            && self.withdrawal_checkpoint == old.withdrawal_checkpoint
            && old
                .completion
                .as_ref()
                .is_none_or(|r| self.completion.as_ref() == Some(r))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ArchiveSegmentRetirementBlocker {
    PriorRemovalReadbackRequired,
    SurvivorHandoffRequired,
    CatalogAndReaderCheckRequired,
    PublicationOwnerUnverified,
}

impl From<ArchiveSegmentRetirementBlocker> for StorageError {
    fn from(reason: ArchiveSegmentRetirementBlocker) -> Self {
        StorageError::conflict(match reason {
            ArchiveSegmentRetirementBlocker::PriorRemovalReadbackRequired => {
                "Verify the original issuer's completed removal for this archive source"
            }
            ArchiveSegmentRetirementBlocker::SurvivorHandoffRequired => {
                "The selected segment needs a verified survivor handoff before physical retirement"
            }
            ArchiveSegmentRetirementBlocker::CatalogAndReaderCheckRequired => {
                "The original catalog references and readers must be checked before retiring the published source"
            }
            ArchiveSegmentRetirementBlocker::PublicationOwnerUnverified => {
                "The segment has no authenticated publication owner"
            }
        })
    }
}

impl ArchiveSegmentObligation {
    pub fn whole_segment_owner(&self) -> Result<[u8; 32], ArchiveSegmentRetirementBlocker> {
        if self.prior_removal.is_some() {
            return Err(ArchiveSegmentRetirementBlocker::PriorRemovalReadbackRequired);
        }
        if self.surviving_frames() != 0 {
            return Err(ArchiveSegmentRetirementBlocker::SurvivorHandoffRequired);
        }
        self.creation_intent_digest()
            .ok_or(ArchiveSegmentRetirementBlocker::PublicationOwnerUnverified)
    }
}

impl DeletionIntent {
    pub fn archive_retirement_blocker(
        &self,
        copy: Uuid,
    ) -> Option<ArchiveSegmentRetirementBlocker> {
        let DeletionSubject::ArchiveCatalog { decision } = self.subject() else {
            return None;
        };
        let source = decision.copies().get(&copy)?;
        if self.archive_retirement(copy).is_some() {
            return None;
        }
        if self.survivor_publication(copy).is_some() {
            return Some(if source.creation_intent_digest().is_some() {
                ArchiveSegmentRetirementBlocker::CatalogAndReaderCheckRequired
            } else {
                ArchiveSegmentRetirementBlocker::PublicationOwnerUnverified
            });
        }
        source.whole_segment_owner().err()
    }

    pub fn effective_copy_state(&self, copy: Uuid) -> Option<DeletionCopyState> {
        let recorded = *self.copies().get(&copy)?;
        let independent = matches!(self.subject(), DeletionSubject::ArchiveCatalog { decision } if decision.declared_copies().contains(copy));
        if recorded == DeletionCopyState::Pending
            && (independent || self.archive_retirement_blocker(copy).is_some())
        {
            Some(DeletionCopyState::Blocked)
        } else {
            Some(recorded)
        }
    }
}

pub(in crate::deletion_control) fn validate_archive_retirements(
    value: &IntentInput,
) -> Result<(), StorageValidationError> {
    let DeletionSubject::ArchiveCatalog { decision } = &value.subject else {
        return if value.archive_retirements.is_empty() {
            Ok(())
        } else {
            Err(invalid(
                "Only archive decisions may retain physical segment receipts",
            ))
        };
    };
    for (id, retirement) in &value.archive_retirements {
        let original = value
            .catalog_withdrawal
            .as_ref()
            .ok_or_else(|| invalid("Segment retirement requires a catalog withdrawal"))?;
        let owner_is_bound = decision.copies.get(id).is_some_and(|source| {
            source.creation_intent_digest().is_some()
                && (source.prior_removal.is_some()
                    || source.surviving_frames() == 0
                    || value
                        .survivor_publications
                        .get(id)
                        .is_some_and(|publication| {
                            publication.revision() < retirement.authorized_revision
                        }))
        });
        if !owner_is_bound
            || retirement.commitment == [0; 32]
            || retirement.authorized_revision <= original.revision()
            || retirement.completion.as_ref().is_some_and(|receipt| {
                receipt.revision <= retirement.authorized_revision
                    || retirement.commitment
                        != <[u8; 32]>::from(Sha256::digest(receipt.issuer_response))
            })
        {
            return Err(invalid(
                "Invalid protected archive retirement authority or issuer receipt",
            ));
        }
    }
    if value.copies.iter().any(|(id, state)| {
        (*state == DeletionCopyState::Removed)
            != value
                .archive_retirements
                .get(id)
                .is_some_and(|r| r.completion.is_some())
    }) {
        return Err(invalid(
            "A physically removed archive copy requires its original issuer receipt",
        ));
    }
    Ok(())
}

/// A request for the adapter to check holds, drain and catalog membership in
/// the same transaction that records or revalidates the issuer challenge.
pub struct ArchiveSegmentRetirementRequest {
    withdrawal: ArchiveCatalogWithdrawal,
    copy: Uuid,
    commitment: [u8; 32],
}

/// An adapter holding the inventory and authority locks must finish this step
/// before permitting any filesystem mutation.
pub enum ArchiveSegmentRetirementPlan {
    ReclaimExpiredInputs(BTreeSet<Uuid>),
    Authorize(DeletionControlState),
}

pub enum ArchiveSegmentRetirementOutcome {
    InputsReclaimed(NonZeroUsize),
    Authorized(DeletionControlState),
}

impl ArchiveSegmentRetirementOutcome {
    pub fn after_input_reclamation(count: usize) -> Result<Self, StorageError> {
        NonZeroUsize::new(count).map(Self::InputsReclaimed).ok_or_else(|| {
            StorageError::conflict("A retained source input still protects this segment. Retry after its availability window and outstanding publication end")
        })
    }
}

impl ArchiveSegmentRetirementRequest {
    pub fn new(
        withdrawal: ArchiveCatalogWithdrawal,
        copy: Uuid,
        commitment: [u8; 32],
    ) -> Result<Self, StorageError> {
        withdrawal
            .decision()
            .copies()
            .get(&copy)
            .ok_or_else(|| StorageError::conflict("Unknown physical archive copy"))?
            .whole_segment_owner()?;
        Self::with_bound_owner(withdrawal, copy, commitment)
    }

    /// A prior decision already retired this source. Authorization here is for
    /// confirming its continued absence under the original operation.
    pub fn with_prior_removal(
        withdrawal: ArchiveCatalogWithdrawal,
        copy: Uuid,
        receipt: &crate::artifacts::ArtifactRetirementReceipt,
    ) -> Result<Self, StorageError> {
        let decision = withdrawal.decision();
        let source = decision
            .copies
            .get(&copy)
            .ok_or_else(|| StorageError::conflict("Unknown archive source"))?;
        let completed = source
            .prior_removal
            .ok_or_else(|| StorageError::conflict("Archive source has no prior removal"))?
            .resolve(withdrawal.expected())?;
        let members: Vec<_> = decision
            .targets
            .iter()
            .copied()
            .filter(|t| source.versions.contains(&t.version()))
            .collect();
        completed.verify(receipt, &members)?;
        let challenge = completed.commitment();
        Self::with_bound_owner(withdrawal, copy, challenge)
    }

    /// The original issuer has freshly verified the replacement bound to this decision.
    /// The adapter still checks every old catalog reference and reader before authorization.
    pub fn with_survivors(
        withdrawal: ArchiveCatalogWithdrawal,
        copy: Uuid,
        commitment: [u8; 32],
        receipt: &crate::artifacts::ArtifactPublicationReceipt,
    ) -> Result<Self, StorageError> {
        let handoff = ArchiveSurvivorHandoff::new(withdrawal, copy, receipt)?;
        let withdrawal = handoff.into_withdrawal();
        if withdrawal.decision().copies()[&copy]
            .creation_intent_digest()
            .is_none()
        {
            return Err(ArchiveSegmentRetirementBlocker::PublicationOwnerUnverified.into());
        }
        Self::with_bound_owner(withdrawal, copy, commitment)
    }

    /// All successors have fresh issuer evidence. The storage adapter must
    /// still exclude active catalog references and retained source readers.
    pub fn with_retired_survivors(
        withdrawal: ArchiveCatalogWithdrawal,
        copy: Uuid,
        commitment: [u8; 32],
        tombstones: &[crate::artifacts::ArtifactRetirementReceipt],
        retained: Option<&crate::artifacts::ArtifactPublicationReceipt>,
    ) -> Result<Self, StorageError> {
        let state = withdrawal.expected();
        state
            .retired_archive_survivors(withdrawal.intent, copy)?
            .ok_or_else(|| {
                StorageError::conflict("Missing later physical retirement of protected survivors")
            })?
            .confirm(tombstones, retained)?;
        if withdrawal.decision().copies[&copy]
            .creation_intent_digest
            .is_none()
        {
            return Err(ArchiveSegmentRetirementBlocker::PublicationOwnerUnverified.into());
        }
        Self::with_bound_owner(withdrawal, copy, commitment)
    }

    fn with_bound_owner(
        withdrawal: ArchiveCatalogWithdrawal,
        copy: Uuid,
        commitment: [u8; 32],
    ) -> Result<Self, StorageError> {
        let intent = &withdrawal.expected.intents[&withdrawal.intent];
        if intent.catalog_withdrawal.is_none() || commitment == [0; 32] {
            return Err(StorageError::conflict(
                "A protected withdrawal and issuer challenge are required",
            ));
        }
        if intent
            .archive_retirement(copy)
            .is_some_and(|entry| entry.commitment != commitment)
        {
            return Err(StorageError::conflict(
                "The retirement issuer challenge changed",
            ));
        }
        Ok(Self {
            withdrawal,
            copy,
            commitment,
        })
    }

    pub fn withdrawal(&self) -> &ArchiveCatalogWithdrawal {
        &self.withdrawal
    }

    pub fn plan(
        self,
        inventory: HistoryArchiveRewriteInventory,
    ) -> Result<ArchiveSegmentRetirementPlan, StorageError> {
        let decision = self.withdrawal.decision();
        let copy = &decision.copies()[&self.copy];
        let observed = decision.confirmed_observations(inventory, self.withdrawal.fence())?;
        let selected = || {
            observed
                .iter()
                .filter(|member| copy.versions().contains(&member.target().version()))
        };
        let captures: BTreeSet<_> = selected()
            .flat_map(|member| member.source_capture_ids().iter().copied())
            .collect();
        if !captures.is_empty() {
            return Ok(ArchiveSegmentRetirementPlan::ReclaimExpiredInputs(captures));
        }
        for member in selected() {
            member.require_unused_segment(copy.location())?;
        }
        let id = self.withdrawal.intent;
        let original = self.withdrawal.expected;
        if original.intents[&id]
            .archive_retirements
            .contains_key(&self.copy)
        {
            return Ok(ArchiveSegmentRetirementPlan::Authorize(original));
        }
        let mut next = original
            .successor()
            .map_err(|error| StorageError::conflict(error.to_string()))?;
        let revision = next.revision;
        next.intents
            .get_mut(&id)
            .expect("validated archive intent")
            .archive_retirements
            .insert(
                self.copy,
                ArchiveSegmentRetirement {
                    authorized_revision: revision,
                    commitment: self.commitment,
                    withdrawal_checkpoint: self.withdrawal.checkpoint,
                    completion: None,
                },
            );
        Ok(ArchiveSegmentRetirementPlan::Authorize(next))
    }
}

impl DeletionControlState {
    /// Accept only the response to the original, independently protected issuer
    /// challenge. A replay after restore still requires fresh provider evidence.
    pub fn record_archive_segment_removal(
        &self,
        id: Uuid,
        copy: Uuid,
        response: [u8; 32],
        checkpoint: DeletionCheckpointIdentity,
        now: DateTime<Utc>,
    ) -> Result<DeletionControlChange, StorageError> {
        let auth = self
            .intents
            .get(&id)
            .and_then(|intent| intent.archive_retirement(copy))
            .ok_or_else(|| {
                StorageError::conflict(
                    "The archive segment has no protected retirement authorization",
                )
            })?;
        if auth.commitment != <[u8; 32]>::from(Sha256::digest(response)) {
            return Err(StorageError::conflict(
                "The filesystem returned a different retirement receipt",
            ));
        }
        let mut next = self.clone();
        if auth.completion.is_none() {
            next = self
                .successor()
                .map_err(|error| StorageError::conflict(error.to_string()))?;
            let entry = next.intents.get_mut(&id).expect("validated archive intent");
            entry
                .archive_retirements
                .get_mut(&copy)
                .expect("validated archive copy")
                .completion = Some(ArchiveSegmentRemovalReceipt {
                revision: next.revision,
                recorded_at: now,
                authorization_checkpoint: checkpoint,
                issuer_response: response,
            });
            *entry.copies.get_mut(&copy).expect("validated archive copy") =
                DeletionCopyState::Removed;
        }
        Ok(DeletionControlChange {
            previous: self.clone(),
            next,
        })
    }
}
