//! Bounded observations for moving retained collection versions to warm storage.
use super::*;
use crate::{StorageRecordIdentity, artifacts::DestinationId};
use std::collections::BTreeSet;

/// A policy match observed at review time. A storage handoff requires its own
/// current claim, verified copy, reader fences and publication evidence.
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryWarmArchiveSample {
    target: StorageRecordIdentity,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    closed_at: DateTime<Utc>,
    policy: HistoryPolicyReference,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = "uuid"))]
    destination: DestinationId,
    trigger: HistoryExpiryTrigger,
}

impl HistoryWarmArchiveSample {
    pub(crate) fn validate_selection(
        &self,
        selected_at: DateTime<Utc>,
    ) -> Result<(), StorageValidationError> {
        let key = self.policy.key();
        self.trigger.validate()?;
        if self.policy.revision().value() == 0
            || key.family() != StorageIdentityHistoryKind::Collection
            || !HistoryScopeAttribution::new(self.target.resource(), None).matches(key.scope())
            || self.closed_at > selected_at
            || due_without_size(&self.trigger, self.closed_at, selected_at)? != Some(true)
        {
            return Err(invalid("Invalid warm archive policy selection"));
        }
        Ok(())
    }

    pub const fn target(&self) -> StorageRecordIdentity {
        self.target
    }
    pub const fn closed_at(&self) -> DateTime<Utc> {
        self.closed_at
    }
    pub const fn policy(&self) -> &HistoryPolicyReference {
        &self.policy
    }
    pub const fn destination(&self) -> DestinationId {
        self.destination
    }
    pub const fn trigger(&self) -> &HistoryExpiryTrigger {
        &self.trigger
    }
}

#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryWarmArchiveImpact {
    #[serde(
        serialize_with = "super::serialize_count",
        deserialize_with = "super::deserialize_count"
    )]
    #[cfg_attr(feature = "openapi", schema(value_type = String))]
    eligible_observed: u32,
    /// Size-dependent cases that a bounded scan could not decide.
    #[serde(
        serialize_with = "super::serialize_count",
        deserialize_with = "super::deserialize_count"
    )]
    #[cfg_attr(feature = "openapi", schema(value_type = String))]
    accounting_unavailable: u32,
    /// Due records whose policy names a destination unavailable on this server.
    #[serde(
        serialize_with = "super::serialize_count",
        deserialize_with = "super::deserialize_count"
    )]
    #[cfg_attr(feature = "openapi", schema(value_type = String))]
    destination_unavailable: u32,
    samples: Vec<HistoryWarmArchiveSample>,
}

fn due_without_size(
    trigger: &HistoryExpiryTrigger,
    closed_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<Option<bool>, StorageValidationError> {
    let age_due = trigger
        .age()
        .map(|age| age.deadline(HistoryRetentionAnchor::Closed(closed_at)))
        .transpose()?
        .is_some_and(|deadline| deadline <= now);
    Ok(trigger.due(age_due, None))
}

fn retained_closed_at(expiry: &HistoryExpiryDecision) -> Option<DateTime<Utc>> {
    use HistoryExpiryBlocker::{Hold, RetainedDependency, UnknownAttribution};
    let HistoryRetentionAnchor::Closed(at) = expiry.anchor()? else {
        return None;
    };
    match expiry.blocker() {
        None | Some(Hold | UnknownAttribution | RetainedDependency) => None,
        Some(_) => Some(at),
    }
}

/// A current applied policy selected this particular closed version and destination.
/// Only a lifecycle snapshot can issue a selection.
pub struct HistoryWarmArchiveSelection {
    sample: HistoryWarmArchiveSample,
    fence: HistoryReviewFence,
    observed_at: DateTime<Utc>,
    recheck_at: Option<DateTime<Utc>>,
}

impl HistoryWarmArchiveSelection {
    pub const fn sample(&self) -> &HistoryWarmArchiveSample {
        &self.sample
    }
    pub const fn fence(&self) -> HistoryReviewFence {
        self.fence
    }
    pub const fn observed_at(&self) -> DateTime<Utc> {
        self.observed_at
    }
    pub const fn recheck_at(&self) -> Option<DateTime<Utc>> {
        self.recheck_at
    }
}

pub(super) enum WarmArchiveDecision {
    Ineligible,
    AccountingUnavailable,
    DestinationUnavailable,
    Eligible(HistoryWarmArchiveSample),
}

impl WarmArchiveDecision {
    pub(super) fn inspect(
        candidate: &HistoryExpiryCandidate,
        expiry: &HistoryExpiryDecision,
        catalog: &HistoryPolicyCatalog,
        now: DateTime<Utc>,
        configured: Option<DestinationId>,
    ) -> Result<Self, StorageValidationError> {
        let Some(closed_at) = retained_closed_at(expiry) else {
            return Ok(Self::Ineligible);
        };
        let collection = candidate.target().resource();
        if candidate.family() != StorageIdentityHistoryKind::Collection
            || candidate.attributions() != [HistoryScopeAttribution::new(collection, None)]
            || closed_at > now
        {
            return Ok(Self::Ineligible);
        }
        let Some((
            record,
            HistoryWarmArchiveBinding::Archive {
                destination,
                trigger,
            },
        )) = catalog.warm_archive_at(collection, HistoryRetentionAnchor::Closed(closed_at))
        else {
            return Ok(Self::Ineligible);
        };
        Ok(match due_without_size(trigger, closed_at, now)? {
            None => Self::AccountingUnavailable,
            Some(false) => Self::Ineligible,
            Some(true) if expiry.blocker() == Some(HistoryExpiryBlocker::AccountingUnavailable) => {
                Self::AccountingUnavailable
            }
            Some(true) if Some(*destination) != configured => Self::DestinationUnavailable,
            Some(true) => Self::Eligible(HistoryWarmArchiveSample {
                target: candidate.target(),
                closed_at,
                policy: record.into(),
                destination: *destination,
                trigger: trigger.clone(),
            }),
        })
    }
}

impl HistoryLifecycleSnapshot {
    pub fn select_warm_archive(
        &self,
        candidate: &HistoryExpiryCandidate,
        destination: DestinationId,
    ) -> Result<Option<HistoryWarmArchiveSelection>, StorageValidationError> {
        let authority = self.control().authority();
        if authority
            .expiry()
            .archive_excluded_collections()
            .any(|collection| collection == candidate.target().resource())
        {
            return Ok(None);
        }
        let now = self.observed_at();
        let expiry = authority.inspect(candidate, now, &[])?;
        let decision = WarmArchiveDecision::inspect(
            candidate,
            &expiry,
            authority.policies(),
            now,
            Some(destination),
        )?;
        let WarmArchiveDecision::Eligible(sample) = decision else {
            return Ok(None);
        };
        let recheck_at = expiry
            .endpoints()
            .iter()
            .flat_map(|endpoint| [endpoint.deadline(), endpoint.minimum_until()])
            .flatten()
            .chain(
                authority
                    .current_holds()
                    .filter(|hold| hold.covers(candidate, hold.created_at()))
                    .map(HistoryRetentionHold::created_at),
            )
            .filter(|deadline| *deadline > now)
            .min();
        Ok(Some(HistoryWarmArchiveSelection {
            sample,
            fence: self.fence(),
            observed_at: now,
            recheck_at,
        }))
    }
}

impl HistoryWarmArchiveImpact {
    pub const fn eligible_observed(&self) -> u32 {
        self.eligible_observed
    }
    pub const fn accounting_unavailable(&self) -> u32 {
        self.accounting_unavailable
    }
    pub const fn destination_unavailable(&self) -> u32 {
        self.destination_unavailable
    }
    pub fn samples(&self) -> &[HistoryWarmArchiveSample] {
        &self.samples
    }

    pub(super) fn observe(&mut self, decision: WarmArchiveDecision) {
        match decision {
            WarmArchiveDecision::Ineligible => (),
            WarmArchiveDecision::AccountingUnavailable => self.accounting_unavailable += 1,
            WarmArchiveDecision::DestinationUnavailable => self.destination_unavailable += 1,
            WarmArchiveDecision::Eligible(sample) => {
                self.eligible_observed += 1;
                if self.samples.len() < HistoryPreviewImpact::MAX_SAMPLES {
                    self.samples.push(sample);
                }
            }
        }
    }

    pub(super) fn validate_counts(
        &self,
        scanned: u32,
        expiry_eligible: u32,
    ) -> Result<(), StorageValidationError> {
        let accounted = u64::from(self.eligible_observed)
            + u64::from(self.accounting_unavailable)
            + u64::from(self.destination_unavailable);
        if accounted + u64::from(expiry_eligible) > u64::from(scanned)
            || self.samples.len()
                != (self.eligible_observed as usize).min(HistoryPreviewImpact::MAX_SAMPLES)
        {
            return Err(invalid("Invalid warm archive review counts"));
        }
        let mut targets = BTreeSet::new();
        for sample in &self.samples {
            sample.trigger.validate()?;
            let key = sample.policy.key();
            if !targets.insert((sample.target.resource(), sample.target.version()))
                || sample.policy.revision().value() == 0
                || key.family() != StorageIdentityHistoryKind::Collection
                || !HistoryScopeAttribution::new(sample.target.resource(), None)
                    .matches(key.scope())
            {
                return Err(invalid("Invalid target or policy in warm archive review"));
            }
        }
        Ok(())
    }

    pub(super) fn validate_at(
        &self,
        now: DateTime<Utc>,
        proposal: &HistoryPolicyChange,
        expiry: &[HistoryExpiryDecision],
    ) -> Result<(), StorageValidationError> {
        for sample in &self.samples {
            let attribution = HistoryScopeAttribution::new(sample.target.resource(), None);
            if !attribution.matches(proposal.key().scope()) {
                return Err(invalid(
                    "Warm archive sample falls outside the reviewed scope",
                ));
            }
            if sample.policy.key() == proposal.key()
                && sample.policy.revision() > proposal.expected_policy_revision()
                && (!proposal.application().governs_at(now, sample.closed_at)
                    || !matches!(proposal.warm_archive(), Some(HistoryWarmArchiveBinding::Archive { destination, trigger })
                    if *destination == sample.destination && trigger == &sample.trigger))
            {
                return Err(invalid(
                    "Warm archive sample differs from its proposed movement rule",
                ));
            }
            if sample.closed_at > now
                || due_without_size(&sample.trigger, sample.closed_at, now)? != Some(true)
                || expiry
                    .iter()
                    .find(|d| d.target() == sample.target)
                    .is_some_and(|d| {
                        retained_closed_at(d) != Some(sample.closed_at)
                            || d.blocker() == Some(HistoryExpiryBlocker::AccountingUnavailable)
                    })
            {
                return Err(invalid(
                    "Warm archive sample contradicts its closure, trigger or retention",
                ));
            }
        }
        Ok(())
    }
}
