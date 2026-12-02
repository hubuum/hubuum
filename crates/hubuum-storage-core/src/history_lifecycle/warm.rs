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

    pub(super) fn observe(
        &mut self,
        candidate: &HistoryExpiryCandidate,
        expiry: &HistoryExpiryDecision,
        catalog: &HistoryPolicyCatalog,
        now: DateTime<Utc>,
        configured: Option<DestinationId>,
    ) -> Result<(), StorageValidationError> {
        let Some(closed_at) = retained_closed_at(expiry) else {
            return Ok(());
        };
        let collection = candidate.target().resource();
        if candidate.family() != StorageIdentityHistoryKind::Collection
            || candidate.attributions() != [HistoryScopeAttribution::new(collection, None)]
            || closed_at > now
        {
            return Ok(());
        }
        let Some((
            record,
            HistoryWarmArchiveBinding::Archive {
                destination,
                trigger,
            },
        )) = catalog.warm_archive_at(collection, HistoryRetentionAnchor::Closed(closed_at))
        else {
            return Ok(());
        };
        match due_without_size(trigger, closed_at, now)? {
            None => self.accounting_unavailable += 1,
            Some(false) => (),
            Some(true) if expiry.blocker() == Some(HistoryExpiryBlocker::AccountingUnavailable) => {
                self.accounting_unavailable += 1;
            }
            Some(true) if Some(*destination) != configured => self.destination_unavailable += 1,
            Some(true) => {
                self.eligible_observed += 1;
                if self.samples.len() < HistoryPreviewImpact::MAX_SAMPLES {
                    self.samples.push(HistoryWarmArchiveSample {
                        target: candidate.target(),
                        closed_at,
                        policy: record.into(),
                        destination: *destination,
                        trigger: trigger.clone(),
                    });
                }
            }
        }
        Ok(())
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
