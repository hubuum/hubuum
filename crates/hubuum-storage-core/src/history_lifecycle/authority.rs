use chrono::Duration;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::ops::Bound::{Excluded, Included};
use uuid::Uuid;

use super::*;
use crate::{StorageError, StorageIdentityEvidence, StorageIdentityResourceKind};

/// Bounded immutable hold transitions. Expiry is interpreted from its original
/// deadline; recording expiry never starts a new retention window.
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "HoldInput")]
pub struct HistoryRetentionHold {
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = "uuid"))]
    identity: Uuid,
    family: StorageIdentityHistoryKind,
    scope: HistoryPolicyScope,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    created_at: DateTime<Utc>,
    #[cfg_attr(feature = "openapi", schema(value_type = Option<String>, format = DateTime))]
    expires_at: Option<DateTime<Utc>>,
    #[cfg_attr(feature = "openapi", schema(value_type = Option<String>, format = DateTime))]
    released_at: Option<DateTime<Utc>>,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = "uuid"))]
    principal: PrincipalIdentity,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HoldInput {
    identity: Uuid,
    family: StorageIdentityHistoryKind,
    scope: HistoryPolicyScope,
    created_at: DateTime<Utc>,
    expires_at: Option<DateTime<Utc>>,
    released_at: Option<DateTime<Utc>>,
    principal: PrincipalIdentity,
}
impl HistoryRetentionHold {
    pub fn new(
        identity: Uuid,
        key: HistoryPolicyKey,
        created_at: DateTime<Utc>,
        expires_at: Option<DateTime<Utc>>,
        principal: PrincipalIdentity,
    ) -> Result<Self, StorageValidationError> {
        if identity.get_variant() != uuid::Variant::RFC4122
            || identity.get_version().is_none()
            || expires_at.is_some_and(|at| at <= created_at)
        {
            return Err(invalid("Hold requires an RFC UUID and a future expiry"));
        }
        Ok(Self {
            identity,
            family: key.family(),
            scope: key.scope(),
            created_at,
            expires_at,
            released_at: None,
            principal,
        })
    }
    pub const fn principal(&self) -> PrincipalIdentity {
        self.principal
    }
    pub const fn identity(&self) -> Uuid {
        self.identity
    }
    pub const fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }
    pub const fn expires_at(&self) -> Option<DateTime<Utc>> {
        self.expires_at
    }
    pub const fn released_at(&self) -> Option<DateTime<Utc>> {
        self.released_at
    }
    pub fn key(&self) -> HistoryPolicyKey {
        HistoryPolicyKey {
            family: self.family,
            scope: self.scope,
        }
    }
    pub fn is_active(&self, at: DateTime<Utc>) -> bool {
        at >= self.created_at
            && self.expires_at.is_none_or(|until| at < until)
            && self.released_at.is_none_or(|until| at < until)
    }
    pub fn covers(&self, candidate: &HistoryExpiryCandidate, at: DateTime<Utc>) -> bool {
        self.is_active(at)
            && self.family == candidate.family()
            && (self.scope == HistoryPolicyScope::Deployment
                || candidate
                    .attributions()
                    .iter()
                    .any(|attribution| attribution.matches(self.scope)))
    }
    fn release(&self, at: DateTime<Utc>) -> Result<Self, StorageValidationError> {
        if at < self.created_at {
            return Err(invalid("Hold release cannot precede creation"));
        }
        let mut next = self.clone();
        if next.released_at.is_none() {
            next.released_at = Some(at);
        }
        Ok(next)
    }
}
impl TryFrom<HoldInput> for HistoryRetentionHold {
    type Error = StorageValidationError;
    fn try_from(value: HoldInput) -> Result<Self, Self::Error> {
        let mut hold = Self::new(
            value.identity,
            HistoryPolicyKey::new(value.family, value.scope)?,
            value.created_at,
            value.expires_at,
            value.principal,
        )?;
        if let Some(at) = value.released_at {
            hold = hold.release(at)?;
        }
        Ok(hold)
    }
}

#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "AuthorityInput")]
pub struct HistoryLifecycleAuthority {
    pub(super) revision: HistoryAuthorityRevision,
    policies: HistoryPolicyCatalog,
    holds: Vec<HistoryHoldRevision>,
    #[serde(default, skip_serializing_if = "HistoryExpiryJournal::is_empty")]
    expiry: HistoryExpiryJournal,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) size_transitions: Vec<HistorySizeTransition>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthorityInput {
    revision: HistoryAuthorityRevision,
    policies: HistoryPolicyCatalog,
    holds: Vec<HistoryHoldRevision>,
    #[serde(default)]
    expiry: HistoryExpiryJournal,
    #[serde(default)]
    size_transitions: Vec<HistorySizeTransition>,
}
/// Holds retain their creation/release evidence as an append-only sequence.
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryHoldRevision {
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = "uuid"))]
    operation: Uuid,
    revision: HistoryAuthorityRevision,
    hold: HistoryRetentionHold,
    #[cfg_attr(feature = "openapi", schema(value_type = Option<String>, format = "uuid"))]
    actor: Option<PrincipalIdentity>,
    transition: HistoryHoldTransition,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    recorded_at: DateTime<Utc>,
}
impl HistoryHoldRevision {
    pub const fn operation(&self) -> Uuid {
        self.operation
    }
    pub const fn hold(&self) -> &HistoryRetentionHold {
        &self.hold
    }
    pub const fn actor(&self) -> Option<PrincipalIdentity> {
        self.actor
    }
    pub const fn revision(&self) -> HistoryAuthorityRevision {
        self.revision
    }
    pub const fn transition(&self) -> HistoryHoldTransition {
        self.transition
    }
    pub const fn recorded_at(&self) -> DateTime<Utc> {
        self.recorded_at
    }
}
impl HistoryLifecycleAuthority {
    pub const MAX_HOLD_REVISIONS: usize = 4096;
    pub fn empty() -> Self {
        Self {
            revision: HistoryAuthorityRevision(0),
            policies: HistoryPolicyCatalog::default(),
            holds: Vec::new(),
            expiry: HistoryExpiryJournal::default(),
            size_transitions: Vec::new(),
        }
    }
    /// Exact pristine authority: zero revision, empty policy/review catalog,
    /// no hold transitions and no retained intent/cancellation/removal facts.
    /// Current eligibility or absence of live targets is never an emptiness test.
    pub fn is_pristine(&self) -> bool {
        self == &Self::empty()
    }
    pub const fn revision(&self) -> HistoryAuthorityRevision {
        self.revision
    }
    /// Policy, hold and exclusion decisions fence control reads. First-removal
    /// receipts record progress under an already installed exclusion.
    pub fn read_revision(&self) -> HistoryReadRevision {
        let decisions = self.policies.records().len()
            + self.holds.len()
            + self
                .expiry
                .intents()
                .iter()
                .map(|intent| 1 + usize::from(intent.cancellation().is_some()))
                .sum::<usize>();
        HistoryReadRevision::new(decisions as u64).expect("bounded history read decisions")
    }
    pub const fn policies(&self) -> &HistoryPolicyCatalog {
        &self.policies
    }
    pub const fn expiry(&self) -> &HistoryExpiryJournal {
        &self.expiry
    }
    pub(super) fn admit_expiry(
        &self,
        manifest: HistoryExpiryManifest,
    ) -> Result<Self, StorageValidationError> {
        if self.policies.records().iter().any(|record| {
            record.operation() == manifest.identity()
                || record
                    .review()
                    .is_some_and(|review| review.reference().preview_id() == manifest.identity())
        }) || self
            .holds
            .iter()
            .any(|record| record.operation() == manifest.identity())
            || self
                .size_transitions
                .iter()
                .any(|entry| entry.operation() == manifest.identity())
        {
            return Err(invalid(
                "Expiry intent identity collides with retained operation evidence",
            ));
        }
        if manifest.fence().authority_revision() != self.revision {
            return Err(invalid("Expiry selection authority changed"));
        }
        for member in manifest.members() {
            let candidate = HistoryExpiryCandidate::new(
                member.family(),
                member.target(),
                Some(member.anchor()),
                member.attributions().to_vec(),
                false,
            )?;
            let measurements = member.selection_measurements(self, &manifest)?;
            let decision = self.inspect(&candidate, manifest.selected_at(), &measurements)?;
            let policies = decision
                .endpoints()
                .iter()
                .map(|endpoint| {
                    endpoint
                        .policy()
                        .source()
                        .cloned()
                        .ok_or_else(|| invalid("Expiry endpoint lacks current policy evidence"))
                })
                .collect::<Result<Vec<_>, _>>()?;
            if !decision.eligible() || policies != member.policies() {
                return Err(invalid(
                    "Expiry membership no longer has current policy/hold eligibility",
                ));
            }
        }
        self.with_expiry(self.expiry.admit(manifest)?)
    }
    pub(super) fn cancel_expiry(
        &self,
        identity: Uuid,
        principal: PrincipalIdentity,
        at: DateTime<Utc>,
    ) -> Result<Self, StorageValidationError> {
        let intent = self
            .expiry
            .intent(identity)
            .ok_or_else(|| invalid("Expiry intent was not found"))?;
        self.with_expiry(
            self.expiry
                .retain(intent.request_cancellation(principal, at)?)?,
        )
    }
    pub(super) fn record_expiry_removal(
        &self,
        identity: Uuid,
        deletion: HistoryExpiryExactDeletion,
    ) -> Result<Self, StorageValidationError> {
        let intent = self
            .expiry
            .intent(identity)
            .ok_or_else(|| invalid("Expiry intent was not found"))?;
        self.with_expiry(self.expiry.retain(intent.record_removed(deletion)?)?)
    }
    fn with_expiry(&self, expiry: HistoryExpiryJournal) -> Result<Self, StorageValidationError> {
        if !expiry.covers(&self.expiry) {
            return Err(invalid("Expiry authority would lose retained evidence"));
        }
        Ok(Self {
            revision: HistoryAuthorityRevision::new(
                self.revision.value() + expiry.revision().value() - self.expiry.revision().value(),
            )?,
            policies: self.policies.clone(),
            holds: self.holds.clone(),
            expiry,
            size_transitions: self.size_transitions.clone(),
        })
    }
    pub(super) fn merge_retained(&self, required: &Self) -> Result<Self, StorageValidationError> {
        let mut merged = if self
            .policies
            .records()
            .starts_with(required.policies.records())
            && self.holds.starts_with(&required.holds)
            && self
                .size_transitions
                .starts_with(&required.size_transitions)
        {
            self.clone()
        } else if required
            .policies
            .records()
            .starts_with(self.policies.records())
            && required.holds.starts_with(&self.holds)
            && required
                .size_transitions
                .starts_with(&self.size_transitions)
        {
            required.clone()
        } else {
            return Err(invalid("Recovered history policy/hold lineage conflicts"));
        };
        merged.expiry = self.expiry.merge(&required.expiry)?;
        merged.revision = HistoryAuthorityRevision::new(
            (merged.policies.records().len() + merged.holds.len() + merged.size_transitions.len())
                as u64
                + merged.expiry.revision().value(),
        )?;
        merged.validate()?;
        Ok(merged)
    }
    pub fn hold_revisions(&self) -> &[HistoryHoldRevision] {
        &self.holds
    }
    fn hold_revisions_at(
        &self,
        revision: HistoryAuthorityRevision,
    ) -> impl Iterator<Item = &HistoryHoldRevision> {
        let end = self
            .holds
            .partition_point(|entry| entry.revision <= revision);
        let mut seen = BTreeSet::new();
        self.holds[..end]
            .iter()
            .rev()
            .filter(move |entry| seen.insert(entry.hold.identity()))
    }
    pub(super) fn validate_review_protection(
        &self,
        fence: HistoryAuthorityRevision,
        issued_at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<(), HistoryPolicyReviewConflict> {
        if self
            .hold_revisions_at(fence)
            .any(|entry| entry.hold.is_active(issued_at) && !entry.hold.is_active(now))
        {
            return Err(HistoryPolicyReviewConflict::StalePreview);
        }
        Ok(())
    }
    pub fn current_holds(&self) -> impl Iterator<Item = &HistoryRetentionHold> {
        self.hold_revisions_at(self.revision)
            .map(|entry| &entry.hold)
    }
    pub fn pending_hold_completions(&self) -> usize {
        self.hold_revisions_at(self.revision)
            .filter(|entry| entry.transition == HistoryHoldTransition::Created)
            .count()
    }
    pub fn holds(&self, candidate: &HistoryExpiryCandidate, now: DateTime<Utc>) -> bool {
        self.current_holds().any(|hold| hold.covers(candidate, now))
    }

    /// The physical erasure transaction must pin this authority and the exact row.
    /// Older rows can lack class or collection evidence. Only an active hold on
    /// that particular scope needs the missing identity.
    pub fn check_object_erasure_holds(
        &self,
        evidence: &StorageIdentityEvidence,
        now: DateTime<Utc>,
    ) -> Result<(), StorageError> {
        let captured = |path, kind| {
            evidence.resource_reference(path, kind).ok_or_else(|| {
                StorageError::conflict("Unresolved historical ownership prevents excluding an active object-history retention hold")
            })
        };
        for hold in self
            .current_holds()
            .filter(|hold| hold.family == StorageIdentityHistoryKind::Object && hold.is_active(now))
        {
            let protects = match hold.scope {
                HistoryPolicyScope::Deployment => true,
                HistoryPolicyScope::Collection { identity } => {
                    captured("/collection_id", StorageIdentityResourceKind::Collection)? == identity
                }
                HistoryPolicyScope::Class { identity } => {
                    captured("/class_id", StorageIdentityResourceKind::Class)? == identity
                }
            };
            if protects {
                return Err(StorageError::conflict(
                    "An active history retention hold protects this object version",
                ));
            }
        }
        Ok(())
    }
    pub fn inspect(
        &self,
        candidate: &HistoryExpiryCandidate,
        now: DateTime<Utc>,
        measurements: &[HistorySizePressure],
    ) -> Result<HistoryExpiryDecision, StorageValidationError> {
        candidate.inspect(
            &self.policies,
            now,
            self.holds(candidate, now),
            measurements,
        )
    }
    /// Apply a prospective change directly. Use [`HistoryLifecycleControl::apply`]
    /// to apply a change with its issued review.
    pub fn apply(
        &self,
        change: HistoryPolicyChange,
        principal: PrincipalIdentity,
        at: DateTime<Utc>,
    ) -> Result<Self, StorageValidationError> {
        self.apply_reviewed(change, principal, at, None)
    }
    pub(super) fn apply_reviewed(
        &self,
        change: HistoryPolicyChange,
        principal: PrincipalIdentity,
        at: DateTime<Utc>,
        review: Option<HistoryPolicyReviewEvidence>,
    ) -> Result<Self, StorageValidationError> {
        change.validate_review_presence(review.as_ref())?;
        let mut next = self.clone();
        next.policies = self.policies.append(change, principal, at)?;
        next.revision = self.successor()?;
        if let Some(review) = review {
            next.policies = next.policies.bind_last_review(review)?;
        }
        Ok(next)
    }
    pub fn create_hold(&self, hold: HistoryRetentionHold) -> Result<Self, StorageValidationError> {
        if self
            .holds
            .iter()
            .any(|old| old.hold.identity() == hold.identity())
        {
            // Only an exact retry is a no-op; release cannot be undone by retrying creation.
            if self
                .holds
                .iter()
                .find(|old| old.hold.identity() == hold.identity())
                .is_some_and(|old| old.hold == hold)
            {
                return Ok(self.clone());
            }
            return Err(invalid(
                "Hold identity already has different immutable scope",
            ));
        }
        if hold.released_at().is_some() {
            return Err(invalid("New holds cannot already be released"));
        }
        let at = hold.created_at();
        let actor = hold.principal;
        self.append_hold(hold, Some(actor), at, HistoryHoldTransition::Created)
    }
    pub fn release_hold(
        &self,
        identity: Uuid,
        actor: PrincipalIdentity,
        now: DateTime<Utc>,
    ) -> Result<Self, StorageValidationError> {
        let hold = self
            .holds
            .iter()
            .rev()
            .find(|entry| entry.hold.identity() == identity)
            .ok_or_else(|| invalid("Hold was not found"))?;
        if hold.hold.released_at().is_some() || hold.transition == HistoryHoldTransition::Expired {
            return Ok(self.clone());
        }
        if hold.hold.expires_at().is_some_and(|at| at <= now) {
            return self.settle_expired_hold(identity, now);
        }
        self.append_hold(
            hold.hold.release(now)?,
            Some(actor),
            now,
            HistoryHoldTransition::Released,
        )
    }
    pub fn settle_expired_hold(
        &self,
        identity: Uuid,
        now: DateTime<Utc>,
    ) -> Result<Self, StorageValidationError> {
        let entry = self
            .holds
            .iter()
            .rev()
            .find(|entry| entry.hold.identity() == identity)
            .ok_or_else(|| invalid("Hold was not found"))?;
        if entry.transition == HistoryHoldTransition::Expired || entry.hold.released_at().is_some()
        {
            return Ok(self.clone());
        }
        if !entry.hold.expires_at().is_some_and(|at| at <= now) {
            return Err(invalid("Hold has not expired"));
        }
        self.append_hold(
            entry.hold.clone(),
            None,
            now,
            HistoryHoldTransition::Expired,
        )
    }
    fn append_hold(
        &self,
        hold: HistoryRetentionHold,
        actor: Option<PrincipalIdentity>,
        at: DateTime<Utc>,
        transition: HistoryHoldTransition,
    ) -> Result<Self, StorageValidationError> {
        let pending_after = match transition {
            HistoryHoldTransition::Created => self.pending_hold_completions() + 1,
            HistoryHoldTransition::Released | HistoryHoldTransition::Expired => {
                self.pending_hold_completions().saturating_sub(1)
            }
        };
        if self.holds.len() + 1 + pending_after > Self::MAX_HOLD_REVISIONS {
            return Err(invalid(
                "History hold evidence capacity exhausted; terminal transitions require reserved space",
            ));
        }
        let mut next = self.clone();
        next.revision = self.successor()?;
        next.holds.push(HistoryHoldRevision {
            operation: Uuid::new_v4(),
            revision: next.revision,
            hold,
            actor,
            transition,
            recorded_at: at,
        });
        Ok(next)
    }
    fn successor(&self) -> Result<HistoryAuthorityRevision, StorageValidationError> {
        HistoryAuthorityRevision::new(
            self.revision
                .value()
                .checked_add(1)
                .ok_or_else(|| invalid("History authority revision exhausted"))?,
        )
    }
    pub fn covers(&self, previous: &Self) -> bool {
        self.revision >= previous.revision
            && self
                .policies
                .records()
                .starts_with(previous.policies.records())
            && self.holds.starts_with(&previous.holds)
            && self
                .size_transitions
                .starts_with(&previous.size_transitions)
            && self.expiry.covers(&previous.expiry)
    }
}
impl Default for HistoryLifecycleAuthority {
    fn default() -> Self {
        Self::empty()
    }
}
impl TryFrom<AuthorityInput> for HistoryLifecycleAuthority {
    type Error = StorageValidationError;
    fn try_from(value: AuthorityInput) -> Result<Self, Self::Error> {
        let authority = Self {
            revision: value.revision,
            policies: value.policies,
            holds: value.holds,
            expiry: value.expiry,
            size_transitions: value.size_transitions,
        };
        authority.validate()?;
        Ok(authority)
    }
}

/// Positions among the policy and expiry decisions. Hold and pressure
/// transitions already occupy fixed revisions and are excluded from this count.
struct PolicyPlacement {
    earliest: u64,
    latest: u64,
}

impl HistoryLifecycleAuthority {
    fn policy_or_expiry_slots(&self, revision: u64) -> u64 {
        let holds = self
            .holds
            .partition_point(|entry| entry.revision.value() <= revision);
        let pressures = self
            .size_transitions
            .partition_point(|entry| entry.revision().value() <= revision);
        revision - (holds + pressures) as u64
    }

    fn policy_placements(
        &self,
        operations: &mut BTreeSet<Uuid>,
    ) -> Result<Vec<PolicyPlacement>, StorageValidationError> {
        let capacity = self.policy_or_expiry_slots(self.revision.value());
        let mut placements = Vec::with_capacity(self.policies.records().len());
        let mut next_slot = 1;
        // Most reviews span no hold deadline. Reconstruct the historical
        // hold set only when a release or expiry could fall inside the review.
        let hold_ends: BTreeSet<_> = self
            .holds
            .iter()
            .flat_map(|entry| {
                [entry.hold.expires_at(), entry.hold.released_at()]
                    .into_iter()
                    .flatten()
            })
            .collect();
        // Place each policy as early as its predecessor permits. An issued
        // review fixes both ends of its range to the very next decision.
        for record in self.policies.records() {
            record
                .proposal()
                .validate_review_presence(record.review())?;
            let mut placement = PolicyPlacement {
                earliest: next_slot,
                latest: capacity,
            };
            if let Some(review) = record.review() {
                if !operations.insert(review.reference().preview_id()) {
                    return Err(invalid("Duplicate retained history review identity"));
                }
                let fence = review.fence().authority_revision();
                let slot = self.policy_or_expiry_slots(fence.value()) + 1;
                if fence >= self.revision
                    || slot < next_slot
                    || slot != self.policy_or_expiry_slots(fence.value() + 1)
                {
                    return Err(invalid(
                        "Policy review does not precede an available authority revision",
                    ));
                }
                if hold_ends
                    .range((Excluded(review.issued_at()), Included(record.applied_at())))
                    .next()
                    .is_some()
                {
                    self.validate_review_protection(fence, review.issued_at(), record.applied_at())
                        .map_err(|_| {
                            invalid("Hold protection expired between policy review and application")
                        })?;
                }
                placement = PolicyPlacement {
                    earliest: slot,
                    latest: slot,
                };
            }
            next_slot = placement.earliest + 1;
            placements.push(placement);
        }
        // Each pressure observation has already resolved its exact source in
        // this contiguous catalog. That policy must exist by this revision.
        for transition in &self.size_transitions {
            let ordinal = transition.pressure().policy().revision().value();
            let placement = &mut placements[ordinal as usize - 1];
            placement.latest = placement
                .latest
                .min(self.policy_or_expiry_slots(transition.revision().value()));
        }
        // A later policy's deadline also limits every preceding policy.
        let mut next_slot = capacity + 1;
        for placement in placements.iter_mut().rev() {
            placement.latest = placement.latest.min(next_slot - 1);
            if placement.earliest > placement.latest {
                return Err(invalid(
                    "Retained history decisions leave no revision for their governing policy",
                ));
            }
            next_slot = placement.latest;
        }
        Ok(placements)
    }

    fn validate(&self) -> Result<(), StorageValidationError> {
        if self.holds.len() > Self::MAX_HOLD_REVISIONS
            || self.revision.value()
                != (self.policies.records().len() + self.holds.len() + self.size_transitions.len())
                    as u64
                    + self.expiry.revision().value()
        {
            return Err(invalid("Invalid history authority revision or capacity"));
        }
        let mut operations = self
            .policies
            .records()
            .iter()
            .map(HistoryPolicyRecord::operation)
            .collect::<BTreeSet<_>>();
        let mut last = 0;
        let mut known = std::collections::BTreeMap::<Uuid, &HistoryHoldRevision>::new();
        for entry in &self.holds {
            if !operations.insert(entry.operation)
                || entry.operation.get_variant() != uuid::Variant::RFC4122
                || entry.operation.get_version().is_none()
                || entry.revision.value() <= last
                || entry.revision > self.revision
                || entry.recorded_at < entry.hold.created_at()
            {
                return Err(invalid(
                    "Invalid hold transition revision, identity or clock",
                ));
            }
            let previous = known.insert(entry.hold.identity(), entry);
            let valid = match (previous, entry.transition) {
                (None, HistoryHoldTransition::Created) => {
                    entry.hold.released_at().is_none()
                        && entry.actor == Some(entry.hold.principal())
                        && entry.recorded_at == entry.hold.created_at()
                }
                (Some(previous), HistoryHoldTransition::Released) => {
                    previous.transition == HistoryHoldTransition::Created
                        && entry.actor.is_some()
                        && previous.hold.release(entry.recorded_at)? == entry.hold
                        && previous
                            .hold
                            .expires_at()
                            .is_none_or(|at| at > entry.recorded_at)
                }
                (Some(previous), HistoryHoldTransition::Expired) => {
                    previous.transition == HistoryHoldTransition::Created
                        && entry.actor.is_none()
                        && previous.hold == entry.hold
                        && entry
                            .hold
                            .expires_at()
                            .is_some_and(|at| at <= entry.recorded_at)
                }
                _ => false,
            };
            if !valid {
                return Err(invalid(
                    "Hold transition changed immutable scope or original clocks",
                ));
            }
            last = entry.revision.value();
        }
        if self
            .expiry
            .intents()
            .iter()
            .any(|intent| !operations.insert(intent.identity()))
        {
            return Err(invalid("Duplicate retained history operation identity"));
        }
        self.validate_size_transitions()?;
        let placements = self.policy_placements(&mut operations)?;

        for intent in self.expiry.intents() {
            let manifest = intent.manifest();
            let fence = manifest.fence().authority_revision();
            if fence >= self.revision {
                return Err(invalid("Retained expiry references future authority"));
            }
            let held_scopes: BTreeSet<_> = self
                .hold_revisions_at(fence)
                .map(|entry| &entry.hold)
                .filter(|hold| {
                    hold.family == manifest.key().family() && hold.is_active(manifest.selected_at())
                })
                .map(|hold| hold.scope)
                .collect();
            if !held_scopes.is_empty()
                && manifest
                    .members()
                    .iter()
                    .flat_map(HistoryExpiryMember::attributions)
                    .flat_map(|attribution| attribution.scopes())
                    .any(|scope| held_scopes.contains(&scope))
            {
                return Err(invalid(
                    "Retained expiry was selected under an active history hold",
                ));
            }
            let slots = self.policy_or_expiry_slots(fence.value());
            let prior_expiry_decisions = self
                .expiry
                .intents()
                .iter()
                .filter(|other| other.manifest().fence().authority_revision() < fence)
                .map(HistoryExpiryIntent::decision_count)
                .sum::<usize>();
            let first = placements
                .partition_point(|p| p.latest <= slots)
                .max((slots as usize).saturating_sub(prior_expiry_decisions));
            let last = placements.partition_point(|p| p.earliest <= slots);
            self.policies.validate_selection(manifest, first, last)?;
            manifest.validate_triggers(self)?;
        }
        if self.holds.len() + self.pending_hold_completions() > Self::MAX_HOLD_REVISIONS {
            return Err(invalid(
                "History authority must reserve terminal hold revisions",
            ));
        }
        Ok(())
    }
}

/// Application incarnation invalidates reviews after logical or physical recovery.
/// Deletion authority is separate from ordinary receipt settlement/task activity.
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "FenceInput")]
pub struct HistoryReviewFence {
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = "uuid"))]
    incarnation: Uuid,
    authority_revision: HistoryAuthorityRevision,
    deletion_revision: HistoryDeletionRevision,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FenceInput {
    incarnation: Uuid,
    authority_revision: HistoryAuthorityRevision,
    deletion_revision: HistoryDeletionRevision,
}
impl HistoryReviewFence {
    pub fn new(
        incarnation: Uuid,
        authority_revision: HistoryAuthorityRevision,
        deletion_revision: HistoryDeletionRevision,
    ) -> Result<Self, StorageValidationError> {
        if incarnation.is_nil() {
            return Err(invalid("Review incarnation must not be nil"));
        }
        Ok(Self {
            incarnation,
            authority_revision,
            deletion_revision,
        })
    }
    pub const fn incarnation(self) -> Uuid {
        self.incarnation
    }
    pub const fn deletion_revision(self) -> HistoryDeletionRevision {
        self.deletion_revision
    }
    pub const fn authority_revision(self) -> HistoryAuthorityRevision {
        self.authority_revision
    }
}
impl TryFrom<FenceInput> for HistoryReviewFence {
    type Error = StorageValidationError;
    fn try_from(value: FenceInput) -> Result<Self, Self::Error> {
        Self::new(
            value.incarnation,
            value.authority_revision,
            value.deletion_revision,
        )
    }
}

#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryPreviewCoverage {
    Complete,
    Bounded,
}

#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "CoverageInput")]
pub struct HistoryPreviewImpact {
    coverage: HistoryPreviewCoverage,
    #[serde(serialize_with = "super::serialize_count")]
    #[cfg_attr(feature = "openapi", schema(value_type = String))]
    scanned: u32,
    #[serde(serialize_with = "super::serialize_count")]
    #[cfg_attr(feature = "openapi", schema(value_type = String))]
    eligible_observed: u32,
    samples: Vec<HistoryExpiryDecision>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    warm_archive: Option<HistoryWarmArchiveImpact>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CoverageInput {
    coverage: HistoryPreviewCoverage,
    #[serde(deserialize_with = "super::deserialize_count")]
    scanned: u32,
    #[serde(deserialize_with = "super::deserialize_count")]
    eligible_observed: u32,
    samples: Vec<HistoryExpiryDecision>,
    #[serde(default, deserialize_with = "super::deserialize_present")]
    warm_archive: Option<HistoryWarmArchiveImpact>,
}
impl HistoryPreviewImpact {
    pub const MAX_SCANNED: u32 = 1000;
    pub const MAX_SAMPLES: usize = 16;
    pub fn new(
        coverage: HistoryPreviewCoverage,
        scanned: u32,
        eligible_observed: u32,
        samples: Vec<HistoryExpiryDecision>,
    ) -> Result<Self, StorageValidationError> {
        if scanned > Self::MAX_SCANNED
            || (coverage == HistoryPreviewCoverage::Complete && scanned == Self::MAX_SCANNED)
            || eligible_observed > scanned
            || samples.len() > Self::MAX_SAMPLES
            || samples.len() > scanned as usize
        {
            return Err(invalid("Preview impact exceeds its scan/sample bounds"));
        }
        let mut targets = BTreeSet::new();
        for sample in &samples {
            let target = sample.target();
            if !targets.insert((target.resource(), target.version())) {
                return Err(invalid("Preview samples repeat a history version"));
            }
        }
        let eligible_samples = samples.iter().filter(|sample| sample.eligible()).count();
        if eligible_samples > eligible_observed as usize
            || samples.len() - eligible_samples > (scanned - eligible_observed) as usize
        {
            return Err(invalid(
                "Preview sample contradicts the observed eligibility count",
            ));
        }
        Ok(Self {
            coverage,
            scanned,
            eligible_observed,
            samples,
            warm_archive: None,
        })
    }
    pub(super) fn with_warm_archive(
        mut self,
        warm: Option<HistoryWarmArchiveImpact>,
    ) -> Result<Self, StorageValidationError> {
        if let Some(impact) = &warm {
            impact.validate_counts(self.scanned, self.eligible_observed)?;
        }
        self.warm_archive = warm;
        Ok(self)
    }
    pub const fn warm_archive(&self) -> Option<&HistoryWarmArchiveImpact> {
        self.warm_archive.as_ref()
    }
    pub const fn coverage(&self) -> HistoryPreviewCoverage {
        self.coverage
    }
    pub const fn scanned(&self) -> u32 {
        self.scanned
    }
    pub const fn eligible_observed(&self) -> u32 {
        self.eligible_observed
    }
    pub fn samples(&self) -> &[HistoryExpiryDecision] {
        &self.samples
    }
    fn validate_at(
        &self,
        proposal: &HistoryPolicyChange,
        issued_at: DateTime<Utc>,
    ) -> Result<(), StorageValidationError> {
        proposal.validate_at(issued_at)?;
        if let Some(warm) = &self.warm_archive {
            if proposal.key().family() != StorageIdentityHistoryKind::Collection {
                return Err(invalid(
                    "Only collection history can include a warm archive review",
                ));
            }
            warm.validate_at(issued_at, proposal, &self.samples)?;
        } else if proposal.warm_archive().is_some() {
            return Err(invalid(
                "A warm archive policy preview requires movement coverage",
            ));
        }
        for sample in &self.samples {
            sample.validate_preview(proposal.key().family(), issued_at)?;
        }
        Ok(())
    }
}
impl TryFrom<CoverageInput> for HistoryPreviewImpact {
    type Error = StorageValidationError;
    fn try_from(value: CoverageInput) -> Result<Self, Self::Error> {
        Self::new(
            value.coverage,
            value.scanned,
            value.eligible_observed,
            value.samples,
        )?
        .with_warm_archive(value.warm_archive)
    }
}

#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "ReviewInput")]
pub struct HistoryPolicyReviewReference {
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = "uuid"))]
    preview_id: Uuid,
    proposal_fingerprint: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReviewInput {
    preview_id: Uuid,
    proposal_fingerprint: String,
}
impl TryFrom<ReviewInput> for HistoryPolicyReviewReference {
    type Error = StorageValidationError;
    fn try_from(value: ReviewInput) -> Result<Self, Self::Error> {
        Self::new(value.preview_id, value.proposal_fingerprint)
    }
}
impl HistoryPolicyReviewReference {
    pub fn new(
        preview_id: Uuid,
        proposal_fingerprint: String,
    ) -> Result<Self, StorageValidationError> {
        if preview_id.get_variant() != uuid::Variant::RFC4122
            || preview_id.get_version().is_none()
            || proposal_fingerprint.len() != 71
            || !proposal_fingerprint.starts_with("sha256:")
            || !proposal_fingerprint.as_bytes()[7..]
                .iter()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
        {
            return Err(invalid("Invalid policy review identity or fingerprint"));
        }
        Ok(Self {
            preview_id,
            proposal_fingerprint,
        })
    }
    pub const fn preview_id(&self) -> Uuid {
        self.preview_id
    }
    pub fn proposal_fingerprint(&self) -> &str {
        &self.proposal_fingerprint
    }
}

/// Only a stored issuance record is proof. A caller-supplied digest is insufficient.
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "PreviewInput")]
pub struct HistoryPolicyPreview {
    reference: HistoryPolicyReviewReference,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = "uuid"))]
    principal: PrincipalIdentity,
    proposal: HistoryPolicyChange,
    fence: HistoryReviewFence,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    issued_at: DateTime<Utc>,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    expires_at: DateTime<Utc>,
    impact: HistoryPreviewImpact,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviewInput {
    reference: HistoryPolicyReviewReference,
    principal: PrincipalIdentity,
    proposal: HistoryPolicyChange,
    fence: HistoryReviewFence,
    issued_at: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    impact: HistoryPreviewImpact,
}
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryPolicyReviewConflict {
    StalePreview,
    PreviewExpired,
    PreviewMismatch,
    InaccessiblePreview,
}
impl HistoryPolicyReviewConflict {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StalePreview => "stale_preview",
            Self::PreviewExpired => "preview_expired",
            Self::PreviewMismatch => "preview_mismatch",
            Self::InaccessiblePreview => "preview_not_found",
        }
    }
}
impl HistoryPolicyPreview {
    pub const LIFETIME_SECONDS: i64 = 300;
    pub fn issue(
        principal: PrincipalIdentity,
        proposal: HistoryPolicyChange,
        fence: HistoryReviewFence,
        issued_at: DateTime<Utc>,
        impact: HistoryPreviewImpact,
    ) -> Result<Self, StorageValidationError> {
        impact.validate_at(&proposal, issued_at)?;
        let expires_at = issued_at
            .checked_add_signed(Duration::seconds(Self::LIFETIME_SECONDS))
            .ok_or_else(|| invalid("Preview expiry is outside the supported clock range"))?;
        let fingerprint = fingerprint(&proposal)?;
        Ok(Self {
            reference: HistoryPolicyReviewReference::new(Uuid::new_v4(), fingerprint)?,
            principal,
            proposal,
            fence,
            issued_at,
            expires_at,
            impact,
        })
    }
    pub const fn principal(&self) -> PrincipalIdentity {
        self.principal
    }
    pub const fn reference(&self) -> &HistoryPolicyReviewReference {
        &self.reference
    }
    pub const fn proposal(&self) -> &HistoryPolicyChange {
        &self.proposal
    }
    pub const fn issued_at(&self) -> DateTime<Utc> {
        self.issued_at
    }
    pub const fn expires_at(&self) -> DateTime<Utc> {
        self.expires_at
    }
    pub const fn fence(&self) -> HistoryReviewFence {
        self.fence
    }
    pub const fn impact(&self) -> &HistoryPreviewImpact {
        &self.impact
    }
    pub fn validate_apply(
        &self,
        principal: PrincipalIdentity,
        proposal: &HistoryPolicyChange,
        reference: &HistoryPolicyReviewReference,
        fence: HistoryReviewFence,
        now: DateTime<Utc>,
    ) -> Result<(), HistoryPolicyReviewConflict> {
        if self.principal != principal {
            return Err(HistoryPolicyReviewConflict::InaccessiblePreview);
        }
        if self.reference != *reference || self.proposal != *proposal {
            return Err(HistoryPolicyReviewConflict::PreviewMismatch);
        }
        self.validate_time(now)?;
        if self.fence != fence {
            return Err(HistoryPolicyReviewConflict::StalePreview);
        }
        Ok(())
    }
    pub(super) fn validate_time(
        &self,
        now: DateTime<Utc>,
    ) -> Result<(), HistoryPolicyReviewConflict> {
        if now >= self.expires_at {
            return Err(HistoryPolicyReviewConflict::PreviewExpired);
        }
        if now < self.issued_at {
            return Err(HistoryPolicyReviewConflict::StalePreview);
        }
        Ok(())
    }
}
impl TryFrom<PreviewInput> for HistoryPolicyPreview {
    type Error = StorageValidationError;
    fn try_from(value: PreviewInput) -> Result<Self, Self::Error> {
        let reference = HistoryPolicyReviewReference::new(
            value.reference.preview_id,
            value.reference.proposal_fingerprint,
        )?;
        value.impact.validate_at(&value.proposal, value.issued_at)?;
        if reference.proposal_fingerprint != fingerprint(&value.proposal)?
            || value.expires_at
                != value
                    .issued_at
                    .checked_add_signed(Duration::seconds(Self::LIFETIME_SECONDS))
                    .ok_or_else(|| invalid("Invalid preview expiry"))?
        {
            return Err(invalid(
                "Issued review fingerprint or original expiry is invalid",
            ));
        }
        Ok(Self {
            reference,
            principal: value.principal,
            proposal: value.proposal,
            fence: value.fence,
            issued_at: value.issued_at,
            expires_at: value.expires_at,
            impact: value.impact,
        })
    }
}
pub(super) fn fingerprint(
    proposal: &HistoryPolicyChange,
) -> Result<String, StorageValidationError> {
    let bytes =
        serde_json::to_vec(proposal).map_err(|_| invalid("Cannot encode policy proposal"))?;
    Ok(format!(
        "sha256:{}",
        Sha256::digest(bytes)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    ))
}

/// The proof metadata retained with an applied policy. Samples remain transient;
/// issuance clocks, principal, proposal fingerprint and relevant fence survive recovery.
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryPolicyReviewEvidence {
    reference: HistoryPolicyReviewReference,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = "uuid"))]
    principal: PrincipalIdentity,
    fence: HistoryReviewFence,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    issued_at: DateTime<Utc>,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    expires_at: DateTime<Utc>,
    coverage: HistoryPreviewCoverage,
}
impl HistoryPolicyPreview {
    pub fn evidence(&self) -> HistoryPolicyReviewEvidence {
        HistoryPolicyReviewEvidence {
            reference: self.reference.clone(),
            principal: self.principal,
            fence: self.fence,
            issued_at: self.issued_at,
            expires_at: self.expires_at,
            coverage: self.impact.coverage(),
        }
    }
}
impl HistoryPolicyReviewEvidence {
    pub const fn principal(&self) -> PrincipalIdentity {
        self.principal
    }
    pub const fn fence(&self) -> HistoryReviewFence {
        self.fence
    }
    pub const fn reference(&self) -> &HistoryPolicyReviewReference {
        &self.reference
    }
    pub const fn issued_at(&self) -> DateTime<Utc> {
        self.issued_at
    }
    pub const fn expires_at(&self) -> DateTime<Utc> {
        self.expires_at
    }
    pub(super) fn validate(
        &self,
        proposal: &HistoryPolicyChange,
        principal: PrincipalIdentity,
        applied_at: DateTime<Utc>,
    ) -> Result<(), StorageValidationError> {
        proposal.validate_at(self.issued_at)?;
        if self.principal != principal
            || self.reference.proposal_fingerprint() != fingerprint(proposal)?
            || applied_at < self.issued_at
            || applied_at >= self.expires_at
            || self
                .issued_at
                .checked_add_signed(Duration::seconds(HistoryPolicyPreview::LIFETIME_SECONDS))
                != Some(self.expires_at)
        {
            return Err(invalid(
                "Applied policy review does not bind its proposal, principal or original clocks",
            ));
        }
        Ok(())
    }
}

#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryHoldTransition {
    Created,
    Released,
    Expired,
}
