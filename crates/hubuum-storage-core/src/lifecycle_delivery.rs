//! Delivery capacity and gap evidence. A reservation never authorizes transport.
mod acknowledgement;
use crate::{
    StorageError, StorageLifecycleDeliveryLimits, StorageRuntimeSettingsAssignment,
    StorageRuntimeSettingsValue,
};
pub use acknowledgement::*;
use chrono::{DateTime, TimeDelta, Utc};
use hubuum_domain::ResourceIdentity;
use hubuum_events_core::{Action, EntityType, EventEnvelope, EventId};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, PartialEq, Eq, Debug, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LifecycleDeliveryScope {
    System,
    Collection { collection_uuid: ResourceIdentity },
}

impl LifecycleDeliveryScope {
    /// Resolve the original scope from committed audit evidence, never from a
    /// current collection ID or related-collection visibility.
    pub fn from_audit(event: &EventEnvelope) -> Result<Option<Self>, StorageError> {
        if event.entity_type() != EntityType::Lifecycle {
            return Ok(None);
        }
        Self::from_audit_metadata(event.metadata()).map(Some)
    }

    /// Recover the original scope from a retained lifecycle event's metadata.
    /// The caller selects lifecycle events before passing their archived metadata.
    /// Audit-only transitions invalidate reviews just like sink-eligible ones.
    pub fn from_audit_metadata(metadata: &serde_json::Value) -> Result<Self, StorageError> {
        let fact = &metadata["lifecycle"];
        if fact["contract_version"] != 1 || fact["projection"] != "audit" {
            return Err(StorageError::conflict("Invalid lifecycle audit envelope"));
        }
        let scope = &fact["scope"];
        // A tagged unit variant alone does not reject fields from another scope.
        if scope["kind"] == "system" && scope.as_object().is_none_or(|map| map.len() != 1) {
            return Err(StorageError::conflict("Ambiguous lifecycle system scope"));
        }
        Self::deserialize(scope)
            .map_err(|_| StorageError::conflict("Missing or invalid original lifecycle scope"))
    }

    /// Only sink-eligible transitions can reserve capacity or record a gap.
    /// Eligibility alone never authorizes sending the audit document.
    pub fn for_dispatch(event: &EventEnvelope) -> Result<Option<Self>, StorageError> {
        Ok(Self::from_audit(event)?.filter(|_| {
            event.metadata()["lifecycle"]["name"]
                .as_str()
                .and_then(sink_action)
                == Some(event.action())
        }))
    }
}

// The v1 sink catalog is a strict subset of the audit catalog. New audit
// names require an explicit decision before they can affect delivery.
fn sink_action(name: &str) -> Option<Action> {
    match name {
        "lifecycle.policy.created" | "lifecycle.hold.created" => Some(Action::Created),
        "lifecycle.run.requested"
        | "lifecycle.data_request.requested"
        | "lifecycle.erasure.requested" => Some(Action::Queued),
        "lifecycle.run.started" => Some(Action::Started),
        "lifecycle.policy.changed"
        | "lifecycle.hold.released"
        | "lifecycle.hold.expired"
        | "lifecycle.archive.published"
        | "lifecycle.archive.source_retired"
        | "lifecycle.archive.blocked"
        | "lifecycle.data_request.result_expired"
        | "lifecycle.erasure.access_restricted"
        | "lifecycle.erasure.blocked" => Some(Action::Updated),
        "lifecycle.run.completed"
        | "lifecycle.archive.cleanup_completed"
        | "lifecycle.data_request.ready"
        | "lifecycle.erasure.completed" => Some(Action::Succeeded),
        "lifecycle.run.failed"
        | "lifecycle.archive.failed"
        | "lifecycle.archive.integrity_failed"
        | "lifecycle.data_request.failed" => Some(Action::Failed),
        "lifecycle.run.cancelled" | "lifecycle.data_request.cancelled" => Some(Action::Cancelled),
        _ => None,
    }
}

impl StorageRuntimeSettingsAssignment {
    #[must_use]
    pub fn lifecycle_delivery_limits(&self) -> Option<&StorageLifecycleDeliveryLimits> {
        match self.value() {
            Some(StorageRuntimeSettingsValue::Events(policy)) => policy.lifecycle_delivery(),
            _ => None,
        }
    }
}

/// Storage operations use the subscription's stable logical identity.
/// A repeated completion never moves the first purge deadline.
#[derive(Clone, Copy, Debug)]
pub enum LifecycleDeliveryChange {
    Reserve { scope: LifecycleDeliveryScope },
    Retire,
    Complete { event: EventId },
    Acknowledge(LifecycleGapAcknowledgement),
}

/// One fixed-size record for all capacity omissions of a subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LifecycleGap {
    revision: i64,
    omitted: Option<i64>,
    first: DateTime<Utc>,
    last: DateTime<Utc>,
    until: DateTime<Utc>,
}

impl LifecycleGap {
    pub fn try_new(
        revision: i64,
        omitted: Option<i64>,
        first: DateTime<Utc>,
        last: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<Self, StorageError> {
        if revision < 1
            || omitted.is_some_and(|v| !(1..=9_007_199_254_740_991).contains(&v))
            || first > last
            || last >= until
        {
            return Err(StorageError::conflict("Invalid lifecycle gap evidence"));
        }
        Ok(Self {
            revision,
            omitted,
            first,
            last,
            until,
        })
    }

    pub fn revision(self) -> i64 {
        self.revision
    }
    pub fn omitted(self) -> Option<i64> {
        self.omitted
    }
    pub fn first(self) -> DateTime<Utc> {
        self.first
    }
    pub fn last(self) -> DateTime<Utc> {
        self.last
    }
    pub fn until(self) -> DateTime<Utc> {
        self.until
    }
}

/// What the application incarnation establishes about notification history.
/// Neither variant proves that a subscriber received every event.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LifecycleDeliveryContinuity {
    /// No recovery boundary has been identified. Other history loss is possible.
    #[default]
    Unassessed,
    /// The application incarnation changed. Earlier coverage is unknown,
    /// even if the current slot has no visible omissions.
    RecoveryGap,
}

/// The slot survives configuration changes and deletion until both the
/// tombstone and any retained delivery obligations have been purged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LifecycleDeliverySlot {
    scope: LifecycleDeliveryScope,
    gap_seconds: i32,
    retire_at: Option<DateTime<Utc>>,
    gap: Option<LifecycleGap>,
    gap_id: ResourceIdentity,
    source_generation: ResourceIdentity,
    acknowledged: Option<LifecycleGapReview>,
    continuity: LifecycleDeliveryContinuity,
}

impl LifecycleDeliverySlot {
    pub fn try_new(
        scope: LifecycleDeliveryScope,
        gap_seconds: i32,
        retire_at: Option<DateTime<Utc>>,
        gap: Option<LifecycleGap>,
    ) -> Result<Self, StorageError> {
        Self::from_retained(
            scope,
            gap_seconds,
            retire_at,
            gap,
            LifecycleGapHistory::new(
                ResourceIdentity::generate(),
                ResourceIdentity::generate(),
                None,
            ),
        )
    }

    /// Hydrate recorded gap identities without replacing review tokens.
    pub fn from_retained(
        scope: LifecycleDeliveryScope,
        gap_seconds: i32,
        retire_at: Option<DateTime<Utc>>,
        gap: Option<LifecycleGap>,
        history: LifecycleGapHistory,
    ) -> Result<Self, StorageError> {
        if let Some(review) = history.acknowledged
            && gap.is_none_or(|gap| review.revision().get() >= gap.revision)
        {
            return Err(StorageError::conflict(
                "Lifecycle acknowledgement must precede the current revision",
            ));
        }
        if gap_seconds < 1
            || retire_at.is_some_and(|deadline| gap.is_some_and(|g| g.until > deadline))
        {
            return Err(StorageError::conflict("Invalid lifecycle slot visibility"));
        }
        Ok(Self {
            scope,
            gap_seconds,
            retire_at,
            gap,
            gap_id: history.gap_id,
            source_generation: history.source_generation,
            acknowledged: history.acknowledged,
            continuity: LifecycleDeliveryContinuity::Unassessed,
        })
    }

    pub fn reserve(
        existing: Option<Self>,
        scope: LifecycleDeliveryScope,
        policy: Option<&StorageLifecycleDeliveryLimits>,
        retained: u64,
    ) -> Result<Self, StorageError> {
        if let Some(slot) = existing {
            return if slot.scope == scope && slot.retire_at.is_none() {
                Ok(slot)
            } else {
                Err(StorageError::conflict(
                    "Lifecycle subscription is retired or belongs to another scope",
                ))
            };
        }
        let policy = policy
            .ok_or_else(|| StorageError::conflict("Lifecycle delivery limits are unconfigured"))?;
        if policy.remaining_gap_slots(retained) == 0 {
            return Err(StorageError::rate_limited("Lifecycle gap slots are full"));
        }
        Self::try_new(
            scope,
            visibility(*policy.gap_visibility_seconds())?,
            None,
            None,
        )
    }

    /// Attach the assessment from the same snapshot as the slot read.
    /// This projection does not change the persisted gap or its review tokens.
    #[must_use]
    pub fn with_continuity(mut self, continuity: LifecycleDeliveryContinuity) -> Self {
        self.continuity = continuity;
        self
    }

    /// Recovery evidence is independent of gap visibility and acknowledgement.
    pub fn continuity(self) -> LifecycleDeliveryContinuity {
        self.continuity
    }

    pub fn scope(self) -> LifecycleDeliveryScope {
        self.scope
    }
    pub fn gap_seconds(self) -> i32 {
        self.gap_seconds
    }
    pub fn retire_at(self) -> Option<DateTime<Utc>> {
        self.retire_at
    }
    /// Raw persistence state. A retained expired gap records loss of history.
    pub fn gap(self) -> Option<LifecycleGap> {
        self.gap
    }

    /// Expired details cannot establish the absence of earlier omissions.
    pub fn visible_gap(self, now: DateTime<Utc>) -> Option<LifecycleGap> {
        self.gap.filter(|gap| gap.until > now)
    }

    pub fn retire(
        &mut self,
        now: DateTime<Utc>,
        limits: Option<&StorageLifecycleDeliveryLimits>,
    ) -> Result<(), StorageError> {
        if self.retire_at.is_none() {
            let seconds = self.window(limits)?;
            let deadline = lifecycle_visibility_deadline(now, seconds)?;
            self.retire_at = Some(self.gap.map_or(deadline, |gap| gap.until.max(deadline)));
        }
        Ok(())
    }

    fn window(self, limits: Option<&StorageLifecycleDeliveryLimits>) -> Result<i32, StorageError> {
        limits.map_or(Ok(self.gap_seconds), |p| {
            visibility(*p.gap_visibility_seconds())
        })
    }

    /// Expired observations cannot be reconstructed. Keep a monotonic revision
    /// and report unknown cardinality after expiry or exact-count overflow.
    pub fn record_omission(
        &mut self,
        now: DateTime<Utc>,
        limits: Option<&StorageLifecycleDeliveryLimits>,
    ) -> Result<(), StorageError> {
        if self.retire_at.is_some() {
            return Err(StorageError::conflict("Lifecycle subscription retired"));
        }
        let seconds = self.window(limits)?;
        let revision = self
            .gap
            .map_or(0, |gap| gap.revision)
            .checked_add(1)
            .ok_or_else(|| StorageError::conflict("Lifecycle gap revision exhausted"))?;
        let current = self.visible_gap(now);
        let omitted = match self.gap {
            None => Some(1),
            Some(_) => current
                .and_then(|gap| gap.omitted)
                .filter(|&count| count < 9_007_199_254_740_991)
                .map(|n| n + 1),
        };
        let first = current.map_or(now, |gap| gap.first.min(now));
        let last = current.map_or(now, |gap| gap.last.max(now));
        let deadline = lifecycle_visibility_deadline(last, seconds)?;
        let until = current.map_or(deadline, |gap| gap.until.max(deadline));
        self.gap = Some(LifecycleGap::try_new(
            revision, omitted, first, last, until,
        )?);
        if current.is_none() {
            self.acknowledged = None;
        }
        self.gap_seconds = seconds;
        Ok(())
    }
}

fn visibility(seconds: u64) -> Result<i32, StorageError> {
    i32::try_from(seconds).map_err(|_| StorageError::conflict("Invalid lifecycle visibility"))
}

pub fn lifecycle_visibility_deadline(
    now: DateTime<Utc>,
    seconds: i32,
) -> Result<DateTime<Utc>, StorageError> {
    if seconds < 1 {
        return Err(StorageError::conflict("Invalid lifecycle visibility"));
    }
    now.checked_add_signed(TimeDelta::seconds(i64::from(seconds)))
        .ok_or_else(|| StorageError::conflict("Lifecycle deadline overflow"))
}

impl StorageLifecycleDeliveryLimits {
    /// Return the visibility to pin to an admitted row. Both budgets are
    /// evaluated under the same policy lock as the reservation insert.
    pub fn reservation_seconds(
        &self,
        deployment: u64,
        scope: u64,
    ) -> Result<Option<i32>, StorageError> {
        (self.remaining_deliveries(deployment, scope) > 0)
            .then(|| visibility(*self.delivery_visibility_seconds()))
            .transpose()
    }
}

/// Transaction-local allocation against the locked counts. An adapter applies
/// the resulting charges and gap updates before advancing the source cursor.
pub struct LifecycleDeliveryBudget<'a> {
    policy: Option<&'a StorageLifecycleDeliveryLimits>,
    deployment: u64,
    scopes: std::collections::BTreeMap<LifecycleDeliveryScope, u64>,
    now: DateTime<Utc>,
}

impl<'a> LifecycleDeliveryBudget<'a> {
    pub fn new(policy: Option<&'a StorageLifecycleDeliveryLimits>, now: DateTime<Utc>) -> Self {
        Self {
            policy,
            deployment: 0,
            scopes: Default::default(),
            now,
        }
    }

    pub fn charge(
        &mut self,
        scope: LifecycleDeliveryScope,
        count: u64,
    ) -> Result<(), StorageError> {
        self.deployment = self
            .deployment
            .checked_add(count)
            .ok_or_else(|| StorageError::conflict("Lifecycle row count overflow"))?;
        *self.scopes.entry(scope).or_default() += count;
        Ok(())
    }

    /// Some(seconds) pins a delivery's terminal visibility. None requires
    /// persisting the updated slot in the very same dispatch transaction.
    pub fn admit(&mut self, slot: &mut LifecycleDeliverySlot) -> Result<Option<i32>, StorageError> {
        if slot.retire_at.is_some() {
            return Err(StorageError::conflict("Lifecycle subscription retired"));
        }
        let scope = slot.scope;
        let used = self.scopes.get(&scope).copied().unwrap_or_default();
        if let Some(policy) = self.policy
            && let Some(seconds) = policy.reservation_seconds(self.deployment, used)?
        {
            self.charge(scope, 1)?;
            return Ok(Some(seconds));
        }
        slot.record_omission(self.now, self.policy)?;
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::next(Some(1), 9, Some(2))]
    #[case::overflow(Some(9_007_199_254_740_991), 9, None)]
    #[case::unknown(None, 9, None)]
    #[case::expired(Some(1), 10, None)]
    fn coalescing_preserves_only_exact_counts(
        #[case] count: Option<i64>,
        #[case] elapsed: i64,
        #[case] expected: Option<i64>,
    ) {
        let start = Utc::now();
        let gap =
            LifecycleGap::try_new(3, count, start, start, start + TimeDelta::seconds(10)).unwrap();
        let mut slot =
            LifecycleDeliverySlot::try_new(LifecycleDeliveryScope::System, 2, None, Some(gap))
                .unwrap();
        let now = start + TimeDelta::seconds(elapsed);
        assert_eq!(slot.visible_gap(now).is_some(), elapsed < 10);
        slot.record_omission(now, None).unwrap();
        let updated = slot.visible_gap(now).unwrap();
        assert_eq!((updated.revision(), updated.omitted()), (4, expected));
    }

    #[test]
    fn recovery_projection_does_not_create_an_omission_or_rotate_review_tokens() {
        let slot =
            LifecycleDeliverySlot::try_new(LifecycleDeliveryScope::System, 5, None, None).unwrap();
        let projected = slot.with_continuity(LifecycleDeliveryContinuity::RecoveryGap);
        assert_eq!(slot.continuity(), LifecycleDeliveryContinuity::Unassessed);
        assert_eq!(
            projected.continuity(),
            LifecycleDeliveryContinuity::RecoveryGap
        );
        assert_eq!(projected.gap(), None);
        assert_eq!(projected.gap_id(), slot.gap_id());
        assert_eq!(projected.source_generation(), slot.source_generation());
    }

    #[rstest]
    #[case::original(LifecycleDeliveryContinuity::Unassessed)]
    #[case::recovered(LifecycleDeliveryContinuity::RecoveryGap)]
    fn source_purge_preserves_continuity(#[case] continuity: LifecycleDeliveryContinuity) {
        let mut slot =
            LifecycleDeliverySlot::try_new(LifecycleDeliveryScope::System, 5, None, None)
                .unwrap()
                .with_continuity(continuity);
        let before = slot.source_generation();
        slot.invalidate_source();
        assert_ne!(slot.source_generation(), before);
        assert_eq!(slot.continuity(), continuity);
    }

    #[test]
    fn retirement_never_shortens_a_prior_promise_or_extends_on_replay() {
        let now = Utc::now();
        let until = now + TimeDelta::seconds(50);
        let gap = LifecycleGap::try_new(1, Some(1), now, now, until).unwrap();
        let mut slot =
            LifecycleDeliverySlot::try_new(LifecycleDeliveryScope::System, 1, None, Some(gap))
                .unwrap();
        slot.retire(now, None).unwrap();
        slot.retire(until, None).unwrap();
        assert_eq!(slot.retire_at(), Some(until));
        assert!(LifecycleDeliverySlot::reserve(Some(slot), slot.scope(), None, 1).is_err());
    }
}
