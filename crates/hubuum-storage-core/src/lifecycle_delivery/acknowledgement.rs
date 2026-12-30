//! Bounded storage for the most recent acknowledgement. The canonical audit
//! records retain earlier transitions under ordinary audit retention.
use super::*;
use crate::{StorageIdentityEvidence, StorageIdentityResourceKind, StorageIdentitySubject};
use hubuum_domain::{
    CollectionId, EventSubscriptionId, PrincipalId, PrincipalIdentity, ResourceRevision,
};
use hubuum_events_core::{Action, ActorKind, AuditDocument, NewEvent};
use serde_json::json;

const ACKNOWLEDGED: &str = "lifecycle.delivery_gap.acknowledged";

/// Durable coordinates of the reviewed state. Integer locators are not identities.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LifecycleGapReview {
    revision: ResourceRevision,
    configuration: ResourceRevision,
    generation: ResourceIdentity,
    actor: PrincipalIdentity,
}

impl LifecycleGapReview {
    pub fn new(
        revision: ResourceRevision,
        configuration: ResourceRevision,
        generation: ResourceIdentity,
        actor: PrincipalIdentity,
    ) -> Self {
        Self {
            revision,
            configuration,
            generation,
            actor,
        }
    }
    pub fn revision(self) -> ResourceRevision {
        self.revision
    }
    pub fn configuration(self) -> ResourceRevision {
        self.configuration
    }
    pub fn generation(self) -> ResourceIdentity {
        self.generation
    }
    pub fn actor(self) -> PrincipalIdentity {
        self.actor
    }
}

/// The caller must authorize the current actor before each attempt. Storage
/// checks the logical identities behind both integer locators under lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LifecycleGapAcknowledgement {
    subscription: EventSubscriptionId,
    actor: PrincipalId,
    gap_id: ResourceIdentity,
    review: LifecycleGapReview,
}

impl LifecycleGapAcknowledgement {
    pub fn new(
        subscription: EventSubscriptionId,
        actor: PrincipalId,
        gap_id: ResourceIdentity,
        review: LifecycleGapReview,
    ) -> Self {
        Self {
            subscription,
            actor,
            gap_id,
            review,
        }
    }
    pub fn subscription(self) -> EventSubscriptionId {
        self.subscription
    }
    pub fn actor(self) -> PrincipalId {
        self.actor
    }
}

/// Validated coordinates from current records held through the audit insert.
#[derive(Debug)]
pub struct LifecycleGapTarget {
    subscription: ResourceIdentity,
    configuration: ResourceRevision,
    actor: PrincipalIdentity,
    collection: Option<(CollectionId, ResourceIdentity)>,
}

impl LifecycleGapTarget {
    pub fn resolve(
        subscription: &StorageIdentityEvidence,
        configuration: ResourceRevision,
        actor: &StorageIdentityEvidence,
        collection: Option<(CollectionId, &StorageIdentityEvidence)>,
    ) -> Result<Self, StorageError> {
        let unresolved = || StorageError::conflict("Unresolved lifecycle acknowledgement identity");
        let resource = |evidence: &StorageIdentityEvidence| {
            evidence
                .subject()
                .and_then(StorageIdentitySubject::record_identity)
                .map(|r| r.resource())
                .ok_or_else(unresolved)
        };
        let Some(StorageIdentitySubject::Principal { identity }) = actor.subject() else {
            return Err(unresolved());
        };
        let collection = match collection {
            Some((id, evidence)) => {
                let original = subscription
                    .resource_reference("/collection_id", StorageIdentityResourceKind::Collection)
                    .ok_or_else(unresolved)?;
                if original != resource(evidence)? {
                    return Err(StorageError::conflict(
                        "Lifecycle subscription collection changed",
                    ));
                }
                Some((id, original))
            }
            None if subscription.references().contains_key("/collection_id") => {
                return Err(unresolved());
            }
            None => None,
        };
        Ok(Self {
            subscription: resource(subscription)?,
            configuration,
            actor: identity.known_identity().ok_or_else(unresolved)?,
            collection,
        })
    }
}

/// Stable subscription-slot identity, current source fence and latest receipt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LifecycleGapHistory {
    pub(super) gap_id: ResourceIdentity,
    pub(super) source_generation: ResourceIdentity,
    pub(super) acknowledged: Option<LifecycleGapReview>,
}
impl LifecycleGapHistory {
    pub fn new(
        gap_id: ResourceIdentity,
        source_generation: ResourceIdentity,
        acknowledged: Option<LifecycleGapReview>,
    ) -> Self {
        Self {
            gap_id,
            source_generation,
            acknowledged,
        }
    }
}

impl LifecycleDeliverySlot {
    pub fn gap_id(self) -> ResourceIdentity {
        self.gap_id
    }
    pub fn source_generation(self) -> ResourceIdentity {
        self.source_generation
    }
    pub fn latest_acknowledgement(self) -> Option<LifecycleGapReview> {
        self.acknowledged
    }

    /// Rotate this opaque token as part of the physical audit purge transaction.
    pub fn invalidate_source(&mut self) {
        self.source_generation = ResourceIdentity::generate();
    }

    /// Fence every review from the previous application incarnation.
    /// Unlike ordinary source purge, recovery also invalidates exact replays.
    /// The original gap, its deadline and the canonical audit remain evidence.
    pub fn invalidate_recovered_review(&mut self) {
        self.invalidate_source();
        self.acknowledged = None;
    }

    pub fn is_acknowledged(self, now: DateTime<Utc>) -> bool {
        self.visible_gap(now)
            .zip(self.acknowledged)
            .is_some_and(|(gap, review)| gap.revision - 1 == review.revision.get())
    }

    /// Returns the canonical audit event that must commit with this change.
    /// Replay may observe a newer omission but must never clear it.
    pub fn acknowledge(
        &mut self,
        subscription: ResourceIdentity,
        request: LifecycleGapAcknowledgement,
        current: LifecycleGapTarget,
        now: DateTime<Utc>,
    ) -> Result<Option<NewEvent>, StorageError> {
        let review = request.review;
        let scope = current
            .collection
            .map_or(LifecycleDeliveryScope::System, |(_, collection_uuid)| {
                LifecycleDeliveryScope::Collection { collection_uuid }
            });
        if self.retire_at.is_some()
            || self.gap_id != request.gap_id
            || self.scope != scope
            || subscription != current.subscription
            || current.actor != review.actor
        {
            return Err(StorageError::conflict(
                "Lifecycle acknowledgement target changed",
            ));
        }
        let mut gap = self
            .visible_gap(now)
            .ok_or_else(|| StorageError::conflict("No visible lifecycle gap"))?;
        if self.acknowledged == Some(review) {
            return Ok(None);
        }
        if self.is_acknowledged(now)
            || gap.revision != review.revision.get()
            || self.source_generation != review.generation
            || current.configuration != review.configuration
        {
            return Err(StorageError::conflict("Lifecycle gap review is stale"));
        }
        gap.revision = review
            .revision
            .checked_advance()
            .map_err(|_| StorageError::conflict("Lifecycle gap revision exhausted"))?
            .get();
        let document=AuditDocument::builder("Lifecycle delivery gap acknowledged")
            .metadata(json!({"lifecycle":{
                "contract_version":1, "name":ACKNOWLEDGED, "projection":"audit",
                "operation_id": ResourceIdentity::generate(),"operation_revision":"1",
                "scope": scope, "state":{"outcome":"committed", "reasons":[]},
                "counts":{"versions":null,"logical_bytes":null,"physical_bytes":null,"transferred_bytes":null},
                "availability":null,"run_id":null,"batch_id":null,"attempt_id":null,
                "caused_by_event_id":null,"observed_at":null,
                "attribution":{"actor_principal_uuid":review.actor,"initiator_principal_uuid":null,"trigger":"manual"},
                "authority":{"policy_id":null,"policy_revision":null,"review_id":null,"hold_generation":null,"deletion_generation":null},
                "copies":{"source_tier":null,"destination_tier":null,"destination_id":null,"artifact_id":null,"source_destination_id":null,"source_artifact_id":null},
                "evidence":{"membership":null,"verification_id":null,"receipt_id":null},
                "delivery":{"subscription_uuid":subscription,"gap_id":self.gap_id,
                    "gap_revision":review.revision.to_string(),"configuration_revision":review.configuration.to_string(),
                    "source_generation":review.generation,"capture_id":null}
            }})).try_build().map_err(|error|StorageError::internal(error.to_string()))?;
        let mut event = NewEvent::from_document(
            EntityType::Lifecycle,
            Action::Updated,
            ActorKind::User,
            document,
        )
        .map_err(|error| StorageError::internal(error.to_string()))?
        .with_actor_user_id(request.actor);
        let id = event.event_id();
        event = event.with_recorded_identity(id, now);
        if let Some((id, _)) = current.collection {
            event = event.with_collection_id(id);
        }
        self.gap = Some(gap);
        self.acknowledged = Some(review);
        Ok(Some(event))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    fn current_review(
        slot: LifecycleDeliverySlot,
    ) -> (LifecycleGapTarget, LifecycleGapAcknowledgement) {
        let target = LifecycleGapTarget {
            subscription: ResourceIdentity::generate(),
            actor: PrincipalIdentity::generate(),
            collection: None,
            configuration: ResourceRevision::INITIAL,
        };
        let review = LifecycleGapReview::new(
            ResourceRevision::new(slot.gap().unwrap().revision()).unwrap(),
            target.configuration,
            slot.source_generation(),
            target.actor,
        );
        let request = LifecycleGapAcknowledgement::new(
            EventSubscriptionId::new(1).unwrap(),
            PrincipalId::new(1).unwrap(),
            slot.gap_id(),
            review,
        );
        (target, request)
    }

    #[test]
    fn acknowledging_a_visible_gap_does_not_restore_notification_history() {
        let now = Utc::now();
        let mut slot =
            LifecycleDeliverySlot::try_new(LifecycleDeliveryScope::System, 5, None, None)
                .unwrap()
                .with_continuity(LifecycleDeliveryContinuity::RecoveryGap);
        slot.record_omission(now, None).unwrap();
        let (target, request) = current_review(slot);
        let audit = slot
            .acknowledge(target.subscription, request, target, now)
            .unwrap();
        assert!(audit.is_some());
        assert!(slot.is_acknowledged(now));
        assert_eq!(slot.continuity(), LifecycleDeliveryContinuity::RecoveryGap);
    }

    #[derive(Clone, Copy, Debug)]
    enum Drift {
        Gap,
        Configuration,
        Source,
        Actor,
        Subscription,
        Scope,
        Expiry,
        Retirement,
        ReplacedSlot,
    }

    #[rstest]
    #[case::omission(Drift::Gap)]
    #[case::configuration(Drift::Configuration)]
    #[case::retention(Drift::Source)]
    #[case::reassigned_actor(Drift::Actor)]
    #[case::reassigned_subscription(Drift::Subscription)]
    #[case::collection_move(Drift::Scope)]
    #[case::expired(Drift::Expiry)]
    #[case::retired(Drift::Retirement)]
    #[case::replaced_slot(Drift::ReplacedSlot)]
    fn changed_review_evidence_conflicts_without_advancing(#[case] drift: Drift) {
        let mut now = Utc::now();
        let mut slot =
            LifecycleDeliverySlot::try_new(LifecycleDeliveryScope::System, 5, None, None).unwrap();
        slot.record_omission(now, None).unwrap();
        let (mut target, request) = current_review(slot);
        let id = target.subscription;
        match drift {
            Drift::Gap => slot.record_omission(now, None).unwrap(),
            Drift::Configuration => {
                target.configuration = target.configuration.checked_advance().unwrap()
            }
            Drift::Source => slot.invalidate_source(),
            Drift::Actor => target.actor = PrincipalIdentity::generate(),
            Drift::Subscription => target.subscription = ResourceIdentity::generate(),
            Drift::Scope => {
                target.collection =
                    Some((CollectionId::new(1).unwrap(), ResourceIdentity::generate()))
            }
            Drift::Expiry => now = slot.gap().unwrap().until(),
            Drift::Retirement => slot.retire(now, None).unwrap(),
            Drift::ReplacedSlot => slot.gap_id = ResourceIdentity::generate(),
        }
        let before = slot;
        let result = slot.acknowledge(id, request, target, now);
        assert_eq!(
            result.unwrap_err().kind(),
            crate::StorageErrorKind::Conflict
        );
        assert_eq!(slot, before);
    }
}
