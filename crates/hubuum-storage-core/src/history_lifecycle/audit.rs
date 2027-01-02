use hubuum_events_core::{Action, ActorKind, AuditDocument, EntityType, EventId, NewEvent};
use serde_json::json;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::*;
use crate::lifecycle_membership::protected_evidence;
use crate::{LifecycleAuditMemberFilter, LifecycleAuditMembership, StorageRecordIdentity};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn event_identity(operation: Uuid, name: &str) -> EventId {
    let mut digest = Sha256::new();
    digest.update(b"hubuum.history-policy.audit.v1\0");
    digest.update(operation.as_bytes());
    digest.update(name.as_bytes());
    let digest = digest.finalize();
    let mut identity = [0; 16];
    identity.copy_from_slice(&digest[..16]);
    identity[6] = (identity[6] & 0x0f) | 0x80;
    identity[8] = (identity[8] & 0x3f) | 0x80;
    EventId::from(Uuid::from_bytes(identity))
}
struct HistoryAuditRecord {
    operation: Uuid,
    name: &'static str,
    action: Action,
    attribution: HistoryAuditAttribution,
    at: DateTime<Utc>,
    caused_by: Option<EventId>,
    observed_at: Option<DateTime<Utc>>,
}
struct HistoryAuditMembership {
    collection: ResourceIdentity,
    run: Uuid,
    batch: Uuid,
    receipt: Uuid,
    evidence: serde_json::Value,
    versions: usize,
    logical_bytes: Option<u64>,
    reasons: Vec<&'static str>,
}
impl HistoryAuditRecord {
    fn into_event(self, authority: serde_json::Value) -> Result<NewEvent, StorageValidationError> {
        self.into_scoped_event(authority, None)
    }
    fn into_scoped_event(
        self,
        authority: serde_json::Value,
        membership: Option<HistoryAuditMembership>,
    ) -> Result<NewEvent, StorageValidationError> {
        let scope = membership.as_ref().map_or_else(
            || json!({"kind":"system"}),
            |evidence| json!({"kind":"collection","collection_uuid":evidence.collection}),
        );
        let document = AuditDocument::builder("History lifecycle authority changed")
            .metadata(json!({"lifecycle": {
                "contract_version": 1, "name": self.name, "projection": "audit",
                "operation_id": self.operation, "operation_revision": "1",
                "scope": scope,
                "attribution": {"actor_principal_uuid": self.attribution.actor, "initiator_principal_uuid": self.attribution.initiator, "trigger": self.attribution.trigger},
                "authority": authority, "state": {"outcome": "committed", "reasons": membership.as_ref().map(|evidence| evidence.reasons.as_slice()).unwrap_or(&[])},
                "counts": {"versions": membership.as_ref().map_or(0, |evidence| evidence.versions), "logical_bytes": membership.as_ref().map(|evidence| evidence.logical_bytes), "physical_bytes": null, "transferred_bytes": null},
                "run_id": membership.as_ref().map(|evidence| evidence.run), "batch_id": membership.as_ref().map(|evidence| evidence.batch), "attempt_id": null,
                "caused_by_event_id": self.caused_by, "observed_at": self.observed_at, "availability": null,
                "copies": {"source_tier": null, "destination_tier": null, "destination_id": null, "artifact_id": null, "source_destination_id": null, "source_artifact_id": null},
                "evidence": {"membership": membership.as_ref().map(|evidence| &evidence.evidence), "verification_id": null, "receipt_id": membership.as_ref().map_or(self.operation, |evidence| evidence.receipt)}, "delivery": null
            }})).try_build().map_err(|error| invalid(&error.to_string()))?;
        NewEvent::from_document(
            EntityType::Lifecycle,
            self.action,
            self.attribution.kind,
            document,
        )
        .map(|event| {
            event.with_recorded_identity(event_identity(self.operation, self.name), self.at)
        })
        .map_err(|error| invalid(&error.to_string()))
    }
}
impl HistoryPolicyCatalog {
    pub(crate) fn audit_policy_id(&self, key: HistoryPolicyKey) -> Option<Uuid> {
        self.records()
            .iter()
            .find(|record| record.proposal().key() == key)
            .map(HistoryPolicyRecord::operation)
    }
}
impl HistoryLifecycleAuthority {
    /// Canonical facts retain stable identities and original clocks through
    /// recovery. Exact policy/hold/review details live in the referenced control
    /// receipt; the closed audit envelope follows the committed #550 proposal.
    pub fn audit_events_since(
        &self,
        previous: &Self,
    ) -> Result<Vec<NewEvent>, StorageValidationError> {
        if !self.covers(previous) {
            return Err(invalid(
                "History audit predecessor differs from retained authority",
            ));
        }
        let mut events = Vec::new();
        for record in &self.policies().records()[previous.policies().records().len()..] {
            if let Some(review) = record.review() {
                events.push(self.review_event(record.proposal(), review)?);
            }
            let created = record.proposal().expected_policy_revision().value() == 0;
            let policy_id = self
                .policies()
                .audit_policy_id(record.proposal().key())
                .expect("current policy has an initial revision");
            events.push(HistoryAuditRecord {
                operation: record.operation(), name: if created { "lifecycle.policy.created" } else { "lifecycle.policy.changed" }, action: if created { Action::Created } else { Action::Updated },
                attribution: HistoryAuditAttribution::manual(record.principal()), at: record.applied_at(),
                caused_by: record.review().map(|review| event_identity(review.reference().preview_id(), "lifecycle.policy.reviewed")), observed_at: None,
            }.into_event(json!({"policy_id": policy_id, "policy_revision": record.revision(), "review_id": record.review().map(|review| review.reference().preview_id()), "hold_generation": null, "deletion_generation": null}))?);
        }
        for entry in &self.size_transitions()[previous.size_transitions().len()..] {
            let policy = entry.pressure().policy();
            let policy_id = if entry.source().is_some() {
                self.policies().audit_policy_id(policy.key())
            } else {
                // Original receipts must reconstruct the exact event already in the audit log.
                self.policies()
                    .records()
                    .iter()
                    .find(|record| record.revision() == policy.revision())
                    .map(HistoryPolicyRecord::operation)
            }
            .expect("validated pressure policy");
            let attribution = match entry.source() {
                Some(HistorySizeObservationSource::ScheduledRun) => {
                    HistoryAuditAttribution::worker(entry.actor(), "scheduled")
                }
                Some(HistorySizeObservationSource::ManualRun) => {
                    HistoryAuditAttribution::worker(entry.actor(), "manual")
                }
                Some(HistorySizeObservationSource::Administrator) | None => {
                    HistoryAuditAttribution::manual(entry.actor())
                }
            };
            events.push(HistoryAuditRecord {
                operation: entry.operation(), name: if entry.pressure().reclaiming() { "lifecycle.policy.size_pressure_started" } else { "lifecycle.policy.size_pressure_ended" }, action: Action::Updated,
                attribution, at: entry.observed_at(), caused_by: None, observed_at: Some(entry.observed_at()),
            }.into_event(json!({"policy_id": policy_id, "policy_revision": entry.pressure().policy().revision(), "review_id": null, "hold_generation": null, "deletion_generation": null}))?);
        }
        for entry in &self.hold_revisions()[previous.hold_revisions().len()..] {
            let (name, action, at, attribution, observed_at) = match entry.transition() {
                HistoryHoldTransition::Created => (
                    "lifecycle.hold.created",
                    Action::Created,
                    entry.recorded_at(),
                    HistoryAuditAttribution::manual(
                        entry.actor().expect("validated creation actor"),
                    ),
                    None,
                ),
                HistoryHoldTransition::Released => (
                    "lifecycle.hold.released",
                    Action::Updated,
                    entry.recorded_at(),
                    HistoryAuditAttribution::manual(
                        entry.actor().expect("validated release actor"),
                    ),
                    None,
                ),
                HistoryHoldTransition::Expired => (
                    "lifecycle.hold.expired",
                    Action::Updated,
                    entry.hold().expires_at().expect("validated expiry"),
                    HistoryAuditAttribution {
                        kind: ActorKind::System,
                        actor: None,
                        initiator: Some(entry.hold().principal()),
                        trigger: "scheduled",
                    },
                    Some(entry.recorded_at()),
                ),
            };
            events.push(HistoryAuditRecord { operation: entry.operation(), name, action, attribution, at, caused_by: None, observed_at }.into_event(json!({
                "policy_id": null, "policy_revision": null, "review_id": null, "hold_generation": entry.revision(), "deletion_generation": null
            }))?);
        }
        events.extend(self.expiry().audit_events_since(previous.expiry())?);
        Ok(events)
    }
}
impl HistoryLifecycleAuthority {
    fn review_event(
        &self,
        proposal: &HistoryPolicyChange,
        review: &HistoryPolicyReviewEvidence,
    ) -> Result<NewEvent, StorageValidationError> {
        let policy_id = (proposal.expected_policy_revision().value() != 0)
            .then(|| self.policies().audit_policy_id(proposal.key()))
            .flatten();
        let revision = (proposal.expected_policy_revision().value() != 0)
            .then_some(proposal.expected_policy_revision());
        let hold_generation = self
            .hold_revisions()
            .iter()
            .rev()
            .find(|entry| entry.revision() <= review.fence().authority_revision())
            .map(HistoryHoldRevision::revision);
        HistoryAuditRecord { operation: review.reference().preview_id(), name: "lifecycle.policy.reviewed", action: Action::Updated, attribution: HistoryAuditAttribution::manual(review.principal()), at: review.issued_at(), caused_by: None, observed_at: None }.into_event(json!({
            "policy_id": policy_id, "policy_revision": revision, "review_id": review.reference().preview_id(), "hold_generation": hold_generation, "deletion_generation": null
        }))
    }
}
impl HistoryLifecycleControl {
    pub fn audit_events_since(
        &self,
        previous: &Self,
    ) -> Result<Vec<NewEvent>, StorageValidationError> {
        let mut events = self.authority().audit_events_since(previous.authority())?;
        for preview in self.previews().iter().filter(|preview| {
            !previous
                .previews()
                .iter()
                .any(|old| old.reference() == preview.reference())
        }) {
            let event = self
                .authority()
                .review_event(preview.proposal(), &preview.evidence())?;
            if !events
                .iter()
                .any(|existing| existing.event_id() == event.event_id())
            {
                events.push(event);
            }
        }
        Ok(events)
    }
}
struct HistoryAuditAttribution {
    kind: ActorKind,
    actor: Option<PrincipalIdentity>,
    initiator: Option<PrincipalIdentity>,
    trigger: &'static str,
}
impl HistoryAuditAttribution {
    fn manual(principal: PrincipalIdentity) -> Self {
        Self {
            kind: ActorKind::User,
            actor: Some(principal),
            initiator: Some(principal),
            trigger: "manual",
        }
    }
    fn worker(initiator: PrincipalIdentity, trigger: &'static str) -> Self {
        Self {
            kind: ActorKind::Worker,
            actor: None,
            initiator: Some(initiator),
            trigger,
        }
    }
}

impl HistoryExpiryJournal {
    /// Rebuild exact collection-scoped facts without task/principal/resource
    /// rows. Stable receipts retain original clocks even after recovery.
    pub fn audit_events_since(
        &self,
        previous: &Self,
    ) -> Result<Vec<NewEvent>, StorageValidationError> {
        if !self.covers(previous) {
            return Err(invalid(
                "Online expiry audit predecessor lost retained evidence",
            ));
        }
        let mut events = Vec::new();
        for intent in self.intents() {
            let old = previous.intent(intent.identity());
            if old != Some(intent) {
                for (scope, transition) in intent.audit_transitions(old) {
                    events.push(expiry_event(intent, scope, transition)?);
                }
            }
        }
        Ok(events)
    }

    /// Resolve only transitions that the retained intent actually committed.
    /// Lookup needs no ordinary event, task, resource or principal row.
    pub fn audit_membership(&self, event: Uuid) -> Option<LifecycleAuditMembership> {
        self.intents().iter().find_map(|intent| {
            intent
                .audit_transitions(None)
                .find_map(|(scope, transition)| {
                    let target = transition.removed_target();
                    let operation = scope.operation_for(target);
                    (event_identity(operation, transition.name()).as_uuid() == event)
                        .then(|| scope.membership(intent, target))
                })
        })
    }
}

impl HistoryExpiryIntent {
    /// Enumerate committed facts for the original historical member. Legacy
    /// removal events retain the full collection batch instead of a singleton.
    pub fn audit_events_for_member(
        &self,
        selector: LifecycleAuditMemberFilter,
        matched: &mut BTreeSet<Uuid>,
    ) {
        let collections: BTreeSet<_> = self
            .manifest()
            .members()
            .iter()
            .filter(|member| selector.matches(member.target()))
            .flat_map(|member| member.attributions().iter().map(|a| a.collection()))
            .collect();
        if collections.is_empty() {
            return;
        }
        for (scope, transition) in self.audit_transitions(None) {
            let target = transition.removed_target();
            if collections.contains(&scope.collection)
                && (!self.canonical_membership()
                    || target.is_none_or(|member| selector.matches(member)))
            {
                matched.insert(
                    event_identity(scope.operation_for(target), transition.name()).as_uuid(),
                );
            }
        }
    }

    // Preserve the original event order (collection, batch transitions, ordered
    // receipts), including for a relationship with two ends in one collection.
    fn audit_transitions<'a>(
        &'a self,
        old: Option<&'a Self>,
    ) -> impl Iterator<Item = (ExpiryAuditScope, ExpiryAuditTransition<'a>)> {
        let mut collections = BTreeMap::new();
        for member in self.manifest().members() {
            let receipt = self.receipt(member.target()).filter(|receipt| {
                old.is_none_or(|old| old.receipt(member.target()) != Some(*receipt))
            });
            for attribution in member.attributions() {
                let receipts = collections
                    .entry(attribution.collection())
                    .or_insert_with(BTreeMap::new);
                if let Some(receipt) = receipt {
                    receipts.insert(
                        (member.target().resource(), member.target().version()),
                        receipt,
                    );
                }
            }
        }
        let cancelled = self
            .cancellation()
            .filter(|_| old.is_none_or(|old| old.cancellation().is_none()));
        collections
            .into_iter()
            .flat_map(move |(collection, receipts)| {
                let scope = ExpiryAuditScope::new(self.identity(), collection);
                [
                    old.is_none().then_some(ExpiryAuditTransition::Requested),
                    old.is_none().then_some(ExpiryAuditTransition::Restricted),
                    cancelled.map(ExpiryAuditTransition::Cancelled),
                ]
                .into_iter()
                .flatten()
                .chain(receipts.into_values().map(ExpiryAuditTransition::Removed))
                .map(move |transition| (scope, transition))
            })
    }
}
/// Scope and stable identity derivation shared by audit emission and lookup.
#[derive(Clone, Copy)]
struct ExpiryAuditScope {
    batch: Uuid,
    collection: ResourceIdentity,
    operation: Uuid,
}

impl ExpiryAuditScope {
    fn new(batch: Uuid, collection: ResourceIdentity) -> Self {
        let operation = event_identity(batch, &format!("operation:{collection}")).as_uuid();
        Self {
            batch,
            collection,
            operation,
        }
    }

    fn operation_for(&self, removal: Option<StorageRecordIdentity>) -> Uuid {
        removal.map_or(self.operation, |target| {
            event_identity(
                self.operation,
                &format!("removed:{}:{}", target.resource(), target.version()),
            )
            .as_uuid()
        })
    }

    fn membership(
        &self,
        intent: &HistoryExpiryIntent,
        removal: Option<StorageRecordIdentity>,
    ) -> LifecycleAuditMembership {
        let operation = self.operation_for(removal);
        let (membership, targets) = match removal {
            Some(target) if intent.canonical_membership() => (
                event_identity(operation, "membership").as_uuid(),
                vec![target],
            ),
            _ => {
                let targets = intent
                    .manifest()
                    .members()
                    .iter()
                    .filter(|member| {
                        member
                            .attributions()
                            .iter()
                            .any(|attribution| attribution.collection() == self.collection)
                    })
                    .map(HistoryExpiryMember::target)
                    .collect();
                (
                    event_identity(self.batch, &format!("membership:{}", self.collection))
                        .as_uuid(),
                    targets,
                )
            }
        };
        LifecycleAuditMembership::retained(operation, membership, self.collection, targets)
    }
}

#[derive(Clone, Copy)]
enum ExpiryAuditTransition<'a> {
    Requested,
    Restricted,
    Cancelled(&'a HistoryExpiryCancellation),
    Removed(&'a HistoryExpiryRemovalReceipt),
}
impl ExpiryAuditTransition<'_> {
    fn removed_target(self) -> Option<StorageRecordIdentity> {
        match self {
            Self::Removed(receipt) => Some(receipt.target()),
            _ => None,
        }
    }
    const fn name(self) -> &'static str {
        match self {
            Self::Requested => "lifecycle.erasure.requested",
            Self::Restricted => "lifecycle.erasure.access_restricted",
            Self::Cancelled(_) => "lifecycle.erasure.blocked",
            Self::Removed(_) => "lifecycle.erasure.copy_removed",
        }
    }
}
fn expiry_event(
    intent: &HistoryExpiryIntent,
    scope: ExpiryAuditScope,
    transition: ExpiryAuditTransition<'_>,
) -> Result<NewEvent, StorageValidationError> {
    let name = transition.name();
    let (action, at, actor, removal, caused_by_name) = match transition {
        ExpiryAuditTransition::Requested => (
            Action::Queued,
            intent.manifest().selected_at(),
            None,
            None,
            None,
        ),
        ExpiryAuditTransition::Restricted => (
            Action::Updated,
            intent.manifest().selected_at(),
            None,
            None,
            Some("lifecycle.erasure.requested"),
        ),
        ExpiryAuditTransition::Cancelled(cancellation) => (
            Action::Updated,
            cancellation.requested_at(),
            Some(cancellation.principal()),
            None,
            Some("lifecycle.erasure.requested"),
        ),
        ExpiryAuditTransition::Removed(receipt) => (
            Action::Updated,
            receipt.removed_at(),
            None,
            Some(receipt),
            Some("lifecycle.erasure.access_restricted"),
        ),
    };
    let manifest = intent.manifest();
    let collection = scope.collection;
    let membership = scope.membership(intent, removal.map(HistoryExpiryRemovalReceipt::target));
    let operation = membership.operation();
    let versions = if removal.is_some() {
        1
    } else {
        membership.targets().len()
    };
    let evidence = if intent.canonical_membership() {
        membership.canonical_evidence()
    } else {
        // Earlier intents hashed the scoped batch JSON even for a single removal.
        let pairs = membership.targets().iter().map(|target| json!({"resource_uuid": target.resource(), "version_uuid": target.version()})).collect::<Vec<_>>();
        let bytes = serde_json::to_vec(&pairs)
            .map_err(|_| invalid("Cannot encode scoped expiry membership"))?;
        protected_evidence(membership.membership(), pairs.len(), &bytes)
    };
    let (initiator, trigger) = match manifest.origin() {
        HistoryExpiryOrigin::Manual { principal } => (Some(*principal), "manual"),
        HistoryExpiryOrigin::Scheduled { initiator, .. } => (*initiator, "scheduled"),
    };
    HistoryAuditRecord {
        operation, name, action,
        attribution: HistoryAuditAttribution { kind: if actor.is_some() { ActorKind::User } else { ActorKind::Worker }, actor, initiator, trigger },
        at, caused_by: caused_by_name.map(|name| event_identity(scope.operation, name)), observed_at: None,
    }.into_scoped_event(json!({"policy_id":null,"policy_revision":null,"review_id":null,"hold_generation":null,"deletion_generation":null}), Some(HistoryAuditMembership {
        collection, run: manifest.run(), batch: manifest.identity(), receipt: intent.identity(),
        evidence,
        versions, logical_bytes: None, reasons: if actor.is_some() { vec!["cancel_requested"] } else { Vec::new() },
    }))
}
