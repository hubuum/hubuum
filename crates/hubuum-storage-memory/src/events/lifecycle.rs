use super::*;
use hubuum_storage_core::{
    LifecycleDeliveryBudget, LifecycleDeliveryScope, LifecycleGapTarget,
    StorageIdentityResourceKind, StorageIdentityTarget, StorageLifecycleDeliveryLimits,
    lifecycle_visibility_deadline,
};

#[derive(Clone, Default)]
pub(crate) struct LifecycleCapacity {
    pub(super) slots: BTreeMap<ResourceIdentity, LifecycleDeliverySlot>,
    rows: BTreeMap<(Uuid, ResourceIdentity), Reservation>,
}

#[derive(Clone, Copy)]
struct Reservation {
    visibility: i32,
    purge_after: Option<DateTime<Utc>>,
}

impl MemoryState {
    pub(super) fn change_lifecycle_delivery(
        &mut self,
        subscription: ResourceIdentity,
        change: LifecycleDeliveryChange,
    ) -> Result<(), StorageError> {
        let policy = self.runtime_settings.events().lifecycle_delivery_limits();
        let capacity = &mut self.lifecycle_capacity;
        match change {
            LifecycleDeliveryChange::Reserve { scope } => {
                let slot = LifecycleDeliverySlot::reserve(
                    capacity.slots.get(&subscription).copied(),
                    scope,
                    policy,
                    capacity.slots.len() as u64,
                )?;
                capacity.slots.insert(subscription, slot);
            }
            LifecycleDeliveryChange::Acknowledge(request) => {
                let mut slot = *capacity
                    .slots
                    .get(&subscription)
                    .ok_or_else(|| StorageError::not_found("Lifecycle slot not found"))?;
                let sub = self
                    .event_subscriptions
                    .get(&request.subscription().id())
                    .ok_or_else(|| StorageError::not_found("Event subscription not found"))?;
                if !self.principals.contains_key(&request.actor().id()) {
                    return Err(StorageError::not_found("Principal not found"));
                }
                let collection = if let Some(id) = sub.scope().collection_id() {
                    if !self.collections.contains_key(&id.id()) {
                        return Err(StorageError::not_found("Collection not found"));
                    }
                    Some((
                        id,
                        self.logical_identities
                            .record_ref(StorageIdentityTarget::Resource {
                                kind: StorageIdentityResourceKind::Collection,
                                id: id.into(),
                            })?,
                    ))
                } else {
                    None
                };
                let current = LifecycleGapTarget::resolve(
                    self.logical_identities
                        .record_ref(StorageIdentityTarget::Resource {
                            kind: StorageIdentityResourceKind::EventSubscription,
                            id: sub.id().into(),
                        })?,
                    sub.revision(),
                    self.logical_identities
                        .record_ref(StorageIdentityTarget::Principal(request.actor()))?,
                    collection,
                )?;
                if let Some(event) = slot.acknowledge(subscription, request, current, Utc::now())? {
                    self.append_retained_lifecycle_events(vec![event])?;
                    self.lifecycle_capacity.slots.insert(subscription, slot);
                }
            }
            LifecycleDeliveryChange::Retire => {
                capacity
                    .slots
                    .get_mut(&subscription)
                    .ok_or_else(|| StorageError::not_found("Lifecycle slot not found"))?
                    .retire(Utc::now(), policy)?;
            }
            LifecycleDeliveryChange::Complete { event } => {
                let row = capacity
                    .rows
                    .get_mut(&(event.as_uuid(), subscription))
                    .ok_or_else(|| StorageError::not_found("Lifecycle reservation not found"))?;
                if row.purge_after.is_none() {
                    row.purge_after =
                        Some(lifecycle_visibility_deadline(Utc::now(), row.visibility)?);
                }
            }
        }
        Ok(())
    }
}

impl LifecycleCapacity {
    pub(crate) fn invalidate_recovered_reviews(&mut self) {
        for slot in self.slots.values_mut() {
            slot.invalidate_recovered_review();
        }
    }

    pub(super) fn fanout(
        &self,
        events: &[&EventEnvelope],
        policy: Option<&StorageLifecycleDeliveryLimits>,
    ) -> Result<Self, StorageError> {
        if self.slots.is_empty()
            || !events
                .iter()
                .any(|event| event.entity_type() == hubuum_events_core::EntityType::Lifecycle)
        {
            return Ok(Self::default());
        }
        let mut budget = LifecycleDeliveryBudget::new(policy, Utc::now());
        for (_, subscription) in self.rows.keys() {
            budget.charge(self.slots[subscription].scope(), 1)?;
        }
        // Stage every fallible change before publishing either the cursor or a charge.
        let mut updated = BTreeMap::new();
        let mut pending = BTreeMap::new();
        for event in events {
            let Some(scope) = LifecycleDeliveryScope::for_dispatch(event)? else {
                continue;
            };
            for (&id, slot) in &self.slots {
                if slot.retire_at().is_some() || slot.scope() != scope {
                    continue;
                }
                let key = (event.event_id(), id);
                if self.rows.contains_key(&key) || pending.contains_key(&key) {
                    continue;
                }
                let current = updated.entry(id).or_insert(*slot);
                if let Some(visibility) = budget.admit(current)? {
                    pending.insert(
                        key,
                        Reservation {
                            visibility,
                            purge_after: None,
                        },
                    );
                }
            }
        }
        Ok(Self {
            slots: updated,
            rows: pending,
        })
    }

    pub(super) fn apply_fanout(&mut self, changes: Self) {
        self.slots.extend(changes.slots);
        self.rows.extend(changes.rows);
    }

    pub(super) fn retains(&self, event: Uuid) -> bool {
        self.rows.keys().any(|(id, _)| *id == event)
    }

    pub(super) fn purge(&mut self, now: DateTime<Utc>, mut remaining: usize) {
        self.rows.retain(|_, row| {
            if remaining > 0 && row.purge_after.is_some_and(|t| t <= now) {
                remaining -= 1;
                return false;
            }
            true
        });
        if remaining == 0 || self.slots.is_empty() {
            return;
        }
        let retained = self.rows.keys().map(|(_, id)| *id).collect::<BTreeSet<_>>();
        self.slots.retain(|id, slot| {
            if remaining > 0 && slot.retire_at().is_some_and(|t| t <= now) && !retained.contains(id)
            {
                remaining -= 1;
                return false;
            }
            true
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hubuum_storage_core::{
        DeletionCheckpointIdentity,
        LifecycleDeliveryChange::{Complete, Reserve, Retire},
        LifecycleGapAcknowledgement, LifecycleGapReview, RuntimeSettingsStorage,
        StorageIdentitySubject, StorageRuntimeSettingsAssignment, StorageRuntimeSettingsGroup,
        StorageRuntimeSettingsUpdate, StorageRuntimeSettingsValue,
    };
    use serde_json::{Value, json};

    async fn configured() -> MemoryStorage {
        let storage = MemoryStorage::new();
        let policy=StorageRuntimeSettingsValue::from_document(StorageRuntimeSettingsGroup::Events,&json!({
            "fanout_batch_size": 10, "fanout_poll_interval_ms": 100, "delivery_batch_size": 1,
            "delivery_poll_interval_ms": 100, "delivery_max_attempts": 2, "delivery_transport_timeout_ms": 500,
            "retention_days": 3, "delivery_retention_days": 2, "purge_enabled": true,
            "purge_interval_seconds": 3600, "purge_batch_size": 10, "file_archive_enabled": false,
            "lifecycle_delivery": {
                "row_limit": 2, "payload_byte_limit": 16384, "scope_row_limit": 1,
                "scope_payload_byte_limit": 16384, "gap_slot_limit":2,
                "delivery_visibility_seconds": 30, "gap_visibility_seconds": 60
            }
        })).unwrap();
        storage
            .update_runtime_settings(StorageRuntimeSettingsUpdate::new(
                StorageRuntimeSettingsAssignment::Managed(policy),
                ResourceRevision::new(1).unwrap(),
                EventContext::system(),
            ))
            .await
            .unwrap();
        storage
    }

    #[rstest::rstest]
    #[case::same_incarnation(false, LifecycleDeliveryContinuity::Unassessed)]
    #[case::physical_recovery(true, LifecycleDeliveryContinuity::RecoveryGap)]
    #[tokio::test]
    async fn delivery_continuity_follows_incarnation_across_reapplication(
        #[case] recover: bool,
        #[case] expected: LifecycleDeliveryContinuity,
    ) {
        let storage = configured().await;
        let id = ResourceIdentity::generate();
        storage
            .change_lifecycle_delivery(
                id,
                Reserve {
                    scope: LifecycleDeliveryScope::System,
                },
            )
            .await
            .unwrap();
        let slot = async || storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
        assert_eq!(
            slot().await.continuity(),
            LifecycleDeliveryContinuity::Unassessed
        );

        let authority = storage.read_deletion_control().await.unwrap();
        let fence = if recover {
            storage
                .recover_application_control(
                    authority.recover_from(&authority).unwrap(),
                    RuntimeIsolationDomain::new(Uuid::new_v4(), 1, 2).unwrap(),
                )
                .await
                .unwrap()
        } else {
            storage.read_application_control().await.unwrap().fence()
        };
        // Both paths advance the authority revision and release exposure.
        // Only physical recovery replaces this application incarnation.
        let checkpoint = DeletionCheckpointIdentity::new("c".repeat(64)).unwrap();
        let receipt = storage
            .reapply_deletion_decisions(authority, fence, checkpoint.clone())
            .await
            .unwrap();
        storage
            .release_application_exposure(
                ApplicationExposureProof::new(receipt, None).unwrap(),
                checkpoint,
            )
            .await
            .unwrap();
        assert_eq!(slot().await.continuity(), expected);
    }

    async fn append(storage: &MemoryStorage, scope: Value) -> hubuum_events_core::EventId {
        append_transition(storage, scope, "lifecycle.policy.created", Action::Created).await
    }

    async fn append_transition(
        storage: &MemoryStorage,
        scope: Value,
        name: &str,
        action: Action,
    ) -> hubuum_events_core::EventId {
        storage
            .state
            .write()
            .await
            .unwrap()
            .append_event_record(MemoryEventAppend {
                entity_type: EntityType::Lifecycle,
                entity_id: 1,
                entity_name: None,
                collection_id: None,
                action,
                context: &EventContext::system(),
                document: AuditDocument::try_new(
                    name,
                    None,
                    None,
                    json!({
                        "lifecycle":{"contract_version":1,"projection":"audit","scope":scope,"name":name}
                    }),
                )
                .unwrap(),
                before_revision: None,
                after_revision: None,
            })
            .unwrap()
            .event_id()
    }

    #[rstest::rstest]
    #[case::audit_only("lifecycle.policy.reviewed")]
    #[case::unknown("lifecycle.policy.future")]
    #[tokio::test]
    async fn only_sink_eligible_events_consume_capacity_or_advance_gaps(#[case] name: &str) {
        let storage = configured().await;
        let id = ResourceIdentity::generate();
        storage
            .change_lifecycle_delivery(
                id,
                Reserve {
                    scope: LifecycleDeliveryScope::System,
                },
            )
            .await
            .unwrap();
        let batch = EventFanoutSettings::new(10, 30_000).unwrap();
        let excluded =
            || append_transition(&storage, json!({"kind":"system"}), name, Action::Updated);

        // Only the eligible event can take the single row for this scope.
        excluded().await;
        let event = append(&storage, json!({"kind":"system"})).await;
        excluded().await;
        storage.process_event_fanout_batch(batch).await.unwrap();
        storage
            .change_lifecycle_delivery(id, Complete { event })
            .await
            .unwrap();
        let slot = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
        assert!(slot.gap().is_none());

        // The completed row stays charged until purge. Only a second eligible
        // event creates a gap, and excluded events must leave it unchanged.
        append(&storage, json!({"kind":"system"})).await;
        storage.process_event_fanout_batch(batch).await.unwrap();
        let before = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
        assert_eq!(before.gap().unwrap().omitted(), Some(1));
        excluded().await;
        let outcome = storage.process_event_fanout_batch(batch).await.unwrap();
        assert_eq!(outcome.processed(), 1);
        assert_eq!(
            storage.lifecycle_delivery_slot(id).await.unwrap(),
            Some(before)
        );
    }

    #[tokio::test]
    async fn retention_replay_invalidates_the_unreserved_source_once() {
        let storage = configured().await;
        let id = ResourceIdentity::generate();
        storage
            .change_lifecycle_delivery(
                id,
                Reserve {
                    scope: LifecycleDeliveryScope::System,
                },
            )
            .await
            .unwrap();
        // Only the first event fits the per-scope limit. Both are old enough
        // for retention, but the first remains protected by its reservation.
        for _ in 0..2 {
            append(&storage, json!({"kind":"system"})).await;
        }
        let omitted = {
            let mut state = storage.state.write().await.unwrap();
            for event in state.events.iter_mut().rev().take(2) {
                super::super::tests::age_for_retention(event);
            }
            state.events.last().unwrap().as_parts().0.id()
        };
        storage
            .process_event_fanout_batch(EventFanoutSettings::new(10, 30_000).unwrap())
            .await
            .unwrap();
        let slot = async || storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
        let before = slot().await;
        let claim = async || {
            storage
                .claim_event_retention_batch(EventRetentionSettings::new(3, 2, 10).unwrap())
                .await
                .unwrap()
                .unwrap()
        };
        let batch = claim().await;
        assert_eq!(batch.events().len(), 1);
        assert_eq!(batch.events()[0].id(), omitted);
        assert_eq!(claim().await, batch);
        let complete = async || {
            storage
                .complete_event_retention_batch(batch.id())
                .await
                .unwrap()
        };
        let summary = complete().await;
        assert_eq!(summary.purged_events(), 1);
        let after = slot().await;
        assert_ne!(after.source_generation(), before.source_generation());
        assert_eq!(complete().await, summary);
        assert_eq!(slot().await, after);
    }

    #[tokio::test]
    async fn acknowledgement_emits_one_actor_bound_audit_without_recursive_fanout() {
        let storage = configured().await;
        let user = storage
            .create_user(StorageUserCreate::new(
                None,
                "reviewer",
                "hash",
                None,
                None,
                EventContext::system(),
            ))
            .await
            .unwrap()
            .into_value()
            .into_parts();
        let actor = PrincipalId::new(user.id().id()).unwrap();
        let sink = storage
            .create_event_sink(
                StorageEventSinkCreate::builder("audit-test", "webhook", EventContext::system())
                    .try_build()
                    .unwrap(),
            )
            .await
            .unwrap()
            .into_value();
        let sub = storage
            .create_event_subscription(
                StorageEventSubscriptionCreate::builder(
                    EventSubscriptionScope::System,
                    sink.id(),
                    "subscription",
                    EventContext::system(),
                )
                .actions(vec![Action::Created])
                .entity_types(vec![EntityType::EventSink])
                .try_build()
                .unwrap(),
            )
            .await
            .unwrap()
            .into_value();
        let (id, principal) = {
            let state = storage.state.read().await.unwrap();
            let id = state
                .logical_identities
                .record_ref(StorageIdentityTarget::Resource {
                    kind: StorageIdentityResourceKind::EventSubscription,
                    id: sub.id().into(),
                })
                .unwrap()
                .subject()
                .unwrap()
                .record_identity()
                .unwrap()
                .resource();
            let Some(StorageIdentitySubject::Principal { identity }) = state
                .logical_identities
                .record_ref(StorageIdentityTarget::Principal(actor))
                .unwrap()
                .subject()
            else {
                panic!("Expected a principal")
            };
            (id, identity.known_identity().unwrap())
        };
        storage
            .change_lifecycle_delivery(
                id,
                Reserve {
                    scope: LifecycleDeliveryScope::System,
                },
            )
            .await
            .unwrap();
        for _ in 0..2 {
            append(&storage, json!({"kind":"system"})).await;
        }
        let settings = EventFanoutSettings::new(100, 30_000).unwrap();
        storage.process_event_fanout_batch(settings).await.unwrap();
        let before = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
        let review = LifecycleGapReview::new(
            ResourceRevision::INITIAL,
            sub.revision(),
            before.source_generation(),
            principal,
        );
        let request = LifecycleDeliveryChange::Acknowledge(LifecycleGapAcknowledgement::new(
            sub.id(),
            actor,
            before.gap_id(),
            review,
        ));
        for _ in 0..2 {
            storage
                .change_lifecycle_delivery(id, request)
                .await
                .unwrap();
        }
        assert_eq!(
            storage
                .process_event_fanout_batch(settings)
                .await
                .unwrap()
                .processed(),
            1
        );
        let after = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
        assert!(after.is_acknowledged(Utc::now()));
        assert_eq!(after.gap().unwrap().until(), before.gap().unwrap().until());
        let state = storage.state.read().await.unwrap();
        let audit = state.events.last().unwrap().as_parts().0;
        let schema: Value = serde_json::from_str(include_str!(
            "../../../../docs/contracts/lifecycle-audit/audit-event.schema.json"
        ))
        .unwrap();
        validate_json_value(&schema, &serde_json::to_value(audit).unwrap()).unwrap();
        assert_eq!(audit.actor_user_id(), Some(actor));
        assert_eq!(
            audit.metadata()["lifecycle"]["delivery"]["gap_revision"],
            "1"
        );
    }

    #[test]
    fn delivery_capacity_follows_original_scope_through_purge() {
        super::super::tests::run(async {
            let storage = configured().await;
            let (id, other, collection) = (
                ResourceIdentity::generate(),
                ResourceIdentity::generate(),
                ResourceIdentity::generate(),
            );
            let reserve = Reserve {
                scope: LifecycleDeliveryScope::System,
            };
            storage
                .change_lifecycle_delivery(id, reserve)
                .await
                .unwrap();
            storage
                .change_lifecycle_delivery(
                    other,
                    Reserve {
                        scope: LifecycleDeliveryScope::Collection {
                            collection_uuid: collection,
                        },
                    },
                )
                .await
                .unwrap();
            let first = append(&storage, json!({"kind":"system"})).await;
            append(&storage, json!({"kind":"system"})).await;
            let second = append(
                &storage,
                json!({"kind":"collection","collection_uuid":collection}),
            )
            .await;
            let batch = EventFanoutSettings::new(10, 30_000).unwrap();
            storage.process_event_fanout_batch(batch).await.unwrap();
            assert_eq!(
                storage
                    .process_event_fanout_batch(batch)
                    .await
                    .unwrap()
                    .processed(),
                0
            );
            storage
                .change_lifecycle_delivery(id, Complete { event: first })
                .await
                .unwrap();
            storage
                .change_lifecycle_delivery(other, Complete { event: second })
                .await
                .unwrap();
            assert_eq!(
                storage
                    .lifecycle_delivery_slot(id)
                    .await
                    .unwrap()
                    .unwrap()
                    .gap()
                    .unwrap()
                    .omitted(),
                Some(1)
            );
            assert!(
                storage
                    .lifecycle_delivery_slot(other)
                    .await
                    .unwrap()
                    .unwrap()
                    .gap()
                    .is_none()
            );
            storage.change_lifecycle_delivery(id, Retire).await.unwrap();
            let replacement = ResourceIdentity::generate();
            assert_eq!(
                storage
                    .change_lifecycle_delivery(replacement, reserve)
                    .await
                    .unwrap_err()
                    .kind(),
                StorageErrorKind::RateLimited
            );
            let later = Utc::now() + chrono::TimeDelta::seconds(90);
            let mut state = storage.state.write().await.unwrap();
            state.lifecycle_capacity.purge(later, 2);
            assert!(state.lifecycle_capacity.slots.contains_key(&id));
            state.lifecycle_capacity.purge(later, 1);
            drop(state);
            storage
                .change_lifecycle_delivery(replacement, reserve)
                .await
                .unwrap();
        });
    }

    #[test]
    fn malformed_original_scope_leaves_the_whole_batch_pending() {
        super::super::tests::run(async {
            let storage = configured().await;
            let id = ResourceIdentity::generate();
            storage
                .change_lifecycle_delivery(
                    id,
                    Reserve {
                        scope: LifecycleDeliveryScope::System,
                    },
                )
                .await
                .unwrap();
            let event = append(&storage, json!({"kind":"system"})).await;
            append(
                &storage,
                json!({"kind":"system","collection_uuid":ResourceIdentity::generate()}),
            )
            .await;
            let batch = EventFanoutSettings::new(10, 30_000).unwrap();
            for _ in 0..2 {
                assert_eq!(
                    storage
                        .process_event_fanout_batch(batch)
                        .await
                        .unwrap_err()
                        .kind(),
                    StorageErrorKind::Conflict
                );
                assert_eq!(
                    storage
                        .change_lifecycle_delivery(id, Complete { event })
                        .await
                        .unwrap_err()
                        .kind(),
                    StorageErrorKind::NotFound
                );
            }
        });
    }
}
