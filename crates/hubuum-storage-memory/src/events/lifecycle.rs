use super::*;
use hubuum_storage_core::{
    LifecycleDeliveryBudget, LifecycleDeliveryScope, StorageLifecycleDeliveryLimits,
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
    pub(super) fn fanout(
        &mut self,
        events: &[EventEnvelope],
        policy: Option<&StorageLifecycleDeliveryLimits>,
    ) -> Result<(), StorageError> {
        if self.slots.is_empty()
            || !events
                .iter()
                .any(|event| event.entity_type() == hubuum_events_core::EntityType::Lifecycle)
        {
            return Ok(());
        }
        let mut budget = LifecycleDeliveryBudget::new(policy, Utc::now());
        for (_, subscription) in self.rows.keys() {
            budget.charge(self.slots[subscription].scope(), 1)?;
        }
        // Stage every fallible change before publishing either the cursor or a charge.
        let mut updated = BTreeMap::new();
        let mut pending = BTreeMap::new();
        for event in events {
            let Some(scope) = LifecycleDeliveryScope::from_audit(event)? else {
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
        self.slots.extend(updated);
        self.rows.extend(pending);
        Ok(())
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
        LifecycleDeliveryChange::{Complete, Reserve, Retire},
        RuntimeSettingsStorage, StorageRuntimeSettingsAssignment, StorageRuntimeSettingsGroup,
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

    async fn append(storage: &MemoryStorage, scope: Value) -> hubuum_events_core::EventId {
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
                action: Action::Created,
                context: &EventContext::system(),
                document: AuditDocument::try_new(
                    "policy created",
                    None,
                    None,
                    json!({
                        "lifecycle":{"contract_version":1,"projection":"audit","scope":scope}
                    }),
                )
                .unwrap(),
                before_revision: None,
                after_revision: None,
            })
            .unwrap()
            .event_id()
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
