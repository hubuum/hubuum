use hubuum_domain::ResourceIdentity;
use hubuum_storage_core::StorageHistoryCollectionScope;
use hubuum_storage_core::{
    LifecycleDeliveryChange, LifecycleDeliveryContinuity, LifecycleDeliveryScope,
    LifecycleDeliverySlot,
};
mod audit_filters;
mod lifecycle;
use super::*;
use crate::event_deliveries::{rebuild_event_delivery, with_deferred_reason};
use audit_filters::AuditFilters;
use hubuum_events_core::{EventEnvelope, EventSubscriptionScope};
use hubuum_storage_core::StorageEventDeliveryDisposition;
use hubuum_storage_core::{
    EventSinkGrantAction, StorageAuditSubject, StorageAuthorizedEventSink,
    StorageEventSinkGrantChange,
};
use hubuum_storage_core::{LifecycleAuditMembership, StorageAuditPageBudget};
use hubuum_storage_core::{ProtectedErasureMembership, StorageEventDeliveryConfiguration};
use hubuum_storage_core::{StorageEventNotificationInput, StorageEventNotificationSelection};
pub(super) use lifecycle::LifecycleCapacity;
use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap};
use std::time::Instant;

#[async_trait]
impl AuditEventStorage for MemoryStorage {
    async fn read_archive_movement_membership(
        &self,
        event: uuid::Uuid,
        scope: StorageHistoryCollectionScope,
    ) -> Result<Option<LifecycleAuditMembership>, StorageError> {
        let state = match &scope {
            StorageHistoryCollectionScope::All => self.state.read_control().await,
            StorageHistoryCollectionScope::Visible(_) => self.state.read().await?,
        };
        Ok(visible_movement_member(&state, event, &scope).cloned())
    }

    async fn read_protected_erasure_membership(
        &self,
        event: uuid::Uuid,
    ) -> Result<Option<ProtectedErasureMembership>, StorageError> {
        self.state
            .read_control()
            .await
            .deletion_control
            .protected_erasure_membership(event)
            .map_err(|_| StorageError::internal("Invalid retained erasure membership identity"))
    }

    async fn list_audit_events(
        &self,
        query: StorageAuditEventListQuery,
    ) -> Result<StoragePage<StorageAuditEvent>, StorageError> {
        let state = self.state.read().await?;
        let predicate = AuditFilters::for_query(query.options())?;
        let filters = query.filters();
        let member_events = if let Some(selector) = filters.member_value() {
            let mut events = BTreeSet::new();
            if query.include_collection_less() {
                state
                    .deletion_control
                    .erasure_audit_events_for_member(selector, &mut events)
                    .map_err(|_| {
                        StorageError::internal("Invalid retained erasure membership identity")
                    })?;
            }
            for intent in state.history_lifecycle.authority().expiry().intents() {
                intent.audit_events_for_member(selector, &mut events);
            }
            events.extend(state.history_archive.movement_membership.iter().filter_map(
                |(event, membership)| {
                    membership
                        .targets()
                        .iter()
                        .any(|&target| selector.matches(target))
                        .then_some(*event)
                },
            ));
            Some(events)
        } else {
            None
        };
        let operation = filters
            .lifecycle_value()
            .and_then(|filter| filter.operation())
            .map(|id| id.to_string());
        let can_read_collection =
            |id: &CollectionId| query.accessible_collection_ids().binary_search(id).is_ok();
        let directly_visible = |recorded: &StorageAuditEvent| {
            let (event, _, _) = recorded.as_parts();
            let lifecycle = event.entity_type() == EntityType::Lifecycle;
            let Some(id) = event.collection_id() else {
                return query.include_collection_less()
                    && (!lifecycle
                        || recorded.logical_identity().is_none_or(|evidence| {
                            !evidence.references().contains_key("/collection_id")
                        }));
            };
            if !can_read_collection(&id) {
                return false;
            }
            if !lifecycle {
                return true;
            }
            let kind = StorageIdentityResourceKind::Collection;
            let captured = recorded
                .logical_identity()
                .and_then(|evidence| evidence.resource_reference("/collection_id", kind));
            let current = state
                .logical_identities
                .record_ref(StorageIdentityTarget::Resource {
                    kind,
                    id: id.into(),
                })
                .ok()
                .and_then(|evidence| evidence.subject()?.record_identity());
            captured.is_some_and(|id| current.is_some_and(|identity| identity.resource() == id))
        };
        let matches = state.events.iter().enumerate().filter(|(_, recorded)| {
            let (event, _, _) = recorded.as_parts();
            if filters
                .event_id_value()
                .is_some_and(|id| id.as_uuid() != event.event_id())
            {
                return false;
            }
            let visible = directly_visible(recorded)
                || (event.entity_type() != EntityType::Lifecycle
                    && event
                        .related_collection_ids()
                        .iter()
                        .any(can_read_collection));
            visible
                && member_events.as_ref().is_none_or(|events| {
                    event.entity_type() == EntityType::Lifecycle
                        && event.metadata()["lifecycle"]["projection"] == "audit"
                        && events.contains(&event.event_id())
                })
                && predicate.matches(recorded)
                && filters.lifecycle_value().is_none_or(|filter| {
                    let fact = &event.metadata()["lifecycle"];
                    event.entity_type() == EntityType::Lifecycle
                        && fact["projection"] == "audit"
                        && filter.name().is_none_or(|name| fact["name"] == name)
                        && operation
                            .as_deref()
                            .is_none_or(|id| fact["operation_id"] == id)
                })
                && filters
                    .involving_value()
                    .is_none_or(|subject| audit_subject_matches(subject, event))
                && filters
                    .entity_type_value()
                    .is_none_or(|value| event.entity_type() == value)
                && filters
                    .entity_id_value()
                    .is_none_or(|value| event.entity_id() == Some(value))
                && filters
                    .action_value()
                    .is_none_or(|value| event.action() == value)
                && filters
                    .actor_kind_value()
                    .is_none_or(|value| event.actor_kind() == value)
                && filters
                    .actor_user_id_value()
                    .is_none_or(|value| event.actor_user_id() == Some(value))
                && filters.initiator_user_id_value().is_none_or(|value| {
                    event
                        .provenance()
                        .initiator
                        .as_ref()
                        .map(|principal| principal.principal_id)
                        == Some(value)
                })
                && filters
                    .collection_id_value()
                    .is_none_or(|value| event.collection_id() == Some(value))
                && filters
                    .occurred_after_value()
                    .is_none_or(|value| event.occurred_at() >= value)
                && filters
                    .occurred_before_value()
                    .is_none_or(|value| event.occurred_at() <= value)
        });
        let mut sorts = query.options().sort().to_vec();
        if !sorts.iter().any(|sort| sort.field == FilterField::Id) {
            sorts.push(SortParam {
                field: FilterField::Id,
                descending: true,
            });
        }
        let ordering = sorts
            .iter()
            .map(AuditOrderField::from_sort)
            .collect::<Result<Vec<_>, _>>()?;
        // Audit ordering has at most two distinct fields. Keep each candidate's
        // key inline while scanning, including the implicit ID tie-breaker.
        let (first, second) = ordering
            .split_first()
            .expect("the ID tie-breaker is present");
        let second = second.first();
        let boundary = query
            .options()
            .cursor_values(&sorts)
            .map_err(|error| StorageError::invalid_input(error.to_string()))?
            .map(|values| -> Result<_, StorageError> {
                let first_value = first.cursor(&values[0])?;
                let second_value = second
                    .zip(values.get(1))
                    .map(|(field, value)| field.cursor(value))
                    .transpose()?;
                Ok((first_value, second_value))
            })
            .transpose()?;
        let limit = query.page_candidate_limit();
        let mut selected = BinaryHeap::new();
        let mut total = 0_i64;
        for (index, recorded) in matches {
            if query.options().include_total() {
                total = StorageAuditEventListQuery::check_exact_total(total + 1)?;
            }
            let event = recorded.as_parts().0;
            let key = (
                first.position(event),
                second.map(|field| field.position(event)),
            );
            if boundary.as_ref().is_some_and(|cursor| &key <= cursor) {
                continue;
            }
            selected.push((key, index));
            if selected.len() > limit {
                selected.pop();
            }
        }
        StorageAuditEventListQuery::check_exact_total(selected.len() as i64)?;
        let mut budget = StorageAuditPageBudget::default();
        let rows = selected
            .into_sorted_vec()
            .into_iter()
            .map(|(_, index)| {
                let recorded = &state.events[index];
                let (event, before_revision, after_revision) = recorded.as_parts();
                let direct = directly_visible(recorded);
                budget.charge_recorded(recorded, direct)?;
                if direct {
                    return Ok(recorded.clone());
                }
                let evidence = recorded.logical_identity().expect("stored event identity");
                Ok(StorageAuditEvent::new(
                    event.clone_without_payloads(),
                    before_revision,
                    after_revision,
                )
                .with_logical_identity(evidence.clone()))
            })
            .collect::<Result<Vec<_>, StorageError>>()?;
        StoragePage::try_new(rows, query.options().include_total().then_some(total))
            .map_err(invalid_contract_value)
    }
}

#[derive(Clone, Copy)]
enum AuditOrderField {
    Id { descending: bool },
    OccurredAt { descending: bool },
}

#[derive(Eq, Ord, PartialEq, PartialOrd)]
enum AuditOrderValue {
    Id(i64),
    ReverseId(Reverse<i64>),
    Time(chrono::NaiveDateTime),
    ReverseTime(Reverse<chrono::NaiveDateTime>),
}

impl AuditOrderField {
    fn from_sort(sort: &SortParam) -> Result<Self, StorageError> {
        let descending = sort.descending;
        match sort.field {
            FilterField::Id => Ok(Self::Id { descending }),
            FilterField::OccurredAt => Ok(Self::OccurredAt { descending }),
            _ => Err(StorageError::invalid_input(format!(
                "Field '{}' is not orderable for events",
                sort.field
            ))),
        }
    }

    fn position(self, event: &EventEnvelope) -> AuditOrderValue {
        match self {
            Self::Id { descending } => AuditOrderValue::id(event.id().get(), descending),
            Self::OccurredAt { descending } => {
                AuditOrderValue::time(event.occurred_at().naive_utc(), descending)
            }
        }
    }

    fn cursor(self, value: &CursorValue) -> Result<AuditOrderValue, StorageError> {
        match (self, value) {
            (Self::Id { descending }, CursorValue::Integer(id)) => {
                Ok(AuditOrderValue::id(*id, descending))
            }
            (Self::OccurredAt { descending }, CursorValue::DateTime(at)) => {
                Ok(AuditOrderValue::time(*at, descending))
            }
            _ => Err(StorageError::invalid_input(
                "Invalid audit event cursor value",
            )),
        }
    }
}

impl AuditOrderValue {
    fn id(value: i64, descending: bool) -> Self {
        if descending {
            Self::ReverseId(Reverse(value))
        } else {
            Self::Id(value)
        }
    }

    fn time(value: chrono::NaiveDateTime, descending: bool) -> Self {
        if descending {
            Self::ReverseTime(Reverse(value))
        } else {
            Self::Time(value)
        }
    }
}

fn audit_subject_matches(subject: StorageAuditSubject, event: &EventEnvelope) -> bool {
    let (entity_type, id, relation_type, endpoint_keys) = match subject {
        StorageAuditSubject::Class(id) => (
            EntityType::Class,
            id.id(),
            EntityType::ClassRelation,
            ["from_class_id", "to_class_id"],
        ),
        StorageAuditSubject::Object(id) => (
            EntityType::Object,
            id.id(),
            EntityType::ObjectRelation,
            ["from_object_id", "to_object_id"],
        ),
    };
    (event.entity_type() == entity_type && event.entity_id().map(EventEntityId::get) == Some(id))
        || (event.entity_type() == relation_type
            && endpoint_keys.iter().any(|key| {
                event
                    .metadata()
                    .get(key)
                    .and_then(serde_json::Value::as_i64)
                    == Some(i64::from(id))
            }))
}

#[async_trait]
impl EventConfigurationStorage for MemoryStorage {
    async fn resolve_event_sink_use(
        &self,
        collection_id: CollectionId,
        sink_id: EventSinkId,
    ) -> Result<StorageAuthorizedEventSink, StorageError> {
        let state = self.state.read().await?;
        let sink = state
            .event_sinks
            .get(&sink_id.id())
            .cloned()
            .ok_or_else(|| StorageError::not_found("Event sink was not found"))?;
        StorageAuthorizedEventSink::try_new(
            collection_id,
            sink,
            state
                .event_sink_grants
                .contains(&(sink_id.id(), collection_id.id())),
        )
    }
    async fn list_event_sink_collections(
        &self,
        sink_id: EventSinkId,
    ) -> Result<Vec<CollectionId>, StorageError> {
        let state = self.state.read().await?;
        if !state.event_sinks.contains_key(&sink_id.id()) {
            return Err(StorageError::not_found("Event sink was not found"));
        }
        state
            .event_sink_grants
            .iter()
            .filter(|(sink, _)| *sink == sink_id.id())
            .map(|(_, collection)| {
                CollectionId::new(*collection)
                    .map_err(|error| StorageError::backend_failure(error.to_string()))
            })
            .collect()
    }
    async fn change_event_sink_grant(
        &self,
        request: StorageEventSinkGrantChange,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        let mut state = self.state.write().await?;
        let sink = state
            .event_sinks
            .get(&request.sink_id().id())
            .ok_or_else(|| StorageError::not_found("Event sink was not found"))?;
        if sink.collection_id().is_some() {
            return Err(StorageError::invalid_input(
                "Collection-owned sinks cannot be shared with other collections",
            ));
        }
        if !state
            .collections
            .contains_key(&request.collection_id().id())
        {
            return Err(StorageError::not_found("Collection was not found"));
        }
        let key = (request.sink_id().id(), request.collection_id().id());
        let grant = request.action() == EventSinkGrantAction::Grant;
        if state.event_sink_grants.contains(&key) == grant {
            return Ok(StorageMutationOutcome::unchanged(()));
        }
        let document = AuditDocument::try_new(
            "Event sink collection grant changed",
            None,
            None,
            serde_json::json!({
                "sink_id": request.sink_id().id(),
                "collection_id": request.collection_id().id(),
                "granted": request.action() == EventSinkGrantAction::Grant,
            }),
        )
        .map_err(|error| StorageError::internal(error.to_string()))?;
        let receipt = append_memory_event!(
            state,
            EntityType::EventSink,
            request.sink_id().id(),
            None,
            Some(request.collection_id()),
            Action::Updated,
            request.event_context(),
            document,
            None,
            None,
        )?;
        if grant {
            state.store_sink_grant(request.sink_id(), request.collection_id());
        } else {
            state.event_sink_grants.remove(&key);
        }
        Ok(StorageMutationOutcome::committed((), receipt))
    }

    async fn count_enabled_event_sinks(&self) -> Result<i64, StorageError> {
        i64::try_from(
            self.state
                .read()
                .await?
                .event_sinks
                .values()
                .filter(|sink| sink.enabled())
                .count(),
        )
        .map_err(|_| StorageError::internal("event sink count does not fit i64"))
    }

    async fn list_event_sinks(
        &self,
        query: StorageEventSinkListQuery,
    ) -> Result<StoragePage<StorageEventSink>, StorageError> {
        let state = self.state.read().await?;
        page(
            state
                .event_sinks
                .values()
                .filter(|sink| {
                    query.collection_id().is_none_or(|collection| {
                        memory_sink_allowed(&state, collection.into(), sink.id())
                    })
                })
                .cloned()
                .collect(),
            query.options(),
        )
    }

    async fn get_event_sink(&self, sink_id: EventSinkId) -> Result<StorageEventSink, StorageError> {
        self.state
            .read()
            .await?
            .event_sinks
            .get(&sink_id.id())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!("Event sink {} was not found", sink_id.id()))
            })
    }

    async fn create_event_sink(
        &self,
        request: StorageEventSinkCreate,
    ) -> Result<StorageMutationOutcome<StorageEventSink>, StorageError> {
        let mut state = self.state.write().await?;
        if request
            .collection_id()
            .is_some_and(|id| !state.collections.contains_key(&id.id()))
        {
            return Err(StorageError::not_found("Collection was not found"));
        }

        if state
            .event_sinks
            .values()
            .any(|sink| sink.name() == request.name())
        {
            return Err(StorageError::conflict(format!(
                "Event sink '{}' already exists",
                request.name()
            )));
        }
        let id = EventSinkId::new(state.event_sink_ids.next()?)
            .map_err(|error| StorageError::internal(error.to_string()))?;
        let now = Utc::now();
        let sink = StorageEventSink::builder(
            id,
            request.name(),
            request.kind(),
            now,
            now,
            ResourceRevision::INITIAL,
        )
        .collection_id(request.collection_id())
        .configuration(request.configuration().clone())
        .delivery_policy(request.delivery_policy())
        .secret_ref(request.secret_ref().map(ToOwned::to_owned))
        .enabled(request.enabled())
        .try_build()
        .map_err(invalid_contract_value)?;
        let receipt = append_memory_scoped_simple_event!(
            state,
            EntityType::EventSink,
            id.id(),
            Some(sink.name()),
            sink.collection_id(),
            Action::Created,
            request.event_context(),
            format!("Event sink '{}' created", sink.name()),
        )?;
        state.event_sink_ids.observe(id.id());
        state.store_event_sink(id.id(), sink.clone());
        Ok(StorageMutationOutcome::committed(sink, receipt))
    }

    async fn update_event_sink(
        &self,
        request: StorageEventSinkUpdate,
    ) -> Result<StorageMutationOutcome<StorageEventSink>, StorageError> {
        let mut state = self.state.write().await?;
        let current = state
            .event_sinks
            .get(&request.id().id())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!("Event sink {} was not found", request.id().id()))
            })?;
        let name = request.name_value().unwrap_or(current.name());
        let kind = request.kind_value().unwrap_or(current.kind());
        let configuration = request
            .configuration_value()
            .unwrap_or(current.configuration())
            .clone();
        let secret_ref = request.secret_ref_value().map_or_else(
            || current.secret_ref().map(ToOwned::to_owned),
            |value| value.map(ToOwned::to_owned),
        );
        let enabled = request.enabled_value().unwrap_or(current.enabled());
        if name == current.name()
            && kind == current.kind()
            && configuration == *current.configuration()
            && request
                .delivery_policy()
                .is_none_or(|value| value == current.delivery_policy())
            && secret_ref.as_deref() == current.secret_ref()
            && enabled == current.enabled()
        {
            return Ok(StorageMutationOutcome::unchanged(current));
        }
        if state
            .event_sinks
            .values()
            .any(|sink| sink.id() != request.id() && sink.name() == name)
        {
            return Err(StorageError::conflict(format!(
                "Event sink '{name}' already exists"
            )));
        }
        let sink = StorageEventSink::builder(
            current.id(),
            name,
            kind,
            current.created_at(),
            Utc::now(),
            current
                .revision()
                .checked_advance()
                .map_err(|error| StorageError::internal(error.to_string()))?,
        )
        .collection_id(current.collection_id())
        .configuration(configuration)
        .delivery_policy(
            request
                .delivery_policy()
                .unwrap_or(current.delivery_policy()),
        )
        .secret_ref(secret_ref)
        .enabled(enabled)
        .try_build()
        .map_err(invalid_contract_value)?;
        let mut schedule = None;
        let mut deliveries = Vec::new();
        if sink.delivery_policy() != current.delivery_policy() {
            let now = Utc::now();
            if let Some(&(next, blocked)) = state.event_sink_schedule.get(&sink.id().id()) {
                let next = match (
                    current.delivery_policy().min_interval_ms(),
                    sink.delivery_policy().min_interval_ms(),
                ) {
                    (Some(old), Some(new)) => {
                        next + chrono::Duration::milliseconds(new as i64 - old as i64)
                    }
                    _ => now,
                };
                schedule = Some((next, blocked));
                let eligible = next.max(blocked).max(now);
                let reason = if blocked > now {
                    Some("provider_rate")
                } else if next > now {
                    Some("configured_rate")
                } else {
                    None
                };
                let subscriptions = state
                    .event_subscriptions
                    .values()
                    .filter(|subscription| subscription.sink_id() == sink.id())
                    .map(|subscription| subscription.id())
                    .collect::<std::collections::HashSet<_>>();
                deliveries = state.event_deliveries.rescheduled_deferred(
                    &subscriptions,
                    eligible,
                    reason,
                )?;
            }
        }
        let receipt = append_memory_scoped_simple_event!(
            state,
            EntityType::EventSink,
            sink.id().id(),
            Some(sink.name()),
            sink.collection_id(),
            Action::Updated,
            request.event_context(),
            format!("Event sink '{}' updated", sink.name()),
        )?;
        if let Some(schedule) = schedule {
            state.event_sink_schedule.insert(sink.id().id(), schedule);
        }
        for delivery in deliveries {
            state.store_event_delivery(delivery);
        }
        state.store_event_sink(sink.id().id(), sink.clone());
        Ok(StorageMutationOutcome::committed(sink, receipt))
    }

    async fn delete_event_sink(
        &self,
        request: StorageEventSinkDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        let mut state = self.state.write().await?;
        if state
            .event_subscriptions
            .values()
            .any(|subscription| subscription.sink_id() == request.id())
        {
            return Err(StorageError::conflict("Event sink still has subscriptions"));
        }
        let sink = state
            .event_sinks
            .get(&request.id().id())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!("Event sink {} was not found", request.id().id()))
            })?;
        let receipt = append_memory_scoped_simple_event!(
            state,
            EntityType::EventSink,
            sink.id().id(),
            Some(sink.name()),
            sink.collection_id(),
            Action::Deleted,
            request.event_context(),
            format!("Event sink '{}' deleted", sink.name()),
        )?;
        state.event_sinks.remove(&request.id().id());
        state.event_sink_schedule.remove(&request.id().id());
        state
            .event_sink_grants
            .retain(|(sink, _)| *sink != request.id().id());
        Ok(StorageMutationOutcome::committed((), receipt))
    }

    async fn list_event_subscriptions(
        &self,
        query: StorageEventSubscriptionListQuery,
    ) -> Result<StoragePage<StorageEventSubscription>, StorageError> {
        let rows = self
            .state
            .read()
            .await?
            .event_subscriptions
            .values()
            .filter(|subscription| subscription.scope() == query.scope())
            .cloned()
            .collect();
        page(rows, query.options())
    }

    async fn get_event_subscription(
        &self,
        scope: EventSubscriptionScope,
        subscription_id: EventSubscriptionId,
    ) -> Result<StorageEventSubscription, StorageError> {
        self.state
            .read()
            .await?
            .event_subscriptions
            .get(&subscription_id.id())
            .filter(|subscription| subscription.scope() == scope)
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!(
                    "Event subscription {} was not found in scope {:?}",
                    subscription_id.id(),
                    scope
                ))
            })
    }

    async fn create_event_subscription(
        &self,
        request: StorageEventSubscriptionCreate,
    ) -> Result<StorageMutationOutcome<StorageEventSubscription>, StorageError> {
        let mut state = self.state.write().await?;
        if let Some(id) = request.scope().collection_id()
            && !state.collections.contains_key(&id.id())
        {
            return Err(StorageError::not_found("Collection was not found"));
        }
        if !state.event_sinks.contains_key(&request.sink_id().id()) {
            return Err(StorageError::not_found(format!(
                "Event sink {} was not found",
                request.sink_id().id()
            )));
        }
        ensure_memory_sink_allowed(&state, request.scope(), request.sink_id())?;
        if state.event_subscriptions.values().any(|subscription| {
            subscription.scope() == request.scope() && subscription.name() == request.name()
        }) {
            return Err(StorageError::conflict(format!(
                "Event subscription '{}' already exists",
                request.name()
            )));
        }
        let id = EventSubscriptionId::new(state.event_subscription_ids.next()?)
            .map_err(|error| StorageError::internal(error.to_string()))?;
        let now = Utc::now();
        let subscription = StorageEventSubscription::builder(
            id,
            request.scope(),
            request.sink_id(),
            request.name(),
            now,
            now,
            ResourceRevision::INITIAL,
        )
        .description(request.description())
        .entity_types(request.entity_types().to_vec())
        .actions(request.actions().to_vec())
        .filter(request.filter().clone())
        .routing(request.routing().clone())
        .enabled(request.enabled())
        .try_build()
        .map_err(invalid_contract_value)?;
        let receipt = append_memory_scoped_simple_event!(
            state,
            EntityType::EventSubscription,
            id.id(),
            Some(subscription.name()),
            subscription.scope().collection_id(),
            Action::Created,
            request.event_context(),
            format!("Event subscription '{}' created", subscription.name()),
        )?;
        state.event_subscription_ids.observe(id.id());
        state.store_event_subscription(id.id(), subscription.clone());
        Ok(StorageMutationOutcome::committed(subscription, receipt))
    }

    async fn update_event_subscription(
        &self,
        request: StorageEventSubscriptionUpdate,
    ) -> Result<StorageMutationOutcome<StorageEventSubscription>, StorageError> {
        let mut state = self.state.write().await?;
        let current = state
            .event_subscriptions
            .get(&request.id().id())
            .filter(|subscription| subscription.scope() == request.scope())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!(
                    "Event subscription {} was not found in scope {:?}",
                    request.id().id(),
                    request.scope()
                ))
            })?;
        let sink_id = request.sink_id_value().unwrap_or(current.sink_id());
        if !state.event_sinks.contains_key(&sink_id.id()) {
            return Err(StorageError::not_found(format!(
                "Event sink {} was not found",
                sink_id.id()
            )));
        }
        ensure_memory_sink_allowed(&state, request.scope(), sink_id)?;
        let name = request.name_value().unwrap_or(current.name());
        let description = request.description_value().unwrap_or(current.description());
        let entity_types = request
            .entity_types_value()
            .unwrap_or(current.entity_types());
        let actions = request.actions_value().unwrap_or(current.actions());
        let filter = request.filter_value().unwrap_or(current.filter());
        let routing = request.routing_value().unwrap_or(current.routing());
        let enabled = request.enabled_value().unwrap_or(current.enabled());
        let subscription = StorageEventSubscription::builder(
            current.id(),
            current.scope(),
            sink_id,
            name,
            current.created_at(),
            Utc::now(),
            current
                .revision()
                .checked_advance()
                .map_err(|error| StorageError::internal(error.to_string()))?,
        )
        .description(description)
        .entity_types(entity_types.to_vec())
        .actions(actions.to_vec())
        .filter(filter.clone())
        .routing(routing.clone())
        .enabled(enabled)
        .try_build()
        .map_err(invalid_contract_value)?;
        let receipt = append_memory_scoped_simple_event!(
            state,
            EntityType::EventSubscription,
            subscription.id().id(),
            Some(subscription.name()),
            subscription.scope().collection_id(),
            Action::Updated,
            request.event_context(),
            format!("Event subscription '{}' updated", subscription.name()),
        )?;
        state.store_event_subscription(subscription.id().id(), subscription.clone());
        Ok(StorageMutationOutcome::committed(subscription, receipt))
    }

    async fn delete_event_subscription(
        &self,
        request: StorageEventSubscriptionDelete,
    ) -> Result<StorageMutationOutcome<()>, StorageError> {
        let mut state = self.state.write().await?;
        let subscription = state
            .event_subscriptions
            .get(&request.id().id())
            .filter(|subscription| subscription.scope() == request.scope())
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!(
                    "Event subscription {} was not found in scope {:?}",
                    request.id().id(),
                    request.scope()
                ))
            })?;
        let receipt = append_memory_scoped_simple_event!(
            state,
            EntityType::EventSubscription,
            subscription.id().id(),
            Some(subscription.name()),
            subscription.scope().collection_id(),
            Action::Deleted,
            request.event_context(),
            format!("Event subscription '{}' deleted", subscription.name()),
        )?;
        state.event_subscriptions.remove(&subscription.id().id());
        state
            .event_deliveries
            .remove_where(|delivery| delivery.subscription_id() == subscription.id());
        Ok(StorageMutationOutcome::committed((), receipt))
    }
}

#[async_trait]
impl EventDeliveryAdministrationStorage for MemoryStorage {
    async fn load_event_notification(
        &self,
        selection: StorageEventNotificationSelection,
    ) -> Result<StorageEventNotificationInput, StorageError> {
        let state = self.state.read().await?;
        let (sink, subscription, event) = memory_notification(&state, selection)?;
        if event.entity_type() == EntityType::Lifecycle {
            let collection = subscription.scope().collection_id().ok_or_else(|| {
                StorageError::invalid_input("Lifecycle notification preview unavailable")
            })?;
            ensure_memory_sink_allowed(&state, subscription.scope(), sink.id())?;
            if StorageEventNotificationInput::uses_archive_request_scope(&event) {
                let current = state
                    .collections
                    .get(&collection.id())
                    .and_then(|_| {
                        state
                            .logical_identities
                            .record_ref(StorageIdentityTarget::Resource {
                                kind: StorageIdentityResourceKind::Collection,
                                id: collection.into(),
                            })
                            .ok()?
                            .subject()?
                            .record_identity()
                    })
                    .ok_or_else(|| {
                        StorageError::invalid_input("Lifecycle notification preview unavailable")
                    })?;
                return StorageEventNotificationInput::for_archive_request_preview(
                    sink,
                    subscription,
                    &event,
                    current.resource(),
                );
            }
            let member = visible_movement_member(
                &state,
                event.event_id(),
                &StorageHistoryCollectionScope::Visible(vec![collection]),
            )
            .ok_or_else(|| {
                StorageError::invalid_input("Lifecycle notification preview unavailable")
            })?;
            return StorageEventNotificationInput::for_movement_preview(
                sink,
                subscription,
                &event,
                member,
            );
        }
        StorageEventNotificationInput::try_new(sink, subscription, event)
    }
    async fn enqueue_event_notification_test(
        &self,
        selection: StorageEventNotificationSelection,
        context: EventContext,
    ) -> Result<StorageMutationOutcome<StorageEventDelivery>, StorageError> {
        let mut state = self.state.write().await?;
        let (sink, subscription, event) = memory_notification(&state, selection)?;
        let input = StorageEventNotificationInput::try_new(sink, subscription, event)?;
        let id = EventDeliveryId::new(state.delivery_ids.next()?)
            .map_err(|e| StorageError::internal(e.to_string()))?;
        let now = Utc::now();
        let delivery = StorageEventDelivery::builder(
            id,
            input.event().id(),
            selection.subscription_id(),
            EventDeliveryStatus::Pending,
            now,
            now,
            now,
        )
        .purpose(EventDeliveryPurpose::Test)
        .try_build()
        .map_err(invalid_contract_value)?;
        let document = AuditDocument::try_new(
            "Event sink test requested",
            None,
            None,
            serde_json::json!({
                "delivery_id": id.id(),
                "subscription_id": selection.subscription_id().id(),
                "source_event_id": selection.event_id(),
                "purpose": "test",
            }),
        )
        .map_err(|error| StorageError::internal(error.to_string()))?;
        let receipt = append_memory_event!(
            state,
            EntityType::EventSink,
            selection.sink_id().id(),
            Some(input.sink().name()),
            None,
            Action::Invoked,
            &context,
            document,
            None,
            None,
        )?;
        state.delivery_ids.observe(id.id());
        state.store_event_delivery(delivery.clone());
        Ok(StorageMutationOutcome::committed(delivery, receipt))
    }

    async fn list_event_deliveries(
        &self,
        query: StorageEventDeliveryListQuery,
    ) -> Result<StoragePage<StorageEventDelivery>, StorageError> {
        let state = self.state.read().await?;
        let rows = state
            .event_deliveries
            .values()
            .filter(|delivery| {
                query
                    .subscription_id_value()
                    .is_none_or(|id| delivery.subscription_id() == id)
            })
            .cloned()
            .collect();
        page(rows, query.options())
    }

    async fn get_event_delivery(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        self.state
            .read()
            .await?
            .event_deliveries
            .get(delivery_id)
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!(
                    "Event delivery {} was not found",
                    delivery_id.id()
                ))
            })
    }

    async fn release_event_delivery_for_retry(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        let mut state = self.state.write().await?;
        let current = state
            .event_deliveries
            .get(delivery_id)
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!(
                    "Event delivery {} was not found",
                    delivery_id.id()
                ))
            })?;
        if !matches!(
            current.status(),
            EventDeliveryStatus::Failed | EventDeliveryStatus::Dead
        ) {
            return Err(StorageError::not_found("No failed or dead event delivery"));
        }
        if !memory_delivery_allowed(&state, &current) {
            return Err(StorageError::permission_denied(
                "Delivery destination is unavailable for retry",
            ));
        }
        let delivery = rebuild_event_delivery(
            &current,
            EventDeliveryStatus::Pending,
            current.attempts(),
            Utc::now(),
            None,
            None,
        )?;
        state.store_event_delivery(delivery.clone());
        Ok(delivery)
    }

    async fn mark_event_delivery_dead(
        &self,
        delivery_id: EventDeliveryId,
    ) -> Result<StorageEventDelivery, StorageError> {
        let mut state = self.state.write().await?;
        let current = state
            .event_deliveries
            .get(delivery_id)
            .cloned()
            .ok_or_else(|| {
                StorageError::not_found(format!(
                    "Event delivery {} was not found",
                    delivery_id.id()
                ))
            })?;
        if current.status() == EventDeliveryStatus::Succeeded {
            return Err(StorageError::conflict(
                "A succeeded event delivery cannot be marked dead",
            ));
        }
        let delivery = rebuild_event_delivery(
            &current,
            EventDeliveryStatus::Dead,
            current.attempts(),
            current.next_attempt_at(),
            Some("Marked dead by an administrator".to_string()),
            None,
        )?;
        state.store_event_delivery(delivery.clone());
        Ok(delivery)
    }
}

#[async_trait]
impl EventDeliveryWorkerStorage for MemoryStorage {
    async fn claim_event_delivery_batch(
        &self,
        settings: hubuum_domain::EventDeliverySettings,
    ) -> Result<StorageEventDeliveryBatch, StorageError> {
        let mut state = self.state.write().await?;
        if !state
            .application_control
            .is_released_for(&state.deletion_control)
        {
            return Ok(StorageEventDeliveryBatch::new(Vec::new(), None));
        }
        let now = Utc::now();
        let locked_until = settings
            .lock_deadline(now.naive_utc())
            .map(|value| DateTime::from_naive_utc_and_offset(value, Utc))
            .ok_or_else(|| StorageError::internal("event delivery lock deadline overflowed"))?;
        let mut candidates = state
            .event_deliveries
            .values()
            .filter(|delivery| {
                (matches!(
                    delivery.status(),
                    EventDeliveryStatus::Pending | EventDeliveryStatus::Failed
                ) && delivery.next_attempt_at() <= now)
                    || (delivery.status() == EventDeliveryStatus::InFlight
                        && delivery
                            .locked_until()
                            .is_some_and(|deadline| deadline < now))
            })
            .cloned()
            .collect::<Vec<_>>();
        candidates.sort_by_key(|delivery| (delivery.next_attempt_at(), delivery.id().id()));
        let mut spaced_sinks = std::collections::HashSet::new();
        candidates.retain(|delivery| {
            let sink = state
                .event_subscriptions
                .get(&delivery.subscription_id().id())
                .and_then(|subscription| state.event_sinks.get(&subscription.sink_id().id()));
            sink.is_none_or(|sink| {
                sink_delivery_deadline(&state, sink).is_none_or(|deadline| deadline <= now)
                    && (sink.delivery_policy().min_interval_ms().is_none()
                        || spaced_sinks.insert(sink.id()))
            })
        });
        candidates.truncate(settings.batch_size());
        let mut work = Vec::with_capacity(candidates.len());
        for current in candidates {
            let attempts = current.attempts();
            let token = Uuid::new_v4();
            let delivery = rebuild_event_delivery(
                &current,
                EventDeliveryStatus::InFlight,
                attempts,
                current.next_attempt_at(),
                None,
                Some(locked_until),
            )?;
            let envelope = state
                .events
                .iter()
                .map(|recorded| recorded.as_parts().0)
                .find(|event| event.id() == delivery.event_id())
                .cloned()
                .ok_or_else(|| StorageError::internal("event delivery event is missing"))?;
            let subscription = state
                .event_subscriptions
                .get(&delivery.subscription_id().id())
                .ok_or_else(|| StorageError::internal("event delivery subscription is missing"))?;
            let sink = state
                .event_sinks
                .get(&subscription.sink_id().id())
                .ok_or_else(|| StorageError::internal("event delivery sink is missing"))?;
            let claim = StorageEventDeliveryClaim::try_new(delivery.id(), attempts, token)
                .map_err(invalid_contract_value)?
                .with_configuration(StorageEventDeliveryConfiguration::new(
                    sink.id(),
                    sink.revision(),
                    subscription.revision(),
                ));
            let envelope = envelope.for_subscription_scope(subscription.scope());
            let delivery_subscription = StorageEventDeliverySubscription::try_new(
                subscription.id(),
                subscription.name(),
                subscription.routing().clone(),
            )
            .map_err(invalid_contract_value)?
            .for_test(current.purpose() == hubuum_domain::EventDeliveryPurpose::Test);
            let delivery_sink = StorageEventDeliverySink::try_new(
                sink.id(),
                sink.name(),
                sink.kind(),
                sink.configuration().clone(),
                sink.secret_ref().map(ToOwned::to_owned),
            )
            .map_err(invalid_contract_value)?;
            state.event_deliveries.store_claimed(delivery, token);
            work.push(StorageEventDeliveryWorkItem::new(
                claim,
                envelope,
                delivery_subscription,
                delivery_sink,
            ));
        }
        let next_wakeup_in = if work.is_empty() {
            state
                .event_deliveries
                .values()
                .filter_map(|delivery| {
                    let deadline = match delivery.status() {
                        EventDeliveryStatus::Pending | EventDeliveryStatus::Failed => {
                            delivery.next_attempt_at()
                        }
                        EventDeliveryStatus::InFlight => delivery.locked_until()?,
                        _ => return None,
                    };
                    let sink = state
                        .event_subscriptions
                        .get(&delivery.subscription_id().id())
                        .and_then(|subscription| {
                            state.event_sinks.get(&subscription.sink_id().id())
                        })?;
                    let deadline = sink_delivery_deadline(&state, sink)
                        .map_or(deadline, |eligible| deadline.max(eligible));
                    (deadline > now).then_some(deadline)
                })
                .min()
                .and_then(|deadline| (deadline - now).to_std().ok())
        } else {
            None
        };
        Ok(StorageEventDeliveryBatch::new(work, next_wakeup_in))
    }

    async fn begin_event_delivery(
        &self,
        claim: &StorageEventDeliveryClaim,
    ) -> Result<Option<StorageEventDeliveryLease>, StorageError> {
        let check_started = Instant::now();
        let mut state = self.state.write().await?;
        let Ok(delivery) = state.event_deliveries.claimed(claim).cloned() else {
            return Ok(None);
        };
        let now = Utc::now();
        let Some(remaining) = delivery
            .locked_until()
            .and_then(|deadline| (deadline - now).to_std().ok())
        else {
            return Ok(None);
        };
        let sink_id = state
            .event_subscriptions
            .get(&delivery.subscription_id().id())
            .ok_or_else(|| StorageError::not_found("Subscription was removed"))?
            .sink_id()
            .id();
        let subscription = state
            .event_subscriptions
            .get(&delivery.subscription_id().id())
            .ok_or_else(|| StorageError::not_found("Subscription was removed"))?;
        let sink = state
            .event_sinks
            .get(&sink_id)
            .ok_or_else(|| StorageError::not_found("Sink was removed"))?;
        let allowed = memory_delivery_allowed(&state, &delivery);
        let unchanged = claim.configuration().is_some_and(|configuration| {
            configuration
                == StorageEventDeliveryConfiguration::new(
                    sink.id(),
                    sink.revision(),
                    subscription.revision(),
                )
        });
        if !allowed || !unchanged {
            let rejected = rebuild_event_delivery(
                &delivery,
                if allowed {
                    EventDeliveryStatus::Pending
                } else {
                    EventDeliveryStatus::Dead
                },
                delivery.attempts(),
                now,
                (!allowed).then(|| "Sink use revoked or destination disabled".to_string()),
                None,
            )?;
            state.store_event_delivery(rejected);
            return Ok(None);
        }
        let interval = state
            .event_sinks
            .get(&sink_id)
            .ok_or_else(|| StorageError::not_found("Sink was removed"))?
            .delivery_policy()
            .min_interval_ms()
            .unwrap_or(0);
        let (next, blocked) = state
            .event_sink_schedule
            .get(&sink_id)
            .copied()
            .unwrap_or((now, now));
        let next = if interval == 0 { now } else { next };
        if next.max(blocked) > now {
            let deferred = rebuild_event_delivery(
                &delivery,
                EventDeliveryStatus::Pending,
                delivery.attempts(),
                next.max(blocked),
                None,
                None,
            )?;
            let deferred = with_deferred_reason(
                &deferred,
                Some(
                    if blocked > now {
                        "provider_rate"
                    } else {
                        "configured_rate"
                    }
                    .to_string(),
                ),
            )?;
            state.store_event_delivery(deferred);
            return Ok(None);
        }
        state.event_sink_schedule.insert(
            sink_id,
            (
                now + chrono::Duration::milliseconds(interval as i64),
                blocked,
            ),
        );
        let admitted = with_deferred_reason(&delivery, None)?;
        state
            .event_deliveries
            .store_claimed(admitted, claim.token());
        StorageEventDeliveryLease::try_new(claim.clone(), check_started, remaining)
            .map(Some)
            .map_err(invalid_contract_value)
    }

    async fn finish_event_delivery(
        &self,
        claim: &StorageEventDeliveryClaim,
        disposition: StorageEventDeliveryDisposition,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write().await?;
        let now = Utc::now();
        let current = state.event_deliveries.claimed(claim)?.clone();
        if current
            .locked_until()
            .is_none_or(|deadline| deadline <= now)
        {
            return Err(StorageError::conflict("Event delivery claim is stale"));
        }
        let updated = match disposition {
            StorageEventDeliveryDisposition::Permanent(error) => rebuild_event_delivery(
                &current,
                EventDeliveryStatus::Dead,
                current.attempts() + 1,
                now,
                Some(error),
                None,
            )?,
            StorageEventDeliveryDisposition::RateLimited(delay) => {
                let until = now
                    .checked_add_signed(
                        chrono::Duration::from_std(delay)
                            .map_err(|_| StorageError::invalid_input("Cooldown overflow"))?,
                    )
                    .ok_or_else(|| StorageError::invalid_input("Cooldown overflow"))?;
                let sink_id = state
                    .event_subscriptions
                    .get(&current.subscription_id().id())
                    .ok_or_else(|| StorageError::not_found("Subscription was removed"))?
                    .sink_id()
                    .id();
                let schedule = state
                    .event_sink_schedule
                    .entry(sink_id)
                    .or_insert((now, now));
                schedule.1 = schedule.1.max(until);
                let updated = rebuild_event_delivery(
                    &current,
                    EventDeliveryStatus::Pending,
                    current.attempts(),
                    until,
                    None,
                    None,
                )?;
                with_deferred_reason(&updated, Some("provider_rate".to_string()))?
            }
        };
        state.store_event_delivery(updated);
        Ok(())
    }

    async fn mark_event_delivery_succeeded(
        &self,
        claim: &StorageEventDeliveryClaim,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write().await?;
        let current = state.event_deliveries.claimed_attempt(claim)?;
        let delivery = rebuild_event_delivery(
            current,
            EventDeliveryStatus::Succeeded,
            current.attempts(),
            current.next_attempt_at(),
            None,
            None,
        )?;
        state.store_event_delivery(delivery);
        Ok(())
    }

    async fn mark_event_delivery_failed(
        &self,
        claim: &StorageEventDeliveryClaim,
        settings: hubuum_domain::EventDeliverySettings,
        error: &str,
    ) -> Result<(), StorageError> {
        let mut state = self.state.write().await?;
        let current = state.event_deliveries.claimed_attempt(claim)?;
        let attempts = current.attempts() + 1;
        let exhausted = attempts >= settings.max_attempts();
        let status = if exhausted {
            EventDeliveryStatus::Dead
        } else {
            EventDeliveryStatus::Failed
        };
        let next_attempt_at = settings
            .retry_deadline(Utc::now().naive_utc(), attempts)
            .map(|value| DateTime::from_naive_utc_and_offset(value, Utc))
            .ok_or_else(|| StorageError::internal("event retry deadline overflowed"))?;
        let delivery = rebuild_event_delivery(
            current,
            status,
            attempts,
            next_attempt_at,
            Some(error.to_string()),
            None,
        )?;
        state.store_event_delivery(delivery);
        Ok(())
    }
}

#[async_trait]
impl EventFanoutStorage for MemoryStorage {
    async fn change_lifecycle_delivery(
        &self,
        subscription: ResourceIdentity,
        change: LifecycleDeliveryChange,
    ) -> Result<(), StorageError> {
        self.state
            .write()
            .await?
            .change_lifecycle_delivery(subscription, change)
    }
    async fn lifecycle_delivery_slot(
        &self,
        subscription: ResourceIdentity,
    ) -> Result<Option<LifecycleDeliverySlot>, StorageError> {
        let state = self.state.read().await?;
        let slot = state.lifecycle_capacity.slots.get(&subscription).copied();
        if state.application_control.fence().incarnation() == state.lifecycle_baseline_incarnation {
            return Ok(slot);
        }
        Ok(slot.map(|slot| slot.with_continuity(LifecycleDeliveryContinuity::RecoveryGap)))
    }

    async fn process_event_fanout_batch(
        &self,
        settings: EventFanoutSettings,
    ) -> Result<StorageEventFanoutOutcome, StorageError> {
        let mut state = self.state.write().await?;
        if !state
            .application_control
            .is_released_for(&state.deletion_control)
        {
            return Ok(StorageEventFanoutOutcome::new(0, Vec::new()));
        }
        let events = state
            .events
            .iter()
            .map(|recorded| recorded.as_parts().0)
            .filter(|event| event.id().get() > state.fanout_event_cursor)
            .take(settings.batch_size())
            .collect::<Vec<_>>();
        if events.is_empty() {
            return Ok(StorageEventFanoutOutcome::new(0, Vec::new()));
        }
        let subscriptions = state
            .event_subscriptions
            .values()
            .filter(|subscription| subscription.enabled())
            .cloned()
            .collect::<Vec<_>>();
        let mut delivery_ids = state.delivery_ids;
        let mut pending = Vec::new();
        for event in &events {
            for subscription in &subscriptions {
                let sink_enabled = state
                    .event_sinks
                    .get(&subscription.sink_id().id())
                    .is_some_and(|sink| sink.enabled());
                let matches = sink_enabled
                    && memory_sink_allowed(&state, subscription.scope(), subscription.sink_id())
                    && subscription.scope().matches(event)
                    && subscription.filter().matches(event)
                    && subscription.entity_types().contains(&event.entity_type())
                    && subscription.actions().contains(&event.action());
                let exists = state.event_deliveries.values().any(|delivery| {
                    delivery.purpose() == EventDeliveryPurpose::Event
                        && delivery.event_id() == event.id()
                        && delivery.subscription_id() == subscription.id()
                });
                if matches && !exists {
                    let id = EventDeliveryId::new(delivery_ids.allocate()?)
                        .map_err(|error| StorageError::internal(error.to_string()))?;
                    let now = Utc::now();
                    let delivery = StorageEventDelivery::builder(
                        id,
                        event.id(),
                        subscription.id(),
                        EventDeliveryStatus::Pending,
                        now,
                        now,
                        now,
                    )
                    .try_build()
                    .map_err(invalid_contract_value)?;
                    pending.push(delivery);
                }
            }
        }
        let cursor = events
            .last()
            .map(|event| event.id().get())
            .unwrap_or(state.fanout_event_cursor);
        let trace_links = events
            .iter()
            .filter_map(|event| event.trace_link().cloned())
            .collect();
        let processed = events.len();
        let lifecycle = state.lifecycle_capacity.fanout(
            &events,
            state.runtime_settings.events().lifecycle_delivery_limits(),
        )?;
        state.lifecycle_capacity.apply_fanout(lifecycle);
        state.fanout_event_cursor = cursor;
        state.delivery_ids = delivery_ids;
        for delivery in pending {
            state.store_event_delivery(delivery);
        }
        Ok(StorageEventFanoutOutcome::new(processed, trace_links))
    }
}

#[async_trait]
impl EventHealthStorage for MemoryStorage {
    async fn get_event_delivery_health(
        &self,
    ) -> Result<StorageEventDeliveryHealthSnapshot, StorageError> {
        let state = self.state.read().await?;
        let pending_events = state
            .events
            .iter()
            .filter(|recorded| recorded.as_parts().0.id().get() > state.fanout_event_cursor)
            .count();
        let fanout = StorageEventFanoutSnapshot::try_new(
            i64::try_from(pending_events).unwrap_or(i64::MAX),
            0,
            0,
            (pending_events > 0).then_some(0),
        )
        .map_err(invalid_contract_value)?;
        let counts = event_status_counts(
            state
                .event_deliveries
                .values()
                .map(StorageEventDelivery::status),
        )?;
        let now = Utc::now();
        let retryable = state
            .event_deliveries
            .values()
            .filter(|delivery| {
                delivery.status() == EventDeliveryStatus::Failed
                    && delivery.next_attempt_at() <= now
            })
            .count() as i64;
        let stale_claims = state
            .event_deliveries
            .values()
            .filter(|delivery| {
                delivery.status() == EventDeliveryStatus::InFlight
                    && delivery
                        .locked_until()
                        .is_some_and(|deadline| deadline <= now)
            })
            .count() as i64;
        let oldest_due_age = state
            .event_deliveries
            .values()
            .filter(|delivery| match delivery.status() {
                EventDeliveryStatus::Pending | EventDeliveryStatus::Failed => {
                    delivery.next_attempt_at() <= now
                }
                EventDeliveryStatus::InFlight => delivery
                    .locked_until()
                    .is_some_and(|deadline| deadline <= now),
                _ => false,
            })
            .map(|delivery| delivery.created_at())
            .min()
            .map(|created| (now - created).num_seconds().max(0));
        let counts = StorageEventDeliveryStatusSnapshot::try_new(
            counts.total(),
            counts.pending(),
            counts.in_flight(),
            counts.succeeded(),
            counts.failed(),
            counts.dead(),
            retryable,
        )
        .map_err(invalid_contract_value)?;
        let delivery = StorageEventQueueSnapshot::try_new(counts, stale_claims, oldest_due_age)
            .map_err(invalid_contract_value)?;
        Ok(StorageEventDeliveryHealthSnapshot::new(
            fanout,
            delivery,
            Vec::new(),
            Vec::new(),
        ))
    }
}

#[derive(Clone, Default)]
pub(super) struct EventRetention {
    pending: Option<PendingRetention>,
    completed: BTreeMap<Uuid, (DateTime<Utc>, StorageEventRetentionSummary)>,
}

#[derive(Clone)]
struct PendingRetention {
    batch: StorageEventRetentionBatch,
    delivery_cutoff: DateTime<Utc>,
    limit: usize,
}

fn terminal_delivery(delivery: &StorageEventDelivery) -> bool {
    matches!(
        delivery.status(),
        EventDeliveryStatus::Succeeded | EventDeliveryStatus::Dead
    )
}

#[async_trait]
impl EventRetentionStorage for MemoryStorage {
    async fn claim_event_retention_batch(
        &self,
        settings: EventRetentionSettings,
    ) -> Result<Option<StorageEventRetentionBatch>, StorageError> {
        let mut state = self.state.write().await?;
        if !state
            .application_control
            .is_released_for(&state.deletion_control)
        {
            return Ok(None);
        }
        let now = Utc::now();
        state
            .event_retention
            .completed
            .retain(|_, (at, _)| *at >= now - chrono::Duration::days(30));
        if let Some(pending) = &state.event_retention.pending {
            return Ok(Some(pending.batch.clone()));
        }
        let cutoff = settings
            .event_cutoff(now.naive_utc())
            .ok_or_else(|| StorageError::internal("event retention cutoff overflowed"))?
            .and_utc();
        let delivery_cutoff = settings
            .delivery_cutoff(now.naive_utc())
            .ok_or_else(|| StorageError::internal("delivery retention cutoff overflowed"))?
            .and_utc();
        state.lifecycle_capacity.purge(now, settings.batch_size());
        let active = state
            .event_deliveries
            .values()
            .filter(|d| !terminal_delivery(d))
            .map(|d| d.event_id().get())
            .collect::<BTreeSet<_>>();
        // Match PostgreSQL's oldest-first selection, then archive in sequence order.
        let mut oldest = BTreeSet::new();
        for recorded in &state.events {
            let event = recorded.as_parts().0;
            let id = event.id().get();
            if id <= state.fanout_event_cursor
                && event.occurred_at() < cutoff
                && !active.contains(&id)
                && (event.entity_type() != EntityType::Lifecycle
                    || !state.lifecycle_capacity.retains(event.event_id()))
            {
                oldest.insert((event.occurred_at(), id));
                if oldest.len() > settings.batch_size() {
                    oldest.pop_last();
                }
            }
        }
        let retained = state
            .events
            .iter()
            .map(|recorded| recorded.as_parts().0)
            .filter(|event| oldest.contains(&(event.occurred_at(), event.id().get())))
            .map(|event| {
                let json = serde_json::to_string(event)
                    .map_err(|error| StorageError::internal(error.to_string()))?;
                StorageRetainedEvent::try_new(event.id(), json).map_err(invalid_contract_value)
            })
            .collect::<Result<Vec<_>, _>>()?;
        // A batch with no events can still prune old terminal deliveries.
        let batch = StorageEventRetentionBatch::new(
            StorageEventRetentionBatchId::new(Uuid::new_v4()),
            retained,
        );
        state.event_retention.pending = Some(PendingRetention {
            batch: batch.clone(),
            delivery_cutoff,
            limit: settings.batch_size(),
        });
        Ok(Some(batch))
    }

    async fn complete_event_retention_batch(
        &self,
        batch_id: StorageEventRetentionBatchId,
    ) -> Result<StorageEventRetentionSummary, StorageError> {
        let mut state = self.state.write().await?;
        if !state
            .application_control
            .is_released_for(&state.deletion_control)
        {
            return Ok(StorageEventRetentionSummary::default());
        }
        if let Some((_, summary)) = state.event_retention.completed.get(&batch_id.as_uuid()) {
            return Ok(*summary);
        }
        let pending = state
            .event_retention
            .pending
            .as_ref()
            .filter(|p| p.batch.id() == batch_id)
            .ok_or_else(|| StorageError::not_found("Unknown event retention claim"))?;
        let event_ids = pending
            .batch
            .events()
            .iter()
            .map(|e| e.id().get())
            .collect::<BTreeSet<_>>();
        let mut oldest = BTreeSet::new();
        for delivery in state.event_deliveries.values() {
            if !terminal_delivery(delivery) {
                // An operator may have retried a dead delivery during archival.
                if event_ids.contains(&delivery.event_id().get()) {
                    return Err(StorageError::conflict(
                        "Claimed event has an active delivery",
                    ));
                }
            } else if delivery.updated_at() < pending.delivery_cutoff {
                oldest.insert((delivery.updated_at(), delivery.id().id()));
                if oldest.len() > pending.limit {
                    oldest.pop_last();
                }
            }
        }
        let mut purged_scopes = BTreeSet::new();
        for recorded in &state.events {
            let event = recorded.as_parts().0;
            if event_ids.contains(&event.id().get())
                && let Some(scope) = LifecycleDeliveryScope::from_audit(event)?
            {
                purged_scopes.insert(scope);
            }
        }
        for slot in state.lifecycle_capacity.slots.values_mut() {
            if purged_scopes.contains(&slot.scope()) {
                slot.invalidate_source();
            }
        }
        state.event_deliveries.remove_where(|delivery| {
            oldest.contains(&(delivery.updated_at(), delivery.id().id()))
                || event_ids.contains(&delivery.event_id().get())
        });
        state
            .events
            .retain(|recorded| !event_ids.contains(&recorded.as_parts().0.id().get()));
        let summary = StorageEventRetentionSummary::new(event_ids.len(), oldest.len());
        state.event_retention.pending = None;
        state
            .event_retention
            .completed
            .insert(batch_id.as_uuid(), (Utc::now(), summary));
        Ok(summary)
    }
}

fn sink_delivery_deadline(state: &MemoryState, sink: &StorageEventSink) -> Option<DateTime<Utc>> {
    state
        .event_sink_schedule
        .get(&sink.id().id())
        .map(|(next, blocked)| {
            if sink.delivery_policy().min_interval_ms().is_some() {
                (*next).max(*blocked)
            } else {
                *blocked
            }
        })
}

fn visible_movement_member<'a>(
    state: &'a MemoryState,
    event: uuid::Uuid,
    scope: &StorageHistoryCollectionScope,
) -> Option<&'a LifecycleAuditMembership> {
    let membership = state.history_archive.movement_membership.get(&event)?;
    let visible = match scope {
        StorageHistoryCollectionScope::All => true,
        StorageHistoryCollectionScope::Visible(ids) => ids.iter().any(|id| {
            state.collections.contains_key(&id.id())
                && state
                    .logical_identities
                    .record_ref(StorageIdentityTarget::Resource {
                        kind: StorageIdentityResourceKind::Collection,
                        id: (*id).into(),
                    })
                    .ok()
                    .and_then(|evidence| evidence.subject()?.record_identity())
                    .is_some_and(|current| current.resource() == membership.collection())
        }),
    };
    visible.then_some(membership)
}

fn memory_notification(
    state: &MemoryState,
    selection: StorageEventNotificationSelection,
) -> Result<(StorageEventSink, StorageEventSubscription, EventEnvelope), StorageError> {
    let sink = state
        .event_sinks
        .get(&selection.sink_id().id())
        .cloned()
        .ok_or_else(|| StorageError::not_found("Event sink not found"))?;
    let subscription = state
        .event_subscriptions
        .get(&selection.subscription_id().id())
        .cloned()
        .ok_or_else(|| StorageError::not_found("Event subscription not found"))?;
    let event = state
        .events
        .iter()
        .map(|event| event.as_parts().0)
        .find(|event| event.event_id() == selection.event_id())
        .cloned()
        .ok_or_else(|| StorageError::not_found("Event not found"))?;
    Ok((sink, subscription, event))
}

fn memory_delivery_allowed(state: &MemoryState, delivery: &StorageEventDelivery) -> bool {
    let Some(subscription) = state
        .event_subscriptions
        .get(&delivery.subscription_id().id())
    else {
        return false;
    };
    let Some(sink) = state.event_sinks.get(&subscription.sink_id().id()) else {
        return false;
    };
    (delivery.purpose() == EventDeliveryPurpose::Test || (sink.enabled() && subscription.enabled()))
        && memory_sink_allowed(state, subscription.scope(), sink.id())
        && state
            .events
            .iter()
            .map(|row| row.as_parts().0)
            .any(|event| {
                event.id() == delivery.event_id() && event.entity_type() != EntityType::Lifecycle
            })
}

fn memory_sink_allowed(
    state: &MemoryState,
    scope: EventSubscriptionScope,
    sink_id: EventSinkId,
) -> bool {
    let Some(sink) = state.event_sinks.get(&sink_id.id()) else {
        return false;
    };
    match (scope.collection_id(), sink.collection_id()) {
        (None, None) => true,
        (Some(collection), Some(owner)) => collection == owner,
        (Some(collection), None) => state
            .event_sink_grants
            .contains(&(sink_id.id(), collection.id())),
        (None, Some(_)) => false,
    }
}
fn ensure_memory_sink_allowed(
    state: &MemoryState,
    scope: EventSubscriptionScope,
    sink_id: EventSinkId,
) -> Result<(), StorageError> {
    if memory_sink_allowed(state, scope, sink_id) {
        Ok(())
    } else {
        Err(StorageError::permission_denied(
            "Sink is not available to this collection",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    pub(super) fn run(future: impl Future<Output = ()>) {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future);
    }

    #[rstest]
    #[case::same_collection(false, 1)]
    #[case::reused_integer(true, 0)]
    fn lifecycle_audit_requires_its_captured_collection(
        #[case] replaced: bool,
        #[case] visible: usize,
    ) {
        run(async {
            let storage = MemoryStorage::new();
            let create =
                StorageCollectionCreate::new("audit scope", "", GroupId::new(1).unwrap(), None);
            let context = EventContext::system();
            let collection = storage
                .create_collection(create.clone(), &context)
                .await
                .unwrap()
                .into_value()
                .id();
            let original = {
                let mut state = storage.state.write().await.unwrap();
                state
                    .append_event_record(MemoryEventAppend {
                        entity_type: EntityType::Lifecycle,
                        entity_id: collection.id(),
                        entity_name: None,
                        collection_id: Some(collection),
                        action: Action::Created,
                        context: &context,
                        document: AuditDocument::try_new(
                            "policy created",
                            None,
                            None,
                            serde_json::json!({}),
                        )
                        .unwrap(),
                        before_revision: None,
                        after_revision: None,
                    })
                    .unwrap();
                state.events.last().unwrap().clone()
            };
            let storage = if replaced {
                let replacement = MemoryStorage::new();
                let restored = replacement
                    .create_collection(create, &context)
                    .await
                    .unwrap()
                    .into_value();
                assert_eq!(restored.id(), collection);
                replacement
                    .state
                    .write()
                    .await
                    .unwrap()
                    .events
                    .push(original);
                replacement
            } else {
                storage
            };
            let query = StorageAuditEventListQuery::new(
                vec![collection],
                false,
                StorageAuditEventFilters::new().entity_type(Some(EntityType::Lifecycle)),
                QueryOptions::empty(),
            );
            assert_eq!(
                storage.list_audit_events(query).await.unwrap().rows().len(),
                visible
            );
        });
    }

    fn audit_fact(sequence: i64, at: DateTime<Utc>) -> StorageAuditEvent {
        let envelope = EventEnvelope::builder()
            .id(EventSequence::new(sequence).unwrap())
            .event_id(Uuid::new_v4())
            .occurred_at(at)
            .entity_type(EntityType::Lifecycle)
            .action(Action::Queued)
            .actor_kind(ActorKind::System)
            .summary("Archive request accepted".to_string())
            .metadata(serde_json::json!({}))
            .schema_version(CURRENT_EVENT_SCHEMA_VERSION)
            .try_build()
            .unwrap();
        StorageAuditEvent::new(envelope, None, None)
    }

    #[rstest]
    #[case::ascending_time_with_default_id(false, 3)]
    #[case::descending_time_with_default_id(true, 1)]
    fn audit_page_resumes_after_a_tied_timestamp(#[case] descending: bool, #[case] expected: i64) {
        run(async {
            let storage = MemoryStorage::new();
            let tied = DateTime::from_timestamp(10, 123_456_000).unwrap();
            let mut state = storage.state.write().await.unwrap();
            state.events.extend([
                audit_fact(1, tied - Duration::seconds(1)),
                audit_fact(2, tied),
                audit_fact(3, tied + Duration::seconds(1)),
                audit_fact(4, tied),
            ]);
            drop(state);
            let by_time = SortParam {
                field: FilterField::OccurredAt,
                descending,
            };
            let sorts = [
                by_time.clone(),
                SortParam {
                    field: FilterField::Id,
                    descending: true,
                },
            ];
            let cursor = encode_cursor_values(
                &sorts,
                vec![
                    CursorValue::DateTime(tied.naive_utc()),
                    CursorValue::Integer(2),
                ],
            )
            .unwrap();
            let options =
                QueryOptions::new(vec![], vec![by_time], Some(1), Some(cursor), true).unwrap();
            let page = storage
                .list_audit_events(StorageAuditEventListQuery::new(
                    Vec::new(),
                    true,
                    StorageAuditEventFilters::new(),
                    options,
                ))
                .await
                .unwrap();
            let ids = page
                .rows()
                .iter()
                .map(|row| row.as_parts().0.id().get())
                .collect::<Vec<_>>();
            assert_eq!((ids, page.total()), (vec![expected], Some(4)));
        });
    }

    #[rstest]
    #[case::exact_limit(10_000, true, Some(1), true)]
    #[case::overflow(10_001, true, Some(1), false)]
    #[case::page_without_total(10_001, false, Some(1), true)]
    #[case::unpaged_without_total(10_001, false, None, false)]
    fn audit_exact_totals_bound_visible_matches(
        #[case] entries: i64,
        #[case] exact: bool,
        #[case] limit: Option<usize>,
        #[case] accepted: bool,
    ) {
        run(async {
            let storage = MemoryStorage::new();
            let at = DateTime::from_timestamp(100, 0).unwrap();
            storage
                .state
                .write()
                .await
                .unwrap()
                .events
                .extend((1..=entries).map(|id| audit_fact(id, at)));
            let options = QueryOptions::new(vec![], vec![], limit, None, exact).unwrap();
            let page = storage
                .list_audit_events(StorageAuditEventListQuery::new(
                    vec![],
                    true,
                    StorageAuditEventFilters::new(),
                    options,
                ))
                .await;
            if accepted {
                let page = page.unwrap();
                assert_eq!(
                    (page.rows().len(), page.total()),
                    (1, exact.then_some(entries))
                );
            } else {
                assert!(
                    matches!(page, Err(error) if error.api_request_rejection() == Some(hubuum_storage_core::ApiRequestRejection::Candidates))
                );
            }
        });
    }

    #[rstest]
    #[case::revision_exact("before_revision", "2", Some(2))]
    #[case::revision_absent("after_revision", "2", None)]
    fn audit_revision_filters_apply_before_count_and_page(
        #[case] field: &str,
        #[case] value: &str,
        #[case] expected: Option<i64>,
    ) {
        run(async {
            let storage = MemoryStorage::new();
            let at = DateTime::from_timestamp(100, 0).unwrap();
            let mut state = storage.state.write().await.unwrap();
            for id in 1..=3 {
                let (event, _, _) = audit_fact(id, at).into_parts();
                state.events.push(StorageAuditEvent::new(
                    event,
                    Some(ResourceRevision::new(id).unwrap()),
                    None,
                ));
            }
            drop(state);
            let filter = ParsedQueryParam::new(field, None, value).unwrap();
            let options = QueryOptions::new(vec![filter], vec![], Some(1), None, true).unwrap();
            let page = storage
                .list_audit_events(StorageAuditEventListQuery::new(
                    vec![],
                    true,
                    StorageAuditEventFilters::new(),
                    options,
                ))
                .await
                .unwrap();
            assert_eq!(page.total(), Some(i64::from(expected.is_some())));
            assert_eq!(
                page.rows().first().map(|row| row.as_parts().0.id().get()),
                expected
            );
        });
    }

    #[test]
    fn selective_structured_audit_query_counts_its_predicate_within_budget() {
        run(async {
            use hubuum_query::{StructuredQueryExpression as Expr, StructuredQueryField as Key};
            let storage = MemoryStorage::new();
            let at = DateTime::from_timestamp(100, 0).unwrap();
            let last = StorageAuditEventListQuery::MAX_TOTAL_CANDIDATES + 1;
            storage
                .state
                .write()
                .await
                .unwrap()
                .events
                .extend((1..=last).map(|id| audit_fact(id, at)));
            let field = |field, name, value: &str| Expr::Field {
                field,
                parameter: ParsedQueryParam::new(name, None, value).unwrap(),
            };
            let mut options = QueryOptions::new(vec![], vec![], Some(1), None, true).unwrap();
            options.set_structured_filter(Some(Expr::And(vec![
                field(Key::Id, "id", &last.to_string()),
                Expr::Or(vec![
                    field(Key::Action, "name", "queued"),
                    field(Key::Summary, "name", "never"),
                ]),
                Expr::Not(Box::new(field(Key::Metadata, "json_data", "secret=hidden"))),
            ])));
            let page = storage
                .list_audit_events(StorageAuditEventListQuery::new(
                    vec![],
                    true,
                    StorageAuditEventFilters::new(),
                    options,
                ))
                .await
                .unwrap();
            assert_eq!(page.total(), Some(1));
            assert_eq!(page.rows()[0].as_parts().0.id().get(), last);
        });
    }

    #[test]
    fn audit_time_bounds_include_an_event_at_both_endpoints() {
        run(async {
            let storage = MemoryStorage::new();
            let at = DateTime::from_timestamp(10, 123_456_000).unwrap();
            storage
                .state
                .write()
                .await
                .unwrap()
                .events
                .push(audit_fact(1, at));
            let filters = StorageAuditEventFilters::new()
                .occurred_after(Some(at))
                .occurred_before(Some(at));
            let page = storage
                .list_audit_events(StorageAuditEventListQuery::new(
                    Vec::new(),
                    true,
                    filters,
                    QueryOptions::empty(),
                ))
                .await
                .unwrap();
            assert_eq!(page.rows().len(), 1);
        });
    }

    fn sink_request() -> StorageEventSinkCreate {
        StorageEventSinkCreate::builder("test-sink", "webhook", EventContext::system())
            .try_build()
            .unwrap()
    }

    #[test]
    fn retention_limits_terminal_cleanup_independently_of_event_age() {
        run(async {
            let storage = MemoryStorage::new();
            let old = Utc::now() - chrono::Duration::days(60);
            {
                let mut state = storage.state.write().await.unwrap();
                for id in 1..=2 {
                    let delivery = StorageEventDelivery::builder(
                        EventDeliveryId::new(id).unwrap(),
                        EventSequence::new(id).unwrap(),
                        EventSubscriptionId::new(1).unwrap(),
                        EventDeliveryStatus::Succeeded,
                        old,
                        old,
                        old,
                    )
                    .try_build()
                    .unwrap();
                    state.event_deliveries.store_unclaimed(delivery);
                }
            }
            let policy = EventRetentionSettings::new(365, 30, 1).unwrap();
            let batch = storage
                .claim_event_retention_batch(policy)
                .await
                .unwrap()
                .unwrap();
            assert!(batch.is_empty());
            let result = storage
                .complete_event_retention_batch(batch.id())
                .await
                .unwrap();
            assert_eq!(result, StorageEventRetentionSummary::new(0, 1));
            assert_eq!(
                storage
                    .complete_event_retention_batch(batch.id())
                    .await
                    .unwrap(),
                result
            );
            assert!(
                storage
                    .get_event_delivery(EventDeliveryId::new(2).unwrap())
                    .await
                    .is_ok()
            );
        });
    }

    pub(super) fn age_for_retention(recorded: &mut StorageRecordedEvent) {
        let (event, before, after) = recorded.as_parts();
        let mut document = serde_json::to_value(event).unwrap();
        document["occurred_at"] = serde_json::json!("2020-01-01T00:00:00");
        *recorded =
            StorageRecordedEvent::new(serde_json::from_value(document).unwrap(), before, after)
                .with_logical_identity(recorded.logical_identity().unwrap().clone());
    }

    #[test]
    fn retention_waits_for_fanout_and_delivery_before_archiving() {
        run(async {
            let storage = MemoryStorage::new();
            let sink = storage
                .create_event_sink(
                    StorageEventSinkCreate::builder("sink", "webhook", EventContext::system())
                        .enabled(true)
                        .try_build()
                        .unwrap(),
                )
                .await
                .unwrap()
                .into_value();
            let _ = storage
                .create_event_subscription(
                    StorageEventSubscriptionCreate::builder(
                        EventSubscriptionScope::System,
                        sink.id(),
                        "sub",
                        EventContext::system(),
                    )
                    .actions(vec![Action::Created])
                    .entity_types(vec![EntityType::EventSink])
                    .enabled(true)
                    .try_build()
                    .unwrap(),
                )
                .await
                .unwrap()
                .into_value();
            {
                let mut state = storage.state.write().await.unwrap();
                for recorded in &mut state.events {
                    age_for_retention(recorded);
                }
            }
            let policy = EventRetentionSettings::new(365, 30, 10).unwrap();
            let pending = storage
                .claim_event_retention_batch(policy)
                .await
                .unwrap()
                .unwrap();
            assert!(pending.is_empty());
            storage
                .complete_event_retention_batch(pending.id())
                .await
                .unwrap();
            storage
                .process_event_fanout_batch(EventFanoutSettings::new(100, 30_000).unwrap())
                .await
                .unwrap();
            let delivery = storage
                .state
                .read()
                .await
                .unwrap()
                .event_deliveries
                .values()
                .next()
                .unwrap()
                .clone();
            let batch = storage
                .claim_event_retention_batch(policy)
                .await
                .unwrap()
                .unwrap();
            assert!(!batch.is_empty());
            assert!(
                !batch
                    .events()
                    .iter()
                    .any(|event| event.id() == delivery.event_id())
            );
            assert_eq!(
                storage.claim_event_retention_batch(policy).await.unwrap(),
                Some(batch.clone())
            );
            let result = storage
                .complete_event_retention_batch(batch.id())
                .await
                .unwrap();
            assert_eq!(result.purged_events(), batch.events().len());
            assert_eq!(
                storage
                    .complete_event_retention_batch(batch.id())
                    .await
                    .unwrap(),
                result
            );
            storage
                .mark_event_delivery_dead(delivery.id())
                .await
                .unwrap();
            let archived = storage
                .claim_event_retention_batch(policy)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(archived.events()[0].id(), delivery.event_id());
            storage
                .release_event_delivery_for_retry(delivery.id())
                .await
                .unwrap();
            assert!(
                storage
                    .complete_event_retention_batch(archived.id())
                    .await
                    .is_err()
            );
            assert_eq!(
                storage.claim_event_retention_batch(policy).await.unwrap(),
                Some(archived)
            );
        });
    }

    #[test]
    fn failed_sink_audit_preserves_the_last_available_sink_id() {
        run(async {
            let storage = MemoryStorage::new();
            {
                let mut state = storage.state.write().await.unwrap();
                state.event_sink_ids.observe(i32::MAX - 1);
                state.event_sequences.observe(i64::MAX);
            }
            assert!(storage.create_event_sink(sink_request()).await.is_err());
            let state = storage.state.read().await.unwrap();
            assert!(state.event_sinks.is_empty());
            assert_eq!(state.event_sink_ids.next().unwrap(), i32::MAX);
        });
    }

    #[rstest]
    #[case::unavailable_audit(EventSubscriptionScope::System)]
    #[case::different_scope(EventSubscriptionScope::Collection(CollectionId::new(1).unwrap()))]
    fn failed_subscription_delete_preserves_the_subscription(
        #[case] scope: EventSubscriptionScope,
    ) {
        run(async {
            let storage = MemoryStorage::new();
            let sink = storage
                .create_event_sink(sink_request())
                .await
                .unwrap()
                .into_value();
            let subscription = storage
                .create_event_subscription(
                    StorageEventSubscriptionCreate::builder(
                        EventSubscriptionScope::System,
                        sink.id(),
                        "test-subscription",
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
            if scope == EventSubscriptionScope::System {
                storage
                    .state
                    .write()
                    .await
                    .unwrap()
                    .event_sequences
                    .observe(i64::MAX);
            }
            assert!(
                storage
                    .delete_event_subscription(StorageEventSubscriptionDelete::new(
                        scope,
                        subscription.id(),
                        EventContext::system(),
                    ))
                    .await
                    .is_err()
            );
            assert!(
                storage
                    .get_event_subscription(subscription.scope(), subscription.id())
                    .await
                    .is_ok()
            );
        });
    }
}
