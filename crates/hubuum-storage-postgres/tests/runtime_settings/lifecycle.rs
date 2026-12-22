use super::super::*;
use hubuum_domain::{
    EventFanoutSettings, EventRetentionSettings, EventSubscriptionId, PrincipalId,
    PrincipalIdentity, ResourceIdentity, VersionIdentity,
};
use hubuum_events_core::EventId;
use hubuum_storage_core::{
    EventFanoutStorage, EventRetentionStorage, LifecycleDeliveryChange,
    LifecycleDeliveryChange::{Complete, Reserve, Retire},
    LifecycleDeliveryScope, LifecycleGapAcknowledgement, LifecycleGapReview, StorageError,
    StorageEventRetentionBatch, StorageEventRetentionSummary,
};

const CAPACITY: &str =
    include_str!("../../migrations/2026-12-17-000001_lifecycle_delivery_capacity/up.sql");
const ACKNOWLEDGEMENT: &str =
    include_str!("../../migrations/2026-12-19-000001_lifecycle_gap_acknowledgement/up.sql");
const SYSTEM: hubuum_storage_core::LifecycleDeliveryChange = Reserve {
    scope: LifecycleDeliveryScope::System,
};
const POLICY_CHANGED: &str = "lifecycle.policy.changed";

async fn fixture(slots: u64) -> Fixture {
    let f = Fixture::new(None).await;
    let grants = if database_role_tests_enabled() {
        let role = integration_test_database_roles()
            .runtime()
            .as_str()
            .to_owned();
        format!("GRANT SELECT, INSERT, UPDATE, DELETE ON events, event_deliveries, event_retention_batches, lifecycle_delivery_slots, lifecycle_delivery_reservations TO \"{role}\";
                GRANT SELECT, UPDATE ON event_subscriptions, principals TO \"{role}\"; GRANT SELECT ON system_maintenance, event_sinks, event_sink_collection_grants TO \"{role}\";")
    } else {
        String::new()
    };
    f.owner(&format!(
        "CREATE TABLE system_maintenance AS SELECT * FROM public.system_maintenance;
        CREATE TABLE events (LIKE public.events INCLUDING ALL);
        ALTER TABLE events ALTER COLUMN logical_identity SET DEFAULT '{{\"subject\":null,\"references\":{{}}}}'::jsonb;
        CREATE TABLE principals(id integer PRIMARY KEY,logical_identity jsonb);
        CREATE TABLE event_deliveries (LIKE public.event_deliveries INCLUDING ALL);
        CREATE TABLE event_retention_batches (LIKE public.event_retention_batches INCLUDING ALL);
        CREATE TABLE event_subscriptions (LIKE public.event_subscriptions INCLUDING ALL);
        CREATE TABLE event_sinks (LIKE public.event_sinks INCLUDING ALL);
        CREATE TABLE event_sink_collection_grants (LIKE public.event_sink_collection_grants INCLUDING ALL);
        {CAPACITY} {ACKNOWLEDGEMENT} {grants}"
    ))
    .await
    .unwrap();
    let value=StorageRuntimeSettingsValue::from_document(StorageRuntimeSettingsGroup::Events,&json!({
        "fanout_batch_size": 1, "fanout_poll_interval_ms": 100, "delivery_batch_size": 1,
        "delivery_poll_interval_ms": 100, "delivery_max_attempts": 2, "delivery_transport_timeout_ms": 500,
        "retention_days": 3, "delivery_retention_days": 2, "purge_enabled": true,
        "purge_interval_seconds": 3600, "purge_batch_size": 10, "file_archive_enabled": false,
        "lifecycle_delivery": {
            "row_limit": 2, "payload_byte_limit": 16383,
            "scope_row_limit": 2, "scope_payload_byte_limit": 16384,
            "gap_slot_limit": slots, "delivery_visibility_seconds": 30, "gap_visibility_seconds": 60
        }
    })).unwrap();
    f.replica()
        .update_runtime_settings(update(StorageRuntimeSettingsAssignment::Managed(value), 1))
        .await
        .unwrap();
    f
}

async fn append(f: &Fixture) -> EventId {
    append_named(f, POLICY_CHANGED).await
}

async fn append_named(f: &Fixture, name: &str) -> EventId {
    let event = EventId::new();
    let metadata = json!({"lifecycle": {
        "contract_version": 1,
        "name": name,
        "projection": "audit",
        "scope": {"kind": "system"}
    }});
    f.owner(&format!(
        "INSERT INTO events (event_id,entity_type,action,actor_kind,summary,metadata)
        VALUES ('{}','lifecycle','updated','system','policy updated','{metadata}')",
        event.as_uuid()
    ))
    .await
    .unwrap();
    event
}

fn settings() -> EventFanoutSettings {
    EventFanoutSettings::new(1, 30_000).unwrap()
}

async fn purge(storage: &PostgresStorage) -> StorageEventRetentionBatch {
    // The retention advisory lock is shared even across isolated test schemas.
    let settings = EventRetentionSettings::new(10, 10, 10).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(claim) = storage.claim_event_retention_batch(settings).await.unwrap() {
                return claim;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("retention must eventually acquire the database lock")
}

#[tokio::test]
async fn independent_replicas_share_the_last_slot() {
    let f = fixture(1).await;
    let (a, b) = (f.replica(), f.replica());
    let (x, y) = (ResourceIdentity::generate(), ResourceIdentity::generate());
    let (first, second) = tokio::join!(
        a.change_lifecycle_delivery(x, SYSTEM),
        b.change_lifecycle_delivery(y, SYSTEM)
    );
    let (winner, loser, err) = match (first, second) {
        (Ok(()), Err(e)) => (x, y, e),
        (Err(e), Ok(())) => (y, x, e),
        other => panic!("Expected one winner, got {other:?}"),
    };
    assert_eq!(err.kind(), StorageErrorKind::RateLimited);
    b.change_lifecycle_delivery(winner, SYSTEM).await.unwrap();
    a.change_lifecycle_delivery(winner, Retire).await.unwrap();
    assert_eq!(
        b.change_lifecycle_delivery(loser, SYSTEM)
            .await
            .unwrap_err()
            .kind(),
        StorageErrorKind::RateLimited
    );
    f.cleanup().await;
}

#[rstest]
#[case::audit_only("lifecycle.policy.reviewed")]
#[case::unrecognized("lifecycle.policy.future")]
#[tokio::test]
async fn non_sink_events_leave_delivery_capacity_unchanged(
    #[case] name: &str,
    #[values(false, true)] saturated: bool,
) {
    let f = fixture(1).await;
    let storage = f.replica();
    let id = ResourceIdentity::generate();
    storage.change_lifecycle_delivery(id, SYSTEM).await.unwrap();
    let dispatch = async |name: &str| {
        let event = append_named(&f, name).await;
        let batch = storage
            .process_event_fanout_batch(settings())
            .await
            .unwrap();
        assert_eq!(batch.processed(), 1);
        event
    };
    let reserved = if saturated {
        // The first event takes the only payload slot. The second opens a gap.
        let event = dispatch(POLICY_CHANGED).await;
        dispatch(POLICY_CHANGED).await;
        Some(event)
    } else {
        None
    };
    let before = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
    let event = dispatch(name).await;
    let after = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
    let completion = storage
        .change_lifecycle_delivery(id, Complete { event })
        .await;
    let event = match reserved {
        Some(event) => event,
        None => dispatch(POLICY_CHANGED).await,
    };
    let control = storage
        .change_lifecycle_delivery(id, Complete { event })
        .await;
    f.cleanup().await;
    assert_eq!(
        before.gap().map(|gap| gap.revision()),
        saturated.then_some(1)
    );
    assert_eq!(after, before);
    assert_eq!(completion.unwrap_err().kind(), StorageErrorKind::NotFound);
    control.unwrap();
}

#[tokio::test]
async fn dispatch_race_charges_once_until_physical_purge() {
    let f = fixture(1).await;
    let id = ResourceIdentity::generate();
    let (a, b) = (f.replica(), f.replica());
    a.change_lifecycle_delivery(id, SYSTEM).await.unwrap();
    let events = [append(&f).await, append(&f).await];
    let (first, second) = tokio::join!(
        a.process_event_fanout_batch(settings()),
        b.process_event_fanout_batch(settings())
    );
    assert_eq!(first.unwrap().processed() + second.unwrap().processed(), 2);
    assert_eq!(
        a.process_event_fanout_batch(settings())
            .await
            .unwrap()
            .processed(),
        0
    );
    let mut completed = 0;
    for event in events {
        match b.change_lifecycle_delivery(id, Complete { event }).await {
            Ok(()) => {
                completed += 1;
                a.change_lifecycle_delivery(id, Complete { event })
                    .await
                    .unwrap();
            }
            Err(e) => assert_eq!(e.kind(), StorageErrorKind::NotFound),
        }
    }
    assert_eq!(completed, 1);
    append(&f).await;
    b.process_event_fanout_batch(settings()).await.unwrap();
    let gap = a
        .lifecycle_delivery_slot(id)
        .await
        .unwrap()
        .unwrap()
        .gap()
        .unwrap();
    assert_eq!((gap.revision(), gap.omitted()), (2, Some(2)));
    // Make the completed row eligible without running maintenance yet.
    f.owner("UPDATE lifecycle_delivery_reservations SET purge_after=now()-interval '1 second'")
        .await
        .unwrap();
    append(&f).await;
    a.process_event_fanout_batch(settings()).await.unwrap();
    assert_eq!(
        b.lifecycle_delivery_slot(id)
            .await
            .unwrap()
            .unwrap()
            .gap()
            .unwrap()
            .revision(),
        3
    );
    purge(&b).await;
    let event = append(&f).await;
    b.process_event_fanout_batch(settings()).await.unwrap();
    a.change_lifecycle_delivery(id, Complete { event })
        .await
        .unwrap();
    f.cleanup().await;
}

#[tokio::test]
async fn failed_gap_write_rolls_back_the_dispatch() {
    let f = fixture(2).await;
    let ids = [ResourceIdentity::generate(), ResourceIdentity::generate()];
    let a = f.replica();
    for id in ids {
        a.change_lifecycle_delivery(id, SYSTEM).await.unwrap();
    }
    let event = append(&f).await;
    f.owner("CREATE FUNCTION suppress_gap() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
        CREATE TRIGGER reject_gap BEFORE UPDATE ON lifecycle_delivery_slots FOR EACH ROW EXECUTE FUNCTION suppress_gap()").await.unwrap();
    let error = a.process_event_fanout_batch(settings()).await.unwrap_err();
    assert_eq!(error.kind(), StorageErrorKind::Conflict);
    for id in ids {
        assert_eq!(
            a.change_lifecycle_delivery(id, Complete { event })
                .await
                .unwrap_err()
                .kind(),
            StorageErrorKind::NotFound
        );
        assert!(
            a.lifecycle_delivery_slot(id)
                .await
                .unwrap()
                .unwrap()
                .gap()
                .is_none()
        );
    }
    f.owner("DROP TRIGGER reject_gap ON lifecycle_delivery_slots; UPDATE events SET fanout_locked_until=NULL").await.unwrap();
    assert_eq!(
        f.replica()
            .process_event_fanout_batch(settings())
            .await
            .unwrap()
            .processed(),
        1
    );
    assert_eq!(
        a.process_event_fanout_batch(settings())
            .await
            .unwrap()
            .processed(),
        0
    );
    f.cleanup().await;
}

#[tokio::test]
async fn clearing_limits_keeps_the_slot_and_records_omissions_across_replicas() {
    let f = fixture(2).await;
    let id = ResourceIdentity::generate();
    let a = f.replica();
    a.change_lifecycle_delivery(id, SYSTEM).await.unwrap();
    a.update_runtime_settings(update(
        StorageRuntimeSettingsAssignment::Deployment(StorageRuntimeSettingsGroup::Events),
        2,
    ))
    .await
    .unwrap();
    let b = f.replica();
    b.change_lifecycle_delivery(id, SYSTEM).await.unwrap();
    assert_eq!(
        b.change_lifecycle_delivery(ResourceIdentity::generate(), SYSTEM)
            .await
            .unwrap_err()
            .kind(),
        StorageErrorKind::Conflict
    );
    let event = append(&f).await;
    b.process_event_fanout_batch(settings()).await.unwrap();
    assert_eq!(
        a.change_lifecycle_delivery(id, Complete { event })
            .await
            .unwrap_err()
            .kind(),
        StorageErrorKind::NotFound
    );
    assert_eq!(
        a.lifecycle_delivery_slot(id)
            .await
            .unwrap()
            .unwrap()
            .gap()
            .unwrap()
            .omitted(),
        Some(1)
    );
    f.cleanup().await;
}

#[tokio::test]
async fn downgrade_refuses_a_retained_tombstone() {
    const DOWN: &str =
        include_str!("../../migrations/2026-12-17-000001_lifecycle_delivery_capacity/down.sql");
    let f = fixture(1).await;
    let id = ResourceIdentity::generate();
    let storage = f.replica();
    storage.change_lifecycle_delivery(id, SYSTEM).await.unwrap();
    storage.change_lifecycle_delivery(id, Retire).await.unwrap();
    assert!(f.owner(DOWN).await.is_err());
    assert!(
        storage
            .lifecycle_delivery_slot(id)
            .await
            .unwrap()
            .unwrap()
            .retire_at()
            .is_some()
    );
    f.owner("UPDATE lifecycle_delivery_slots SET retire_at=now()-interval '1 second'")
        .await
        .unwrap();
    purge(&storage).await;
    assert!(storage.lifecycle_delivery_slot(id).await.unwrap().is_none());
    f.owner(DOWN).await.unwrap();
    f.cleanup().await;
}

async fn review(f: &Fixture) -> (ResourceIdentity, LifecycleDeliveryChange) {
    let id = ResourceIdentity::generate();
    let actor = PrincipalIdentity::generate();
    let identity = json!({"subject":{"kind":"resource","identity":{"state":"known","identity":id},"version":VersionIdentity::generate()},"references":{}});
    let principal = json!({"subject":{"kind":"principal","identity":{"state":"known","identity":actor}},"references":{}});
    f.owner(&format!(
        "INSERT INTO principals VALUES(42,'{principal}');
        INSERT INTO event_subscriptions(id,sink_id,name,entity_types,actions,logical_identity)
        VALUES(17,1,'review','[\"event_sink\"]','[\"created\"]','{identity}');"
    ))
    .await
    .unwrap();
    let storage = f.replica();
    storage.change_lifecycle_delivery(id, SYSTEM).await.unwrap();
    for _ in 0..2 {
        append(f).await;
        storage
            .process_event_fanout_batch(settings())
            .await
            .unwrap();
    }
    let slot = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
    let request = LifecycleGapAcknowledgement::new(
        EventSubscriptionId::new(17).unwrap(),
        PrincipalId::new(42).unwrap(),
        slot.gap_id(),
        LifecycleGapReview::new(
            ResourceRevision::INITIAL,
            ResourceRevision::INITIAL,
            slot.source_generation(),
            actor,
        ),
    );
    (id, LifecycleDeliveryChange::Acknowledge(request))
}

#[tokio::test]
async fn racing_acknowledgements_commit_one_audit_and_never_acknowledge_a_later_omission() {
    let f = fixture(1).await;
    let (id, request) = review(&f).await;
    let (a, b) = (f.replica(), f.replica());
    let (first, second) = tokio::join!(
        a.change_lifecycle_delivery(id, request),
        b.change_lifecycle_delivery(id, request)
    );
    first.unwrap();
    second.unwrap();
    f.owner("DO $$ BEGIN IF (SELECT count(*) FROM events WHERE metadata #>> '{lifecycle,name}'='lifecycle.delivery_gap.acknowledged' AND actor_user_id=42 AND metadata #>> '{lifecycle,delivery,gap_revision}'='1') <> 1 THEN RAISE EXCEPTION 'expected one acknowledgement'; END IF; END $$;").await.unwrap();
    assert_eq!(
        a.process_event_fanout_batch(settings())
            .await
            .unwrap()
            .processed(),
        1
    );
    let slot = b.lifecycle_delivery_slot(id).await.unwrap().unwrap();
    assert!(slot.is_acknowledged(chrono::Utc::now()));
    append(&f).await;
    b.process_event_fanout_batch(settings()).await.unwrap();
    a.change_lifecycle_delivery(id, request).await.unwrap();
    let slot = b.lifecycle_delivery_slot(id).await.unwrap().unwrap();
    assert_eq!(slot.gap().unwrap().revision(), 3);
    assert!(!slot.is_acknowledged(chrono::Utc::now()));
    f.cleanup().await;
}

#[rstest]
#[case::configuration("UPDATE event_subscriptions SET revision=2")]
#[case::audit(
    "CREATE FUNCTION suppress_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$; CREATE TRIGGER reject_audit BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION suppress_audit()"
)]
#[tokio::test]
async fn failed_gap_acknowledgement_keeps_previous_evidence(#[case] change: &str) {
    let f = fixture(1).await;
    let (id, request) = review(&f).await;
    f.owner(change).await.unwrap();
    let storage = f.replica();
    let before = storage.lifecycle_delivery_slot(id).await.unwrap();
    storage
        .change_lifecycle_delivery(id, request)
        .await
        .unwrap_err();
    assert_eq!(
        f.replica().lifecycle_delivery_slot(id).await.unwrap(),
        before
    );
    f.cleanup().await;
}

async fn install_purge(f: &Fixture) {
    // The production purge function explicitly qualifies its tables. Install
    // its actual definition with only those names redirected to our fixture.
    f.owner(&format!(
        "DO $$ BEGIN
             EXECUTE replace(pg_get_functiondef(
                 'public.hubuum_complete_event_retention_purge(uuid)'::regprocedure),
                 'public.', '{}.');
         END $$;
         UPDATE events SET occurred_at=now()-interval '20 days';",
        f.schema
    ))
    .await
    .unwrap();
    if database_role_tests_enabled() {
        f.owner(&format!(
            "GRANT EXECUTE ON FUNCTION hubuum_complete_event_retention_purge(uuid) TO \"{}\"",
            integration_test_database_roles().runtime().as_str()
        ))
        .await
        .unwrap();
    }
}

async fn complete_purge(
    storage: &PostgresStorage,
    batch: &StorageEventRetentionBatch,
) -> Result<StorageEventRetentionSummary, StorageError> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match storage.complete_event_retention_batch(batch.id()).await {
                Err(error) if error.kind() == StorageErrorKind::Unavailable => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                result => return result,
            }
        }
    })
    .await
    .expect("completion must eventually acquire the database lock")
}

#[tokio::test]
async fn source_purge_invalidates_acknowledgement_only_in_the_original_scope() {
    let f = fixture(2).await;
    let (id, request) = review(&f).await;
    let storage = f.replica();
    let other = ResourceIdentity::generate();
    storage
        .change_lifecycle_delivery(
            other,
            Reserve {
                scope: LifecycleDeliveryScope::Collection {
                    collection_uuid: ResourceIdentity::generate(),
                },
            },
        )
        .await
        .unwrap();
    let system = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
    let collection = storage.lifecycle_delivery_slot(other).await.unwrap();
    install_purge(&f).await;
    let batch = purge(&storage).await;
    // The first source is still reserved. Only the omitted source is eligible.
    assert_eq!(batch.events().len(), 1);
    let summary = complete_purge(&storage, &batch).await.unwrap();
    assert_eq!(summary.purged_events(), 1);
    assert_eq!(
        storage.lifecycle_delivery_slot(other).await.unwrap(),
        collection
    );
    let after = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
    assert_ne!(after.source_generation(), system.source_generation());
    assert_eq!(
        storage
            .change_lifecycle_delivery(id, request)
            .await
            .unwrap_err()
            .kind(),
        StorageErrorKind::Conflict
    );
    f.cleanup().await;
}

#[rstest]
#[case::skipped_slot("lifecycle_delivery_slots", "RETURN NULL")]
#[case::unchanged_generation("lifecycle_delivery_slots", "RETURN OLD")]
#[case::skipped_receipt("event_retention_batches", "RETURN NULL")]
#[case::unchanged_receipt("event_retention_batches", "RETURN OLD")]
#[tokio::test]
async fn incomplete_source_rotation_rolls_back_the_whole_purge(
    #[case] table: &str,
    #[case] action: &str,
) {
    let f = fixture(2).await;
    let (id, request) = review(&f).await;
    let storage = f.replica();
    let other = ResourceIdentity::generate();
    storage
        .change_lifecycle_delivery(other, SYSTEM)
        .await
        .unwrap();
    let before = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
    let sibling = storage
        .lifecycle_delivery_slot(other)
        .await
        .unwrap()
        .unwrap();
    install_purge(&f).await;
    let batch = purge(&storage).await;
    assert_eq!(batch.events().len(), 1);
    // Fault only the reviewed slot, leaving another rotation to roll back.
    let condition = if table == "lifecycle_delivery_slots" {
        format!("WHEN (OLD.subscription_uuid = '{id}')")
    } else {
        String::new()
    };
    f.owner(&format!(
        "CREATE FUNCTION suppress_update() RETURNS trigger LANGUAGE plpgsql
             AS $$ BEGIN {action}; END $$;
         CREATE TRIGGER reject_update BEFORE UPDATE ON {table}
             FOR EACH ROW {condition} EXECUTE FUNCTION suppress_update()"
    ))
    .await
    .unwrap();
    let failure = complete_purge(&storage, &batch).await.unwrap_err();
    assert_eq!(failure.kind(), StorageErrorKind::Conflict);
    let replica = f.replica();
    assert_eq!(
        replica.lifecycle_delivery_slot(id).await.unwrap(),
        Some(before)
    );
    assert_eq!(
        replica.lifecycle_delivery_slot(other).await.unwrap(),
        Some(sibling)
    );
    assert_eq!(purge(&replica).await, batch);

    f.owner(&format!("DROP TRIGGER reject_update ON {table}"))
        .await
        .unwrap();
    // The production purge function requires every claimed event to still exist.
    let summary = complete_purge(&replica, &batch).await.unwrap();
    assert_eq!(summary.purged_events(), 1);
    let rotated = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
    assert_ne!(rotated.source_generation(), before.source_generation());
    assert_ne!(
        storage
            .lifecycle_delivery_slot(other)
            .await
            .unwrap()
            .unwrap()
            .source_generation(),
        sibling.source_generation()
    );
    assert_eq!(complete_purge(&storage, &batch).await.unwrap(), summary);
    assert_eq!(
        replica.lifecycle_delivery_slot(id).await.unwrap(),
        Some(rotated)
    );
    assert_eq!(
        storage
            .change_lifecycle_delivery(id, request)
            .await
            .unwrap_err()
            .kind(),
        StorageErrorKind::Conflict
    );
    f.cleanup().await;
}

#[tokio::test]
async fn audit_only_purge_matches_the_original_collection_as_a_uuid() {
    let f = fixture(2).await;
    let storage = f.replica();
    let system = ResourceIdentity::generate();
    let id = ResourceIdentity::generate();
    let collection_uuid = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        .parse::<ResourceIdentity>()
        .unwrap();
    storage
        .change_lifecycle_delivery(system, SYSTEM)
        .await
        .unwrap();
    storage
        .change_lifecycle_delivery(
            id,
            Reserve {
                scope: LifecycleDeliveryScope::Collection { collection_uuid },
            },
        )
        .await
        .unwrap();
    let before = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
    let unrelated = storage.lifecycle_delivery_slot(system).await.unwrap();
    let metadata = json!({"lifecycle": {
        "contract_version": 1,
        "name": "lifecycle.delivery_gap.acknowledged",
        "projection": "audit",
        "scope": {"kind":"collection", "collection_uuid": collection_uuid.to_string().to_uppercase()}
    }});
    f.owner(&format!(
        "INSERT INTO events (event_id,entity_type,action,actor_kind,summary,metadata)
         VALUES (gen_random_uuid(),'lifecycle','updated','system','gap reviewed','{metadata}')"
    ))
    .await
    .unwrap();
    storage
        .process_event_fanout_batch(settings())
        .await
        .unwrap();
    install_purge(&f).await;
    let batch = purge(&storage).await;
    assert_eq!(
        complete_purge(&storage, &batch)
            .await
            .unwrap()
            .purged_events(),
        1
    );
    let after = storage.lifecycle_delivery_slot(id).await.unwrap().unwrap();
    assert_ne!(after.source_generation(), before.source_generation());
    assert_eq!(
        storage.lifecycle_delivery_slot(system).await.unwrap(),
        unrelated
    );
    f.cleanup().await;
}
