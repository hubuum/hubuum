use super::super::*;
use hubuum_domain::{EventFanoutSettings, EventRetentionSettings, ResourceIdentity};
use hubuum_events_core::EventId;
use hubuum_storage_core::{
    EventFanoutStorage, EventRetentionStorage,
    LifecycleDeliveryChange::{Complete, Reserve, Retire},
    LifecycleDeliveryScope,
};

const CAPACITY: &str =
    include_str!("../../migrations/2026-12-16-000001_lifecycle_delivery_capacity/up.sql");
const SYSTEM: hubuum_storage_core::LifecycleDeliveryChange = Reserve {
    scope: LifecycleDeliveryScope::System,
};

async fn fixture(slots: u64) -> Fixture {
    let f = Fixture::new(None).await;
    let grants = if database_role_tests_enabled() {
        let role = integration_test_database_roles()
            .runtime()
            .as_str()
            .to_owned();
        format!("GRANT SELECT, INSERT, UPDATE, DELETE ON events, event_deliveries, event_retention_batches, lifecycle_delivery_slots, lifecycle_delivery_reservations TO \"{role}\";
                GRANT SELECT ON system_maintenance, event_subscriptions, event_sinks, event_sink_collection_grants TO \"{role}\";")
    } else {
        String::new()
    };
    f.owner(&format!(
        "CREATE TABLE system_maintenance AS SELECT * FROM public.system_maintenance;
        CREATE TABLE events (LIKE public.events INCLUDING ALL);
        CREATE TABLE event_deliveries (LIKE public.event_deliveries INCLUDING ALL);
        CREATE TABLE event_retention_batches (LIKE public.event_retention_batches INCLUDING ALL);
        CREATE TABLE event_subscriptions (LIKE public.event_subscriptions INCLUDING ALL);
        CREATE TABLE event_sinks (LIKE public.event_sinks INCLUDING ALL);
        CREATE TABLE event_sink_collection_grants (LIKE public.event_sink_collection_grants INCLUDING ALL);
        {CAPACITY} {grants}"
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
    let event = EventId::new();
    let metadata =
        json!({"lifecycle":{"contract_version":1,"projection":"audit","scope":{"kind":"system"}}});
    f.owner(&format!(
        "INSERT INTO events (event_id,entity_type,action,actor_kind,summary,metadata)
        VALUES ('{}','lifecycle','created','system','policy created','{metadata}')",
        event.as_uuid()
    ))
    .await
    .unwrap();
    event
}

fn settings() -> EventFanoutSettings {
    EventFanoutSettings::new(1, 30_000).unwrap()
}

async fn purge(storage: &PostgresStorage) {
    // The retention advisory lock is shared even across isolated test schemas.
    let settings = EventRetentionSettings::new(10, 10, 10).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while storage
            .claim_event_retention_batch(settings)
            .await
            .unwrap()
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("retention must eventually acquire the database lock");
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
        include_str!("../../migrations/2026-12-16-000001_lifecycle_delivery_capacity/down.sql");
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
