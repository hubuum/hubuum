//! Operational claims and review tokens belong to the pre-restore application.
use std::panic::{AssertUnwindSafe, resume_unwind};

use chrono::TimeDelta;
use futures_util::FutureExt;
use hubuum::events::EventContext;
use hubuum_domain::EventRetentionSettings;

use super::*;

async fn with_fixture(kind: StorageBackendKind, test: impl AsyncFnOnce(&RestoreContractFixture)) {
    let _guard = RESTORE_TEST_LOCK.lock().await;
    let pool = postgres_test_pool_with_timeout(&database_url(), 2, DEFAULT_DB_STATEMENT_TIMEOUT_MS);
    let fixture = RestoreContractFixture::new(kind, pool).await.unwrap();
    let storage = fixture.storage();
    let group = StorageRuntimeSettingsGroup::Events;
    let original = storage.load_runtime_settings().await.unwrap();
    let result = AssertUnwindSafe(test(&fixture)).catch_unwind().await;
    // Runtime policy is deployment state and survives even a successful restore.
    let current = storage.load_runtime_settings().await.unwrap();
    if original.record(group).assignment() != current.record(group).assignment() {
        storage
            .update_runtime_settings(StorageRuntimeSettingsUpdate::new(
                original.record(group).assignment().clone(),
                current.record(group).revision(),
                EventContext::system(),
            ))
            .await
            .unwrap();
    }
    fixture.restore_original().await.unwrap();
    if let Err(panic) = result {
        resume_unwind(panic);
    }
}

// Keep two different genuine audit facts, one per image, at the same integer
// locator. Both must be eligible for purge so a stale claim would delete data.
async fn retention_images(fixture: &RestoreContractFixture) -> [StorageBackupSnapshot; 2] {
    use StorageBackupHistorySection::{AuditEvents, TerminalEventDeliveries};
    let (state, history) = fixture.capture(true).await.unwrap().into_parts();
    let mut history = history.unwrap();
    let mut events = history.remove(&AuditEvents).unwrap();
    history.insert(TerminalEventDeliveries, Vec::new());
    let past = Utc::now() - TimeDelta::days(30);
    [events.pop().unwrap(), events.pop().unwrap()].map(|event| {
        let mut row = event.into_value();
        row["id"] = json!(1);
        row["occurred_at"] = json!(past);
        row["dispatched_at"] = json!(past);
        history.insert(
            AuditEvents,
            vec![StorageBackupRow::try_from_value(row).unwrap()],
        );
        StorageBackupSnapshot::try_new(state.clone(), Some(history.clone())).unwrap()
    })
}

async fn claim(storage: &impl EventRetentionStorage) -> StorageEventRetentionBatch {
    let batch = storage
        .claim_event_retention_batch(EventRetentionSettings::new(10, 10, 10).unwrap())
        .await
        .unwrap()
        .expect("one eligible audit event");
    assert_eq!(batch.events().len(), 1);
    batch
}

#[rstest]
#[case::pending(false)]
#[case::completed(true)]
#[tokio::test]
async fn logical_restore_fences_retention_claims_after_event_id_reuse(
    #[case] completed: bool,
    #[values(StorageBackendKind::Postgres, StorageBackendKind::Memory)] kind: StorageBackendKind,
) {
    with_fixture(kind, async |fixture| {
        let [first, second] = retention_images(fixture).await;
        let storage = fixture.storage();
        fixture.restore(first).await.unwrap();
        let old = claim(storage).await;
        if completed {
            let summary = storage
                .complete_event_retention_batch(old.id())
                .await
                .unwrap();
            assert_eq!(summary.purged_events(), 1);
        }

        fixture.restore(second).await.unwrap();
        match storage.complete_event_retention_batch(old.id()).await {
            Ok(summary) => assert!(!summary.did_work()),
            Err(error) => assert_eq!(error.kind(), StorageErrorKind::NotFound),
        }
        let fresh = claim(storage).await;
        assert_ne!(old.id(), fresh.id());
        assert_eq!(old.events()[0].id(), fresh.events()[0].id());
        let uuid = |batch: &StorageEventRetentionBatch| {
            let document: Value = serde_json::from_str(batch.events()[0].json()).unwrap();
            serde_json::from_value::<Uuid>(document["event_id"].clone()).unwrap()
        };
        assert_ne!(uuid(&old), uuid(&fresh));
    })
    .await;
}

#[rstest]
#[tokio::test]
async fn failed_restore_preserves_event_retention_claims(
    #[values(StorageBackendKind::Postgres, StorageBackendKind::Memory)] kind: StorageBackendKind,
) {
    with_fixture(kind, async |fixture| {
        let [first, second] = retention_images(fixture).await;
        let storage = fixture.storage();
        fixture.restore(first).await.unwrap();
        let pending = claim(storage).await;
        fixture.fail_restore(second).await.unwrap_err();
        let summary = storage
            .complete_event_retention_batch(pending.id())
            .await
            .unwrap();
        assert_eq!(summary.purged_events(), 1);
    })
    .await;
}

async fn configure_limits(storage: &impl RuntimeSettingsStorage) {
    let group = StorageRuntimeSettingsGroup::Events;
    let limits = StorageRuntimeSettingsValue::from_document(
        group,
        &json!({
            "fanout_batch_size": 1, "fanout_poll_interval_ms": 100,
            "delivery_batch_size": 1, "delivery_poll_interval_ms": 100,
            "delivery_max_attempts": 2, "delivery_transport_timeout_ms": 500,
            "retention_days": 3, "delivery_retention_days": 2, "purge_enabled": true,
            "purge_interval_seconds": 3600, "purge_batch_size": 10, "file_archive_enabled": false,
            "lifecycle_delivery": {
                "row_limit": 1, "payload_byte_limit": 8192,
                "scope_row_limit": 1, "scope_payload_byte_limit": 8192,
                "gap_slot_limit": 1, "delivery_visibility_seconds": 30, "gap_visibility_seconds": 60
            }
        }),
    )
    .unwrap();
    let current = storage.load_runtime_settings().await.unwrap();
    storage
        .update_runtime_settings(StorageRuntimeSettingsUpdate::new(
            StorageRuntimeSettingsAssignment::Managed(limits),
            current.record(group).revision(),
            EventContext::system(),
        ))
        .await
        .unwrap();
}

async fn reserve(
    storage: &impl EventFanoutStorage,
    subscription: ResourceIdentity,
) -> LifecycleDeliverySlot {
    storage
        .change_lifecycle_delivery(
            subscription,
            LifecycleDeliveryChange::Reserve {
                scope: LifecycleDeliveryScope::System,
            },
        )
        .await
        .unwrap();
    storage
        .lifecycle_delivery_slot(subscription)
        .await
        .unwrap()
        .unwrap()
}

#[rstest]
#[tokio::test]
async fn logical_restore_replaces_lifecycle_review_tokens(
    #[values(StorageBackendKind::Postgres, StorageBackendKind::Memory)] kind: StorageBackendKind,
    #[values(false, true)] include_history: bool,
) {
    with_fixture(kind, async |fixture| {
        let storage = fixture.storage();
        configure_limits(storage).await;
        let subscription = ResourceIdentity::generate();
        let old = reserve(storage, subscription).await;
        let snapshot = fixture.capture(include_history).await.unwrap();
        fixture.restore(snapshot).await.unwrap();
        assert!(
            storage
                .lifecycle_delivery_slot(subscription)
                .await
                .unwrap()
                .is_none()
        );
        let fresh = reserve(storage, subscription).await;
        assert_ne!(old.gap_id(), fresh.gap_id());
        assert_ne!(old.source_generation(), fresh.source_generation());
    })
    .await;
}

#[rstest]
#[tokio::test]
async fn failed_restore_preserves_lifecycle_review_tokens(
    #[values(StorageBackendKind::Postgres, StorageBackendKind::Memory)] kind: StorageBackendKind,
) {
    with_fixture(kind, async |fixture| {
        let storage = fixture.storage();
        configure_limits(storage).await;
        let subscription = ResourceIdentity::generate();
        let before = reserve(storage, subscription).await;
        let snapshot = fixture.capture(true).await.unwrap();
        fixture.fail_restore(snapshot).await.unwrap_err();
        assert_eq!(
            storage.lifecycle_delivery_slot(subscription).await.unwrap(),
            Some(before)
        );
    })
    .await;
}
