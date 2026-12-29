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
    let result = preserving_event_settings(&fixture, test).await;
    fixture.restore_original().await.unwrap();
    if let Err(panic) = result {
        resume_unwind(panic);
    }
}

async fn preserving_event_settings(
    fixture: &RestoreContractFixture,
    test: impl AsyncFnOnce(&RestoreContractFixture),
) -> std::thread::Result<()> {
    let storage = fixture.storage();
    let group = StorageRuntimeSettingsGroup::Events;
    let original = storage.load_runtime_settings().await.unwrap();
    let result = AssertUnwindSafe(test(fixture)).catch_unwind().await;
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
    result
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

#[cfg(unix)]
#[rstest]
#[tokio::test]
async fn physical_recovery_marks_delivery_history_unknown_without_releasing_the_tombstone(
    #[values(StorageBackendKind::Postgres, StorageBackendKind::Memory)] kind: StorageBackendKind,
) {
    use hubuum::test_support::prepare_history_read_fixture;

    super::history_expiry::with_control_recovery(kind, async |fixture, directory, key| {
        let result = preserving_event_settings(fixture, async |fixture| {
            let storage = fixture.storage();
            configure_limits(storage).await;
            let subscription = ResourceIdentity::generate();
            reserve(storage, subscription).await;
            storage
                .change_lifecycle_delivery(subscription, LifecycleDeliveryChange::Retire)
                .await
                .unwrap();
            let slot = async || {
                storage
                    .lifecycle_delivery_slot(subscription)
                    .await
                    .unwrap()
                    .unwrap()
            };
            let before = slot().await;
            assert!(before.retire_at().is_some());
            assert!(before.gap().is_none());

            // Recover and reapply the same authority without replacing the event stream.
            let history = storage.capture_history_lifecycle().await.unwrap();
            prepare_history_read_fixture(
                storage,
                history.control().authority().clone(),
                directory,
                key,
            )
            .await
            .unwrap();
            let recovered = storage.read_application_control().await.unwrap();
            assert_ne!(
                recovered.fence().incarnation(),
                history.fence().incarnation()
            );
            let after = slot().await;
            assert_eq!(after.continuity(), LifecycleDeliveryContinuity::RecoveryGap);
            assert_eq!(after.gap_id(), before.gap_id());
            assert_eq!(after.gap(), before.gap());
            assert_eq!(after.retire_at(), before.retire_at());
            assert_eq!(slot().await, after);
            let extra = storage
                .change_lifecycle_delivery(
                    ResourceIdentity::generate(),
                    LifecycleDeliveryChange::Reserve {
                        scope: LifecycleDeliveryScope::System,
                    },
                )
                .await;
            assert_eq!(extra.unwrap_err().kind(), StorageErrorKind::RateLimited);
        })
        .await;
        if let Err(panic) = result {
            resume_unwind(panic);
        }
    })
    .await;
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
        // Even without a retained omission, re-reserving the same subscription
        // cannot establish coverage for the replaced event stream.
        assert!(fresh.gap().is_none());
        assert_eq!(fresh.continuity(), LifecycleDeliveryContinuity::RecoveryGap);
        assert_eq!(
            storage.lifecycle_delivery_slot(subscription).await.unwrap(),
            Some(fresh)
        );
        assert_eq!(reserve(storage, subscription).await, fresh);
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
        // Memory starts fresh. The shared PostgreSQL restore database may have
        // crossed an earlier recovery boundary in another test.
        if kind == StorageBackendKind::Memory {
            assert_eq!(before.continuity(), LifecycleDeliveryContinuity::Unassessed);
        }
        let fence = storage.read_application_control().await.unwrap().fence();
        let snapshot = fixture.capture(true).await.unwrap();
        fixture.fail_restore(snapshot).await.unwrap_err();
        assert_eq!(
            storage.read_application_control().await.unwrap().fence(),
            fence
        );
        assert_eq!(
            storage.lifecycle_delivery_slot(subscription).await.unwrap(),
            Some(before)
        );
    })
    .await;
}
