use hubuum_storage_conformance::RecordingStorageObserver;
use hubuum_storage_core::{
    HistoryLifecycleControlChange, HistoryLifecycleStorage, HistoryPolicyKey, HistoryPolicyScope,
    HistoryRetentionHold, StorageIdentityHistoryKind,
};
use hubuum_storage_memory::MemoryStorage;

use super::*;
use crate::services::deletion_recovery::history_policy::settle_expired_hold;

impl Fixture {
    fn combined_worker(&self) -> AppContext {
        let options = serde_json::from_value(json!({
            "directory": self.root.join("repository"), "key": self.root.join("key"),
        }))
        .unwrap();
        AppContext::new(
            self.storage.clone(),
            Arc::new(LocalPermissionBackend::new(
                self.storage.clone(),
                "admin".into(),
            )),
        )
        .with_task_receipts(self.service.clone())
        .with_history_retention(options)
    }
}

#[actix_web::test]
async fn combined_worker_captures_pristine_history_only_in_the_task_sweep() {
    let observer = Arc::new(RecordingStorageObserver::default());
    let storage = StorageHandle::from_registered_backend_with_observer(
        MemoryStorage::new(),
        observer.clone(),
    );
    let fixture = Fixture::with_storage(storage, None, TaskPurgeBudget::default()).await;
    let context = fixture.combined_worker();
    let captures = || observer.operation_count("deletion_control", "capture_control_checkpoint");
    let before = captures();
    settle_expired_hold(&context).await.unwrap();
    fixture
        .service
        .try_sweep_task_retention(&context, Duration::from_secs(5))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(captures() - before, 1);
}

#[actix_web::test]
async fn combined_worker_preserves_contention_on_a_separate_history_repository() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let history = Fixture::new(None, TaskPurgeBudget::default()).await;
    let context = fixture
        .combined_worker()
        .with_history_retention(history.combined_worker().history_retention().clone());
    let _held = open_session(history.service.configuration().unwrap())
        .await
        .unwrap();
    assert!(settle_expired_hold(&context).await.unwrap());
}

async fn new_history_hold(fixture: &Fixture) -> HistoryLifecycleControlChange {
    let snapshot = fixture.storage.capture_history_lifecycle().await.unwrap();
    let key = HistoryPolicyKey::new(
        StorageIdentityHistoryKind::Object,
        HistoryPolicyScope::Deployment,
    )
    .unwrap();
    let hold = HistoryRetentionHold::new(
        Uuid::new_v4(),
        key,
        snapshot.observed_at(),
        None,
        fixture.owner,
    )
    .unwrap();
    snapshot
        .control()
        .create_hold(hold, snapshot.fence())
        .unwrap()
}

#[actix_web::test]
async fn combined_worker_repairs_an_unpublished_history_hold_even_when_none_are_due() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let committed = fixture
        .storage
        .commit_history_lifecycle(new_history_hold(&fixture).await)
        .await
        .unwrap();
    settle_expired_hold(&fixture.combined_worker())
        .await
        .unwrap();
    assert_eq!(
        fixture.checkpoint().history_lifecycle(),
        Some(committed.control().authority())
    );
}

#[actix_web::test]
async fn combined_worker_rejects_pristine_history_behind_an_independent_hold() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let context = fixture.combined_worker();
    let ticket = fixture
        .admit("pending-before-rollback", StorageTaskKind::Import)
        .await;
    let authority = new_history_hold(&fixture).await.next().authority().clone();
    let capture = fixture
        .storage
        .capture_control_checkpoint()
        .await
        .unwrap()
        .with_history_lifecycle(authority);
    open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap()
        .publish_control(&capture)
        .unwrap();
    let before = fixture.storage.read_task_control().await.unwrap();
    // A pristine primary alone must never authorize activating the ticket.
    settle_expired_hold(&context).await.unwrap();
    assert!(matches!(
        fixture
            .service
            .try_sweep_task_retention(&context, Duration::from_secs(5))
            .await,
        Err(ApiError::ServiceUnavailable(_))
    ));
    assert_eq!(fixture.storage.read_task_control().await.unwrap(), before);
    assert_eq!(
        fixture
            .storage
            .list_pending_task_admissions(8)
            .await
            .unwrap(),
        vec![ticket]
    );
}
