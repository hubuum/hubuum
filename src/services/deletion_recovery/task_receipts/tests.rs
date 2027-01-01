use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::time::{Duration, SystemTime};

use chrono::Utc;
use hubuum_domain::{PrincipalId, TaskId};
use hubuum_events_core::EventContext;
use hubuum_storage_conformance::RecordingStorageObserver;
use hubuum_storage_core::{
    LogicalIdentityStorage, RuntimeIsolationDomain, StorageIdentitySubject, StorageIdentityTarget,
    StorageSchemaProfileArtifact, StorageTaskClaimRequest, StorageTaskCompletion,
    StorageTaskCompletionPayload, StorageTaskCreateRequest, StorageTaskEventInput,
    StorageTaskLeaseDuration, StorageTaskResultCounts, StorageTaskSubmissionOutcome,
    StorageTaskTerminalStatus, StorageTaskTerminalUpdate, StorageUserCreate, TaskControlChange,
    TaskControlRecovery, TaskExecutionStorage, TaskHoldChange, TaskHoldId, TaskHoldReason,
    TaskPurgeScope, TaskReceiptOutcome, TaskRetentionHold, TaskRetentionPolicy,
    TaskRetentionPolicyChange, TaskWorkerId, TaskWorkerKinds, UserStorage,
};
use hubuum_storage_memory::MemoryStorage;
use serde_json::json;
use tracing::instrument::WithSubscriber;
use tracing_subscriber::{EnvFilter, layer::SubscriberExt};
use uuid::Uuid;

use super::*;
use crate::logger::{HubuumLoggingFormat, test_support::JsonLogWriter};
use crate::permissions::{AppContext, LocalPermissionBackend};
use crate::services::deletion_recovery::tests::{after_lock_release, after_repository_release};
use crate::storage::StorageHandle;

mod admission_batches;
mod combined_worker;
mod erasure;
mod legacy_restore;

fn observed_storage() -> (StorageHandle, Arc<RecordingStorageObserver>) {
    let observer = Arc::new(RecordingStorageObserver::default());
    let storage = StorageHandle::from_registered_backend_with_observer(
        MemoryStorage::new(),
        observer.clone(),
    );
    (storage, observer)
}

struct Fixture {
    root: PathBuf,
    storage: StorageHandle,
    service: TaskReceiptService,
    actor: PrincipalId,
    owner: PrincipalIdentity,
}

impl Fixture {
    async fn new(details: Option<Duration>, budget: TaskPurgeBudget) -> Self {
        Self::with_storage(StorageHandle::memory(), details, budget).await
    }

    async fn with_storage(
        storage: StorageHandle,
        details: Option<Duration>,
        budget: TaskPurgeBudget,
    ) -> Self {
        Self::with_receipt_lifetime(storage, Duration::from_secs(3600), details, budget).await
    }

    async fn with_receipt_lifetime(
        storage: StorageHandle,
        receipts: Duration,
        details: Option<Duration>,
        budget: TaskPurgeBudget,
    ) -> Self {
        let actor = storage
            .create_user(StorageUserCreate::new(
                None,
                "retention-owner",
                "test-hash",
                None,
                None,
                EventContext::system(),
            ))
            .await
            .unwrap()
            .into_value()
            .into_parts()
            .id()
            .into();
        let evidence = storage
            .resolve_logical_identity(StorageIdentityTarget::Principal(actor))
            .await
            .unwrap();
        let Some(StorageIdentitySubject::Principal { identity }) = evidence.subject() else {
            panic!("fixture principal identity");
        };
        let owner = identity.known_identity().unwrap();
        let root = std::env::temp_dir().join(format!("hubuum-task-retention-{}", Uuid::new_v4()));
        let directory = root.join("repository");
        fs::create_dir_all(&directory).unwrap();
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
        let key = root.join("key");
        fs::write(&key, [71; 32]).unwrap();
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();
        super::super::checkpoint(&storage, &directory, &key, true)
            .await
            .unwrap();
        let options = serde_json::from_value(json!({"directory":directory,"key":key})).unwrap();
        let service = TaskReceiptService::configured(&options).await.unwrap();
        let mut state = storage.read_task_control().await.unwrap();
        let policy =
            TaskRetentionPolicy::new(state.policy().revision().next().unwrap(), receipts, details)
                .unwrap()
                .with_cleanup_budget(budget);
        let next = state.with_policy(policy).unwrap();
        state = storage
            .commit_task_control(TaskControlChange::new(state, next).unwrap())
            .await
            .unwrap();
        for activation in [
            TaskReceiptActivation::Backfilling {
                key_fingerprint: service.key_fingerprint().unwrap(),
            },
            TaskReceiptActivation::Protected {
                key_fingerprint: service.key_fingerprint().unwrap(),
            },
        ] {
            let next = state.with_activation(activation).unwrap();
            state = storage
                .commit_task_control(TaskControlChange::new(state, next).unwrap())
                .await
                .unwrap();
        }
        Self {
            root,
            storage,
            service,
            actor,
            owner,
        }
    }

    async fn admit(&self, key: &str, kind: StorageTaskKind) -> TaskAdmissionTicket {
        let key = IdempotencyKey::new(key).unwrap();
        let binding = self
            .service
            .prepare_submission(self.owner, &key, kind, "fixture.submit", &json!({}), None)
            .unwrap()
            .unwrap();
        let request = StorageTaskCreateRequest::builder(kind, self.actor, json!({}), 1)
            .idempotency_key(Some(key))
            .receipt_binding(Some(binding))
            .try_build()
            .unwrap();
        match self.storage.create_task(request).await.unwrap() {
            StorageTaskSubmissionOutcome::PendingProtection(ticket) => ticket,
            other => panic!("expected pending admission: {other:?}"),
        }
    }

    async fn complete(
        &self,
        key: &str,
        payload: StorageTaskCompletionPayload,
    ) -> (TaskAdmissionTicket, TaskId) {
        let ticket = self.admit(key, payload.task_kind()).await;
        let TaskActivationOutcome::Activated(task) = self
            .service
            .protect_admission(&self.storage, ticket.clone())
            .await
            .unwrap()
        else {
            panic!("fixture activation winner");
        };
        let claim = self
            .storage
            .claim_next_task(
                StorageTaskClaimRequest::new(
                    TaskWorkerId::generate(),
                    StorageTaskLeaseDuration::from_milliseconds(60000).unwrap(),
                )
                .with_kinds(TaskWorkerKinds::new(&[payload.task_kind()]).unwrap()),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claim.task().id(), task.id());
        self.storage
            .complete_task(StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    claim.lease().clone(),
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
                ),
                StorageTaskEventInput::new("succeeded", "Fixture task complete"),
                payload,
            ))
            .await
            .unwrap();
        (ticket, task.id())
    }

    fn checkpoint(&self) -> super::super::repository::DurableCheckpoint {
        let repository =
            CheckpointRepository::open(&self.root.join("repository"), &self.root.join("key"))
                .unwrap();
        after_lock_release(|| repository.latest())
    }

    fn worker_deadline(&self) -> SystemTime {
        let bytes = fs::read(self.root.join("repository/LOCK")).unwrap();
        let stamp = bytes.strip_prefix(b"HUBSWP01").unwrap();
        SystemTime::UNIX_EPOCH + Duration::from_nanos(u64::from_be_bytes(stamp.try_into().unwrap()))
    }

    fn set_worker_deadline(&self, until: SystemTime) -> SystemTime {
        let nanos = u64::try_from(
            until
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap();
        let bytes = [b"HUBSWP01".as_slice(), &nanos.to_be_bytes()].concat();
        fs::write(self.root.join("repository/LOCK"), bytes).unwrap();
        self.worker_deadline()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.root).unwrap();
    }
}

#[actix_web::test]
async fn contended_background_retention_leaves_authority_and_task_details_untouched() {
    let fixture = Fixture::new(Some(Duration::ZERO), TaskPurgeBudget::default()).await;
    let (_, task) = fixture
        .complete("busy-cleanup", StorageTaskCompletionPayload::Import)
        .await;
    let before = fixture.storage.read_task_control().await.unwrap();
    let _held = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();

    assert!(
        fixture
            .service
            .try_sweep_task_retention(&fixture.storage, Duration::from_secs(5))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(fixture.storage.read_task_control().await.unwrap(), before);
    assert!(fixture.storage.get_task_access(task).await.is_ok());
}

#[rstest::rstest]
#[case::prompt_cap(Duration::from_secs(5), Duration::from_millis(100))]
#[case::short_poll(Duration::from_millis(25), Duration::from_millis(25))]
#[actix_web::test]
async fn worker_recovers_pending_admissions_and_replaces_a_skewed_deadline(
    #[case] interval: Duration,
    #[case] pause: Duration,
) {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    fixture.admit("abandoned", StorageTaskKind::Import).await;
    fixture.set_worker_deadline(SystemTime::now() + Duration::from_secs(3600));

    // Bracket the time of publication. The deadline may already have passed
    // when this test resumes after the blocking filesystem work.
    let earliest = SystemTime::now() + pause;
    let progress = sweep_progress(&fixture, SweepSource::Worker(interval)).await;
    let latest = SystemTime::now() + pause;
    assert!((earliest..=latest).contains(&fixture.worker_deadline()));
    assert!(matches!(
        progress,
        TaskRetentionSweep::Protected {
            next: RetentionPoll::Prompt,
            ..
        }
    ));
    assert!(
        fixture
            .storage
            .list_pending_task_admissions(1)
            .await
            .unwrap()
            .is_empty()
    );
}

#[rstest::rstest]
#[case::truncated(b"HUBSWP01")]
#[case::unrecognized(b"not a sweep hint")]
#[case::extended(b"HUBSWP01untouched-extra")]
#[actix_web::test]
async fn worker_leaves_unknown_lock_contents_alone(#[case] bytes: &[u8]) {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    fixture
        .admit("unexpected-lock", StorageTaskKind::Import)
        .await;
    let lock = fixture.root.join("repository/LOCK");
    fs::write(&lock, bytes).unwrap();
    sweep_progress(&fixture, SweepSource::Worker(Duration::from_secs(5))).await;
    assert_eq!(fs::read(&lock).unwrap(), bytes);
    assert!(
        fixture
            .storage
            .list_pending_task_admissions(1)
            .await
            .unwrap()
            .is_empty()
    );
}

#[actix_web::test]
async fn another_worker_can_resume_pending_admissions_after_the_previous_worker_exits() {
    let mut fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let interval = Duration::from_secs(5);
    sweep_progress(&fixture, SweepSource::Worker(interval)).await;
    fixture
        .admit("pending-at-exit", StorageTaskKind::Import)
        .await;
    drop(std::mem::take(&mut fixture.service));
    // Advance past the hint without depending on the test runner's timing.
    fixture.set_worker_deadline(SystemTime::UNIX_EPOCH);
    let options = serde_json::from_value(json!({
        "directory": fixture.root.join("repository"),
        "key": fixture.root.join("key"),
    }))
    .unwrap();
    fixture.service = TaskReceiptService::configured(&options).await.unwrap();
    sweep_progress(&fixture, SweepSource::Worker(interval)).await;
    assert!(
        fixture
            .storage
            .list_pending_task_admissions(1)
            .await
            .unwrap()
            .is_empty()
    );
}

#[actix_web::test]
async fn deferred_worker_skips_head_read_until_its_next_attempt_is_due() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let configuration = fixture.service.configuration().unwrap();
    fs::write(fixture.root.join("repository/HEAD"), b"invalid").unwrap();
    // Exercise the session request directly so the test need not complete
    // a round trip inside the production 100 ms scheduling window.
    let pause = Duration::from_secs(60);
    let request = || try_requested_session(configuration, SessionRequest::WorkerSweep(pause));
    let deadline = fixture.set_worker_deadline(SystemTime::now() + pause);
    // A shared mount may round modification times to whole seconds.
    // Only the scheduling record inside LOCK should matter.
    fs::File::options()
        .write(true)
        .open(fixture.root.join("repository/LOCK"))
        .unwrap()
        .set_modified(SystemTime::UNIX_EPOCH)
        .unwrap();
    let (_, session) = request().await.unwrap();
    assert!(session.is_none());
    assert_eq!(fixture.worker_deadline(), deadline);

    fixture.set_worker_deadline(SystemTime::UNIX_EPOCH);
    assert!(request().await.is_err());
}

#[rstest::rstest]
#[case::administrator(false)]
#[case::submission(true)]
#[actix_web::test]
async fn foreground_publication_preserves_the_worker_deadline(#[case] submission: bool) {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let ticket = fixture.admit("foreground", StorageTaskKind::Import).await;
    let deadline = fixture.set_worker_deadline(SystemTime::now() + Duration::from_millis(100));
    if submission {
        fixture
            .service
            .protect_admission(&fixture.storage, ticket)
            .await
            .unwrap();
    } else {
        fixture
            .service
            .sweep_task_retention(&fixture.storage)
            .await
            .unwrap();
    }
    assert_eq!(fixture.worker_deadline(), deadline);
    assert!(
        fixture
            .storage
            .list_pending_task_admissions(1)
            .await
            .unwrap()
            .is_empty()
    );
}

#[actix_web::test]
async fn failed_worker_preparation_leaves_the_previous_deadline_untouched() {
    let fixture = Fixture::new(Some(Duration::ZERO), TaskPurgeBudget::new(1, 1).unwrap()).await;
    fixture
        .complete("oversized", StorageTaskCompletionPayload::Import)
        .await;
    let previous = fixture.set_worker_deadline(SystemTime::UNIX_EPOCH);
    let result = fixture
        .service
        .try_sweep_task_retention(&fixture.storage, Duration::from_secs(5))
        .await;
    assert!(matches!(result, Err(ApiError::ServiceUnavailable(message))
        if message == "Task purge manifest exceeds the selection byte budget"));
    assert_eq!(fixture.worker_deadline(), previous);
}

// Complete exactly one unsuccessful poll while the initial publisher still
// owns LOCK. Parking this request models the interval between two retries.
async fn waiting_status(configuration: &Arc<Configuration>) -> SessionRequest {
    let (request, session) = try_requested_session(configuration, SessionRequest::Status)
        .await
        .unwrap();
    assert!(session.is_none());
    let independent = fs::File::open(&configuration.directory).unwrap();
    assert!(matches!(
        independent.try_lock_shared(),
        Err(fs::TryLockError::WouldBlock)
    ));
    request
}

#[actix_web::test]
async fn waiting_status_gets_the_next_session_before_another_worker_sweep() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let configuration = fixture.service.configuration().unwrap();
    let mut held = open_session(configuration).await.unwrap();
    let status = waiting_status(configuration).await;
    // The current publisher can still finish. Status must authenticate its
    // new HEAD even though the reservation predates that publication.
    let capture = fixture.storage.capture_control_checkpoint().await.unwrap();
    held.publish_control(&capture).unwrap();
    let identity = held.checkpoint().identity().to_owned();
    drop(held);
    // Confirm LOCK itself has actually been released before testing the handoff.
    assert_eq!(fixture.checkpoint().identity(), identity);
    assert!(
        fixture
            .service
            .try_sweep_task_retention(&fixture.storage, Duration::from_secs(5))
            .await
            .unwrap()
            .is_none()
    );
    let session = wait_for_session(configuration, status)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session.checkpoint().identity(), identity);
}

#[actix_web::test]
async fn cancelling_a_waiting_status_releases_the_turn() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let configuration = fixture.service.configuration().unwrap();
    let held = open_session(configuration).await.unwrap();
    let status = waiting_status(configuration).await;
    drop(held);
    // History maintenance opens this generic path independently of the task service.
    let next =
        || CheckpointRepository::open(&configuration.directory, &configuration.key_file).unwrap();
    after_lock_release(|| next().latest());
    assert!(next().try_into_session().unwrap().is_none());
    drop(status);
    after_lock_release(|| next().into_session());
}

#[actix_web::test]
async fn status_timeout_releases_the_turn_without_stealing_publication() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let configuration = fixture.service.configuration().unwrap();
    let held = open_session(configuration).await.unwrap();
    let result = fixture.service.status_session().await;
    assert!(matches!(result, Err(ApiError::ServiceUnavailable(message))
        if message == "Control repository is busy; retry without bypassing protection"));
    drop(held);
    after_repository_release(|| open_session(configuration))
        .await
        .unwrap();
}

#[actix_web::test]
async fn queued_status_rejects_a_replaced_directory() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let configuration = fixture.service.configuration().unwrap();
    let held = open_session(configuration).await.unwrap();
    let status = waiting_status(configuration).await;
    fs::rename(&configuration.directory, fixture.root.join("previous")).unwrap();
    fs::create_dir(&configuration.directory).unwrap();
    fs::set_permissions(&configuration.directory, fs::Permissions::from_mode(0o700)).unwrap();
    drop(held);
    let result = try_requested_session(configuration, status).await;
    assert!(matches!(result, Err(ApiError::ServiceUnavailable(message))
        if message.contains("repository changed")));
}

#[actix_web::test]
async fn queued_status_rechecks_the_key_after_a_publisher_exits() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let configuration = fixture.service.configuration().unwrap();
    let held = open_session(configuration).await.unwrap();
    let status = waiting_status(configuration).await;
    fs::write(&configuration.key_file, [72; 32]).unwrap();
    drop(held);
    let result = try_requested_session(configuration, status).await;
    assert!(matches!(result, Err(ApiError::ServiceUnavailable(message))
        if message.contains("authentication key changed")));
}

#[actix_web::test]
async fn explicit_retention_sweep_still_rejects_repository_contention() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let _held = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();
    let result = fixture.service.sweep_task_retention(&fixture.storage).await;
    assert!(matches!(result, Err(ApiError::ServiceUnavailable(message))
        if message == "Control repository is busy; retry without bypassing protection"));
}

#[actix_web::test]
async fn worker_cleanup_contention_does_not_abort_the_task_iteration() {
    let fixture = Fixture::new(Some(Duration::ZERO), TaskPurgeBudget::default()).await;
    let (_, task) = fixture
        .complete("worker-busy-cleanup", StorageTaskCompletionPayload::Import)
        .await;
    let permissions = Arc::new(LocalPermissionBackend::new(
        fixture.storage.clone(),
        "admin".to_owned(),
    ));
    let context = AppContext::new(fixture.storage.clone(), permissions)
        .with_task_receipts(fixture.service.clone());
    let _held = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();

    crate::tasks::cleanup_task_outputs_for_test(&context)
        .await
        .unwrap();
    assert!(fixture.storage.get_task_access(task).await.is_ok());
}

#[derive(Clone, Copy)]
enum CleanupFailure {
    MissingKey,
    ChangedKey,
    InvalidLock,
}

#[rstest::rstest]
#[case::missing_key(CleanupFailure::MissingKey)]
#[case::changed_key(CleanupFailure::ChangedKey)]
#[case::invalid_lock(CleanupFailure::InvalidLock)]
#[actix_web::test]
async fn background_retention_preserves_protection_failures(#[case] failure: CleanupFailure) {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let _held = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();
    let key = fixture.root.join("key");
    match failure {
        CleanupFailure::ChangedKey => fs::write(&key, [99; 32]).unwrap(),
        CleanupFailure::MissingKey => fs::remove_file(&key).unwrap(),
        CleanupFailure::InvalidLock => {
            let lock = fixture.root.join("repository/LOCK");
            fs::remove_file(&lock).unwrap();
            fs::create_dir(lock).unwrap();
        }
    }
    assert!(
        fixture
            .service
            .try_sweep_task_retention(&fixture.storage, Duration::from_secs(5))
            .await
            .is_err()
    );
}

#[actix_web::test]
async fn changed_signing_key_fails_before_selecting_a_fresh_namespace() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let wrong_key = fixture.root.join("wrong-key");
    fs::write(&wrong_key, [72; 32]).unwrap();
    fs::set_permissions(&wrong_key, fs::Permissions::from_mode(0o600)).unwrap();
    let options = serde_json::from_value(
        json!({"directory":fixture.root.join("repository"),"key":wrong_key}),
    )
    .unwrap();
    let wrong = TaskReceiptService::configured(&options).await.unwrap();
    let binding = wrong
        .prepare_submission(
            fixture.owner,
            &IdempotencyKey::new("new-key").unwrap(),
            StorageTaskKind::Import,
            "fixture.submit",
            &json!({}),
            None,
        )
        .unwrap()
        .unwrap();
    let before = fixture.storage.read_task_control().await.unwrap();
    assert!(matches!(
        wrong
            .resolve_submission(&fixture.storage, binding.lookup().clone())
            .await,
        Err(ApiError::ServiceUnavailable(_))
    ));
    assert_eq!(fixture.storage.read_task_control().await.unwrap(), before);
}

#[actix_web::test]
async fn sweep_report_uses_its_verified_snapshot_without_reacquiring_the_repository() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let outcome = fixture
        .service
        .sweep_task_retention(&fixture.storage)
        .await
        .unwrap();
    let TaskRetentionCompletion::Protected { checkpoint, .. } = &outcome.completion else {
        panic!("protected cleanup outcome");
    };
    let identity = checkpoint.identity().to_owned();
    let revision = checkpoint.task_control().unwrap().revision().value();
    let _publisher = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();
    fixture
        .admit("unacknowledged-after-sweep", StorageTaskKind::Import)
        .await;
    assert!(
        fixture
            .storage
            .read_task_control()
            .await
            .unwrap()
            .revision()
            .value()
            > revision
    );

    let output = super::super::task_admin::report_sweep(
        &fixture.storage,
        &fixture.root.join("repository"),
        &fixture.root.join("key"),
        outcome,
    )
    .await
    .unwrap();
    let output = serde_json::to_value(output).unwrap();
    assert_eq!(output["checkpoint"], identity);
    assert_eq!(output["task_revision"], revision);
}

#[rstest::rstest]
#[case::covered(true, false, true)]
#[case::newer_selection(true, true, false)]
#[case::unpublished_terminal(false, false, false)]
#[actix_web::test]
async fn expiry_reuses_only_a_checkpoint_covering_the_selected_revision_and_anchors(
    #[case] publish_terminal: bool,
    #[case] newer_admission: bool,
    #[case] covered: bool,
) {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let state = fixture.storage.read_task_control().await.unwrap();
    fixture
        .storage
        .replace_task_retention_policy(TaskRetentionPolicyChange::new(
            state.policy().revision(),
            TaskRetentionPolicy::new(
                state.policy().revision().next().unwrap(),
                Duration::from_secs(1),
                None,
            )
            .unwrap(),
        ))
        .await
        .unwrap();
    fixture
        .complete("expiry-proof", StorageTaskCompletionPayload::Import)
        .await;
    let session = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();
    let session = if publish_terminal {
        publish_current(&fixture.storage, session).await.unwrap()
    } else {
        session
    };
    if newer_admission {
        fixture
            .admit("new-after-proof", StorageTaskKind::Import)
            .await;
    }
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let batch = fixture
        .storage
        .select_expired_task_receipts(ReceiptExpirySelection::new(1000).unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt_expiry_is_covered(&session, &batch), covered);
}

#[rstest::rstest]
#[case::normal_poll(Duration::from_millis(50), false)]
#[case::runtime_refresh(Duration::from_secs(30), true)]
#[actix_web::test]
async fn idle_protected_maintenance_rechecks_new_work_before_the_output_cleanup_interval(
    #[case] interval: Duration,
    #[case] refresh: bool,
) {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let context = AppContext::new(
        fixture.storage.clone(),
        Arc::new(LocalPermissionBackend::new(
            fixture.storage.clone(),
            "admin".to_owned(),
        )),
    )
    .with_task_receipts(fixture.service.clone());
    let head = fixture.root.join("repository/HEAD");
    let original = fs::read(&head).unwrap();
    let shutdown = crate::lifecycle::ShutdownSignal::new();
    let maintenance = actix_rt::spawn(crate::tasks::run_task_maintenance_for_test(
        context,
        interval,
        shutdown.clone(),
    ));
    let completed = tokio::time::timeout(Duration::from_secs(5), async {
        // The fixture's initial checkpoint predates protection activation. Its
        // replacement identifies the first idle maintenance pass. Reading this
        // atomically replaced file is synchronization only, not authority proof.
        while fs::read(&head).unwrap() == original {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Wait until that pass releases publication ownership before adding work.
        let idle = fixture
            .service
            .configuration()
            .unwrap()
            .publication
            .lock()
            .await;
        let ticket = fixture.admit("after-idle", StorageTaskKind::Import).await;
        drop(idle);
        if refresh {
            // Applying the initial snapshot must wake the worker even if
            // its previous idle timer has another 30 seconds left.
            fixture.storage.refresh_runtime_settings().await.unwrap();
        }
        while fixture
            .storage
            .list_pending_task_admissions(8)
            .await
            .unwrap()
            .contains(&ticket)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    shutdown.request();
    maintenance.await.unwrap();
    completed.expect("an idle protected pass must not postpone new admissions for the 300-second output interval");
}

#[actix_web::test]
async fn background_maintenance_respects_another_repository_publisher() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    for index in 0..=MAX_PENDING_ADMISSIONS_PER_PASS {
        fixture
            .admit(
                &format!("maintenance-fairness-{index}"),
                StorageTaskKind::Import,
            )
            .await;
    }
    // Complete exactly one bounded pass, then let an independent publisher own
    // the repository while background maintenance still has admission debt.
    fixture
        .service
        .sweep_task_retention(&fixture.storage)
        .await
        .unwrap();
    let publication = try_open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap()
        .expect("a bounded pass must release publication ownership");
    let context = AppContext::new(
        fixture.storage.clone(),
        Arc::new(LocalPermissionBackend::new(
            fixture.storage.clone(),
            "admin".to_owned(),
        )),
    )
    .with_task_receipts(fixture.service.clone());
    let shutdown = crate::lifecycle::ShutdownSignal::new();
    let maintenance = actix_rt::spawn(crate::tasks::run_task_maintenance_for_test(
        context,
        Duration::from_secs(30),
        shutdown.clone(),
    ));
    tokio::time::sleep(Duration::from_millis(250)).await;
    let remaining = fixture
        .storage
        .list_pending_task_admissions(64)
        .await
        .unwrap();
    shutdown.request();
    tokio::time::timeout(Duration::from_secs(2), maintenance)
        .await
        .expect("shutdown must interrupt the maintenance pause")
        .unwrap();
    drop(publication);
    assert_eq!(
        remaining.len(),
        1,
        "another publisher's session must exclude maintenance mutations"
    );
}

#[rstest::rstest]
#[case::productive(false)]
#[case::temporarily_contended(true)]
#[actix_web::test]
async fn background_maintenance_drains_debt_without_the_idle_poll_delay(
    #[case] initially_contended: bool,
) {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    for index in 0..=MAX_PENDING_ADMISSIONS_PER_PASS {
        fixture
            .admit(
                &format!("maintenance-debt-{index}"),
                StorageTaskKind::Import,
            )
            .await;
    }
    let publication = if initially_contended {
        Some(
            open_session(fixture.service.configuration().unwrap())
                .await
                .unwrap(),
        )
    } else {
        None
    };
    let context = AppContext::new(
        fixture.storage.clone(),
        Arc::new(LocalPermissionBackend::new(
            fixture.storage.clone(),
            "admin".to_owned(),
        )),
    )
    .with_task_receipts(fixture.service.clone());
    let shutdown = crate::lifecycle::ShutdownSignal::new();
    let maintenance = actix_rt::spawn(crate::tasks::run_task_maintenance_for_test(
        context,
        Duration::from_secs(30),
        shutdown.clone(),
    ));
    if initially_contended {
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    drop(publication);
    let drained = tokio::time::timeout(Duration::from_secs(5), async {
        while !fixture
            .storage
            .list_pending_task_admissions(64)
            .await
            .unwrap()
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    shutdown.request();
    maintenance.await.unwrap();
    drained
        .expect("productive and contended maintenance must resume before the 30-second idle poll");
}

#[actix_web::test]
async fn pending_admissions_use_only_the_sweeps_initial_authority_capture() {
    let (storage, observer) = observed_storage();
    let fixture = Fixture::with_storage(storage, None, TaskPurgeBudget::default()).await;
    fixture.admit("one-capture", StorageTaskKind::Import).await;
    let captures = || observer.operation_count("deletion_control", "capture_control_checkpoint");
    let before = captures();
    fixture
        .service
        .sweep_task_retention(&fixture.storage)
        .await
        .unwrap();
    assert_eq!(captures() - before, 1);
    assert!(
        fixture
            .storage
            .list_pending_task_admissions(1)
            .await
            .unwrap()
            .is_empty()
    );
}

#[actix_web::test]
async fn abandoned_pending_admissions_activate_in_bounded_passes() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    for index in 0..=MAX_PENDING_ADMISSIONS_PER_PASS {
        fixture
            .admit(&format!("pending-{index}"), StorageTaskKind::Import)
            .await;
    }
    assert!(
        fixture
            .storage
            .claim_next_task(
                StorageTaskClaimRequest::new(
                    TaskWorkerId::generate(),
                    StorageTaskLeaseDuration::from_milliseconds(60000).unwrap()
                )
                .with_kinds(TaskWorkerKinds::new(&[StorageTaskKind::Import]).unwrap())
            )
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        fixture
            .service
            .sweep_task_retention(&fixture.storage)
            .await
            .unwrap()
            .progress(),
        TaskRetentionSweep::Protected {
            next: RetentionPoll::Prompt,
            ..
        }
    ));
    assert_eq!(
        fixture
            .storage
            .list_pending_task_admissions(64)
            .await
            .unwrap()
            .len(),
        1
    );
    fixture
        .service
        .sweep_task_retention(&fixture.storage)
        .await
        .unwrap();
    assert!(
        fixture
            .storage
            .list_pending_task_admissions(64)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        fixture
            .storage
            .claim_next_task(
                StorageTaskClaimRequest::new(
                    TaskWorkerId::generate(),
                    StorageTaskLeaseDuration::from_milliseconds(60000).unwrap()
                )
                .with_kinds(TaskWorkerKinds::new(&[StorageTaskKind::Import]).unwrap())
            )
            .await
            .unwrap()
            .is_some()
    );
}

#[actix_web::test]
async fn output_only_cleanup_is_checkpointed_when_detail_retention_is_disabled() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    assert_eq!(
        fixture
            .storage
            .read_task_retention_policy()
            .await
            .unwrap()
            .details_after_terminal(),
        None
    );
    let (_, task) = fixture
        .complete(
            "profile",
            StorageTaskCompletionPayload::SchemaProfiling(
                StorageSchemaProfileArtifact::new(
                    json!({"profile":"expired"}),
                    Utc::now() - chrono::Duration::seconds(1),
                )
                .unwrap(),
            ),
        )
        .await;
    assert!(matches!(
        fixture
            .service
            .sweep_task_retention(&fixture.storage)
            .await
            .unwrap()
            .progress(),
        TaskRetentionSweep::Protected {
            rows: 1,
            next: RetentionPoll::Prompt,
            ..
        }
    ));
    assert!(fixture.storage.get_task_access(task).await.is_ok());
    let state = fixture.storage.read_task_control().await.unwrap();
    assert_eq!(state.purge_batches().len(), 1);
    let decision = state.purge_batches().values().next().unwrap();
    assert_eq!(
        decision.ticket().manifest().scope(),
        TaskPurgeScope::ExpiredOutputs
    );
    assert!(decision.removed().is_some());
    assert_eq!(fixture.checkpoint().task_control(), Some(&state));
}

async fn prepare_held_manifest(fixture: &Fixture, key: &str) -> TaskPurgeTicket {
    let (held, _) = fixture
        .complete(key, StorageTaskCompletionPayload::Import)
        .await;
    let old = fixture
        .storage
        .prepare_task_details_purge(
            TaskPurgeSelection::new(64, TaskPurgeBudget::default()).unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    let hold = TaskRetentionHold::new(
        TaskHoldId::generate(),
        held.receipt().task(),
        Utc::now(),
        None,
        TaskHoldReason::Operator,
    )
    .unwrap();
    fixture
        .storage
        .change_task_hold(TaskHoldChange::new(
            &fixture.storage.read_task_control().await.unwrap(),
            hold,
        ))
        .await
        .unwrap();
    old
}

async fn sweep_progress(fixture: &Fixture, source: SweepSource) -> TaskRetentionSweep {
    after_repository_release(|| async {
        fixture
            .service
            .try_sweep_with_checkpoint(&fixture.storage, source)
            .await?
            .ok_or_else(repository_busy)
    })
    .await
    .unwrap()
    .progress()
}

#[actix_web::test]
async fn a_full_pass_of_held_manifests_allows_fresh_worker_cleanup() {
    let fixture = Fixture::new(Some(Duration::ZERO), TaskPurgeBudget::default()).await;
    let mut held = Vec::new();
    for index in 0..MAX_PURGE_BATCHES_PER_PASS {
        held.push(prepare_held_manifest(&fixture, &format!("held-{index}")).await);
    }
    // Record an attempt on every blocker. Polling promptly here would spin.
    assert!(matches!(
        sweep_progress(&fixture, SweepSource::Worker(Duration::ZERO)).await,
        TaskRetentionSweep::Protected {
            next: RetentionPoll::Idle,
            ..
        }
    ));
    let (free, _) = fixture
        .complete("free", StorageTaskCompletionPayload::Import)
        .await;
    assert!(matches!(
        sweep_progress(&fixture, SweepSource::Worker(Duration::ZERO)).await,
        TaskRetentionSweep::Protected {
            next: RetentionPoll::Prompt,
            ..
        }
    ));
    let state = fixture.storage.read_task_control().await.unwrap();
    for ticket in held {
        assert!(
            state.purge_batches()[&ticket.manifest().id()]
                .removed()
                .is_none()
        );
    }
    assert!(state.purge_batches().values().any(|decision| {
        decision.removed().is_some()
            && decision
                .ticket()
                .manifest()
                .tasks()
                .contains(&free.receipt().task())
    }));
    assert_eq!(fixture.checkpoint().task_control(), Some(&state));
}

#[actix_web::test]
async fn held_old_manifest_does_not_prevent_new_unheld_cleanup() {
    let fixture = Fixture::new(Some(Duration::ZERO), TaskPurgeBudget::default()).await;
    let old = prepare_held_manifest(&fixture, "held").await;
    assert_eq!(
        fixture
            .storage
            .list_pending_task_purges(MAX_PURGE_BATCHES_PER_PASS)
            .await
            .unwrap()
            .len(),
        1
    );
    let (free, _) = fixture
        .complete("free", StorageTaskCompletionPayload::Import)
        .await;
    fixture
        .service
        .sweep_task_retention(&fixture.storage)
        .await
        .unwrap();
    let state = fixture.storage.read_task_control().await.unwrap();
    assert!(
        state.purge_batches()[&old.manifest().id()]
            .removed()
            .is_none()
    );
    let free = state
        .purge_batches()
        .values()
        .find(|decision| {
            decision
                .ticket()
                .manifest()
                .tasks()
                .contains(&free.receipt().task())
        })
        .unwrap();
    assert!(free.removed().is_some());
    assert_eq!(
        fixture.storage.list_pending_task_purges(8).await.unwrap(),
        vec![old]
    );
    assert_eq!(fixture.checkpoint().task_control(), Some(&state));
}

async fn sweep_during_grouping(fixture: &Fixture) -> RetentionPoll {
    fixture
        .service
        .configuration()
        .unwrap()
        .publication
        .lock()
        .await
        .resume_at = Some(Instant::now() + DETAIL_BATCH_WINDOW);
    let progress = fixture
        .service
        .try_sweep_task_retention(&fixture.storage, Duration::from_secs(5))
        .await
        .unwrap();
    let Some(TaskRetentionSweep::Protected { next, .. }) = progress else {
        panic!("expected a protected sweep");
    };
    next
}

#[actix_web::test]
async fn pending_admission_keeps_prompt_retries_during_detail_grouping() {
    let fixture = Fixture::new(Some(Duration::ZERO), TaskPurgeBudget::default()).await;
    fixture.admit("waiting", StorageTaskKind::Import).await;
    assert_eq!(sweep_during_grouping(&fixture).await, RetentionPoll::Prompt);
}

#[rstest::rstest]
#[case::at_limit(1, RetentionPoll::Prompt)]
#[case::below_limit(2, RetentionPoll::Grouping)]
#[actix_web::test]
async fn only_spare_receipt_capacity_allows_grouping(
    #[case] limit: u32,
    #[case] expected: RetentionPoll,
) {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let revision = fixture
        .storage
        .read_task_control()
        .await
        .unwrap()
        .policy()
        .revision();
    let policy = TaskRetentionPolicy::new(revision.next().unwrap(), Duration::from_secs(1), None)
        .unwrap()
        .with_cleanup_budget(TaskPurgeBudget::new(limit, TaskPurgeBudget::MAX_BYTES).unwrap());
    fixture
        .storage
        .replace_task_retention_policy(TaskRetentionPolicyChange::new(revision, policy))
        .await
        .unwrap();
    fixture
        .complete("expiry", StorageTaskCompletionPayload::Import)
        .await;
    let state = fixture.storage.read_task_control().await.unwrap();
    let expiry = state.receipts().first().unwrap().expires_at().unwrap();
    tokio::time::sleep(
        (expiry - Utc::now()).to_std().unwrap_or_default() + Duration::from_millis(20),
    )
    .await;
    assert_eq!(sweep_during_grouping(&fixture).await, expected);
    assert!(
        fixture
            .storage
            .read_task_control()
            .await
            .unwrap()
            .receipts()
            .is_empty()
    );
}

#[actix_web::test]
async fn background_detail_selections_group_arrivals_after_a_partial_manifest() {
    let fixture = Fixture::new(Some(Duration::ZERO), TaskPurgeBudget::default()).await;
    let sweep = || {
        fixture
            .service
            .try_sweep_task_retention(&fixture.storage, Duration::ZERO)
    };
    fixture
        .complete("first", StorageTaskCompletionPayload::Import)
        .await;
    sweep().await.unwrap().unwrap();
    for key in ["second", "third"] {
        fixture
            .complete(key, StorageTaskCompletionPayload::Import)
            .await;
    }
    assert!(matches!(
        sweep().await.unwrap(),
        Some(TaskRetentionSweep::Protected {
            next: RetentionPoll::Grouping,
            ..
        })
    ));
    assert_eq!(
        fixture
            .storage
            .read_task_control()
            .await
            .unwrap()
            .purge_batches()
            .len(),
        1
    );

    // Advance only this process's selection schedule, never the expiry clocks.
    fixture
        .service
        .configuration()
        .unwrap()
        .publication
        .lock()
        .await
        .resume_at = Some(Instant::now());
    sweep().await.unwrap().unwrap();
    let state = fixture.storage.read_task_control().await.unwrap();
    let mut sizes: Vec<_> = state
        .purge_batches()
        .values()
        .filter(|batch| batch.removed().is_some())
        .map(|batch| batch.ticket().manifest().tasks().len())
        .collect();
    sizes.sort_unstable();
    assert_eq!(sizes, [1, 2]);
}

#[rstest::rstest]
#[case::explicit_sweep(SweepSource::Administrator, 64, Duration::ZERO, false)]
#[case::partial(SweepSource::Worker(Duration::from_secs(5)), 64, Duration::ZERO, true)]
#[case::full_budget(SweepSource::Worker(Duration::from_secs(5)), 1, Duration::ZERO, false)]
#[case::end_of_window(
    SweepSource::Worker(Duration::from_secs(5)),
    64,
    DETAIL_BATCH_WINDOW,
    false
)]
#[actix_web::test]
async fn only_a_partial_detail_manifest_defers_worker_selection(
    #[case] source: SweepSource,
    #[case] rows: u32,
    #[case] elapsed: Duration,
    #[case] deferred: bool,
) {
    let budget = TaskPurgeBudget::new(rows, TaskPurgeBudget::MAX_BYTES).unwrap();
    let fixture = Fixture::new(Some(Duration::ZERO), budget).await;
    fixture
        .complete("partial", StorageTaskCompletionPayload::Import)
        .await;
    let selection = TaskPurgeSelection::new(MAX_SELECTED_TASKS, budget).unwrap();
    let ticket = fixture
        .storage
        .prepare_task_details_purge(selection)
        .await
        .unwrap()
        .unwrap();
    let mut schedule = DetailBatchSchedule::default();
    let now = Instant::now();
    schedule.prepared(&ticket, selection, now);
    assert_eq!(schedule.deferred(source, now + elapsed), deferred);
}

#[actix_web::test]
async fn deferred_details_do_not_block_prepared_purges() {
    let budget = TaskPurgeBudget::default();
    let fixture = Fixture::new(Some(Duration::ZERO), budget).await;
    fixture
        .complete("pending", StorageTaskCompletionPayload::Import)
        .await;
    let ticket = fixture
        .storage
        .prepare_task_details_purge(TaskPurgeSelection::new(MAX_SELECTED_TASKS, budget).unwrap())
        .await
        .unwrap()
        .unwrap();
    fixture
        .service
        .configuration()
        .unwrap()
        .publication
        .lock()
        .await
        .resume_at = Some(Instant::now() + DETAIL_BATCH_WINDOW);
    fixture
        .service
        .try_sweep_task_retention(&fixture.storage, Duration::from_secs(5))
        .await
        .unwrap()
        .unwrap();
    let state = fixture.storage.read_task_control().await.unwrap();
    assert!(
        state.purge_batches()[&ticket.manifest().id()]
            .removed()
            .is_some()
    );
}

#[rstest::rstest]
#[case::worker(SweepSource::Worker(Duration::ZERO))]
#[case::administrator(SweepSource::Administrator)]
#[actix_web::test]
async fn each_sweep_acknowledges_only_its_page_of_pending_purges(#[case] source: SweepSource) {
    // Leave room in both physical budgets so only the manifest limit binds.
    let budget = TaskPurgeBudget::default();
    let fixture = Fixture::new(Some(Duration::ZERO), budget).await;
    let selection = TaskPurgeSelection::new(1, budget).unwrap();
    for index in 0..9 {
        fixture
            .complete(
                &format!("page-{index}"),
                StorageTaskCompletionPayload::Import,
            )
            .await;
        fixture
            .storage
            .prepare_task_details_purge(selection)
            .await
            .unwrap()
            .unwrap();
    }
    let pending = fixture.storage.list_pending_task_purges(9).await.unwrap();
    assert_eq!(pending.len(), 9);
    for count in [8, 9] {
        assert!(matches!(
            sweep_progress(&fixture, source).await,
            TaskRetentionSweep::Protected {
                next: RetentionPoll::Prompt,
                ..
            }
        ));
        let state = fixture.storage.read_task_control().await.unwrap();
        for (index, ticket) in pending.iter().enumerate() {
            let decision = &state.purge_batches()[&ticket.manifest().id()];
            assert_eq!(decision.removed().is_some(), index < count);
        }
        assert_eq!(fixture.checkpoint().task_control(), Some(&state));
    }
}

#[actix_web::test]
async fn retention_sweep_batches_multiple_manifests_before_acknowledging_completion() {
    let fixture = Fixture::new(Some(Duration::ZERO), TaskPurgeBudget::default()).await;
    let mut expected = BTreeSet::new();
    for index in 0..129 {
        let (ticket, _) = fixture
            .complete(
                &format!("batched-{index}"),
                StorageTaskCompletionPayload::Import,
            )
            .await;
        expected.insert(ticket.receipt().task());
    }
    fixture
        .service
        .sweep_task_retention(&fixture.storage)
        .await
        .unwrap();
    let state = fixture.storage.read_task_control().await.unwrap();
    let mut removed = BTreeSet::new();
    for decision in state.purge_batches().values() {
        assert!(decision.removed().is_some());
        removed.extend(decision.ticket().manifest().tasks().iter().copied());
    }
    assert_eq!(removed, expected);
    assert_eq!(fixture.checkpoint().task_control(), Some(&state));
}

#[actix_web::test]
async fn retention_sweep_batches_repair_multiple_unacknowledged_completions() {
    let fixture = Fixture::new(Some(Duration::ZERO), TaskPurgeBudget::default()).await;
    for index in 0..65 {
        fixture
            .complete(
                &format!("interrupted-{index}"),
                StorageTaskCompletionPayload::Import,
            )
            .await;
    }
    let mut tickets = Vec::new();
    while let Some(ticket) = fixture
        .storage
        .prepare_task_details_purge(
            TaskPurgeSelection::new(64, TaskPurgeBudget::default()).unwrap(),
        )
        .await
        .unwrap()
    {
        tickets.push(ticket);
    }
    // All admissions have finished. A concurrent fork can still briefly
    // hold the released repository descriptor until exec.
    let configuration = fixture.service.configuration().unwrap();
    let session = after_repository_release(|| open_session(configuration))
        .await
        .unwrap();
    let session = publish_current(&fixture.storage, session).await.unwrap();
    for ticket in &tickets {
        let progress = fixture
            .storage
            .purge_task_details_batch(
                ProtectedTaskPurge::new(ticket.clone(), checkpoint_identity(&session).unwrap())
                    .unwrap(),
                TaskPurgeBudget::default(),
            )
            .await
            .unwrap();
        assert!(matches!(progress, TaskPurgeProgress::Removed { .. }));
    }
    // Interrupt before the combined completion publication.
    drop(session);
    assert!(
        fixture
            .checkpoint()
            .task_control()
            .unwrap()
            .purge_batches()
            .values()
            .all(|decision| decision.removed().is_none())
    );
    fixture
        .service
        .sweep_task_retention(&fixture.storage)
        .await
        .unwrap();
    let state = fixture.storage.read_task_control().await.unwrap();
    for ticket in tickets {
        assert!(
            state.purge_batches()[&ticket.manifest().id()]
                .removed()
                .is_some()
        );
    }
    assert_eq!(fixture.checkpoint().task_control(), Some(&state));
}

#[actix_web::test]
async fn retention_sweep_batches_retire_more_than_one_physical_manifest_of_receipts() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let state = fixture.storage.read_task_control().await.unwrap();
    fixture
        .storage
        .replace_task_retention_policy(TaskRetentionPolicyChange::new(
            state.policy().revision(),
            TaskRetentionPolicy::new(
                state.policy().revision().next().unwrap(),
                Duration::from_secs(1),
                None,
            )
            .unwrap(),
        ))
        .await
        .unwrap();
    for index in 0..65 {
        fixture
            .complete(
                &format!("expiry-batch-{index}"),
                StorageTaskCompletionPayload::Import,
            )
            .await;
    }
    let expiry = fixture
        .storage
        .read_task_control()
        .await
        .unwrap()
        .receipts()
        .iter()
        .filter_map(|receipt| receipt.expires_at())
        .max()
        .unwrap();
    tokio::time::sleep(
        (expiry - Utc::now()).to_std().unwrap_or_default() + Duration::from_millis(20),
    )
    .await;
    fixture
        .service
        .sweep_task_retention(&fixture.storage)
        .await
        .unwrap();
    let state = fixture.storage.read_task_control().await.unwrap();
    assert!(state.receipts().is_empty());
    assert!(state.receipt_expiry_floor() >= expiry);
    assert_eq!(fixture.checkpoint().task_control(), Some(&state));
}

#[actix_web::test]
async fn one_sweep_shares_its_physical_budget_across_all_manifests() {
    let budget = TaskPurgeBudget::new(1, TaskPurgeBudget::MAX_BYTES).unwrap();
    let fixture = Fixture::new(Some(Duration::ZERO), budget).await;
    for key in ["first", "second"] {
        fixture
            .complete(key, StorageTaskCompletionPayload::Import)
            .await;
        fixture
            .storage
            .prepare_task_details_purge(TaskPurgeSelection::new(64, budget).unwrap())
            .await
            .unwrap()
            .unwrap();
    }
    let TaskRetentionSweep::Protected { rows, bytes, next } = fixture
        .service
        .sweep_task_retention(&fixture.storage)
        .await
        .unwrap()
        .progress()
    else {
        panic!("protected sweep");
    };
    assert_eq!(rows, 1);
    assert!(bytes <= budget.max_bytes());
    assert_eq!(next, RetentionPoll::Prompt);
}

async fn mixed_sweep_fixture(budget: TaskPurgeBudget) -> (Fixture, Arc<RecordingStorageObserver>) {
    let (storage, observer) = observed_storage();
    let fixture = Fixture::with_receipt_lifetime(
        storage,
        Duration::from_secs(1),
        Some(Duration::ZERO),
        budget,
    )
    .await;
    let (ticket, _) = fixture
        .complete("mixed-sweep", StorageTaskCompletionPayload::Import)
        .await;
    let state = fixture.storage.read_task_control().await.unwrap();
    let expiry = state
        .receipt(ticket.receipt().submission())
        .unwrap()
        .expires_at()
        .unwrap();
    tokio::time::sleep(
        (expiry - Utc::now()).to_std().unwrap_or_default() + Duration::from_millis(20),
    )
    .await;
    (fixture, observer)
}

#[rstest::rstest]
#[case::worker(SweepSource::Worker(Duration::from_secs(5)))]
#[case::administrator(SweepSource::Administrator)]
#[actix_web::test]
async fn mixed_sweep_shares_expiry_publication_with_purge_intents(#[case] source: SweepSource) {
    let (fixture, observer) = mixed_sweep_fixture(TaskPurgeBudget::default()).await;
    let captures = || observer.operation_count("deletion_control", "capture_control_checkpoint");
    let before = captures();
    fixture
        .service
        .try_sweep_with_checkpoint(&fixture.storage, source)
        .await
        .unwrap()
        .unwrap();
    // Initial repair and terminal anchors, expiry and intent, then completion.
    assert_eq!(captures() - before, 3);
    let state = fixture.storage.read_task_control().await.unwrap();
    assert!(state.receipts().is_empty());
    assert_eq!(state.purge_batches().len(), 1);
    assert!(
        state
            .purge_batches()
            .values()
            .next()
            .unwrap()
            .removed()
            .is_some()
    );
    assert_eq!(fixture.checkpoint().task_control(), Some(&state));
}

#[actix_web::test]
async fn worker_sweep_reports_one_complete_hold_without_task_identifiers() {
    let (fixture, _) = mixed_sweep_fixture(TaskPurgeBudget::default()).await;
    crate::logger::test_support::ensure_test_tracing_baseline();
    let writer = JsonLogWriter::default();
    let subscriber = tracing_subscriber::registry()
        .with(EnvFilter::new("warn,hubuum::task_sweep=debug"))
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(writer.clone())
                .event_format(HubuumLoggingFormat),
        );
    fixture
        .service
        .try_sweep_task_retention(&fixture.storage, Duration::from_secs(5))
        .with_subscriber(subscriber)
        .await
        .unwrap()
        .unwrap();

    let events = writer.output();
    let [event] = events.as_slice() else {
        panic!("Expected exactly one completed sweep");
    };
    assert_eq!(event["message"], "Task retention sweep completed");
    let stages = [
        "open_us",
        "select_us",
        "initial_us",
        "activate_us",
        "prepare_us",
        "protect_us",
        "purge_us",
        "complete_us",
    ];
    let total: u64 = stages
        .iter()
        .map(|field| event[field].as_u64().unwrap())
        .sum();
    assert_eq!(event["hold_us"], total);
    assert_eq!(event["expirations"], 1);
    assert_eq!(event["removed"], 1);
    assert!(event.get("task_id").is_none());
    assert!(event.get("principal_id").is_none());
}

#[actix_web::test]
async fn mixed_sweep_acknowledges_expiry_even_when_the_manifest_exceeds_its_budget() {
    let (fixture, _) = mixed_sweep_fixture(TaskPurgeBudget::new(1, 1).unwrap()).await;
    assert!(
        fixture
            .service
            .try_sweep_task_retention(&fixture.storage, Duration::from_secs(5))
            .await
            .is_err()
    );
    let state = fixture.storage.read_task_control().await.unwrap();
    assert!(state.receipts().is_empty());
    assert!(state.purge_batches().is_empty());
    assert_eq!(fixture.checkpoint().task_control(), Some(&state));
}

#[rstest::rstest]
#[case::expiry_only(None)]
#[case::unpublished_intent(Some(Duration::ZERO))]
#[actix_web::test]
async fn interrupted_expiry_acknowledgement_is_repaired_before_key_reuse(
    #[case] details: Option<Duration>,
) {
    let budget = TaskPurgeBudget::default();
    let fixture = Fixture::with_receipt_lifetime(
        StorageHandle::memory(),
        Duration::from_secs(1),
        details,
        budget,
    )
    .await;
    let (original, _) = fixture
        .complete("reused-key", StorageTaskCompletionPayload::Import)
        .await;
    let capture = fixture.storage.capture_control_checkpoint().await.unwrap();
    let terminal = capture
        .task_control()
        .receipt(original.receipt().submission())
        .unwrap();
    assert!(matches!(
        terminal.outcome(),
        TaskReceiptOutcome::Terminal { .. }
    ));
    let expiry = terminal.expires_at().unwrap();
    let session = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();
    let session = publish_current(&fixture.storage, session).await.unwrap();
    let wait = (expiry - Utc::now()).to_std().unwrap_or_default() + Duration::from_millis(20);
    tokio::time::sleep(wait).await;
    let batch = fixture
        .storage
        .select_expired_task_receipts(ReceiptExpirySelection::new(64).unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batch.receipts(), &[original.receipt().clone()]);
    let pending = fixture
        .storage
        .prepare_task_details_purge(TaskPurgeSelection::new(MAX_SELECTED_TASKS, budget).unwrap())
        .await
        .unwrap();
    assert_eq!(pending.is_some(), details.is_some());
    let revision = fixture
        .storage
        .expire_task_receipts(
            ProtectedReceiptExpiry::new(batch, checkpoint_identity(&session).unwrap()).unwrap(),
        )
        .await
        .unwrap();
    drop(session); // The database committed; the completion checkpoint did not.
    assert!(
        fixture
            .checkpoint()
            .task_control()
            .unwrap()
            .receipt(original.receipt().submission())
            .is_some()
    );
    fixture
        .service
        .sweep_task_retention(&fixture.storage)
        .await
        .unwrap();
    let acknowledged = fixture.checkpoint();
    let acknowledged = acknowledged.task_control().unwrap();
    assert!(acknowledged.revision() >= revision);
    assert!(
        acknowledged
            .receipt(original.receipt().submission())
            .is_none()
    );
    assert!(acknowledged.receipt_expiry_floor() >= expiry);
    if let Some(intent) = pending {
        let decision = &acknowledged.purge_batches()[&intent.manifest().id()];
        assert_eq!(decision.ticket(), &intent);
        assert!(decision.removed().is_some());
    }
    let replacement = fixture.admit("reused-key", StorageTaskKind::Import).await;
    assert_ne!(replacement.receipt().task(), original.receipt().task());
    assert!(matches!(
        fixture
            .service
            .protect_admission(&fixture.storage, replacement.clone())
            .await
            .unwrap(),
        TaskActivationOutcome::Activated(_)
    ));
    assert_eq!(
        fixture
            .checkpoint()
            .task_control()
            .unwrap()
            .receipt(replacement.receipt().submission())
            .unwrap()
            .ticket(),
        &replacement
    );
}

#[actix_web::test]
async fn recovery_of_older_admission_preserves_the_published_terminal_anchor() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let (ticket, _) = fixture
        .complete("settled", StorageTaskCompletionPayload::Import)
        .await;
    // Initial activation checkpoint still records MayExecute. The publisher
    // must independently preserve the newer terminal anchor before recovery.
    let older = fixture.checkpoint().task_control().unwrap().clone();
    assert!(matches!(
        older
            .receipt(ticket.receipt().submission())
            .unwrap()
            .outcome(),
        TaskReceiptOutcome::MayExecute
    ));
    fixture
        .service
        .sweep_task_retention(&fixture.storage)
        .await
        .unwrap();
    let terminal = fixture
        .storage
        .capture_control_checkpoint()
        .await
        .unwrap()
        .task_control()
        .clone();
    assert_eq!(fixture.checkpoint().task_control(), Some(&terminal));
    let authority = fixture.storage.read_deletion_control().await.unwrap();
    fixture
        .storage
        .recover_application_control(
            authority.recover_from(&authority).unwrap(),
            RuntimeIsolationDomain::new(Uuid::new_v4(), 1, 2).unwrap(),
        )
        .await
        .unwrap();
    let revision = fixture
        .storage
        .recover_task_control(TaskControlRecovery::new(terminal.clone(), older).unwrap())
        .await
        .unwrap();
    assert_eq!(revision, terminal.revision());
    assert_eq!(fixture.storage.read_task_control().await.unwrap(), terminal);
    assert!(matches!(
        terminal
            .receipt(ticket.receipt().submission())
            .unwrap()
            .outcome(),
        TaskReceiptOutcome::Terminal { .. }
    ));
}
