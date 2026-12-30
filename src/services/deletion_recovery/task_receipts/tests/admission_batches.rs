use std::sync::OnceLock;

use futures_util::poll;
use hubuum_storage_conformance::RecordingStorageObserver;
use hubuum_storage_core::{StorageObservation, StorageObserver};
use hubuum_storage_memory::MemoryStorage;
use tokio::time::timeout;

use super::*;

async fn enqueue(
    fixture: &Fixture,
    tickets: &[TaskAdmissionTicket],
) -> Vec<tokio::task::JoinHandle<Result<TaskActivationOutcome, ApiError>>> {
    let requests = tickets
        .iter()
        .cloned()
        .map(|ticket| {
            let service = fixture.service.clone();
            let storage = fixture.storage.clone();
            actix_rt::spawn(async move { service.protect_admission(&storage, ticket).await })
        })
        .collect();
    tokio::time::timeout(Duration::from_secs(5), async {
        while fixture
            .service
            .configuration()
            .unwrap()
            .admissions
            .len()
            .await
            != tickets.len()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("requests must reach the publication queue");
    requests
}

async fn tickets(fixture: &Fixture, count: usize) -> Vec<TaskAdmissionTicket> {
    let mut tickets = Vec::new();
    for index in 0..count {
        tickets.push(
            fixture
                .admit(&format!("batch-{index}"), StorageTaskKind::Import)
                .await,
        );
    }
    tickets
}

async fn observed_fixture(observer: Arc<dyn StorageObserver>) -> Fixture {
    let storage =
        StorageHandle::from_registered_backend_with_observer(MemoryStorage::new(), observer);
    Fixture::with_storage(storage, None, TaskPurgeBudget::default()).await
}

async fn queue(
    fixture: &Fixture,
    ticket: TaskAdmissionTicket,
) -> oneshot::Receiver<Result<TaskActivationOutcome, ApiError>> {
    let (result, received) = oneshot::channel();
    fixture
        .service
        .configuration()
        .unwrap()
        .admissions
        .enqueue(WaitingAdmission {
            storage: fixture.storage.clone(),
            ticket,
            result,
        })
        .await;
    received
}

#[rstest::rstest]
#[case::captured_prefix(true)]
#[case::uncaptured_head(false)]
#[actix_web::test]
async fn mixed_batches_finish_with_one_session_and_one_new_capture(#[case] captured_first: bool) {
    let observer = Arc::new(RecordingStorageObserver::default());
    let fixture = observed_fixture(observer.clone()).await;
    let captured = fixture.admit("captured", StorageTaskKind::Import).await;
    let configuration = fixture.service.configuration().unwrap();
    let session = open_session(configuration).await.unwrap();
    drop(publish_current(&fixture.storage, session).await.unwrap());
    let uncaptured = fixture.admit("uncaptured", StorageTaskKind::Import).await;
    let tickets = if captured_first {
        [captured, uncaptured]
    } else {
        [uncaptured, captured]
    };
    let mut results = Vec::new();
    for ticket in tickets {
        results.push(queue(&fixture, ticket).await);
    }

    let captures = || observer.operation_count("deletion_control", "capture_control_checkpoint");
    let before = captures();
    protect_waiting_admissions(configuration).await;

    for result in &mut results {
        assert!(matches!(
            result.try_recv().unwrap().unwrap(),
            TaskActivationOutcome::Activated(_)
        ));
    }
    assert_eq!(captures() - before, 1);
}

#[actix_web::test]
async fn admission_diagnostics_separate_covered_and_newly_published_tickets() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let configuration = fixture.service.configuration().unwrap();
    let first = fixture
        .admit("private-prefix", StorageTaskKind::Import)
        .await;
    let session = open_session(configuration).await.unwrap();
    drop(publish_current(&fixture.storage, session).await.unwrap());
    let second = fixture
        .admit("private-suffix", StorageTaskKind::Import)
        .await;
    let requests = [
        queue(&fixture, first).await,
        queue(&fixture, second.clone()).await,
        queue(&fixture, second).await,
    ];
    crate::logger::test_support::ensure_test_tracing_baseline();
    let writer = JsonLogWriter::default();
    let subscriber = tracing_subscriber::registry()
        .with(EnvFilter::new("off,hubuum::task_admission=debug"))
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(writer.clone())
                .event_format(HubuumLoggingFormat),
        );
    protect_waiting_admissions(configuration)
        .with_subscriber(subscriber)
        .await;
    for request in requests {
        request.await.unwrap().unwrap();
    }
    let events = writer.output();
    let [prefix, suffix, session] = events.as_slice() else {
        panic!("Expected one event per activation group followed by one session");
    };
    assert_eq!(prefix["source"], "covered");
    assert_eq!(suffix["source"], "published");
    assert_eq!(suffix["activated"], 1);
    assert_eq!(suffix["already_active"], 1);
    for group in [prefix, suffix] {
        assert_eq!(group["message"], "Task admission group completed");
        let last = group["last_us"].as_u64().unwrap();
        assert!(group["first_us"].as_u64().unwrap() <= last);
        assert!(group["slowest_us"].as_u64().unwrap() <= last);
        assert_eq!(
            group["total_us"],
            group["setup_us"].as_u64().unwrap() + last
        );
    }
    assert_eq!(session["message"], "Task admission session completed");
    assert_eq!(session["selected"], 3);
    assert_eq!(session["covered"], prefix["tickets"]);
    assert_eq!(session["published"], suffix["tickets"]);
    let phases = [
        "open_us",
        "select_us",
        "covered_us",
        "capture_us",
        "publish_us",
        "published_us",
        "close_us",
    ];
    let total: u64 = phases.iter().map(|k| session[k].as_u64().unwrap()).sum();
    assert_eq!(session["hold_us"], total);
    for event in events {
        assert!(event.get("task_id").is_none());
        assert!(event.get("principal_id").is_none());
        assert!(!event.to_string().contains("private-"));
    }
}

#[actix_web::test]
async fn failed_suffix_publication_preserves_the_already_protected_prefix() {
    struct BreakPublication(OnceLock<PathBuf>);
    impl StorageObserver for BreakPublication {
        fn operation_finished(&self, observation: &StorageObservation) {
            if observation.operation() == "capture_control_checkpoint"
                && let Some(head) = self.0.get()
            {
                fs::write(head, b"invalid head").unwrap();
            }
        }
    }
    let observer = Arc::new(BreakPublication(OnceLock::new()));
    let fixture = observed_fixture(observer.clone()).await;
    let configuration = fixture.service.configuration().unwrap();
    let mut first = queue(
        &fixture,
        fixture.admit("protected", StorageTaskKind::Import).await,
    )
    .await;
    let session = open_session(configuration).await.unwrap();
    drop(publish_current(&fixture.storage, session).await.unwrap());

    let ticket = fixture.admit("unprotected", StorageTaskKind::Import).await;
    let mut second = queue(&fixture, ticket.clone()).await;
    // Make read-back of the existing head fail only when a fresh capture
    // is attempted. Session authentication itself must still succeed.
    observer
        .0
        .set(fixture.root.join("repository/HEAD"))
        .unwrap();
    protect_waiting_admissions(configuration).await;

    assert!(matches!(
        first.try_recv().unwrap().unwrap(),
        TaskActivationOutcome::Activated(_)
    ));
    assert!(second.try_recv().unwrap().is_err());
    assert_eq!(
        fixture
            .storage
            .list_pending_task_admissions(8)
            .await
            .unwrap(),
        vec![ticket]
    );
}

#[rstest::rstest]
#[case::api(false, MAX_WAITING_ADMISSIONS_PER_BATCH)]
#[case::maintenance(true, MAX_PENDING_ADMISSIONS_PER_PASS as usize)]
#[actix_web::test]
async fn activation_group_reads_one_fence_but_checks_every_ticket(
    #[case] maintenance: bool,
    #[case] count: usize,
) {
    let observer = Arc::new(RecordingStorageObserver::default());
    let fixture = observed_fixture(observer.clone()).await;
    let mut pending = Vec::new();
    for ticket in tickets(&fixture, count).await {
        if !maintenance {
            pending.push(queue(&fixture, ticket).await);
        }
    }
    let reads = || observer.operation_count("deletion_control", "read_application_control");
    let before = reads();
    if maintenance {
        fixture
            .service
            .sweep_task_retention(&fixture.storage)
            .await
            .unwrap();
    } else {
        protect_waiting_admissions(fixture.service.configuration().unwrap()).await;
        for received in &mut pending {
            assert!(matches!(
                received.try_recv().unwrap().unwrap(),
                TaskActivationOutcome::Activated(_)
            ));
        }
    }
    assert_eq!(
        observer.operation_count("task_queue", "activate_task_submission"),
        count
    );
    assert_eq!(reads() - before, 1);
}

#[actix_web::test]
async fn activation_group_cannot_authorize_a_ticket_after_application_recovery() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let ticket = fixture
        .admit("before-recovery", StorageTaskKind::Import)
        .await;
    let session = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();
    let session = publish_current(&fixture.storage, session).await.unwrap();
    let group = AdmissionGroup::new(&fixture.storage, &session)
        .await
        .unwrap();

    // Exercise the storage fence independently of publication exclusion.
    let authority = fixture.storage.read_deletion_control().await.unwrap();
    let new_fence = fixture
        .storage
        .recover_application_control(
            authority.recover_from(&authority).unwrap(),
            RuntimeIsolationDomain::new(Uuid::new_v4(), 1, 2).unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(new_fence, group.fence);
    assert!(group.activate(ticket.clone()).await.is_err());
    assert_eq!(
        fixture
            .storage
            .list_pending_task_admissions(1)
            .await
            .unwrap(),
        vec![ticket]
    );
}

#[actix_web::test]
async fn mixed_batches_share_one_limit_across_the_prefix_and_suffix() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let configuration = fixture.service.configuration().unwrap();
    let mut covered = queue(
        &fixture,
        fixture.admit("covered", StorageTaskKind::Import).await,
    )
    .await;
    let session = open_session(configuration).await.unwrap();
    drop(publish_current(&fixture.storage, session).await.unwrap());
    let mut suffix = Vec::new();
    for ticket in tickets(&fixture, MAX_WAITING_ADMISSIONS_PER_BATCH).await {
        suffix.push(queue(&fixture, ticket).await);
    }
    protect_waiting_admissions(configuration).await;
    assert!(covered.try_recv().unwrap().is_ok());
    assert!(matches!(
        suffix.pop().unwrap().try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    for received in &mut suffix {
        assert!(received.try_recv().unwrap().is_ok());
    }
}

#[actix_web::test]
async fn coalescing_admissions_leave_the_repository_available_for_other_publishers() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let first_ticket = fixture
        .admit("first-arrival", StorageTaskKind::Import)
        .await;
    let configuration = fixture.service.configuration().unwrap();
    let (first, mut first_result) = oneshot::channel();
    configuration
        .admissions
        .enqueue(WaitingAdmission {
            storage: fixture.storage.clone(),
            ticket: first_ticket,
            result: first,
        })
        .await;
    let mut publisher = Box::pin(protect_waiting_admissions(configuration));
    assert!(poll!(&mut publisher).is_pending());

    // The publisher has yielded for arrivals without acquiring a file lock.
    // Keep its future unpolled while another publisher and a new reservation
    // make progress; this does not depend on wall-clock scheduling precision.
    let other_publisher = open_session(configuration).await.unwrap();
    let second_ticket = fixture
        .admit("later-arrival", StorageTaskKind::Import)
        .await;
    let (second, mut second_result) = oneshot::channel();
    configuration
        .admissions
        .enqueue(WaitingAdmission {
            storage: fixture.storage.clone(),
            ticket: second_ticket,
            result: second,
        })
        .await;
    drop(other_publisher);
    timeout(Duration::from_secs(3), publisher).await.unwrap();

    for result in [&mut first_result, &mut second_result] {
        assert!(matches!(
            result.try_recv().unwrap().unwrap(),
            TaskActivationOutcome::Activated(_)
        ));
    }
}

#[actix_web::test]
async fn admission_waits_for_another_publishers_lock_without_a_new_request() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let ticket = fixture
        .admit("other-publisher", StorageTaskKind::Import)
        .await;
    let held = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();
    let service = fixture.service.clone();
    let storage = fixture.storage.clone();
    let mut request =
        actix_rt::spawn(async move { service.protect_admission(&storage, ticket).await });
    assert!(
        timeout(Duration::from_millis(50), &mut request)
            .await
            .is_err()
    );
    drop(held);
    assert!(matches!(
        timeout(Duration::from_secs(3), request)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        TaskActivationOutcome::Activated(_)
    ));
}

#[actix_web::test]
async fn admissions_arriving_during_lock_wait_share_the_acquired_session() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let tickets = tickets(&fixture, 2).await;
    let configuration = fixture.service.configuration().unwrap();
    let held = open_session(configuration).await.unwrap();
    let (first, mut first_result) = oneshot::channel();
    configuration
        .admissions
        .enqueue(WaitingAdmission {
            storage: fixture.storage.clone(),
            ticket: tickets[0].clone(),
            result: first,
        })
        .await;
    let publisher_configuration = Arc::clone(configuration);
    let mut publisher = actix_rt::spawn(async move {
        protect_waiting_admissions(&publisher_configuration).await;
    });
    assert!(
        timeout(Duration::from_millis(50), &mut publisher)
            .await
            .is_err()
    );

    let (second, mut second_result) = oneshot::channel();
    configuration
        .admissions
        .enqueue(WaitingAdmission {
            storage: fixture.storage.clone(),
            ticket: tickets[1].clone(),
            result: second,
        })
        .await;
    drop(held);
    timeout(Duration::from_secs(3), publisher)
        .await
        .unwrap()
        .unwrap();

    for result in [&mut first_result, &mut second_result] {
        assert!(matches!(
            result.try_recv().unwrap().unwrap(),
            TaskActivationOutcome::Activated(_)
        ));
    }
}

#[actix_web::test]
async fn a_late_arrival_does_not_inherit_an_earlier_publication_timeout() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let configuration = fixture.service.configuration().unwrap();
    let tickets = tickets(&fixture, 2).await;
    let held = open_session(configuration).await.unwrap();
    let enqueue = |ticket, result| {
        configuration.admissions.enqueue(WaitingAdmission {
            storage: fixture.storage.clone(),
            ticket,
            result,
        })
    };
    let (send_first, mut first) = oneshot::channel();
    enqueue(tickets[0].clone(), send_first).await;
    let mut publisher = Box::pin(protect_waiting_admissions(configuration));
    assert!(poll!(&mut publisher).is_pending());
    // Advance past coalescing, then poll into the lock wait before enqueueing
    // the second ticket. We hold the session until that wait expires.
    tokio::time::sleep(ADMISSION_COALESCING_WINDOW + Duration::from_millis(10)).await;
    assert!(poll!(&mut publisher).is_pending());
    let (send_late, mut late) = oneshot::channel();
    enqueue(tickets[1].clone(), send_late).await;
    timeout(Duration::from_secs(3), publisher).await.unwrap();
    assert!(matches!(
        first.try_recv().unwrap(),
        Err(ApiError::ServiceUnavailable(_))
    ));
    assert!(matches!(
        late.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));

    drop(held);
    protect_waiting_admissions(configuration).await;
    assert!(matches!(
        late.try_recv().unwrap().unwrap(),
        TaskActivationOutcome::Activated(_)
    ));
}

#[actix_web::test]
async fn exhausted_admission_lock_wait_leaves_the_exact_ticket_pending() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let ticket = fixture.admit("busy-budget", StorageTaskKind::Import).await;
    let _held = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();
    let result = timeout(
        Duration::from_secs(3),
        fixture
            .service
            .protect_admission(&fixture.storage, ticket.clone()),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(ApiError::ServiceUnavailable(message))
        if message == "Control repository is busy; retry without bypassing protection"));
    assert_eq!(
        fixture
            .storage
            .list_pending_task_admissions(8)
            .await
            .unwrap(),
        vec![ticket]
    );
}

#[actix_web::test]
async fn admission_lock_wait_rechecks_the_key_instead_of_retrying_authentication_failure() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let ticket = fixture
        .admit("changed-key-during-wait", StorageTaskKind::Import)
        .await;
    let _held = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();
    let service = fixture.service.clone();
    let storage = fixture.storage.clone();
    let mut request =
        actix_rt::spawn(async move { service.protect_admission(&storage, ticket).await });
    assert!(
        timeout(Duration::from_millis(50), &mut request)
            .await
            .is_err()
    );
    fs::write(fixture.root.join("key"), [72; 32]).unwrap();
    let result = timeout(Duration::from_secs(3), request)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(ApiError::ServiceUnavailable(message))
        if message == "Control authentication key changed while waiting for task control"));
}

#[actix_web::test]
async fn cancelling_an_admission_lock_wait_keeps_the_task_recoverable() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let ticket = fixture
        .admit("cancelled-lock-wait", StorageTaskKind::Import)
        .await;
    let held = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();
    let service = fixture.service.clone();
    let storage = fixture.storage.clone();
    let retry = ticket.clone();
    let mut request =
        actix_rt::spawn(async move { service.protect_admission(&storage, ticket).await });
    assert!(
        timeout(Duration::from_millis(50), &mut request)
            .await
            .is_err()
    );
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    drop(held);
    assert!(matches!(
        fixture
            .service
            .protect_admission(&fixture.storage, retry)
            .await
            .unwrap(),
        TaskActivationOutcome::Activated(_)
    ));
}

#[rstest::rstest]
#[case(1)]
#[case(32)]
#[case(65)]
#[actix_web::test]
async fn concurrent_admissions_complete_across_bounded_batches(#[case] count: usize) {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let tickets = tickets(&fixture, count).await;
    let publication = fixture
        .service
        .configuration()
        .unwrap()
        .publication
        .lock()
        .await;
    let requests = enqueue(&fixture, &tickets).await;
    drop(publication);

    tokio::time::timeout(Duration::from_secs(10), async {
        for request in requests {
            assert!(matches!(
                request.await.unwrap().unwrap(),
                TaskActivationOutcome::Activated(_)
            ));
        }
    })
    .await
    .expect("every waiter must receive its own activation result");
    let checkpoint = fixture.checkpoint();
    let protected = checkpoint.task_control().unwrap();
    for ticket in tickets {
        assert_eq!(
            protected
                .receipt(ticket.receipt().submission())
                .unwrap()
                .ticket(),
            &ticket
        );
    }
}

#[actix_web::test]
async fn duplicate_batch_waiters_activate_one_exact_generation_once() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let ticket = fixture
        .admit("same-generation", StorageTaskKind::Import)
        .await;
    let publication = fixture
        .service
        .configuration()
        .unwrap()
        .publication
        .lock()
        .await;
    let requests = enqueue(&fixture, &[ticket.clone(), ticket]).await;
    drop(publication);
    let outcomes = join_all(requests)
        .await
        .into_iter()
        .map(|result| result.unwrap().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, TaskActivationOutcome::Activated(_)))
            .count(),
        1
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, TaskActivationOutcome::AlreadyActive(_)))
            .count(),
        1
    );
}

#[actix_web::test]
async fn cancelled_waiter_leaves_a_recoverable_pending_admission() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let tickets = tickets(&fixture, 2).await;
    let publication = fixture
        .service
        .configuration()
        .unwrap()
        .publication
        .lock()
        .await;
    let mut requests = enqueue(&fixture, &tickets).await;
    let cancelled = requests.remove(0);
    cancelled.abort();
    assert!(cancelled.await.unwrap_err().is_cancelled());
    drop(publication);
    assert!(matches!(
        requests.remove(0).await.unwrap().unwrap(),
        TaskActivationOutcome::Activated(_)
    ));
    assert_eq!(
        fixture
            .storage
            .list_pending_task_admissions(8)
            .await
            .unwrap(),
        vec![tickets[0].clone()]
    );

    fixture
        .service
        .sweep_task_retention(&fixture.storage)
        .await
        .unwrap();
    assert!(
        fixture
            .storage
            .list_pending_task_admissions(8)
            .await
            .unwrap()
            .is_empty()
    );
}

#[actix_web::test]
async fn failed_batch_verification_rejects_every_waiter_without_activating_tasks() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let tickets = tickets(&fixture, 4).await;
    let publication = fixture
        .service
        .configuration()
        .unwrap()
        .publication
        .lock()
        .await;
    let requests = enqueue(&fixture, &tickets).await;
    fs::write(fixture.root.join("key"), [72; 32]).unwrap();
    drop(publication);

    tokio::time::timeout(Duration::from_secs(5), async {
        for request in requests {
            assert!(request.await.unwrap().is_err());
        }
    })
    .await
    .expect("verification failures must reach every waiter");
    assert_eq!(
        fixture
            .storage
            .list_pending_task_admissions(8)
            .await
            .unwrap()
            .len(),
        tickets.len()
    );
    fs::write(fixture.root.join("key"), [71; 32]).unwrap();
    for ticket in tickets {
        assert!(matches!(
            fixture
                .service
                .protect_admission(&fixture.storage, ticket)
                .await
                .unwrap(),
            TaskActivationOutcome::Activated(_)
        ));
    }
}

#[actix_web::test]
async fn an_unrelated_ticket_cannot_activate_in_another_admissions_batch() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let unrelated = Fixture::new(None, TaskPurgeBudget::default()).await;
    let valid = fixture.admit("valid", StorageTaskKind::Import).await;
    let invalid = unrelated.admit("unrelated", StorageTaskKind::Import).await;
    let publication = fixture
        .service
        .configuration()
        .unwrap()
        .publication
        .lock()
        .await;
    let mut requests = enqueue(&fixture, &[invalid.clone(), valid]).await;
    drop(publication);

    assert!(requests.remove(0).await.unwrap().is_err());
    assert!(matches!(
        requests.remove(0).await.unwrap().unwrap(),
        TaskActivationOutcome::Activated(_)
    ));
    assert_eq!(
        unrelated
            .storage
            .list_pending_task_admissions(8)
            .await
            .unwrap(),
        vec![invalid]
    );
}

#[actix_web::test]
async fn a_batch_never_uses_one_storage_handles_checkpoint_for_another_handle() {
    let fixture = Fixture::new(None, TaskPurgeBudget::default()).await;
    let unrelated = Fixture::new(None, TaskPurgeBudget::default()).await;
    let configuration = fixture.service.configuration().unwrap();
    let _publication = configuration.publication.lock().await;
    let (first, received) = oneshot::channel();
    let (second, mut deferred) = oneshot::channel();
    for admission in [
        WaitingAdmission {
            storage: fixture.storage.clone(),
            ticket: fixture.admit("first", StorageTaskKind::Import).await,
            result: first,
        },
        WaitingAdmission {
            storage: unrelated.storage.clone(),
            ticket: unrelated.admit("second", StorageTaskKind::Import).await,
            result: second,
        },
    ] {
        configuration.admissions.enqueue(admission).await;
    }

    protect_waiting_admissions(configuration).await;

    assert!(matches!(
        received.await.unwrap().unwrap(),
        TaskActivationOutcome::Activated(_)
    ));
    assert!(matches!(
        deferred.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert_eq!(
        unrelated
            .storage
            .list_pending_task_admissions(8)
            .await
            .unwrap()
            .len(),
        1
    );
}
