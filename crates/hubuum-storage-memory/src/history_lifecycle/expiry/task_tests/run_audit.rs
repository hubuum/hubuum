//! Required system audit follows the original run across claims and retries.
use super::*;
use serde_json::{Value, json};

pub(super) async fn events(storage: &MemoryStorage, task: &StorageTask) -> Vec<Value> {
    let id = json!(task.identity().unwrap());
    let state = storage.state.read_control().await;
    state
        .events
        .iter()
        .filter_map(|record| {
            let event = record.as_parts().0;
            let fact = event.metadata().get("lifecycle")?;
            if fact["operation_id"] != id {
                return None;
            }
            assert!(event.collection_id().is_none());
            assert_eq!(fact["scope"], json!({"kind":"system"}));
            Some(fact.clone())
        })
        .collect()
}

async fn with_periodic_run(check: impl AsyncFnOnce(&MemoryStorage, &StorageTask)) {
    let storage = MemoryStorage::new();
    let key = seed(
        &storage,
        StorageIdentityHistoryKind::Object,
        "audit",
        "closed",
    )
    .await;
    let runtime = storage.register_history_runtime(None).await.unwrap();
    let application = storage
        .capture_application_execution(Some(runtime.owner()))
        .await
        .unwrap();
    let snapshot = storage.capture_history_lifecycle().await.unwrap();
    let request = HistoryExpiryTaskSubmission::periodic(
        HistoryLifecycleScan::new(key, 1000).unwrap(),
        application.fence(),
        snapshot
            .control()
            .authority()
            .policies()
            .records()
            .last()
            .unwrap(),
    )
    .unwrap();
    storage
        .run_in_scope(
            StorageExecutionScope::default().with_application_access(application),
            async {
                let admission = storage.submit_history_expiry_task(request).await.unwrap();
                check(&storage, admission.task()).await;
            },
        )
        .await;
    storage.unregister_runtime(runtime).await.unwrap();
}

#[tokio::test]
async fn queued_cancellation_records_no_start_or_physical_deletion() {
    with_periodic_run(async |storage, task| {
        for _ in 0..2 {
            let request = StorageTaskCancellationRequest::new(task, EventContext::system());
            fixture_write(storage, storage.request_task_cancellation(request))
                .await
                .unwrap();
        }
        let facts = events(storage, task).await;
        let [_, stopped] = facts.as_slice() else {
            panic!("expected one admission and one cancellation")
        };
        assert_eq!(stopped["name"], "lifecycle.run.cancelled");
        assert_eq!(
            stopped["state"],
            json!({"outcome":"cancelled","reasons":["cancel_requested"]})
        );
        assert!(stopped["counts"]["versions"].is_null());
        assert!(stopped["batch_id"].is_null());
    })
    .await;
}

#[tokio::test]
async fn replacement_lease_neither_restarts_the_run_nor_exposes_failure_text() {
    with_periodic_run(async |storage, task| {
        let stale = claim(storage).await;
        storage
            .state
            .write_control()
            .await
            .tasks
            .get_mut(&task.id().id())
            .unwrap()
            .lease_expires_at = Some(Utc::now() - Duration::seconds(1));
        fixture_write(storage, storage.recover_expired_task_leases(10))
            .await
            .unwrap();
        let replacement = claim(storage).await;
        let failure = |lease| {
            StorageTaskFailure::new(
                lease,
                "private failure",
                StorageTaskEventInput::new("failed", "private failure"),
            )
        };
        assert!(
            fixture_write(storage, storage.fail_task(failure(stale)))
                .await
                .is_err()
        );
        let settled = fixture_write(storage, storage.fail_task(failure(replacement)))
            .await
            .unwrap();
        assert_eq!(settled.progress(), task.progress());
        let facts = events(storage, task).await;
        let [queued, started, failed] = facts.as_slice() else {
            panic!("replacement must preserve the first start and settle once")
        };
        assert_eq!(started["name"], "lifecycle.run.started");
        assert_eq!(started["operation_revision"], "2");
        assert_eq!(failed["name"], "lifecycle.run.failed");
        assert_eq!(failed["operation_revision"], "3");
        assert_eq!(failed["run_id"], queued["operation_id"]);
        assert_eq!(failed["state"]["outcome"], "failed");
        assert!(!failed.to_string().contains("private failure"));
    })
    .await;
}

#[rstest]
#[case::completion_after_cancel(true, "cancel_requested")]
#[case::failure_after_cancel(false, "cancel_requested")]
#[case::completion_after_deadline(true, "deadline")]
#[case::failure_after_deadline(false, "deadline")]
#[tokio::test]
async fn worker_settles_the_original_stop_without_overwriting_initiation(
    #[case] success: bool,
    #[case] reason: &str,
) {
    with_periodic_run(async |storage, task| {
        let lease = claim(storage).await;
        if reason == "deadline" {
            let mut state = storage.state.write_control().await;
            state
                .tasks
                .get_mut(&task.id().id())
                .unwrap()
                .control
                .admit_deadline(Utc::now() - Duration::seconds(1));
        } else {
            let request = StorageTaskCancellationRequest::new(
                task,
                EventContext::user(PrincipalId::new(1).unwrap(), None, None),
            );
            fixture_write(storage, storage.request_task_cancellation(request))
                .await
                .unwrap();
        }
        let stopped = if success {
            let completion = StorageTaskCompletion::new(
                StorageTaskTerminalUpdate::new(
                    lease,
                    StorageTaskTerminalStatus::Succeeded,
                    StorageTaskResultCounts::try_new(0, 0, 0).unwrap(),
                ),
                StorageTaskEventInput::new("succeeded", "Finished"),
                StorageTaskCompletionPayload::HistoryExpiry,
            );
            fixture_write(storage, storage.complete_task(completion)).await
        } else {
            let failure = StorageTaskFailure::new(
                lease,
                "Failed",
                StorageTaskEventInput::new("failed", "Failed"),
            );
            fixture_write(storage, storage.fail_task(failure)).await
        }
        .unwrap();
        assert_eq!(stopped.status(), StorageTaskStatus::Cancelled);
        let facts = events(storage, task).await;
        let [queued, _, cancelled] = facts.as_slice() else {
            panic!("expected one terminal transition")
        };
        assert_eq!(cancelled["name"], "lifecycle.run.cancelled");
        assert_eq!(cancelled["state"]["reasons"], json!([reason]));
        assert_eq!(cancelled["attribution"], queued["attribution"]);
        let state = storage.state.read_control().await;
        let event = state
            .events
            .iter()
            .map(|record| record.as_parts().0)
            .find(|event| &event.metadata()["lifecycle"] == cancelled)
            .unwrap();
        assert_eq!(event.actor_kind(), ActorKind::Worker);
    })
    .await;
}

#[tokio::test]
async fn unavailable_second_run_audit_rolls_back_the_entire_recovery_batch() {
    with_periodic_run(async |storage, first| {
        let admin = PrincipalId::new(1).unwrap();
        let evidence = fixture_write(
            storage,
            storage.resolve_logical_identity(StorageIdentityTarget::Principal(admin)),
        )
        .await
        .unwrap();
        let Some(StorageIdentitySubject::Principal { identity }) = evidence.subject() else {
            panic!("fixture principal")
        };
        let key = HistoryPolicyKey::new(
            StorageIdentityHistoryKind::Object,
            HistoryPolicyScope::Deployment,
        )
        .unwrap();
        let request = HistoryExpiryTaskSubmission::manual(
            HistoryLifecycleScan::new(key, 1000).unwrap(),
            current_scope(storage).unwrap().fence(),
            admin,
            identity.known_identity().unwrap(),
        );
        let second = storage.submit_history_expiry_task(request).await.unwrap();
        assert!(second.created());
        let ids = [first.id(), second.task().id()];
        let (sequence, event_count, tasks) = {
            let mut state = storage.state.write_control().await;
            let deadline = Utc::now() - Duration::seconds(1);
            for id in ids {
                state
                    .tasks
                    .get_mut(&id.id())
                    .unwrap()
                    .control
                    .admit_deadline(deadline);
            }
            let before = (
                state.event_sequences,
                state.events.len(),
                ids.map(|id| state.projected_task(id).unwrap()),
            );
            // Enough for the first settled task and its audit only.
            state.event_sequences.observe(i64::MAX - 2);
            before
        };
        assert!(
            fixture_write(storage, storage.recover_expired_task_leases(2))
                .await
                .is_err()
        );
        {
            let mut state = storage.state.write_control().await;
            assert_eq!(state.events.len(), event_count);
            assert_eq!(ids.map(|id| state.projected_task(id).unwrap()), tasks);
            state.event_sequences = sequence;
        }
        let settled = fixture_write(storage, storage.recover_expired_task_leases(2))
            .await
            .unwrap();
        assert_eq!(settled.len(), 2);
        for task in &settled {
            assert_eq!(task.status(), StorageTaskStatus::Cancelled);
            let facts = events(storage, task).await;
            assert_eq!(facts.len(), 2);
            assert_eq!(facts[1]["state"]["reasons"], json!(["deadline"]));
        }
    })
    .await;
}

#[tokio::test]
async fn unavailable_run_audit_rolls_back_claim_and_task_event() {
    with_periodic_run(async |storage, task| {
        let (sequence, before) = {
            let mut state = storage.state.write_control().await;
            let before = (state.event_sequences, state.events.len());
            // Room for the ordinary task event but no second sequence.
            state.event_sequences.observe(i64::MAX - 1);
            before
        };
        let result = fixture_write(storage, storage.claim_next_task(claim_request())).await;
        assert!(result.is_err());
        {
            let mut state = storage.state.write_control().await;
            assert_eq!(state.events.len(), before);
            assert_eq!(state.projected_task(task.id()).unwrap(), *task);
            state.event_sequences = sequence;
        }
        assert_eq!(claim(storage).await.task_id(), task.id());
        assert_eq!(events(storage, task).await.len(), 2);
    })
    .await;
}
