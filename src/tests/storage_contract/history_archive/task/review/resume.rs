//! One durable archive wait across partial provider readiness and lease loss.
use super::*;
use crate::services::archive::ArchiveTaskDownload;
use hubuum_artifacts::ArchiveRetrievalProvider;
use hubuum_task_core::{TaskExecutionContext, TaskExecutionLimit};
use std::collections::BTreeSet;
use std::time::Duration;
use uuid::Uuid;

async fn usage(ctx: &TestContext) -> StorageTaskCapacityUsage {
    ctx.storage
        .task_capacity_snapshot()
        .await
        .unwrap()
        .ordinary()
}

async fn park(ctx: &TestContext, task: &StorageTask, worker: TaskWorkerId) -> StorageTaskWait {
    // Capture the committed token at the storage boundary. Production workers
    // have no notification endpoint and recheck waits on their normal cadence.
    let claim = claim_archive_task_as(ctx, task, worker).await;
    let running = usage(ctx).await;
    let admitted = ctx
        .storage
        .admit_task_execution(StorageTaskExecutionAdmission::new(
            claim.lease().clone(),
            TaskExecutionLimit::from_milliseconds(120_000).unwrap(),
        ))
        .await
        .unwrap();
    let wait = ctx
        .with_archive(
            ctx.storage
                .wait_task(StorageTaskWaitRequest::archive_retrieval(
                    claim.lease().clone(),
                    task.identity().unwrap(),
                    ctx.principal,
                    ctx.archive_permit.clone(),
                )),
        )
        .await
        .unwrap();
    let parked = usage(ctx).await;
    assert!(!wait.task().has_lease());
    assert!(admitted.control().deadline().is_some());
    assert_eq!(
        wait.task().control().deadline(),
        admitted.control().deadline()
    );
    assert_eq!(parked.executing() + 1, running.executing());
    assert_eq!(parked.outstanding(), running.outstanding());
    assert_eq!(
        parked.resident_bytes(),
        running.resident_bytes() + wait.task().checkpoint().unwrap().byte_size()
    );
    assert_eq!(
        parked.cumulative_input_bytes(),
        running.cumulative_input_bytes()
    );
    wait
}

async fn reconcile_blocks(
    ctx: &TestContext,
    source: &HistoryArchiveRetrievalSource,
    provider: &DelayedArchiveProvider,
    stable: TaskIdentity,
) {
    let permit = &ctx.archive_permit;
    let destination = source.reference().identity().destination();
    let count = source.manifest().block_count();
    let mut ordinals = BTreeSet::new();
    let mut bytes = 0;
    for index in 0..count {
        let poll = ctx
            .with_archive(
                ctx.storage
                    .claim_history_archive_retrieval_poll(destination, permit),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(poll.matches(&provider.binding(source, poll.ordinal()).unwrap()));
        assert!(ordinals.insert(poll.ordinal()));
        bytes += u64::from(poll.byte_size());
        let observation = ctx.with_archive(provider.observe(&poll)).await.unwrap();
        assert_eq!(observation, HistoryArchiveRetrievalObservation::Direct);
        let record = || {
            ctx.with_archive(ctx.storage.record_history_archive_retrieval_observation(
                &poll,
                observation,
                permit,
            ))
        };
        record().await.unwrap();
        // A repeated reply cannot consume a second block's observation lease.
        assert_eq!(
            record().await.unwrap_err().kind(),
            StorageErrorKind::Conflict
        );
        if index + 1 < count {
            let snapshot = ctx
                .with_archive(ctx.storage.resume_history_archive_retrieval(
                    Uuid::from_bytes(*stable.as_bytes()),
                    ctx.principal,
                    HistoryArchiveRetrievalAccess::ReserveRead,
                    permit,
                ))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(snapshot.state(), HistoryArchiveRetrievalState::Waiting);
            assert_eq!(snapshot.capture().reserved_read_bytes(), 0);
            assert!(snapshot.preparation_until().is_none());
        }
    }
    assert_eq!(bytes, source.manifest().byte_size());
}

async fn wake_once(ctx: &TestContext, wait: &StorageTaskWait) -> StorageTask {
    use StorageTaskResumeOutcome::{Queued, Unchanged};
    let wake = || {
        ctx.storage.resume_task(StorageTaskResumeRequest::new(
            wait.task().id(),
            wait.token().clone(),
        ))
    };
    let (first, second) = tokio::join!(wake(), wake());
    let queued = match (first.unwrap(), second.unwrap()) {
        (Queued(task), Unchanged) | (Unchanged, Queued(task)) => task,
        _ => panic!("exactly one delivery must queue the parked consumer"),
    };
    assert!(!queued.has_lease());
    assert_eq!(queued.checkpoint(), wait.task().checkpoint());
    assert_eq!(
        queued.control().deadline(),
        wait.task().control().deadline()
    );
    assert_eq!(queued.attempt_count(), wait.task().attempt_count());
    queued
}

async fn lose_read_before_publication(
    ctx: &TestContext,
    task: &StorageTask,
    worker: TaskWorkerId,
) -> StorageTask {
    let stable = task.identity().unwrap();
    let claim = claim_archive_task_as(ctx, task, worker).await;
    let control = ctx
        .storage
        .admit_task_execution(StorageTaskExecutionAdmission::new(
            claim.lease().clone(),
            TaskExecutionLimit::from_milliseconds(240_000).unwrap(),
        ))
        .await
        .unwrap();
    assert_eq!(control.control().deadline(), task.control().deadline());
    let (execution, _stop) = TaskExecutionContext::new(control.remaining().unwrap()).unwrap();
    let scope = StorageExecutionScope::default()
        .with_application_access(ctx.permit.clone())
        .with_task_execution(Some(execution))
        .with_task_lease(claim.lease().clone());
    let owner = ctx
        .storage
        .run_in_scope(scope, ctx.storage.admit_history_archive_execution())
        .await
        .unwrap();
    let reader = task_reader_context(ctx, storage_handle(&ctx.context));
    let HistoryArchiveResumption::Read(read) = HistoryArchiveQuery::resume_retrieval(
        &reader,
        &ctx.subject,
        None,
        Uuid::from_bytes(*stable.as_bytes()),
        owner,
    )
    .await
    .unwrap() else {
        panic!("all original blocks must now be readable")
    };
    let view = read.access(&reader, &ctx.subject, None).await.unwrap();
    assert_eq!(view.coverage(), HistoryArchiveCoverageState::Complete);
    assert!(view.charged_read_bytes() > 0);
    view.finish_in_process(&storage_handle(&reader))
        .await
        .unwrap();
    assert_eq!(
        pin(ctx, stable).await.reserved_read_bytes(),
        HISTORY_ARCHIVE_READ_ATTEMPT_BYTES as u64
    );
    // The first read drained locally, but the task owner lost its lease before
    // publishing. The next worker must read and verify the pinned bytes again.
    ctx.storage
        .renew_task_lease(
            claim.lease().clone(),
            StorageTaskLeaseDuration::from_milliseconds(1).unwrap(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let recovered = ctx
        .storage
        .recover_expired_task_leases(100)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.id() == task.id())
        .unwrap();
    assert_eq!(recovered.status(), StorageTaskStatus::Queued);
    assert_eq!(recovered.control().deadline(), task.control().deadline());
    assert_eq!(recovered.checkpoint(), task.checkpoint());
    assert!(!recovered.discovery_state().output_present());
    recovered
}

#[actix_web::test]
async fn partial_retrieval_resumes_once_and_charges_the_replacement_read() {
    with_overflow_backend(async |ctx| {
        let (source, HistoryArchivePoint::Exact { version }) = publish_multiple_blocks(ctx).await
        else {
            panic!("expected a published exact version")
        };
        let requests = Arc::new(DelayedRetrievals {
            ready_at: Utc::now(),
            issued: Default::default(),
        });
        let dispatch = DelayedArchiveProvider {
            store: ctx.storage.artifact_store(),
            requests: requests.clone(),
            reply: ProviderReply::Unreachable,
        };
        let api = task_reader_context(ctx, ctx.storage.clone()).with_archive_retrieval_provider(
            source.reference().identity().destination(),
            Arc::new(dispatch),
        );
        let initial = usage(ctx).await;
        let key = IdempotencyKey::new(prefix("partial_archive_wait")).unwrap();
        let task = submit_result_task(ctx, &api, version, key).await;
        let stable = task.identity().unwrap();
        // One worker parks and later resumes the task. A new identity at wake
        // would advertise a second archive slot that cannot serve any work.
        let original_worker = TaskWorkerId::generate();
        let wait = park(ctx, &task, original_worker).await;
        let parked = usage(ctx).await;
        let retained = parked.resident_bytes() - initial.resident_bytes();
        let operator = pin_operator(ctx);
        let target = StorageRecordIdentity::new(ctx.resource, version);
        let inventory = || operator.history_archive_copy_history(target, ctx.permit.fence());
        let original = inventory().await.unwrap();
        assert_eq!(
            original.retrieval_attempts().len(),
            source.manifest().block_count() as usize
        );

        let provider = DelayedArchiveProvider {
            store: ctx.storage.artifact_store(),
            requests: requests.clone(),
            reply: ProviderReply::Direct,
        };
        reconcile_blocks(ctx, &source, &provider, stable).await;
        let queued = wake_once(ctx, &wait).await;
        assert_eq!(usage(ctx).await, parked);
        let recovered = lose_read_before_publication(ctx, &queued, original_worker).await;
        assert_eq!(
            usage(ctx).await.cumulative_input_bytes(),
            parked.cumulative_input_bytes() + retained
        );
        assert_eq!(
            ctx.storage
                .resume_task(StorageTaskResumeRequest::new(
                    task.id(),
                    wait.token().clone()
                ))
                .await
                .unwrap(),
            StorageTaskResumeOutcome::Unchanged
        );

        let (worker, runtime, owner) = replacement_reader(ctx).await;
        let finished = process_archive_request(&ctx.storage, &worker, &recovered).await;
        assert_eq!(
            finished.status(),
            StorageTaskStatus::Succeeded,
            "{:?}",
            finished.summary()
        );
        assert_eq!(finished.identity(), Some(stable));
        assert_eq!(
            finished.control().deadline(),
            wait.task().control().deadline()
        );
        assert_eq!(finished.attempt_count(), wait.task().attempt_count() + 2);
        assert!(finished.checkpoint().is_none());
        assert_eq!(
            pin(ctx, stable).await.reserved_read_bytes(),
            2 * HISTORY_ARCHIVE_READ_ATTEMPT_BYTES as u64
        );
        let after = inventory().await.unwrap();
        assert_eq!(after.retrieval_attempts(), original.retrieval_attempts());
        assert_eq!(requests.issued.len(), after.retrieval_attempts().len());
        assert_eq!(after.result_copies().len(), 1);
        let ready = request_audit_facts(
            ctx,
            stable,
            "lifecycle.data_request.ready",
            Some(ctx.fixture.collection.id()),
        )
        .await;
        assert_eq!(ready.len(), 1);
        let output = ArchiveTaskDownload::read(&worker, &ctx.subject, None, stable, owner)
            .await
            .unwrap();
        let document: serde_json::Value = serde_json::from_slice(output.bytes()).unwrap();
        assert_eq!(document["capture_id"], json!(stable));
        assert_eq!(document["row"]["version"], json!(version));
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}
