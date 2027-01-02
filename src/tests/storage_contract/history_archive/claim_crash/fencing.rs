//! Stop a leased warm producer without signalling its cooperative cancellation handle.
//! The adapter must observe the durable decision at each productive boundary.
use super::movement::measurement::{scheduled, submit, unblocked_source};
use super::movement::retirement_audit::{TransferStage, check_transfer};
use super::movement::settle_reader;
use super::*;
use crate::services::deletion_recovery::checkpoint;
use hubuum_task_core::{TaskExecutionContext, TaskExecutionLimit, TaskStopReason};

async fn lease_movement(
    fixture: &Fixture,
    source: &ArchiveSource,
) -> (
    StorageTaskClaim,
    HistoryWarmArchiveTask,
    StorageExecutionScope,
) {
    let storage = &source.storage;
    let target = source.capture.hot().unwrap().identity();
    let id = submit(source, scheduled(fixture, source, target).await).await;
    let poll = StorageTaskClaimRequest::new(
        TaskWorkerId::generate(),
        StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
    )
    .with_kinds(TaskWorkerKinds::new(&[StorageTaskKind::HistoryExpiry]).unwrap())
    .with_warm_archive_destination(Some(source.location.destination()));
    let claim = crate::tasks::history::run(storage, async {
        let claim = storage.claim_next_task(poll).await?.unwrap();
        assert_eq!(claim.task().id(), id);
        storage
            .admit_task_execution(StorageTaskExecutionAdmission::new(
                claim.lease().clone(),
                TaskExecutionLimit::from_milliseconds(60_000).unwrap(),
            ))
            .await?;
        Ok(claim)
    })
    .await
    .unwrap();
    let work = HistoryWarmArchiveTask::decode(claim.task().request_payload().unwrap())
        .unwrap()
        .unwrap();
    let (execution, _) = TaskExecutionContext::new(Duration::from_secs(60)).unwrap();
    let scope = StorageExecutionScope::default()
        .with_application_access(storage.admit_application_work().await.unwrap())
        .with_task_execution(Some(execution))
        .with_task_lease(claim.lease().clone());
    (claim, work, scope)
}

async fn cancel(storage: &StorageHandle, claim: &StorageTaskClaim) {
    let requested = storage
        .request_task_cancellation(StorageTaskCancellationRequest::new(
            claim.task(),
            EventContext::system(),
        ))
        .await
        .unwrap();
    assert_eq!(requested.change(), StorageTaskCancellationChange::Requested);
}

async fn finish_stop(storage: &StorageHandle, claim: &StorageTaskClaim) {
    let stopped = crate::tasks::history::run(storage, async {
        Ok(storage.acknowledge_task_stop(claim.lease().clone()).await?)
    })
    .await
    .unwrap();
    assert_eq!(stopped.status(), StorageTaskStatus::Cancelled);
}

#[rstest]
#[case::claimed(TransferStage::Claim, MovementFence::Cancel)]
#[case::verified(TransferStage::Verification, MovementFence::Cancel)]
#[case::published(TransferStage::Publication, MovementFence::Cancel)]
#[case::hold(TransferStage::Verification, MovementFence::Hold)]
#[case::policy(TransferStage::Verification, MovementFence::PolicyRevision)]
#[tokio::test]
async fn stopped_warm_worker_cannot_publish_or_replay_its_handoff(
    #[case] stop: TransferStage,
    #[case] fence: MovementFence,
) {
    let runtime = StorageHandle::memory();
    let fixture = Fixture::with_storage(runtime.clone()).await;
    check_handoff_fence(&fixture, runtime, stop, fence).await;
}

async fn check_handoff_fence(
    fixture: &Fixture,
    runtime: StorageHandle,
    stop: TransferStage,
    fence: MovementFence,
) {
    let (source, _) = unblocked_source(fixture, runtime).await;
    let storage = &source.storage;
    let (claim, work, scope) = lease_movement(fixture, &source).await;
    let owner = storage
        .run_in_scope(scope, storage.admit_history_archive_execution())
        .await
        .unwrap();
    let permit = owner.permit();
    let target = work.sample().target();
    let run = claim.task().identity().unwrap();
    let request = HistoryArchiveCaptureRequest::for_warm_movement(
        &work,
        run,
        HistoryArchiveCatalogGeneration::default(),
        permit,
    )
    .unwrap();
    let capture = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage.capture_history_archive(request, permit),
        )
        .await
        .unwrap();
    let attempt = ClaimedFilesystemHistory::reserve(
        storage,
        &source.store,
        &capture,
        permit,
        work.location().clone(),
    )
    .await
    .unwrap();
    if stop != TransferStage::Claim {
        attempt.seal(&source.store).await.unwrap();
    }
    let published = stop == TransferStage::Publication;
    if published {
        let catalog = attempt.handoff(&source.store).await.unwrap();
        assert_eq!(catalog.versions()[0].identity(), target);
        assert_eq!(attempt.handoff(&source.store).await.unwrap(), catalog);
    }
    fence.install(fixture, &claim, &work).await;
    let result = match stop {
        TransferStage::Claim => attempt.seal(&source.store).await.map(|_| ()),
        _ => attempt.handoff(&source.store).await.map(|_| ()),
    };
    assert!(
        matches!(
            result,
            Err(ApiError::TaskStopped(TaskStopReason::Cancelled) | ApiError::ServiceUnavailable(_))
        ),
        "producer must stop after {stop:?} with {fence:?}: {result:?}"
    );
    if fence != MovementFence::Cancel {
        cancel(&fixture.storage, &claim).await;
    }
    let reload = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage.history_archive_capture(capture.id(), capture.principal(), permit),
        )
        .await;
    assert!(
        reload.is_err_and(|error| matches!(
            error.kind(),
            StorageErrorKind::TaskCancelled | StorageErrorKind::Unavailable
        )),
        "the original producer must be fenced before reopening provider bytes"
    );
    finish_stop(storage, &claim).await;
    let publication = attempt.claim().manifest().publication_id();
    let intent =
        ArtifactCreationIntent::decode(attempt.claim().request().intent().encoded()).unwrap();
    if stop == TransferStage::Claim {
        assert!(
            matches!(
                source.store.resolve_owned(&intent).await.unwrap(),
                OwnedArtifactResolution::Pending
            ),
            "a cancelled warm worker created provider bytes"
        );
    }
    assert_pending_rewrite(fixture, target, &intent, u64::from(published)).await;
    let audit = || {
        check_transfer(
            &fixture.storage,
            source.capture.hot().unwrap(),
            &work,
            run,
            publication,
            stop,
        )
    };
    let original = audit().await;
    // The stopped queue task alone cannot release the provider reservation.
    // Offline recovery keeps the published artifact and removes only uncommitted bytes.
    source.lifetime.release();
    let provider = fixture.root.join("provider").canonicalize().unwrap();
    after_repository_release(|| {
        recover_with_archive_cleanup(
            &fixture.storage,
            &fixture.directory,
            &fixture.key,
            Some((publication, &provider)),
        )
    })
    .await
    .unwrap();
    after_repository_release(|| reapply(&fixture.storage, &fixture.directory, &fixture.key))
        .await
        .unwrap();
    assert_eq!(audit().await, original);
    assert_eq!(
        archive_inventory_counts(fixture, target).await,
        (u64::from(published), 0)
    );
    let inventory = archive_inventory(fixture, target).await;
    assert!(inventory.get("source_retirement").is_none());
    if published {
        assert_eq!(
            inventory["settled_handoff"]["publication"],
            json!(publication)
        );
        assert_eq!(inventory["settled_handoff"]["settled_by"], "recovery");
    } else {
        assert!(inventory.get("settled_handoff").is_none());
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MovementFence {
    Cancel,
    Hold,
    PolicyRevision,
}

impl MovementFence {
    async fn install(
        self,
        fixture: &Fixture,
        claim: &StorageTaskClaim,
        work: &HistoryWarmArchiveTask,
    ) {
        let storage = &fixture.storage;
        let snapshot = storage.capture_history_lifecycle().await.unwrap();
        let key = work.sample().policy().key();
        let now = snapshot.observed_at();
        let change = match self {
            Self::Cancel => return cancel(storage, claim).await,
            Self::Hold => {
                let hold = HistoryRetentionHold::new(
                    Uuid::new_v4(),
                    key,
                    now,
                    None,
                    PrincipalIdentity::generate(),
                )
                .unwrap();
                snapshot
                    .control()
                    .create_hold(hold, snapshot.fence())
                    .unwrap()
            }
            Self::PolicyRevision => {
                // A prospective edit leaves this older version eligible. The
                // assignment must still observe its original authority revision.
                let policy = HistoryPolicyChange::new(
                    key,
                    work.sample().policy().revision(),
                    HistoryPolicyBinding::Indefinite,
                    HistoryPolicyApplication::Prospective,
                )
                .unwrap()
                .with_warm_archive(HistoryWarmArchiveBinding::KeepHot {})
                .unwrap();
                snapshot
                    .control()
                    .apply(
                        HistoryPolicyApplyRequest::new(policy, None),
                        PrincipalIdentity::generate(),
                        snapshot.fence(),
                        now,
                    )
                    .unwrap()
            }
        };
        storage.commit_history_lifecycle(change).await.unwrap();
        after_repository_release(|| checkpoint(storage, &fixture.directory, &fixture.key, false))
            .await
            .unwrap();
    }
}

#[rstest]
#[case::cancel(MovementFence::Cancel)]
#[case::hold(MovementFence::Hold)]
#[case::policy(MovementFence::PolicyRevision)]
#[tokio::test]
async fn warm_retirement_rechecks_protection_after_provider_readback(#[case] fence: MovementFence) {
    let runtime = StorageHandle::memory();
    let fixture = Fixture::with_storage(runtime.clone()).await;
    check_retirement_fence(&fixture, runtime, fence).await;
}

async fn check_retirement_fence(fixture: &Fixture, runtime: StorageHandle, fence: MovementFence) {
    let (source, context) = unblocked_source(fixture, runtime).await;
    let storage = &source.storage;
    let (claim, work, scope) = lease_movement(fixture, &source).await;
    let run = claim.task().identity().unwrap();
    let catalog = storage
        .run_in_scope(
            scope.clone(),
            context
                .history_archive_readers()
                .publish_selected(storage, &work, run),
        )
        .await
        .unwrap();
    let target = work.sample().target();
    let published = archive_inventory(fixture, target).await;
    let owner = storage
        .run_in_scope(scope.clone(), storage.admit_history_archive_execution())
        .await
        .unwrap();
    let permit = owner.permit();
    let publication = storage
        .run_in_scope(
            permit.execution_scope().clone(),
            storage.review_warm_archive_retirement(permit),
        )
        .await
        .unwrap()
        .expect("unblocked retirement before concurrent change");
    let (location, intent) = publication.retained_artifact().unwrap();
    let receipt = source
        .store
        .verify_retained_publication(&location, intent)
        .await
        .unwrap();
    let readback = HistoryWarmArchiveReadback::verify(publication, receipt).unwrap();
    fence.install(fixture, &claim, &work).await;
    let retire = async |permission: &HistoryArchiveExecutionPermit| {
        storage
            .run_in_scope(
                permission.execution_scope().clone(),
                storage.retire_warm_archive_source(&readback, permission),
            )
            .await
            .unwrap_err()
            .kind()
    };
    let blocked = retire(permit).await;
    assert!(
        matches!(
            blocked,
            StorageErrorKind::Unavailable
                | StorageErrorKind::TaskCancelled
                | StorageErrorKind::Conflict
        ),
        "{blocked:?}"
    );
    settle_reader(storage, owner).await;
    if fence != MovementFence::Cancel {
        // A fresh producer cannot use the old assignment even with an intact
        // task lease, verified bytes and no outstanding reader.
        let retry = storage
            .run_in_scope(scope, storage.admit_history_archive_execution())
            .await
            .unwrap();
        assert_eq!(retire(retry.permit()).await, StorageErrorKind::Conflict);
        settle_reader(storage, retry).await;
        cancel(&fixture.storage, &claim).await;
    }
    finish_stop(storage, &claim).await;
    let retained = archive_inventory(fixture, target).await;
    assert_eq!(retained["settled_handoff"], published["settled_handoff"]);
    assert!(retained.get("source_retirement").is_none());
    // Read both copies under an independent execution, so the original pin
    // cannot disguise accidental removal of the primary.
    let reader = storage
        .run_in_scope(
            StorageExecutionScope::default()
                .with_application_access(storage.admit_application_work().await.unwrap()),
            storage.admit_history_archive_execution(),
        )
        .await
        .unwrap();
    let request = HistoryArchiveCaptureRequest::with_default_lifetime(
        source.capture.principal(),
        source.capture.selection().clone(),
        catalog.generation(),
    );
    let current = storage
        .run_in_scope(
            reader.permit().execution_scope().clone(),
            storage.capture_history_archive(request, reader.permit()),
        )
        .await
        .unwrap();
    assert_eq!(current.hot(), source.capture.hot());
    assert_eq!(current.archive().unwrap().location(), &location);
    settle_reader(storage, reader).await;
    storage
        .unregister_runtime(source.registration)
        .await
        .unwrap();
    source.lifetime.release();
}

pub(super) async fn check_native_fences(fixture: &Fixture, runtime: &StorageHandle) {
    for fence in [
        MovementFence::Cancel,
        MovementFence::Hold,
        MovementFence::PolicyRevision,
    ] {
        Box::pin(check_retirement_fence(fixture, runtime.clone(), fence)).await;
    }
    for (stage, fence) in [
        (TransferStage::Claim, MovementFence::Cancel),
        (TransferStage::Verification, MovementFence::Cancel),
        (TransferStage::Publication, MovementFence::Cancel),
        (TransferStage::Verification, MovementFence::Hold),
        (TransferStage::Verification, MovementFence::PolicyRevision),
    ] {
        Box::pin(check_handoff_fence(fixture, runtime.clone(), stage, fence)).await;
    }
}
