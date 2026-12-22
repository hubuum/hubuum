use super::*;
use crate::services::deletion_recovery::{
    TaskRetentionAdminAction, administer_task_retention, tests::after_repository_release,
};
use hubuum_storage_core::{ProtectedReceiptErasure, TaskReceiptGeneration};
use rstest::rstest;

async fn administer(
    fixture: &Fixture,
    action: TaskRetentionAdminAction,
) -> Result<serde_json::Value, ApiError> {
    let options = serde_json::from_value(json!({
        "directory":fixture.root.join("repository"), "key":fixture.root.join("key"),
    }))
    .unwrap();
    let output = administer_task_retention(&fixture.storage, &options, action).await?;
    Ok(serde_json::to_value(output).unwrap())
}

pub(super) async fn erased(
    fixture: &Fixture,
    generation: TaskReceiptGeneration,
) -> serde_json::Value {
    after_repository_release(|| {
        administer(
            fixture,
            TaskRetentionAdminAction::EraseReceipt { generation },
        )
    })
    .await
    .unwrap()
}

#[rstest]
#[case::before_first_write(0)]
#[case::after_first_write(1)]
#[case::after_second_write(2)]
#[actix_web::test]
async fn receipt_erasure_resumes_with_both_managed_checkpoints_redacted(
    #[case] interrupted_after: usize,
) {
    let fixture = Fixture::new(Some(Duration::ZERO), TaskPurgeBudget::default()).await;
    let (ticket, _) = fixture
        .complete("original", StorageTaskCompletionPayload::Import)
        .await;
    after_repository_release(|| fixture.service.sweep_task_retention(&fixture.storage))
        .await
        .unwrap();
    let generation = ticket.receipt().generation();
    let lookup = fixture
        .service
        .prepare_submission(
            fixture.owner,
            &IdempotencyKey::new("original").unwrap(),
            StorageTaskKind::Import,
            "fixture.submit",
            &json!({}),
            None,
        )
        .unwrap()
        .unwrap();
    let mut session = open_session(fixture.service.configuration().unwrap())
        .await
        .unwrap();
    for _ in 0..interrupted_after {
        session = publish_current(&fixture.storage, session).await.unwrap();
        let request = ProtectedReceiptErasure::from_checkpoint(
            session.checkpoint().task_control().unwrap(),
            generation,
            checkpoint_identity(&session).unwrap(),
        )
        .unwrap();
        fixture
            .storage
            .advance_task_receipt_erasure(request)
            .await
            .unwrap();
    }
    drop(session);
    let output = erased(&fixture, generation).await;
    assert_eq!(output["receipt"]["managed_erasure_complete"], true);
    assert_eq!(
        erased(&fixture, generation).await["checkpoint"],
        output["checkpoint"]
    );

    let mut snapshots = 0;
    for entry in fs::read_dir(fixture.root.join("repository")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "json") {
            snapshots += 1;
            let bytes = fs::read_to_string(path).unwrap();
            assert!(!bytes.contains(lookup.lookup().canonical().as_str()));
            assert!(!bytes.contains(&fixture.owner.to_string()));
        }
    }
    assert_eq!(snapshots, 2);
    assert!(matches!(
        fixture
            .service
            .resolve_submission(&fixture.storage, lookup.lookup().clone())
            .await,
        Err(ApiError::IdempotencyKeyReserved)
    ));
}

#[rstest]
#[case::retained_details(false)]
#[case::hold_after_detail_purge(true)]
#[actix_web::test]
async fn receipt_erasure_rechecks_retained_details_and_active_holds(#[case] hold: bool) {
    let fixture = Fixture::new(Some(Duration::ZERO), TaskPurgeBudget::default()).await;
    let (ticket, _) = fixture
        .complete("restrict", StorageTaskCompletionPayload::Import)
        .await;
    if hold {
        after_repository_release(|| fixture.service.sweep_task_retention(&fixture.storage))
            .await
            .unwrap();
        let hold = TaskRetentionHold::new(
            TaskHoldId::generate(),
            ticket.receipt().task(),
            Utc::now(),
            None,
            TaskHoldReason::Legal,
        )
        .unwrap();
        let state = fixture.storage.read_task_control().await.unwrap();
        fixture
            .storage
            .change_task_hold(TaskHoldChange::new(&state, hold))
            .await
            .unwrap();
    }
    let before = fixture.storage.read_task_control().await.unwrap();
    let response = after_repository_release(|| {
        administer(
            &fixture,
            TaskRetentionAdminAction::EraseReceipt {
                generation: ticket.receipt().generation(),
            },
        )
    })
    .await;
    assert!(response.is_err());
    assert_eq!(fixture.storage.read_task_control().await.unwrap(), before);
}

#[actix_web::test]
async fn a_retired_reservation_cannot_erase_a_new_generation() {
    let fixture = Fixture::new(Some(Duration::ZERO), TaskPurgeBudget::default()).await;
    let state = fixture.storage.read_task_control().await.unwrap();
    fixture
        .storage
        .replace_task_retention_policy(TaskRetentionPolicyChange::new(
            state.policy().revision(),
            TaskRetentionPolicy::new(
                state.policy().revision().next().unwrap(),
                Duration::from_secs(1),
                Some(Duration::ZERO),
            )
            .unwrap(),
        ))
        .await
        .unwrap();
    let (old, _) = fixture
        .complete("reuse", StorageTaskCompletionPayload::Import)
        .await;
    after_repository_release(|| fixture.service.sweep_task_retention(&fixture.storage))
        .await
        .unwrap();
    let output = erased(&fixture, old.receipt().generation()).await;
    let deadline: chrono::DateTime<Utc> =
        serde_json::from_value(output["receipt"]["reserved_until"].clone()).unwrap();
    tokio::time::sleep(
        (deadline - Utc::now()).to_std().unwrap_or_default() + Duration::from_millis(10),
    )
    .await;
    after_repository_release(|| fixture.service.sweep_task_retention(&fixture.storage))
        .await
        .unwrap();
    let new = fixture.admit("reuse", StorageTaskKind::Import).await;
    let newer = fixture.storage.read_task_control().await.unwrap();
    assert_ne!(new.receipt().generation(), old.receipt().generation());
    let stale = after_repository_release(|| {
        administer(
            &fixture,
            TaskRetentionAdminAction::EraseReceipt {
                generation: old.receipt().generation(),
            },
        )
    })
    .await;
    assert!(stale.is_err());
    assert_eq!(fixture.storage.read_task_control().await.unwrap(), newer);
}
