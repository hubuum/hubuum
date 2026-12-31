use super::*;
use crate::services::archive::ARCHIVE_EXAMPLES;
use crate::services::deletion_recovery::{
    TaskReceiptService, TaskRetentionAdminAction, administer_task_retention,
    tests::after_repository_release,
};
use crate::test_support::receipt_erasure_test_database_urls;
use actix_web::ResponseError;
use hubuum_storage_core::TaskReceiptGeneration;
use std::time::Duration;

#[rstest]
#[case::memory(StorageBackendKind::Memory)]
#[case::postgres(StorageBackendKind::Postgres)]
#[actix_web::test]
async fn erased_archive_key_blocks_replay_after_fresh_login(#[case] backend: StorageBackendKind) {
    let (runtime, operator) = retention_handles(backend, receipt_erasure_test_database_urls).await;
    TestContext::run(runtime, async |ctx| {
        let fixture = enable_receipts_with_operator(ctx, &operator).await;
        let options = fixture.options();
        after_repository_release(|| {
            administer_task_retention(
                &operator,
                &options,
                TaskRetentionAdminAction::SetPolicy {
                    deduplication: Duration::from_secs(3600),
                    details: Some(Duration::ZERO),
                },
            )
        })
        .await
        .unwrap();
        let service = TaskReceiptService::configured(&options).await.unwrap();
        let reader = task_reader_context(ctx, storage_handle(&ctx.context))
            .with_task_receipts(service.clone());
        let token_id = token(ctx).await;
        let point = HistoryArchivePoint::Exact {
            version: ctx.closed().await.identity().version(),
        };
        let query = HistoryArchiveTaskQuery::new(ctx.fixture.collection.id(), point);
        let key = IdempotencyKey::new(prefix("erase_archive_receipt")).unwrap();
        let accepted = after_repository_release(|| {
            ArchiveTaskSubmission::new(query.clone(), key.clone()).submit(
                &reader,
                &ctx.subject,
                token_id,
                None,
                ctx.archive_work.as_ref().unwrap(),
            )
        })
        .await
        .unwrap();
        let (task, _) = ctx
            .storage
            .get_task_access(accepted.id())
            .await
            .unwrap()
            .into_parts();
        ctx.storage
            .request_task_cancellation(StorageTaskCancellationRequest::new(
                &task,
                EventContext::system(),
            ))
            .await
            .unwrap();
        after_repository_release(|| ctx.with_archive(service.sweep_task_retention(&reader)))
            .await
            .unwrap();
        let stable = task.identity().unwrap();
        let reviewed = after_repository_release(|| {
            administer_task_retention(
                &operator,
                &options,
                TaskRetentionAdminAction::ReviewReceipt { task: stable },
            )
        })
        .await
        .unwrap();
        let reviewed = serde_json::to_value(reviewed).unwrap();
        let generation: TaskReceiptGeneration =
            serde_json::from_value(reviewed["receipt"]["generation"].clone()).unwrap();
        let erased = after_repository_release(|| {
            administer_task_retention(
                &operator,
                &options,
                TaskRetentionAdminAction::EraseReceipt { generation },
            )
        })
        .await
        .unwrap();
        let erased = serde_json::to_value(erased).unwrap();
        assert_eq!(erased["receipt"]["managed_erasure_complete"], true);
        assert_eq!(
            erased["receipt"]["reserved_until"],
            reviewed["receipt"]["reserved_until"]
        );
        let (next, runtime, owner) = replacement_reader(ctx).await;
        let next = next.with_task_receipts(TaskReceiptService::configured(&options).await.unwrap());
        let token_id = token(ctx).await;
        let before = ctx.storage.read_task_control().await.unwrap();
        let result = after_repository_release(|| {
            ArchiveTaskSubmission::new(query.clone(), key.clone()).submit(
                &next,
                &ctx.subject,
                token_id,
                None,
                &owner,
            )
        })
        .await;
        let Err(error @ ApiError::NotFound(_)) = result else {
            panic!("an erased key must conceal the original archive task")
        };
        assert_eq!(
            ARCHIVE_EXAMPLES["invalidation"]["erased"],
            json!({"method": "POST", "status": error.status_code().as_u16()})
        );
        assert_eq!(ctx.storage.read_task_control().await.unwrap(), before);
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}
