use super::*;
use crate::models::EventNotificationRequest;
use crate::services::event_administration::preview_event_notification;
use crate::tests::storage_contract::history_archive::preview_sink::ArchivePreviewSink;
use hubuum_domain::validate_json_value;

#[rstest]
#[case::published("lifecycle.data_request.ready")]
#[case::accepted("lifecycle.data_request.requested")]
#[case::failed("lifecycle.data_request.failed")]
#[case::cancelled("lifecycle.data_request.cancelled")]
#[case::expired("lifecycle.data_request.result_expired")]
#[case::preparing("lifecycle.data_request.preparing")]
#[actix_web::test]
async fn archive_request_webhook_preview(#[case] phase: &str) {
    with_overflow_backend(async |ctx| Box::pin(check_webhook_preview(ctx, phase)).await).await;
}

async fn check_webhook_preview(ctx: &TestContext, phase: &str) {
    let version = ctx.closed().await.identity().version();
    let task = reviewed_result_task(ctx, version).await;
    let operation = task.identity().unwrap();
    Box::pin(record_transition(ctx, &task, phase)).await;
    check_committed_preview(ctx, phase, operation).await;
}

#[rstest]
#[case::missing_artifact(ArchiveIntegrityInput::MissingArtifact)]
#[case::corrupt_frame(ArchiveIntegrityInput::ChangedFrame)]
#[case::missing_dependency(ArchiveIntegrityInput::MissingDependency)]
#[actix_web::test]
async fn confirmed_archive_integrity_webhook_preview(#[case] input: ArchiveIntegrityInput) {
    with_overflow_backend(async |ctx| {
        let operation = Box::pin(publish_integrity_case(ctx, input)).await;
        check_committed_preview(ctx, "lifecycle.archive.integrity_failed", operation).await;
    })
    .await;
}

async fn check_committed_preview(ctx: &TestContext, phase: &str, operation: TaskIdentity) {
    let collection = ctx.fixture.collection.id();
    let filter = LifecycleAuditFilter::new(
        Some(phase),
        Some(uuid::Uuid::from_bytes(*operation.as_bytes())),
    )
    .unwrap();
    let (events, _) = ctx
        .storage
        .list_audit_events(StorageAuditEventListQuery::new(
            vec![collection],
            false,
            StorageAuditEventFilters::new().lifecycle(filter),
            QueryOptions::empty(),
        ))
        .await
        .unwrap()
        .into_parts();
    let [event] = events.as_slice() else {
        panic!("expected one committed {phase}, found {}", events.len())
    };
    let event = event.as_parts().0;
    let sink = ArchivePreviewSink::new(&ctx.storage, collection).await;
    let request = EventNotificationRequest {
        subscription_id: sink.subscription,
        event_id: event.event_id(),
    };
    let render = || preview_event_notification(&ctx.storage, sink.sink, &request);
    let result = render().await;
    if phase == "lifecycle.data_request.preparing" {
        assert!(result.is_err());
    } else {
        let payload = result.unwrap().payload;
        let schema = serde_json::from_str(include_str!(
            "../../../../../../docs/contracts/lifecycle-audit/sink-event.schema.json"
        ))
        .unwrap();
        validate_json_value(&schema, &payload).unwrap();
        let fact = &event.metadata()["lifecycle"];
        assert_eq!(
            payload["metadata"],
            json!({"lifecycle":{
                "contract_version":1, "projection":"sink","name":phase,
                "operation_id":operation, "operation_revision":fact["operation_revision"],
                "scope":{"kind":"collection","collection_uuid":ctx.resource},
                "state":fact["state"], "counts":{"versions":null,"logical_bytes":null,"physical_bytes":null,"transferred_bytes":null},
                "availability":fact["availability"]
            }})
        );
        assert_eq!(payload["event_id"], json!(event.event_id()));
        assert_eq!(
            payload["provenance"],
            json!({"actor":{"kind":event.actor_kind(),"principal":null},"initiator":null,"task_id":null})
        );
        assert!(payload.to_string().len() <= 8192);
        assert!(!payload.to_string().contains("private failure detail"));
        let selection =
            StorageEventNotificationSelection::new(sink.sink, sink.subscription, event.event_id());
        if matches!(
            phase,
            "lifecycle.data_request.requested" | "lifecycle.archive.integrity_failed"
        ) {
            let original = ctx
                .storage
                .load_event_notification(selection)
                .await
                .unwrap();
            assert!(
                StorageEventNotificationInput::for_archive_request_preview(
                    original.sink().clone(),
                    original.subscription().clone(),
                    event,
                    ResourceIdentity::generate(),
                )
                .is_err(),
                "a compatibility collection ID must not authorize another collection UUID"
            );
        }
        assert!(
            ctx.storage
                .enqueue_event_notification_test(selection, EventContext::system())
                .await
                .is_err()
        );
        sink.revoke(&ctx.storage).await;
        assert!(render().await.is_err());
    }
    sink.cleanup(&ctx.storage).await;
}

async fn record_transition(ctx: &TestContext, task: &StorageTask, phase: &str) {
    match phase {
        "lifecycle.data_request.result_expired" => {
            let (_, deadline) = Box::pin(publish_short_lived_result(ctx, task)).await;
            after_result_deadline(deadline).await;
            let store = ctx.storage.artifact_store();
            // A batch settles one due result. Earlier fixtures may have left
            // another result ahead of this request in the same expiry queue.
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    ctx.with_archive(store.cleanup_batch()).await.unwrap();
                    if !request_audit_facts(
                        ctx,
                        task.identity().unwrap(),
                        phase,
                        Some(ctx.fixture.collection.id()),
                    )
                    .await
                    .is_empty()
                    {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("cleanup did not record expiry of the original request");
        }
        "lifecycle.data_request.ready" | "lifecycle.data_request.preparing" => {
            let runtime = ctx.storage.register_runtime().await.unwrap();
            let worker =
                task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
            assert_eq!(
                Box::pin(process_archive_request(&ctx.storage, &worker, task))
                    .await
                    .status(),
                StorageTaskStatus::Succeeded
            );
            ctx.storage.unregister_runtime(runtime).await.unwrap();
        }
        "lifecycle.data_request.failed" => {
            let claimed = claim_archive_task(ctx, task).await;
            ctx.storage
                .fail_task(StorageTaskFailure::new(
                    claimed.lease().clone(),
                    "private failure detail",
                    StorageTaskEventInput::new("failed", "private failure detail"),
                ))
                .await
                .unwrap();
        }
        "lifecycle.data_request.cancelled" => {
            ctx.storage
                .request_task_cancellation(StorageTaskCancellationRequest::new(
                    task,
                    EventContext::user(ctx.user.principal_id, None, None),
                ))
                .await
                .unwrap();
        }
        "lifecycle.data_request.requested" => {}
        other => panic!("unexpected test transition {other}"),
    }
}
