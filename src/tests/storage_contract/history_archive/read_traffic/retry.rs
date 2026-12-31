//! Re-read one enrolled capture with a fresh execution and warm database caches.
use super::super::retrieval::{block, record_for_consumer};
use super::{ApiError, TestContext, WireTraffic};
use crate::services::archive::{
    HistoryArchiveQuery, HistoryArchiveResult, HistoryArchiveResumption, HistoryArchiveView,
};
use hubuum_storage_core::{
    ExecutionStorage, HISTORY_ARCHIVE_READ_ATTEMPT_BYTES, HistoryArchiveCoverageState,
    HistoryArchivePoint, HistoryArchiveRetrievalAccess, HistoryArchiveRetrievalAdmission,
    HistoryArchiveRetrievalObservation, HistoryArchiveRetrievalSource, HistoryArchiveRow,
    HistoryArchiveSelection, HistoryArchiveStorage, HistoryLifecycleStorage,
    StorageBackupHistorySection,
};
use serde_json::json;
use uuid::Uuid;

pub(super) async fn measure(
    ctx: &TestContext,
    expected: &HistoryArchiveRow,
    source: &HistoryArchiveRetrievalSource,
    traffic: &WireTraffic,
    layout: &str,
) {
    let point = HistoryArchivePoint::Exact {
        version: expected.identity().version(),
    };
    let scope = HistoryArchiveSelection::new(
        StorageBackupHistorySection::CollectionHistory,
        ctx.resource,
        point.clone(),
    );
    let start = traffic.observed();
    let query = ctx.query(point).await;
    let id = query.id();
    enroll(ctx, &query, source).await;
    let first = query
        .execute(&ctx.context, &ctx.subject, None)
        .await
        .unwrap()
        .access(&ctx.context, &ctx.subject, None)
        .await
        .unwrap();
    let accessed = traffic.observed();
    let generation = first.generation();
    let verify = async |view: HistoryArchiveView, attempts: u64| {
        assert_eq!(view.capture_id(), id);
        assert_eq!(view.scope(), &scope);
        assert_eq!(view.generation(), generation);
        assert_eq!(view.coverage(), HistoryArchiveCoverageState::Complete);
        assert_eq!(view.row(), Some(expected));
        let charged = view.charged_read_bytes();
        assert!(charged > 0);
        view.finish_in_process(&ctx.storage).await.unwrap();

        // The durable budget outlives the execution. Inspect outside the wire sample.
        let snapshot = ctx
            .with_archive(ctx.storage.resume_history_archive_retrieval(
                id,
                ctx.principal,
                HistoryArchiveRetrievalAccess::Inspect,
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .unwrap();
        let capture = snapshot.capture();
        assert_eq!(capture.archive().unwrap().location(), source.reference());
        let reserved = capture.reserved_read_bytes();
        assert_eq!(
            reserved,
            attempts * HISTORY_ARCHIVE_READ_ATTEMPT_BYTES as u64
        );
        (charged, reserved)
    };
    let (first_bytes, _) = verify(first, 1).await;

    let retry_start = traffic.observed();
    let retry = resume(ctx, id).await.unwrap();
    let retried = traffic.observed();
    let (retry_bytes, reserved) = verify(retry, 2).await;
    let payload = serde_json::to_vec(expected.payload()).unwrap().len();
    println!(
        "ARCHIVE_SERVICE_RETRY {}",
        json!({
            "layout": layout, "lookup": "exact", "shape": "256B_interior", "cache": "warm",
            "payload_bytes": payload, "p2_allowance_bytes": (payload * 8 + 1024 * 1024).min(payload + 2 * 1024 * 1024),
            "first_provider_read_bytes": first_bytes, "retry_provider_read_bytes": retry_bytes,
            "first_request_bytes": accessed[0] - start[0], "first_reply_bytes": accessed[1] - start[1],
            "retry_request_bytes": retried[0] - retry_start[0], "retry_reply_bytes": retried[1] - retry_start[1],
            "reserved_read_bytes": reserved,
        })
    );
}

pub(super) async fn enroll(
    ctx: &TestContext,
    query: &HistoryArchiveQuery,
    source: &HistoryArchiveRetrievalSource,
) {
    // A directly readable fixture block enrolls the original capture for resume.
    let admission = query
        .reserve_retrieval(&ctx.context, &ctx.subject, None, block(source, b"p2-retry"))
        .await
        .unwrap();
    assert!(matches!(
        admission,
        HistoryArchiveRetrievalAdmission::New(_)
    ));
    record_for_consumer(ctx, source, HistoryArchiveRetrievalObservation::Direct).await;
}

pub(super) async fn resume(ctx: &TestContext, id: Uuid) -> Result<HistoryArchiveView, ApiError> {
    prepare_retry(ctx, id)
        .await?
        .access(&ctx.context, &ctx.subject, None)
        .await
}

pub(super) async fn prepare_retry(
    ctx: &TestContext,
    id: Uuid,
) -> Result<HistoryArchiveResult, ApiError> {
    let storage = ctx.context.backend();
    let application = storage.admit_application_work().await.unwrap();
    let execution = storage
        .current_execution_scope()
        .with_application_access(application);
    let owner = storage
        .run_in_scope(execution, storage.admit_history_archive_execution())
        .await
        .unwrap();
    let HistoryArchiveResumption::Read(result) =
        HistoryArchiveQuery::resume_retrieval(&ctx.context, &ctx.subject, None, id, owner).await?
    else {
        panic!("directly readable capture must produce a second verified read")
    };
    Ok(*result)
}
