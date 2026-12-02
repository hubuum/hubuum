use super::*;
use hubuum_domain::TaskIdentity;

fn submission(
    ctx: &TestContext,
    key: &str,
    point: &HistoryArchivePoint,
) -> StorageTaskCreateRequest {
    let query = HistoryArchiveTaskQuery::new(ctx.fixture.collection.id(), point.clone());
    let payload = serde_json::to_value(query).unwrap();
    StorageTaskCreateRequest::builder(
        StorageTaskKind::ArchiveQuery,
        ctx.user.principal_id,
        payload.clone(),
        1,
    )
    .metadata(Some(
        StorageTaskMetadata::new(TaskMetadataDetails::ArchiveQuery {
            target: Some(TaskExplicitTarget::Collection {
                collection_id: ctx.fixture.collection.id(),
            }),
            output: TaskOutputMetadata::NotProduced,
        })
        .unwrap(),
    ))
    .idempotency_key(Some(IdempotencyKey::new(key.to_owned()).unwrap()))
    .request_hash(Some(crate::tasks::request_hash(&payload).unwrap()))
    .try_build()
    .unwrap()
}

fn admission(
    ctx: &TestContext,
    request: StorageTaskCreateRequest,
    point: HistoryArchivePoint,
    generation: HistoryArchiveCatalogGeneration,
    principal: PrincipalIdentity,
) -> HistoryArchiveTaskAdmission {
    HistoryArchiveTaskAdmission::new(
        request,
        HistoryArchiveCaptureRequest::new(
            principal,
            HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                ctx.resource,
                point,
            ),
            generation,
            Utc::now() + TimeDelta::hours(1),
        ),
    )
    .unwrap()
}

async fn pin(ctx: &TestContext, identity: TaskIdentity) -> HistoryArchiveCapture {
    ctx.with_archive(ctx.storage.history_archive_capture(
        uuid::Uuid::from_bytes(*identity.as_bytes()),
        ctx.principal,
        &ctx.archive_permit,
    ))
    .await
    .unwrap()
    .unwrap()
}

#[actix_web::test]
async fn concurrent_archive_task_submissions_share_the_original_captured_version() {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let point = HistoryArchivePoint::Exact {
            version: row.identity().version(),
        };
        let key = prefix("archive_task_key");
        let request = submission(ctx, &key, &point);
        let submit = || {
            ctx.with_archive(ctx.storage.admit_history_archive_task(
                admission(
                    ctx,
                    request.clone(),
                    point.clone(),
                    HistoryArchiveCatalogGeneration::default(),
                    ctx.principal,
                ),
                &ctx.archive_permit,
            ))
        };
        let (left, right) = tokio::join!(submit(), submit());
        let (created, duplicate) = match (left.unwrap(), right.unwrap()) {
            (
                StorageTaskSubmissionOutcome::CreatedReady(created),
                StorageTaskSubmissionOutcome::DuplicateAvailable(duplicate),
            )
            | (
                StorageTaskSubmissionOutcome::DuplicateAvailable(duplicate),
                StorageTaskSubmissionOutcome::CreatedReady(created),
            ) => (created, duplicate),
            pair => panic!("expected one fresh task and one duplicate: {pair:?}"),
        };
        assert_eq!(created.identity(), duplicate.identity());
        let identity = created.identity().unwrap();
        let original = pin(ctx, identity).await;
        assert_eq!(original.selection().point(), &point);
        // Publishing the selected version after admission changes the catalog.
        // Retrying the original key must not plan against the newer generation.
        ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        let StorageTaskSubmissionOutcome::DuplicateAvailable(replayed) = submit().await.unwrap()
        else {
            panic!("expected replay")
        };
        assert_eq!(replayed.identity(), Some(identity));
        assert_eq!(pin(ctx, identity).await, original);
    })
    .await;
}

#[rstest]
#[case::changed_principal(true)]
#[case::stale_generation(false)]
#[actix_web::test]
async fn failed_archive_task_capture_does_not_consume_the_key_or_admit_work(
    #[case] changed_principal: bool,
) {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let point = HistoryArchivePoint::Exact {
            version: row.identity().version(),
        };
        let key = prefix("archive_task_atomic");
        let request = submission(ctx, &key, &point);
        let (generation, principal) = if changed_principal {
            (
                HistoryArchiveCatalogGeneration::default(),
                PrincipalIdentity::generate(),
            )
        } else {
            (
                HistoryArchiveCatalogGeneration::try_from(9).unwrap(),
                ctx.principal,
            )
        };
        let failed = ctx
            .with_archive(ctx.storage.admit_history_archive_task(
                admission(ctx, request.clone(), point.clone(), generation, principal),
                &ctx.archive_permit,
            ))
            .await
            .unwrap_err();
        assert_eq!(failed.kind(), StorageErrorKind::Conflict);
        let outcome = ctx
            .with_archive(ctx.storage.admit_history_archive_task(
                admission(
                    ctx,
                    request,
                    point,
                    HistoryArchiveCatalogGeneration::default(),
                    ctx.principal,
                ),
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            StorageTaskSubmissionOutcome::CreatedReady(_)
        ));
    })
    .await;
}

#[actix_web::test]
async fn ordinary_task_creation_rejects_an_unbound_archive_request() {
    with_overflow_backend(async |ctx| {
        let request = submission(
            ctx,
            &prefix("archive_task_bypass"),
            &HistoryArchivePoint::AsOf { at: Utc::now() },
        );
        let error = ctx.storage.create_task(request).await.unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::InvalidInput);
    })
    .await;
}

#[actix_web::test]
async fn later_task_discovery_finds_the_admitted_query_without_its_id() {
    with_overflow_backend(async |ctx| {
        let point = HistoryArchivePoint::AsOf { at: Utc::now() };
        let request = submission(ctx, &prefix("archive_discovery"), &point);
        let accepted = ctx
            .with_archive(ctx.storage.admit_history_archive_task(
                admission(
                    ctx,
                    request,
                    point,
                    HistoryArchiveCatalogGeneration::default(),
                    ctx.principal,
                ),
                &ctx.archive_permit,
            ))
            .await
            .unwrap();
        let StorageTaskSubmissionOutcome::CreatedReady(task) = accepted else {
            panic!("expected a new archive query")
        };
        let options = QueryOptions::new(vec![], vec![], Some(10), None, true).unwrap();
        let query = StorageTaskListQuery::new(
            Some(ctx.user.principal_id),
            Some(StorageTaskKind::ArchiveQuery),
            Some(StorageTaskStatus::Queued),
            options,
        );
        let (rows, total) = ctx.storage.list_tasks(query).await.unwrap().into_parts();
        assert_eq!(total, Some(1));
        assert_eq!(rows[0].identity(), task.identity());
        assert_eq!(
            rows[0].metadata().unwrap().details().target(),
            Some(TaskExplicitTarget::Collection {
                collection_id: ctx.fixture.collection.id()
            })
        );
    })
    .await;
}
