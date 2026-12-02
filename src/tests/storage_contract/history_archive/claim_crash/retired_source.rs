//! Exercise a deliberately purged source in the isolated split-role claim database.
use super::*;
use diesel_async::SimpleAsyncConnection;
use hubuum_storage_postgres::with_transaction;

pub(super) async fn read_after_hot_removal(
    source: &ArchiveSource,
    admin: &PostgresPool,
    catalog: &HistoryArchiveCatalog,
    fixture: &Fixture,
) {
    let row = source.capture.hot().unwrap();
    let id = row.identity();
    let resource = Uuid::from_bytes(*id.resource().as_bytes());
    let version = Uuid::from_bytes(*id.version().as_bytes());
    let publication = source.permit.producer().parent().id();
    let before = archive_inventory(fixture, id).await;
    assert!(before.get("source_retirement").is_none());
    let fence = source
        .storage
        .capture_history_lifecycle()
        .await
        .unwrap()
        .fence();
    #[derive(QueryableByName)]
    struct Record {
        #[diesel(sql_type=sql_types::Jsonb)]
        record: serde_json::Value,
    }
    with_transaction(admin, async |c| {
        let record = sql_query("SELECT record FROM hubuum_control.history_archive_reconciled_handoffs WHERE publication_id=$1 FOR SHARE")
            .bind::<sql_types::Uuid,_>(publication).get_result::<Record>(c).await?;
        let handoff = serde_json::from_value(record.record).unwrap();
        let projection = HistoryArchiveRetiredSource::from_primary(row, &handoff, catalog, fence)?;
        sql_query("INSERT INTO hubuum_control.history_archive_retired_sources(resource_uuid,version_uuid,publication_id,material,history_id) SELECT $1,$2,$3,$4,history_id FROM public.collections_history WHERE logical_identity #>> '{subject,version}'=$2::text")
            .bind::<sql_types::Uuid,_>(resource).bind::<sql_types::Uuid,_>(version)
            .bind::<sql_types::Uuid,_>(publication).bind::<sql_types::Jsonb,_>(json!(projection)).execute(c).await?;
        // The staged projection cannot commit unless this transaction physically
        // removes the matching native row. A failed check rolls back to the savepoint.
        c.batch_execute("SAVEPOINT check_missing_removal").await?;
        let premature = c.batch_execute("SET CONSTRAINTS ALL IMMEDIATE").await.unwrap_err();
        assert!(matches!(premature, diesel::result::Error::DatabaseError(diesel::result::DatabaseErrorKind::ForeignKeyViolation, _)));
        c.batch_execute("ROLLBACK TO SAVEPOINT check_missing_removal").await?;
        let removed = sql_query("DELETE FROM public.collections_history WHERE logical_identity #>> '{subject,identity,identity}'=$1 AND logical_identity #>> '{subject,version}'=$2 AND valid_from=$3 AND valid_to=$4")
            .bind::<sql_types::Text,_>(resource.to_string()).bind::<sql_types::Text,_>(version.to_string())
            .bind::<sql_types::Timestamptz,_>(row.valid_from()).bind::<sql_types::Timestamptz,_>(row.valid_to().unwrap())
            .execute(c).await?;
        assert_eq!(removed,1);
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();

    let after_removal = archive_inventory(fixture, id).await;
    assert_eq!(
        after_removal["source_retirement"]["publication"],
        json!(publication)
    );
    assert_eq!(
        after_removal["source_retirement"]["authorization_retained"],
        true
    );
    assert_ne!(
        before["inventory_fingerprint"],
        after_removal["inventory_fingerprint"]
    );

    let permit = source.storage.admit_application_work().await.unwrap();
    let work = source
        .storage
        .run_in_scope(
            StorageExecutionScope::default().with_application_access(permit),
            source.storage.admit_history_archive_execution(),
        )
        .await
        .unwrap();
    let scope = work.permit().execution_scope().clone();
    let (owner, subject, current_name) = source
        .storage
        .run_in_scope(scope.clone(), async {
            let owner = owner_user(&source.storage, &source.fixture).await;
            let subject = source
                .storage
                .get_authentication_identity(owner.principal_id)
                .await
                .unwrap()
                .into_parts()
                .0;
            let current_name = prefix("retired_source_current");
            source
                .storage
                .collection_store()
                .update_collection(
                    row.collection().id(),
                    StorageCollectionUpdate::new(Some(current_name.clone()), None),
                    &EventContext::system(),
                )
                .await
                .unwrap()
                .into_value();
            (owner, subject, current_name)
        })
        .await;
    let provider = fixture.root.canonicalize().unwrap().join("provider");
    let config = format!(
        "{}={}",
        String::from(source.location.destination()),
        provider.display()
    )
    .parse()
    .unwrap();
    let context_for = |name| {
        let policy = Arc::new(MockTreetopBackend::new());
        policy.add_rule(MockAllowRule {
            group_id: source.fixture.owned_group.as_ref().unwrap().id().id(),
            action: crate::models::Permissions::ReadCollection,
            resource_kind: ResourceKind::Collection,
            resource_id: None,
            attrs: ResourceFields {
                collection_id: Some(row.collection().id().id()),
                name,
                ..Default::default()
            },
        });
        AppContext::new(source.storage.clone(), policy)
    };
    let denied = context_for(Some(current_name))
        .with_history_archive_filesystem(Some(&config))
        .await
        .unwrap();
    let allowed = context_for(None)
        .with_history_archive_filesystem(Some(&config))
        .await
        .unwrap();
    for point in [
        HistoryArchivePoint::Exact {
            version: id.version(),
        },
        HistoryArchivePoint::AsOf {
            at: row.valid_from(),
        },
    ] {
        let request = HistoryArchiveCaptureRequest::new(
            source.capture.principal(),
            HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                id.resource(),
                point.clone(),
            ),
            catalog.generation(),
            Utc::now() + TimeDelta::hours(1),
        );
        let review = source
            .storage
            .run_in_scope(
                work.permit().execution_scope().clone(),
                source
                    .storage
                    .review_history_archive_task(request, work.permit()),
            )
            .await
            .unwrap();
        assert_eq!(review.authorization(), source.capture.authorization());
        let read = || {
            HistoryArchiveRequest::collection(
                row.collection().id(),
                point.clone(),
                Utc::now() + TimeDelta::hours(1),
            )
        };
        assert!(matches!(
            HistoryArchiveQuery::capture(&denied, &subject, None, read()).await,
            Err(ApiError::Forbidden(_))
        ));
        let HistoryArchiveAdmission::Captured(query) =
            HistoryArchiveQuery::capture(&allowed, &subject, None, read())
                .await
                .unwrap()
        else {
            panic!("Small retired source exceeded the archive budget")
        };
        let view = HistoryArchiveQuery::execute(*query, &allowed, &subject, None)
            .await
            .unwrap()
            .access(&allowed, &subject, None)
            .await
            .unwrap();
        assert_eq!(view.coverage(), HistoryArchiveCoverageState::Complete);
        assert_eq!(view.row(), Some(row));
    }
    let before_erasure = archive_inventory(fixture, id).await;
    with_connection(admin, async |c| {
        sql_query(
            "DELETE FROM hubuum_control.history_archive_retired_sources WHERE publication_id=$1",
        )
        .bind::<sql_types::Uuid, _>(publication)
        .execute(c)
        .await
        .map_err(PostgresStorageError::from)
    })
    .await
    .unwrap();
    let audit = archive_inventory(fixture, id).await;
    assert_eq!(audit["settled_handoff"]["publication"], json!(publication));
    assert_eq!(
        audit["source_retirement"]["publication"],
        json!(publication)
    );
    assert_eq!(audit["source_retirement"]["authorization_retained"], false);
    assert!(audit["source_retirement"]["retired_at"].is_string());
    assert_eq!(
        audit["source_retirement"]["retired_at"],
        after_removal["source_retirement"]["retired_at"]
    );
    assert_ne!(
        audit["inventory_fingerprint"],
        before_erasure["inventory_fingerprint"]
    );
    let request = HistoryArchiveRequest::collection(
        row.collection().id(),
        HistoryArchivePoint::Exact {
            version: id.version(),
        },
        Utc::now() + TimeDelta::hours(1),
    );
    let HistoryArchiveAdmission::Captured(query) =
        HistoryArchiveQuery::capture(&allowed, &subject, None, request)
            .await
            .unwrap()
    else {
        panic!("Unexpected budget rejection")
    };
    let view = HistoryArchiveQuery::execute(*query, &allowed, &subject, None)
        .await
        .unwrap()
        .access(&allowed, &subject, None)
        .await
        .unwrap();
    assert_eq!(view.coverage(), HistoryArchiveCoverageState::Unavailable);
    assert!(view.row().is_none());
    source
        .storage
        .run_in_scope(scope, delete_backend_user(&source.storage, owner))
        .await;
    let drained = work
        .after_drained(ready(Ok(())), ready(Ok(())))
        .await
        .unwrap();
    source
        .storage
        .settle_history_producer(drained.producer())
        .await
        .unwrap();
    source
        .storage
        .settle_history_publication(drained.into_publication())
        .await
        .unwrap();
}
