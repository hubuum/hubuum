use super::*;
use crate::backend::history_lifecycle;
use hubuum_storage_core::ArchiveDestinationReference;

/// Existence of retained records is enough to require reconciliation. Do not
/// publish counts, private object coordinates or unrelated resource identities.
pub(super) async fn read(
    connection: &mut PostgresConnection,
    destination: DestinationId,
) -> Result<HistoryArchiveDestinationReview, PostgresStorageError> {
    #[derive(QueryableByName)]
    struct References {
        #[diesel(sql_type = Bool)]
        captured: bool,
        #[diesel(sql_type = Bool)]
        historical: bool,
        #[diesel(sql_type = Bool)]
        publication: bool,
        #[diesel(sql_type = Bool)]
        migration_retirement: bool,
        #[diesel(sql_type = Bool)]
        migration_replacement: bool,
        #[diesel(sql_type = Bool)]
        retrieval: bool,
        #[diesel(sql_type = Bool)]
        movement: bool,
    }
    let recorded = sql_query(
        "SELECT EXISTS(SELECT FROM hubuum_control.history_archive_captures
                   WHERE (material #>> '{archive,location,identity,destination}')::uuid=$1) AS captured,
                EXISTS(SELECT FROM hubuum_control.history_archive_reclaimed_pins WHERE destination=$1) AS historical,
                (EXISTS(SELECT FROM hubuum_control.history_warm_migration_attempts WHERE published_generation IS NULL AND $1 IN (source,replacement))
                 OR EXISTS(SELECT FROM hubuum_control.history_archive_publication_claims
                   WHERE (convert_from(material,'UTF8')::jsonb #>> '{location,destination}')::uuid=$1)) AS publication,
                EXISTS(SELECT FROM hubuum_control.history_warm_migration_attempts WHERE published_generation IS NOT NULL AND source=$1) AS migration_retirement,
                EXISTS(SELECT FROM hubuum_control.history_warm_migration_attempts WHERE published_generation IS NOT NULL AND replacement=$1) AS migration_replacement,
                EXISTS(SELECT FROM hubuum_control.archive_retrieval_attempts
                   WHERE (location #>> '{identity,destination}')::uuid=$1) AS retrieval,
                EXISTS(SELECT FROM public.tasks WHERE kind='history_expiry'
                   AND status IN ('queued','validating','running','waiting') AND deleted_at IS NULL
                   AND ((request_payload->>'action'='archive_selected_warm_history'
                     AND (request_payload #>> '{location,destination}')::uuid=$1)
                    OR (request_payload->>'action'='migrate_warm_history'
                     AND $1 IN ((request_payload #>> '{selection,source}')::uuid,
                                (request_payload #>> '{selection,replacement}')::uuid)))) AS movement",
    ).bind::<SqlUuid,_>(Uuid::from_bytes(*destination.as_bytes())).get_result::<References>(connection).await?;
    let mut review = HistoryArchiveDestinationReview::new(destination);
    review.observe_policies(history_lifecycle::capture_on(connection).await?.control());
    for (kind, present) in [
        (ArchiveDestinationReference::MovementTask, recorded.movement),
        (
            ArchiveDestinationReference::MigrationSourceRetirement,
            recorded.migration_retirement,
        ),
        (
            ArchiveDestinationReference::VerifiedMigrationReplacement,
            recorded.migration_replacement,
        ),
        (
            ArchiveDestinationReference::CapturedReader,
            recorded.captured,
        ),
        (
            ArchiveDestinationReference::HistoricalLocation,
            recorded.historical,
        ),
        (
            ArchiveDestinationReference::PendingPublication,
            recorded.publication,
        ),
        (
            ArchiveDestinationReference::ProviderRetrieval,
            recorded.retrieval,
        ),
    ] {
        if present {
            review.record(kind);
        }
    }

    #[derive(QueryableByName)]
    struct Resource {
        #[diesel(sql_type=SqlUuid)]
        resource: Uuid,
    }
    // Only fetch resource keys in bulk. Loading every catalog in this query
    // could allocate gigabytes before the review charges its cumulative budget.
    let resources = sql_query(
        "SELECT resource FROM hubuum_control.history_archive_catalogs ORDER BY resource LIMIT $1",
    )
    .bind::<Integer, _>((HistoryArchiveDestinationReview::MAX_CATALOGS + 1) as i32)
    .load::<Resource>(connection)
    .await?;
    let mut remaining = HistoryArchiveDestinationReview::MAX_CATALOG_BYTES;
    for (index, row) in resources.into_iter().enumerate() {
        if index >= HistoryArchiveDestinationReview::MAX_CATALOGS {
            return Err(PostgresStorageError::input_too_large(
                "Archive destination review exceeds catalog limit",
            ));
        }
        let resource = ResourceIdentity::from_bytes(*row.resource.as_bytes()).map_err(|error| {
            PostgresStorageError::invalid_persisted_value("archive catalog resource", error)
        })?;
        let catalog = catalog::read_protected_catalog(connection, resource, false).await?;
        review.observe_catalog(&catalog, &mut remaining)?;
        if review.contains(ArchiveDestinationReference::CurrentCatalog) {
            break;
        }
    }
    Ok(review)
}
