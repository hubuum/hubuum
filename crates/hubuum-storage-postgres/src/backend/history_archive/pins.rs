use super::*;
use diesel::OptionalExtension;
use diesel::sql_types::{Array, Integer};
use hubuum_domain::VersionIdentity;
use hubuum_storage_core::artifacts::{ArtifactId, ArtifactReference};
use hubuum_storage_core::{
    HistoryArchiveCopyCatalog, HistoryArchiveRetrievalInventory, HistoryArchiveSourceRetirement,
};

#[derive(QueryableByName)]
struct Pins {
    #[diesel(sql_type=Nullable<BigInt>)]
    generation: Option<i64>,
    #[diesel(sql_type=Nullable<Text>)]
    catalog: Option<String>,
    #[diesel(sql_type=Nullable<Binary>)]
    packed: Option<Vec<u8>>,
    #[diesel(sql_type=Jsonb)]
    locations: Value,
    #[diesel(sql_type=Jsonb)]
    reclaimed: Value,
    #[diesel(sql_type=Jsonb)]
    migration_outputs: Value,
    #[diesel(sql_type=Array<Binary>)]
    pending: Vec<Vec<u8>>,
    #[diesel(sql_type=Array<SqlUuid>)]
    source_captures: Vec<Uuid>,
    #[diesel(sql_type=Array<SqlUuid>)]
    result_copies: Vec<Uuid>,
    #[diesel(sql_type=Nullable<Jsonb>)]
    settled_handoff: Option<Value>,
    #[diesel(sql_type=Nullable<SqlUuid>)]
    removing_publication: Option<Uuid>,
    #[diesel(sql_type=Bool)]
    authorization_retained: bool,
    #[diesel(sql_type=Nullable<Timestamptz>)]
    source_retired_at: Option<DateTime<Utc>>,
    #[diesel(sql_type=Nullable<Jsonb>)]
    retirement_policy: Option<Value>,
}

#[derive(Default)]
struct InventorySnapshot {
    catalog: Option<HistoryArchiveCopyCatalog>,
    retrievals: Option<HistoryArchiveRetrievalInventory>,
}

/// Read the bounded provider ledger once per snapshot. A shared attempt survives
/// removal of its last capture, so its immutable source is the join key.
async fn retrieval_inventory_on(
    connection: &mut PostgresConnection,
) -> Result<HistoryArchiveRetrievalInventory, PostgresStorageError> {
    #[derive(QueryableByName)]
    struct Attempt {
        #[diesel(sql_type=Jsonb)]
        source: Value,
        #[diesel(sql_type=SqlUuid)]
        id: Uuid,
    }
    let attempts = sql_query(
        "SELECT location->'identity' AS source, id
        FROM hubuum_control.archive_retrieval_attempts LIMIT $1",
    )
    .bind::<Integer, _>((HistoryArchiveRetrievalInventory::MAX_ATTEMPTS + 1) as i32)
    .load::<Attempt>(connection)
    .await?;
    let attempts = attempts
        .into_iter()
        .map(|attempt| serde_json::from_value(attempt.source).map(|source| (source, attempt.id)))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| {
            PostgresStorageError::invalid_persisted_value("archive retrieval source", error)
        })?;
    Ok(HistoryArchiveRetrievalInventory::from_attempts(attempts)?)
}

/// Probe only the physical locations in this observation. Pins outlive their read
/// deadline until reclaim commits, and can belong to a different logical version.
async fn segment_readers_on(
    connection: &mut PostgresConnection,
    inventory: HistoryArchiveCopyHistory,
) -> Result<HistoryArchiveCopyHistory, PostgresStorageError> {
    #[derive(QueryableByName)]
    struct Reader {
        #[diesel(sql_type=SqlUuid)]
        id: Uuid,
        #[diesel(sql_type=Jsonb)]
        source: Value,
    }
    let locations: Vec<_> = inventory
        .locations()
        .iter()
        .map(ArtifactReference::identity)
        .collect();
    let readers = sql_query(
        "SELECT c.id, requested.source FROM jsonb_array_elements($1) AS requested(source)
         CROSS JOIN LATERAL (
           SELECT id FROM hubuum_control.history_archive_captures
           WHERE material #>> '{archive,location,identity,artifact}' IS NOT NULL
             AND (material #>> '{archive,location,identity,artifact}')::uuid = (requested.source->>'artifact')::uuid
             AND (material #>> '{archive,location,identity,attempt}')::uuid = (requested.source->>'attempt')::uuid
             AND (material #>> '{archive,location,identity,destination}')::uuid = (requested.source->>'destination')::uuid
             AND (material #>> '{archive,location,identity,version}')::uuid = (requested.source->>'version')::uuid
           LIMIT $2
         ) c LIMIT $2",
    )
    .bind::<Jsonb, _>(json(&locations, HISTORY_ARCHIVE_CATALOG_BYTES)?)
    .bind::<Integer, _>((HISTORY_ARCHIVE_MAX_CAPTURES + 1) as i32)
    .load::<Reader>(connection).await?;
    let pins = readers
        .into_iter()
        .map(|reader| serde_json::from_value(reader.source).map(|source| (reader.id, source)))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| {
            PostgresStorageError::invalid_persisted_value("archive reader source", error)
        })?;
    Ok(inventory.with_segment_readers(pins)?)
}

pub(in crate::backend) async fn read_on(
    connection: &mut PostgresConnection,
    target: StorageRecordIdentity,
    fence: ApplicationFence,
) -> Result<HistoryArchiveCopyHistory, PostgresStorageError> {
    read_target(connection, target, fence, &mut InventorySnapshot::default()).await
}

/// The caller holds one repeatable-read snapshot for this whole operation.
pub(in crate::backend) async fn read_rewrite_inventory(
    connection: &mut PostgresConnection,
    targets: &HistoryArchiveRewriteTargets,
    fence: ApplicationFence,
) -> Result<HistoryArchiveRewriteInventory, PostgresStorageError> {
    let mut snapshot = InventorySnapshot::default();
    let mut scan = targets.begin_inventory(fence);
    while let Some(target) = scan.next_target() {
        #[cfg(feature = "integration-test-support")]
        let first = snapshot.catalog.is_none();
        scan.record(read_target(connection, target, fence, &mut snapshot).await?)?;
        #[cfg(feature = "integration-test-support")]
        if first && scan.next_target().is_some() {
            crate::reach_fault_point(
                crate::PostgresFaultPoint::ArchiveInventoryAfterFirstTarget,
                Some(connection),
            )
            .await?;
        }
    }
    Ok(scan.finish()?)
}

async fn read_target(
    connection: &mut PostgresConnection,
    target: StorageRecordIdentity,
    fence: ApplicationFence,
    snapshot: &mut InventorySnapshot,
) -> Result<HistoryArchiveCopyHistory, PostgresStorageError> {
    // Read protected catalog and history rows under one MVCC snapshot, including when
    // no runtime owner is available during recovery.
    let load_catalog = snapshot
        .catalog
        .as_ref()
        .is_none_or(|catalog| catalog.resource() != target.resource());
    let row = sql_query(
        "WITH image AS MATERIALIZED (SELECT public.hubuum_application_control_read() AS control),
              pins AS (SELECT CASE WHEN octet_length((material #> '{archive,location}')::text) <= 1024
                                   THEN material #> '{archive,location}' END AS location
                       FROM hubuum_control.history_archive_captures
                       WHERE material #>> '{archive,identity,version}' IS NOT NULL
                         AND (material #>> '{archive,identity,resource}')::uuid = $1
                         AND (material #>> '{archive,identity,version}')::uuid = $2
                       LIMIT $5),
              migrations AS MATERIALIZED (
                  SELECT intent_digest, published_reference FROM hubuum_control.history_warm_migration_attempts
                  WHERE resource=$1 AND $2=ANY(versions) LIMIT $5
              ),
              reclaimed AS (
                  SELECT artifact, attempt, destination, object_version, manifest_digest
                  FROM hubuum_control.history_archive_reclaimed_pins
                  WHERE resource=$1 AND version=$2 LIMIT $5
              )
         SELECT c.generation, CASE WHEN $7 THEN c.material::text END AS catalog,
                CASE WHEN $7 THEN c.packed END AS packed,
                COALESCE((SELECT jsonb_agg(location) FROM pins),'[]'::jsonb) AS locations,
                COALESCE((SELECT jsonb_agg(jsonb_build_object(
                    'identity', jsonb_build_object('artifact',artifact,'attempt',attempt,
                        'destination',destination,'version',object_version),
                    'manifest_digest', ARRAY(SELECT get_byte(manifest_digest,i) FROM generate_series(0,31) i)
                )) FROM reclaimed),'[]'::jsonb) AS reclaimed,
                COALESCE((SELECT jsonb_agg(jsonb_build_array(published_reference,
                    ARRAY(SELECT get_byte(intent_digest,i) FROM generate_series(0,31) i)))
                    FROM migrations WHERE published_reference IS NOT NULL),'[]'::jsonb) AS migration_outputs,
                ARRAY(SELECT pg_catalog.sha256(a.request_commitment || a.intent_commitment)
                      FROM hubuum_control.history_archive_publication_claims a
                      CROSS JOIN LATERAL jsonb_to_record(pg_catalog.convert_from(a.material,'UTF8')::jsonb -> 'identity')
                           AS member(resource uuid, version uuid)
                      WHERE member.resource=$1 AND member.version=$2
                      UNION ALL SELECT intent_digest FROM migrations
                      LIMIT $6) AS pending,
                ARRAY(SELECT r.artifact_id FROM public.artifact_task_owners r
                      WHERE r.archive_resource=$1 AND r.archive_version=$2
                      ORDER BY r.artifact_id LIMIT $5) AS result_copies,
                ARRAY(SELECT input.id FROM hubuum_control.history_archive_captures input
                      WHERE input.material #>> '{authorization,identity,version}' IS NOT NULL
                        AND (input.material #>> '{authorization,identity,resource}')::uuid = $1
                        AND (input.material #>> '{authorization,identity,version}')::uuid = $2
                      LIMIT $5) AS source_captures,
                latest.record AS settled_handoff, r.publication_id AS removing_publication,
                r.retired_at AS source_retired_at, r.policy AS retirement_policy, s.publication_id IS NOT NULL AS authorization_retained
         FROM image LEFT JOIN hubuum_control.history_archive_catalogs c ON c.resource=$1
         LEFT JOIN LATERAL (
             SELECT h.record FROM hubuum_control.history_archive_reconciled_handoffs h
             WHERE (h.record #>> '{manifest,identity,resource}')::uuid=$1
               AND (h.record #>> '{manifest,identity,version}')::uuid=$2
             ORDER BY (h.record->>'generation')::bigint DESC, h.publication_id DESC LIMIT 1
         ) latest ON true
         LEFT JOIN hubuum_control.history_archive_retired_sources s
           ON s.resource_uuid=$1 AND s.version_uuid=$2
         LEFT JOIN hubuum_control.history_archive_source_retirements r
           ON r.publication_id=COALESCE(s.publication_id, (
               SELECT p.publication_id FROM hubuum_control.history_archive_source_retirements p
               WHERE p.resource_uuid=$1 AND p.version_uuid=$2
               ORDER BY p.retired_at DESC, p.publication_id DESC LIMIT 1))
         WHERE (control->>'incarnation')::uuid=$3 AND (control->>'revision')::bigint=$4",
    )
    .bind::<SqlUuid, _>(Uuid::from_bytes(*target.resource().as_bytes()))
    .bind::<SqlUuid, _>(Uuid::from_bytes(*target.version().as_bytes()))
    .bind::<SqlUuid, _>(fence.incarnation())
    .bind::<BigInt, _>(fence.revision())
    .bind::<Integer, _>((HISTORY_ARCHIVE_MAX_CAPTURES + 1) as i32)
    .bind::<Integer, _>((HistoryPublicationRegistry::MAX_OWNERS + 1) as i32)
    .bind::<Bool, _>(load_catalog)
    .get_result::<Pins>(connection)
    .await.optional()?
    .ok_or_else(|| PostgresStorageError::conflict("Archive pin observation fence changed"))?;
    if load_catalog {
        let catalog = match (
            row.generation,
            row.catalog.as_deref(),
            row.packed.as_deref(),
        ) {
            (None, None, None) => HistoryArchiveCatalog::empty(target.resource()),
            (Some(_), material, packed) => {
                catalog::decode_catalog(target.resource(), material, packed)?
            }
            _ => {
                return Err(PostgresStorageError::database(
                    "Missing archive catalog generation",
                ));
            }
        };
        snapshot.catalog = Some(HistoryArchiveCopyCatalog::new(&catalog));
    }
    let catalog = snapshot
        .catalog
        .as_ref()
        .expect("catalog loaded for this resource");
    if catalog.generation().value() != row.generation.unwrap_or(0) {
        return Err(PostgresStorageError::database(
            "Archive catalog generation mismatch",
        ));
    }
    let locations = |value| {
        serde_json::from_value::<Vec<ArtifactReference>>(value).map_err(|error| {
            PostgresStorageError::invalid_persisted_value("archive pin location", error)
        })
    };
    let pending = row
        .pending
        .into_iter()
        .map(|digest| {
            digest.try_into().map_err(|_| {
                PostgresStorageError::database("Invalid pending archive publication commitment")
            })
        })
        .collect::<Result<Vec<[u8; 32]>, _>>()?;
    let result_copies = row
        .result_copies
        .into_iter()
        .map(|id| {
            ArtifactId::from_bytes(*id.as_bytes()).map_err(|error| {
                PostgresStorageError::invalid_persisted_value("archive result artifact", error)
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let settled = row
        .settled_handoff
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| {
            PostgresStorageError::invalid_persisted_value("archive handoff evidence", error)
        })?;
    let outputs: Vec<(ArtifactReference, [u8; 32])> = serde_json::from_value(row.migration_outputs)
        .map_err(|error| {
            PostgresStorageError::invalid_persisted_value("verified migration output", error)
        })?;
    let mut inventory = HistoryArchiveCopyHistory::from_copy_catalog(
        target,
        fence,
        catalog,
        locations(row.locations)?,
        locations(row.reclaimed)?
            .into_iter()
            .chain(outputs.iter().map(|(reference, _)| reference.clone())),
        pending,
    )?
    .with_source_captures(row.source_captures)?
    .with_result_copies(result_copies)?
    .with_settled_handoff(settled.as_ref())?;
    for (reference, digest) in outputs {
        inventory = inventory.with_settled_artifact(reference, digest)?;
    }
    let inventory = if inventory.locations().is_empty() {
        inventory
    } else {
        let retrievals = match &mut snapshot.retrievals {
            Some(existing) => existing,
            slot @ None => slot.insert(retrieval_inventory_on(connection).await?),
        };
        segment_readers_on(connection, inventory.with_retrieval_inventory(retrievals)).await?
    };
    match (
        row.removing_publication,
        row.source_retired_at,
        row.retirement_policy,
        row.authorization_retained,
    ) {
        (Some(publication), Some(at), Some(policy), retained) => Ok(inventory
            .with_source_retirement(HistoryArchiveSourceRetirement::new(
                publication,
                at,
                serde_json::from_value(policy).map_err(|error| {
                    PostgresStorageError::invalid_persisted_value(
                        "archive retirement policy",
                        error,
                    )
                })?,
                retained,
            )?)),
        (None, None, None, false) => Ok(inventory),
        _ => Err(PostgresStorageError::database(
            "Incomplete archive source retirement",
        )),
    }
}

pub(super) async fn record_displacements(
    connection: &mut PostgresConnection,
    catalog: &HistoryArchiveCatalog,
    displaced: &[(VersionIdentity, ArtifactReference)],
    permit: &StorageExecutionPermit,
) -> Result<(), PostgresStorageError> {
    let recorded = fenced!(
        sql_query("SELECT public.hubuum_history_archive_record_displacements($1,$2,$3,$4,$5,$6,$7) AS allowed")
            .bind::<SqlUuid,_>(Uuid::from_bytes(*catalog.resource().as_bytes()))
            .bind::<BigInt,_>(catalog.generation().value())
            .bind::<Jsonb,_>(json(&displaced, HISTORY_ARCHIVE_BATCH_BYTES)?),
        permit
    ).get_result::<Allowed>(connection).await?;
    if !recorded.allowed {
        return Err(PostgresStorageError::conflict(
            "Archive catalog displacement generation changed",
        ));
    }
    Ok(())
}
