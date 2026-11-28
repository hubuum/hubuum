use super::*;
use diesel::OptionalExtension;
use diesel::sql_types::{Array, Integer};
use hubuum_storage_core::artifacts::ArtifactReference;

#[derive(QueryableByName)]
struct Pins {
    #[diesel(sql_type=Nullable<BigInt>)]
    generation: Option<i64>,
    #[diesel(sql_type=Nullable<Text>)]
    catalog: Option<String>,
    #[diesel(sql_type=Jsonb)]
    locations: Value,
    #[diesel(sql_type=Jsonb)]
    reclaimed: Value,
    #[diesel(sql_type=Array<Binary>)]
    pending: Vec<Vec<u8>>,
}

pub(super) async fn read_on(
    connection: &mut PostgresConnection,
    target: StorageRecordIdentity,
    fence: ApplicationFence,
) -> Result<HistoryArchiveCopyHistory, PostgresStorageError> {
    // Read protected catalog and history rows under one MVCC snapshot, including when
    // no runtime owner is available during recovery.
    let row = sql_query(
        "WITH image AS MATERIALIZED (SELECT public.hubuum_application_control_read() AS control),
              pins AS (SELECT CASE WHEN octet_length((material #> '{archive,location}')::text) <= 1024
                                   THEN material #> '{archive,location}' END AS location
                       FROM hubuum_control.history_archive_captures
                       WHERE material #>> '{archive,identity,resource}' = $1
                         AND material #>> '{archive,identity,version}' = $2
                       LIMIT $5),
              reclaimed AS (
                  SELECT artifact, attempt, destination, object_version, manifest_digest
                  FROM hubuum_control.history_archive_reclaimed_pins
                  WHERE resource=CAST($1::text AS uuid) AND version=CAST($2::text AS uuid) LIMIT $5
              )
         SELECT c.generation, c.material::text AS catalog,
                COALESCE((SELECT jsonb_agg(location) FROM pins),'[]'::jsonb) AS locations,
                COALESCE((SELECT jsonb_agg(jsonb_build_object(
                    'identity', jsonb_build_object('artifact',artifact,'attempt',attempt,
                        'destination',destination,'version',object_version),
                    'manifest_digest', ARRAY(SELECT get_byte(manifest_digest,i) FROM generate_series(0,31) i)
                )) FROM reclaimed),'[]'::jsonb) AS reclaimed,
                ARRAY(SELECT pg_catalog.sha256(a.request_commitment || a.intent_commitment)
                      FROM hubuum_control.history_archive_publication_claims a
                      WHERE (pg_catalog.convert_from(a.material,'UTF8')::jsonb -> 'identity')
                            = jsonb_build_object('resource',$1::text,'version',$2::text)
                      LIMIT $6) AS pending
         FROM image LEFT JOIN hubuum_control.history_archive_catalogs c ON c.resource=CAST($1::text AS uuid)
         WHERE control->>'incarnation'=$3 AND (control->>'revision')::bigint=$4",
    )
    .bind::<Text, _>(Uuid::from_bytes(*target.resource().as_bytes()).to_string())
    .bind::<Text, _>(Uuid::from_bytes(*target.version().as_bytes()).to_string())
    .bind::<Text, _>(fence.incarnation().to_string())
    .bind::<BigInt, _>(fence.revision())
    .bind::<Integer, _>((HISTORY_ARCHIVE_MAX_CAPTURES + 1) as i32)
    .bind::<Integer, _>((HistoryPublicationRegistry::MAX_OWNERS + 1) as i32)
    .get_result::<Pins>(connection)
    .await.optional()?
    .ok_or_else(|| PostgresStorageError::conflict("Archive pin observation fence changed"))?;
    let catalog = match (row.generation, row.catalog) {
        (None, None) => HistoryArchiveCatalog::empty(target.resource()),
        (Some(generation), Some(raw)) => {
            let catalog: HistoryArchiveCatalog = decode(&raw)?;
            if catalog.generation().value() != generation || catalog.resource() != target.resource()
            {
                return Err(PostgresStorageError::database(
                    "Archive catalog identity or generation mismatch",
                ));
            }
            catalog
        }
        _ => {
            return Err(PostgresStorageError::database(
                "Missing archive catalog representation",
            ));
        }
    };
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
    Ok(HistoryArchiveCopyHistory::from_sources(
        target,
        fence,
        &catalog,
        locations(row.locations)?,
        locations(row.reclaimed)?,
        pending,
    )?)
}

pub(super) async fn record_displacements(
    connection: &mut PostgresConnection,
    publication: &HistoryArchiveCatalogUpdate,
    permit: &StorageExecutionPermit,
) -> Result<(), PostgresStorageError> {
    let catalog = publication.catalog();
    let recorded = fenced!(
        sql_query("SELECT public.hubuum_history_archive_record_displacements($1,$2,$3,$4,$5,$6,$7) AS allowed")
            .bind::<SqlUuid,_>(Uuid::from_bytes(*catalog.resource().as_bytes()))
            .bind::<BigInt,_>(catalog.generation().value())
            .bind::<Jsonb,_>(json(&publication.displaced(), HISTORY_ARCHIVE_BATCH_BYTES)?),
        permit
    ).get_result::<Allowed>(connection).await?;
    if !recorded.allowed {
        return Err(PostgresStorageError::conflict(
            "Archive catalog displacement generation changed",
        ));
    }
    Ok(())
}
