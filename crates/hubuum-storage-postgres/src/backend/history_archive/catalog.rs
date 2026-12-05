//! Native catalog persistence. Old rows retain their logical JSON representation.
use diesel::sql_types::{BigInt, Binary, Bool, Integer, Jsonb, Nullable, Text, Uuid as SqlUuid};
use diesel::{OptionalExtension, QueryableByName, sql_query};
use diesel_async::RunQueryDsl;
use hubuum_domain::ResourceIdentity;
use hubuum_storage_core::{
    ArchiveErasureDecision, HISTORY_ARCHIVE_BATCH_BYTES, HISTORY_ARCHIVE_CATALOG_BYTES,
    HistoryArchiveCatalog, HistoryArchiveCatalogGeneration, StorageExecutionPermit,
};
use std::collections::BTreeSet;
use uuid::Uuid;

use super::{Allowed, decode, json, packed};
use crate::{PostgresConnection, PostgresStorageError};

#[derive(QueryableByName)]
struct CatalogRow {
    #[diesel(sql_type = Nullable<Text>)]
    material: Option<String>,
    #[diesel(sql_type = Nullable<Binary>)]
    packed: Option<Vec<u8>>,
}

pub(super) async fn load(
    connection: &mut PostgresConnection,
    resource: ResourceIdentity,
    locked: bool,
    permit: &StorageExecutionPermit,
) -> Result<HistoryArchiveCatalog, PostgresStorageError> {
    let row = fenced!(
        sql_query("SELECT material::text, packed FROM public.hubuum_history_archive_catalog_fetch($1,$2,$3,$4,$5,$6)")
            .bind::<SqlUuid,_>(Uuid::from_bytes(*resource.as_bytes()))
            .bind::<Bool,_>(locked),
        permit
    ).get_result::<CatalogRow>(connection).await.optional()?;
    let Some(row) = row else {
        return Ok(HistoryArchiveCatalog::empty(resource));
    };
    decode_catalog(resource, row.material.as_deref(), row.packed.as_deref())
}

pub(super) fn decode_catalog(
    resource: ResourceIdentity,
    material: Option<&str>,
    encoded: Option<&[u8]>,
) -> Result<HistoryArchiveCatalog, PostgresStorageError> {
    let catalog: HistoryArchiveCatalog = match (material, encoded) {
        (Some(raw), None) => decode(raw)?,
        (None, Some(bytes)) => packed::decode(bytes)?,
        _ => {
            return Err(PostgresStorageError::database(
                "Invalid history catalog representation",
            ));
        }
    };
    if catalog.resource() != resource {
        return Err(PostgresStorageError::database("Catalog resource mismatch"));
    }
    Ok(catalog)
}

type CatalogMaterial = (Option<serde_json::Value>, Option<Vec<u8>>, Option<i32>);

fn encode_catalog(
    catalog: &HistoryArchiveCatalog,
) -> Result<CatalogMaterial, PostgresStorageError> {
    // The packed SQL representation requires at least one version. Preserve the
    // catalog generation in JSON when erasure withdraws the last descriptor.
    if !catalog.versions().is_empty() {
        let encoded = packed::encode(catalog)?;
        if encoded.len() <= HISTORY_ARCHIVE_CATALOG_BYTES {
            return Ok((None, Some(encoded), Some(catalog.versions().len() as i32)));
        }
    }
    Ok((
        Some(json(catalog, HISTORY_ARCHIVE_CATALOG_BYTES)?),
        None,
        None,
    ))
}

pub(super) async fn store(
    connection: &mut PostgresConnection,
    catalog: &HistoryArchiveCatalog,
    expected: HistoryArchiveCatalogGeneration,
    permit: &StorageExecutionPermit,
) -> Result<(), PostgresStorageError> {
    let (raw, bytes, count) = encode_catalog(catalog)?;
    let saved = fenced!(
        sql_query("SELECT public.hubuum_history_archive_catalog_store($1,$2,$3,$4,$5,$6,$7,$8,$9) AS allowed")
            .bind::<SqlUuid,_>(Uuid::from_bytes(*catalog.resource().as_bytes()))
            .bind::<BigInt,_>(expected.value())
            .bind::<Nullable<Jsonb>,_>(raw)
            .bind::<Nullable<Binary>,_>(bytes)
            .bind::<Nullable<Integer>,_>(count),
        permit
    ).get_result::<Allowed>(connection).await?;
    if !saved.allowed {
        return Err(PostgresStorageError::conflict("Catalog generation changed"));
    }
    Ok(())
}

pub(in crate::backend) async fn load_protected_catalog(
    connection: &mut PostgresConnection,
    resource: ResourceIdentity,
) -> Result<HistoryArchiveCatalog, PostgresStorageError> {
    read_protected_catalog(connection, resource, true).await
}

pub(super) async fn read_protected_catalog(
    connection: &mut PostgresConnection,
    resource: ResourceIdentity,
    for_update: bool,
) -> Result<HistoryArchiveCatalog, PostgresStorageError> {
    let id = Uuid::from_bytes(*resource.as_bytes());
    let mut query = sql_query("SELECT material::text, packed FROM hubuum_control.history_archive_catalogs WHERE resource=$1").into_boxed();
    if for_update {
        query = query.sql(" FOR UPDATE");
    }
    let row = query
        .bind::<SqlUuid, _>(id)
        .get_result::<CatalogRow>(connection)
        .await
        .optional()?;
    match row {
        Some(row) => decode_catalog(resource, row.material.as_deref(), row.packed.as_deref()),
        None => Ok(HistoryArchiveCatalog::empty(resource)),
    }
}

pub(in crate::backend) async fn store_protected_catalog(
    connection: &mut PostgresConnection,
    expected: HistoryArchiveCatalogGeneration,
    update: &hubuum_storage_core::HistoryArchiveCatalogUpdate,
) -> Result<(), PostgresStorageError> {
    let id = Uuid::from_bytes(*update.catalog().resource().as_bytes());
    let next = update.catalog();
    let (material, packed, count) = encode_catalog(next)?;
    let updated = sql_query("UPDATE hubuum_control.history_archive_catalogs SET generation=$1, material=$2, packed=$3, version_count=$4 WHERE resource=$5 AND generation=$6")
            .bind::<BigInt,_>(next.generation().value()).bind::<Nullable<Jsonb>,_>(material)
            .bind::<Nullable<Binary>,_>(packed).bind::<Nullable<Integer>,_>(count)
            .bind::<SqlUuid,_>(id).bind::<BigInt,_>(expected.value())
            .execute(connection).await?;
    if updated != 1 {
        return Err(PostgresStorageError::conflict(
            "Catalog generation changed during erasure",
        ));
    }
    // Share the existing runtime writer's displacement checks and durable pins.
    let accounted =
        sql_query("SELECT hubuum_control.record_archive_displacements($1,$2,$3) AS allowed")
            .bind::<SqlUuid, _>(id)
            .bind::<BigInt, _>(next.generation().value())
            .bind::<Jsonb, _>(json(&update.displaced(), HISTORY_ARCHIVE_BATCH_BYTES)?)
            .get_result::<Allowed>(connection)
            .await?;
    if !accounted.allowed {
        return Err(PostgresStorageError::conflict(
            "Archive withdrawal could not retain its physical obligations",
        ));
    }
    Ok(())
}

/// The control transaction owns the deletion authority, lifecycle authority and
/// archive inventory locks. Quarantined operator work has no runtime permit.
pub(in crate::backend) async fn withdraw_protected_catalogs(
    connection: &mut PostgresConnection,
    decision: &ArchiveErasureDecision,
) -> Result<usize, PostgresStorageError> {
    let resources: BTreeSet<_> = decision
        .targets()
        .iter()
        .map(|target| target.resource())
        .collect();
    let mut withdrawn = 0;
    for resource in resources {
        let previous = load_protected_catalog(connection, resource).await?;
        let Some(update) = decision.withdraw_from(&previous)? else {
            continue;
        };
        store_protected_catalog(connection, previous.generation(), &update).await?;
        withdrawn += update.displaced().len();
    }
    Ok(withdrawn)
}

#[cfg(all(test, feature = "integration-test-support"))]
mod tests;
