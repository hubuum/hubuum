use super::*;
use diesel::OptionalExtension;

#[derive(QueryableByName)]
struct Retained {
    #[diesel(sql_type=Binary)]
    manifest: Vec<u8>,
    #[diesel(sql_type=Nullable<BigInt>)]
    catalog_generation: Option<i64>,
    #[diesel(sql_type=Nullable<Binary>)]
    verified_manifest_digest: Option<Vec<u8>>,
    #[diesel(sql_type=Binary)]
    encoded_intent: Vec<u8>,
    #[diesel(sql_type=Jsonb)]
    capture: Value,
    #[diesel(sql_type=Jsonb)]
    isolation: Value,
    #[diesel(sql_type=SqlUuid)]
    parent_token: Uuid,
    #[diesel(sql_type=SqlUuid)]
    child_token: Uuid,
}

async fn require_quarantine(
    connection: &mut PostgresConnection,
    request: &HistoryArchiveCleanupRequest,
) -> Result<(), PostgresStorageError> {
    sql_query("SELECT id FROM hubuum_control.deletion_authority WHERE id=1 FOR SHARE")
        .execute(connection)
        .await?;
    sql_query("SELECT id FROM hubuum_control.application_control WHERE id=1 FOR UPDATE")
        .execute(connection)
        .await?;
    let application = crate::backend::deletion_control::read_application_on(connection).await?;
    if application.fence() != request.fence() || application.released_revision().is_some() {
        return Err(PostgresStorageError::unavailable(
            "Offline archive cleanup requires the same quarantined image",
        ));
    }

    Ok(())
}

async fn retained_on(
    connection: &mut PostgresConnection,
    request: &HistoryArchiveCleanupRequest,
    published: bool,
) -> Result<Option<Retained>, PostgresStorageError> {
    // Productive admission takes the application gate first. Exact retirement
    // also takes parent/child locks. Fail promptly on a contending settlement.
    let row = sql_query(
        "SELECT a.material AS manifest, a.catalog_generation, a.verified_manifest_digest, a.encoded_intent, h.material AS capture, p.isolation,
            p.ownership_token AS parent_token, c.ownership_token AS child_token
         FROM hubuum_control.history_archive_publication_claims a
         JOIN hubuum_control.history_publication_owners p
           ON p.id=a.publication_id AND p.ownership_token=a.publication_ownership
         JOIN hubuum_control.history_publication_producers c
           ON c.publication_id=p.id AND c.publication_ownership=p.ownership_token
           AND c.id=a.producer_id AND c.ownership_token=a.producer_ownership
         JOIN hubuum_control.history_archive_captures h ON h.id=a.capture_id
         WHERE p.id=$1 AND (a.catalog_generation IS NOT NULL)=$3 AND p.kind='archive_read' AND p.producer_assigned AND p.producer_count=1
           AND NOT c.retired AND c.publication_claimed AND h.publication_claimed
           AND p.isolation IS NOT NULL AND p.incarnation<>$2
           AND p.runtime_id=(h.material->>'runtime')::uuid
           AND p.incarnation=(h.material #>> '{fence,incarnation}')::uuid
           AND p.deletion_revision=(h.material #>> '{fence,revision}')::bigint
           AND c.id=(h.material #>> '{execution,child}')::uuid
           AND p.id=(h.material #>> '{execution,parent}')::uuid
           AND p.history_revision=(h.material #>> '{execution,history,authority_revision}')::bigint
           AND p.generation=(h.material #>> '{execution,generation}')::bigint
           AND NOT EXISTS (SELECT 1 FROM hubuum_control.runtime_registrations)
           AND NOT EXISTS (SELECT 1 FROM hubuum_control.history_archive_publication_claims other
                           WHERE other.capture_id=h.id AND other.publication_id<>p.id)
         FOR UPDATE OF p,c,a,h NOWAIT",
    )
    .bind::<SqlUuid, _>(request.publication())
    .bind::<SqlUuid, _>(request.fence().incarnation())
    .bind::<Bool, _>(published)
    .get_result::<Retained>(connection)
    .await
    .optional()?;
    Ok(row)
}

impl Retained {
    fn decode(
        &mut self,
        request: &HistoryArchiveCleanupRequest,
    ) -> Result<(HistoryArchivePublicationManifest, HistoryArchiveCapture), PostgresStorageError>
    {
        let invalid =
            || PostgresStorageError::unavailable("Original archive recovery metadata is invalid");
        let domain: RuntimeIsolationDomain =
            serde_json::from_value(self.isolation.take()).map_err(|_| invalid())?;
        if !domain.same_lock(request.isolation()) {
            return Err(invalid());
        }
        let manifest: HistoryArchivePublicationManifest =
            serde_json::from_slice(&self.manifest).map_err(|_| invalid())?;
        if history_archive_encoded_bytes(&manifest, HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES)?
            != self.manifest
        {
            return Err(invalid());
        }
        let capture = serde_json::from_value(self.capture.take()).map_err(|_| invalid())?;
        Ok((manifest, capture))
    }

    fn verified_digest(&self) -> Result<Option<[u8; 32]>, PostgresStorageError> {
        self.verified_manifest_digest
            .as_deref()
            .map(|v| {
                v.try_into().map_err(|_| {
                    PostgresStorageError::unavailable("Invalid archive verification digest")
                })
            })
            .transpose()
    }
}
pub(super) async fn claim_on(
    connection: &mut PostgresConnection,
    request: &HistoryArchiveCleanupRequest,
) -> Result<HistoryArchiveCleanupClaim, PostgresStorageError> {
    require_quarantine(connection, request).await?;
    let mut row = retained_on(connection, request, false)
        .await?
        .ok_or_else(|| {
            PostgresStorageError::unavailable(
                "Original isolated archive claim or capture pin is unavailable",
            )
        })?;
    let (manifest, capture) = row.decode(request)?;
    let digest = row.verified_digest()?;
    let copies = super::pins::read_on(connection, manifest.identity(), request.fence()).await?;
    Ok(HistoryArchiveCleanupClaim::from_retained(
        request,
        manifest,
        &capture,
        row.encoded_intent,
        [row.parent_token, row.child_token],
        digest,
        &copies,
    )?)
}

pub(super) async fn settle_on(
    connection: &mut PostgresConnection,
    settlement: HistoryArchiveCleanupSettlement,
) -> Result<(), PostgresStorageError> {
    let expected = settlement.claim();
    if claim_on(connection, expected.request()).await? != *expected {
        return Err(PostgresStorageError::conflict(
            "Retained archive claim changed before cleanup settlement",
        ));
    }
    release_claim_on(
        connection,
        expected.request().publication(),
        expected.manifest().capture(),
    )
    .await
}

async fn release_claim_on(
    connection: &mut PostgresConnection,
    id: Uuid,
    capture: Uuid,
) -> Result<(), PostgresStorageError> {
    for (query, key) in [
        (
            "DELETE FROM hubuum_control.history_archive_publication_claims WHERE publication_id=$1",
            id,
        ),
        (
            "DELETE FROM hubuum_control.history_publication_producers WHERE publication_id=$1",
            id,
        ),
        (
            "DELETE FROM hubuum_control.history_publication_owners WHERE id=$1",
            id,
        ),
        (
            "UPDATE hubuum_control.history_archive_captures SET publication_claimed=FALSE WHERE id=$1 AND publication_claimed",
            capture,
        ),
    ] {
        if sql_query(query)
            .bind::<SqlUuid, _>(key)
            .execute(connection)
            .await?
            != 1
        {
            return Err(PostgresStorageError::conflict(
                "Archive cleanup settlement lost original ownership",
            ));
        }
    }
    Ok(())
}

#[derive(QueryableByName)]
struct SavedHandoff {
    #[diesel(sql_type=Jsonb)]
    record: Value,
    #[diesel(sql_type=Bool)]
    outstanding: bool,
}

#[derive(QueryableByName)]
struct RecoveryCatalog {
    #[diesel(sql_type=Nullable<Text>)]
    material: Option<String>,
    #[diesel(sql_type=Nullable<Binary>)]
    packed: Option<Vec<u8>>,
    #[diesel(sql_type=BigInt)]
    generation: i64,
    #[diesel(sql_type=Bool)]
    receipt_matches: bool,
}

pub(super) async fn handoff_on(
    connection: &mut PostgresConnection,
    request: &HistoryArchiveCleanupRequest,
) -> Result<HistoryArchiveHandoffStatus, PostgresStorageError> {
    require_quarantine(connection, request).await?;
    let saved = sql_query("SELECT r.record, EXISTS(SELECT 1 FROM hubuum_control.history_archive_publication_claims a WHERE a.publication_id=r.publication_id) AS outstanding
        FROM hubuum_control.history_archive_reconciled_handoffs r WHERE r.publication_id=$1")
        .bind::<SqlUuid,_>(request.publication()).get_result::<SavedHandoff>(connection).await.optional()?;
    if let Some(saved) = saved {
        if saved.outstanding {
            return Err(PostgresStorageError::conflict(
                "Reconciled archive still has an active claim",
            ));
        }
        let record: HistoryArchiveHandoffRecord = serde_json::from_value(saved.record)
            .map_err(|_| PostgresStorageError::unavailable("Invalid reconciled archive handoff"))?;
        record.confirm(request)?;
        return Ok(HistoryArchiveHandoffStatus::Reconciled);
    }
    let Some(mut row) = retained_on(connection, request, true).await? else {
        return Ok(HistoryArchiveHandoffStatus::Unrecorded);
    };
    let (manifest, capture) = row.decode(request)?;
    let resource = Uuid::from_bytes(*manifest.identity().resource().as_bytes());
    let generation = HistoryArchiveCatalogGeneration::try_from(
        row.catalog_generation
            .ok_or_else(|| PostgresStorageError::unavailable("Missing catalog receipt"))?,
    )?;
    let current=sql_query("SELECT c.material::text AS material, c.packed, c.generation,
        (c.generation>a.catalog_generation OR a.catalog_digest=CASE WHEN c.material IS NOT NULL
            THEN sha256(convert_to(c.material::text,'UTF8')) ELSE sha256(c.packed) END) AS receipt_matches
        FROM hubuum_control.history_archive_catalogs c JOIN hubuum_control.history_archive_publication_claims a ON a.publication_id=$1
        WHERE c.resource=$2 FOR SHARE OF c")
        .bind::<SqlUuid,_>(request.publication()).bind::<SqlUuid,_>(resource)
        .get_result::<RecoveryCatalog>(connection).await.optional()?
        .ok_or_else(||PostgresStorageError::conflict("Published catalog is missing"))?;
    let catalog = super::catalog::decode_catalog(
        manifest.identity().resource(),
        current.material.as_deref(),
        current.packed.as_deref(),
    )?;
    if !current.receipt_matches || current.generation != catalog.generation().value() {
        return Err(PostgresStorageError::conflict(
            "Published catalog differs from its committed receipt",
        ));
    }
    let digest = row.verified_digest()?;
    let attempt = HistoryArchiveRecoveryAttempt::from_retained(
        request,
        manifest,
        &capture,
        row.encoded_intent,
        [row.parent_token, row.child_token],
        digest,
    )?;
    let handoff =
        HistoryArchiveRetainedHandoff::from_catalog(attempt, &capture, generation, &catalog)?;
    Ok(HistoryArchiveHandoffStatus::Published(Box::new(handoff)))
}

pub(super) async fn settle_handoff_on(
    connection: &mut PostgresConnection,
    settlement: HistoryArchiveHandoffSettlement,
) -> Result<(), PostgresStorageError> {
    let handoff = settlement.handoff();
    let attempt = handoff.attempt();
    let request = attempt.request();
    let HistoryArchiveHandoffStatus::Published(current) = handoff_on(connection, request).await?
    else {
        return Err(PostgresStorageError::conflict(
            "Original published handoff is unavailable",
        ));
    };
    if *current != *handoff {
        return Err(PostgresStorageError::conflict(
            "Archive handoff changed during verification",
        ));
    }
    let record = HistoryArchiveHandoffRecord::from_settlement(&settlement, Utc::now());
    let written=sql_query("INSERT INTO hubuum_control.history_archive_reconciled_handoffs(publication_id,record,catalog_digest)
        SELECT publication_id,$2,catalog_digest FROM hubuum_control.history_archive_publication_claims
        WHERE publication_id=$1 AND catalog_generation=$3")
        .bind::<SqlUuid,_>(request.publication()).bind::<Jsonb,_>(json(&record,HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES)?)
        .bind::<BigInt,_>(handoff.committed_generation().value()).execute(connection).await?;
    if written != 1 {
        return Err(PostgresStorageError::conflict(
            "Original archive handoff receipt is missing",
        ));
    }
    super::checkpoint_movement_on(
        connection,
        attempt.manifest().movement_task(),
        Some(attempt.manifest().movement_resume_cutoff()),
    )
    .await?;
    release_claim_on(
        connection,
        request.publication(),
        attempt.manifest().capture(),
    )
    .await
}
