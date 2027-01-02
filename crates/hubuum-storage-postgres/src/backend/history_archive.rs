//! Short native catalog/capture transactions; external segment I/O is service-owned.
#[cfg(feature = "integration-test-support")]
pub(crate) mod allocation;
use hubuum_storage_core::{
    HistoryWarmMigrationAttempt, HistoryWarmMigrationAttemptRequest,
    HistoryWarmMigrationPublication,
};
mod cleanup;
mod packed;
mod path;
mod submission;
use super::*;
use crate::PostgresConnection;
use crate::operations::database_now;
use crate::operations::event_record::append_archive_request_event;
use crate::operations::task_execution::require_archive_task_lease;
use chrono::{DateTime, Utc};
use diesel::sql_types::{
    BigInt, Binary, Bool, Integer, Jsonb, Nullable, Text, Timestamptz, Uuid as SqlUuid,
};
use diesel::{OptionalExtension, QueryableByName, sql_query};
use diesel_async::RunQueryDsl;
use hubuum_domain::{PrincipalIdentity, ResourceIdentity, TaskId, TaskIdentity};
use hubuum_storage_core::HistoryArchiveDispatchReceipt;
use hubuum_storage_core::artifacts::DestinationId;
use hubuum_storage_core::history_archive_encoded_size;
use hubuum_storage_core::{HistoryArchiveCatalogWindow, HistoryArchiveCatalogWindowReview};
use hubuum_storage_core::{
    HistoryArchiveKeyResolution, HistoryArchiveReadyResult, HistoryArchiveRetiredPrimary,
    HistoryArchiveRetiredSource, HistoryArchiveSettledPublication, HistoryArchiveSourceReceipt,
    HistoryArchiveSubmissionKey, HistoryWarmArchiveTask,
};
use hubuum_storage_core::{
    HistoryArchiveMovementPolicy, HistoryArchiveMovementTransition, HistoryArchiveTaskOutcome,
    HistoryPolicyRevision, HistoryWarmArchiveReadback,
};
use hubuum_storage_core::{
    HistoryArchiveRefusalCheck, HistoryArchiveTimelineAdmissions, HistoryArchiveTimelineBatch,
};
use hubuum_storage_core::{HistoryExpiryTaskAdmission, HistoryWarmMigrationSubmission};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::num::NonZeroU64;
use uuid::Uuid;

#[derive(QueryableByName)]
struct ObservedMaterial {
    #[diesel(sql_type=Nullable<Text>)]
    material: Option<String>,
    #[diesel(sql_type=Timestamptz)]
    observed_at: DateTime<Utc>,
}
#[derive(QueryableByName)]
struct Allowed {
    #[diesel(sql_type=Bool)]
    allowed: bool,
}
#[derive(QueryableByName)]
struct HandoffReceipt {
    #[diesel(sql_type=Nullable<BigInt>)]
    generation: Option<i64>,
}
#[derive(QueryableByName)]
struct Clock {
    #[diesel(sql_type=Timestamptz)]
    recorded_at: DateTime<Utc>,
}
#[derive(QueryableByName)]
struct Hot {
    #[diesel(sql_type=Nullable<Binary>)]
    description_digest: Option<Vec<u8>>,
    #[diesel(sql_type=Nullable<Integer>)]
    encoded_description_bytes: Option<i32>,
    #[diesel(sql_type=Jsonb)]
    authorization: Value,
    #[diesel(sql_type=Jsonb)]
    material: Value,
    #[diesel(sql_type=Bool)]
    known_empty: bool,
    #[diesel(sql_type=Bool)]
    live: bool,
}

macro_rules! fenced {
    ($query:expr, $permit:expr) => {
        $query
            .bind::<SqlUuid, _>(
                $permit
                    .owner()
                    .ok_or_else(|| {
                        PostgresStorageError::unavailable(
                            "Archive requires a registered Legacy owner",
                        )
                    })?
                    .id(),
            )
            .bind::<SqlUuid, _>($permit.owner().expect("checked owner").ownership_token())
            .bind::<SqlUuid, _>($permit.fence().incarnation())
            .bind::<BigInt, _>($permit.fence().revision())
    };
}
mod destination_review;
mod pins;
use hubuum_storage_core::HistoryArchiveDestinationReview;
macro_rules! archive_execution {
    ($query:expr, $permit:expr) => {{
        let producer = $permit.producer();
        let epoch = producer.parent().epoch();
        let owner = $permit
            .application()
            .owner()
            .expect("validated archive runtime");
        $query
            .bind::<SqlUuid, _>(producer.parent().id())
            .bind::<SqlUuid, _>(producer.parent().ownership_token())
            .bind::<SqlUuid, _>(producer.id())
            .bind::<SqlUuid, _>(producer.ownership_token())
            .bind::<SqlUuid, _>(owner.id())
            .bind::<SqlUuid, _>(owner.ownership_token())
            .bind::<SqlUuid, _>(epoch.history().incarnation())
            .bind::<BigInt, _>(epoch.history().deletion_revision().value() as i64)
            .bind::<BigInt, _>(epoch.history().authority_revision().value() as i64)
            .bind::<BigInt, _>(epoch.generation().value() as i64)
            .bind::<Nullable<Timestamptz>, _>($permit.execution_deadline())
    }};
}

pub(crate) use archive_execution;
mod result;
mod retrieval;
pub(super) mod scheduled;
mod timeline;
pub(super) use catalog::{
    load_protected_catalog, store_protected_catalog, withdraw_protected_catalogs,
};
use hubuum_storage_core::{
    HistoryArchiveRetrievalAccess, HistoryArchiveRetrievalSnapshot, HistoryArchiveTaskReview,
};
use hubuum_storage_core::{
    HistoryArchiveRetrievalAdmission, HistoryArchiveRetrievalObservation,
    HistoryArchiveRetrievalPoll, HistoryArchiveRetrievalRequest,
};
pub(super) use pins::{read_on as read_copy_history_on, read_rewrite_inventory};
pub(crate) use retrieval::resume_on;

fn decode<T: DeserializeOwned>(encoded: &str) -> Result<T, PostgresStorageError> {
    serde_json::from_str(encoded)
        .map_err(|e| PostgresStorageError::invalid_persisted_value("history archive", e))
}
fn json(value: &impl serde::Serialize, max: usize) -> Result<Value, PostgresStorageError> {
    let bytes = history_archive_encoded_bytes(value, max)?;
    serde_json::from_slice(&bytes).map_err(|e| {
        PostgresStorageError::invalid_persisted_value("history archive serialization", e)
    })
}
mod catalog;
pub(crate) async fn store_migration_catalog(
    connection: &mut PostgresConnection,
    expected: HistoryArchiveCatalogGeneration,
    update: &hubuum_storage_core::HistoryArchiveCatalogUpdate,
    permit: &StorageExecutionPermit,
) -> Result<(), PostgresStorageError> {
    catalog::store(connection, update.catalog(), expected, permit).await?;
    pins::record_displacements(connection, update.catalog(), update.displaced(), permit).await
}
pub(crate) use catalog::load as load_archive_catalog;
enum PrimaryProjection<'a> {
    Authorization,
    Payload(Option<&'a HistoryArchiveDescriptor>),
}

async fn resource_available(
    connection: &mut PostgresConnection,
    resource: ResourceIdentity,
) -> Result<bool, PostgresStorageError> {
    Ok(
        sql_query("SELECT public.hubuum_history_archive_resource_available($1) AS allowed")
            .bind::<SqlUuid, _>(Uuid::from_bytes(*resource.as_bytes()))
            .get_result::<Allowed>(connection)
            .await?
            .allowed,
    )
}

async fn select_primary(
    connection: &mut PostgresConnection,
    selection: &HistoryArchiveSelection,
    projection: PrimaryProjection<'_>,
) -> Result<Option<Hot>, PostgresStorageError> {
    if selection.family() != StorageBackupHistorySection::CollectionHistory {
        return Ok(None);
    }
    if !resource_available(connection, selection.resource()).await? {
        return Ok(None);
    }
    let (version, at) = match selection.point() {
        HistoryArchivePoint::Exact { version } => (
            Some(Uuid::from_bytes(*version.as_bytes()).to_string()),
            None,
        ),
        HistoryArchivePoint::AsOf { at } => (None, Some(*at)),
    };
    // One statement snapshot. Limit both candidate count and returned text before
    // allocation in Rust; do not materialize an unbounded history page.
    let projected_version = match projection {
        PrimaryProjection::Payload(Some(entry)) => Some(entry.identity().version().to_string()),
        _ => None,
    };
    let rows = sql_query(include_str!("history_archive/hot.sql"))
        .bind::<Text, _>(Uuid::from_bytes(*selection.resource().as_bytes()).to_string())
        .bind::<Nullable<Text>, _>(version)
        .bind::<Nullable<Timestamptz>, _>(at)
        .bind::<Nullable<Text>, _>(projected_version)
        .bind::<Bool, _>(matches!(projection, PrimaryProjection::Authorization))
        .get_result::<Hot>(connection)
        .await?;
    Ok(rows.live.then_some(rows))
}

async fn hot_on(
    connection: &mut PostgresConnection,
    selection: &HistoryArchiveSelection,
    descriptor: Option<&HistoryArchiveDescriptor>,
) -> Result<HistoryArchiveInput, PostgresStorageError> {
    let Some(rows) = select_primary(
        connection,
        selection,
        PrimaryProjection::Payload(descriptor),
    )
    .await?
    else {
        return Ok(HistoryArchiveInput::Unavailable);
    };
    let encoded: Vec<String> = serde_json::from_value(rows.material)
        .map_err(|e| PostgresStorageError::invalid_persisted_value("history capture", e))?;
    if encoded.len() > 1 {
        return Err(PostgresStorageError::database(
            "Ambiguous collection history intervals",
        ));
    }
    let Some(bytes) = encoded.as_slice().first() else {
        return Ok(if rows.known_empty {
            HistoryArchiveInput::CompleteEmpty
        } else {
            HistoryArchiveInput::Unavailable
        });
    };
    if bytes == "__oversized__" || bytes.len() > HISTORY_ARCHIVE_ROW_BYTES {
        let mut facts: Vec<HistoryArchiveAuthorization> =
            serde_json::from_value(rows.authorization).map_err(|error| {
                PostgresStorageError::invalid_persisted_value("history authorization", error)
            })?;
        return Ok(HistoryArchiveInput::BudgetLimited(facts.pop().ok_or_else(
            || PostgresStorageError::database("Overflow authorization missing"),
        )?));
    }
    let row: HistoryArchiveRow = decode(bytes)?;
    match (rows.description_digest, rows.encoded_description_bytes) {
        (None, None) if !descriptor.is_some_and(|entry| entry.identity() == row.identity()) => {
            Ok(HistoryArchiveInput::Available(row))
        }
        (Some(digest), Some(encoded_bytes)) => {
            let entry = descriptor
                .ok_or_else(|| PostgresStorageError::database("Unexpected primary projection"))?;
            let digest = digest
                .try_into()
                .map_err(|_| PostgresStorageError::database("Invalid description digest"))?;
            let encoded_bytes = usize::try_from(encoded_bytes)
                .map_err(|_| PostgresStorageError::database("Invalid description byte count"))?;
            Ok(entry.observe_primary_description(row, digest, encoded_bytes)?)
        }
        _ => Err(PostgresStorageError::database(
            "Incomplete archive primary projection",
        )),
    }
}
async fn retired_source_on(
    connection: &mut PostgresConnection,
    request: &HistoryArchiveCaptureRequest,
    catalog: &HistoryArchiveCatalog,
    permit: &StorageExecutionPermit,
) -> Result<Option<HistoryArchiveRetiredPrimary>, PostgresStorageError> {
    let Some(member) = request.retained_member(catalog) else {
        return Ok(None);
    };
    #[derive(QueryableByName)]
    struct Retired {
        #[diesel(sql_type=Jsonb)]
        source: Value,
        #[diesel(sql_type=Jsonb)]
        handoff: Value,
        #[diesel(sql_type=SqlUuid)]
        retired_dataset: Uuid,
        #[diesel(sql_type=SqlUuid)]
        active_dataset: Uuid,
    }
    let id = member.identity();
    let result = fenced!(
        sql_query("SELECT source, handoff, retired_dataset, active_dataset FROM public.hubuum_history_archive_retired_source($1,$2,$3,$4,$5,$6)")
            .bind::<SqlUuid,_>(Uuid::from_bytes(*id.resource().as_bytes()))
            .bind::<SqlUuid,_>(Uuid::from_bytes(*id.version().as_bytes())),
        permit
    ).get_result::<Retired>(connection).await.optional()?;
    result
        .map(|row| {
            let source: HistoryArchiveRetiredSource =
                serde_json::from_value(row.source).map_err(|e| {
                    PostgresStorageError::invalid_persisted_value("retired archive source", e)
                })?;
            let handoff: HistoryArchiveSourceReceipt = serde_json::from_value(row.handoff)
                .map_err(|e| {
                    PostgresStorageError::invalid_persisted_value("archive source handoff", e)
                })?;
            let bound = handoff.bind_dataset(row.retired_dataset, row.active_dataset, permit)?;
            Ok(source.observe(&bound, catalog, request.selection(), permit)?)
        })
        .transpose()
}

async fn capture_on(
    connection: &mut PostgresConnection,
    id: Uuid,
    principal: PrincipalIdentity,
    locked: bool,
    permit: &StorageExecutionPermit,
) -> Result<Option<HistoryArchiveCapture>, PostgresStorageError> {
    let material = fenced!(sql_query("SELECT public.hubuum_history_archive_capture_read($1,$2,$3,$4,$5,$6,$7)::text AS material,clock_timestamp() AS observed_at")
        .bind::<SqlUuid,_>(id).bind::<SqlUuid,_>(Uuid::from_bytes(*principal.as_bytes())).bind::<Bool,_>(locked),permit).get_result::<ObservedMaterial>(connection).await?;
    let capture: Option<HistoryArchiveCapture> =
        material.material.as_deref().map(decode).transpose()?;
    if let Some(capture) = &capture {
        capture.validate_access(principal, permit)?;
    }
    Ok(capture.map(|capture| capture.observe_expiry(material.observed_at)))
}
async fn save_on(
    connection: &mut PostgresConnection,
    capture: &HistoryArchiveCapture,
    expected_work: Option<i64>,
    permit: &StorageExecutionPermit,
) -> Result<bool, PostgresStorageError> {
    let saved = fenced!(
        sql_query(
            "SELECT public.hubuum_history_archive_capture_save($1,$2,$3,$4,$5,$6) AS allowed"
        )
        .bind::<Jsonb, _>(json(capture, HISTORY_ARCHIVE_CAPTURE_BYTES)?)
        .bind::<Nullable<BigInt>, _>(expected_work),
        permit
    )
    .get_result::<Allowed>(connection)
    .await?;
    Ok(saved.allowed)
}
async fn record_movement_on(
    connection: &mut PostgresConnection,
    transition: HistoryArchiveMovementTransition<'_>,
) -> Result<(), PostgresStorageError> {
    #[derive(QueryableByName)]
    struct TransitionReceipt {
        #[diesel(sql_type = Timestamptz)]
        recorded_at: DateTime<Utc>,
        #[diesel(sql_type = BigInt)]
        revision: i64,
        #[diesel(sql_type = SqlUuid)]
        policy_id: Uuid,
        #[diesel(sql_type = BigInt)]
        policy_revision: i64,
        #[diesel(sql_type = Nullable<SqlUuid>)]
        review_id: Option<Uuid>,
    }
    let receipt = sql_query(
        "SELECT recorded_at,revision,policy_id,policy_revision,review_id FROM public.hubuum_history_current_archive_movement($1,$2)",
    )
    .bind::<SqlUuid, _>(transition.publication())
    .bind::<Text, _>(transition.name())
    .get_result::<TransitionReceipt>(connection)
    .await
    .optional()?;
    let Some(receipt) = receipt else {
        return Ok(());
    };
    let revision = u64::try_from(receipt.revision)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or_else(|| PostgresStorageError::database("Invalid archive movement revision"))?;
    let policy = HistoryArchiveMovementPolicy::new(
        receipt.policy_id,
        HistoryPolicyRevision::new(
            u64::try_from(receipt.policy_revision)
                .map_err(|_| PostgresStorageError::database("Invalid archive policy revision"))?,
        )?,
        receipt.review_id,
    )?;
    let (event, _) = transition.event(policy, revision, receipt.recorded_at)?;
    append_archive_request_event(connection, event).await?;
    Ok(())
}

// A usable claim is constructed only after the claim transaction commits.
async fn publication_claim_on(
    connection: &mut PostgresConnection,
    request: HistoryArchivePublicationRequest,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<HistoryArchivePublicationRequest, PostgresStorageError> {
    let manifest = request.manifest();
    let capture = capture_on(
        connection,
        manifest.capture(),
        manifest.principal(),
        true,
        permit.application(),
    )
    .await?
    .ok_or_else(|| PostgresStorageError::unavailable("Original archive capture is unavailable"))?;
    let now = sql_query("SELECT clock_timestamp() AS recorded_at")
        .get_result::<Clock>(connection)
        .await?
        .recorded_at;
    request.validate_capture(&capture, permit, now)?;
    let producer = permit.producer();
    let saved = sql_query("SELECT public.hubuum_history_archive_publication_claim($1,$2,$3,$4,$5,$6,$7,$8,$9) AS allowed")
                .bind::<SqlUuid,_>(producer.parent().id())
                .bind::<SqlUuid,_>(producer.parent().ownership_token())
                .bind::<SqlUuid,_>(producer.id())
                .bind::<SqlUuid,_>(producer.ownership_token())
                .bind::<SqlUuid,_>(permit.application().owner().expect("validated original owner").id())
                .bind::<SqlUuid,_>(permit.application().owner().expect("validated original owner").ownership_token())
                    .bind::<Binary, _>(history_archive_encoded_bytes(manifest, HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES)?)
    .bind::<Binary, _>(request.intent().encoded())
                .bind::<Jsonb,_>(json(&capture,HISTORY_ARCHIVE_CAPTURE_BYTES)?)
                .get_result::<Allowed>(connection).await?;
    if !saved.allowed {
        return Err(PostgresStorageError::conflict(
            "Publication claim is unavailable or already assigned",
        ));
    }
    if let Some(transition) = request.movement_started() {
        record_movement_on(connection, transition).await?;
    }
    Ok::<_, PostgresStorageError>(request)
}

async fn checkpoint_on(
    connection: &mut PostgresConnection,
    checkpoint: &HistoryArchiveVerifiedCheckpoint<'_>,
) -> Result<(), PostgresStorageError> {
    let claim = checkpoint.claim();
    let permit = claim.permit();
    let manifest = claim.manifest();
    let capture = capture_on(
        connection,
        manifest.capture(),
        manifest.principal(),
        false,
        permit.application(),
    )
    .await?
    .ok_or_else(|| PostgresStorageError::unavailable("Original archive capture is unavailable"))?;
    let now = sql_query("SELECT clock_timestamp() AS recorded_at")
        .get_result::<Clock>(connection)
        .await?
        .recorded_at;
    manifest.validate_capture(&capture, permit, now)?;
    let producer = permit.producer();
    let owner = permit
        .application()
        .owner()
        .expect("validated original runtime");
    let intent = claim.request().intent();
    let saved = sql_query(
        "SELECT public.hubuum_history_archive_checkpoint($1,$2,$3,$4,$5,$6,$7,$8,$9) AS allowed",
    )
    .bind::<SqlUuid, _>(producer.parent().id())
    .bind::<SqlUuid, _>(producer.parent().ownership_token())
    .bind::<SqlUuid, _>(producer.id())
    .bind::<SqlUuid, _>(producer.ownership_token())
    .bind::<SqlUuid, _>(owner.id())
    .bind::<SqlUuid, _>(owner.ownership_token())
    .bind::<Binary, _>(intent.request_commitment().as_slice())
    .bind::<Binary, _>(intent.digest().as_slice())
    .bind::<Binary, _>(checkpoint.manifest_digest().as_slice())
    .get_result::<Allowed>(connection)
    .await?;
    if !saved.allowed {
        return Err(PostgresStorageError::conflict(
            "Verified archive checkpoint differs or is no longer current",
        ));
    }
    if let Some(transition) = checkpoint.movement_verified() {
        record_movement_on(connection, transition).await?;
    }
    Ok(())
}

macro_rules! archive_claim_query {
    ($query:expr, $permit:expr, $intent:expr, $digest:expr) => {{
        let producer = $permit.producer();
        let owner = $permit
            .application()
            .owner()
            .expect("validated original runtime");
        $query
            .bind::<SqlUuid, _>(producer.parent().id())
            .bind::<SqlUuid, _>(producer.parent().ownership_token())
            .bind::<SqlUuid, _>(producer.id())
            .bind::<SqlUuid, _>(producer.ownership_token())
            .bind::<SqlUuid, _>(owner.id())
            .bind::<SqlUuid, _>(owner.ownership_token())
            .bind::<Binary, _>($intent.request_commitment().as_slice())
            .bind::<Binary, _>($intent.digest().as_slice())
            .bind::<Binary, _>($digest.as_slice())
    }};
}

async fn recorded_generation_on(
    connection: &mut PostgresConnection,
    permit: &HistoryArchiveExecutionPermit,
    intent: &HistoryArchiveEncodedArtifactIntent,
    digest: &[u8; 32],
) -> Result<HistoryArchiveCatalogGeneration, PostgresStorageError> {
    let receipt = archive_claim_query!(
        sql_query("SELECT public.hubuum_history_archive_handoff_receipt($1,$2,$3,$4,$5,$6,$7,$8,$9) AS generation"),
        permit, intent, digest
    ).get_result::<HandoffReceipt>(connection).await?;
    let recorded = receipt.generation.ok_or_else(|| {
        PostgresStorageError::conflict("Original verified archive handoff is unavailable")
    })?;
    Ok(recorded.try_into()?)
}

async fn handoff_catalog_on(
    connection: &mut PostgresConnection,
    permit: &HistoryArchiveExecutionPermit,
    manifest: &HistoryArchivePublicationManifest,
    descriptor: &HistoryArchiveDescriptor,
) -> Result<HistoryArchiveCatalog, PostgresStorageError> {
    let resource = manifest.identity().resource();
    let catalog = catalog::load(connection, resource, true, permit.application()).await?;
    let capture = capture_on(
        connection,
        manifest.capture(),
        manifest.principal(),
        false,
        permit.application(),
    )
    .await?
    .ok_or_else(|| PostgresStorageError::unavailable("Original archive capture is unavailable"))?;
    let now = sql_query("SELECT clock_timestamp() AS recorded_at")
        .get_result::<Clock>(connection)
        .await?
        .recorded_at;
    manifest.validate_capture(&capture, permit, now)?;
    let selection = HistoryArchiveSelection::new(
        StorageBackupHistorySection::CollectionHistory,
        resource,
        HistoryArchivePoint::Exact {
            version: manifest.identity().version(),
        },
    );
    let HistoryArchiveInput::Available(row) = hot_on(connection, &selection, None).await? else {
        return Err(PostgresStorageError::conflict(
            "Archive handoff requires the exact retained primary version",
        ));
    };
    if !descriptor.matches_row(&row)? {
        return Err(PostgresStorageError::conflict(
            "Archive handoff differs from the retained primary version",
        ));
    }
    Ok(catalog)
}

async fn checkpoint_movement_on(
    connection: &mut PostgresConnection,
    movement: Option<(TaskId, TaskIdentity, &HistoryWarmArchiveTask)>,
    recovery_cutoff: Option<DateTime<Utc>>,
) -> Result<(), PostgresStorageError> {
    let Some((id, run, work)) = movement else {
        return Ok(());
    };
    let checkpoint = work.publication_checkpoint()?;
    let updated = sql_query(
        "UPDATE public.tasks SET task_checkpoint=$1,
            execution_deadline_at=least(execution_deadline_at,$5::timestamptz AT TIME ZONE 'UTC')
        WHERE id=$2
        AND logical_identity #>> '{subject,identity,identity}'=$3 AND kind='history_expiry'
        AND request_payload=$4 AND status IN ('queued','validating','running','waiting')
        AND attempt_count>0 AND started_at IS NOT NULL AND execution_deadline_at IS NOT NULL
        AND (task_checkpoint IS NULL OR task_checkpoint=$1)",
    )
    .bind::<Text, _>(checkpoint.encoded())
    .bind::<Integer, _>(id.id())
    .bind::<Text, _>(Uuid::from_bytes(*run.as_bytes()).to_string())
    .bind::<Jsonb, _>(work.queue_payload()?)
    .bind::<Nullable<Timestamptz>, _>(recovery_cutoff)
    .execute(connection)
    .await?;
    if recovery_cutoff.is_none() && updated != 1 {
        return Err(PostgresStorageError::conflict(
            "Warm archive task no longer owns its publication checkpoint",
        ));
    }
    Ok(())
}

pub(crate) async fn has_catalogued_version(
    connection: &mut PostgresConnection,
    target: StorageRecordIdentity,
    permit: &StorageExecutionPermit,
) -> Result<bool, PostgresStorageError> {
    Ok(catalog::load(connection, target.resource(), true, permit)
        .await?
        .versions()
        .iter()
        .any(|v| v.identity() == target))
}

pub(crate) async fn require_publishable_warm_source(
    connection: &mut PostgresConnection,
    target: StorageRecordIdentity,
) -> Result<(), PostgresStorageError> {
    let selection = HistoryArchiveSelection::new(
        StorageBackupHistorySection::CollectionHistory,
        target.resource(),
        HistoryArchivePoint::Exact {
            version: target.version(),
        },
    );
    match hot_on(connection, &selection, None).await? {
        HistoryArchiveInput::Available(_) => Ok(()),
        _ => Err(PostgresStorageError::conflict(
            "Warm archive source is unavailable within publication limits",
        )),
    }
}

#[derive(QueryableByName)]
struct ClosedMember {
    #[diesel(sql_type=Jsonb)]
    evidence: Value,
    #[diesel(sql_type=Timestamptz)]
    closed_at: DateTime<Utc>,
    #[diesel(sql_type=Bool)]
    dependency: bool,
}

impl ClosedMember {
    fn candidate(self) -> Result<Option<HistoryExpiryCandidate>, PostgresStorageError> {
        let evidence: StorageIdentityEvidence =
            serde_json::from_value(self.evidence).map_err(|e| {
                PostgresStorageError::invalid_persisted_value("archive movement identity", e)
            })?;
        if evidence.has_unknown_restore_source() {
            return Ok(None);
        }
        Ok(HistoryExpiryCandidate::from_evidence(
            StorageIdentityHistoryKind::Collection,
            &evidence,
            Some(HistoryRetentionAnchor::Closed(self.closed_at)),
            self.dependency,
        )?)
    }
}

pub(crate) async fn warm_candidate_on(
    connection: &mut PostgresConnection,
    target: StorageRecordIdentity,
) -> Result<HistoryExpiryCandidate, PostgresStorageError> {
    let source = sql_query(
        "WITH matching AS MATERIALIZED (
             SELECT h.id,h.logical_identity,h.valid_to,h.op
             FROM public.collections_history h
             WHERE h.logical_identity #>> '{subject,identity,identity}'=$1
               AND h.logical_identity #>> '{subject,version}'=$2 LIMIT 2)
         SELECT h.logical_identity AS evidence, h.valid_to AS closed_at,
             public.hubuum_history_expiry_dependency('collection',h.logical_identity) AS dependency
         FROM matching h JOIN public.collections c ON c.id=h.id
         WHERE (SELECT count(*) FROM matching)=1 AND h.valid_to IS NOT NULL AND h.op<>'D'
           AND c.logical_identity #>> '{subject,identity,identity}'=$1
           AND octet_length(h.logical_identity::text)<=1048576
           AND public.hubuum_history_version_visible('collection',h.logical_identity)",
    )
    .bind::<Text, _>(Uuid::from_bytes(*target.resource().as_bytes()).to_string())
    .bind::<Text, _>(Uuid::from_bytes(*target.version().as_bytes()).to_string())
    .get_result::<ClosedMember>(connection)
    .await
    .optional()?
    .ok_or_else(|| {
        PostgresStorageError::conflict(
            "Warm archive movement requires one visible closed collection version",
        )
    })?;
    source.candidate()?.ok_or_else(|| {
        PostgresStorageError::conflict("Warm archive source has unresolved identity")
    })
}

pub(crate) async fn capture_on_admission(
    connection: &mut PostgresConnection,
    mut request: HistoryArchiveCaptureRequest,
    task: Option<(TaskId, &StorageIdentityEvidence)>,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<(HistoryArchiveCapture, bool), PostgresStorageError> {
    let movement = request.movement_task();
    if let Some(id) = movement {
        use crate::schema::tasks::dsl as tasks;
        use diesel::{ExpressionMethods, QueryDsl};
        let (payload, deadline) = tasks::tasks
            .filter(tasks::id.eq(id.id()))
            .filter(tasks::kind.eq("history_expiry"))
            .select((tasks::request_payload, tasks::execution_deadline_at))
            .first::<(Option<Value>, Option<chrono::NaiveDateTime>)>(connection)
            .await
            .optional()?
            .ok_or_else(|| PostgresStorageError::conflict("Archive task is unavailable"))?;
        let HistoryArchivePoint::Exact { version } = request.selection().point() else {
            return Err(PostgresStorageError::invalid_input(
                "Warm archive movement requires an exact version",
            ));
        };
        let candidate = warm_candidate_on(
            connection,
            StorageRecordIdentity::new(request.selection().resource(), *version),
        )
        .await?;
        let snapshot = crate::backend::capture_history_lifecycle_on(connection).await?;
        request.authorize_movement(
            (
                crate::operations::task_retention::task_identity_on(connection, id.id()).await?,
                payload.as_ref(),
            ),
            deadline
                .ok_or_else(|| {
                    PostgresStorageError::conflict("Archive task lacks its original deadline")
                })?
                .and_utc(),
            &snapshot,
            &candidate,
        )?;
    }
    let catalog = catalog::load(
        connection,
        request.selection().resource(),
        true,
        permit.application(),
    )
    .await?;
    let (input, now) = capture_input_on(connection, &request, &catalog, permit).await?;
    let capture =
        HistoryArchiveCapture::capture_for_execution(request, &catalog, permit, input, now, task)?;
    if let Some(id) = movement {
        let lease = permit
            .execution_scope()
            .task_lease()
            .filter(|lease| lease.task_id() == id)
            .ok_or_else(|| {
                PostgresStorageError::conflict("Archive capture lost its worker lease")
            })?;
        // The capture trigger independently compares this one-capture commitment
        // with the locked native task. Neither the setting nor the stored pin
        // contains a usable lease token.
        sql_query(
            "SELECT set_config('hubuum.archive_movement_lease',
            encode(sha256(uuid_send($1) || uuid_send($2::text::uuid)), 'hex'), true)",
        )
        .bind::<SqlUuid, _>(capture.id())
        .bind::<Text, _>(lease.token().adapter_value())
        .execute(connection)
        .await?;
    }
    let saved = save_on(connection, &capture, None, permit.application()).await?;
    // Capacity rejection must commit the bounded expired-pin cleanup
    // so later admissions can reclaim the next batch.
    Ok::<_, PostgresStorageError>((capture, saved))
}

async fn capture_input_on(
    connection: &mut PostgresConnection,
    request: &HistoryArchiveCaptureRequest,
    catalog: &HistoryArchiveCatalog,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<(HistoryArchiveInput, DateTime<Utc>), PostgresStorageError> {
    let projection = request.retained_primary_descriptor(catalog);
    let mut input = hot_on(connection, request.selection(), projection).await?;
    if matches!(input, HistoryArchiveInput::Unavailable)
        && let Some(source) =
            retired_source_on(connection, request, catalog, permit.application()).await?
    {
        input = HistoryArchiveInput::RetiredPrimary(source);
    }
    let now = sql_query("SELECT clock_timestamp() AS recorded_at")
        .get_result::<Clock>(connection)
        .await?
        .recorded_at;
    Ok((input, now))
}

impl PostgresStorage {
    fn require_archive_owner(
        &self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        permit.validate_scope(&self.current_execution_scope())?;
        if permit.application().owner().is_none()
            || self
                .runtime()
                .runtime_owner()
                .is_some_and(|bound| Some(bound) != permit.application().owner())
        {
            return Err(StorageError::unavailable(
                "Archive requires its original registered Legacy owner",
            ));
        }
        Ok(())
    }
}
#[async_trait]
impl HistoryArchiveStorage for PostgresStorage {
    async fn handoff_history_warm_migration(
        &self,
        publication: &HistoryWarmMigrationPublication,
    ) -> Result<HistoryArchiveCatalogGeneration, StorageError> {
        let permit = publication.attempt().permit();
        self.require_archive_owner(permit)?;
        self.current_execution_scope()
            .warm_archive_submission_permit()?;
        self.runtime()
            .with_history_archive_transaction(permit, async |connection| {
                crate::operations::history_expiry_task::handoff_migration_on(
                    connection,
                    publication,
                )
                .await
            })
            .await
            .map_err(Into::into)
    }

    async fn reserve_history_warm_migration_attempt(
        &self,
        request: HistoryWarmMigrationAttemptRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryWarmMigrationAttempt, StorageError> {
        self.require_archive_owner(permit)?;
        self.current_execution_scope()
            .warm_archive_submission_permit()?;
        self.runtime()
            .with_history_archive_transaction(permit, async |connection| {
                crate::operations::history_expiry_task::reserve_migration_on(
                    connection, permit, request,
                )
                .await
            })
            .await
            .map_err(Into::into)
    }

    async fn submit_history_warm_migration_task(
        &self,
        request: HistoryWarmMigrationSubmission,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryExpiryTaskAdmission, StorageError> {
        self.require_archive_owner(permit)?;
        self.current_execution_scope()
            .warm_archive_submission_permit()?;
        self.runtime()
            .with_history_archive_transaction(permit, async |connection| {
                crate::operations::history_expiry_task::submit_migration_on(
                    connection,
                    permit.application(),
                    &request,
                )
                .await
            })
            .await
            .map_err(Into::into)
    }

    async fn lookup_history_archive_submission(
        &self,
        key: &HistoryArchiveSubmissionKey,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveKeyResolution, StorageError> {
        self.require_archive_owner(permit)?;
        self.runtime()
            .with_history_archive_connection(permit, async |connection| {
                submission::lookup(connection, key).await
            })
            .await
            .map_err(Into::into)
    }

    async fn review_history_archive_task(
        &self,
        request: HistoryArchiveCaptureRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveTaskReview, StorageError> {
        self.require_archive_owner(permit)?;
        self.runtime()
            .with_history_archive_connection(permit, async |connection| {
                let rows = select_primary(
                    connection,
                    request.selection(),
                    PrimaryProjection::Authorization,
                )
                .await?
                .ok_or_else(|| PostgresStorageError::not_found("History request unavailable"))?;
                let mut facts =
                    serde_json::from_value::<Vec<HistoryArchiveAuthorization>>(rows.authorization)
                        .map_err(|error| {
                            PostgresStorageError::invalid_persisted_value(
                                "archive task review",
                                error,
                            )
                        })?;
                if facts.len() > 1 {
                    return Err(PostgresStorageError::database(
                        "Ambiguous collection history intervals",
                    ));
                }
                let request = request.for_retained_read();
                let original = if let Some(facts) = facts.pop() {
                    Some(facts)
                } else if rows.known_empty {
                    None
                } else {
                    let catalog = catalog::load(
                        connection,
                        request.selection().resource(),
                        false,
                        permit.application(),
                    )
                    .await?;
                    retired_source_on(connection, &request, &catalog, permit.application())
                        .await?
                        .map(|source| source.authorization().clone())
                };
                Ok::<_, PostgresStorageError>(HistoryArchiveTaskReview::from_observation(
                    request, original, permit,
                )?)
            })
            .await
            .map_err(Into::into)
    }

    async fn review_warm_archive_retirement(
        &self,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveSettledPublication>, StorageError> {
        self.require_archive_owner(permit)?;
        let lease = permit.execution_scope().task_lease().ok_or_else(|| {
            StorageError::conflict("Warm archive retirement requires a task lease")
        })?;
        let token = Uuid::parse_str(lease.token().adapter_value())
            .map_err(|_| StorageError::conflict("Invalid archive worker lease"))?;
        self.runtime().with_history_archive_connection(permit, async |connection| {
            #[derive(QueryableByName)]
            struct Publication {
                #[diesel(sql_type=Nullable<Text>)]
                material: Option<String>,
            }
            let row = fenced!(
                sql_query("SELECT public.hubuum_history_warm_retirement_publication($1,$2,$3,$4,$5,$6)::text AS material")
                    .bind::<Integer, _>(lease.task_id().id())
                    .bind::<SqlUuid, _>(token),
                permit.application()
            ).get_result::<Publication>(connection).await?;
            row.material.as_deref().map(decode).transpose()
        }).await.map_err(Into::into)
    }

    async fn retire_warm_archive_source(
        &self,
        readback: &HistoryWarmArchiveReadback,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        self.require_archive_owner(permit)?;
        let lease = permit.execution_scope().task_lease().ok_or_else(|| {
            StorageError::conflict("Warm archive retirement requires a task lease")
        })?;
        let token = Uuid::parse_str(lease.token().adapter_value())
            .map_err(|_| StorageError::conflict("Invalid archive worker lease"))?;
        let target = readback.publication().manifest().identity();
        self.runtime().with_history_archive_transaction(permit, async |connection| {
            require_archive_task_lease(connection, Some(lease)).await?;
            let snapshot = crate::backend::capture_history_lifecycle_on(connection).await?;
            let candidate = warm_candidate_on(connection, target).await?;
            let catalog = catalog::load(connection, target.resource(), true, permit.application()).await?;
            let selection = HistoryArchiveSelection::new(StorageBackupHistorySection::CollectionHistory,
                target.resource(), HistoryArchivePoint::Exact { version: target.version() });
            let HistoryArchiveInput::Available(row) = hot_on(connection, &selection, None).await? else {
                return Err(PostgresStorageError::conflict("Closed archive source is unavailable"));
            };
            let projection = readback.review_source(&row, &catalog, &snapshot, &candidate)?;
            let canonical = history_archive_encoded_bytes(&row, HISTORY_ARCHIVE_ROW_BYTES)?;
            let result = fenced!(sql_query("SELECT public.hubuum_history_retire_warm_source($1,$2,$3,$4,$5,$6,$7,$8,$9) AS allowed")
                .bind::<Integer,_>(lease.task_id().id()).bind::<SqlUuid,_>(token), permit.application())
                .bind::<Binary,_>(readback.provider_response().as_slice())
                .bind::<Binary,_>(canonical)
                .bind::<Jsonb,_>(json(&projection, 8192)?)
                .get_result::<Allowed>(connection).await?;
            if !result.allowed {
                return Err(PostgresStorageError::conflict("Warm archive removal evidence changed"));
            }
            record_movement_on(connection, readback.movement_retired()?).await?;
            Ok(())
        }).await.map_err(Into::into)
    }

    async fn admit_history_archive_task(
        &self,
        admission: hubuum_storage_core::HistoryArchiveTaskAdmission,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveTaskOutcome, StorageError> {
        self.require_archive_owner(permit)?;
        let (task, capture, plan) = admission.into_parts(permit)?;
        let principal = capture.principal();
        let outcome = self
            .runtime()
            .with_history_archive_transaction(permit, async move |connection| {
                let task = crate::operations::task_queue::create_task_on(
                    connection,
                    task,
                    Some((capture, permit)),
                )
                .await?;
                let mut dispatch = Vec::new();
                if let Some(plan) = plan
                    && let Some(id) = task.new_archive_capture()?
                {
                    let capture =
                        capture_on(connection, id, principal, false, permit.application())
                            .await?
                            .ok_or_else(|| {
                                PostgresStorageError::conflict(
                                    "New archive task lost its source pin",
                                )
                            })?;
                    for request in plan.into_requests(&capture, permit, Utc::now())? {
                        if let HistoryArchiveRetrievalAdmission::New(attempt) =
                            retrieval::reserve_on(connection, &request, permit).await?
                        {
                            dispatch.push(attempt);
                        }
                    }
                }
                Ok::<_, PostgresStorageError>(HistoryArchiveTaskOutcome::from_committed(
                    task, dispatch,
                ))
            })
            .await
            .map_err(StorageError::from);
        if let Err(error) = &outcome
            && error.history_archive_budget_evidence().is_some()
        {
            // The rejected transaction rolled back both the task and expiry
            // cleanup. Reclaim one batch under a fresh execution fence.
            retrieval::reclaim_expired_captures(self, permit).await?;
        }
        outcome
    }
    async fn review_history_archive_destination(
        &self,
        destination: DestinationId,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveDestinationReview, StorageError> {
        self.runtime()
            .with_control_snapshot(async |connection| {
                if super::deletion_control::read_application_on(connection)
                    .await?
                    .fence()
                    != fence
                {
                    return Err(PostgresStorageError::conflict(
                        "Application changed during archive destination review",
                    ));
                }
                destination_review::read(connection, destination).await
            })
            .await
            .map_err(StorageError::from)
    }

    async fn review_history_archive_catalog_window(
        &self,
        window: HistoryArchiveCatalogWindow,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveCatalogWindowReview, StorageError> {
        self.runtime()
            .with_control_snapshot(async |connection| {
                if super::deletion_control::read_application_on(connection)
                    .await?
                    .fence()
                    != fence
                {
                    return Err(PostgresStorageError::conflict(
                        "Application changed during archive catalog review",
                    ));
                }
                let catalog =
                    catalog::read_protected_catalog(connection, window.resource(), false).await?;
                Ok(window.review(&catalog, fence)?)
            })
            .await
            .map_err(StorageError::from)
    }

    async fn history_archive_rewrite_inventory(
        &self,
        targets: &HistoryArchiveRewriteTargets,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveRewriteInventory, StorageError> {
        self.runtime()
            .with_control_snapshot(async |connection| {
                pins::read_rewrite_inventory(connection, targets, fence).await
            })
            .await
            .map_err(StorageError::from)
    }

    async fn history_archive_task_result(
        &self,
        task: TaskIdentity,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveReadyResult>, StorageError> {
        self.require_archive_owner(permit)?;
        self.runtime()
            .with_history_archive_connection(permit, async |connection| {
                result::load(connection, task, principal).await
            })
            .await
            .map_err(StorageError::from)
    }

    async fn validate_history_archive_path(
        &self,
        check: &HistoryArchivePathCheck,
    ) -> Result<(), StorageError> {
        self.require_archive_owner(check.permit())?;
        self.runtime()
            .with_history_archive_snapshot(check.permit(), async |connection| {
                path::validate_on(connection, check).await
            })
            .await
            .map_err(StorageError::from)
    }

    async fn validate_history_archive_refusal(
        &self,
        check: &HistoryArchiveRefusalCheck<'_>,
    ) -> Result<(), StorageError> {
        let permit = check.permit();
        self.require_archive_owner(permit)?;
        self.runtime()
            .with_history_archive_snapshot(permit, async move |connection| {
                path::check_access(
                    connection,
                    check.principal(),
                    check.actor(),
                    check.local_admin(),
                    &[(check.collection(), check.resource(), check.current_name())],
                    None,
                )
                .await?;
                if !resource_available(connection, check.resource()).await? {
                    return Err(PostgresStorageError::not_found(
                        "History request unavailable",
                    ));
                }
                let catalog =
                    catalog::load(connection, check.resource(), false, permit.application())
                        .await?;
                let now = database_now(connection).await?.and_utc();
                check.validate_catalog(&catalog, now)?;
                Ok::<_, PostgresStorageError>(())
            })
            .await
            .map_err(StorageError::from)
    }

    async fn validate_history_archive_timeline(
        &self,
        check: &HistoryArchiveTimelineCheck<'_>,
    ) -> Result<(), StorageError> {
        self.require_archive_owner(check.permit())?;
        let expected = timeline::Evidence::new(check)?;
        self.runtime()
            .with_history_archive_snapshot(check.permit(), async move |connection| {
                expected.validate_on(connection).await
            })
            .await
            .map_err(StorageError::from)
    }

    async fn stage_history_archive_timeline(
        &self,
        stage: &HistoryArchiveTimelineStage<'_>,
    ) -> Result<(), StorageError> {
        let permit = stage.check().permit();
        self.require_archive_owner(permit)?;
        let expected = timeline::Evidence::new(stage.check())?;
        self.runtime()
            .with_history_archive_checkpoint_transaction(permit, async |connection| {
                expected.stage_on(connection, stage).await
            })
            .await
            .map_err(StorageError::from)
    }

    async fn load_history_archive_timeline(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveTimelineSnapshot>, StorageError> {
        self.require_archive_owner(permit)?;
        self.runtime()
            .with_history_archive_snapshot(permit, async |connection| {
                timeline::load_on(connection, id, principal, permit).await
            })
            .await
            .map_err(StorageError::from)
    }

    async fn resume_history_archive_retrieval(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        access: HistoryArchiveRetrievalAccess,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveRetrievalSnapshot>, StorageError> {
        retrieval::resume(self, id, principal, access, permit).await
    }

    async fn claim_history_archive_retrieval_poll(
        &self,
        destination: DestinationId,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveRetrievalPoll>, StorageError> {
        retrieval::claim(self, destination, permit).await
    }

    async fn confirm_history_archive_dispatch(
        &self,
        receipt: &HistoryArchiveDispatchReceipt,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        retrieval::confirm(self, receipt, permit).await
    }

    async fn record_history_archive_retrieval_observation(
        &self,
        poll: &HistoryArchiveRetrievalPoll,
        observation: HistoryArchiveRetrievalObservation,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        retrieval::record(self, poll, observation, permit).await
    }

    async fn withdraw_history_archive_retrieval(
        &self,
        capture: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<(), StorageError> {
        retrieval::withdraw(self, capture, principal, permit).await
    }

    async fn reserve_history_archive_retrieval(
        &self,
        request: &HistoryArchiveRetrievalRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveRetrievalAdmission, StorageError> {
        retrieval::reserve(self, request, permit).await
    }

    async fn history_archive_copy_history(
        &self,
        target: StorageRecordIdentity,
        fence: ApplicationFence,
    ) -> Result<HistoryArchiveCopyHistory, StorageError> {
        self.runtime()
            .with_control_snapshot(async |connection| {
                pins::read_on(connection, target, fence).await
            })
            .await
            .map_err(StorageError::from)
    }

    async fn complete_history_archive_handoff(
        &self,
        completion: &HistoryArchiveLiveHandoff,
    ) -> Result<(), StorageError> {
        let permit = completion.permit();
        self.require_archive_owner(permit)?;
        crate::runtime::ensure_no_storage_callback()?;
        let request = completion.request();
        let intent = request.intent();
        let digest = completion.descriptor().location().manifest_digest();
        let result = self.runtime().with_history_archive_transaction(permit, async |connection| {
            let catalog = handoff_catalog_on(connection, permit, request.manifest(), completion.descriptor()).await?;
            let recorded = recorded_generation_on(connection, permit, intent, digest).await?;
            completion.verify_catalog(&catalog, recorded)?;
            let saved = archive_claim_query!(
                sql_query("SELECT public.hubuum_history_archive_complete($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) AS allowed"),
                permit, intent, digest
            )
            .bind::<BigInt,_>(catalog.generation().value())
            .bind::<Jsonb,_>(json(completion.descriptor(), HISTORY_ARCHIVE_BATCH_BYTES)?)
            .bind::<Binary,_>(completion.provider_response().as_slice())
            .get_result::<Allowed>(connection).await?;
            if !saved.allowed {
                return Err(PostgresStorageError::conflict("Original archive completion changed"));
            }
            checkpoint_movement_on(connection,request.manifest().movement_task(),None).await?;
            require_archive_task_lease(connection, permit.execution_scope().task_lease()).await?;
            Ok(())
        }).await;
        if let Err(error) = result {
            // A lost acknowledgment can outlive both transient owners. This operation can
            // only confirm a previously committed receipt for this exact set of coordinates.
            let confirmed = self.runtime().with_control_transaction(async |connection| {
                archive_claim_query!(
                    sql_query("SELECT public.hubuum_history_archive_live_completed($1,$2,$3,$4,$5,$6,$7,$8,$9) AS allowed"),
                    permit, intent, digest
                ).get_result::<Allowed>(connection).await.map_err(PostgresStorageError::from)
            }).await;
            if !confirmed.is_ok_and(|saved| saved.allowed) {
                return Err(error.into());
            }
        }
        Ok(())
    }

    async fn load_history_archive_handoff(
        &self,
        request: &HistoryArchiveCleanupRequest,
    ) -> Result<HistoryArchiveHandoffStatus, StorageError> {
        self.runtime()
            .with_control_transaction(async |connection| {
                cleanup::handoff_on(connection, request).await
            })
            .await
            .map_err(Into::into)
    }

    async fn settle_history_archive_handoff(
        &self,
        settlement: HistoryArchiveHandoffSettlement,
    ) -> Result<(), StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                cleanup::settle_handoff_on(connection, settlement).await
            })
            .await
            .map_err(Into::into)
    }

    async fn load_history_archive_cleanup(
        &self,
        request: &HistoryArchiveCleanupRequest,
    ) -> Result<HistoryArchiveCleanupClaim, StorageError> {
        self.runtime()
            .with_control_transaction(async |connection| {
                cleanup::claim_on(connection, request).await
            })
            .await
            .map_err(Into::into)
    }

    async fn settle_history_archive_cleanup(
        &self,
        settlement: HistoryArchiveCleanupSettlement,
    ) -> Result<(), StorageError> {
        self.runtime()
            .with_control_transaction(async move |connection| {
                cleanup::settle_on(connection, settlement).await
            })
            .await
            .map_err(Into::into)
    }

    async fn checkpoint_verified_history_archive(
        &self,
        checkpoint: HistoryArchiveVerifiedCheckpoint<'_>,
    ) -> Result<(), StorageError> {
        let claim = checkpoint.claim();
        let permit = claim.permit();
        self.require_archive_owner(permit)?;
        self.runtime()
            .with_history_archive_transaction(permit, async |connection| {
                checkpoint_on(connection, &checkpoint).await?;
                require_archive_task_lease(connection, permit.execution_scope().task_lease()).await
            })
            .await
            .map_err(Into::into)
    }

    async fn handoff_history_archive(
        &self,
        handoff: HistoryArchiveCatalogHandoff<'_>,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        let checkpoint = handoff.checkpoint();
        let claim = checkpoint.claim();
        let permit = claim.permit();
        self.require_archive_owner(permit)?;
        self.runtime().with_history_archive_transaction(permit, async |connection| {
            let manifest = claim.manifest();
            let catalog = handoff_catalog_on(connection, permit, manifest, handoff.descriptor()).await?;
            if catalog.generation().value() - manifest.generation().value() > 1 {
                let recorded = recorded_generation_on(connection, permit, claim.request().intent(), checkpoint.manifest_digest()).await?;
                return Ok(handoff.catalog_after(&catalog, Some(recorded))?);
            }
            // A matching successor may be a replay. The protected function accepts it only
            // when the original claim recorded that generation with the original publication.
            let successor = (catalog.generation() != manifest.generation()).then_some(catalog.generation());
            let next = handoff.catalog_after(&catalog, successor)?;
            if successor.is_none() {
                catalog::store(connection, &next, manifest.generation(), permit.application()).await?;
                if manifest.generation().value() > 0 {
                    // The handoff proof permits appending only an absent version.
                    pins::record_displacements(connection, &next, &[], permit.application()).await?;
                }
            }
            let producer = permit.producer();
            let owner = permit.application().owner().expect("validated original runtime");
            let intent = claim.request().intent();
            let result = sql_query("SELECT public.hubuum_history_archive_handoff($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) AS allowed")
                .bind::<SqlUuid,_>(producer.parent().id())
                .bind::<SqlUuid,_>(producer.parent().ownership_token())
                .bind::<SqlUuid,_>(producer.id())
                .bind::<SqlUuid,_>(producer.ownership_token())
                .bind::<SqlUuid,_>(owner.id())
                .bind::<SqlUuid,_>(owner.ownership_token())
                .bind::<Binary,_>(intent.request_commitment().as_slice())
                .bind::<Binary,_>(intent.digest().as_slice())
                .bind::<Binary,_>(checkpoint.manifest_digest().as_slice())
                .bind::<Jsonb,_>(json(handoff.descriptor(), HISTORY_ARCHIVE_BATCH_BYTES)?)
                .bind::<Jsonb,_>(json(&next, HISTORY_ARCHIVE_CATALOG_BYTES)?)
                .get_result::<Allowed>(connection).await?;
            if !result.allowed {
                return Err(PostgresStorageError::conflict("Original verified archive handoff is unavailable"));
            }
            if successor.is_none() && let Some(transition) = handoff.movement_published() {
                record_movement_on(connection, transition).await?;
            }
            require_archive_task_lease(connection, permit.execution_scope().task_lease()).await?;
            Ok(next)
        }).await.map_err(Into::into)
    }

    async fn claim_history_archive_publication(
        &self,
        request: HistoryArchivePublicationRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchivePublicationClaim, StorageError> {
        self.require_archive_owner(permit)?;
        let request = self
            .runtime()
            .with_history_archive_claim_transaction(permit, async move |connection| {
                let claim = publication_claim_on(connection, request, permit).await?;
                require_archive_task_lease(connection, permit.execution_scope().task_lease())
                    .await?;
                Ok::<_, PostgresStorageError>(claim)
            })
            .await
            .map_err(StorageError::from)?;
        // No usable claim escapes the transaction before its commit succeeds.
        HistoryArchivePublicationClaim::from_committed(request, permit)
    }

    async fn history_archive_catalog(
        &self,
        resource: ResourceIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        self.require_archive_owner(permit)?;
        self.runtime()
            .with_history_archive_connection(permit, async |connection| {
                catalog::load(connection, resource, false, permit.application()).await
            })
            .await
            .map_err(StorageError::from)
    }
    async fn publish_history_archive(
        &self,
        expected: HistoryArchiveCatalogGeneration,
        descriptors: Vec<HistoryArchiveDescriptor>,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCatalog, StorageError> {
        self.require_archive_owner(permit)?;
        self.runtime()
            .with_history_archive_transaction(permit, async move |connection| {
                let resource = descriptors
                    .as_slice()
                    .first()
                    .ok_or_else(|| StorageError::invalid_input("Empty archive publication"))?
                    .identity()
                    .resource();
                let current =
                    catalog::load(connection, resource, true, permit.application()).await?;
                let publication = current.publication(expected, descriptors.clone())?;
                let mut scanned =
                    history_archive_encoded_size(&descriptors, HISTORY_ARCHIVE_BATCH_BYTES)?;
                for descriptor in &descriptors {
                    let selection = HistoryArchiveSelection::new(
                        StorageBackupHistorySection::CollectionHistory,
                        resource,
                        HistoryArchivePoint::Exact {
                            version: descriptor.identity().version(),
                        },
                    );
                    let input = hot_on(connection, &selection, None).await?;
                    let HistoryArchiveInput::Available(hot) = input else {
                        return Err(PostgresStorageError::conflict(
                            "Publication requires the exact retained primary version",
                        ));
                    };
                    scanned += history_archive_encoded_size(&hot, HISTORY_ARCHIVE_ROW_BYTES)?;
                    if scanned > HISTORY_ARCHIVE_BATCH_BYTES {
                        return Err(StorageError::input_too_large(
                            "Publication input exceeds batch budget",
                        )
                        .into());
                    }
                    if !descriptor.matches_row(&hot)? {
                        return Err(PostgresStorageError::conflict(
                            "Catalog content differs from retained primary version",
                        ));
                    }
                }
                catalog::store(
                    connection,
                    publication.catalog(),
                    expected,
                    permit.application(),
                )
                .await?;
                if expected.value() != 0 {
                    pins::record_displacements(
                        connection,
                        publication.catalog(),
                        publication.displaced(),
                        permit.application(),
                    )
                    .await?;
                }
                require_archive_task_lease(connection, permit.execution_scope().task_lease())
                    .await?;
                Ok::<_, PostgresStorageError>(publication.into_catalog())
            })
            .await
            .map_err(StorageError::from)
    }
    async fn capture_history_archive(
        &self,
        request: HistoryArchiveCaptureRequest,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCapture, StorageError> {
        self.require_archive_owner(permit)?;
        let (capture, saved) = self
            .runtime()
            .with_history_archive_transaction(permit, async move |connection| {
                let capture = capture_on_admission(connection, request, None, permit).await?;
                require_archive_task_lease(connection, permit.execution_scope().task_lease())
                    .await?;
                Ok::<_, PostgresStorageError>(capture)
            })
            .await
            .map_err(StorageError::from)?;
        if saved {
            Ok(capture)
        } else {
            Err(capture.staging_budget_error())
        }
    }
    async fn capture_history_archive_timeline_batch(
        &self,
        batch: HistoryArchiveTimelineBatch<'_>,
    ) -> Result<HistoryArchiveTimelineAdmissions, StorageError> {
        let permit = batch.permit();
        self.require_archive_owner(permit)?;
        self.runtime()
            .with_history_archive_transaction(permit, async move |connection| {
                let result = timeline::capture_batch_on(connection, batch).await?;
                require_archive_task_lease(connection, permit.execution_scope().task_lease())
                    .await?;
                Ok::<_, PostgresStorageError>(result)
            })
            .await
            .map_err(StorageError::from)
    }

    async fn history_archive_capture(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Option<HistoryArchiveCapture>, StorageError> {
        self.require_archive_owner(permit)?;
        self.runtime()
            .with_history_archive_connection(permit, async |connection| {
                let capture =
                    capture_on(connection, id, principal, false, permit.application()).await?;
                if let Some(capture) = &capture {
                    capture.validate_execution(permit)?;
                }
                Ok::<_, PostgresStorageError>(capture)
            })
            .await
            .map_err(StorageError::from)
    }
    async fn reserve_history_archive_read(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        bytes: u64,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCapture, StorageError> {
        self.require_archive_owner(permit)?;
        self.runtime()
            .with_history_archive_transaction(permit, async |connection| {
                let mut capture = capture_on(connection, id, principal, true, permit.application())
                    .await?
                    .ok_or_else(|| {
                        PostgresStorageError::not_found("Archive capture unavailable")
                    })?;
                capture.validate_execution(permit)?;
                let expected = capture.reserved_read_bytes() as i64;
                let reservation = capture.reserve(bytes, Utc::now());
                // Even on local overflow a grouped pin must check its owner under lock.
                // A failed reserve leaves the counter unchanged and rolls back this save.
                if (reservation.is_ok() || capture.read_budget_root().is_some())
                    && !save_on(connection, &capture, Some(expected), permit.application()).await?
                {
                    return Err(PostgresStorageError::from(capture.staging_budget_error()));
                }
                reservation?;
                Ok::<_, PostgresStorageError>(capture)
            })
            .await
            .map_err(StorageError::from)
    }
}

#[cfg(all(test, feature = "integration-test-support"))]
mod tests;
