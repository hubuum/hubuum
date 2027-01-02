#![cfg(feature = "integration-test-support")]

use chrono::Utc;
use diesel::sql_types::{Array, BigInt, Binary, Bool, Integer, Jsonb, Text, Uuid as SqlUuid};
use diesel::{QueryableByName, sql_query};
use diesel_async::{AsyncConnection, RunQueryDsl, SimpleAsyncConnection};
use hubuum_domain::{PrincipalIdentity, TaskIdentity};
use hubuum_storage_core::{
    ProtectedTaskAdmission, ProtectedTaskKey, StorageTaskClaim, StorageTaskClaimRequest,
    StorageTaskCompletion, StorageTaskCreateRequest, StorageTaskLease, StorageTaskLeaseDuration,
    TaskAdmissionPolicy, TaskByteLimit, TaskCapacityLimit, TaskCapacityRejection, TaskHoldChange,
    TaskHoldId, TaskHoldReason, TaskPurgeScope, TaskPurgeTicket, TaskReceiptGeneration,
    TaskReceiptReference, TaskRetentionHold, TaskScopeCapacity, TaskSubmissionIdentity,
    TaskWorkerKinds,
};
use hubuum_storage_postgres::test_support::{
    database_role_tests_enabled, integration_test_database_roles, integration_test_migration_pool,
    integration_test_pool,
};
use hubuum_storage_postgres::{
    PostgresConnection, PostgresFaultPoint, PostgresStorage, PostgresStorageError, with_transaction,
};
use rstest::rstest;
use serde_json::{Value, json};
use uuid::Uuid;

static CONTROL_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[rstest]
#[case::pending_empty(Some("pending"), false, false, false)]
#[case::pending_before_eligible(Some("pending"), false, false, true)]
#[case::purged_empty(None, true, false, false)]
#[case::purged_before_eligible(None, true, false, true)]
#[case::unavailable_empty(None, false, true, false)]
#[case::unavailable_before_eligible(None, false, true, true)]
#[tokio::test]
async fn scheduler_skips_restricted_receipts_without_consuming_a_turn(
    #[case] pending_key: Option<&str>,
    #[case] details_purge_pending: bool,
    #[case] recovery_unavailable: bool,
    #[case] include_eligible: bool,
) {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool, async |connection| {
        setup(connection).await?;
        sql_query("INSERT INTO public.tasks(kind,status,created_at,idempotency_key,details_purge_pending,recovery_unavailable) VALUES('reindex','queued',now()-interval '1 hour',$1,$2,$3)")
            .bind::<diesel::sql_types::Nullable<Text>, _>(pending_key)
            .bind::<Bool, _>(details_purge_pending)
            .bind::<Bool, _>(recovery_unavailable)
            .execute(connection).await?;
        let expected = if include_eligible {
            sql_query("INSERT INTO public.tasks(kind,status) VALUES('reindex','queued') RETURNING jsonb_build_object('selected',id) AS material")
                .get_result::<Material>(connection).await?.material
        } else {
            json!({"selected": null})
        };
        let before = sql_query("SELECT successful_claims AS count FROM hubuum_control.task_scheduler WHERE singleton")
            .get_result::<Count>(connection).await?.count;
        let selected = sql_query("SELECT jsonb_build_object('selected',public.hubuum_schedule_task($1,ARRAY['reindex'],60000)) AS material")
            .bind::<SqlUuid, _>(Uuid::new_v4()).get_result::<Material>(connection).await?.material;
        assert_eq!(selected, expected);
        let after = sql_query("SELECT successful_claims AS count FROM hubuum_control.task_scheduler WHERE singleton")
            .get_result::<Count>(connection).await?.count;
        assert_eq!(after - before, i64::from(include_eligible), "restricted candidates must not consume a scheduling turn");
        connection.batch_execute("ROLLBACK TO SAVEPOINT retention_fixture").await?;
        Ok::<_, PostgresStorageError>(())
    }).await.unwrap();
}

#[rstest]
#[case::above_physical_manifest(65, true)]
#[case::maximum(1000, true)]
#[case::over_limit(1001, false)]
#[tokio::test]
async fn native_receipt_selection_has_a_separate_bounded_metadata_limit(
    #[case] count: i32,
    #[case] valid: bool,
) {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool, async |connection| {
        setup(connection).await?;
        let result = sql_query("SELECT public.hubuum_task_receipts_expired($1) AS material")
            .bind::<Integer, _>(count)
            .load::<Material>(connection)
            .await;
        assert_eq!(result.is_ok(), valid);
        connection
            .batch_execute("ROLLBACK TO SAVEPOINT retention_fixture")
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
}

#[rstest]
#[case::above_physical_manifest(65, true)]
#[case::maximum(1000, true)]
#[case::over_limit(1001, false)]
#[tokio::test]
async fn native_retired_receipt_retry_has_a_separate_bounded_metadata_limit(
    #[case] count: usize,
    #[case] valid: bool,
) {
    let references = (0..count)
        .map(|_| {
            TaskReceiptReference::new(
                TaskSubmissionIdentity::new(
                    PrincipalIdentity::generate(),
                    ProtectedTaskKey::new("a".repeat(64)).unwrap(),
                ),
                TaskReceiptGeneration::generate(),
                TaskIdentity::generate(),
            )
        })
        .collect::<Vec<_>>();
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool, async move |connection| {
        setup(connection).await?;
        let result = sql_query("SELECT to_jsonb(public.hubuum_task_receipts_expire(c.revision,c.receipt_expiry_floor,$1,c.revision,(a.material->>'lineage')::uuid,(a.material->>'epoch')::uuid)) AS material FROM hubuum_control.task_retention_control c CROSS JOIN hubuum_control.deletion_authority a WHERE c.id=1 AND a.id=1")
            .bind::<Jsonb, _>(serde_json::to_value(references).unwrap()).get_result::<Material>(connection).await;
        assert_eq!(result.is_ok(), valid);
        connection.batch_execute("ROLLBACK TO SAVEPOINT retention_fixture").await?;
        Ok::<_, PostgresStorageError>(())
    }).await.unwrap();
}

#[derive(QueryableByName)]
struct Material {
    #[diesel(sql_type = Jsonb)]
    material: Value,
}
#[derive(QueryableByName)]
struct Count {
    #[diesel(sql_type = BigInt)]
    count: i64,
}
#[derive(QueryableByName)]
struct Flag {
    #[diesel(sql_type = Bool)]
    allowed: bool,
}

async fn assume_owner(connection: &mut PostgresConnection) -> Result<(), PostgresStorageError> {
    if database_role_tests_enabled() {
        sql_query("SELECT set_config('role',$1,true)")
            .bind::<Text, _>(integration_test_database_roles().owner().as_str())
            .execute(connection)
            .await?;
    }
    Ok(())
}

async fn setup(connection: &mut PostgresConnection) -> Result<(), PostgresStorageError> {
    assume_owner(connection).await?;
    connection
        .batch_execute("SAVEPOINT retention_fixture")
        .await?;
    sql_query("SELECT public.hubuum_task_retention_lock()")
        .execute(connection)
        .await?;
    connection.batch_execute("UPDATE hubuum_control.task_retention_control SET activation=jsonb_build_object('state','protected','key_fingerprint',repeat('a',64)); UPDATE hubuum_control.task_retention_policies SET material=jsonb_set(material,'{details_after_terminal_secs}','0') WHERE revision=0;").await?;
    Ok(())
}

async fn setup_ordinary_capacity(
    connection: &mut PostgresConnection,
    policy: TaskAdmissionPolicy,
) -> Result<(), PostgresStorageError> {
    setup(connection).await?;
    // Isolate this ledger, including any retained artifacts from other tests,
    // inside the rollback-only savepoint. The candidate (-1) is already in it.
    sql_query("UPDATE hubuum_control.task_policy SET policy=$1 WHERE singleton")
        .bind::<Jsonb, _>(json!(policy))
        .execute(connection)
        .await?;
    connection
        .batch_execute(
            "DELETE FROM hubuum_control.task_accounting;
             WITH owners AS (SELECT gen_random_uuid() AS first, gen_random_uuid() AS other)
             INSERT INTO hubuum_control.task_accounting
                (task_identity, task_id, principal_identity, kind, internal, identity_resolved,
                 outstanding, lease_token, generation, resident_input_bytes, resident_output_bytes)
             SELECT gen_random_uuid(), id, CASE WHEN same_owner THEN first ELSE other END,
                    kind, kind='reindex', kind<>'reindex', active,
                    CASE WHEN leased THEN gen_random_uuid() END, 0, input, output
             FROM owners CROSS JOIN (VALUES
                (-1, true,  'import',  true,  true,    1,  0),
                (-2, true,  'import',  true,  false,   2,  0),
                (-3, true,  'export',  true,  true,    4,  0),
                (-4, false, 'import',  true,  true,    8,  0),
                (-5, false, 'import',  true,  true,   16,  0),
                (-6, false, 'export',  true,  false,  32,  0),
                (-7, true,  'import',  false, false,   0, 64),
                (-8, true,  'reindex', true,  true,  128,  0)
             ) AS ledger(id, same_owner, kind, active, leased, input, output)",
        )
        .await?;
    Ok(())
}

async fn ordinary_rejection(
    connection: &mut PostgresConnection,
) -> Result<Option<String>, PostgresStorageError> {
    #[derive(QueryableByName)]
    struct Decision {
        #[diesel(sql_type = diesel::sql_types::Nullable<Text>)]
        reason: Option<String>,
    }
    let decision = sql_query(
        "SELECT public.hubuum_task_capacity_rejection(a, true, true, true) AS reason
         FROM hubuum_control.task_accounting a WHERE task_id=-1",
    )
    .get_result::<Decision>(connection)
    .await?;
    connection
        .batch_execute("ROLLBACK TO SAVEPOINT retention_fixture")
        .await?;
    Ok(decision.reason)
}

fn scope_limits([active, leased, bytes]: [u64; 3]) -> TaskScopeCapacity {
    TaskScopeCapacity::new(
        TaskCapacityLimit::new(active).unwrap(),
        TaskCapacityLimit::new(leased).unwrap(),
        TaskByteLimit::new(bytes).unwrap(),
    )
}

// Limits are [outstanding, executing, resident bytes]. The outstanding
// cases also exceed later limits so changing refusal order is observable.
const ORDINARY: [u64; 3] = [6, 4, 127];
const OWNER: [u64; 3] = [3, 2, 71];
const IMPORT: [u64; 3] = [4, 3, 91];

#[rstest]
#[case::exact(ORDINARY, OWNER, IMPORT, 2, None)]
#[case::deployment([5, 4, 127], [2, 2, 71], [3, 3, 91], 1, Some(TaskCapacityRejection::Deployment))]
#[case::principal(ORDINARY, [2, 2, 71], [3, 3, 91], 1, Some(TaskCapacityRejection::Principal))]
#[case::kind(ORDINARY, OWNER, [3, 3, 91], 1, Some(TaskCapacityRejection::Kind))]
#[case::intersection(ORDINARY, OWNER, IMPORT, 1, Some(TaskCapacityRejection::PrincipalKind))]
#[case::deployment_slots([6, 3, 127], OWNER, IMPORT, 2, Some(TaskCapacityRejection::Deployment))]
#[case::principal_slots(ORDINARY, [3, 1, 71], IMPORT, 2, Some(TaskCapacityRejection::Principal))]
#[case::kind_slots(ORDINARY, OWNER, [4, 2, 91], 2, Some(TaskCapacityRejection::Kind))]
#[case::deployment_bytes([6, 4, 126], OWNER, IMPORT, 2, Some(TaskCapacityRejection::ResidentBytes))]
#[case::principal_bytes(ORDINARY, [3, 2, 70], IMPORT, 2, Some(TaskCapacityRejection::ResidentBytes))]
#[case::kind_bytes(ORDINARY, OWNER, [4, 3, 90], 2, Some(TaskCapacityRejection::ResidentBytes))]
#[tokio::test]
async fn ordinary_capacity_checks_exact_scopes_in_order(
    #[case] deployment: [u64; 3],
    #[case] principal: [u64; 3],
    #[case] kind: [u64; 3],
    #[case] intersection: u64,
    #[case] expected: Option<TaskCapacityRejection>,
) {
    use hubuum_storage_core::{StorageTaskKind, TaskKindCapacity};
    let policy = TaskAdmissionPolicy::default()
        .with_deployment(scope_limits(deployment))
        .with_principal(scope_limits(principal))
        .with_kind(TaskKindCapacity::new(
            StorageTaskKind::Import,
            scope_limits(kind),
            TaskCapacityLimit::new(intersection).unwrap(),
        ));
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    let decision = with_transaction(&pool, async move |connection| {
        setup_ordinary_capacity(connection, policy).await?;
        ordinary_rejection(connection).await
    })
    .await
    .unwrap();
    assert_eq!(
        decision.as_deref(),
        expected.map(TaskCapacityRejection::as_str)
    );
}

#[rstest]
#[case::released("outstanding=false", None)]
#[case::pending("outstanding=true", Some(TaskCapacityRejection::Deployment))]
#[case::lease(
    "lease_token=gen_random_uuid()",
    Some(TaskCapacityRejection::Deployment)
)]
#[case::input("resident_input_bytes=1", Some(TaskCapacityRejection::ResidentBytes))]
#[case::output("resident_output_bytes=1", Some(TaskCapacityRejection::ResidentBytes))]
#[tokio::test]
async fn ordinary_admission_counts_each_remaining_charge(
    #[case] change: &str,
    #[case] expected: Option<TaskCapacityRejection>,
) {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    let decision = with_transaction(&pool, async |connection| {
        // The candidate alone fills all three deployment limits. Keep every
        // other task ID live, with just one possible charge on the second row.
        let policy = TaskAdmissionPolicy::default().with_deployment(scope_limits([1, 1, 1]));
        setup_ordinary_capacity(connection, policy).await?;
        connection
            .batch_execute(&format!(
                "UPDATE hubuum_control.task_accounting
                    SET outstanding=false, lease_token=NULL, resident_input_bytes=0,
                        resident_output_bytes=0 WHERE task_id<>-1;
                 UPDATE hubuum_control.task_accounting SET {change} WHERE task_id=-2;"
            ))
            .await?;
        ordinary_rejection(connection).await
    })
    .await
    .unwrap();
    assert_eq!(
        decision.as_deref(),
        expected.map(TaskCapacityRejection::as_str)
    );
}

enum RetainedCharge {
    Unresolved,
    LargeOutput,
    Artifact,
}

#[rstest]
#[case::unresolved(
    RetainedCharge::Unresolved,
    TaskCapacityRejection::ReconciliationRequired
)]
#[case::wide_sum(RetainedCharge::LargeOutput, TaskCapacityRejection::ResidentBytes)]
#[case::purged_artifact(RetainedCharge::Artifact, TaskCapacityRejection::ResidentBytes)]
#[tokio::test]
async fn ordinary_capacity_preserves_retained_charges(
    #[case] charge: RetainedCharge,
    #[case] expected: TaskCapacityRejection,
) {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    let decision = with_transaction(&pool, async move |connection| {
        let policy = TaskAdmissionPolicy::default().with_deployment(scope_limits(ORDINARY));
        setup_ordinary_capacity(connection, policy).await?;
        match charge {
            RetainedCharge::Unresolved => {
                // Reconciliation checks outstanding ownership even without a current task ID.
                sql_query("UPDATE hubuum_control.task_accounting SET task_id=NULL, identity_resolved=false WHERE task_id=-2")
                    .execute(connection).await?;
            }
            RetainedCharge::LargeOutput => {
                // Neither a row's combined bytes nor the column sum fits in BIGINT.
                sql_query("UPDATE hubuum_control.task_accounting SET resident_input_bytes=1, resident_output_bytes=$1 WHERE task_id=-2")
                    .bind::<BigInt, _>(i64::MAX).execute(connection).await?;
            }
            RetainedCharge::Artifact => {
                let (id, _) = expired_artifact(connection, 0, false).await?;
                sql_query("DELETE FROM public.tasks WHERE id=$1").bind::<Integer, _>(id).execute(connection).await?;
            }
        }
        ordinary_rejection(connection).await
    }).await.unwrap();
    assert_eq!(decision.as_deref(), Some(expected.as_str()));
}

#[derive(QueryableByName)]
struct Id {
    #[diesel(sql_type = Integer)]
    id: i32,
}

async fn task(
    connection: &mut PostgresConnection,
    kind: &str,
) -> Result<i32, PostgresStorageError> {
    Ok(sql_query("INSERT INTO tasks(kind,status,finished_at,created_at) VALUES($1,'succeeded',now()-interval '1 hour',now()-interval '2 hours') RETURNING id")
        .bind::<Text,_>(kind)
        .get_result::<Id>(connection).await?.id)
}

async fn prepare(
    connection: &mut PostgresConnection,
    scope: TaskPurgeScope,
) -> Result<(TaskPurgeTicket, Value), PostgresStorageError> {
    let scope = match scope {
        TaskPurgeScope::TaskDetails => "task_details",
        TaskPurgeScope::ExpiredOutputs => "expired_outputs",
    };
    let value = sql_query("SELECT public.hubuum_task_purge_prepare($1,$2,64) AS material")
        .bind::<SqlUuid, _>(Uuid::new_v4())
        .bind::<Text, _>(scope)
        .get_result::<Material>(connection)
        .await?
        .material;
    let ticket: TaskPurgeTicket =
        serde_json::from_value(value).expect("SQL produces a validated immutable ticket");
    let authority = sql_query("SELECT material FROM hubuum_control.deletion_authority WHERE id=1")
        .get_result::<Material>(connection)
        .await?
        .material;
    let proof = json!({"lineage":authority["lineage"],"epoch":authority["epoch"],"task_revision":ticket.prepared_revision().value(),"checkpoint":"b".repeat(64)});
    Ok((ticket, proof))
}

async fn execute(
    connection: &mut PostgresConnection,
    ticket: &TaskPurgeTicket,
    proof: &Value,
    rows: i32,
    bytes: i64,
) -> Result<Value, PostgresStorageError> {
    Ok(
        sql_query("SELECT public.hubuum_task_purge_execute($1,$2,$3,$4) AS material")
            .bind::<Jsonb, _>(serde_json::to_value(ticket).unwrap())
            .bind::<Jsonb, _>(proof)
            .bind::<Integer, _>(rows)
            .bind::<BigInt, _>(bytes)
            .get_result::<Material>(connection)
            .await?
            .material,
    )
}

async fn expired_artifact(
    connection: &mut PostgresConnection,
    spool: i64,
    published: bool,
) -> Result<(i32, Uuid), PostgresStorageError> {
    use hubuum_storage_core::artifacts::{
        ArtifactIdentity, ArtifactLimits, DestinationId, ManifestBuilder,
    };
    let id = task(connection, "export").await?;
    let identity = ArtifactIdentity::new(DestinationId::generate());
    let artifact = Uuid::from_bytes(*identity.artifact().as_bytes());
    let destination = Uuid::from_bytes(*identity.destination().as_bytes());
    let limits = ArtifactLimits::builder()
        .block_bytes(1024)
        .artifact_bytes(20 * 1024)
        .blocks(20)
        .manifest_bytes(1024)
        .build()
        .unwrap();
    let mut builder = ManifestBuilder::new(identity.clone(), limits);
    for _ in 0..20 {
        builder.push(&[7; 1024]).unwrap();
    }
    let manifest = builder.finish().unwrap();
    let reserved = if published {
        manifest.stored_bytes()
    } else {
        limits.artifact_bytes() + u64::from(limits.manifest_bytes()) + spool as u64
    };
    sql_query("INSERT INTO artifact_destinations(id,name) VALUES($1,$2)")
        .bind::<SqlUuid, _>(destination)
        .bind::<Text, _>(format!("retention_fixture_{destination}"))
        .execute(connection)
        .await?;
    sql_query("INSERT INTO artifact_attempts(artifact_id,attempt_id,destination_id,object_version,block_bytes,max_bytes,max_blocks,max_manifest_bytes) VALUES($1,$2,$3,$4,1024,20480,20,$5)")
        .bind::<SqlUuid,_>(artifact)
        .bind::<SqlUuid,_>(Uuid::from_bytes(*identity.attempt().as_bytes()))
        .bind::<SqlUuid,_>(destination)
        .bind::<SqlUuid,_>(Uuid::from_bytes(*identity.version().as_bytes()))
        .bind::<Integer,_>(limits.manifest_bytes() as i32).execute(connection).await?;
    sql_query("INSERT INTO artifact_chunks(artifact_id,ordinal,content) SELECT $1,n,decode(repeat('07',1024),'hex') FROM generate_series(0,19) n ORDER BY n")
        .bind::<SqlUuid,_>(artifact).execute(connection).await?;
    sql_query("UPDATE artifact_attempts SET state='sealed',manifest=$2 WHERE artifact_id=$1")
        .bind::<SqlUuid, _>(artifact)
        .bind::<Binary, _>(manifest.encode())
        .execute(connection)
        .await?;
    sql_query("INSERT INTO artifact_task_owners(artifact_id,task_identity,task_id,lease_token,worker_identity,spool_bytes,reserved_bytes,output_expires_at) SELECT $1,(logical_identity #>> '{subject,identity,identity}')::uuid,id,gen_random_uuid(),gen_random_uuid(),$3,$5,clock_timestamp()+CASE WHEN $4 THEN interval '-1 minute' ELSE interval '1 day' END FROM tasks WHERE id=$2")
        .bind::<SqlUuid,_>(artifact).bind::<Integer,_>(id).bind::<BigInt,_>(spool).bind::<Bool,_>(published).bind::<BigInt,_>(reserved as i64).execute(connection).await?;
    if published {
        sql_query(
        "UPDATE artifact_attempts SET state='published',manifest_sha256=$2 WHERE artifact_id=$1",
    )
    .bind::<SqlUuid, _>(artifact)
    .bind::<Binary, _>(manifest.manifest_digest().to_vec())
    .execute(connection)
    .await?;
    }
    Ok((id, artifact))
}

async fn hold_task(
    connection: &mut PostgresConnection,
    id: i32,
) -> Result<(), PostgresStorageError> {
    use hubuum_storage_core::{TaskHoldId, TaskHoldReason, TaskRetentionHold};
    let task = sql_query("SELECT to_jsonb((logical_identity #>> '{subject,identity,identity}')::uuid) AS material FROM tasks WHERE id=$1")
        .bind::<Integer,_>(id).get_result::<Material>(connection).await?.material;
    let hold = TaskRetentionHold::new(
        TaskHoldId::generate(),
        serde_json::from_value(task).unwrap(),
        chrono::Utc::now(),
        None,
        TaskHoldReason::Legal,
    )
    .unwrap();
    let encoded = serde_json::to_string(&hold).unwrap();
    sql_query("INSERT INTO hubuum_control.task_retention_holds(id,task_identity,material,encoded_bytes) SELECT (encoded::jsonb->>'id')::uuid,(encoded::jsonb->>'task')::uuid,encoded::jsonb,octet_length(encoded) FROM (VALUES ($1::text)) input(encoded)")
        .bind::<Text,_>(&encoded).execute(connection).await?;
    sql_query("UPDATE hubuum_control.task_retention_control SET revision=revision+1,retention_bytes=retention_bytes+$1+39 WHERE id=1")
        .bind::<BigInt,_>(encoded.len() as i64).execute(connection).await?;
    Ok(())
}

#[rstest]
#[case::published_result(true, false, false)]
#[case::abandoned_staging(false, false, true)]
#[case::held_staging(false, true, false)]
#[tokio::test]
async fn ordinary_artifact_cleanup_guard_preserves_results_and_holds(
    #[case] published: bool,
    #[case] held: bool,
    #[case] expected: bool,
) {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool, async |connection| {
        setup(connection).await?;
        let (id, artifact) = expired_artifact(connection, 0, published).await?;
        if held {
            hold_task(connection, id).await?;
        }
        let allowed =
            sql_query("SELECT public.hubuum_task_artifact_cleanup_allowed($1) AS allowed")
                .bind::<SqlUuid, _>(artifact)
                .get_result::<Flag>(connection)
                .await?
                .allowed;
        assert_eq!(allowed, expected);
        connection
            .batch_execute("ROLLBACK TO SAVEPOINT retention_fixture")
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
}

#[rstest]
#[case::ordinary(false)]
#[case::temporary_shadows(true)]
#[tokio::test]
async fn protected_artifact_purge_is_bounded_and_removes_physical_obligations_before_acknowledging(
    #[case] temporary_shadows: bool,
) {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool, async |connection| {
        setup(connection).await?;
        let (_, artifact) = expired_artifact(connection, 0, true).await?;
        if temporary_shadows {
            connection.batch_execute("CREATE TEMP TABLE artifact_attempts(artifact_id UUID); CREATE TEMP TABLE artifact_chunks(artifact_id UUID);").await?;
        }
        let (ticket, proof) = prepare(connection, TaskPurgeScope::ExpiredOutputs).await?;
        let mut complete = false;
        for _ in 0..32 {
            let result = execute(connection, &ticket, &proof, 2, 4096).await?;
            assert!(result["rows"].as_i64().unwrap()<=2 && result["bytes"].as_i64().unwrap()<=4096);
            if result["state"]=="removed" { complete=true; break; }
            assert_eq!(result["state"], "more");
        }
        assert!(complete);
        let absent=sql_query("SELECT NOT EXISTS(SELECT 1 FROM public.artifact_chunks WHERE artifact_id=$1) AND NOT EXISTS(SELECT 1 FROM public.artifact_task_owners WHERE artifact_id=$1) AND EXISTS(SELECT 1 FROM public.artifact_attempts WHERE artifact_id=$1 AND state='discarded' AND manifest IS NULL) AS allowed")
            .bind::<SqlUuid,_>(artifact).get_result::<Flag>(connection).await?.allowed;
        assert!(absent);
        connection.batch_execute("ROLLBACK TO SAVEPOINT retention_fixture").await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
}

#[tokio::test]
async fn abandoned_unpublished_artifact_does_not_wait_for_result_expiry() {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool, async |connection| {
        setup(connection).await?;
        expired_artifact(connection, 0, false).await?;
        let (ticket, proof) = prepare(connection, TaskPurgeScope::ExpiredOutputs).await?;
        let result = execute(connection, &ticket, &proof, 1000, 16777216).await?;
        assert_eq!(result["state"], "removed");
        connection
            .batch_execute("ROLLBACK TO SAVEPOINT retention_fixture")
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
}

#[rstest]
#[case::hold(false)]
#[case::spool_grace(true)]
#[tokio::test]
async fn protected_artifact_purge_preserves_blocked_bytes_and_reservations(#[case] spool: bool) {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool, async |connection| {
        setup(connection).await?;
        let (id, artifact) = expired_artifact(connection, if spool { 1024 } else { 0 }, !spool).await?;
        let (ticket, proof) = prepare(connection, TaskPurgeScope::ExpiredOutputs).await?;
        if !spool {
            hold_task(connection, id).await?;
        }
        let result = execute(connection, &ticket, &proof, 2, 4096).await?;
        if spool { assert_eq!(result["state"],"more"); }
        else { assert_eq!(result,json!({"state":"blocked","reason":"held"})); }
        let retained=sql_query("SELECT (SELECT count(*) FROM artifact_chunks WHERE artifact_id=$1)=20 AND EXISTS(SELECT 1 FROM artifact_task_owners WHERE artifact_id=$1 AND (NOT $2 OR cleanup_after>clock_timestamp()+($3-1)*interval '1 second')) AS allowed")
            .bind::<SqlUuid,_>(artifact).bind::<Bool,_>(spool)
            .bind::<BigInt,_>(hubuum_storage_core::artifacts::LOCAL_SPOOL_CLEANUP_GRACE.as_secs() as i64)
            .get_result::<Flag>(connection).await?.allowed;
        assert!(retained);
        connection.batch_execute("ROLLBACK TO SAVEPOINT retention_fixture").await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
}

#[tokio::test]
async fn import_receipt_allows_cancellation_but_excludes_purge_lock() {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(2);
    let id = with_transaction(&pool, async |connection| {
        assume_owner(connection).await?;
        task(connection, "import").await
    })
    .await
    .unwrap();
    let result = with_transaction(&pool, async |connection| {
        assume_owner(connection).await?;
        sql_query("INSERT INTO import_task_results(task_id,entity_kind,action,outcome) VALUES($1,'object','create','success')")
            .bind::<Integer, _>(id)
            .execute(connection)
            .await?;
        // The child remains uncommitted while a separate transaction takes the
        // same parent lock used by cancellation and ordinary lease updates.
        with_transaction(&pool, async |other| {
            assume_owner(other).await?;
            sql_query("SELECT id FROM tasks WHERE id=$1 FOR NO KEY UPDATE NOWAIT")
                .bind::<Integer, _>(id)
                .execute(other)
                .await?;
            Ok::<_, PostgresStorageError>(())
        })
        .await?;
        with_transaction(&pool, async |other| {
            assume_owner(other).await?;
            sql_query("SELECT set_config('hubuum.test_task_id',$1,true)")
                .bind::<Text, _>(id.to_string())
                .execute(other)
                .await?;
            other
                .batch_execute(
                    "DO $$ BEGIN
                        PERFORM 1 FROM public.tasks
                            WHERE id=current_setting('hubuum.test_task_id')::integer
                            FOR UPDATE NOWAIT;
                        RAISE EXCEPTION 'Purge parent lock admitted an uncommitted attachment';
                    EXCEPTION WHEN lock_not_available THEN NULL; END $$",
                )
                .await?;
            Ok::<_, PostgresStorageError>(())
        })
        .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await;
    with_transaction(&pool, async |connection| {
        assume_owner(connection).await?;
        sql_query("DELETE FROM tasks WHERE id=$1")
            .bind::<Integer, _>(id)
            .execute(connection)
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
    result.unwrap();
}

#[tokio::test]
async fn parent_removal_never_cascades_past_the_child_row_budget() {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool,async |connection| {
        setup(connection).await?;
        let id=task(connection,"import").await?;
        sql_query("INSERT INTO import_task_results(task_id,entity_kind,action,outcome) SELECT $1,'object','create','success' FROM generate_series(1,3)").bind::<Integer,_>(id).execute(connection).await?;
        let (ticket,proof)=prepare(connection,TaskPurgeScope::TaskDetails).await?;
        let progress=execute(connection,&ticket,&proof,2,16_777_216).await?;
        assert_eq!(progress["rows"],2); assert_eq!(progress["state"],"more");
        let remaining=sql_query("SELECT count(*) FROM import_task_results WHERE task_id=$1").bind::<Integer,_>(id).get_result::<Count>(connection).await?.count;
        assert_eq!(remaining,1);
        execute(connection,&ticket,&proof,2,16_777_216).await?;
        let complete=execute(connection,&ticket,&proof,2,16_777_216).await?;
        assert_eq!(complete["state"],"removed");
        let exists=sql_query("SELECT EXISTS(SELECT 1 FROM tasks WHERE id=$1) AS allowed").bind::<Integer,_>(id).get_result::<Flag>(connection).await?.allowed;
        assert!(!exists);
        connection.batch_execute("ROLLBACK TO SAVEPOINT retention_fixture").await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
}

#[rstest]
#[case::equivalent_rfc3339_instant(false)]
#[case::changed_eligibility_instant(true)]
#[tokio::test]
async fn purge_ticket_timestamp_roundtrip_preserves_exact_instant(#[case] changed: bool) {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool, async move |connection| {
        setup(connection).await?;
        task(connection, "import").await?;
        let (ticket, proof) = prepare(connection, TaskPurgeScope::TaskDetails).await?;
        let mut request = serde_json::to_value(&ticket).unwrap();
        let at =
            ticket.manifest().eligible_at() + chrono::Duration::microseconds(i64::from(changed));
        request["manifest"]["eligible_at"] = json!(
            at.with_timezone(&chrono::FixedOffset::east_opt(3600).unwrap())
                .to_rfc3339()
        );
        let result =
            sql_query("SELECT public.hubuum_task_purge_execute($1,$2,100,16777216) AS material")
                .bind::<Jsonb, _>(request)
                .bind::<Jsonb, _>(proof)
                .get_result::<Material>(connection)
                .await;
        if changed {
            assert!(matches!(
                result,
                Err(diesel::result::Error::DatabaseError(
                    diesel::result::DatabaseErrorKind::SerializationFailure,
                    _
                ))
            ));
        } else {
            assert_eq!(result?.material["state"], "removed");
        }
        connection
            .batch_execute("ROLLBACK TO SAVEPOINT retention_fixture")
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
}

#[rstest]
#[case::profile(
    "schema_profiling",
    "INSERT INTO schema_profile_outputs(task_id,report,output_expires_at)
     VALUES($1,'{}',(clock_timestamp() AT TIME ZONE 'UTC')-interval '1 minute')"
)]
#[case::backup(
    "backup",
    "INSERT INTO backup_task_outputs(task_id,document,byte_size,sha256,output_expires_at)
     VALUES($1,'retained',8,repeat('0',64),(clock_timestamp() AT TIME ZONE 'UTC')-interval '1 minute')"
)]
#[tokio::test]
async fn output_only_purge_preserves_task_and_owned_results_without_a_details_deadline(
    #[case] kind: &str,
    #[case] insert_output: &str,
) {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool,async |connection| {
        setup(connection).await?;
        let id=task(connection,kind).await?;
        sql_query("UPDATE tasks SET detail_expires_at=NULL WHERE id=$1").bind::<Integer,_>(id).execute(connection).await?;
        sql_query("INSERT INTO import_task_results(task_id,entity_kind,action,outcome) VALUES($1,'object','create','success')").bind::<Integer,_>(id).execute(connection).await?;
        sql_query(insert_output).bind::<Integer,_>(id).execute(connection).await?;
        let (ticket,proof)=prepare(connection,TaskPurgeScope::ExpiredOutputs).await?;
        let result=execute(connection,&ticket,&proof,100,16_777_216).await?;
        assert_eq!(result["state"],"removed");
        let visible=sql_query("SELECT public.hubuum_task_details_visible($1) AND NOT public.hubuum_task_outputs_visible($1) AS allowed").bind::<Integer,_>(id).get_result::<Flag>(connection).await?.allowed;
        assert!(visible);
        assert_eq!(sql_query("SELECT count(*) FROM import_task_results WHERE task_id=$1").bind::<Integer,_>(id).get_result::<Count>(connection).await?.count,1);
        connection.batch_execute("ROLLBACK TO SAVEPOINT retention_fixture").await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
}

#[rstest]
#[case::details(TaskPurgeScope::TaskDetails)]
#[case::outputs(TaskPurgeScope::ExpiredOutputs)]
#[tokio::test]
async fn late_output_attachment_is_rejected_after_the_scoped_intent(#[case] scope: TaskPurgeScope) {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool,async move |connection| {
        setup(connection).await?;
        let id=task(connection,"schema_profiling").await?;
        sql_query("INSERT INTO schema_profile_outputs(task_id,report,output_expires_at) VALUES($1,'{}',now()-interval '1 minute')").bind::<Integer,_>(id).execute(connection).await?;
        prepare(connection,scope).await?;
        connection.batch_execute("SAVEPOINT attachment").await?;
        let result=sql_query("UPDATE schema_profile_outputs SET report='{\"late\":true}' WHERE task_id=$1").bind::<Integer,_>(id).execute(connection).await;
        assert!(matches!(result,Err(diesel::result::Error::DatabaseError(diesel::result::DatabaseErrorKind::CheckViolation,_))));
        connection.batch_execute("ROLLBACK TO SAVEPOINT retention_fixture").await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
}

#[tokio::test]
async fn an_oversized_target_does_not_starve_another_target_in_the_manifest() {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool,async |connection| {
        setup(connection).await?;
        let large=task(connection,"import").await?; let small=task(connection,"import").await?;
        sql_query("INSERT INTO import_task_results(task_id,entity_kind,action,outcome,details) VALUES($1,'object','create','success',to_jsonb(repeat('x',50000)))").bind::<Integer,_>(large).execute(connection).await?;
        let (ticket,proof)=prepare(connection,TaskPurgeScope::TaskDetails).await?;
        let result=execute(connection,&ticket,&proof,100,16000).await?;
        assert_eq!(result["state"],"more");
        let removed=sql_query("SELECT NOT EXISTS(SELECT 1 FROM tasks WHERE id=$1) AND EXISTS(SELECT 1 FROM tasks WHERE id=$2) AS allowed").bind::<Integer,_>(small).bind::<Integer,_>(large).get_result::<Flag>(connection).await?.allowed;
        assert!(removed);
        connection.batch_execute("ROLLBACK TO SAVEPOINT retention_fixture").await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
}

#[rstest]
#[case::missing_scope(None, Some(1))]
#[case::missing_limit(Some("task_details"), None)]
#[tokio::test]
async fn purge_preparation_requires_a_scope_and_a_bound(
    #[case] scope: Option<&str>,
    #[case] limit: Option<i32>,
) {
    use diesel::sql_types::Nullable;

    let pool = integration_test_pool(1);
    let mut connection = pool.get().await.unwrap();
    let error = sql_query("SELECT public.hubuum_task_purge_prepare($1,$2,$3)")
        .bind::<SqlUuid, _>(Uuid::new_v4())
        .bind::<Nullable<Text>, _>(scope)
        .bind::<Nullable<Integer>, _>(limit)
        .execute(&mut connection)
        .await
        .unwrap_err();
    assert!(
        matches!(error, diesel::result::Error::DatabaseError(_, ref info)
            if info.message() == "Invalid bounded task purge request"),
        "{error:?}"
    );
}

#[tokio::test]
async fn purge_rejects_an_inherited_repeatable_read_snapshot() {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    let mut connection = pool.get().await.unwrap();
    let result = connection
        .transaction::<(), diesel::result::Error, _>(async |connection| {
            connection
                .batch_execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .await?;
            diesel::select(diesel::dsl::sql::<Integer>("1"))
                .get_result::<i32>(connection)
                .await?;
            sql_query("SELECT public.hubuum_task_purge_prepare($1,'task_details',1)")
                .bind::<SqlUuid, _>(Uuid::new_v4())
                .execute(connection)
                .await?;
            Ok(())
        })
        .await;
    let error = result.unwrap_err();
    assert!(
        matches!(error,diesel::result::Error::DatabaseError(_,ref info) if info.message()=="Task purge requires READ COMMITTED"),
        "{error:?}"
    );
}

async fn wait_for_blocked_backend(
    holder: &mut PostgresConnection,
    pid: i32,
    timeout_message: &'static str,
) -> Result<(), PostgresStorageError> {
    use std::time::Duration;

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let wait = sql_query("SELECT pg_backend_pid()=ANY(pg_blocking_pids($1)) AS allowed")
                .bind::<Integer, _>(pid)
                .get_result::<Flag>(holder)
                .await?;
            if wait.allowed {
                return Ok(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| PostgresStorageError::database(timeout_message))?
}

#[tokio::test]
async fn purge_skips_a_deadline_extended_while_waiting_for_the_parent_lock() {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(2);
    // Commit only the row both transactions need to see. Keep activation,
    // the second candidate and the purge intent inside the fixture savepoint.
    let first = with_transaction(&pool, async |connection| {
        assume_owner(connection).await?;
        connection
            .batch_execute("SET LOCAL TIME ZONE 'UTC'")
            .await?;
        let id = task(connection, "import").await?;
        sql_query(
            "UPDATE public.tasks SET retention_policy_revision=0,detail_expires_at=finished_at
             WHERE id=$1",
        )
        .bind::<Integer, _>(id)
        .execute(connection)
        .await?;
        Ok::<_, PostgresStorageError>(id)
    })
    .await
    .unwrap();
    let result = with_transaction(&pool, async |selector| {
        setup(selector).await?;
        selector.batch_execute("SET LOCAL TIME ZONE 'UTC'").await?;
        let second = task(selector, "import").await?;
        let pid = sql_query("SELECT pg_backend_pid() AS id")
            .get_result::<Id>(selector)
            .await?
            .id;
        let (locked, ready) = tokio::sync::oneshot::channel();
        let writer = with_transaction(&pool, async move |writer| {
            assume_owner(writer).await?;
            sql_query("SELECT id FROM public.tasks WHERE id=$1 FOR UPDATE")
                .bind::<Integer, _>(first)
                .get_result::<Id>(writer)
                .await?;
            locked.send(()).unwrap();
            // The selector must already have observed the old deadline.
            wait_for_blocked_backend(writer, pid, "Purge did not wait for the parent row").await?;
            sql_query(
                "UPDATE public.tasks
                 SET detail_expires_at=(now() AT TIME ZONE 'UTC')+interval '2 days' WHERE id=$1",
            )
            .bind::<Integer, _>(first)
            .execute(writer)
            .await?;
            Ok::<_, PostgresStorageError>(())
        });
        let selection = async {
            ready
                .await
                .map_err(|_| PostgresStorageError::database("Parent lock failed"))?;
            let row = sql_query(
                "SELECT coalesce(public.hubuum_task_purge_prepare($1,'task_details',1),
                                 'null'::jsonb) AS material",
            )
            .bind::<SqlUuid, _>(Uuid::new_v4())
            .get_result::<Material>(selector)
            .await?;
            Ok::<_, PostgresStorageError>(row.material)
        };
        let (changed, selected) = tokio::join!(writer, selection);
        changed?;
        let selected = selected?;
        let expected = sql_query(
            "SELECT to_jsonb(logical_identity #>> '{subject,identity,identity}') AS material
             FROM public.tasks WHERE id=$1",
        )
        .bind::<Integer, _>(second)
        .get_result::<Material>(selector)
        .await?;
        selector
            .batch_execute("ROLLBACK TO SAVEPOINT retention_fixture")
            .await?;
        Ok::<_, PostgresStorageError>((selected, expected.material))
    })
    .await;
    with_transaction(&pool, async |connection| {
        assume_owner(connection).await?;
        sql_query("DELETE FROM public.tasks WHERE id=$1")
            .bind::<Integer, _>(first)
            .execute(connection)
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
    let (selected, expected) = result.unwrap();
    let ticket: Option<TaskPurgeTicket> = serde_json::from_value(selected).unwrap();
    let ticket = ticket.expect("the replaced task must not consume the only manifest slot");
    let expected: TaskIdentity = serde_json::from_value(expected).unwrap();
    assert_eq!(ticket.manifest().tasks(), &[expected]);
}

#[tokio::test]
async fn output_only_intent_rejects_a_writer_using_an_older_repeatable_read_snapshot() {
    use diesel::result::{DatabaseErrorKind, Error as DieselError};
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let id = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        let id = task(connection, "export").await?;
        sql_query("INSERT INTO export_task_outputs(task_id,content_type,json_output,meta_json,warnings_json,output_expires_at) VALUES($1,'application/json','{}','{}','[]',now()-interval '1 minute')")
            .bind::<Integer,_>(id).execute(connection).await?;
        Ok::<_, PostgresStorageError>(id)
    })
    .await
    .unwrap();
    let mut connection = fixture.pool.get().await.unwrap();
    let result = connection
        .transaction::<_, PostgresStorageError, _>(async |connection| {
            connection
                .batch_execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .await?;
            assume_owner(connection).await?;
            sql_query("SELECT count(*) FROM tasks WHERE id=$1")
                .bind::<Integer, _>(id)
                .get_result::<Count>(connection)
                .await?;
            with_transaction(&fixture.pool, async |other| {
                assume_owner(other).await?;
                prepare(other, TaskPurgeScope::ExpiredOutputs).await?;
                Ok::<_, PostgresStorageError>(())
            })
            .await?;
            connection
                .batch_execute("SAVEPOINT stale_attachment")
                .await?;
            let write =
                sql_query("UPDATE export_task_outputs SET json_output='{}' WHERE task_id=$1")
                    .bind::<Integer, _>(id)
                    .execute(connection)
                    .await;
            connection
                .batch_execute("ROLLBACK TO SAVEPOINT stale_attachment")
                .await?;
            Ok(write)
        })
        .await;
    drop(connection);
    with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        sql_query("DELETE FROM tasks WHERE id=$1")
            .bind::<Integer, _>(id)
            .execute(connection)
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
    fixture.finish().await;
    let write = result.unwrap();
    assert!(
        matches!(
            write,
            Err(DieselError::DatabaseError(
                DatabaseErrorKind::SerializationFailure,
                _
            ))
        ),
        "old snapshots must not miss the output-only tombstone: {write:?}"
    );
}

#[tokio::test]
async fn runtime_has_only_operation_shaped_access_to_protected_receipts() {
    if !database_role_tests_enabled() {
        return;
    }
    let pool = integration_test_pool(1);
    let allowed=with_transaction(&pool,async |connection| {
        Ok::<_,PostgresStorageError>(sql_query("SELECT NOT has_table_privilege(current_user,(SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='hubuum_control' AND c.relname='task_receipts'),'SELECT,INSERT,UPDATE,DELETE') AND NOT has_table_privilege(current_user,(SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='hubuum_control' AND c.relname='erased_task_key_reservations'),'SELECT,INSERT,UPDATE,DELETE') AND has_function_privilege(current_user,'public.hubuum_reserved_task_key(text)','EXECUTE') AND has_function_privilege(current_user,'public.hubuum_task_receipt_read(uuid,text)','EXECUTE') AND NOT has_function_privilege(current_user,'public.hubuum_task_purge_block(uuid,text,timestamptz)','EXECUTE') AS allowed").get_result::<Flag>(connection).await?.allowed)
    }).await.unwrap();
    assert!(allowed);
}

#[tokio::test]
async fn task_child_graph_is_an_explicit_bounded_deletion_allowlist() {
    let pool = integration_test_migration_pool(1);
    let edges=with_transaction(&pool,async |connection| {
        let rows=sql_query("WITH RECURSIVE relations(oid) AS (SELECT 'public.tasks'::regclass::oid UNION SELECT c.conrelid FROM pg_constraint c JOIN relations p ON p.oid=c.confrelid WHERE c.contype='f') SELECT jsonb_build_object('child',c.conrelid::regclass::text,'parent',c.confrelid::regclass::text,'delete',c.confdeltype::text,'columns',(SELECT jsonb_agg(a.attname ORDER BY k.ordinality) FROM unnest(c.conkey) WITH ORDINALITY k(attnum,ordinality) JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.attnum)) AS material FROM pg_constraint c WHERE c.contype='f' AND c.confrelid IN (SELECT oid FROM relations) ORDER BY c.conrelid::regclass::text").load::<Material>(connection).await?;
        Ok::<_,PostgresStorageError>(rows.into_iter().map(|r|r.material).collect::<Vec<_>>())
    }).await.unwrap();
    assert_eq!(
        edges,
        vec![
            json!({"child":"backup_task_outputs","parent":"tasks","delete":"c","columns":["task_id"]}),
            json!({"child":"class_computation_state","parent":"tasks","delete":"n","columns":["active_task_id"]}),
            json!({"child":"export_task_outputs","parent":"tasks","delete":"c","columns":["task_id"]}),
            json!({"child":"import_task_results","parent":"tasks","delete":"c","columns":["task_id"]}),
            json!({"child":"remote_call_results","parent":"tasks","delete":"c","columns":["task_id"]}),
            json!({"child":"schema_impact_findings","parent":"schema_validation_work","delete":"c","columns":["task_id"]}),
            json!({"child":"schema_profile_outputs","parent":"tasks","delete":"c","columns":["task_id"]}),
            json!({"child":"schema_repair_reports","parent":"schema_validation_work","delete":"c","columns":["task_id"]}),
            json!({"child":"schema_validation_work","parent":"tasks","delete":"c","columns":["task_id"]}),
        ]
    );
}

struct AdmissionFixture {
    pool: hubuum_storage_postgres::PostgresPool,
    control: Value,
    application: Value,
    principal: i32,
    owner: hubuum_domain::PrincipalIdentity,
}
impl AdmissionFixture {
    async fn new() -> Self {
        let pool = integration_test_migration_pool(3);
        let (control,application,principal,owner)=with_transaction(&pool,async |connection| {
            assume_owner(connection).await?;
            let control=sql_query("SELECT to_jsonb(c) AS material FROM hubuum_control.task_retention_control c WHERE id=1").get_result::<Material>(connection).await?.material;
            assert_eq!(control["activation"]["state"],"disabled");
            let application=sql_query("SELECT to_jsonb(c) AS material FROM hubuum_control.application_control c WHERE id=1").get_result::<Material>(connection).await?.material;
            let value=sql_query("INSERT INTO principals(kind,name) VALUES('human',$1) RETURNING jsonb_build_object('id',id,'identity',logical_identity #>> '{subject,identity,identity}') AS material")
                .bind::<Text,_>(format!("receipt_fixture_{}",Uuid::new_v4().simple())).get_result::<Material>(connection).await?.material;
            Ok::<_,PostgresStorageError>((control,application,value["id"].as_i64().unwrap() as i32,serde_json::from_value(value["identity"].clone()).unwrap()))
        }).await.unwrap();
        let fixture = Self {
            pool,
            control,
            application,
            principal,
            owner,
        };
        use hubuum_storage_core::TaskRetentionStorage;
        let admin = fixture.admin();
        for activation in [
            hubuum_storage_core::TaskReceiptActivation::Backfilling {
                key_fingerprint: fixture.key(),
            },
            hubuum_storage_core::TaskReceiptActivation::Protected {
                key_fingerprint: fixture.key(),
            },
        ] {
            let current = admin.read_task_control().await.unwrap();
            let next = current.with_activation(activation).unwrap();
            admin
                .commit_task_control(
                    hubuum_storage_core::TaskControlChange::new(current, next).unwrap(),
                )
                .await
                .unwrap();
        }
        fixture
    }
    fn admin(&self) -> hubuum_storage_postgres::PostgresStorage {
        hubuum_storage_postgres::PostgresStorage::unobserved(self.pool.clone())
    }
    fn runtime(&self) -> hubuum_storage_postgres::PostgresStorage {
        hubuum_storage_postgres::PostgresStorage::unobserved(integration_test_pool(3))
    }
    fn key(&self) -> hubuum_storage_core::ControlKeyFingerprint {
        hubuum_storage_core::ControlKeyFingerprint::new("a".repeat(64)).unwrap()
    }
    async fn hold_change(&self, release: bool) -> TaskHoldChange {
        use hubuum_storage_core::TaskRetentionStorage;
        let storage = self.admin();
        // Independent holds also protect stable task identities absent after restore.
        let hold = TaskRetentionHold::new(
            TaskHoldId::generate(),
            TaskIdentity::generate(),
            Utc::now(),
            None,
            TaskHoldReason::Operator,
        )
        .unwrap();
        if release {
            let state = storage.read_task_control().await.unwrap();
            storage
                .change_task_hold(TaskHoldChange::new(&state, hold.clone()))
                .await
                .unwrap();
        }
        let state = storage.read_task_control().await.unwrap();
        let desired = if release {
            hold.release(Utc::now()).unwrap()
        } else {
            hold
        };
        TaskHoldChange::new(&state, desired)
    }
    fn request(&self) -> hubuum_storage_core::StorageTaskCreateRequest {
        self.request_with_key(
            "native_fixture",
            ProtectedTaskKey::new("c".repeat(64)).unwrap(),
        )
    }
    fn request_with_key(&self, raw: &str, protected: ProtectedTaskKey) -> StorageTaskCreateRequest {
        use hubuum_storage_core::{
            StorageTaskKind, TaskReceiptBinding, TaskRequestFingerprint, TaskSubmissionLookup,
        };
        let lookup = TaskSubmissionLookup::new(
            TaskSubmissionIdentity::new(self.owner, protected),
            StorageTaskKind::Import,
            TaskRequestFingerprint::new("d".repeat(64)).unwrap(),
        );
        StorageTaskCreateRequest::builder(
            StorageTaskKind::Import,
            hubuum_domain::PrincipalId::new(self.principal).unwrap(),
            json!({"changes":[]}),
            1,
        )
        .idempotency_key(Some(hubuum_task_core::IdempotencyKey::new(raw).unwrap()))
        .receipt_binding(Some(TaskReceiptBinding::new(lookup, self.key())))
        .try_build()
        .unwrap()
    }
    async fn claim_import(
        &self,
        storage: &PostgresStorage,
        duration: StorageTaskLeaseDuration,
    ) -> StorageTaskClaim {
        use hubuum_storage_core::{TaskActivationOutcome, TaskQueueStorage};
        use hubuum_storage_postgres::test_support::claim_task_by_id_with_lease;

        let admission = protected_admission(storage, self.request()).await;
        let TaskActivationOutcome::Activated(task) =
            storage.activate_task_submission(admission).await.unwrap()
        else {
            panic!("fixture must activate the import");
        };
        claim_task_by_id_with_lease(&self.pool, task.id(), duration)
            .await
            .unwrap()
    }

    async fn unregister_workers(&self, requests: &[StorageTaskClaimRequest]) {
        let workers: Vec<_> = requests
            .iter()
            .map(|request| request.worker().as_string())
            .collect();
        with_transaction(&self.pool, async |connection| {
            assume_owner(connection).await?;
            sql_query(
                "DELETE FROM hubuum_control.task_workers WHERE worker_identity::text = ANY($1)",
            )
            .bind::<Array<Text>, _>(workers)
            .execute(connection)
            .await?;
            Ok::<_, PostgresStorageError>(())
        })
        .await
        .unwrap();
    }

    async fn finish(self) {
        with_transaction(&self.pool,async |connection| {
            assume_owner(connection).await?;
            sql_query("DELETE FROM tasks WHERE submitted_by=$1").bind::<Integer,_>(self.principal).execute(connection).await?;
            sql_query("DELETE FROM principals WHERE id=$1").bind::<Integer,_>(self.principal).execute(connection).await?;
            connection.batch_execute("DELETE FROM hubuum_control.task_purge_targets; DELETE FROM hubuum_control.task_purge_batches; DELETE FROM hubuum_control.task_receipts; DELETE FROM hubuum_control.task_retention_holds;").await?;
            sql_query("UPDATE hubuum_control.task_retention_control SET (revision,hold_release_revision,activation,receipt_expiry_floor,current_policy_revision,receipt_count,receipt_bytes,retention_bytes,reapplied_incarnation,reapplied_revision)=(SELECT r.revision,r.hold_release_revision,r.activation,r.receipt_expiry_floor,r.current_policy_revision,r.receipt_count,r.receipt_bytes,r.retention_bytes,r.reapplied_incarnation,r.reapplied_revision FROM jsonb_populate_record(NULL::hubuum_control.task_retention_control,$1) r) WHERE id=1").bind::<Jsonb,_>(self.control).execute(connection).await?;
            sql_query("UPDATE hubuum_control.application_control SET (incarnation,reapplication_revision,released_revision,checkpoint,pending_restore)=(SELECT r.incarnation,r.reapplication_revision,r.released_revision,r.checkpoint,r.pending_restore FROM jsonb_populate_record(NULL::hubuum_control.application_control,$1) r) WHERE id=1").bind::<Jsonb,_>(self.application).execute(connection).await?;
            Ok::<_,PostgresStorageError>(())
        }).await.unwrap();
    }
}

#[rstest]
#[case::state_valid(false, false)]
#[case::state_invalid(false, true)]
#[case::capture_valid(true, false)]
#[case::capture_invalid(true, true)]
#[tokio::test]
async fn native_snapshot_readers_validate_receipt_material(
    #[case] capture: bool,
    #[case] invalid: bool,
) {
    use hubuum_storage_core::{
        StorageErrorKind, StorageTaskSubmissionOutcome, TaskQueueStorage, TaskRetentionStorage,
    };
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let StorageTaskSubmissionOutcome::PendingProtection(ticket) =
        storage.create_task(fixture.request()).await.unwrap()
    else {
        panic!("pending admission")
    };
    if invalid {
        with_transaction(&fixture.pool, async |connection| {
            assume_owner(connection).await?;
            sql_query("UPDATE hubuum_control.task_receipts SET material=jsonb_set(material,'{window_secs}','0'::jsonb) WHERE generation=$1")
                .bind::<SqlUuid, _>(ticket.receipt().generation().value())
                .execute(connection).await?;
            Ok::<_, PostgresStorageError>(())
        }).await.unwrap();
    }
    let result = if capture {
        storage
            .capture_control_checkpoint()
            .await
            .map(|value| value.task_control().clone())
    } else {
        storage.read_task_control().await
    };
    fixture.finish().await;
    if invalid {
        assert_eq!(result.unwrap_err().kind(), StorageErrorKind::Backend);
    } else {
        assert_eq!(
            result
                .unwrap()
                .receipt(ticket.receipt().submission())
                .unwrap()
                .ticket(),
            &ticket
        );
    }
}

#[tokio::test]
async fn native_adapter_satisfies_shared_protected_admission_contract() {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let result = hubuum_storage_conformance::verify_protected_task_admission(
        &fixture.runtime(),
        fixture.request(),
        hubuum_storage_core::DeletionCheckpointIdentity::new("b".repeat(64)).unwrap(),
    )
    .await;
    fixture.finish().await;
    result.unwrap();
}

#[tokio::test]
async fn protected_admission_rolls_back_when_reapplication_exceeds_the_authority_revision() {
    use hubuum_storage_core::{StorageErrorKind, TaskQueueStorage};

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    // Keep the incarnation valid. Only decoding the full application state
    // catches a reapplication receipt ahead of the deletion authority.
    let changed = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        let changed = sql_query(
            "UPDATE hubuum_control.application_control a
             SET checkpoint=NULL, reapplication_revision=(d.material->>'revision')::bigint+1
             FROM hubuum_control.deletion_authority d WHERE a.id=1 AND d.id=1",
        )
        .execute(connection)
        .await?;
        Ok::<_, PostgresStorageError>(changed)
    })
    .await;
    let result = storage.create_task(fixture.request()).await;
    let retained = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        let rows = sql_query(
            "SELECT (SELECT count(*) FROM public.tasks WHERE submitted_by=$1)
                  + (SELECT count(*) FROM hubuum_control.task_receipts
                     WHERE principal_identity=$2) AS count",
        )
        .bind::<Integer, _>(fixture.principal)
        .bind::<SqlUuid, _>(Uuid::from_bytes(*fixture.owner.as_bytes()))
        .get_result::<Count>(connection)
        .await?;
        Ok::<_, PostgresStorageError>(rows.count)
    })
    .await;
    fixture.finish().await;

    assert_eq!(changed.unwrap(), 1);
    assert_eq!(
        result.unwrap_err().kind(),
        StorageErrorKind::ValidationFailed
    );
    assert_eq!(retained.unwrap(), 0);
}

#[rstest]
#[case::commit(false)]
#[case::connection_loss_before_commit(true)]
#[tokio::test]
async fn contending_protected_submissions_reserve_one_generation(#[case] disconnect: bool) {
    use std::time::Duration;

    use hubuum_storage_core::StorageTaskSubmissionOutcome::{
        DuplicatePendingProtection, PendingProtection,
    };
    use hubuum_storage_core::{
        StorageErrorKind, TaskCapacityStorage, TaskQueueStorage, TaskRetentionStorage,
    };
    use hubuum_storage_postgres::test_support::terminate_backend;
    use hubuum_storage_postgres::{PostgresFaultController, with_connection};
    use tokio::time::timeout;

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let observer = integration_test_pool(1);
    let request = fixture.request();
    let before = storage.task_capacity_snapshot().await.unwrap();
    let pause = PostgresFaultController::pausing(PostgresFaultPoint::TransactionBeforeCommit);
    let first = pause.run(storage.create_task(request.clone()));
    let contender = async {
        let pid = pause.wait_until_reached().await.backend_pid().unwrap();
        let release = async {
            // Require a real lock wait on the first, still uncommitted admission.
            // A pair of sequential requests cannot establish this property.
            loop {
                let waiting = with_connection(&observer, async |connection| {
                    sql_query(
                        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                         WHERE datname=current_database() AND usename=current_user
                           AND $1=ANY(pg_blocking_pids(pid))) AS allowed",
                    )
                    .bind::<Integer, _>(pid)
                    .get_result::<Flag>(connection)
                    .await
                })
                .await
                .unwrap();
                if waiting.allowed {
                    break;
                }
                tokio::task::yield_now().await;
            }
            if disconnect {
                terminate_backend(&observer, pid).await.unwrap();
            }
            pause.resume();
        };
        tokio::join!(storage.create_task(request.clone()), release).0
    };
    let race = timeout(Duration::from_secs(15), async {
        tokio::join!(first, contender)
    })
    .await;
    // Retry the same key without relying on either caller's outcome.
    let retry = storage.create_task(request).await;
    let control = storage.read_task_control().await;
    let after = storage.task_capacity_snapshot().await;
    fixture.finish().await;

    let (first, second) = race.expect("the competing submission must block and then finish");
    let ticket = match (disconnect, first, second.unwrap()) {
        (true, Err(error), PendingProtection(ticket)) => {
            assert_eq!(error.kind(), StorageErrorKind::Backend);
            ticket
        }
        (false, Ok(PendingProtection(ticket)), DuplicatePendingProtection(same)) => {
            assert_eq!(ticket, same);
            ticket
        }
        outcomes => panic!("expected only the first committed submission to reserve: {outcomes:?}"),
    };
    let control = control.unwrap();
    assert_eq!(control.receipts().len(), 1);
    assert_eq!(control.receipts()[0].ticket(), &ticket);
    assert_eq!(retry.unwrap(), DuplicatePendingProtection(ticket));
    assert_eq!(
        after.unwrap().ordinary().outstanding(),
        before.ordinary().outstanding() + 1
    );
}

async fn protected_admission(
    storage: &PostgresStorage,
    request: StorageTaskCreateRequest,
) -> ProtectedTaskAdmission {
    use hubuum_storage_core::{
        DeletionCheckpointIdentity, DeletionControlStorage, StorageTaskSubmissionOutcome,
        TaskControlCheckpoint, TaskQueueStorage, TaskRetentionStorage,
    };

    let StorageTaskSubmissionOutcome::PendingProtection(ticket) =
        storage.create_task(request).await.unwrap()
    else {
        panic!("pending admission")
    };
    let state = storage.read_task_control().await.unwrap();
    let checkpoint = TaskControlCheckpoint::new(
        state.lineage(),
        state.epoch(),
        state.revision(),
        DeletionCheckpointIdentity::new("b".repeat(64)).unwrap(),
    )
    .unwrap();
    let fence = storage.read_application_control().await.unwrap().fence();
    ProtectedTaskAdmission::new(ticket, checkpoint, fence).unwrap()
}

#[cfg(feature = "query-capture")]
#[tokio::test]
async fn fresh_protected_admission_needs_no_standalone_capacity_lock_or_readbacks() {
    use hubuum_storage_core::{StorageTaskSubmissionOutcome, TaskQueueStorage};
    use hubuum_storage_postgres::capture_queries;

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let (result, queries) = capture_queries(storage.create_task(fixture.request())).await;
    fixture.finish().await;

    assert!(matches!(
        result.unwrap(),
        StorageTaskSubmissionOutcome::PendingProtection(_)
    ));
    // Retention lock, key lookup with capacity, insert with identity and
    // application control, then receipt admission.
    assert_eq!(queries.domain_queries(), 4, "{queries:?}");
}

async fn wait_precedes_task_write(
    holder: &mut PostgresConnection,
) -> Result<bool, PostgresStorageError> {
    use diesel::OptionalExtension;

    // Distinguish a pre-write wait from one in an accounting trigger,
    // where the backend would already hold a write lock on the task table.
    loop {
        let wait = sql_query(
            "SELECT NOT EXISTS (
                 SELECT 1 FROM pg_locks held WHERE held.pid=waiting.pid
                   AND held.relation='public.tasks'::regclass AND held.mode='RowExclusiveLock'
             ) AS allowed FROM pg_locks waiting
             WHERE NOT waiting.granted AND pg_backend_pid()=ANY(pg_blocking_pids(waiting.pid))",
        )
        .get_result::<Flag>(holder)
        .await
        .optional()?;
        if let Some(wait) = wait {
            return Ok(wait.allowed);
        }
        tokio::task::yield_now().await;
    }
}

#[rstest]
#[case::fresh(false)]
#[case::pending_replay(true)]
#[tokio::test]
async fn only_fresh_protected_admission_waits_for_capacity_before_insert(#[case] replay: bool) {
    use std::time::Duration;

    use hubuum_storage_core::StorageTaskSubmissionOutcome::{
        DuplicatePendingProtection, PendingProtection,
    };
    use hubuum_storage_core::TaskQueueStorage;

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let request = fixture.request();
    let previous = if replay {
        Some(protected_admission(&storage, request.clone()).await)
    } else {
        None
    };
    let holder = integration_test_pool(1);
    let result = with_transaction(&holder, async |connection| {
        connection
            .batch_execute("SAVEPOINT capacity; SELECT public.hubuum_task_capacity_lock()")
            .await?;
        let race = async {
            let submission = storage.create_task(request);
            tokio::pin!(submission);
            let before_insert = tokio::select! {
                done = &mut submission => return Ok((None, done)),
                wait = wait_precedes_task_write(connection) => wait?,
            };
            connection
                .batch_execute("ROLLBACK TO SAVEPOINT capacity")
                .await?;
            Ok::<_, PostgresStorageError>((Some(before_insert), submission.await))
        };
        tokio::time::timeout(Duration::from_secs(5), race)
            .await
            .map_err(|_| {
                PostgresStorageError::database(
                    "Admission neither completed nor waited for capacity",
                )
            })?
    })
    .await;
    fixture.finish().await;

    let (waited_before_insert, outcome) = result.unwrap();
    if let Some(admission) = previous {
        assert_eq!(waited_before_insert, None, "replay must bypass capacity");
        assert_eq!(
            outcome.unwrap(),
            DuplicatePendingProtection(admission.ticket().clone())
        );
    } else {
        assert_eq!(waited_before_insert, Some(true));
        assert!(matches!(outcome.unwrap(), PendingProtection(_)));
    }
}

#[cfg(feature = "query-capture")]
#[tokio::test]
async fn fresh_activation_loads_one_task_and_locks_a_shared_submitter_and_initiator_once() {
    use hubuum_storage_core::{TaskActivationOutcome, TaskQueueStorage};
    use hubuum_storage_postgres::capture_queries;

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let admission = protected_admission(&storage, fixture.request()).await;
    let (result, queries) = capture_queries(storage.activate_task_submission(admission)).await;
    fixture.finish().await;

    assert!(matches!(
        result.unwrap(),
        TaskActivationOutcome::Activated(_)
    ));
    assert_eq!(
        queries.queries_matching("FROM \"tasks\"") + queries.queries_matching("FROM public.tasks"),
        1,
        "{queries:?}"
    );
    assert_eq!(
        queries.queries_matching("FROM public.principals"),
        1,
        "{queries:?}"
    );
}

fn successful_import(lease: StorageTaskLease) -> StorageTaskCompletion {
    use hubuum_storage_core::{
        StorageTaskCompletionPayload, StorageTaskEventInput, StorageTaskResultCounts,
        StorageTaskTerminalStatus, StorageTaskTerminalUpdate,
    };
    StorageTaskCompletion::new(
        StorageTaskTerminalUpdate::new(
            lease,
            StorageTaskTerminalStatus::Succeeded,
            StorageTaskResultCounts::try_new(1, 1, 0).unwrap(),
        ),
        StorageTaskEventInput::new("succeeded", "Import completed"),
        StorageTaskCompletionPayload::Import,
    )
}

#[cfg(feature = "query-capture")]
#[tokio::test]
async fn protected_import_completion_locks_the_live_task_once() {
    use hubuum_storage_core::{
        StorageTaskTerminalStatus, TaskActivationOutcome, TaskExecutionStorage, TaskQueueStorage,
        TaskReceiptOutcome, TaskRetentionStorage,
    };
    use hubuum_storage_postgres::{capture_queries, test_support::claim_task_by_id};

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let admission = protected_admission(&storage, fixture.request()).await;
    let TaskActivationOutcome::Activated(task) =
        storage.activate_task_submission(admission).await.unwrap()
    else {
        panic!("fixture must activate the task");
    };
    let claim = claim_task_by_id(&fixture.pool, task.id()).await.unwrap();
    let completion = successful_import(claim.lease().clone());
    let (completed, queries) = capture_queries(storage.complete_task(completion)).await;
    let control = storage.read_task_control().await;
    fixture.finish().await;

    assert_eq!(
        control.unwrap().receipts()[0].outcome(),
        &TaskReceiptOutcome::Terminal {
            status: StorageTaskTerminalStatus::Succeeded,
            finished_at: completed.unwrap().finished_at().unwrap(),
            remote_side_effect: None,
        }
    );
    let locked_reads: usize = queries
        .query_counts()
        .iter()
        .filter(|(sql, _)| {
            sql.contains("FOR UPDATE")
                && (sql.contains("FROM \"tasks\"") || sql.contains("FROM public.tasks"))
        })
        .map(|(_, count)| count)
        .sum();
    assert_eq!(locked_reads, 1, "{queries:?}");
    assert_eq!(
        queries.queries_matching("hubuum_task_settlement_lock("),
        1,
        "{queries:?}"
    );
    // Kind, settlement lock, fenced live task with receipt, event, review
    // clock, terminal update and settlement. No class lookup for imports.
    assert_eq!(queries.domain_queries(), 7, "{queries:?}");
}

#[tokio::test]
async fn recovery_settles_two_receipts_against_successive_authority_revisions() {
    use hubuum_storage_core::{TaskExecutionStorage, TaskReceiptOutcome, TaskRetentionStorage};

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let second = fixture.request_with_key(
        "native_fixture_second",
        ProtectedTaskKey::new("e".repeat(64)).unwrap(),
    );
    for request in [fixture.request(), second] {
        protected_admission(&storage, request).await;
    }
    // Simulate two terminal transitions awaiting receipt settlement. The
    // second write must observe the first revision change in the same batch.
    let changed = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        let count = sql_query(
            "UPDATE public.tasks SET status='succeeded', started_at=created_at,
             finished_at=clock_timestamp() AT TIME ZONE 'UTC', processed_items=1, success_items=1,
             request_payload=NULL, request_redacted_at=clock_timestamp() AT TIME ZONE 'UTC'
             WHERE submitted_by=$1",
        )
        .bind::<Integer, _>(fixture.principal)
        .execute(connection)
        .await?;
        Ok::<_, PostgresStorageError>(count)
    })
    .await;
    let before = storage.read_task_control().await.unwrap().revision();
    let recovered = storage.recover_expired_task_leases(2).await;
    let after = storage.read_task_control().await;
    fixture.finish().await;

    assert_eq!(changed.unwrap(), 2);
    assert_eq!(recovered.unwrap().len(), 2);
    let after = after.unwrap();
    assert_eq!(after.revision().value(), before.value() + 2);
    assert!(
        after
            .receipts()
            .iter()
            .all(|receipt| matches!(receipt.outcome(), TaskReceiptOutcome::Terminal { .. }))
    );
}

#[rstest]
#[case::zero(0, 0)]
#[case::split_tie(1, 1)]
#[case::all_eligible(1000, 3)]
#[tokio::test]
async fn settlement_selection_limits_only_matching_terminal_receipts(
    #[case] limit: i64,
    #[case] expected_count: usize,
) {
    use hubuum_events_core::EventContext;
    use hubuum_storage_core::{
        StorageTaskCancellationRequest, TaskActivationOutcome, TaskExecutionStorage,
        TaskQueueStorage,
    };

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let activate = async |key: &str| {
        let request = fixture.request_with_key(key, ProtectedTaskKey::new(key.repeat(64)).unwrap());
        let admission = protected_admission(&storage, request).await;
        let TaskActivationOutcome::Activated(task) =
            storage.activate_task_submission(admission).await.unwrap()
        else {
            panic!("fixture must activate the task");
        };
        task
    };
    let settled = activate("a").await;
    storage
        .request_task_cancellation(StorageTaskCancellationRequest::new(
            &settled,
            EventContext::system(),
        ))
        .await
        .unwrap();
    let stale = activate("b").await.id().id();
    let later = activate("c").await.id().id();
    let first = activate("d").await.id().id();
    let second = activate("e").await.id().id();
    let queued = activate("f").await.id().id();

    // The stale task borrows another pending task's generation. Joining on
    // either identity or generation alone would let it consume the first slot.
    let changed = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        let count = sql_query(
            "UPDATE public.tasks SET status='succeeded', started_at=created_at,
             finished_at=(statement_timestamp() AT TIME ZONE 'UTC')
                         + CASE WHEN id=$1 THEN interval '1 second' ELSE interval '0' END,
             receipt_generation=CASE WHEN id=$2 THEN
                 (SELECT receipt_generation FROM public.tasks WHERE id=$3)
                 ELSE receipt_generation END
             WHERE submitted_by=$4 AND status='queued' AND id<>$5",
        )
        .bind::<Integer, _>(later)
        .bind::<Integer, _>(stale)
        .bind::<Integer, _>(first)
        .bind::<Integer, _>(fixture.principal)
        .bind::<Integer, _>(queued)
        .execute(connection)
        .await?;
        Ok::<_, PostgresStorageError>(count)
    })
    .await;
    let pool = integration_test_pool(1);
    let selected = with_transaction(&pool, async |connection| {
        let rows = sql_query(
            "SELECT task_id AS id FROM public.hubuum_pending_task_receipt_settlements($1)",
        )
        .bind::<BigInt, _>(limit)
        .load::<Id>(connection)
        .await?;
        Ok::<_, PostgresStorageError>(rows.into_iter().map(|row| row.id).collect::<Vec<_>>())
    })
    .await;
    fixture.finish().await;

    assert_eq!(changed.unwrap(), 4);
    assert_eq!(selected.unwrap(), [first, second, later][..expected_count]);
}

#[tokio::test]
async fn activation_rejects_a_reused_initiator_id_despite_matching_submitter_id() {
    use hubuum_storage_core::{StorageErrorKind, TaskQueueStorage};

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let admission = protected_admission(&storage, fixture.request()).await;
    // Simulate restored references that agree on the integer but differ in stable identity.
    let changed = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        connection.batch_execute("SET LOCAL hubuum.restore_identities='on'").await?;
        let updated = sql_query(
            "UPDATE public.tasks SET logical_identity = jsonb_set(
                 logical_identity, '{references,/initiator_principal_id,reference,identity}',
                 to_jsonb(gen_random_uuid()), false)
             WHERE submitted_by=$1 AND initiator_user_id=$1
               AND logical_identity #>> '{references,/initiator_principal_id,reference,identity}'=$2",
        )
        .bind::<Integer, _>(fixture.principal)
        .bind::<Text, _>(fixture.owner.to_string())
        .execute(connection).await?;
        Ok::<_, PostgresStorageError>(updated)
    }).await.unwrap();
    let result = storage.activate_task_submission(admission).await;
    fixture.finish().await;

    assert_eq!(changed, 1);
    assert_eq!(result.unwrap_err().kind(), StorageErrorKind::NotFound);
}

fn standard_claim_request() -> StorageTaskClaimRequest {
    use hubuum_storage_core::TaskWorkerId;
    StorageTaskClaimRequest::new(
        TaskWorkerId::generate(),
        StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
    )
    .with_kinds(TaskWorkerKinds::STANDARD)
}

// An import must not depend on which other kinds are still registered.
// Supply the deployment's reserved internal slot in this fixture.
async fn register_spare_worker(storage: &PostgresStorage) -> StorageTaskClaimRequest {
    use hubuum_storage_core::TaskExecutionStorage;
    let spare = standard_claim_request();
    assert!(storage.claim_next_task(spare).await.unwrap().is_none());
    spare
}

async fn before_worker_commit<A: Future, B: Future>(
    held: A,
    other: B,
) -> Result<(A::Output, B::Output), tokio::time::error::Elapsed> {
    while_worker_paused(PostgresFaultPoint::TransactionBeforeCommit, held, other).await
}

async fn while_worker_paused<A: Future, B: Future>(
    point: PostgresFaultPoint,
    held: A,
    other: B,
) -> Result<(A::Output, B::Output), tokio::time::error::Elapsed> {
    use std::time::Duration;

    use hubuum_storage_postgres::PostgresFaultController;

    let pause = PostgresFaultController::pausing(point);
    let concurrent = async {
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            pause.wait_until_reached().await;
            other.await
        })
        .await;
        pause.resume();
        result
    };
    let (held, other) = tokio::join!(pause.run(held), concurrent);
    other.map(|other| (held, other))
}

#[derive(Debug)]
enum InvalidImportExecution {
    MissingFence,
    OtherIncarnation,
    OtherRevision,
    MissingClaim,
}

#[rstest]
#[case::missing_fence(InvalidImportExecution::MissingFence)]
#[case::other_incarnation(InvalidImportExecution::OtherIncarnation)]
#[case::other_revision(InvalidImportExecution::OtherRevision)]
#[case::missing_claim(InvalidImportExecution::MissingClaim)]
#[tokio::test]
async fn protected_import_completion_rejects_unfenced_execution(
    #[case] invalid: InvalidImportExecution,
) {
    use hubuum_storage_core::{
        ApplicationFence, StorageErrorKind, TaskExecutionStorage, TaskQueueStorage,
        TaskRetentionStorage,
    };

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let (task, lease) = fixture
        .claim_import(&storage, standard_claim_request().lease_duration())
        .await
        .into_parts();
    // Keep the real live token in every case. The stored execution claim
    // and both components of the caller's fence must independently match.
    let fence = lease.execution_fence().unwrap();
    let lease = match invalid {
        InvalidImportExecution::MissingFence => {
            StorageTaskLease::new(task.id(), lease.token().clone())
        }
        InvalidImportExecution::OtherIncarnation => lease
            .with_execution_fence(ApplicationFence::new(Uuid::new_v4(), fence.revision()).unwrap()),
        InvalidImportExecution::OtherRevision => lease.with_execution_fence(
            ApplicationFence::new(fence.incarnation(), fence.revision() + 1).unwrap(),
        ),
        InvalidImportExecution::MissingClaim => {
            with_transaction(&fixture.pool, async |connection| {
                assume_owner(connection).await?;
                sql_query("DELETE FROM hubuum_control.task_execution_claims WHERE task_id=$1")
                    .bind::<Integer, _>(task.id().id())
                    .execute(connection)
                    .await?;
                Ok::<_, PostgresStorageError>(())
            })
            .await
            .unwrap();
            lease
        }
    };
    let before = storage.read_task_control().await.unwrap();
    let result = storage.complete_task(successful_import(lease)).await;
    let persisted = storage.get_task_access(task.id()).await;
    let after = storage.read_task_control().await;
    fixture.finish().await;

    assert_eq!(result.unwrap_err().kind(), StorageErrorKind::Unavailable);
    assert_eq!(persisted.unwrap().into_parts().0, task);
    assert_eq!(after.unwrap(), before);
}

#[tokio::test]
async fn protected_import_expiring_after_the_event_rolls_back_completion() {
    use hubuum_storage_core::{
        StorageErrorKind, TaskExecutionStorage, TaskQueueStorage, TaskRetentionStorage,
    };

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let (task, lease) = fixture
        .claim_import(
            &storage,
            StorageTaskLeaseDuration::from_milliseconds(1_500).unwrap(),
        )
        .await
        .into_parts();
    let before = storage.read_task_control().await.unwrap();
    // A plain read sees the original lease while the writer holds the task
    // row. Wait on PostgreSQL's clock after the event has been inserted.
    let expiry = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        sql_query("SELECT pg_sleep_until(lease_expires_at AT TIME ZONE 'UTC') FROM public.tasks WHERE id=$1")
            .bind::<Integer, _>(task.id().id())
            .execute(connection)
            .await?;
        Ok::<_, PostgresStorageError>(())
    });
    let result = while_worker_paused(
        PostgresFaultPoint::TaskFinalizeAfterEvent,
        storage.complete_task(successful_import(lease)),
        expiry,
    )
    .await;
    let persisted = storage.get_task_access(task.id()).await;
    let after = storage.read_task_control().await;
    let events = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        let row = sql_query(
            "SELECT count(*) AS count FROM public.events
             WHERE entity_type='task' AND entity_id=$1 AND action='succeeded'",
        )
        .bind::<Integer, _>(task.id().id())
        .get_result::<Count>(connection)
        .await?;
        Ok::<_, PostgresStorageError>(row.count)
    })
    .await;
    fixture.finish().await;

    let (completed, expired) = result.expect("completion must reach the post-event pause");
    expired.unwrap();
    assert_eq!(completed.unwrap_err().kind(), StorageErrorKind::NotFound);
    assert_eq!(events.unwrap(), 0);
    assert_eq!(persisted.unwrap().into_parts().0, task);
    assert_eq!(after.unwrap(), before);
}

#[tokio::test]
async fn protected_import_checks_the_deadline_after_waiting_for_the_live_task() {
    use std::time::Duration;

    use hubuum_storage_core::{
        StorageTaskExecutionAdmission, StorageTaskStatus, StorageTaskTerminalStatus,
        TaskExecutionStorage, TaskReceiptOutcome, TaskRetentionStorage,
    };
    use hubuum_task_core::{TaskExecutionLimit, TaskStopReason};

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let (task, lease) = fixture
        .claim_import(&storage, standard_claim_request().lease_duration())
        .await
        .into_parts();
    storage
        .admit_task_execution(StorageTaskExecutionAdmission::new(
            lease.clone(),
            TaskExecutionLimit::from_milliseconds(1_500).unwrap(),
        ))
        .await
        .unwrap();
    let race = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        connection.batch_execute("SAVEPOINT hold_import").await?;
        sql_query("SELECT id FROM public.tasks WHERE id=$1 FOR UPDATE")
            .bind::<Integer, _>(task.id().id())
            .get_result::<Id>(connection)
            .await?;
        let completion = storage.complete_task(successful_import(lease));
        tokio::pin!(completion);
        let waited = tokio::select! {
            done = &mut completion => return Ok((false, done)),
            wait = wait_precedes_task_write(connection) => wait?,
        };
        // Require that the deadline is still in the future when the worker
        // blocks. Leave the row unchanged so PostgreSQL need not re-project it.
        sql_query(
            "SELECT id, pg_sleep_until(execution_deadline_at AT TIME ZONE 'UTC')
             FROM public.tasks WHERE id=$1 AND execution_deadline_at > clock_timestamp() AT TIME ZONE 'UTC'",
        )
        .bind::<Integer, _>(task.id().id())
        .get_result::<Id>(connection)
        .await?;
        connection
            .batch_execute("ROLLBACK TO SAVEPOINT hold_import")
            .await?;
        Ok::<_, PostgresStorageError>((waited, completion.await))
    });
    let result = tokio::time::timeout(Duration::from_secs(5), race).await;
    let control = storage.read_task_control().await;
    fixture.finish().await;

    let (waited, completed) = result
        .expect("completion must finish after the row is released")
        .unwrap();
    assert!(waited);
    let stopped = completed.unwrap();
    assert_eq!(stopped.status(), StorageTaskStatus::Cancelled);
    assert_eq!(
        stopped.control().terminal_reason(),
        Some(TaskStopReason::DeadlineExceeded)
    );
    assert_eq!(
        control.unwrap().receipts()[0].outcome(),
        &TaskReceiptOutcome::Terminal {
            status: StorageTaskTerminalStatus::Cancelled,
            finished_at: stopped.finished_at().unwrap(),
            remote_side_effect: None,
        }
    );
}

#[rstest]
#[case::claim_first(true)]
#[case::completion_first(false)]
#[tokio::test]
async fn standard_claim_and_protected_completion_overlap(#[case] claim_first: bool) {
    use hubuum_storage_core::{
        StorageTaskTerminalStatus, TaskActivationOutcome, TaskExecutionStorage, TaskQueueStorage,
        TaskReceiptOutcome, TaskRetentionStorage,
    };

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let activate = async |request| {
        let admission = protected_admission(&storage, request).await;
        let TaskActivationOutcome::Activated(task) =
            storage.activate_task_submission(admission).await.unwrap()
        else {
            panic!("fixture must activate the task");
        };
        task
    };
    let spare = register_spare_worker(&storage).await;
    let [first, second] = std::array::from_fn(|_| standard_claim_request());
    let request = fixture.request();
    let lookup = request.receipt_binding().unwrap().lookup().clone();
    let original = activate(request).await;
    let running = storage.claim_next_task(first).await.unwrap().unwrap();
    let queued = activate(fixture.request_with_key(
        "native_fixture_second",
        ProtectedTaskKey::new("e".repeat(64)).unwrap(),
    ))
    .await;

    // Pause only after the first operation has acquired all its locks, including
    // any taken by triggers and the nested receipt settlement function.
    let claim = storage.claim_next_task(second);
    let complete = storage.complete_task(successful_import(running.lease().clone()));
    let result = if claim_first {
        before_worker_commit(claim, complete).await
    } else {
        before_worker_commit(complete, claim)
            .await
            .map(|(completed, claimed)| (claimed, completed))
    };
    let renewed = match &result {
        Ok((Ok(Some(claim)), _)) => Some(
            storage
                .renew_task_lease(claim.lease().clone(), second.lease_duration())
                .await,
        ),
        _ => None,
    };
    let stale = storage
        .renew_task_lease(running.lease().clone(), first.lease_duration())
        .await;
    let control = storage.read_task_control().await;
    fixture.unregister_workers(&[spare, first, second]).await;
    fixture.finish().await;

    let (claimed, completed) =
        result.expect("a different task's claim and completion must overlap");
    let completed = completed.unwrap();
    assert_eq!(completed.id(), original.id());
    assert_eq!(claimed.unwrap().unwrap().task().id(), queued.id());
    assert!(renewed.unwrap().unwrap());
    assert!(!stale.unwrap());
    assert_eq!(
        control
            .unwrap()
            .receipt(lookup.identity())
            .unwrap()
            .outcome(),
        &TaskReceiptOutcome::Terminal {
            status: StorageTaskTerminalStatus::Succeeded,
            finished_at: completed.finished_at().unwrap(),
            remote_side_effect: None,
        }
    );
}

#[tokio::test]
async fn claim_skips_an_uncommitted_activation_until_its_checkpoint_is_visible() {
    use hubuum_storage_core::{TaskActivationOutcome, TaskExecutionStorage, TaskQueueStorage};

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let spare = register_spare_worker(&storage).await;
    let admission = protected_admission(&storage, fixture.request()).await;
    let worker = standard_claim_request();
    let result = before_worker_commit(
        storage.activate_task_submission(admission),
        storage.claim_next_task(worker),
    )
    .await;
    let after = storage.claim_next_task(worker).await;
    fixture.unregister_workers(&[spare, worker]).await;
    fixture.finish().await;

    let (activated, during) = result.expect("poll should skip the uncommitted task");
    let TaskActivationOutcome::Activated(original) = activated.unwrap() else {
        panic!("fixture must activate its task");
    };
    assert!(during.unwrap().is_none());
    let claimed = after.unwrap().expect("claim after activation commit");
    assert_eq!(claimed.task().id(), original.id());
    assert_eq!(claimed.task().attempt_count(), 1);
}

#[tokio::test]
async fn draining_skips_capacity_even_when_a_worker_supports_archive_queries() {
    use std::time::Duration;

    use hubuum_storage_core::TaskExecutionStorage;

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        connection
            .batch_execute("UPDATE system_maintenance SET state='draining' WHERE id=1")
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
    let result = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        connection
            .batch_execute("SELECT public.hubuum_task_capacity_lock()")
            .await?;
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            storage.claim_next_task(standard_claim_request()),
        )
        .await;
        connection
            .batch_execute("UPDATE system_maintenance SET state='normal' WHERE id=1")
            .await?;
        Ok::<_, PostgresStorageError>(result)
    })
    .await;
    fixture.finish().await;

    let claim = result
        .unwrap()
        .expect("draining worker waited for capacity")
        .unwrap();
    assert!(claim.is_none());
}

#[rstest]
#[case::standard(TaskWorkerKinds::STANDARD)]
#[case::with_history(TaskWorkerKinds::ALL)]
#[tokio::test]
async fn claim_rechecks_draining_after_waiting_for_capacity(#[case] kinds: TaskWorkerKinds) {
    use std::time::Duration;

    use hubuum_storage_core::{
        TaskActivationOutcome, TaskCapacityStorage, TaskExecutionStorage, TaskQueueStorage,
    };

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let admission = protected_admission(&storage, fixture.request()).await;
    let TaskActivationOutcome::Activated(task) =
        storage.activate_task_submission(admission).await.unwrap()
    else {
        panic!("fixture must activate the task");
    };
    let before = storage.task_capacity_snapshot().await.unwrap();
    let request = standard_claim_request().with_kinds(kinds);
    let set_maintenance = async |state: &'static str| {
        with_transaction(&fixture.pool, async |connection| {
            assume_owner(connection).await?;
            sql_query("UPDATE public.system_maintenance SET state=$1 WHERE id=1")
                .bind::<Text, _>(state)
                .execute(connection)
                .await?;
            Ok::<_, PostgresStorageError>(())
        })
        .await
    };
    let holder = integration_test_pool(1);
    let race = with_transaction(&holder, async |connection| {
        connection
            .batch_execute("SAVEPOINT capacity; SELECT public.hubuum_task_capacity_lock()")
            .await?;
        let claim = storage.claim_next_task(request);
        tokio::pin!(claim);
        let waited = tokio::select! {
            done = &mut claim => return Ok((false, done)),
            wait = wait_precedes_task_write(connection) => wait?,
        };
        // The first maintenance read has already passed. Commit the change
        // separately while the worker is still blocked on the policy row.
        set_maintenance("draining").await?;
        connection
            .batch_execute("ROLLBACK TO SAVEPOINT capacity")
            .await?;
        Ok::<_, PostgresStorageError>((waited, claim.await))
    });
    let result = tokio::time::timeout(Duration::from_secs(5), race).await;
    // Restore maintenance even on a timeout or database error before inspecting
    // any result. Remove the test worker if a regressed claim registered it.
    let restored = set_maintenance("normal").await;
    let after = storage.task_capacity_snapshot().await;
    let state = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        let registered =
            sql_query("DELETE FROM hubuum_control.task_workers WHERE worker_identity=$1::uuid")
                .bind::<Text, _>(request.worker().as_string())
                .execute(connection)
                .await?;
        let task = sql_query(
            "SELECT status='queued' AND attempt_count=0 AND lease_token IS NULL
             AND lease_expires_at IS NULL AS allowed FROM public.tasks WHERE id=$1",
        )
        .bind::<Integer, _>(task.id().id())
        .get_result::<Flag>(connection)
        .await?;
        Ok::<_, PostgresStorageError>((registered, task.allowed))
    })
    .await;
    fixture.finish().await;

    restored.unwrap();
    let (waited, claim) = result.expect("worker did not finish its poll").unwrap();
    assert!(waited, "the worker must first block on capacity");
    assert!(claim.unwrap().is_none());
    let (registered, untouched) = state.unwrap();
    assert_eq!(registered, 0);
    assert!(untouched);
    assert_eq!(
        after.unwrap().scheduling().successful_claims(),
        before.scheduling().successful_claims()
    );
}

#[cfg(feature = "query-capture")]
#[tokio::test]
async fn standard_claim_checks_maintenance_capacity_and_poll_time_together() {
    use hubuum_storage_core::{TaskActivationOutcome, TaskExecutionStorage, TaskQueueStorage};
    use hubuum_storage_postgres::capture_queries;

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let spare = register_spare_worker(&storage).await;
    let admission = protected_admission(&storage, fixture.request()).await;
    let TaskActivationOutcome::Activated(task) =
        storage.activate_task_submission(admission).await.unwrap()
    else {
        panic!("fixture must activate the task");
    };
    let request = standard_claim_request();
    let (claim, queries) = capture_queries(storage.claim_next_task(request)).await;
    fixture.unregister_workers(&[spare, request]).await;
    fixture.finish().await;

    assert_eq!(claim.unwrap().unwrap().task().id(), task.id());
    assert_eq!(
        queries.queries_matching("hubuum_task_claim_lock("),
        1,
        "{queries:?}"
    );
    let paired = |first: &str, second: &str| {
        queries
            .query_counts()
            .iter()
            .filter(|(sql, _)| sql.contains(first) && sql.contains(second))
            .map(|(_, n)| n)
            .sum::<usize>()
    };
    assert_eq!(
        paired("archive_wait_started_at", "hubuum_schedule_task("),
        1,
        "{queries:?}"
    );
    assert_eq!(
        paired(
            "INSERT INTO \"events\"",
            "hubuum_record_task_execution_claim("
        ),
        1,
        "{queries:?}"
    );
    // Retention, maintenance and capacity, guarded lease, event with fence.
    assert_eq!(queries.domain_queries(), 4, "{queries:?}");
}

#[cfg(feature = "query-capture")]
#[tokio::test]
async fn idle_standard_poll_registers_without_a_validation_event_or_fence() {
    use hubuum_storage_core::TaskExecutionStorage;
    use hubuum_storage_postgres::capture_queries;

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let request = standard_claim_request();
    let (claim, queries) = capture_queries(storage.claim_next_task(request)).await;
    let registered = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        let count = sql_query(
            "DELETE FROM hubuum_control.task_workers WHERE worker_identity=$1::uuid
                AND task_identity IS NULL AND lease_token IS NULL",
        )
        .bind::<Text, _>(request.worker().as_string())
        .execute(connection)
        .await?;
        Ok::<_, PostgresStorageError>(count)
    })
    .await;
    fixture.finish().await;

    assert!(claim.unwrap().is_none());
    assert_eq!(registered.unwrap(), 1);
    assert_eq!(
        queries.queries_matching("hubuum_record_task_execution_claim("),
        0
    );
    assert_eq!(queries.domain_queries(), 3, "{queries:?}");
}

#[tokio::test]
async fn invalid_claim_projection_rolls_back_the_lease_and_scheduler_turn() {
    use hubuum_domain::TaskId;
    use hubuum_storage_core::{
        StorageErrorKind, StorageTaskClaimRequest, StorageTaskKind, TaskCapacityStorage,
        TaskExecutionStorage, TaskQueueStorage, TaskWorkerId,
    };

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    // Recovered reindex tasks retain their original start. Simulate a clock
    // step backwards without changing the server clock or any trigger. The
    // queued row is valid, but the claim trigger stamps an earlier update.
    let id = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        let row = sql_query(
            "INSERT INTO tasks(kind,status,submitted_by,attempt_count,started_at,updated_at)
             SELECT 'reindex','queued',$1,1,stamp,stamp
             FROM (SELECT (clock_timestamp() AT TIME ZONE 'UTC') + interval '1 hour' AS stamp) t
             RETURNING id",
        )
        .bind::<Integer, _>(fixture.principal)
        .get_result::<Id>(connection)
        .await?;
        Ok::<_, PostgresStorageError>(row.id)
    })
    .await
    .unwrap();
    let id = TaskId::new(id).unwrap();
    let request = StorageTaskClaimRequest::new(
        TaskWorkerId::generate(),
        StorageTaskLeaseDuration::from_milliseconds(60_000).unwrap(),
    )
    .with_kinds(TaskWorkerKinds::new(&[StorageTaskKind::Reindex]).unwrap());
    let original = storage.get_task_access(id).await.unwrap().into_parts().0;
    let before = storage.task_capacity_snapshot().await.unwrap();
    let failed = storage.claim_next_task(request).await;
    let after = storage.task_capacity_snapshot().await.unwrap();
    let persisted = storage.get_task_access(id).await;
    let leaked = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        let row = sql_query(
            "SELECT EXISTS (SELECT FROM hubuum_control.task_execution_claims WHERE task_id=$1)
                OR EXISTS (SELECT FROM public.events WHERE entity_type='task'
                    AND entity_id=$1 AND action='validating') AS allowed",
        )
        .bind::<Integer, _>(id.id())
        .get_result::<Flag>(connection)
        .await?;
        Ok::<_, PostgresStorageError>(row.allowed)
    })
    .await;

    with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        sql_query("UPDATE tasks SET started_at=created_at WHERE id=$1 AND status='queued'")
            .bind::<Integer, _>(id.id())
            .execute(connection)
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
    let retry = storage.claim_next_task(request).await;
    fixture.unregister_workers(&[request]).await;
    fixture.finish().await;

    assert!(!leaked.unwrap(), "rejected claim left a fence or event");
    let Err(error) = failed else {
        panic!("a claim with inverted timestamps must be rejected");
    };
    assert_eq!(error.kind(), StorageErrorKind::Backend);
    assert_eq!(after.scheduling(), before.scheduling());
    assert!(persisted.unwrap().into_parts().0 == original);
    let claim = retry
        .unwrap()
        .expect("the same task should be claimable immediately");
    assert_eq!(claim.task().id(), id);
    assert_eq!(claim.task().attempt_count(), 2);
}

#[tokio::test]
async fn concurrent_activation_retries_after_rollback_emit_one_queued_event() {
    use hubuum_storage_core::{TaskActivationOutcome, TaskQueueStorage};
    use hubuum_storage_postgres::PostgresFaultController;

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let admission = protected_admission(&storage, fixture.request()).await;
    let fault = PostgresFaultController::failing(PostgresFaultPoint::TransactionBeforeCommit);
    let aborted = fault
        .run(storage.activate_task_submission(admission.clone()))
        .await;
    let (left, right) = tokio::join!(
        storage.activate_task_submission(admission.clone()),
        storage.activate_task_submission(admission),
    );
    let queued = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        let row = sql_query(
            "SELECT count(*) AS count FROM public.events e
             JOIN public.tasks t ON t.id=e.entity_id
             WHERE t.submitted_by=$1 AND e.entity_type='task' AND e.action='queued'",
        )
        .bind::<Integer, _>(fixture.principal)
        .get_result::<Count>(connection)
        .await?;
        Ok::<_, PostgresStorageError>(row.count)
    })
    .await
    .unwrap();
    fixture.finish().await;

    assert!(aborted.is_err());
    assert!(matches!(
        (left.unwrap(), right.unwrap()),
        (
            TaskActivationOutcome::Activated(_),
            TaskActivationOutcome::AlreadyActive(_)
        ) | (
            TaskActivationOutcome::AlreadyActive(_),
            TaskActivationOutcome::Activated(_)
        )
    ));
    assert_eq!(queued, 1);
}

#[tokio::test]
async fn submission_lookup_during_settlement_uses_one_snapshot() {
    use std::time::Duration;

    use hubuum_events_core::EventContext;
    use hubuum_storage_core::{
        StorageTaskCancellationRequest, StorageTaskStatus, TaskActivationOutcome,
        TaskExecutionStorage, TaskQueueStorage, TaskSubmissionResolution,
    };
    use hubuum_storage_postgres::PostgresFaultController;

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let request = fixture.request();
    let lookup = request.receipt_binding().unwrap().lookup().clone();
    let admission = protected_admission(&storage, request).await;
    let TaskActivationOutcome::Activated(task) =
        storage.activate_task_submission(admission).await.unwrap()
    else {
        panic!("fixture must activate the task");
    };
    let pause =
        PostgresFaultController::pausing(PostgresFaultPoint::TaskSubmissionAfterReceiptRead);
    let read = pause.run(storage.lookup_task_submission(lookup.clone()));
    let settle = async {
        pause.wait_until_reached().await;
        let outcome = storage
            .request_task_cancellation(StorageTaskCancellationRequest::new(
                &task,
                EventContext::system(),
            ))
            .await;
        pause.resume();
        outcome
    };
    // Commit a real terminal transition between the receipt and task reads.
    // The lookup must neither block the writer nor infer that details expired.
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(read, settle)
    })
    .await;
    let after = storage.lookup_task_submission(lookup).await;
    fixture.finish().await;

    let (during, settlement) = result.expect("settlement must proceed while the lookup is paused");
    settlement.unwrap();
    assert!(
        matches!(after.unwrap(), TaskSubmissionResolution::Available(row)
        if row.id() == task.id() && row.status() == StorageTaskStatus::Cancelled)
    );
    assert!(
        matches!(during.unwrap(), TaskSubmissionResolution::Available(row)
        if row.id() == task.id() && row.status() == StorageTaskStatus::Queued)
    );
}

#[tokio::test]
async fn protected_activation_proceeds_while_another_activation_holds_control_stable() {
    use std::time::Duration;

    use hubuum_storage_core::{TaskActivationOutcome, TaskQueueStorage};

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.runtime();
    let protected = protected_admission(&storage, fixture.request()).await;
    let holder = integration_test_pool(1);
    let result = with_transaction(&holder, async |connection| {
        sql_query("SELECT public.hubuum_task_admission_lock()")
            .execute(connection)
            .await?;
        Ok::<_, PostgresStorageError>(
            tokio::time::timeout(
                Duration::from_secs(3),
                storage.activate_task_submission(protected),
            )
            .await,
        )
    })
    .await
    .unwrap();
    fixture.finish().await;
    assert!(matches!(
        result
            .expect("independent activation must not wait for the other reader")
            .unwrap(),
        TaskActivationOutcome::Activated(_)
    ));
}

const CLAIM_LOCK: &str = "SELECT public.hubuum_task_claim_lock() AS material";
const SETTLEMENT_LOCK: &str = "SELECT public.hubuum_task_settlement_lock()";
const ACTIVATION_LOCK: &str = "SELECT public.hubuum_task_admission_lock()";
const RETENTION_LOCK: &str = "SELECT public.hubuum_task_retention_lock()";
const RESTORE: &str = "SELECT public.hubuum_rotate_application_for_restore()";
// Restore locks both authorities. Check deletion independently so a missing
// deletion fence cannot be hidden by a wait on the retention row.
const DELETION_WRITE: &str =
    "SELECT id FROM hubuum_control.deletion_authority WHERE id=1 FOR NO KEY UPDATE";

#[rstest]
#[case::retention_blocks_claim(RETENTION_LOCK, CLAIM_LOCK)]
#[case::retention_blocks_activation(RETENTION_LOCK, ACTIVATION_LOCK)]
#[case::retention_blocks_settlement(RETENTION_LOCK, SETTLEMENT_LOCK)]
#[case::activation_blocks_retention(ACTIVATION_LOCK, RETENTION_LOCK)]
#[case::activation_blocks_settlement(ACTIVATION_LOCK, SETTLEMENT_LOCK)]
#[case::activation_blocks_restore(ACTIVATION_LOCK, RESTORE)]
#[case::claim_blocks_retention(CLAIM_LOCK, RETENTION_LOCK)]
#[case::claim_blocks_restore(CLAIM_LOCK, RESTORE)]
#[case::claim_blocks_deletion(CLAIM_LOCK, DELETION_WRITE)]
#[case::settlement_blocks_retention(SETTLEMENT_LOCK, RETENTION_LOCK)]
#[case::settlement_blocks_restore(SETTLEMENT_LOCK, RESTORE)]
#[case::settlement_blocks_deletion(SETTLEMENT_LOCK, DELETION_WRITE)]
#[case::settlement_blocks_settlement(SETTLEMENT_LOCK, SETTLEMENT_LOCK)]
#[case::settlement_blocks_activation(SETTLEMENT_LOCK, ACTIVATION_LOCK)]
#[tokio::test]
async fn worker_control_locks_exclude_incompatible_operations(
    #[case] held: &str,
    #[case] competing: &str,
) {
    use diesel::result::Error as DieselError;

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let holder = integration_test_pool(1);
    let write = with_transaction(&holder, async |connection| {
        sql_query(held).execute(connection).await?;
        with_transaction(&fixture.pool, async |other| {
            assume_owner(other).await?;
            other
                .batch_execute("SET LOCAL lock_timeout='150ms'; SAVEPOINT blocked_writer")
                .await?;
            let write = sql_query(competing).execute(other).await;
            other
                .batch_execute("ROLLBACK TO SAVEPOINT blocked_writer")
                .await?;
            Ok::<_, PostgresStorageError>(write)
        })
        .await
    })
    .await
    .unwrap();
    fixture.finish().await;
    assert!(
        matches!(write, Err(DieselError::DatabaseError(_, ref info)) if info.message().contains("lock timeout")),
        "{competing} must wait for {held}: {write:?}"
    );
}

async fn advance_retention_revision(
    writer: &mut PostgresConnection,
) -> Result<Value, PostgresStorageError> {
    assume_owner(writer).await?;
    sql_query(RETENTION_LOCK).execute(writer).await?;
    let changed = sql_query(
        "UPDATE hubuum_control.task_retention_control SET revision=revision+1
         WHERE id=1 RETURNING to_jsonb(revision) AS material",
    )
    .get_result::<Material>(writer)
    .await?;
    Ok(changed.material)
}

#[tokio::test]
async fn claim_can_pass_a_full_writer_queued_behind_import_settlement() {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let pool = integration_test_pool(2);
    let mut writer = pool.get().await.unwrap();
    let pid = sql_query("SELECT pg_backend_pid() AS id")
        .get_result::<Id>(&mut writer)
        .await
        .unwrap()
        .id;
    let (locked, ready) = tokio::sync::oneshot::channel();
    let settlement = with_transaction(&fixture.pool, async |holder| {
        sql_query(SETTLEMENT_LOCK).execute(holder).await?;
        locked.send(()).unwrap();
        wait_for_blocked_backend(holder, pid, "Full writer did not wait for settlement").await?;
        // The writer must wait its turn before it starts excluding claims.
        with_transaction(&pool, async |claimant| {
            claimant
                .batch_execute("SET LOCAL lock_timeout='1s'")
                .await?;
            sql_query(CLAIM_LOCK).execute(claimant).await?;
            Ok::<_, PostgresStorageError>(())
        })
        .await
    });
    let full = async {
        ready.await.unwrap();
        sql_query(RETENTION_LOCK).execute(&mut writer).await
    };
    let (claimed, resumed) = tokio::join!(settlement, full);
    fixture.finish().await;
    claimed.expect("the claim must finish before settlement releases the writer lock");
    resumed.expect("the full writer must resume after settlement");
}

#[tokio::test]
async fn claim_reads_the_revision_committed_while_it_waited_for_retention() {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let pool = integration_test_pool(1);
    let mut claimant = pool.get().await.unwrap();
    let pid = sql_query("SELECT pg_backend_pid() AS id")
        .get_result::<Id>(&mut claimant)
        .await
        .unwrap()
        .id;
    let (locked, ready) = tokio::sync::oneshot::channel();
    let writer = with_transaction(&fixture.pool, async move |writer| {
        let revision = advance_retention_revision(writer).await?;
        locked.send(()).unwrap();
        wait_for_blocked_backend(writer, pid, "Claim did not wait for retention").await?;
        Ok::<_, PostgresStorageError>(revision)
    });
    let claim = async {
        ready.await.unwrap();
        sql_query(CLAIM_LOCK)
            .get_result::<Material>(&mut claimant)
            .await
    };
    let (changed, claimed) = tokio::join!(writer, claim);
    fixture.finish().await;
    assert_eq!(claimed.unwrap().material["revision"], changed.unwrap());
}

#[tokio::test]
async fn claim_rejects_a_repeatable_read_snapshot_before_a_retention_change() {
    use diesel::result::{DatabaseErrorKind, Error as DieselError};

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let pool = integration_test_pool(1);
    let mut claimant = pool.get().await.unwrap();
    let result = claimant
        .transaction::<_, DieselError, _>(async |connection| {
            connection
                .batch_execute(
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
                     SELECT public.hubuum_task_retention_read()",
                )
                .await?;
            with_transaction(&fixture.pool, advance_retention_revision)
                .await
                .expect("the writer must advance the revision after the snapshot");
            sql_query(CLAIM_LOCK).execute(connection).await
        })
        .await;
    fixture.finish().await;
    assert!(
        matches!(
            result,
            Err(DieselError::DatabaseError(
                DatabaseErrorKind::SerializationFailure,
                _
            ))
        ),
        "an old snapshot must not authorize a claim: {result:?}"
    );
}

#[rstest]
#[case::queued("queued")]
#[case::omitted_from_restore("missing")]
#[case::unproven_terminal("terminal")]
#[tokio::test]
async fn recovered_nonterminal_admission_is_settled_without_replay_before_new_proof(
    #[case] restored: &str,
) {
    use hubuum_storage_core::{
        DeletionCheckpointIdentity, DeletionControlStorage, ProtectedTaskReapplication,
        StorageTaskSubmissionOutcome, TaskControlCheckpoint, TaskPurgeBudget, TaskQueueStorage,
        TaskReapplicationProgress, TaskReceiptOutcome, TaskRetentionStorage,
    };
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let admin = fixture.admin();
    let StorageTaskSubmissionOutcome::PendingProtection(ticket) = fixture
        .runtime()
        .create_task(fixture.request())
        .await
        .unwrap()
    else {
        panic!("pending")
    };
    with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        if restored=="missing" {
            sql_query("DELETE FROM tasks WHERE submitted_by=$1").bind::<Integer,_>(fixture.principal).execute(connection).await?;
        } else if restored=="terminal" {
            sql_query("UPDATE tasks SET status='succeeded',finished_at=timezone('UTC',clock_timestamp()) WHERE submitted_by=$1").bind::<Integer,_>(fixture.principal).execute(connection).await?;
        }
        sql_query("SELECT public.hubuum_rotate_application_for_restore()")
            .execute(connection)
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
    let state = admin.read_task_control().await.unwrap();
    let before = state.revision();
    let fence = admin.read_application_control().await.unwrap().fence();
    let checkpoint = TaskControlCheckpoint::new(
        state.lineage(),
        state.epoch(),
        state.revision(),
        DeletionCheckpointIdentity::new("b".repeat(64)).unwrap(),
    )
    .unwrap();
    let result = admin
        .reapply_task_retention(
            ProtectedTaskReapplication::new(state, fence, checkpoint).unwrap(),
            TaskPurgeBudget::default(),
        )
        .await;
    let after = admin.read_task_control().await.unwrap();
    let saved = after
        .receipt(ticket.receipt().submission())
        .unwrap()
        .clone();
    let gate = admin.capture_application_execution(None).await;
    fixture.finish().await;
    let TaskReapplicationProgress::Complete(proof) = result.unwrap() else {
        panic!("complete")
    };
    assert!(matches!(
        saved.outcome(),
        TaskReceiptOutcome::RecoveryUnknown { .. }
    ));
    assert_eq!(
        after.revision().value(),
        before.value() + 2,
        "unknown settlement and completion proof each advance signed authority"
    );
    assert_eq!(proof.task_revision(), after.revision());
    assert!(
        gate.is_err(),
        "completion requires independent protection before release"
    );
}

fn legacy_replay_identity(
    row: Value,
    principal: bool,
    rebackup: bool,
    output: Option<Value>,
) -> (hubuum_storage_core::StorageIdentityEvidence, Option<Value>) {
    use hubuum_storage_core::{
        StorageBackupBudget, StorageBackupHistorySection as History, StorageBackupReplay,
        StorageBackupRow, StorageBackupSnapshot, StorageBackupStateSection as State,
        StorageIdentityUpgrade,
    };
    let mut state = State::ALL
        .iter()
        .map(|section| (*section, Vec::new()))
        .collect::<std::collections::BTreeMap<_, _>>();
    let mut history = History::ALL
        .iter()
        .map(|section| (*section, Vec::new()))
        .collect::<std::collections::BTreeMap<_, _>>();
    let row = StorageBackupRow::try_from_value(row).unwrap();
    if principal {
        state.get_mut(&State::Principals).unwrap().push(row);
    } else {
        history.get_mut(&History::TerminalTasks).unwrap().push(row);
    }
    if let Some(output) = output {
        history
            .get_mut(&History::ExportOutputs)
            .unwrap()
            .push(StorageBackupRow::try_from_value(output).unwrap());
    }
    let budget = StorageBackupBudget::new(1_048_576, 100).unwrap();
    let replay = StorageBackupReplay::from_snapshot(
        StorageBackupSnapshot::try_new(state, Some(history)).unwrap(),
        budget,
    )
    .unwrap()
    .upgrade_logical_identities(StorageIdentityUpgrade::Legacy(
        hubuum_domain::LegacyIdentityCohort::generate(),
    ))
    .unwrap();
    // Re-encoding the upgraded data as a native backup must not turn a derived
    // identity into evidence that it is unrelated to retained decisions.
    let replay = if rebackup {
        StorageBackupReplay::from_snapshot(replay.replay().materialize().unwrap(), budget)
            .unwrap()
            .upgrade_logical_identities(StorageIdentityUpgrade::Native)
            .unwrap()
    } else {
        replay
    };
    let row = if principal {
        replay.replay().state_rows(State::Principals).next()
    } else {
        replay.replay().history_rows(History::TerminalTasks).next()
    }
    .unwrap()
    .unwrap();
    let identity = serde_json::from_value(row.get("logical_identity").unwrap().clone()).unwrap();
    let output = replay
        .replay()
        .history_rows(History::ExportOutputs)
        .next()
        .map(|row| row.unwrap().into_value());
    (identity, output)
}

async fn reapply_fixture(
    fixture: &AdmissionFixture,
) -> hubuum_storage_core::TaskReapplicationProgress {
    use hubuum_storage_core::{
        DeletionCheckpointIdentity, DeletionControlStorage, ProtectedTaskReapplication,
        TaskControlCheckpoint, TaskPurgeBudget, TaskRetentionStorage,
    };
    let admin = fixture.admin();
    let state = admin.read_task_control().await.unwrap();
    let fence = admin.read_application_control().await.unwrap().fence();
    let checkpoint = TaskControlCheckpoint::new(
        state.lineage(),
        state.epoch(),
        state.revision(),
        DeletionCheckpointIdentity::new("b".repeat(64)).unwrap(),
    )
    .unwrap();
    admin
        .reapply_task_retention(
            ProtectedTaskReapplication::new(state, fence, checkpoint).unwrap(),
            TaskPurgeBudget::default(),
        )
        .await
        .unwrap()
}

#[rstest]
#[case::details_legacy(TaskPurgeScope::TaskDetails, false)]
#[case::details_rebacked_up(TaskPurgeScope::TaskDetails, true)]
#[case::outputs_legacy(TaskPurgeScope::ExpiredOutputs, false)]
#[case::outputs_rebacked_up(TaskPurgeScope::ExpiredOutputs, true)]
#[tokio::test]
async fn legacy_backup_replay_cannot_remint_a_task_around_retained_purges(
    #[case] scope: TaskPurgeScope,
    #[case] rebackup: bool,
) {
    use hubuum_storage_core::{
        DeletionControlStorage, TaskPurgeBlock, TaskReapplicationProgress, TaskRetentionStorage,
    };
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let (mut original, output) = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        let id = task(connection,"export").await?;
        sql_query("UPDATE tasks SET detail_expires_at=timezone('UTC',now()-interval '1 minute') WHERE id=$1")
            .bind::<Integer,_>(id).execute(connection).await?;
        sql_query("INSERT INTO export_task_outputs(task_id,content_type,json_output,meta_json,warnings_json,output_expires_at) VALUES($1,'application/json','{}','{}','[]',now()-interval '1 minute')")
            .bind::<Integer,_>(id).execute(connection).await?;
        let original = sql_query("SELECT to_jsonb(t) AS material FROM tasks t WHERE id=$1")
            .bind::<Integer,_>(id).get_result::<Material>(connection).await?.material;
        let output = sql_query("SELECT to_jsonb(o) AS material FROM export_task_outputs o WHERE task_id=$1")
            .bind::<Integer,_>(id).get_result::<Material>(connection).await?.material;
        let (ticket, proof) = prepare(connection, scope).await?;
        assert!(ticket.manifest().tasks().iter().any(|task| task.to_string()==original["logical_identity"]["subject"]["identity"]["identity"].as_str().unwrap()));
        assert_eq!(execute(connection,&ticket,&proof,100,16_777_216).await?["state"],"removed");
        Ok::<_,PostgresStorageError>((original, output))
    }).await.unwrap();
    let (identity, output) =
        legacy_replay_identity(original.clone(), false, rebackup, Some(output));
    let output = output.expect("upgraded export output");
    assert!(identity.has_unknown_task_restore_source());
    original["logical_identity"] = serde_json::to_value(identity).unwrap();
    let id = original["id"].as_i64().unwrap() as i32;
    let replay_result = with_transaction(&fixture.pool,async |connection| {
        assume_owner(connection).await?;
        connection.batch_execute("SET LOCAL hubuum.restore_identities='on'").await?;
        sql_query("DELETE FROM tasks WHERE id=$1").bind::<Integer,_>(id).execute(connection).await?;
        sql_query("INSERT INTO tasks SELECT (jsonb_populate_record(NULL::tasks,$1)).*")
            .bind::<Jsonb,_>(&original).execute(connection).await?;
        sql_query("INSERT INTO export_task_outputs SELECT (jsonb_populate_record(NULL::export_task_outputs,$1)).*")
            .bind::<Jsonb,_>(&output).execute(connection).await?;
        sql_query("SELECT public.hubuum_rotate_application_for_restore()").execute(connection).await?;
        Ok::<_,PostgresStorageError>(())
    }).await;
    if let Err(error) = replay_result {
        with_transaction(&fixture.pool, async |connection| {
            assume_owner(connection).await?;
            sql_query("DELETE FROM tasks WHERE id=$1")
                .bind::<Integer, _>(id)
                .execute(connection)
                .await?;
            Ok::<_, PostgresStorageError>(())
        })
        .await
        .unwrap();
        fixture.finish().await;
        panic!("Legacy task and output replay failed: {error:?}");
    }
    let before = fixture.admin().read_task_control().await.unwrap();
    let result = reapply_fixture(&fixture).await;
    let after = fixture.admin().read_task_control().await.unwrap();
    let exposure = fixture.admin().capture_application_execution(None).await;
    with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        sql_query("DELETE FROM tasks WHERE id=$1")
            .bind::<Integer, _>(id)
            .execute(connection)
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
    fixture.finish().await;
    assert_eq!(
        result,
        TaskReapplicationProgress::Blocked(TaskPurgeBlock::UnknownIdentity)
    );
    assert_eq!(
        after, before,
        "uncertain correspondence must not create a release proof"
    );
    assert!(exposure.is_err());
}

#[rstest]
#[case::legacy(false)]
#[case::rebacked_up(true)]
#[tokio::test]
async fn legacy_owner_replay_cannot_create_a_new_receipt_namespace(#[case] rebackup: bool) {
    use hubuum_storage_core::{
        DeletionControlStorage, ExecutionStorage, ProtectedTaskKey, StorageExecutionScope,
        StorageTaskCreateRequest, StorageTaskKind, StorageTaskSubmissionOutcome, TaskPurgeBlock,
        TaskQueueStorage, TaskReapplicationProgress, TaskReceiptBinding, TaskRequestFingerprint,
        TaskRetentionStorage, TaskSubmissionIdentity, TaskSubmissionLookup,
    };
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let runtime = fixture.runtime();
    let permit = runtime.capture_application_execution(None).await.unwrap();
    assert!(matches!(
        runtime.create_task(fixture.request()).await.unwrap(),
        StorageTaskSubmissionOutcome::PendingProtection(_)
    ));
    let source = with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        Ok::<_, PostgresStorageError>(
            sql_query("SELECT to_jsonb(p) AS material FROM principals p WHERE id=$1")
                .bind::<Integer, _>(fixture.principal)
                .get_result::<Material>(connection)
                .await?
                .material,
        )
    })
    .await
    .unwrap();
    let (identity, _) = legacy_replay_identity(source, true, rebackup, None);
    assert!(identity.has_unknown_principal_restore_source());
    let hubuum_storage_core::StorageIdentitySubject::Principal { identity: owner } =
        identity.subject().unwrap()
    else {
        panic!("principal subject")
    };
    let owner = owner.known_identity().unwrap();
    with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        connection
            .batch_execute("SET LOCAL hubuum.restore_identities='on'")
            .await?;
        sql_query("UPDATE principals SET logical_identity=$2 WHERE id=$1")
            .bind::<Integer, _>(fixture.principal)
            .bind::<Jsonb, _>(serde_json::to_value(&identity).unwrap())
            .execute(connection)
            .await?;
        sql_query("SELECT public.hubuum_rotate_application_for_restore()")
            .execute(connection)
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
    let before = fixture.admin().read_task_control().await.unwrap();
    let result = reapply_fixture(&fixture).await;
    let lookup = TaskSubmissionLookup::new(
        TaskSubmissionIdentity::new(owner, ProtectedTaskKey::new("c".repeat(64)).unwrap()),
        StorageTaskKind::Import,
        TaskRequestFingerprint::new("d".repeat(64)).unwrap(),
    );
    let retry = StorageTaskCreateRequest::builder(
        StorageTaskKind::Import,
        hubuum_domain::PrincipalId::new(fixture.principal).unwrap(),
        json!({"changes":[]}),
        1,
    )
    .idempotency_key(Some(
        hubuum_task_core::IdempotencyKey::new("native_fixture").unwrap(),
    ))
    .receipt_binding(Some(TaskReceiptBinding::new(lookup, fixture.key())))
    .try_build()
    .unwrap();
    let retry = runtime
        .run_in_scope(
            StorageExecutionScope::default().with_application_access(permit),
            runtime.create_task(retry),
        )
        .await;
    let after = fixture.admin().read_task_control().await.unwrap();
    let exposure = fixture.admin().capture_application_execution(None).await;
    fixture.finish().await;
    assert_eq!(
        result,
        TaskReapplicationProgress::Blocked(TaskPurgeBlock::UnknownIdentity)
    );
    assert_eq!(
        after, before,
        "reapplication and rejected retry preserve the original receipt"
    );
    assert!(
        retry.is_err(),
        "captured application work cannot admit the reminted owner"
    );
    assert!(exposure.is_err());
}

#[tokio::test]
async fn released_hold_requires_a_checkpoint_covering_its_release_revision() {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool,async |connection| {
        setup(connection).await?;
        task(connection,"import").await?;
        let (ticket,proof)=prepare(connection,TaskPurgeScope::TaskDetails).await?;
        connection.batch_execute("UPDATE hubuum_control.task_retention_control SET revision=revision+1,hold_release_revision=revision+1 WHERE id=1; SAVEPOINT old_protection").await?;
        let result=sql_query("SELECT public.hubuum_task_purge_execute($1,$2,100,16777216)")
            .bind::<Jsonb,_>(serde_json::to_value(&ticket).unwrap()).bind::<Jsonb,_>(&proof).execute(connection).await;
        assert!(matches!(result,Err(diesel::result::Error::DatabaseError(diesel::result::DatabaseErrorKind::SerializationFailure,_))));
        connection.batch_execute("ROLLBACK TO SAVEPOINT old_protection").await?;
        let mut current=proof;
        current["task_revision"]=json!(ticket.prepared_revision().value()+1);
        assert_eq!(execute(connection,&ticket,&current,100,16_777_216).await?["state"],"removed");
        connection.batch_execute("ROLLBACK TO SAVEPOINT retention_fixture").await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
}

// A scan can discard every task before calling the blocker. Count both heap
// and index entries so the work check is independent of the selected plan.
async fn task_entries_read(
    connection: &mut PostgresConnection,
) -> Result<i64, PostgresStorageError> {
    let row = sql_query(
        "SELECT sum(pg_stat_get_xact_tuples_returned(relation))::bigint AS count
         FROM (
             SELECT 'public.tasks'::regclass::oid AS relation
             UNION ALL SELECT indexrelid FROM pg_index WHERE indrelid='public.tasks'::regclass
         ) inputs",
    )
    .get_result::<Count>(connection)
    .await?;
    Ok(row.count)
}

#[rstest]
#[case::full_page("task_details", 0, 64)]
#[case::past_held_page("task_details", 64, 3)]
#[case::no_outputs("expired_outputs", 0, 64)]
#[tokio::test]
async fn purge_preparation_checks_only_candidates_needed_to_fill_the_manifest(
    #[case] scope: &str,
    #[case] held: usize,
    #[case] limit: i32,
) {
    use std::collections::BTreeMap;

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool, async |connection| {
        setup(connection).await?;
        let seeded = sql_query(
            "WITH seeded AS (
                 INSERT INTO public.tasks(kind,status,finished_at,created_at)
                 SELECT 'import','succeeded',(now() AT TIME ZONE 'UTC')-interval '2 days',
                        (now() AT TIME ZONE 'UTC')-interval '3 days'
                 FROM generate_series(1,256) RETURNING id,logical_identity
             )
             SELECT jsonb_agg(jsonb_build_array(id,logical_identity #>> '{subject,identity,identity}')
                              ORDER BY id) AS material FROM seeded",
        )
        .get_result::<Material>(connection)
        .await?;
        let tasks: Vec<(i32, TaskIdentity)> = serde_json::from_value(seeded.material).unwrap();
        let (held, eligible) = tasks.split_at(held);
        for &(id, _) in held {
            hold_task(connection, id).await?;
        }

        // Count calls to the real blocker independently of the query plan.
        // Both the wrapper and the rename roll back with the fixture.
        connection
            .batch_execute(
                "CREATE TEMP TABLE purge_checks(task_identity uuid NOT NULL);
                 ALTER FUNCTION public.hubuum_task_purge_block(uuid,text,timestamptz)
                     RENAME TO unobserved_task_purge_block;
                 CREATE FUNCTION public.hubuum_task_purge_block(uuid,text,timestamptz)
                 RETURNS text LANGUAGE plpgsql SET search_path=pg_catalog AS $$
                 BEGIN
                     INSERT INTO pg_temp.purge_checks VALUES ($1);
                     RETURN public.unobserved_task_purge_block($1,$2,$3);
                 END $$;
                 REVOKE ALL ON FUNCTION public.hubuum_task_purge_block(uuid,text,timestamptz)
                     FROM PUBLIC;",
            )
            .await?;
        let before = task_entries_read(connection).await?;
        let result = sql_query(
            "SELECT coalesce(public.hubuum_task_purge_prepare($1,$2,$3),'null'::jsonb) AS material",
        )
        .bind::<SqlUuid, _>(Uuid::new_v4())
        .bind::<Text, _>(scope)
        .bind::<Integer, _>(limit)
        .get_result::<Material>(connection)
        .await?;
        let entries = task_entries_read(connection).await? - before;
        let calls = sql_query(
            "SELECT coalesce(jsonb_object_agg(task_identity,calls),'{}'::jsonb) AS material
             FROM (SELECT task_identity,count(*) AS calls FROM pg_temp.purge_checks
                   GROUP BY task_identity) counts",
        )
        .get_result::<Material>(connection)
        .await?;
        connection
            .batch_execute("ROLLBACK TO SAVEPOINT retention_fixture")
            .await?;

        let ticket: Option<TaskPurgeTicket> = serde_json::from_value(result.material).unwrap();
        let mut checks: BTreeMap<TaskIdentity, usize> =
            serde_json::from_value(calls.material).unwrap();
        for &(_, identity) in held {
            assert!(checks.remove(&identity).unwrap_or_default() <= 1);
        }
        if scope == "expired_outputs" {
            assert!(ticket.is_none());
            assert_eq!(entries, 0, "empty output purge must skip the task queue");
        } else {
            assert!(entries > 0, "details selection must observe task entries");
            // Select in task ID order, then canonicalize the manifest by identity.
            let mut expected: Vec<_> = eligible[..limit as usize]
                .iter()
                .map(|&(_, identity)| identity)
                .collect();
            expected.sort_unstable();
            let ticket = ticket.expect("eligible details fill the requested page");
            assert_eq!(ticket.manifest().scope(), TaskPurgeScope::TaskDetails);
            assert_eq!(ticket.manifest().tasks(), expected.as_slice());
            for identity in expected {
                assert_eq!(
                    checks.remove(&identity),
                    Some(2),
                    "check before and after locking"
                );
            }
        }
        assert!(checks.is_empty(), "checked {} extra tasks", checks.len());
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
}

#[rstest]
#[case::details("hubuum_task_details_visible")]
#[case::outputs("hubuum_task_outputs_visible")]
#[case::admission("hubuum_task_admission_allowed")]
#[tokio::test]
async fn task_visibility_lookups_have_a_fixed_buffer_budget_with_retained_purges(
    #[case] function: &str,
) {
    #[derive(QueryableByName)]
    struct Plan {
        #[diesel(sql_type = diesel::sql_types::Json, column_name = "QUERY PLAN")]
        value: Value,
    }
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool, async |connection| {
        setup(connection).await?;
        let task = task(connection, "import").await?;
        // Retained removal decisions outlive their task rows. A lookup for a
        // different task must not scan every retained target on each claim.
        connection.batch_execute("INSERT INTO hubuum_control.task_purge_batches(id,material,encoded_bytes) VALUES('22222222-2222-4222-8222-222222222222','{}',2); INSERT INTO hubuum_control.task_purge_targets(task_identity,scope,batch_id) SELECT gen_random_uuid(),'task_details','22222222-2222-4222-8222-222222222222' FROM generate_series(1,10000)").await?;
        let query = format!("SELECT public.{function}($1) AS allowed");
        assert!(sql_query(&query).bind::<Integer, _>(task).get_result::<Flag>(connection).await?.allowed);
        let query = format!("EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) SELECT public.{function}($1)");
        let plan = sql_query(query).bind::<Integer, _>(task).get_result::<Plan>(connection).await?.value;
        let buffers = plan[0]["Plan"]["Shared Hit Blocks"].as_u64().unwrap()
            + plan[0]["Plan"]["Shared Read Blocks"].as_u64().unwrap();
        assert!(buffers <= 64, "{function} read {buffers} shared buffers for one task: {plan}");
        connection.batch_execute("ROLLBACK TO SAVEPOINT retention_fixture").await?;
        Ok::<_, PostgresStorageError>(())
    }).await.unwrap();
}

#[tokio::test]
async fn task_delete_triggers_and_many_child_indexes_are_reviewed_explicitly() {
    let pool = integration_test_migration_pool(1);
    let (triggers,indexed)=with_transaction(&pool,async |connection| {
        let triggers=sql_query("WITH RECURSIVE relations(oid) AS (SELECT 'public.tasks'::regclass::oid UNION SELECT c.conrelid FROM pg_constraint c JOIN relations p ON p.oid=c.confrelid WHERE c.contype='f') SELECT jsonb_build_object('table',t.tgrelid::regclass::text,'trigger',t.tgname) AS material FROM pg_trigger t WHERE NOT t.tgisinternal AND (t.tgtype&8)=8 AND t.tgrelid IN (SELECT oid FROM relations) ORDER BY t.tgrelid::regclass::text,t.tgname").load::<Material>(connection).await?;
        let indexed=sql_query(
            "SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE schemaname='public'
                AND tablename='import_task_results' AND indexdef LIKE '%(task_id, id)%')
             AND EXISTS(SELECT 1 FROM pg_indexes WHERE schemaname='public'
                AND tablename='schema_impact_findings' AND indexdef LIKE '%(task_id, object_id)%')
             AND EXISTS(SELECT 1 FROM pg_indexes WHERE schemaname='public'
                AND tablename='tasks' AND indexdef LIKE
                '%(status, kind, COALESCE(%logical_identity%/submitted_by,reference,identity%uuid%), created_at, id)')
             AS allowed"
        ).get_result::<Flag>(connection).await?.allowed;
        Ok::<_,PostgresStorageError>((triggers.into_iter().map(|row|row.material).collect::<Vec<_>>(),indexed))
    }).await.unwrap();
    assert!(
        indexed,
        "Task claims and many-child purges need indexes matching their bounded lookup order"
    );
    assert_eq!(
        triggers,
        vec![
            json!({"table":"backup_task_outputs","trigger":"task_output_capacity"}),
            json!({"table":"export_task_outputs","trigger":"task_output_capacity"}),
            json!({"table":"remote_call_results","trigger":"task_output_capacity"}),
            json!({"table":"schema_profile_outputs","trigger":"task_output_capacity"}),
            json!({"table":"schema_repair_reports","trigger":"task_output_capacity"}),
            json!({"table":"schema_validation_work","trigger":"schema_work_deleted"}),
            json!({"table":"tasks","trigger":"task_capacity_accounting"}),
            json!({"table":"tasks","trigger":"task_execution_claim_delete"}),
        ],
        "New DELETE-trigger side effects require an explicit boundedness review"
    );
}

#[tokio::test]
async fn internal_supersession_receipt_catches_up_to_its_original_terminal_clock() {
    use hubuum_domain::{ClassId, CollectionId, PrincipalId};
    use hubuum_storage_core::{
        ComputedFieldStorage, ProtectedTaskKey, StorageComputedFieldRebuildRequest,
        StorageTaskCreateRequest, StorageTaskKind, StorageTaskSubmissionOutcome,
        TaskExecutionStorage, TaskQueueStorage, TaskReceiptBinding, TaskReceiptOutcome,
        TaskRequestFingerprint, TaskRetentionStorage, TaskSubmissionIdentity, TaskSubmissionLookup,
        TaskSubmissionResolution,
    };
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let class=with_transaction(&fixture.pool,async |connection| {
        assume_owner(connection).await?;
        let row=sql_query("INSERT INTO hubuumclass(name,description,collection_id) SELECT $1,'',id FROM collections WHERE parent_collection_id IS NULL RETURNING jsonb_build_object('id',id,'collection',collection_id) AS material")
            .bind::<Text,_>(format!("retention_supersession_{}",Uuid::new_v4().simple())).get_result::<Material>(connection).await?;
        Ok::<_,PostgresStorageError>(row.material)
    }).await.unwrap();
    let class_id = ClassId::new(class["id"].as_i64().unwrap() as i32).unwrap();
    let lookup = TaskSubmissionLookup::new(
        TaskSubmissionIdentity::new(
            fixture.owner,
            ProtectedTaskKey::new("c".repeat(64)).unwrap(),
        ),
        StorageTaskKind::Reindex,
        TaskRequestFingerprint::new("d".repeat(64)).unwrap(),
    );
    let create=StorageTaskCreateRequest::builder(StorageTaskKind::Reindex,PrincipalId::new(fixture.principal).unwrap(),json!({"type":"computed_fields","class_id":class_id.id(),"target_revision":0,"upper_bound":0}),0)
        .idempotency_key(Some(hubuum_task_core::IdempotencyKey::new("superseded_rebuild").unwrap()))
        .receipt_binding(Some(TaskReceiptBinding::new(lookup.clone(),fixture.key()))).try_build().unwrap();
    let runtime = fixture.runtime();
    let StorageTaskSubmissionOutcome::PendingProtection(ticket) =
        runtime.create_task(create).await.unwrap()
    else {
        panic!("pending")
    };
    runtime
        .request_computed_field_rebuild(StorageComputedFieldRebuildRequest::new(
            class_id,
            CollectionId::new(class["collection"].as_i64().unwrap() as i32).unwrap(),
            Some(PrincipalId::new(fixture.principal).unwrap()),
        ))
        .await
        .unwrap();
    let original=with_transaction(&fixture.pool,async |connection| {
        Ok::<_,PostgresStorageError>(sql_query("SELECT jsonb_build_object('finished_at',finished_at AT TIME ZONE 'UTC','body_redacted',request_payload IS NULL) AS material FROM tasks WHERE receipt_generation=$1")
            .bind::<SqlUuid,_>(ticket.receipt().generation().value()).get_result::<Material>(connection).await?.material)
    }).await.unwrap();
    let before = runtime.read_task_control().await.unwrap();
    assert!(matches!(
        before
            .receipt(ticket.receipt().submission())
            .unwrap()
            .outcome(),
        TaskReceiptOutcome::MayExecute
    ));
    assert!(
        matches!(
            runtime.lookup_task_submission(lookup).await.unwrap(),
            TaskSubmissionResolution::DetailsExpired(_)
        ),
        "lag never treats the retained key as fresh"
    );
    runtime.recover_expired_task_leases(10).await.unwrap();
    let after = runtime.read_task_control().await.unwrap();
    let settled = after
        .receipt(ticket.receipt().submission())
        .unwrap()
        .clone();
    with_transaction(&fixture.pool, async |connection| {
        assume_owner(connection).await?;
        sql_query("DELETE FROM hubuumclass WHERE id=$1")
            .bind::<Integer, _>(class_id.id())
            .execute(connection)
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
    fixture.finish().await;
    let TaskReceiptOutcome::Terminal {
        status,
        finished_at,
        ..
    } = settled.outcome()
    else {
        panic!("settled")
    };
    assert_eq!(
        *status,
        hubuum_storage_core::StorageTaskTerminalStatus::Cancelled
    );
    let original_clock: chrono::DateTime<chrono::Utc> =
        serde_json::from_value(original["finished_at"].clone()).unwrap();
    assert_eq!(*finished_at, original_clock);
    assert_eq!(original["body_redacted"], true);
}

#[rstest]
#[case::receipt_activity(false)]
#[case::competing_policy(true)]
#[tokio::test]
async fn policy_replacement_checks_policy_revision(#[case] competing_policy: bool) {
    use hubuum_storage_core::{
        StorageErrorKind, TaskRetentionPolicy, TaskRetentionPolicyChange, TaskRetentionStorage,
    };
    use std::time::Duration;

    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.admin();
    let before = storage.read_task_control().await.unwrap();
    let revision = before.policy().revision().next().unwrap();
    let policy = TaskRetentionPolicy::new(revision, Duration::from_secs(7200), None).unwrap();
    let change = TaskRetentionPolicyChange::new(before.policy().revision(), policy.clone());
    hubuum_storage_conformance::verify_protected_task_admission(
        &fixture.runtime(),
        fixture.request(),
        hubuum_storage_core::DeletionCheckpointIdentity::new("b".repeat(64)).unwrap(),
    )
    .await
    .unwrap();
    let settled = storage.read_task_control().await.unwrap();
    if competing_policy {
        storage
            .replace_task_retention_policy(change.clone())
            .await
            .unwrap();
    }
    let result = storage.replace_task_retention_policy(change).await;
    let after = storage.read_task_control().await.unwrap();
    let pool = fixture.pool.clone();
    fixture.finish().await;
    with_transaction(&pool, async |connection| {
        assume_owner(connection).await?;
        sql_query("DELETE FROM hubuum_control.task_retention_policies WHERE revision=$1")
            .bind::<BigInt, _>(revision.value())
            .execute(connection)
            .await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await
    .unwrap();
    if competing_policy {
        assert_eq!(result.unwrap_err().kind(), StorageErrorKind::Conflict);
    } else {
        result.unwrap();
        assert_eq!(after.policy(), &policy);
        assert_eq!(after.receipts(), settled.receipts());
    }
}

#[rstest]
#[case::create(false)]
#[case::release(true)]
#[tokio::test]
async fn hold_change_survives_receipt_activity(#[case] release: bool) {
    use hubuum_storage_core::TaskRetentionStorage;
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.admin();
    let change = fixture.hold_change(release).await;
    hubuum_storage_conformance::verify_protected_task_admission(
        &fixture.runtime(),
        fixture.request(),
        hubuum_storage_core::DeletionCheckpointIdentity::new("b".repeat(64)).unwrap(),
    )
    .await
    .unwrap();
    let other = TaskRetentionHold::new(
        TaskHoldId::generate(),
        change.hold().task(),
        Utc::now(),
        None,
        TaskHoldReason::Incident,
    )
    .unwrap();
    let settled = storage.read_task_control().await.unwrap();
    storage
        .change_task_hold(TaskHoldChange::new(&settled, other.clone()))
        .await
        .unwrap();
    let result = storage.change_task_hold(change.clone()).await;
    let after = storage.read_task_control().await.unwrap();
    fixture.finish().await;
    result.unwrap();
    assert_eq!(after.holds().get(&change.hold().id()), Some(change.hold()));
    assert_eq!(after.holds().get(&other.id()), Some(&other));
    assert_eq!(after.receipts(), settled.receipts());
}

#[rstest]
#[case::create(false)]
#[case::release(true)]
#[tokio::test]
async fn hold_change_rejects_competing_decision(#[case] release: bool) {
    use hubuum_storage_core::{StorageErrorKind, TaskRetentionStorage};
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.admin();
    let change = fixture.hold_change(release).await;
    let competing = if release {
        change.expected().unwrap().release(Utc::now()).unwrap()
    } else {
        TaskRetentionHold::new(
            change.hold().id(),
            change.hold().task(),
            change.hold().created_at(),
            None,
            TaskHoldReason::Incident,
        )
        .unwrap()
    };
    let state = storage.read_task_control().await.unwrap();
    storage
        .change_task_hold(TaskHoldChange::new(&state, competing))
        .await
        .unwrap();
    let before = storage.read_task_control().await.unwrap();
    let result = storage.change_task_hold(change).await;
    let after = storage.read_task_control().await.unwrap();
    fixture.finish().await;
    assert_eq!(result.unwrap_err().kind(), StorageErrorKind::Conflict);
    assert_eq!(after, before);
}

#[rstest]
#[case::create(false)]
#[case::release(true)]
#[tokio::test]
async fn generic_control_change_cannot_bypass_hold_protocol(#[case] release: bool) {
    use hubuum_storage_core::{StorageErrorKind, TaskControlChange, TaskRetentionStorage};
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let fixture = AdmissionFixture::new().await;
    let storage = fixture.admin();
    let change = fixture.hold_change(release).await;
    let before = storage.read_task_control().await.unwrap();
    let next = before.with_hold(change.hold().clone()).unwrap();
    let result = storage
        .commit_task_control(TaskControlChange::new(before.clone(), next).unwrap())
        .await;
    let after = storage.read_task_control().await.unwrap();
    fixture.finish().await;
    assert_eq!(result.unwrap_err().kind(), StorageErrorKind::InvalidInput);
    assert_eq!(after, before);
}

#[rstest]
#[case::interrupted(false)]
#[case::completed(true)]
#[tokio::test]
async fn native_expiry_keeps_an_erased_key_until_its_checkpoint_rotation_finishes(
    #[case] completed: bool,
) {
    let _guard = CONTROL_TEST_LOCK.lock().await;
    let pool = integration_test_migration_pool(1);
    with_transaction(&pool, async |connection| {
        setup(connection).await?;
        let key = "a".repeat(64);
        let generation = Uuid::new_v4();
        let target = json!({"reserved_key":key, "reservation":{
            "generation":generation,"expires_at":"2001-01-01T00:00:00Z","predecessor_protected":completed
        }});
        sql_query("INSERT INTO hubuum_control.erased_task_key_reservations(protected_key,generation,expires_at,material,encoded_bytes) VALUES($1,$2,'2001-01-01',$3,100)")
            .bind::<Text,_>(&key).bind::<SqlUuid,_>(generation).bind::<Jsonb,_>(&target["reservation"]).execute(connection).await?;
        sql_query("UPDATE hubuum_control.task_retention_control SET receipt_bytes=receipt_bytes+100, receipt_count=receipt_count+1 WHERE id=1").execute(connection).await?;
        let selected = sql_query("SELECT public.hubuum_task_receipts_expired(100) AS material").load::<Material>(connection).await?;
        assert_eq!(selected.iter().any(|row| row.material == target), completed);
        let applied = sql_query("SELECT to_jsonb(public.hubuum_task_receipts_expire(c.revision,clock_timestamp(),$1,c.revision,(a.material->>'lineage')::uuid,(a.material->>'epoch')::uuid)) AS material FROM hubuum_control.task_retention_control c CROSS JOIN hubuum_control.deletion_authority a WHERE c.id=1 AND a.id=1")
            .bind::<Jsonb,_>(json!([target])).get_result::<Material>(connection).await;
        assert_eq!(applied.is_ok(), completed);
        if completed {
            let stored = sql_query("SELECT public.hubuum_reserved_task_key($1) IS NULL AS allowed")
                .bind::<Text,_>(key).get_result::<Flag>(connection).await?;
            assert!(stored.allowed);
        }
        connection.batch_execute("ROLLBACK TO SAVEPOINT retention_fixture").await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
}
