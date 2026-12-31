use diesel::result::Error;
use diesel_async::AsyncConnection;

use super::*;

const ACCOUNT: &str = "SELECT consumers,attempts,reserved_bytes,released_attempts,released_bytes
                       FROM hubuum_control.archive_retrieval_capacity WHERE id=1";

#[derive(Debug, Eq, PartialEq, QueryableByName)]
struct Account {
    #[diesel(sql_type = Integer)]
    consumers: i32,
    #[diesel(sql_type = Integer)]
    attempts: i32,
    #[diesel(sql_type = BigInt)]
    reserved_bytes: i64,
    #[diesel(sql_type = BigInt)]
    released_attempts: i64,
    #[diesel(sql_type = BigInt)]
    released_bytes: i64,
}

#[rstest]
#[case::withdrawal(
    "UPDATE hubuum_control.history_archive_captures SET retrieval_withdrawn=true WHERE id=$1"
)]
#[case::reclamation("DELETE FROM hubuum_control.history_archive_captures WHERE id=$1")]
#[tokio::test]
async fn detaching_consumers_retains_physical_charges_and_rolls_back(#[case] detach: &str) {
    let pool = if database_role_tests_enabled() {
        integration_test_migration_pool(1)
    } else {
        integration_test_pool(1)
    };
    let mut connection = pool.get().await.unwrap();
    connection.test_transaction::<_, Error, _>(async |connection| {
        if database_role_tests_enabled() {
            sql_query("SELECT set_config('role',$1,true)")
                .bind::<Text,_>(integration_test_database_roles().owner().as_str())
                .execute(connection).await?;
        }
        let before = sql_query(format!("{ACCOUNT} FOR UPDATE")).get_result::<Account>(connection).await?;
        let attempt = Uuid::new_v4();
        let captures = [Uuid::new_v4(), Uuid::new_v4()];
        sql_query("INSERT INTO hubuum_control.archive_retrieval_attempts
                   (id,physical_identity,location,ordinal,block_bytes,ticket,incarnation,deletion_revision)
                   VALUES($1,uuid_send($1)||uuid_send($1),'{}',0,8,'ticket',gen_random_uuid(),0)")
            .bind::<SqlUuid,_>(attempt).execute(connection).await?;
        for capture in captures {
            let owner = Uuid::new_v4();
            sql_query("INSERT INTO hubuum_control.history_archive_captures(id,principal,expires_at,material,bytes)
                       VALUES($1,$2,clock_timestamp(),jsonb_build_object('id',$1,'principal',$2,'reserved_read_bytes',0),128)")
                .bind::<SqlUuid,_>(capture).bind::<SqlUuid,_>(owner).execute(connection).await?;
            sql_query("INSERT INTO hubuum_control.archive_retrieval_consumers VALUES($1,0,$2,$3)")
                .bind::<SqlUuid,_>(capture).bind::<SqlUuid,_>(owner).bind::<SqlUuid,_>(attempt).execute(connection).await?;
        }
        connection.batch_execute("UPDATE hubuum_control.archive_retrieval_capacity
                                  SET consumers=consumers+2,attempts=attempts+1,reserved_bytes=reserved_bytes+8 WHERE id=1;
                                  SAVEPOINT original_consumers").await?;
        for (index,capture) in captures.into_iter().enumerate() {
            sql_query(detach).bind::<SqlUuid,_>(capture).execute(connection).await?;
            let observed = sql_query(ACCOUNT).get_result::<Account>(connection).await?;
            assert_eq!(observed, Account { consumers: before.consumers+1-index as i32,
                attempts: before.attempts+1, reserved_bytes: before.reserved_bytes+8, ..before });
        }
        let remaining = sql_query("SELECT EXISTS(SELECT 1 FROM hubuum_control.archive_retrieval_attempts WHERE id=$1)
                             AND NOT EXISTS(SELECT 1 FROM hubuum_control.archive_retrieval_consumers WHERE attempt_id=$1) AS allowed")
            .bind::<SqlUuid,_>(attempt).get_result::<Allowed>(connection).await?;
        assert!(remaining.allowed);
        connection.batch_execute("ROLLBACK TO SAVEPOINT original_consumers").await?;
        let restored = sql_query("SELECT count(*)=2 AS allowed FROM hubuum_control.archive_retrieval_consumers WHERE attempt_id=$1")
            .bind::<SqlUuid,_>(attempt).get_result::<Allowed>(connection).await?;
        assert!(restored.allowed);
        assert_eq!(sql_query(ACCOUNT).get_result::<Account>(connection).await?.consumers,before.consumers+2);
        Ok(())
    }).await;
}

#[tokio::test]
async fn settlement_counts_each_physical_attempt_once_for_the_same_block() {
    let pool = if database_role_tests_enabled() {
        integration_test_migration_pool(1)
    } else {
        integration_test_pool(1)
    };
    let mut connection = pool.get().await.unwrap();
    connection.test_transaction::<_, Error, _>(async |connection| {
        if database_role_tests_enabled() {
            sql_query("SELECT set_config('role',$1,true)")
                .bind::<Text, _>(integration_test_database_roles().owner().as_str())
                .execute(connection).await?;
        }
        let before = sql_query(format!("{ACCOUNT} FOR UPDATE")).get_result::<Account>(connection).await?;
        let image = Uuid::new_v4();
        let destination = Uuid::new_v4();
        let physical = Uuid::new_v4();
        for count in 1..=2 {
            let attempt = Uuid::new_v4();
            sql_query("INSERT INTO hubuum_control.archive_retrieval_attempts
                       (id,physical_identity,location,ordinal,block_bytes,ticket,incarnation,deletion_revision,dispatch_confirmed)
                       VALUES($1,uuid_send($2)||uuid_send($2),jsonb_build_object('identity',
                                jsonb_build_object('destination',$3::uuid)),0,8,'ticket',$4,0,true)")
                .bind::<SqlUuid, _>(attempt)
                .bind::<SqlUuid, _>(physical)
                .bind::<SqlUuid, _>(destination)
                .bind::<SqlUuid, _>(image)
                .execute(connection).await?;
            connection.batch_execute("UPDATE hubuum_control.archive_retrieval_capacity
                                      SET attempts=attempts+1,reserved_bytes=reserved_bytes+8 WHERE id=1").await?;
            sql_query("UPDATE hubuum_control.archive_retrieval_attempts
                       SET observation='direct',observed_at=clock_timestamp(),due_at=NULL WHERE id=$1")
                .bind::<SqlUuid, _>(attempt)
                .execute(connection).await?;
            for _ in 0..2 {
                sql_query("SELECT hubuum_control.release_confirmed_retrievals($1,0,$2,'infinity'::timestamptz)")
                    .bind::<SqlUuid, _>(image)
                    .bind::<SqlUuid, _>(destination)
                    .execute(connection).await?;
            }
            let observed = sql_query(ACCOUNT).get_result::<Account>(connection).await?;
            assert_eq!(observed, Account {
                released_attempts: before.released_attempts + count,
                released_bytes: before.released_bytes + count * 8,
                ..before
            });
        }
        Ok(())
    }).await;
}

// Supply only the fields consumed by the SQL guard, bypassing deserialization
// so malformed inputs can reach the native authorization and accounting check.
fn dependency_member(count: usize) -> Value {
    let identity = serde_json::json!({"resource": Uuid::new_v4(), "version": Uuid::new_v4()});
    let authorization = serde_json::json!({"collection": 1, "name": "test", "identity": identity});
    let start = Utc::now() - chrono::Duration::seconds(2);
    let end = start + chrono::Duration::seconds(1);
    let digest = [42u8; 32];
    let dependencies: Vec<_> = (0..count).map(|_| Uuid::new_v4()).collect();
    serde_json::json!({
        "coverage": "dependency_incomplete",
        "authorization": authorization,
        "archive": {
            "identity": identity, "valid_from": start, "valid_to": end,
            "payload_digest": digest, "format_version": 3, "dependencies": dependencies
        },
        "hot": {"verified_primary_v1": {
            "authorization": authorization, "valid_from": start,
            "valid_to": end, "payload_digest": digest
        }}
    })
}

#[rstest]
#[case::live(serde_json::json!({}), StorageErrorKind::InputTooLarge)]
#[case::bounded_dependencies(dependency_member(128), StorageErrorKind::InputTooLarge)]
#[case::too_many_dependencies(dependency_member(129), StorageErrorKind::Unavailable)]
#[case::empty_dependencies(dependency_member(0), StorageErrorKind::Unavailable)]
#[case::unverified_dependency(serde_json::json!({
    "coverage": "dependency_incomplete", "archive": {"dependencies": [Uuid::new_v4()]}
}), StorageErrorKind::Unavailable)]
#[case::false_complete(serde_json::json!({
    "archive": {"dependencies": [Uuid::new_v4()]}
}), StorageErrorKind::Unavailable)]
#[case::missing(serde_json::json!({"read_budget_root": Uuid::new_v4()}), StorageErrorKind::Unavailable)]
#[case::actor(serde_json::json!({"principal": Uuid::new_v4()}), StorageErrorKind::Unavailable)]
#[case::longer_lifetime(serde_json::json!({"available_until": "infinity"}), StorageErrorKind::Unavailable)]
#[case::task(serde_json::json!({"task_id": 1}), StorageErrorKind::Unavailable)]
#[tokio::test]
async fn only_a_live_link_can_observe_exhaustion(
    #[case] patch: Value,
    #[case] expected: StorageErrorKind,
) {
    let pool = if database_role_tests_enabled() {
        integration_test_migration_pool(1)
    } else {
        integration_test_pool(1)
    };
    let mut connection = pool.get().await.unwrap();
    connection.test_transaction::<_, Error, _>(async |connection| {
        if database_role_tests_enabled() {
            sql_query("SELECT set_config('role',$1,true)")
                .bind::<Text, _>(integration_test_database_roles().owner().as_str())
                .execute(connection).await?;
        }
        // Exercise the private native guard independently of Rust's capture validation.
        let root = Uuid::new_v4();
        sql_query("INSERT INTO hubuum_control.history_archive_captures(id,principal,expires_at,material,bytes)
            SELECT $1,$2,$3,jsonb_build_object(
                'id',$1,'principal',$2,'available_until',$3,'read_budget_root',$1,'reserved_read_bytes',67108864,
                'selection',jsonb_build_object('family','collection_history','resource',gen_random_uuid()),
                'coverage','complete','authorization','{}'::jsonb,'archive',jsonb_build_object('dependencies','[]'::jsonb),
                'fence',jsonb_build_object('incarnation',$4,'revision',0),
                'execution',jsonb_build_object('generation',p.generation,'history',
                    jsonb_build_object('incarnation',$4,'deletion_revision',0,'authority_revision',h.authority_revision))
            ),1024 FROM hubuum_control.history_publication_control p, hubuum_control.history_lifecycle_control h
            WHERE p.id=1 AND h.id=1 FOR SHARE OF h,p")
            .bind::<SqlUuid, _>(root)
            .bind::<SqlUuid, _>(Uuid::new_v4())
            .bind::<Timestamptz, _>(Utc::now() + chrono::Duration::hours(1))
            .bind::<SqlUuid, _>(Uuid::new_v4())
            .execute(connection).await?;
        connection.batch_execute("SAVEPOINT charge_member").await?;
        let error = sql_query("SELECT hubuum_control.archive_read_budget(
            material || jsonb_build_object('id',gen_random_uuid(),'reserved_read_bytes',0) || $2,
            1,'infinity') FROM hubuum_control.history_archive_captures WHERE id=$1")
            .bind::<SqlUuid, _>(root)
            .bind::<Jsonb, _>(patch)
            .execute(connection).await.unwrap_err();
        connection.batch_execute("ROLLBACK TO SAVEPOINT charge_member").await?;
        assert_eq!(StorageError::from(PostgresStorageError::from(error)).kind(), expected);
        Ok(())
    }).await;
}
