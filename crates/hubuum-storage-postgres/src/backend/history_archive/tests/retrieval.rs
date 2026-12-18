use diesel::result::Error;
use diesel_async::AsyncConnection;

use super::*;

#[derive(Debug, Eq, PartialEq, QueryableByName)]
struct Account {
    #[diesel(sql_type = Integer)]
    consumers: i32,
    #[diesel(sql_type = Integer)]
    attempts: i32,
    #[diesel(sql_type = BigInt)]
    reserved_bytes: i64,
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
        let account = "SELECT consumers,attempts,reserved_bytes FROM hubuum_control.archive_retrieval_capacity WHERE id=1";
        let before = sql_query(format!("{account} FOR UPDATE")).get_result::<Account>(connection).await?;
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
            let observed = sql_query(account).get_result::<Account>(connection).await?;
            assert_eq!(observed, Account { consumers: before.consumers+1-index as i32,
                attempts: before.attempts+1, reserved_bytes: before.reserved_bytes+8 });
        }
        let remaining = sql_query("SELECT EXISTS(SELECT 1 FROM hubuum_control.archive_retrieval_attempts WHERE id=$1)
                             AND NOT EXISTS(SELECT 1 FROM hubuum_control.archive_retrieval_consumers WHERE attempt_id=$1) AS allowed")
            .bind::<SqlUuid,_>(attempt).get_result::<Allowed>(connection).await?;
        assert!(remaining.allowed);
        connection.batch_execute("ROLLBACK TO SAVEPOINT original_consumers").await?;
        let restored = sql_query("SELECT count(*)=2 AS allowed FROM hubuum_control.archive_retrieval_consumers WHERE attempt_id=$1")
            .bind::<SqlUuid,_>(attempt).get_result::<Allowed>(connection).await?;
        assert!(restored.allowed);
        assert_eq!(sql_query(account).get_result::<Account>(connection).await?.consumers,before.consumers+2);
        Ok(())
    }).await;
}
