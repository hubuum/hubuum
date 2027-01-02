//! A registered runtime reader plus an independent owner connection that
//! can commit changes while a read snapshot is open.
use super::*;
use crate::with_transaction;
use diesel_async::AsyncConnection;

pub(super) struct SnapshotReader {
    pub(super) storage: PostgresStorage,
    pub(super) owner: HistoryArchiveExecutionOwner,
    registration: RuntimeRegistration,
    writer: PostgresPool,
}

async fn as_owner(connection: &mut PostgresConnection) -> Result<(), PostgresStorageError> {
    connection
        .batch_execute("SET LOCAL lock_timeout='5s'")
        .await?;
    if database_role_tests_enabled() {
        sql_query("SELECT set_config('role',$1,true)")
            .bind::<Text, _>(integration_test_database_roles().owner().as_str())
            .execute(connection)
            .await?;
    }
    Ok(())
}

impl SnapshotReader {
    pub(super) const WITHDRAW: &str =
        "UPDATE hubuum_control.history_archive_captures SET retrieval_withdrawn=true WHERE id=$1";

    pub(super) async fn new() -> Self {
        let storage = PostgresStorage::unobserved(integration_test_pool(2));
        let registration = storage.register_runtime().await.unwrap();
        let application = storage
            .capture_application_execution(Some(registration.owner()))
            .await
            .unwrap();
        let owner = storage
            .run_in_scope(
                StorageExecutionScope::default().with_application_access(application),
                storage.admit_history_archive_execution(),
            )
            .await
            .unwrap();
        let writer = if database_role_tests_enabled() {
            integration_test_migration_pool(1)
        } else {
            integration_test_pool(1)
        };
        Self {
            storage,
            owner,
            registration,
            writer,
        }
    }

    pub(super) async fn install(&self, pins: [&HistoryArchiveCapture; 2]) {
        with_transaction(&self.writer, async |connection| {
            as_owner(connection).await?;
            for pin in pins {
                sql_query("WITH saved AS (
                    INSERT INTO hubuum_control.history_archive_captures(id,principal,expires_at,material,bytes)
                    VALUES ($1,$2,$3,$4,octet_length($4::text)+64) RETURNING bytes)
                    UPDATE hubuum_control.history_archive_capture_capacity
                    SET captures=captures+1, bytes=bytes+(SELECT bytes FROM saved) WHERE id=1")
                    .bind::<SqlUuid,_>(pin.id())
                    .bind::<SqlUuid,_>(Uuid::from_bytes(*pin.principal().as_bytes()))
                    .bind::<Timestamptz,_>(pin.available_until())
                    .bind::<Jsonb,_>(serde_json::to_value(pin).unwrap())
                    .execute(connection).await?;
            }
            Ok::<_, PostgresStorageError>(())
        }).await.unwrap();
    }

    pub(super) async fn invalidate(
        &self,
        id: Uuid,
        statement: &str,
    ) -> Result<(), PostgresStorageError> {
        // The writer commits independently of the reader's active storage
        // callback. It must not inherit the reader's runtime scope.
        self.writer
            .get()
            .await
            .unwrap()
            .transaction(async |connection| {
                as_owner(connection).await?;
                let affected = sql_query(statement)
                    .bind::<SqlUuid, _>(id)
                    .execute(connection)
                    .await?;
                assert_eq!(affected, 1);
                Ok::<_, PostgresStorageError>(())
            })
            .await
    }

    pub(super) async fn finish(self, ids: [Uuid; 2]) {
        with_transaction(&self.writer, async |connection| {
            as_owner(connection).await?;
            sql_query(
                "WITH removed AS (
                DELETE FROM hubuum_control.history_archive_captures WHERE id IN ($1,$2) RETURNING bytes)
                UPDATE hubuum_control.history_archive_capture_capacity
                SET captures=captures-(SELECT count(*) FROM removed),
                    bytes=bytes-(SELECT sum(bytes) FROM removed) WHERE id=1",
            )
            .bind::<SqlUuid, _>(ids[0])
            .bind::<SqlUuid, _>(ids[1])
            .execute(connection)
            .await?;
            Ok::<_, PostgresStorageError>(())
        }).await.unwrap();
        self.retire().await;
    }

    pub(super) async fn retire(self) {
        let completed = self
            .owner
            .after_drained(std::future::ready(Ok(())), std::future::ready(Ok(())))
            .await
            .unwrap();
        self.storage
            .settle_history_producer(completed.producer())
            .await
            .unwrap();
        self.storage
            .settle_history_publication(completed.into_publication())
            .await
            .unwrap();
        self.storage
            .unregister_runtime(self.registration)
            .await
            .unwrap();
    }
}
