#![cfg(feature = "integration-test-support")]

pub mod workload_lifecycle;

use diesel::sql_query;
use diesel::sql_types::{BigInt, Bool, Text, Uuid as SqlUuid};
use diesel_async::{RunQueryDsl, SimpleAsyncConnection};
use hubuum_storage_core::{
    DeletionControlStorage, HistoryLifecycleStorage, StorageExecutionPermit,
};
use hubuum_storage_postgres::test_support::{
    IsolatedRestoreTarget, database_role_tests_enabled, integration_test_database_roles,
    integration_test_database_url, integration_test_restore_database_url,
    integration_test_restore_migration_database_url,
};
use hubuum_storage_postgres::{
    PostgresConnection, PostgresPool, PostgresPoolSettings, PostgresStorage, PostgresStorageError,
    build_postgres_pool, with_transaction,
};
use rstest::rstest;
use std::{collections::BTreeMap, fs, path::Path};
use tokio::sync::Mutex;

use workload_lifecycle::{DOWN, UP};

const VERSION: &str = "20261229000001";
const ROLLBACK: &str = "Rollback-only archive compatibility fixture";
// These cases change the schema in the runner's separate restore
// database. Serialize only these migration fixtures; production concurrency
// contracts retain their normal parallel coverage in the other test binaries.
static MIGRATION_FIXTURE: Mutex<()> = Mutex::const_new(());

#[derive(diesel::QueryableByName)]
struct Allowed {
    #[diesel(sql_type = Bool)]
    allowed: bool,
}

fn pool(database_url: String) -> PostgresPool {
    build_postgres_pool(
        &PostgresPoolSettings::builder(database_url)
            .max_size(2)
            .statement_timeout_ms(10_000)
            .acquire_timeout_ms(5_000)
            .build()
            .unwrap(),
    )
    .unwrap()
}

struct Fixture {
    target: IsolatedRestoreTarget,
    admin: PostgresPool,
    backend: PostgresStorage,
}

impl Fixture {
    fn new() -> Self {
        let migration_url = integration_test_restore_migration_database_url();
        Self {
            target: IsolatedRestoreTarget::new(&migration_url, &integration_test_database_url())
                .unwrap(),
            admin: pool(migration_url),
            backend: PostgresStorage::unobserved(pool(integration_test_restore_database_url())),
        }
    }

    async fn prepare(
        &self,
        connection: &mut PostgresConnection,
    ) -> Result<(), PostgresStorageError> {
        self.target.validate_connection(connection).await?;
        if database_role_tests_enabled() {
            sql_query("SELECT set_config('role', $1, true)")
                .bind::<Text, _>(integration_test_database_roles().owner().as_str())
                .execute(connection)
                .await?;
        }
        // Match the production authority-before-registry lock order before DDL.
        sql_query("SELECT public.hubuum_deletion_execution_allowed() AS allowed")
            .get_result::<Allowed>(connection)
            .await?;
        revert_later_migrations(connection, VERSION).await
    }
}

#[derive(diesel::QueryableByName)]
struct AppliedMigration {
    #[diesel(sql_type = Text)]
    version: String,
}

/// Roll back newer migrations before exercising a guard at its own checkpoint.
async fn revert_later_migrations(
    connection: &mut PostgresConnection,
    checkpoint: &str,
) -> Result<(), PostgresStorageError> {
    let applied = sql_query("SELECT version FROM public.__diesel_schema_migrations WHERE version > $1 ORDER BY version DESC")
        .bind::<Text, _>(checkpoint)
        .load::<AppliedMigration>(connection).await?;
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let mut scripts = BTreeMap::new();
    for entry in fs::read_dir(root).expect("packaged migrations") {
        let directory = entry.expect("migration directory entry");
        let path = directory.path();
        if path.is_dir() {
            let name = directory.file_name().into_string().expect("migration name");
            let (version, _) = name.split_once('_').expect("versioned migration directory");
            scripts.insert(version.replace('-', ""), path.join("down.sql"));
        }
    }
    for migration in applied {
        let path = &scripts[&migration.version];
        let sql = fs::read_to_string(path).expect("packaged downgrade script");
        connection.batch_execute(&sql).await?;
        sql_query("DELETE FROM public.__diesel_schema_migrations WHERE version=$1")
            .bind::<Text, _>(migration.version)
            .execute(connection)
            .await?;
    }
    Ok(())
}

async fn entry(
    connection: &mut PostgresConnection,
    permit: &StorageExecutionPermit,
) -> Result<bool, diesel::result::Error> {
    let owner = permit.owner().expect("registered fixture owner");
    sql_query("SELECT public.hubuum_archive_history_entry($1,$2,$3,$4) AS allowed")
        .bind::<SqlUuid, _>(owner.id())
        .bind::<SqlUuid, _>(owner.ownership_token())
        .bind::<SqlUuid, _>(permit.fence().incarnation())
        .bind::<BigInt, _>(permit.fence().revision())
        .get_result::<Allowed>(connection)
        .await
        .map(|row| row.allowed)
}

// Only the consolidated schema can be installed. Neither supported runtime
// protocol may silently fall back to an unversioned registry.
#[rstest]
#[case::legacy(false)]
#[case::online_v1(true)]
#[tokio::test]
async fn archive_entry_requires_the_registered_protocol(#[case] online: bool) {
    let _serial = MIGRATION_FIXTURE.lock().await;
    let fixture = Fixture::new();
    let registration = if online {
        fixture.backend.register_history_runtime(None).await
    } else {
        fixture.backend.register_runtime().await
    }
    .unwrap();
    let permit = fixture
        .backend
        .capture_application_execution(Some(registration.owner()))
        .await
        .unwrap();
    let mut observed = None;
    let result = with_transaction(&fixture.admin, async |connection| {
        fixture.prepare(connection).await?;
        let allowed = entry(connection, &permit).await?;
        connection
            .batch_execute(
                "SAVEPOINT missing_protocol;
             ALTER TABLE hubuum_control.runtime_registrations DROP COLUMN history_protocol",
            )
            .await?;
        let unversioned = entry(connection, &permit).await;
        connection
            .batch_execute("ROLLBACK TO SAVEPOINT missing_protocol")
            .await?;
        observed = Some((allowed, unversioned));
        Err::<(), _>(PostgresStorageError::invalid_input(ROLLBACK))
    })
    .await;
    fixture
        .backend
        .unregister_runtime(registration)
        .await
        .unwrap();
    assert_eq!(result.unwrap_err().to_string(), ROLLBACK);
    let (allowed, unversioned) = observed.unwrap();
    assert!(allowed);
    assert!(
        unversioned
            .unwrap_err()
            .to_string()
            .contains("history_protocol")
    );
}

#[rstest]
#[case::runtime(
    "SELECT public.hubuum_register_history_runtime(gen_random_uuid(),gen_random_uuid(),NULL)",
    "Cannot downgrade retained application reapplication, runtime ownership, or active task claims"
)]
// The database validates the envelope. The adapter tests exercise compressed
// contents and the full round trip through the public archive functions.
#[case::packed_catalog(
    "INSERT INTO hubuum_control.history_archive_catalogs(resource,generation,packed,version_count)
        SELECT id,1,decode('4855424301','hex') || uuid_send(id) || int8send(1) ||
            int4send(1) || int4send(1) || decode('00','hex') || decode(repeat('11',48),'hex'),1
        FROM (SELECT gen_random_uuid() AS id) f",
    "Packed history archive catalogs remain"
)]
#[tokio::test]
async fn downgrade_preserves_retained_archive_state(#[case] setup: &str, #[case] reason: &str) {
    let _serial = MIGRATION_FIXTURE.lock().await;
    let fixture = Fixture::new();
    let result = with_transaction(&fixture.admin, async |connection| {
        fixture.prepare(connection).await?;
        connection.batch_execute(setup).await?;
        connection.batch_execute("SAVEPOINT downgrade").await?;
        let failure = connection.batch_execute(DOWN).await.unwrap_err();
        connection
            .batch_execute("ROLLBACK TO SAVEPOINT downgrade")
            .await?;
        assert!(failure.to_string().contains(reason), "{failure}");
        Err::<(), _>(PostgresStorageError::invalid_input(ROLLBACK))
    })
    .await;
    assert_eq!(result.unwrap_err().to_string(), ROLLBACK);
}

#[tokio::test]
async fn offline_round_trip_restores_task_review_clock_and_versioned_archive_entry() {
    let _serial = MIGRATION_FIXTURE.lock().await;
    let fixture = Fixture::new();
    let result = with_transaction(&fixture.admin, async |connection| {
        fixture.prepare(connection).await?;
        connection.batch_execute(DOWN).await?;
        let removed = sql_query("DELETE FROM public.__diesel_schema_migrations WHERE version=$1")
            .bind::<Text, _>(VERSION)
            .execute(connection)
            .await?;
        assert_eq!(removed, 1);
        // The last released task review trigger predates the identity backfill.
        // Updating acknowledgement alone must leave the lifecycle clock intact.
        connection.batch_execute(
            "SAVEPOINT task_review;
             DO $review$
             DECLARE task_id integer; before_review timestamp; after_review timestamp;
             BEGIN
                IF to_regnamespace('hubuum_control') IS NOT NULL THEN
                    RAISE EXCEPTION 'Workload control objects survived downgrade';
                END IF;
                INSERT INTO public.tasks(kind,status,finished_at,created_at,updated_at)
                    VALUES ('reindex','succeeded',now()-interval '1 hour',now()-interval '2 hours',now()-interval '1 hour')
                    RETURNING id,updated_at INTO STRICT task_id,before_review;
                UPDATE public.tasks SET acknowledged_at=now() WHERE id=task_id
                    RETURNING updated_at INTO STRICT after_review;
                IF before_review IS DISTINCT FROM after_review THEN
                    RAISE EXCEPTION 'Downgrade discarded the task review clock';
                END IF;
             END $review$;
             ROLLBACK TO SAVEPOINT task_review",
        ).await?;
        connection.batch_execute(UP).await?;
        let installed = sql_query(
            "SELECT public.hubuum_archive_history_requires_legacy_runtime() IS FALSE
             AND public.hubuum_register_history_runtime(gen_random_uuid(),gen_random_uuid(),NULL)
             AS allowed",
        )
        .get_result::<Allowed>(connection)
        .await?;
        assert!(installed.allowed);
        Err::<(), _>(PostgresStorageError::invalid_input(ROLLBACK))
    }).await;
    assert_eq!(result.unwrap_err().to_string(), ROLLBACK);
}
