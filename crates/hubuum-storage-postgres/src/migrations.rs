use std::collections::BTreeSet;

use diesel::RunQueryDsl;
use diesel::connection::{BoxableConnection, SimpleConnection};
use diesel::deserialize::QueryableByName;
use diesel::migration::{
    self, Migration, MigrationMetadata, MigrationName, MigrationSource, MigrationVersion,
};
use diesel::pg::Pg;
use diesel::sql_types::{BigInt, Integer, Text};
use diesel::{Connection, PgConnection};
use diesel_migrations::{EmbeddedMigrations, MigrationHarness, embed_migrations};
use hubuum_storage_core::StorageError;

use crate::pool::migration_url;
use crate::{DatabaseRoleNames, PostgresStorageError, database_role_reconciliation_sql};

fn connect(url: &str) -> Result<PgConnection, PostgresStorageError> {
    let url = migration_url(url)
        .map_err(|error| PostgresStorageError::invalid_input(error.to_string()))?;
    PgConnection::establish(&url).map_err(|error| PostgresStorageError::database(error.to_string()))
}

const MIGRATIONS: EmbeddedMigrations = embed_migrations!("migrations");

const CLASS_OWNERSHIP_VERSION: &str = "20261212000001";
const INDEPENDENT_COLLECTIONS_VERSION: &str = "20261215000001";

// Keep this set aligned with the hash-pinned offline migration reviews.
const OFFLINE_MIGRATIONS: &[&str] = &[
    "20261001000001",
    "20261005000001",
    "20261021000002",
    "20261027000001",
    "20261027000003",
    "20261029000001",
    "20261029000005",
    "20261029000006",
    "20261030000001",
    "20261031000001",
    "20261031000008",
    "20261110000001",
    "20261119000002",
    "20261201000001",
    "20261202000001",
    "20261203000001",
    "20261203000003",
    "20261205000001",
    "20261206000001",
    "20261206000002",
    "20261206000003",
    CLASS_OWNERSHIP_VERSION,
    INDEPENDENT_COLLECTIONS_VERSION,
    "20261216000001",
];

/// Whether pending migrations permit the previous API to remain online.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MigrationMode {
    Rolling,
    Offline,
}

#[derive(QueryableByName)]
struct AppliedMigration {
    #[diesel(sql_type = Text)]
    version: String,
}

#[derive(QueryableByName)]
struct IdentityBackfillBatch {
    #[diesel(sql_type = Integer)]
    changed: i32,
}

// Every call commits independently. A failed upgrade can resume without
// rewriting assigned identities or holding a transaction over the full history.
fn backfill_logical_identities(connection: &mut PgConnection) -> Result<(), StorageError> {
    loop {
        let batch =
            diesel::sql_query("SELECT public.hubuum_backfill_logical_identities(500) AS changed")
                .get_result::<IdentityBackfillBatch>(connection)
                .map_err(PostgresStorageError::from)?;
        if batch.changed == 0 {
            break;
        }
    }
    connection
        .batch_execute("SELECT public.hubuum_validate_logical_identities()")
        .map_err(PostgresStorageError::from)?;
    loop {
        let batch =
            diesel::sql_query("SELECT public.hubuum_backfill_task_capacity(500) AS changed")
                .get_result::<IdentityBackfillBatch>(connection)
                .map_err(PostgresStorageError::from)?;
        if batch.changed == 0 {
            break;
        }
    }
    Ok(())
}

/// Inspect migration history without modifying the database. Unknown applied
/// migrations reject a downgrade rather than treating it as a rolling update.
pub fn inspect_migration_mode(
    connection_url: &str,
    roles: Option<&DatabaseRoleNames>,
) -> Result<MigrationMode, StorageError> {
    let mut connection = connect(connection_url)?;
    if let Some(roles) = roles {
        connection
            .batch_execute(&format!("SET ROLE {};", roles.owner().quoted()))
            .map_err(PostgresStorageError::from)?;
    }
    let markers = diesel::sql_query(
        "SELECT to_regclass('public.__diesel_schema_migrations') IS NOT NULL AS has_migrations, \
         to_regclass('public.collections') IS NOT NULL AS has_collections",
    )
    .get_result::<DisposableRestoreMarkers>(&mut connection)
    .map_err(PostgresStorageError::from)?;
    let applied = if markers.has_migrations {
        applied_versions(&mut connection)?
    } else {
        Vec::new()
    };
    let known = embedded_migration_versions()?;
    migration_mode_for_versions(&applied, &known).map_err(StorageError::from)
}

fn embedded_migration_versions() -> Result<Vec<String>, PostgresStorageError> {
    let migrations = <EmbeddedMigrations as MigrationSource<Pg>>::migrations(&MIGRATIONS)
        .map_err(|error| PostgresStorageError::database(error.to_string()))?;
    Ok(migrations
        .into_iter()
        .map(|migration| migration.name().version().to_string())
        .collect())
}

fn applied_versions(connection: &mut PgConnection) -> Result<Vec<String>, PostgresStorageError> {
    Ok(
        diesel::sql_query("SELECT version::text FROM public.__diesel_schema_migrations")
            .load::<AppliedMigration>(connection)?
            .into_iter()
            .map(|row| row.version)
            .collect(),
    )
}

/// Undo only the additive class ownership migration. All writers must be
/// stopped, including any other migration runner. Lifecycle migrations remain.
pub fn revert_class_ownership(
    connection_url: &str,
    roles: Option<&DatabaseRoleNames>,
) -> Result<(), StorageError> {
    let mut connection = connect(connection_url)?;
    connection
        .transaction::<_, PostgresStorageError, _>(|connection| {
            if let Some(roles) = roles {
                connection.batch_execute(&format!("SET LOCAL ROLE {};", roles.owner().quoted()))?;
            }
            // Fence the history check and Diesel's removal of this exact version
            // in the same transaction as the two DDL statements in down.sql.
            connection.batch_execute(
                "SET LOCAL search_path = pg_catalog, public;
                 SET LOCAL lock_timeout = '5s';
                 SET LOCAL statement_timeout = '60s';
                 LOCK TABLE public.__diesel_schema_migrations IN ACCESS EXCLUSIVE MODE;",
            )?;
            let migrations = <EmbeddedMigrations as MigrationSource<Pg>>::migrations(&MIGRATIONS)
                .map_err(|error| PostgresStorageError::database(error.to_string()))?;
            let known = migrations
                .iter()
                .map(|m| m.name().version().to_string())
                .filter(|version| version.as_str() <= CLASS_OWNERSHIP_VERSION)
                .collect();
            let applied = applied_versions(connection)?.into_iter().collect();
            require_ownership_schema(&known, &applied)?;
            let ownership = migrations
                .iter()
                .find(|m| m.name().version() == MigrationVersion::from(CLASS_OWNERSHIP_VERSION))
                .ok_or_else(|| {
                    PostgresStorageError::database("Missing embedded ownership migration")
                })?;
            connection
                .revert_migration(ownership.as_ref())
                .map_err(|error| {
                    PostgresStorageError::database(format!(
                        "Failed to revert class ownership: {error}"
                    ))
                })?;
            Ok(())
        })
        .map_err(StorageError::from)
}

fn require_ownership_schema(
    known: &BTreeSet<String>,
    applied: &BTreeSet<String>,
) -> Result<(), PostgresStorageError> {
    if known.last().map(String::as_str) != Some(CLASS_OWNERSHIP_VERSION) || applied != known {
        return Err(PostgresStorageError::invalid_input(
            "Reverting class ownership requires the complete migration history ending at 20261212000001",
        ));
    }
    Ok(())
}

fn migration_mode_for_versions(
    applied: &[String],
    known: &[String],
) -> Result<MigrationMode, PostgresStorageError> {
    if applied.iter().any(|version| !known.contains(version)) {
        return Err(PostgresStorageError::database(
            "Database contains migrations unknown to this binary; use a matching binary and preserve independent deletion authority and recovery material; database downgrade is not supported",
        ));
    }
    Ok(
        if OFFLINE_MIGRATIONS
            .iter()
            .any(|version| !applied.iter().any(|applied| applied == version))
        {
            MigrationMode::Offline
        } else {
            MigrationMode::Rolling
        },
    )
}

#[derive(QueryableByName)]
struct DisposableDatabaseState {
    #[diesel(sql_type = Text)]
    database_name: String,
    #[diesel(sql_type = BigInt)]
    user_object_count: i64,
}

#[derive(QueryableByName)]
struct DisposableRestoreMarkers {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    has_migrations: bool,
    #[diesel(sql_type = diesel::sql_types::Bool)]
    has_collections: bool,
}

/// Apply every embedded PostgreSQL migration not yet recorded by Diesel.
pub fn run_embedded_migrations(connection_url: &str) -> Result<usize, StorageError> {
    run_embedded_migrations_with_roles(connection_url, None)
}

/// Apply migrations as the schema-owner role and reconcile runtime grants.
pub fn run_embedded_migrations_as(
    connection_url: &str,
    roles: &DatabaseRoleNames,
) -> Result<usize, StorageError> {
    run_embedded_migrations_with_roles(connection_url, Some(roles))
}

/// Require a genuinely empty, non-maintenance database and migrate it for an
/// isolated restore verification. The emptiness check and migrations share
/// one connection so a caller cannot accidentally point this path at an
/// already initialized Hubuum database.
pub fn prepare_disposable_restore_database(
    connection_url: &str,
    source: &hubuum_storage_core::StorageBackupReplay,
) -> Result<usize, StorageError> {
    let mut connection = connect(connection_url)?;
    let state = diesel::sql_query(
        "SELECT current_database()::text AS database_name, COUNT(*)::bigint AS user_object_count \
         FROM ( \
           SELECT relation.oid \
           FROM pg_catalog.pg_class AS relation \
           JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = relation.relnamespace \
           WHERE namespace.nspname <> 'information_schema' \
             AND namespace.nspname NOT LIKE 'pg\\_%' ESCAPE '\\' \
             AND relation.relkind IN ('r', 'p', 'v', 'm', 'S', 'f', 'c') \
           UNION ALL \
           SELECT routine.oid \
           FROM pg_catalog.pg_proc AS routine \
           JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = routine.pronamespace \
           WHERE namespace.nspname <> 'information_schema' \
             AND namespace.nspname NOT LIKE 'pg\\_%' ESCAPE '\\' \
           UNION ALL \
           SELECT type.oid \
           FROM pg_catalog.pg_type AS type \
           JOIN pg_catalog.pg_namespace AS namespace ON namespace.oid = type.typnamespace \
           WHERE namespace.nspname <> 'information_schema' \
             AND namespace.nspname NOT LIKE 'pg\\_%' ESCAPE '\\' \
             AND type.typtype IN ('c', 'd', 'e', 'm', 'r') \
             AND type.typrelid = 0 \
           UNION ALL \
           SELECT namespace.oid \
           FROM pg_catalog.pg_namespace AS namespace \
           WHERE namespace.nspname NOT IN ('information_schema', 'public') \
             AND namespace.nspname NOT LIKE 'pg\\_%' ESCAPE '\\' \
         ) AS user_objects",
    )
    .get_result::<DisposableDatabaseState>(&mut connection)
    .map_err(|error| {
        StorageError::from(PostgresStorageError::database(format!(
            "failed to inspect the disposable restore-test database: {error}"
        )))
    })?;
    if matches!(
        state.database_name.as_str(),
        "postgres" | "template0" | "template1"
    ) {
        return Err(StorageError::invalid_input(
            "Refused to use a PostgreSQL maintenance database for restore verification",
        ));
    }
    if state.user_object_count != 0 {
        return Err(StorageError::invalid_input(format!(
            "Refused restore verification because the target database contains {} user object(s); provide a newly created empty disposable database",
            state.user_object_count
        )));
    }
    let count = connection
        .run_pending_migrations(MIGRATIONS)
        .map_err(|error| {
            StorageError::from(PostgresStorageError::database(format!(
                "failed to migrate the disposable restore-test database: {error}"
            )))
        })
        .map(|migrations| migrations.len())?;
    backfill_logical_identities(&mut connection)?;
    let seeded = connection.transaction::<_, PostgresStorageError, _>(|connection| {
        for row in source.state_rows(hubuum_storage_core::StorageBackupStateSection::IdentityScopes) {
            let row = row.map_err(|error| PostgresStorageError::invalid_input(error.to_string()))?;
            if let Some(binding) = row.disposable_browser_binding().map_err(|error| PostgresStorageError::invalid_input(error.to_string()))? {
                diesel::sql_query("INSERT INTO authentication_provider_bindings(name,provider_id,kind,namespace) VALUES ($1,$2,$3,$4)")
                    .bind::<Text,_>(binding.name()).bind::<diesel::sql_types::Uuid,_>(binding.id())
                    .bind::<Text,_>(binding.kind().as_str()).bind::<Text,_>(binding.namespace()).execute(connection)?;
            }
        }
        Ok(())
    });
    if let Err(error) = seeded {
        reset_disposable_restore_database(connection_url)?;
        return Err(error.into());
    }
    Ok(count)
}

/// Remove the Hubuum schema created by [`prepare_disposable_restore_database`]
/// after an isolated restore test. This deliberately refuses databases that
/// do not contain both expected Hubuum marker tables.
pub fn reset_disposable_restore_database(connection_url: &str) -> Result<(), StorageError> {
    let mut connection = connect(connection_url)?;
    let markers = diesel::sql_query(
        "SELECT to_regclass('public.__diesel_schema_migrations') IS NOT NULL AS has_migrations, \
                to_regclass('public.collections') IS NOT NULL AS has_collections",
    )
    .get_result::<DisposableRestoreMarkers>(&mut connection)
    .map_err(|error| {
        StorageError::from(PostgresStorageError::database(format!(
            "failed to inspect disposable restore-test cleanup markers: {error}"
        )))
    })?;
    if !markers.has_migrations || !markers.has_collections {
        return Err(StorageError::invalid_input(
            "Refused disposable restore-test cleanup because Hubuum schema markers are missing",
        ));
    }
    connection
        .batch_execute(
            "DROP SCHEMA public CASCADE; DROP SCHEMA hubuum_control CASCADE; CREATE SCHEMA public;",
        )
        .map_err(|error| {
            StorageError::from(PostgresStorageError::database(format!(
                "failed to reset the disposable restore-test database: {error}"
            )))
        })
}

// A direct upgrade from before v0.0.26 can already contain independent objects.
// When the two migrations are pending together, create the temporary FK as
// NOT VALID and drop it in the same transaction. Diesel records both versions.
struct TransientOwnership<'a>(&'a dyn Migration<Pg>);

fn transient_ownership_ddl() -> migration::Result<&'static str> {
    include_str!("../migrations/2026-12-12-000001_class_ownership/up.sql")
        .trim_end()
        .strip_suffix(
            "ALTER TABLE public.hubuumobject VALIDATE CONSTRAINT hubuumobject_class_collection_fk;",
        )
        .ok_or_else(|| "Unexpected class ownership migration".into())
}

impl Migration<Pg> for TransientOwnership<'_> {
    fn run(&self, connection: &mut dyn BoxableConnection<Pg>) -> migration::Result<()> {
        connection.batch_execute(transient_ownership_ddl()?)?;
        Ok(())
    }

    fn revert(&self, connection: &mut dyn BoxableConnection<Pg>) -> migration::Result<()> {
        self.0.revert(connection)
    }

    fn metadata(&self) -> &dyn MigrationMetadata {
        self.0.metadata()
    }

    fn name(&self) -> &dyn MigrationName {
        self.0.name()
    }
}

fn apply_pending_migrations(connection: &mut PgConnection) -> migration::Result<usize> {
    let pending = connection.pending_migrations(MIGRATIONS)?;
    let mut migrations = pending.iter().peekable();
    while let Some(current) = migrations.next() {
        if current.name().version() == MigrationVersion::from(CLASS_OWNERSHIP_VERSION)
            && let Some(next) = migrations.next_if(|next| {
                next.name().version() == MigrationVersion::from(INDEPENDENT_COLLECTIONS_VERSION)
            })
        {
            connection.transaction::<_, Box<dyn std::error::Error + Send + Sync>, _>(
                |connection| {
                    connection.run_migration(&TransientOwnership(current.as_ref()))?;
                    connection.run_migration(next.as_ref())?;
                    Ok(())
                },
            )?;
        } else {
            connection.run_migration(current.as_ref())?;
        }
    }
    Ok(pending.len())
}

fn run_embedded_migrations_with_roles(
    connection_url: &str,
    roles: Option<&DatabaseRoleNames>,
) -> Result<usize, StorageError> {
    inspect_migration_mode(connection_url, roles)?;
    let mut connection = connect(connection_url)?;
    if let Some(roles) = roles {
        connection
            .batch_execute(&format!("SET ROLE {};", roles.owner().quoted()))
            .map_err(|error| {
                StorageError::from(PostgresStorageError::database(format!(
                    "failed to assume database schema-owner role '{}': {error}",
                    roles.owner().as_str()
                )))
            })?;
    }
    let applied_count = apply_pending_migrations(&mut connection).map_err(|error| {
        StorageError::from(PostgresStorageError::database(format!(
            "failed to run storage migrations: {error}"
        )))
    })?;
    if let Some(roles) = roles {
        connection
            .batch_execute(&database_role_reconciliation_sql(roles))
            .map_err(|error| {
                StorageError::from(PostgresStorageError::database(format!(
                    "failed to reconcile database ownership and runtime grants: {error}"
                )))
            })?;
    }
    backfill_logical_identities(&mut connection)?;
    Ok(applied_count)
}

#[cfg(test)]
mod tests {
    use super::{
        CLASS_OWNERSHIP_VERSION, INDEPENDENT_COLLECTIONS_VERSION, MigrationMode,
        OFFLINE_MIGRATIONS, embedded_migration_versions, migration_mode_for_versions,
        require_ownership_schema,
    };
    use rstest::rstest;

    #[rstest]
    #[case::fresh(vec![], MigrationMode::Offline)]
    #[case::previous(vec!["20260919000001"], MigrationMode::Offline)]
    #[case::before_collection_sinks(vec!["20260919000001", "20261001000001"], MigrationMode::Offline)]
    #[case::before_interactive_sessions(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001"], MigrationMode::Offline)]
    #[case::before_identities(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001", "20261021000002"], MigrationMode::Offline)]
    #[case::before_capacity(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001", "20261021000002", "20261027000001"], MigrationMode::Offline)]
    #[case::before_artifact_outputs(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001", "20261021000002", "20261027000001", "20261027000003"], MigrationMode::Offline)]
    #[case::before_managed_cleanup(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001", "20261021000002", "20261027000001", "20261027000003", "20261029000001", "20261029000002", "20261029000003", "20261029000004"], MigrationMode::Offline)]
    #[case::before_application_reapplication(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001", "20261021000002", "20261027000001", "20261027000003", "20261029000001", "20261029000002", "20261029000003", "20261029000004", "20261029000005"], MigrationMode::Offline)]
    #[case::before_protected_audit(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001", "20261021000002", "20261027000001", "20261027000003", "20261029000001", "20261029000002", "20261029000003", "20261029000004", "20261029000005", "20261029000006"], MigrationMode::Offline)]
    #[case::before_scheduling(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001", "20261021000002", "20261027000001", "20261027000003", "20261029000001", "20261029000002", "20261029000003", "20261029000004", "20261029000005", "20261029000006", "20261030000001"], MigrationMode::Offline)]
    #[case::before_task_retention(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001", "20261021000002", "20261027000001", "20261027000003", "20261029000001", "20261029000002", "20261029000003", "20261029000004", "20261029000005", "20261029000006", "20261030000001", "20261031000001"], MigrationMode::Offline)]
    #[case::before_waiting(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001", "20261021000002", "20261027000001", "20261027000003", "20261029000001", "20261029000002", "20261029000003", "20261029000004", "20261029000005", "20261029000006", "20261030000001", "20261031000001", "20261031000008"], MigrationMode::Offline)]
    #[case::before_runtime_policies(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001", "20261021000002", "20261027000001", "20261027000003", "20261029000001", "20261029000002", "20261029000003", "20261029000004", "20261029000005", "20261029000006", "20261030000001", "20261031000001", "20261031000008", "20261101000001"], MigrationMode::Offline)]
    #[case::before_history_lifecycle(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001", "20261021000002", "20261027000001", "20261027000003", "20261029000001", "20261029000002", "20261029000003", "20261029000004", "20261029000005", "20261029000006", "20261030000001", "20261031000001", "20261031000008", "20261101000001", "20261103000002", "20261103000004", "20261106000001", "20261110000001", "20261111000001", "20261119000001"], MigrationMode::Offline)]
    #[case::before_archive_history_and_erasure(vec!["20260919000001", "20261001000001", "20261005000001", "20261021000001", "20261021000002", "20261027000001", "20261027000003", "20261029000001", "20261029000002", "20261029000003", "20261029000004", "20261029000005", "20261029000006", "20261030000001", "20261031000001", "20261031000008", "20261101000001", "20261103000002", "20261103000004", "20261106000001", "20261110000001", "20261111000001", "20261119000001", "20261119000002"], MigrationMode::Offline)]
    fn pending_offline_migrations_determine_mode(
        #[case] applied: Vec<&str>,
        #[case] expected: MigrationMode,
    ) {
        let applied = applied.into_iter().map(str::to_owned).collect::<Vec<_>>();
        let known = embedded_migration_versions().unwrap();
        assert_eq!(
            migration_mode_for_versions(&applied, &known).unwrap(),
            expected
        );
    }

    #[rstest]
    #[case::segment_readers("20261203000003")]
    #[case::result_expiry("20261205000001")]
    #[case::external_authentication("20261206000001")]
    #[case::class_ownership(CLASS_OWNERSHIP_VERSION)]
    #[case::independent_collections(INDEPENDENT_COLLECTIONS_VERSION)]
    #[case::task_acknowledgements("20261216000001")]
    #[case::receipt_erasure("20261206000002")]
    #[case::audit_and_retrieval_accounting("20261206000003")]
    fn pending_lifecycle_migration_requires_an_offline_upgrade(#[case] pending: &str) {
        let known = embedded_migration_versions().unwrap();
        let applied = known
            .iter()
            .filter(|version| version.as_str() != pending)
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(
            migration_mode_for_versions(&applied, &known).unwrap(),
            MigrationMode::Offline
        );
    }

    #[test]
    fn fully_migrated_database_allows_a_rolling_restart() {
        let known = embedded_migration_versions().unwrap();
        assert_eq!(
            migration_mode_for_versions(&known, &known).unwrap(),
            MigrationMode::Rolling
        );
    }

    #[test]
    fn unknown_applied_migrations_reject_downgrades() {
        let error = migration_mode_for_versions(&["20990101000001".to_string()], &[])
            .expect_err("unknown database history must fail closed");
        assert!(
            error
                .to_string()
                .contains("database downgrade is not supported")
        );
    }

    #[test]
    fn each_embedded_migration_has_its_own_diesel_version() {
        let mut versions = embedded_migration_versions().unwrap();
        versions.sort_unstable();
        for pair in versions.windows(2) {
            assert_ne!(
                pair[0], pair[1],
                "Two embedded migrations share a Diesel version"
            );
        }
    }

    #[rstest]
    #[case::already_reverted(&["20261206000001"])]
    #[case::missing_predecessor(&[CLASS_OWNERSHIP_VERSION])]
    #[case::newer(&["20261206000001", CLASS_OWNERSHIP_VERSION, "20990101000001"])]
    #[case::unknown_older(&["20261206000001", "20261208000001", CLASS_OWNERSHIP_VERSION])]
    fn ownership_revert_rejects_unexpected_history(#[case] history: &[&str]) {
        let known = ["20261206000001", CLASS_OWNERSHIP_VERSION]
            .map(str::to_owned)
            .into();
        let applied = history
            .iter()
            .map(|version| (*version).to_owned())
            .collect();
        assert!(require_ownership_schema(&known, &applied).is_err());
    }

    #[cfg(feature = "integration-test-support")]
    #[rstest]
    #[case::direct_upgrade(true)]
    #[case::from_v26(false)]
    #[tokio::test]
    async fn independent_ownership_upgrade_preserves_objects(#[case] direct: bool) {
        use crate::test_support::{
            database_role_tests_enabled, integration_test_migration_pool, integration_test_pool,
        };
        use crate::{PostgresStorageError, with_transaction};
        use diesel_async::SimpleAsyncConnection;

        let pool = if database_role_tests_enabled() {
            integration_test_migration_pool(1)
        } else {
            integration_test_pool(1)
        };
        with_transaction(&pool, async |connection| -> Result<(), PostgresStorageError> {
            let owner = if direct { 20 } else { 10 };
            connection.batch_execute(&format!(
                "CREATE TEMP TABLE hubuumclass (id int PRIMARY KEY, collection_id int NOT NULL) ON COMMIT DROP;
                 CREATE TEMP TABLE hubuumobject (hubuum_class_id int REFERENCES hubuumclass(id) ON DELETE CASCADE, collection_id int NOT NULL) ON COMMIT DROP;
                 INSERT INTO hubuumclass VALUES (1,10);
                 INSERT INTO hubuumobject VALUES (1,{owner});"
            )).await?;
            let ownership = if direct {
                super::transient_ownership_ddl().unwrap()
            } else {
                include_str!("../migrations/2026-12-12-000001_class_ownership/up.sql")
            };
            let independent = include_str!("../migrations/2026-12-15-000001_independent_object_collections/up.sql");
            for sql in [ownership, independent] {
                connection.batch_execute(&sql.replace("public.", "pg_temp.")).await?;
            }
            connection.batch_execute(&format!(
                "UPDATE pg_temp.hubuumclass SET collection_id = 30;
                 DO $$ BEGIN
                    IF (SELECT collection_id FROM pg_temp.hubuumobject) IS DISTINCT FROM {owner} THEN
                        RAISE EXCEPTION 'object owner changed';
                    END IF;
                 END $$;"
            )).await?;
            Ok(())
        }).await.unwrap();
    }

    #[test]
    fn offline_migrations_match_reviewed_policy() {
        let reviews: serde_json::Value = serde_json::from_str(include_str!(
            "../../../.github/migration-offline-reviews.json"
        ))
        .unwrap();
        let versions = reviews["reviews"]
            .as_array()
            .unwrap()
            .iter()
            .map(|review| {
                let path = review["migration"].as_str().unwrap();
                let directory = path.split('/').nth_back(1).unwrap();
                directory.split('_').next().unwrap().replace('-', "")
            })
            .collect::<Vec<_>>();
        assert_eq!(versions, OFFLINE_MIGRATIONS);
    }
}
