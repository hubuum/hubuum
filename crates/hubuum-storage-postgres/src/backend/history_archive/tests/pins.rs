use super::*;
use crate::backend::deletion_control::read_application_on;
use crate::backend::history_archive::pins::read_on;
use diesel_async::AsyncConnection;
use hubuum_domain::VersionIdentity;
use hubuum_storage_core::StorageRecordIdentity;
use hubuum_storage_core::artifacts::{ArtifactIdentity, ArtifactReference};
use serde_json::json;

#[rstest]
#[case::matching(true, true)]
#[case::other_version(true, false)]
#[case::other_resource(false, true)]
#[tokio::test]
async fn restored_archive_obligations_match_resource_and_version_by_uuid(
    #[case] same_resource: bool,
    #[case] same_version: bool,
) {
    let pool = if database_role_tests_enabled() {
        integration_test_migration_pool(1)
    } else {
        integration_test_pool(1)
    };
    let mut connection = pool.get().await.unwrap();
    connection.test_transaction::<_, PostgresStorageError, _>(async |connection| {
        if database_role_tests_enabled() {
            sql_query("SELECT set_config('role',$1,true)")
                .bind::<Text, _>(integration_test_database_roles().owner().as_str())
                .execute(connection).await?;
        }
        let resource = ResourceIdentity::generate();
        let version = VersionIdentity::generate();
        let target = StorageRecordIdentity::new(
            if same_resource { resource } else { ResourceIdentity::generate() },
            if same_version { version } else { VersionIdentity::generate() },
        );
        let capture = Uuid::new_v4();
        let principal = Uuid::new_v4();
        let location = ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [42; 32]);
        let identity = json!({
            "resource": resource.to_string().to_uppercase(),
            "version": version.to_string().to_uppercase(),
        });
        let pin = json!({
            "id": capture, "principal": principal, "reserved_read_bytes": 0,
            "archive": {"identity": identity, "location": location},
        });
        sql_query("INSERT INTO hubuum_control.history_archive_captures(id,principal,expires_at,material,bytes)
                   VALUES($1,$2,clock_timestamp(),$3,octet_length($3::text))")
            .bind::<SqlUuid, _>(capture)
            .bind::<SqlUuid, _>(principal)
            .bind::<Jsonb, _>(pin)
            .execute(connection).await?;
        let claim = json!({"capture": capture, "identity": identity});
        sql_query("INSERT INTO hubuum_control.history_archive_publication_claims
                   (publication_id,publication_ownership,producer_id,producer_ownership,capture_id,material,encoded_intent)
                   VALUES(gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),$1,$2,$3)")
            .bind::<SqlUuid, _>(capture)
            .bind::<Binary, _>(serde_json::to_vec(&claim).unwrap())
            .bind::<Binary, _>(b"stored intent".as_slice())
            .execute(connection).await?;

        let fence = read_application_on(connection).await?.fence();
        let inventory = read_on(connection, target, fence).await?;
        let matches = same_resource && same_version;
        assert_eq!(inventory.locations(), if matches { std::slice::from_ref(&location) } else { &[] });
        assert_eq!(inventory.pending_publications().len(), usize::from(matches));
        Ok(())
    }).await;
}
