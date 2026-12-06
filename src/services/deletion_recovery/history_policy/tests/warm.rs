use super::*;
use hubuum_artifacts::DestinationId;

impl Fixture {
    async fn configure_warm_archive(&mut self) -> DestinationId {
        use hubuum_artifacts::{ArtifactStore, Destination, FilesystemArtifactStore};
        use std::os::unix::fs::DirBuilderExt;
        let path = self.root.canonicalize().unwrap().join("warm");
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        let destination = Destination::new(DestinationId::generate(), "warm").unwrap();
        let store = FilesystemArtifactStore::open(&path).await.unwrap();
        store.register_destination(&destination).await.unwrap();
        let config = format!("{}={}", String::from(destination.id()), path.display())
            .parse()
            .unwrap();
        self.context = self
            .context
            .clone()
            .with_history_archive_filesystems(Some(&config), &[])
            .await
            .unwrap();
        destination.id()
    }
}

#[actix_web::test]
async fn reviewed_movement_identifies_the_same_closed_version_after_application() {
    use crate::events::EventContext;
    use actix_web::{App, test, web};
    use hubuum_domain::GroupId;
    use hubuum_storage_core::{StorageCollectionCreate, StorageCollectionUpdate};

    let mut fixture = Fixture::new().await;
    let destination = fixture.configure_warm_archive().await;
    let storage = storage_handle(&fixture.context);
    let event = EventContext::system();
    let collection = storage
        .collection_store()
        .create_collection(
            StorageCollectionCreate::new(
                format!("warm_{}", Uuid::new_v4().simple()),
                "original",
                GroupId::new(1).unwrap(),
                None,
            ),
            &event,
        )
        .await
        .unwrap()
        .into_value();
    let target = storage
        .resolve_logical_identity(StorageIdentityTarget::Resource {
            kind: hubuum_storage_core::StorageIdentityResourceKind::Collection,
            id: collection.id().into(),
        })
        .await
        .unwrap()
        .subject()
        .unwrap()
        .record_identity()
        .unwrap();
    storage
        .collection_store()
        .update_collection(
            collection.id(),
            StorageCollectionUpdate::new(None, Some("revised".into())),
            &event,
        )
        .await
        .unwrap()
        .into_value();
    let scope = serde_json::json!({"kind":"collection", "identity":target.resource()});
    let proposal = serde_json::json!({
        "action":"replace_policy", "family":"collection", "scope":scope, "expected_policy_revision":"0",
        "binding":{"kind":"indefinite"},
        "warm_archive":{"kind":"archive","destination":destination,"trigger":{"kind":"age","age_seconds":"0"}},
        "application":{"kind":"retrospective","closed_through":storage.capture_history_lifecycle().await.unwrap().observed_at()},
    });
    let bearer = format!("Bearer {}", fixture.bearer(false).await);
    let app = test::init_service(
        App::new()
            .app_data(web::Data::new(fixture.context.clone()))
            .configure(crate::api::config),
    )
    .await;
    let review: serde_json::Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/admin/history-lifecycle/policy-previews")
            .insert_header(("Authorization", bearer.clone()))
            .set_json(serde_json::json!({"change":proposal}))
            .to_request(),
    )
    .await;
    let app_result = test::call_service(
        &app,
        test::TestRequest::put()
            .uri("/api/v1/admin/history-lifecycle/policies")
            .insert_header(("Authorization", bearer.clone()))
            .set_json(serde_json::json!({"proposal":proposal, "review":review["reference"]}))
            .to_request(),
    )
    .await;
    assert_eq!(app_result.status(), actix_web::http::StatusCode::OK);
    let inspection: serde_json::Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/admin/history-lifecycle/inspect")
            .insert_header(("Authorization", bearer))
            .set_json(serde_json::json!({"family":"collection","scope":scope,"limit":10}))
            .to_request(),
    )
    .await;
    let observed = &inspection["warm_archive"];
    assert_eq!(observed, &review["impact"]["warm_archive"]);
    assert_eq!(observed["eligible_observed"], "1");
    assert_eq!(
        observed["samples"][0]["target"],
        serde_json::to_value(target).unwrap()
    );
    assert_eq!(inspection["eligible_observed"], "0");
}

#[rstest::rstest]
#[case::unconfigured_destination(false, "collection", serde_json::json!({"kind":"archive", "destination":Uuid::new_v4(), "trigger":{"kind":"age","age_seconds":"0"}}))]
#[case::different_registered_destination(true, "collection", serde_json::json!({"kind":"archive", "destination":Uuid::new_v4(), "trigger":{"kind":"age","age_seconds":"0"}}))]
#[case::null(false, "collection", serde_json::Value::Null)]
#[case::unsupported_family(false, "object", serde_json::json!({"kind":"keep_hot"}))]
#[actix_web::test]
async fn warm_policy_rejects_invalid_http_proposals(
    #[case] configure: bool,
    #[case] family: &str,
    #[case] binding: serde_json::Value,
) {
    use actix_web::{App, http::StatusCode, test, web};
    let mut fixture = Fixture::new().await;
    if configure {
        fixture.configure_warm_archive().await;
    }
    let app = test::init_service(
        App::new()
            .app_data(web::Data::new(fixture.context.clone()))
            .app_data(web::JsonConfig::default().error_handler(crate::errors::json_error_handler))
            .configure(crate::api::config),
    )
    .await;
    let mut proposal = serde_json::to_value(fixture.proposal()).unwrap();
    proposal["family"] = serde_json::json!(family);
    proposal["warm_archive"] = binding;
    let response = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/admin/history-lifecycle/policy-previews")
            .insert_header((
                "Authorization",
                format!("Bearer {}", fixture.bearer(false).await),
            ))
            .set_json(serde_json::json!({"change":proposal}))
            .to_request(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}
