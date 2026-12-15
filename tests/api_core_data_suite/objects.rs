#[cfg(test)]
mod tests {
    use std::time::Duration;

    use diesel::sql_types::{Bool, Integer, Text};
    use hubuum_storage_postgres::diesel_async_prelude::*;
    use hubuum_storage_postgres::test_support::{
        database_role_tests_enabled, integration_test_database_roles,
        integration_test_migration_pool,
    };
    use rstest::rstest;

    use crate::events::EventContext;
    use crate::models::traits::{CreateObjectInResolvedClass, ResolveClassTarget};
    use crate::models::{
        ClassSelector, HubuumClassID, HubuumObject, HubuumObjectID, NewHubuumClass,
        NewHubuumObject, UpdateHubuumObject,
    };
    use crate::traits::{CanDelete, CanSave};
    use actix_web::{http::StatusCode, test};
    use hubuum_storage_postgres::{PostgresPool, with_connection, with_transaction};

    use crate::pagination::{NEXT_CURSOR_HEADER, TOTAL_COUNT_HEADER};
    use crate::tests::api_operations::{delete_request, get_request, patch_request, post_request};
    use crate::tests::asserts::{assert_response_status, header_value};
    use crate::tests::constants::{SchemaType, get_schema};
    use crate::tests::{
        ObjectFixture, TestContext, cleanup_test_classes as cleanup, create_object_fixture,
        create_test_classes, test_context,
    };
    // use crate::{assert_contains_all, assert_contains_same_ids};

    const OBJECT_ENDPOINT: &str = "/api/v1/classes";
    const COMPUTED_CLASS_LOCK_NAMESPACE: i32 = 1_133_113;

    #[derive(QueryableByName)]
    struct WaitingLock {
        #[diesel(sql_type = Bool)]
        waiting: bool,
    }

    async fn wait_for_computed_lock_waiter(pool: &PostgresPool, class_id: i32) {
        for _ in 0..100 {
            let waiting = with_connection(pool, async |conn| {
                diesel::sql_query(
                    "SELECT EXISTS (\
                        SELECT 1 FROM pg_locks \
                        WHERE locktype = 'advisory' \
                          AND classid = $1::oid \
                          AND objid = $2::oid \
                          AND objsubid = 2 \
                          AND NOT granted\
                    ) AS waiting",
                )
                .bind::<Integer, _>(COMPUTED_CLASS_LOCK_NAMESPACE)
                .bind::<Integer, _>(class_id)
                .get_result::<WaitingLock>(conn)
                .await
            })
            .await
            .unwrap()
            .waiting;
            if waiting {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("object creation did not request the computed-class lock");
    }

    fn object_in_class_endpoint(class_id: i32, object_id: i32) -> String {
        format!("{OBJECT_ENDPOINT}/{class_id}/{object_id}")
    }

    fn objects_in_class_endpoint(class_id: i32) -> String {
        format!("{OBJECT_ENDPOINT}/{class_id}/")
    }

    #[derive(QueryableByName)]
    struct ExplainRow {
        #[diesel(sql_type = Text)]
        #[diesel(column_name = "QUERY PLAN")]
        query_plan: String,
    }

    async fn create_test_objects(
        context: &TestContext,
        prefix: &str,
        count: usize,
    ) -> ObjectFixture {
        let class = NewHubuumClass {
            collection_id: 0,
            name: format!("test class {prefix}"),
            description: "Test class description".to_string(),
            json_schema: None,
            validate_schema: None,
        };

        let mut objects = Vec::new();

        for i in 0..count {
            objects.push(NewHubuumObject {
                collection_id: 0,
                hubuum_class_id: 0,
                data: serde_json::json!({"test": format!("data_{i}")}),
                name: format!("{prefix} test object {i}"),
                description: format!("{prefix} test object description {i}"),
            });
        }

        create_object_fixture(
            &context.pool,
            context.collection_fixture(prefix).await,
            class,
            objects,
        )
        .await
        .unwrap()
    }

    async fn create_json_ip_filter_fixture(
        context: &TestContext,
        prefix: &str,
    ) -> (crate::tests::CollectionFixture, crate::models::HubuumClass) {
        let collection = context.collection_fixture(prefix).await;
        let class = NewHubuumClass {
            collection_id: collection.collection.id,
            name: format!("json ip filter class {prefix}"),
            description: format!("json ip filter class {prefix}"),
            json_schema: None,
            validate_schema: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let test_objects = [
            (
                "network_filter_object_0",
                serde_json::json!({
                    "network": { "address": "10.0.0.10" }
                }),
            ),
            (
                "network_filter_object_1",
                serde_json::json!({
                    "network": { "address": "10.0.0.0/24" }
                }),
            ),
            (
                "network_filter_object_2",
                serde_json::json!({
                    "network": { "address": "10.0.0.0/25" }
                }),
            ),
            (
                "network_filter_object_3",
                serde_json::json!({
                    "network": { "address": "not-an-ip" }
                }),
            ),
            (
                "network_filter_object_4",
                serde_json::json!({
                    "network": { "address": "2001:db8::10" }
                }),
            ),
            (
                "network_filter_object_5",
                serde_json::json!({
                    "network": { "address": "10.0.1.10" }
                }),
            ),
            (
                "network_filter_object_6",
                serde_json::json!({
                    "hostname": "missing-network"
                }),
            ),
        ];

        for (name, data) in test_objects {
            NewHubuumObject {
                collection_id: collection.collection.id,
                hubuum_class_id: class.id,
                data,
                name: name.to_string(),
                description: name.to_string(),
            }
            .save_without_events(&context.pool)
            .await
            .unwrap();
        }

        (collection, class)
    }

    async fn assert_json_ip_filter_query(
        context: &TestContext,
        prefix: &str,
        query_string: &str,
        expected_names: Vec<&str>,
    ) {
        let (collection, class) = create_json_ip_filter_fixture(context, prefix).await;

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!(
                "{OBJECT_ENDPOINT}/{}/?collections={}&{}&sort=id",
                class.id, collection.collection.id, query_string
            ),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let total_count =
            header_value(&resp, TOTAL_COUNT_HEADER).and_then(|value| value.parse::<i64>().ok());
        assert_eq!(total_count, Some(expected_names.len() as i64));
        let objects: Vec<HubuumObject> = test::read_body_json(resp).await;

        let object_names: Vec<&str> = objects.iter().map(|object| object.name.as_str()).collect();
        assert_eq!(object_names, expected_names);

        collection.cleanup().await.unwrap();
    }

    async fn create_json_typed_filter_fixture(
        context: &TestContext,
        prefix: &str,
    ) -> (crate::tests::CollectionFixture, crate::models::HubuumClass) {
        let collection = context.collection_fixture(prefix).await;
        let class = NewHubuumClass {
            collection_id: collection.collection.id,
            name: format!("json typed filter class {prefix}"),
            description: format!("json typed filter class {prefix}"),
            json_schema: None,
            validate_schema: Some(false),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let test_objects = [
            (
                "typed_filter_object_0",
                serde_json::json!({
                    "metrics": { "cpu_count": 2 },
                    "flags": { "enabled": true },
                    "maintenance": { "window_start": "2026-03-01" }
                }),
            ),
            (
                "typed_filter_object_1",
                serde_json::json!({
                    "metrics": { "cpu_count": 8 },
                    "flags": { "enabled": false },
                    "maintenance": { "window_start": "2026-03-15T08:00:00Z" }
                }),
            ),
            (
                "typed_filter_object_2",
                serde_json::json!({
                    "metrics": { "cpu_count": 16 },
                    "flags": { "enabled": true },
                    "maintenance": { "window_start": "2026-04-01T01:00:00+01:00" }
                }),
            ),
            (
                "typed_filter_object_invalid",
                serde_json::json!({
                    "metrics": { "cpu_count": "many" },
                    "flags": { "enabled": "sometimes" },
                    "maintenance": { "window_start": "not-a-date" }
                }),
            ),
            (
                "typed_filter_object_missing",
                serde_json::json!({
                    "hostname": "no-typed-fields"
                }),
            ),
        ];

        for (name, data) in test_objects {
            NewHubuumObject {
                collection_id: collection.collection.id,
                hubuum_class_id: class.id,
                data,
                name: name.to_string(),
                description: name.to_string(),
            }
            .save_without_events(&context.pool)
            .await
            .unwrap();
        }

        (collection, class)
    }

    async fn assert_json_typed_filter_query(
        context: &TestContext,
        prefix: &str,
        query_string: &str,
        expected_names: Vec<&str>,
    ) {
        let (collection, class) = create_json_typed_filter_fixture(context, prefix).await;

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!(
                "{OBJECT_ENDPOINT}/{}/?collections={}&{}&sort=id",
                class.id, collection.collection.id, query_string
            ),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let objects: Vec<HubuumObject> = test::read_body_json(resp).await;

        let object_names: Vec<&str> = objects.iter().map(|object| object.name.as_str()).collect();
        assert_eq!(object_names, expected_names);

        collection.cleanup().await.unwrap();
    }

    #[rstest]
    #[actix_rt::test]
    async fn get_patch_and_delete_objects_in_class(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let classes = create_test_classes(&context, "get_patch_and_delete_objects_in_class").await;

        let class = &classes[0];

        let object = NewHubuumObject {
            collection_id: class.collection_id,
            hubuum_class_id: class.id,
            data: serde_json::json!({"test": "data"}),
            name: "test object".to_string(),
            description: "test object description".to_string(),
        };

        let object = object.save_without_events(&context.pool).await.unwrap();

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &object_in_class_endpoint(class.id, object.id),
        )
        .await;

        let resp = assert_response_status(resp, StatusCode::OK).await;

        let object_from_api: HubuumObject = test::read_body_json(resp).await;
        assert_eq!(object_from_api, object);

        let updated_object = UpdateHubuumObject {
            collection_id: None,
            hubuum_class_id: None,
            data: None,
            name: Some("updated object".to_string()),
            description: None,
        };

        let resp = patch_request(
            &context.pool,
            &context.admin_token,
            &object_in_class_endpoint(class.id, object.id),
            updated_object,
        )
        .await;

        let resp = assert_response_status(resp, StatusCode::OK).await;
        let updated_object_from_req: HubuumObject = test::read_body_json(resp).await;
        assert_eq!(updated_object_from_req.name, "updated object");

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &object_in_class_endpoint(class.id, object.id),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let updated_object_from_api: HubuumObject = test::read_body_json(resp).await;

        assert_eq!(updated_object_from_api, updated_object_from_req);

        let resp = delete_request(
            &context.pool,
            &context.admin_token,
            &object_in_class_endpoint(class.id, object.id),
        )
        .await;

        assert_response_status(resp, StatusCode::NO_CONTENT).await;

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &object_in_class_endpoint(class.id, object.id),
        )
        .await;
        assert_response_status(resp, StatusCode::NOT_FOUND).await;

        cleanup(&classes).await;
    }

    // This will create objects with the same name but potentially in differnet classes.
    // This is to test that the name is unique within the class.
    // [class_idx1, class_idx2] [expected_status1, expected_status2]
    #[rstest]
    #[case::class_0_0_conflict([0, 0], [StatusCode::CREATED, StatusCode::CONFLICT])]
    #[case::class_0_1_ok([0, 1], [StatusCode::CREATED, StatusCode::CREATED])]
    #[case::class_0_2_ok([0, 2], [StatusCode::CREATED, StatusCode::CREATED])]
    #[case::class_1_1_conflict([1, 1], [StatusCode::CREATED, StatusCode::CONFLICT])]
    #[case::class_2_2_conflict([2, 2], [StatusCode::CREATED, StatusCode::CONFLICT])]
    #[actix_web::test]
    async fn create_object_in_class(
        #[case] class_ids: [i32; 2],
        #[case] expected_statuses: [StatusCode; 2],
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let literal = format!(
            "create_object_in_class_{}",
            class_ids
                .iter()
                .map(|i| i.to_string())
                .collect::<Vec<String>>()
                .join("_")
        );
        let classes = create_test_classes(&context, &literal).await;

        for (class_id, expected_status) in class_ids.iter().zip(expected_statuses.iter()) {
            let class = &classes[*class_id as usize];

            let object = NewHubuumObject {
                collection_id: class.collection_id,
                hubuum_class_id: class.id,
                data: serde_json::json!({"test": "data"}),
                name: "test create object".to_string(),
                description: "test create object description".to_string(),
            };

            let resp = post_request(
                &context.pool,
                &context.admin_token,
                &format!("{}/{}/", OBJECT_ENDPOINT, class.id),
                &object,
            )
            .await;

            let resp = assert_response_status(resp, *expected_status).await;

            if expected_status == &StatusCode::CREATED {
                let headers = resp.headers().clone();

                let object_from_api: HubuumObject = test::read_body_json(resp).await;
                assert_eq!(object_from_api.name, object.name);
                assert_eq!(object_from_api.description, object.description);
                assert_eq!(object_from_api.data, object.data);
                assert_eq!(object_from_api.collection_id, object.collection_id);
                assert_eq!(object_from_api.hubuum_class_id, object.hubuum_class_id);

                let object_url = format!("{}/{}/{}", OBJECT_ENDPOINT, class.id, object_from_api.id);

                let created_object_url = headers.get("Location").unwrap().to_str().unwrap();
                assert_eq!(created_object_url, object_url);
            }
        }
        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn object_creation_locks_computed_state_before_the_class_row(
        #[future(awt)] test_context: TestContext,
    ) {
        let classes = create_test_classes(&test_context, "object create computed lock order").await;
        let class = classes[0].clone();
        let target = ClassSelector::by_id(HubuumClassID::new(class.id).unwrap())
            .resolve_class_target(&test_context.pool)
            .await
            .unwrap();
        let object = NewHubuumObject {
            collection_id: class.collection_id,
            hubuum_class_id: class.id,
            data: serde_json::json!({"created": true}),
            name: test_context.scoped_name("object create computed lock order"),
            description: "object create computed lock order".to_string(),
        };
        let create_pool = test_context.pool.clone();
        let class_id = class.id;

        let create_task = with_transaction(&test_context.pool, async |conn| {
            diesel::sql_query("SELECT pg_advisory_xact_lock($1, $2)")
                .bind::<Integer, _>(COMPUTED_CLASS_LOCK_NAMESPACE)
                .bind::<Integer, _>(class_id)
                .execute(conn)
                .await?;

            let create_task = tokio::spawn(async move {
                object
                    .create_object_in_resolved_class(&create_pool, &target, &EventContext::system())
                    .await
            });
            wait_for_computed_lock_waiter(&test_context.pool, class_id).await;

            diesel::sql_query("SELECT id FROM hubuumclass WHERE id = $1 FOR UPDATE NOWAIT")
                .bind::<Integer, _>(class_id)
                .execute(conn)
                .await?;
            Ok::<_, diesel::result::Error>(create_task)
        })
        .await
        .unwrap();

        let created = create_task.await.unwrap().unwrap();
        assert_eq!(created.hubuum_class_id, class_id);
        cleanup(&classes).await;
    }

    #[rstest]
    #[case::class_grant_only(true, false, StatusCode::FORBIDDEN)]
    #[case::destination_grant_only(false, true, StatusCode::FORBIDDEN)]
    #[case::both(true, true, StatusCode::CREATED)]
    #[actix_web::test]
    async fn shared_class_creation_requires_both_grants(
        #[future(awt)] test_context: TestContext,
        #[case] class_grant: bool,
        #[case] destination_grant: bool,
        #[case] expected: StatusCode,
    ) {
        use crate::models::{GroupID, Permissions, PermissionsList};
        use crate::traits::PermissionController;
        let context = test_context;
        let shared = context
            .object_fixture(
                "shared class",
                NewHubuumClass {
                    name: context.scoped_name("Host"),
                    collection_id: 0,
                    description: String::new(),
                    json_schema: None,
                    validate_schema: Some(false),
                },
                vec![],
            )
            .await
            .unwrap();
        let org = context.collection_fixture("object owner").await;
        let group = crate::tests::create_test_group(&context.pool).await;
        group
            .add_member_without_events(&context.pool, &context.normal_user)
            .await
            .unwrap();
        for (owner, granted) in [(&shared.collection, class_grant), (&org, destination_grant)] {
            if granted {
                owner
                    .collection
                    .grant_without_events(
                        &context.pool,
                        GroupID::new(group.id).unwrap(),
                        PermissionsList::new([Permissions::CreateObject]),
                    )
                    .await
                    .unwrap();
            }
        }
        let resp = post_request(
            &context.pool, &context.normal_token, &format!("{OBJECT_ENDPOINT}/{}/", shared.class.id),
            &serde_json::json!({"name":"server-a","data":{},"description":"","collection_id":org.collection_id()}),
        ).await;
        let resp = assert_response_status(resp, expected).await;
        if expected == StatusCode::CREATED {
            let created: HubuumObject = test::read_body_json(resp).await;
            assert_eq!(created.collection_id, org.collection_id());
        }
        shared.cleanup().await.unwrap();
        org.cleanup().await.unwrap();
        group.delete_without_events(&context.pool).await.unwrap();
    }

    #[rstest]
    #[case::list(false)]
    #[case::aggregate(true)]
    #[actix_web::test]
    async fn shared_class_lists_only_the_callers_objects(
        #[future(awt)] test_context: TestContext,
        #[case] aggregate: bool,
    ) {
        let context = test_context;
        let shared = context
            .object_fixture(
                "shared host",
                NewHubuumClass {
                    name: context.scoped_name("Host"),
                    collection_id: 0,
                    description: String::new(),
                    json_schema: None,
                    validate_schema: Some(false),
                },
                vec![],
            )
            .await
            .unwrap();
        let orgs = context.scope.collection_fixtures("host owners", 2).await;
        orgs[0]
            .owner_group
            .add_member_without_events(&context.pool, &context.normal_user)
            .await
            .unwrap();
        let url = format!("{OBJECT_ENDPOINT}/{}/", shared.class.id);
        for (idx, org) in orgs.iter().enumerate() {
            let resp = post_request(&context.pool, &context.admin_token, &url,
                &serde_json::json!({"name":format!("server-{idx}"),"collection_id":org.collection_id(),"data":{},"description":""})
            ).await;
            assert_response_status(resp, StatusCode::CREATED).await;
        }
        let path = if aggregate {
            format!("{url}object-aggregates?group_by=name")
        } else {
            url
        };
        let resp = get_request(&context.pool, &context.normal_token, &path).await;
        let rows: Vec<serde_json::Value> =
            test::read_body_json(assert_response_status(resp, StatusCode::OK).await).await;
        assert_eq!(rows.len(), 1);
        if aggregate {
            assert_eq!(rows[0]["object_count"], 1);
            assert_eq!(rows[0]["dimensions"][0]["value"], "server-0");
        } else {
            assert_eq!(rows[0]["collection_id"], orgs[0].collection_id());
        }
        shared.cleanup().await.unwrap();
        crate::tests::CollectionFixture::cleanup_all(&orgs)
            .await
            .unwrap();
    }

    #[rstest]
    #[actix_web::test]
    async fn create_object_in_class_rejects_body_class_mismatch(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "create_object_body_class_mismatch").await;
        let path_class = &classes[0];
        let body_class = &classes[1];

        let object = NewHubuumObject {
            collection_id: body_class.collection_id,
            hubuum_class_id: body_class.id,
            data: serde_json::json!({"test": "data"}),
            name: "test create object mismatch".to_string(),
            description: "test create object mismatch".to_string(),
        };

        let resp = post_request(
            &context.pool,
            &context.admin_token,
            &format!("{}/{}/", OBJECT_ENDPOINT, path_class.id),
            &object,
        )
        .await;
        let _ = assert_response_status(resp, StatusCode::BAD_REQUEST).await;

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn object_in_class_routes_require_matching_path_class(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "object_path_class_mismatch").await;
        let owning_class = &classes[0];
        let other_class = &classes[1];

        let object = NewHubuumObject {
            collection_id: owning_class.collection_id,
            hubuum_class_id: owning_class.id,
            data: serde_json::json!({"test": "data"}),
            name: "test object path class mismatch".to_string(),
            description: "test object path class mismatch".to_string(),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let wrong_path = object_in_class_endpoint(other_class.id, object.id);
        let resp = get_request(&context.pool, &context.admin_token, &wrong_path).await;
        let _ = assert_response_status(resp, StatusCode::NOT_FOUND).await;

        let updated_object = UpdateHubuumObject {
            collection_id: None,
            hubuum_class_id: None,
            data: None,
            name: Some("should not update".to_string()),
            description: None,
        };
        let resp = patch_request(
            &context.pool,
            &context.admin_token,
            &wrong_path,
            &updated_object,
        )
        .await;
        let _ = assert_response_status(resp, StatusCode::NOT_FOUND).await;

        let resp = delete_request(&context.pool, &context.admin_token, &wrong_path).await;
        let _ = assert_response_status(resp, StatusCode::NOT_FOUND).await;

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &object_in_class_endpoint(owning_class.id, object.id),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let object_after_requests: HubuumObject = test::read_body_json(resp).await;
        assert_eq!(object_after_requests.name, object.name);

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn patch_object_in_class_rejects_class_or_collection_move(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "patch_object_move_rejected").await;
        let owning_class = &classes[0];
        let other_class = &classes[1];

        let object = NewHubuumObject {
            collection_id: owning_class.collection_id,
            hubuum_class_id: owning_class.id,
            data: serde_json::json!({"test": "data"}),
            name: "test object move rejected".to_string(),
            description: "test object move rejected".to_string(),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let updated_object = UpdateHubuumObject {
            collection_id: None,
            hubuum_class_id: Some(other_class.id),
            data: None,
            name: None,
            description: None,
        };
        let resp = patch_request(
            &context.pool,
            &context.admin_token,
            &object_in_class_endpoint(owning_class.id, object.id),
            &updated_object,
        )
        .await;
        let _ = assert_response_status(resp, StatusCode::BAD_REQUEST).await;

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn patch_object_in_class_validates_schema(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let collection = context
            .collection_fixture("patch_object_schema_validation")
            .await;
        let class = NewHubuumClass {
            collection_id: collection.collection.id,
            name: "patch object schema validation".to_string(),
            description: "patch object schema validation".to_string(),
            json_schema: Some(get_schema(SchemaType::Geo).clone()),
            validate_schema: Some(true),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let object = NewHubuumObject {
            collection_id: collection.collection.id,
            hubuum_class_id: class.id,
            data: serde_json::json!({"latitude": 59.9, "longitude": 10.7}),
            name: "valid geo object".to_string(),
            description: "valid geo object".to_string(),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let updated_object = UpdateHubuumObject {
            collection_id: None,
            hubuum_class_id: None,
            data: Some(serde_json::json!({"latitude": "north", "longitude": 10.7})),
            name: None,
            description: None,
        };
        let resp = patch_request(
            &context.pool,
            &context.admin_token,
            &object_in_class_endpoint(class.id, object.id),
            &updated_object,
        )
        .await;
        let _ = assert_response_status(resp, StatusCode::NOT_ACCEPTABLE).await;

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &object_in_class_endpoint(class.id, object.id),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let object_after_patch: HubuumObject = test::read_body_json(resp).await;
        assert_eq!(object_after_patch.data, object.data);

        collection.cleanup().await.unwrap();
    }

    #[rstest]
    #[actix_rt::test]
    async fn get_objects_in_class(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let classes = create_test_classes(&context, "get_objects_in_class").await;

        let class = &classes[0];

        let mut objects = vec![];

        for i in 0..5 {
            let object = NewHubuumObject {
                collection_id: class.collection_id,
                hubuum_class_id: classes[0].id,
                data: serde_json::json!({"test": format!("data_{i}")}),
                name: format!("test get objects {i}"),
                description: format!("test object description {i}"),
            };
            objects.push(object.save_without_events(&context.pool).await.unwrap());
        }

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &objects_in_class_endpoint(class.id),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let objects_from_api: Vec<HubuumObject> = test::read_body_json(resp).await;

        assert_eq!(objects_from_api.len(), objects.len());
        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_rt::test]
    async fn admin_can_list_objects_without_direct_owner_group_membership(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let hidden_fixture = create_object_fixture(
            &context.pool,
            context
                .scope
                .collection_fixture("admin_lists_hidden_objects")
                .await,
            NewHubuumClass {
                collection_id: 0,
                name: "hidden object class".to_string(),
                description: "hidden object class".to_string(),
                json_schema: None,
                validate_schema: Some(false),
            },
            vec![
                NewHubuumObject {
                    collection_id: 0,
                    hubuum_class_id: 0,
                    data: serde_json::json!({"name": "hidden-object-1"}),
                    name: "hidden object 1".to_string(),
                    description: "hidden object 1".to_string(),
                },
                NewHubuumObject {
                    collection_id: 0,
                    hubuum_class_id: 0,
                    data: serde_json::json!({"name": "hidden-object-2"}),
                    name: "hidden object 2".to_string(),
                    description: "hidden object 2".to_string(),
                },
            ],
        )
        .await
        .unwrap();

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!(
                "{OBJECT_ENDPOINT}/{}/?collections={}&sort=id",
                hidden_fixture.class.id, hidden_fixture.collection.collection.id
            ),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let objects_from_api: Vec<HubuumObject> = test::read_body_json(resp).await;

        assert_eq!(
            objects_from_api
                .iter()
                .map(|object| object.id)
                .collect::<Vec<_>>(),
            hidden_fixture
                .iter()
                .map(|object| object.id)
                .collect::<Vec<_>>()
        );

        hidden_fixture.cleanup().await.unwrap();
    }

    // Covers docs/querying.md "JSON filtering" object `json_data` examples.
    #[rstest]
    #[case::filter_status_equals(
        "json_data__equals=status=active",
        vec!["json_filter_object_0", "json_filter_object_2"]
    )]
    #[case::filter_hostname_contains(
        "json_data__contains=hostname=srv",
        vec!["json_filter_object_0", "json_filter_object_1"]
    )]
    #[case::filter_missing_path("json_data__equals=missing=value", vec![])]
    #[actix_web::test]
    async fn docs_api_objects_filter_json_data_examples(
        #[case] query_string: &str,
        #[case] expected_names: Vec<&str>,
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;

        let collection_name = format!(
            "test_api_objects_filter_json_data_examples_{}",
            query_string
                .chars()
                .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
                .collect::<String>()
        );
        let collection = context.collection_fixture(&collection_name).await;
        let class = NewHubuumClass {
            collection_id: collection.collection.id,
            name: format!("json filter class {collection_name}"),
            description: format!("json filter class {collection_name}"),
            json_schema: None,
            validate_schema: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let test_objects = [
            (
                "json_filter_object_0",
                serde_json::json!({
                    "hostname": "srv-01",
                    "status": "active",
                    "ip": "10.0.0.10"
                }),
            ),
            (
                "json_filter_object_1",
                serde_json::json!({
                    "hostname": "srv-02",
                    "status": "inactive",
                    "ip": "10.0.0.11"
                }),
            ),
            (
                "json_filter_object_2",
                serde_json::json!({
                    "hostname": "db-01",
                    "status": "active",
                    "ip": "10.0.0.12"
                }),
            ),
        ];

        for (name, data) in test_objects {
            NewHubuumObject {
                collection_id: collection.collection.id,
                hubuum_class_id: class.id,
                data,
                name: name.to_string(),
                description: name.to_string(),
            }
            .save_without_events(&context.pool)
            .await
            .unwrap();
        }

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!(
                "{OBJECT_ENDPOINT}/{}/?collections={}&{}&sort=id",
                class.id, collection.collection.id, query_string
            ),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let objects: Vec<HubuumObject> = test::read_body_json(resp).await;

        let object_names: Vec<&str> = objects.iter().map(|object| object.name.as_str()).collect();
        assert_eq!(object_names, expected_names);

        collection.cleanup().await.unwrap();
    }

    // Covers docs/querying.md typed JSON examples and ensures malformed stored values do not fail the request.
    #[rstest]
    #[case::json_numeric_equals(
        "json_data__equals=metrics,cpu_count=8",
        vec!["typed_filter_object_1"]
    )]
    #[case::json_numeric_between(
        "json_data__between=metrics,cpu_count=4,16",
        vec!["typed_filter_object_1", "typed_filter_object_2"]
    )]
    #[case::json_boolean_equals(
        "json_data__equals=flags,enabled=true",
        vec!["typed_filter_object_0", "typed_filter_object_2"]
    )]
    #[case::json_date_gt(
        "json_data__gt=maintenance,window_start=2026-03-01",
        vec!["typed_filter_object_1", "typed_filter_object_2"]
    )]
    #[case::json_date_between(
        "json_data__between=maintenance,window_start=2026-03-01,2026-03-31",
        vec!["typed_filter_object_0", "typed_filter_object_1"]
    )]
    #[case::json_date_not_between(
        "json_data__not_between=maintenance,window_start=2026-03-01,2026-03-31",
        vec!["typed_filter_object_2"]
    )]
    #[actix_web::test]
    async fn docs_api_objects_filter_json_data_typed_examples(
        #[case] query_string: &str,
        #[case] expected_names: Vec<&str>,
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let unique = format!(
            "docs_api_objects_filter_json_data_typed_examples_{}",
            query_string
                .chars()
                .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
                .collect::<String>()
        );
        assert_json_typed_filter_query(&context, &unique, query_string, expected_names).await;
    }

    #[rstest]
    #[case::within_network(
        "json_data__within_network=network,address=10.0.0.0/24",
        vec![
            "network_filter_object_0",
            "network_filter_object_1",
            "network_filter_object_2"
        ]
    )]
    #[case::contains_network(
        "json_data__contains_network=network,address=10.0.0.0/25",
        vec!["network_filter_object_1", "network_filter_object_2"]
    )]
    #[case::contains_ip(
        "json_data__contains_ip=network,address=10.0.0.10",
        vec!["network_filter_object_1", "network_filter_object_2"]
    )]
    #[case::overlaps_network(
        "json_data__overlaps_network=network,address=10.0.0.64/26",
        vec!["network_filter_object_1", "network_filter_object_2"]
    )]
    #[case::inet_equals(
        "json_data__inet_equals=network,address=10.0.0.10/32",
        vec!["network_filter_object_0"]
    )]
    #[case::not_within_network(
        "json_data__not_within_network=network,address=10.0.0.0/24",
        vec!["network_filter_object_4", "network_filter_object_5"]
    )]
    #[actix_web::test]
    async fn test_api_objects_filter_json_data_ip_operators(
        #[case] query_string: &str,
        #[case] expected_names: Vec<&str>,
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let unique = format!(
            "test_api_objects_filter_json_data_ip_operators_{}",
            query_string
                .chars()
                .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
                .collect::<String>()
        );
        assert_json_ip_filter_query(&context, &unique, query_string, expected_names).await;
    }

    // Covers docs/querying.md "JSON filtering" network-aware JSON/IP operator examples.
    #[rstest]
    #[case::docs_within_network(
        "json_data__within_network=network,address=10.0.0.0/24",
        vec![
            "network_filter_object_0",
            "network_filter_object_1",
            "network_filter_object_2"
        ]
    )]
    #[case::docs_contains_network(
        "json_data__contains_network=network,address=10.0.0.0/25",
        vec!["network_filter_object_1", "network_filter_object_2"]
    )]
    #[case::docs_contains_ip(
        "json_data__contains_ip=network,address=10.0.0.10",
        vec!["network_filter_object_1", "network_filter_object_2"]
    )]
    #[case::docs_overlaps_network(
        "json_data__overlaps_network=network,address=10.0.0.64/26",
        vec!["network_filter_object_1", "network_filter_object_2"]
    )]
    #[case::docs_inet_equals(
        "json_data__inet_equals=network,address=10.0.0.10",
        vec!["network_filter_object_0"]
    )]
    #[actix_web::test]
    async fn docs_api_objects_filter_json_data_ip_examples(
        #[case] query_string: &str,
        #[case] expected_names: Vec<&str>,
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let unique = format!(
            "docs_api_objects_filter_json_data_ip_examples_{}",
            query_string
                .chars()
                .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
                .collect::<String>()
        );
        assert_json_ip_filter_query(&context, &unique, query_string, expected_names).await;
    }

    #[rstest]
    #[case("json_data__within_network=network,address=not-an-ip")]
    #[case("json_data__contains_ip=network,address=10.0.0.0/24")]
    #[actix_web::test]
    async fn test_api_objects_filter_json_data_ip_operators_reject_invalid_rhs(
        #[case] query_string: &str,
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let unique = format!(
            "test_api_objects_filter_json_data_ip_operators_reject_invalid_rhs_{}",
            query_string
                .chars()
                .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
                .collect::<String>()
        );
        let collection = context.collection_fixture(&unique).await;
        let class = NewHubuumClass {
            collection_id: collection.collection.id,
            name: format!("json ip invalid filter class {unique}"),
            description: format!("json ip invalid filter class {unique}"),
            json_schema: None,
            validate_schema: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        NewHubuumObject {
            collection_id: collection.collection.id,
            hubuum_class_id: class.id,
            data: serde_json::json!({
                "network": { "address": "10.0.0.10" }
            }),
            name: "network_filter_invalid_rhs".to_string(),
            description: "network_filter_invalid_rhs".to_string(),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!(
                "{OBJECT_ENDPOINT}/{}/?collections={}&{}",
                class.id, collection.collection.id, query_string
            ),
        )
        .await;
        let _ = assert_response_status(resp, StatusCode::BAD_REQUEST).await;

        collection.cleanup().await.unwrap();
    }

    #[rstest]
    #[actix_web::test]
    async fn test_api_objects_filter_json_data_ip_operators_large_dataset_and_expression_index(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let collection = context
            .collection_fixture(
                "test_api_objects_filter_json_data_ip_operators_large_dataset_and_expression_index",
            )
            .await;
        let class = NewHubuumClass {
            collection_id: collection.collection.id,
            name: "json ip large dataset class".to_string(),
            description: "json ip large dataset class".to_string(),
            json_schema: None,
            validate_schema: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let mut expected_names = Vec::new();
        for subnet in 0..4 {
            for host in 1..=150 {
                let name = format!("large_network_object_{subnet}_{host}");
                if subnet == 1 {
                    expected_names.push(name.clone());
                }
            }
        }

        // This fixture deliberately needs enough rows for PostgreSQL to prefer
        // the expression index. Insert them in one database operation so the
        // full parallel suite does not perform 600 separate pool acquisitions
        // against the shared test database.
        with_connection(&context.pool, async |conn| {
            diesel::sql_query(
                "INSERT INTO hubuumobject \
                 (name, collection_id, hubuum_class_id, data, description) \
                 SELECT \
                   format('large_network_object_%s_%s', subnet, host), \
                   $1, \
                   $2, \
                   jsonb_build_object( \
                     'network', \
                     jsonb_build_object( \
                       'address', \
                       format('10.42.%s.%s', subnet, host) \
                     ) \
                   ), \
                   format('large_network_object_%s_%s', subnet, host) \
                 FROM generate_series(0, 3) AS subnet \
                 CROSS JOIN generate_series(1, 150) AS host",
            )
            .bind::<Integer, _>(collection.collection.id)
            .bind::<Integer, _>(class.id)
            .execute(conn)
            .await
        })
        .await
        .unwrap();

        for suffix in ["invalid", "missing", "ipv6"] {
            let (name, data) = match suffix {
                "invalid" => (
                    "large_network_invalid".to_string(),
                    serde_json::json!({ "network": { "address": "not-an-ip" } }),
                ),
                "missing" => (
                    "large_network_missing".to_string(),
                    serde_json::json!({ "hostname": "no-network" }),
                ),
                _ => (
                    "large_network_ipv6".to_string(),
                    serde_json::json!({ "network": { "address": "2001:db8::10" } }),
                ),
            };

            NewHubuumObject {
                collection_id: collection.collection.id,
                hubuum_class_id: class.id,
                data,
                name: name.clone(),
                description: name,
            }
            .save_without_events(&context.pool)
            .await
            .unwrap();
        }

        let migration_pool = integration_test_migration_pool(1);
        let owner_role = database_role_tests_enabled().then(|| {
            integration_test_database_roles()
                .owner()
                .as_str()
                .to_owned()
        });
        let plan_rows = with_connection(&migration_pool, async |conn| {
            conn.transaction::<_, diesel::result::Error, _>(async |conn| {
                if let Some(owner_role) = owner_role.as_deref() {
                    diesel::sql_query("SELECT set_config('role', $1, true)")
                        .bind::<Text, _>(owner_role)
                        .execute(conn)
                        .await?;
                }
                let create_index_sql = format!(
                    "CREATE INDEX IF NOT EXISTS idx_test_json_ip_expression \
                 ON hubuumobject USING GIST ((try_inet(data #>> '{{network,address}}')) inet_ops) \
                 WHERE hubuum_class_id = {} \
                 AND collection_id = {} \
                 AND try_inet(data #>> '{{network,address}}') IS NOT NULL",
                    class.id, collection.collection.id
                );
                diesel::sql_query(create_index_sql).execute(conn).await?;
                diesel::sql_query("ANALYZE hubuumobject")
                    .execute(conn)
                    .await?;
                diesel::sql_query("SET LOCAL enable_seqscan = off")
                    .execute(conn)
                    .await?;

                let explain_sql = format!(
                    "EXPLAIN SELECT id FROM hubuumobject \
                 WHERE hubuum_class_id = {} \
                 AND collection_id = {} \
                 AND try_inet(data #>> '{{network,address}}') IS NOT NULL \
                 AND try_inet(data #>> '{{network,address}}') <<= '10.42.1.0/24'::inet",
                    class.id, collection.collection.id
                );
                let plan_rows = diesel::sql_query(explain_sql)
                    .load::<ExplainRow>(conn)
                    .await?;
                Ok(plan_rows)
            })
            .await
        })
        .await
        .unwrap();
        let plan_text = plan_rows
            .iter()
            .map(|row| row.query_plan.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !plan_text.contains("Seq Scan on hubuumobject"),
            "Expected EXPLAIN plan to avoid a sequential scan after creating the test inet expression index, got:\n{plan_text}",
        );

        let mut cursor = None;
        let mut fetched_names = Vec::new();
        loop {
            let cursor_param = cursor
                .as_ref()
                .map(|value: &String| format!("&cursor={value}"))
                .unwrap_or_default();
            let resp = get_request(
                &context.pool,
                &context.admin_token,
                &format!(
                    "{OBJECT_ENDPOINT}/{}/?collections={}&json_data__within_network=network,address=10.42.1.0/24&sort=id&limit=100{}",
                    class.id, collection.collection.id, cursor_param
                ),
            )
            .await;
            let resp = assert_response_status(resp, StatusCode::OK).await;
            let next_cursor = header_value(&resp, NEXT_CURSOR_HEADER);
            let objects: Vec<HubuumObject> = test::read_body_json(resp).await;
            fetched_names.extend(objects.into_iter().map(|object| object.name));

            if let Some(next_cursor) = next_cursor {
                cursor = Some(next_cursor);
            } else {
                break;
            }
        }

        assert_eq!(fetched_names.len(), expected_names.len());
        assert_eq!(fetched_names, expected_names);

        collection.cleanup().await.unwrap();
    }

    #[rstest]
    #[case::ok_40_74(r#"{"latitude": 40.7128, "longitude": -74.0060}"#, true)]
    #[case::failed_91_74(r#"{"latitude": 91, "longitude": 200}"#, false)]
    #[case::failed_neg91_74(r#"{"latitude": -91, "longitude": 200}"#, false)]
    #[case::failed_40_181(r#"{"latitude": 40.7128, "longitude": 181}"#, false)]
    #[case::failed_40_neg181(r#"{"latitude": 40.7128, "longitude": -181}"#, false)]
    #[case::failed_100_200(r#"{"latitude": 100, "longitude": 200}"#, false)]
    #[case::failed_lat_missing(r#"{"longitude": 0}"#, false)]
    #[case::failed_long_missing(r#"{"latitude": 0}"#, false)]
    #[case::ok_extra_fields(
        r#"{"latitude": 40.7128, "longitude": -74.0060, "extra_field": "value"}"#,
        true
    )]
    #[actix_web::test]
    async fn create_objects_in_class_failing_validation(
        #[case] json_data: &str,
        #[case] expected: bool,
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;

        let unique_name = format!("{json_data}_create_objects_in_class_failing_validation");

        let collection = context.collection_fixture(&unique_name).await;

        let schema = get_schema(SchemaType::Geo);
        let class = NewHubuumClass {
            name: unique_name.clone(),
            collection_id: collection.collection.id,
            description: "Test class".to_string(),
            json_schema: Some(schema.clone()),
            validate_schema: Some(true),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let object = NewHubuumObject {
            name: unique_name.clone(),
            collection_id: collection.collection.id,
            hubuum_class_id: class.id,
            data: serde_json::from_str(json_data).unwrap(),
            description: "Test object".to_string(),
        };

        let resp = post_request(
            &context.pool,
            &context.admin_token,
            &format!("{}/{}/", OBJECT_ENDPOINT, class.id),
            &object,
        )
        .await;

        let resp = assert_response_status(
            resp,
            if expected {
                StatusCode::CREATED
            } else {
                StatusCode::NOT_ACCEPTABLE
            },
        )
        .await;

        if expected {
            let object_from_api: HubuumObject = test::read_body_json(resp).await;
            assert_eq!(object_from_api.name, object.name);
            assert_eq!(object_from_api.description, object.description);
            assert_eq!(object_from_api.data, object.data);
            assert_eq!(object_from_api.collection_id, object.collection_id);
            assert_eq!(object_from_api.hubuum_class_id, object.hubuum_class_id);
            object_from_api
                .delete_without_events(&context.pool)
                .await
                .unwrap();
        } else {
            let error_message: serde_json::Value = test::read_body_json(resp).await;
            let error_text = error_message["error"].as_str().unwrap().to_lowercase();
            assert!(
                error_text.contains("validation error"),
                "Expected 'validation error', got: {error_text}"
            );
        }

        collection.cleanup().await.unwrap();
    }

    #[rstest]
    #[case::sorted_id_default("id", &[0, 1, 2])]
    #[case::sorted_id_explicit_asc("id.asc", &[0, 1, 2])]
    #[case::sorted_id_descending("id.desc", &[3, 2, 1])]
    #[case::sorted_name_asc("name.asc", &[0, 1, 2])]
    #[case::sorted_name_desc("name.desc", &[3, 2, 1])]
    #[case::sorted_created_at_asc("created_at.asc", &[0, 1, 2])]
    #[case::sorted_created_at_desc("created_at.desc", &[3, 2, 1])]
    #[case::sorted_collection_and_id_asc("collection_id.asc,id.asc", &[0, 1, 2])]
    #[actix_web::test]
    async fn test_api_objects_sorted(
        #[case] sort_order: &str,
        #[case] expected_id_order: &[usize],
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let created_objects = create_test_objects(
            &context,
            &format!("api_objects_sorted_{sort_order}_{expected_id_order:?}"),
            4,
        )
        .await;
        let collection_id = created_objects.collection_id();

        let sort_order = if sort_order.is_empty() {
            ""
        } else {
            &format!("&sort={sort_order}")
        };

        let class_id = created_objects.class_id();
        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!("{OBJECT_ENDPOINT}/{class_id}/?collections={collection_id}{sort_order}"),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let objects: Vec<HubuumObject> = test::read_body_json(resp).await;
        assert_eq!(objects.len(), created_objects.len());
        assert_eq!(objects[0].id, created_objects[expected_id_order[0]].id);
        assert_eq!(objects[1].id, created_objects[expected_id_order[1]].id);
        assert_eq!(objects[2].id, created_objects[expected_id_order[2]].id);
        created_objects.cleanup().await.unwrap();
    }

    #[rstest]
    #[case::limit_2(2)]
    #[case::limit_5(5)]
    #[case::limit_7(6)]
    #[actix_web::test]
    async fn test_api_objects_limit(
        #[case] limit: usize,
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let created_objects =
            create_test_objects(&context, &format!("api_objects_limit_{limit}"), 6).await;
        let collection_id = created_objects.collection_id();
        let class_id = created_objects.class_id();

        // Limit to 2 results
        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!(
                "{OBJECT_ENDPOINT}/{class_id}/?collections={collection_id}&limit={limit}&sort=id"
            ),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let objects: Vec<HubuumObject> = test::read_body_json(resp).await;
        assert_eq!(objects.len(), limit);
        created_objects.cleanup().await.unwrap();
    }

    #[rstest]
    #[actix_web::test]
    async fn test_api_objects_cursor_pagination(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let created_objects = create_test_objects(&context, "api_objects_cursor", 6).await;
        let collection_id = created_objects.collection_id();
        let class_id = created_objects.class_id();

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!("{OBJECT_ENDPOINT}/{class_id}/?collections={collection_id}&limit=2&sort=id"),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let next_cursor = header_value(&resp, NEXT_CURSOR_HEADER);
        let objects: Vec<HubuumObject> = test::read_body_json(resp).await;

        assert_eq!(objects.len(), 2);
        assert_eq!(objects[0].id, created_objects[0].id);
        assert_eq!(objects[1].id, created_objects[1].id);
        assert!(next_cursor.is_some());

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!(
                "{OBJECT_ENDPOINT}/{class_id}/?collections={collection_id}&limit=2&sort=id&cursor={}",
                next_cursor.unwrap()
            ),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let objects: Vec<HubuumObject> = test::read_body_json(resp).await;

        assert_eq!(objects.len(), 2);
        assert_eq!(objects[0].id, created_objects[2].id);
        assert_eq!(objects[1].id, created_objects[3].id);
        created_objects.cleanup().await.unwrap();
    }

    async fn create_json_structure_filter_fixture(
        context: &TestContext,
        prefix: &str,
    ) -> (crate::tests::CollectionFixture, crate::models::HubuumClass) {
        let collection = context.collection_fixture(prefix).await;
        let class = NewHubuumClass {
            collection_id: collection.collection.id,
            name: format!("json struct filter class {prefix}"),
            description: format!("json struct filter class {prefix}"),
            json_schema: None,
            validate_schema: Some(false),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let test_objects = [
            (
                "struct_obj_0",
                serde_json::json!({
                    "status": "active",
                    "tags": ["web", "api"],
                    "ports": [80, 443],
                    "config": { "hostname": "srv-01", "port": 8080 },
                    "optional_field": "present"
                }),
            ),
            (
                "struct_obj_1",
                serde_json::json!({
                    "status": "standby",
                    "tags": ["web", "frontend"],
                    "ports": [8080],
                    "config": { "hostname": "srv-02" },
                    "optional_field": null
                }),
            ),
            (
                "struct_obj_2",
                serde_json::json!({
                    "status": "maintenance",
                    "tags": ["api", "backend", "internal"],
                    "ports": [443, 8443, 9090],
                    "config": { "port": 9090 }
                }),
            ),
            (
                "struct_obj_3",
                serde_json::json!({
                    "status": "active",
                    "tags": ["web", "api", "frontend"],
                    "ports": [80, 8080, 443],
                    "config": {}
                }),
            ),
        ];

        for (name, data) in test_objects {
            NewHubuumObject {
                collection_id: collection.collection.id,
                hubuum_class_id: class.id,
                data,
                name: name.to_string(),
                description: name.to_string(),
            }
            .save_without_events(&context.pool)
            .await
            .unwrap();
        }

        (collection, class)
    }

    async fn assert_json_structure_filter_query(
        context: &TestContext,
        prefix: &str,
        query_string: &str,
        expected_names: Vec<&str>,
    ) {
        let (collection, class) = create_json_structure_filter_fixture(context, prefix).await;

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!(
                "{OBJECT_ENDPOINT}/{}/?collections={}&{}&sort=id",
                class.id, collection.collection.id, query_string
            ),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let objects: Vec<HubuumObject> = test::read_body_json(resp).await;

        let object_names: Vec<&str> = objects.iter().map(|object| object.name.as_str()).collect();
        assert_eq!(object_names, expected_names);

        collection.cleanup().await.unwrap();
    }

    #[rstest]
    // in (scalar): status is one of "active", "standby"
    #[case::in_scalar(
        "json_data__in=status=active,standby",
        vec!["struct_obj_0", "struct_obj_1", "struct_obj_3"]
    )]
    // in (array): tags array contains "frontend"
    #[case::in_array(
        "json_data__in=tags=frontend",
        vec!["struct_obj_1", "struct_obj_3"]
    )]
    // not_in (scalar)
    #[case::not_in_scalar(
        "json_data__not_in=status=active,standby",
        vec!["struct_obj_2"]
    )]
    // not_in (array): tags array does NOT contain "frontend"
    #[case::not_in_array(
        "json_data__not_in=tags=frontend",
        vec!["struct_obj_0", "struct_obj_2"]
    )]
    // all: tags array contains both "web" AND "api"
    #[case::all_tags(
        "json_data__all=tags=web,api",
        vec!["struct_obj_0", "struct_obj_3"]
    )]
    // not_all: tags does NOT contain both
    #[case::not_all_tags(
        "json_data__not_all=tags=web,api",
        vec!["struct_obj_1", "struct_obj_2"]
    )]
    // array_length: tags has exactly 2 elements
    #[case::array_length_2(
        "json_data__array_length=tags=2",
        vec!["struct_obj_0", "struct_obj_1"]
    )]
    // array_length: tags has exactly 3 elements
    #[case::array_length_3(
        "json_data__array_length=tags=3",
        vec!["struct_obj_2", "struct_obj_3"]
    )]
    // in on numeric array: ports array contains 443
    #[case::in_numeric_array(
        "json_data__in=ports=443",
        vec!["struct_obj_0", "struct_obj_2", "struct_obj_3"]
    )]
    // all on numeric array: ports array contains both 80 and 443
    #[case::all_numeric_array(
        "json_data__all=ports=80,443",
        vec!["struct_obj_0", "struct_obj_3"]
    )]
    // not_array_length: tags does NOT have exactly 2 elements
    #[case::not_array_length(
        "json_data__not_array_length=tags=2",
        vec!["struct_obj_2", "struct_obj_3"]
    )]
    // has_key: config object has "hostname" key
    #[case::has_key(
        "json_data__has_key=config=hostname",
        vec!["struct_obj_0", "struct_obj_1"]
    )]
    // not_has_key: config does NOT have "hostname"
    #[case::not_has_key(
        "json_data__not_has_key=config=hostname",
        vec!["struct_obj_2", "struct_obj_3"]
    )]
    // is_null: optional_field is null or missing
    #[case::is_null(
        "json_data__is_null=optional_field",
        vec!["struct_obj_1", "struct_obj_2", "struct_obj_3"]
    )]
    // not_is_null: optional_field is present and not null
    #[case::not_is_null(
        "json_data__not_is_null=optional_field",
        vec!["struct_obj_0"]
    )]
    #[actix_web::test]
    async fn test_api_objects_filter_json_data_structure_operators(
        #[case] query: &str,
        #[case] expected_names: Vec<&str>,
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let prefix = format!(
            "json_struct_{}",
            query
                .chars()
                .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
                .collect::<String>()
        );
        assert_json_structure_filter_query(&context, &prefix, query, expected_names).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_api_object_history_list_and_as_of(#[future(awt)] test_context: TestContext) {
        use crate::traits::CanUpdate;

        let context = test_context;
        let collection_fixture = context.collection_fixture("object_history_api").await;
        let event_context = hubuum_events_core::EventContext::system();

        // Create a class and an object.
        let class = NewHubuumClass {
            name: "object_history_class".to_string(),
            description: "class for object history test".to_string(),
            collection_id: collection_fixture.collection.id,
            json_schema: None,
            validate_schema: Some(false),
        }
        .save(&context.pool, &event_context)
        .await
        .unwrap();

        let created = NewHubuumObject {
            name: "object_history_api".to_string(),
            description: "v1".to_string(),
            collection_id: collection_fixture.collection.id,
            hubuum_class_id: class.id,
            data: serde_json::json!({"test": "v1"}),
        }
        .save(&context.pool, &event_context)
        .await
        .unwrap();

        // Update to create a second version.
        UpdateHubuumObject {
            name: None,
            collection_id: None,
            hubuum_class_id: None,
            data: None,
            description: Some("v2".to_string()),
        }
        .update(
            &context.pool,
            HubuumObjectID::new(created.id).unwrap(),
            &event_context,
        )
        .await
        .unwrap();

        // List history newest-first.
        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!("{}/{}/{}/history", OBJECT_ENDPOINT, class.id, created.id),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let body: Vec<serde_json::Value> = test::read_body_json(resp).await;
        assert_eq!(body.len(), 2, "expected two versions");
        assert_eq!(body[0]["op"], "U");
        assert_eq!(body[0]["description"], "v2");
        assert_eq!(body[1]["op"], "I");
        assert!(
            body[0].get("actor_username").is_some(),
            "actor_username key present"
        );

        // as-of just after the insert (before the update) -> v1.
        let v1_from = body[1]["valid_from"].as_str().unwrap().to_string();
        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!(
                "{}/{}/{}/history/as-of?at={}",
                OBJECT_ENDPOINT, class.id, created.id, v1_from
            ),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let snap: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(snap["description"], "v1");

        collection_fixture.cleanup().await.unwrap();
    }

    #[rstest]
    #[actix_web::test]
    async fn test_api_object_history_404_for_missing(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let collection_fixture = context.collection_fixture("object_history_404").await;
        let event_context = hubuum_events_core::EventContext::system();

        let class = NewHubuumClass {
            name: "object_history_404_class".to_string(),
            description: "class for 404 test".to_string(),
            collection_id: collection_fixture.collection.id,
            json_schema: None,
            validate_schema: Some(false),
        }
        .save(&context.pool, &event_context)
        .await
        .unwrap();

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!("{}/{}/2147483647/history", OBJECT_ENDPOINT, class.id),
        )
        .await;
        assert_response_status(resp, StatusCode::NOT_FOUND).await;

        collection_fixture.cleanup().await.unwrap();
    }
}
