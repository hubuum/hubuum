#[cfg(test)]
mod tests {
    use actix_rt::time::sleep;
    use actix_web::{http::StatusCode, test};
    use chrono::NaiveDateTime;
    use diesel::{ExpressionMethods, QueryDsl};
    use diesel_async::RunQueryDsl;
    use futures::join;
    use hubuum_domain::RelationLabel;
    use hubuum_domain::TemplateAlias;
    use hubuum_storage_postgres::PostgresRevision;
    use rstest::rstest;
    use std::time::Duration;

    use crate::models::{
        CURRENT_IMPORT_VERSION, ClassKey, CollectionKey, ComputedResultType, GroupID, GroupKey,
        HubuumClass, IdentityScopeKey, ImportAtomicity, ImportClassInput, ImportClassRelationInput,
        ImportCollectionInput, ImportCollectionPermissionInput, ImportCollisionPolicy,
        ImportComputedFieldInput, ImportComputedFieldVisibility, ImportEventSubscriptionInput,
        ImportGraph, ImportGroupInput, ImportGroupMembershipInput, ImportIdentityScopeInput,
        ImportMode, ImportObjectInput, ImportObjectRelationInput, ImportPermissionPolicy,
        ImportPrincipalInput, ImportPrincipalSubtype, ImportRequest, ImportTaskResultResponse,
        ImportWriteCondition, NewHubuumClass, ObjectRelationLimit, Permissions, ResourceRevision,
        RestoreTimestamps, TaskEventResponse, TaskKind, TaskResponse, TaskStatus,
    };
    use crate::pagination::{NEXT_CURSOR_HEADER, TOTAL_COUNT_HEADER};
    use crate::schema::collections::dsl::{
        collections, description as collection_description, id as collection_id_field,
    };
    use crate::schema::hubuumclass::dsl::{
        collection_id as class_collection_id, hubuumclass, id as class_id, name as class_name,
    };
    use crate::schema::hubuumclass_relation::dsl as class_relation;
    use crate::schema::hubuumclass_relation::dsl::{
        from_hubuum_class_id, hubuumclass_relation, to_hubuum_class_id,
    };
    use crate::schema::hubuumobject::dsl as object;
    use crate::schema::hubuumobject_relation::dsl as object_relation;
    use crate::schema::tasks::dsl::{
        id as task_id_field, request_payload, request_redacted_at, tasks,
    };
    use crate::tests::api_operations::{
        credential_post_request_with_headers as post_request_with_headers, get_request,
    };
    use crate::tests::asserts::{assert_response_status, header_value};
    use crate::tests::{
        TestContext, create_test_group, create_test_service_account, ensure_admin_group,
        scoped_token, service_account_token, test_context,
    };
    use crate::traits::PermissionController;
    use hubuum_storage_postgres::{PostgresPool, with_connection};

    const IMPORTS_ENDPOINT: &str = "/api/v1/imports";
    type TimestampPair = (NaiveDateTime, NaiveDateTime);

    #[rstest]
    #[case::submit(false)]
    #[case::credential_approval(true)]
    #[actix_web::test]
    async fn import_preparation_rejects_oversize_before_creating_work(
        #[case] credential_approval: bool,
        #[future(awt)] test_context: TestContext,
    ) {
        use crate::tests::api_operations::post_request;
        use serde_json::{Value, json};

        let import = json!({
            "version": CURRENT_IMPORT_VERSION,
            "graph": {"group_memberships": [{
                "principal_ref": "principal", "group_ref": "group",
                "sources": vec![json!({"source": "sync", "source_scope_ref": "scope", "source_key": "member"}); 10_000]
            }]}
        });
        let (path, body) = if credential_approval {
            (
                "/api/v1/iam/credential-approvals",
                json!({
                    "password": "testadminpassword",
                    "operation": {"kind": "import_credentials", "import": import}
                }),
            )
        } else {
            (IMPORTS_ENDPOINT, import)
        };
        let response =
            post_request(&test_context.pool, &test_context.admin_token, path, body).await;
        let response = assert_response_status(response, StatusCode::PAYLOAD_TOO_LARGE).await;
        assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
        assert!(!response.headers().contains_key("retry-after"));
        let error: Value = test::read_body_json(response).await;
        assert_eq!(error["reason"], "api_capacity_candidates");
        assert_eq!(error["retryable"], false);
    }

    struct CoreTimestampImportNames {
        collection: String,
        classes: [String; 2],
        objects: [String; 2],
    }

    impl CoreTimestampImportNames {
        fn new(context: &TestContext) -> Self {
            Self {
                collection: context.scoped_name("timestamp_collection"),
                classes: [
                    context.scoped_name("timestamp_class_one"),
                    context.scoped_name("timestamp_class_two"),
                ],
                objects: [
                    context.scoped_name("timestamp_object_one"),
                    context.scoped_name("timestamp_object_two"),
                ],
            }
        }
    }

    fn restore_timestamps(created_at_value: &str, updated_at_value: &str) -> RestoreTimestamps {
        RestoreTimestamps::new(
            created_at_value.parse().expect("created_at test timestamp"),
            updated_at_value.parse().expect("updated_at test timestamp"),
        )
        .expect("ordered restore timestamps")
    }

    fn core_timestamp_import_request(
        names: &CoreTimestampImportNames,
        timestamps: RestoreTimestamps,
        collision_policy: ImportCollisionPolicy,
    ) -> ImportRequest {
        ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(false),
            mode: Some(ImportMode {
                atomicity: Some(ImportAtomicity::Strict),
                collision_policy: Some(collision_policy),
                permission_policy: Some(ImportPermissionPolicy::Abort),
            }),
            graph: ImportGraph {
                collections: vec![ImportCollectionInput {
                    ref_: Some("collection:timestamps".to_string()),
                    name: names.collection.clone(),
                    description: "Timestamp import collection".to_string(),
                    parent_collection_ref: None,
                    parent_collection_key: None,
                    condition: None,
                    timestamps: Some(timestamps.clone()),
                }],
                classes: names
                    .classes
                    .iter()
                    .enumerate()
                    .map(|(index, name)| ImportClassInput {
                        schema_activation: None,
                        ref_: Some(format!("class:timestamps:{index}")),
                        name: name.clone(),
                        description: format!("Timestamp import class {index}"),
                        json_schema: None,
                        validate_schema: Some(false),
                        collection_ref: Some("collection:timestamps".to_string()),
                        collection_key: None,
                        condition: None,
                        timestamps: Some(timestamps.clone()),
                    })
                    .collect(),
                objects: names
                    .objects
                    .iter()
                    .enumerate()
                    .map(|(index, name)| ImportObjectInput {
                        ref_: Some(format!("object:timestamps:{index}")),
                        name: name.clone(),
                        description: format!("Timestamp import object {index}"),
                        data: serde_json::json!({"index": index}),
                        class_ref: Some(format!("class:timestamps:{index}")),
                        class_key: None,
                        condition: None,
                        timestamps: Some(timestamps.clone()),
                    })
                    .collect(),
                class_relations: vec![ImportClassRelationInput {
                    ref_: Some("class-relation:timestamps".to_string()),
                    from_class_ref: Some("class:timestamps:0".to_string()),
                    from_class_key: None,
                    to_class_ref: Some("class:timestamps:1".to_string()),
                    to_class_key: None,
                    forward_label: None,
                    reverse_label: None,
                    forward_template_alias: None,
                    reverse_template_alias: None,
                    from_max_relations: None,
                    to_max_relations: None,
                    condition: None,
                    timestamps: Some(timestamps.clone()),
                }],
                object_relations: vec![ImportObjectRelationInput {
                    ref_: Some("object-relation:timestamps".to_string()),
                    from_object_ref: Some("object:timestamps:0".to_string()),
                    from_object_key: None,
                    to_object_ref: Some("object:timestamps:1".to_string()),
                    to_object_key: None,
                    condition: None,
                    timestamps: Some(timestamps),
                }],
                ..ImportGraph::default()
            },
        }
    }

    async fn load_core_timestamp_pairs(
        pool: &PostgresPool,
        names: &CoreTimestampImportNames,
    ) -> Vec<TimestampPair> {
        with_connection(pool, async |conn| {
            let collection_timestamps = collections
                .filter(crate::schema::collections::name.eq(&names.collection))
                .select((
                    crate::schema::collections::created_at,
                    crate::schema::collections::updated_at,
                ))
                .first(conn)
                .await?;
            let classes = hubuumclass
                .filter(class_name.eq_any(&names.classes))
                .select((
                    crate::schema::hubuumclass::id,
                    crate::schema::hubuumclass::created_at,
                    crate::schema::hubuumclass::updated_at,
                ))
                .load::<(i32, _, _)>(conn)
                .await?;
            let objects = object::hubuumobject
                .filter(object::name.eq_any(&names.objects))
                .select((object::id, object::created_at, object::updated_at))
                .load::<(i32, _, _)>(conn)
                .await?;
            let class_ids = (
                classes
                    .iter()
                    .map(|row| row.0)
                    .min()
                    .expect("imported classes"),
                classes
                    .iter()
                    .map(|row| row.0)
                    .max()
                    .expect("imported classes"),
            );
            let object_ids = (
                objects
                    .iter()
                    .map(|row| row.0)
                    .min()
                    .expect("imported objects"),
                objects
                    .iter()
                    .map(|row| row.0)
                    .max()
                    .expect("imported objects"),
            );
            let class_relation_timestamps = class_relation::hubuumclass_relation
                .filter(class_relation::from_hubuum_class_id.eq(class_ids.0))
                .filter(class_relation::to_hubuum_class_id.eq(class_ids.1))
                .select((class_relation::created_at, class_relation::updated_at))
                .first(conn)
                .await?;
            let object_relation_timestamps = object_relation::hubuumobject_relation
                .filter(object_relation::from_hubuum_object_id.eq(object_ids.0))
                .filter(object_relation::to_hubuum_object_id.eq(object_ids.1))
                .select((object_relation::created_at, object_relation::updated_at))
                .first(conn)
                .await?;

            let mut timestamps = vec![collection_timestamps];
            timestamps.extend(classes.into_iter().map(|row| (row.1, row.2)));
            timestamps.extend(objects.into_iter().map(|row| (row.1, row.2)));
            timestamps.push(class_relation_timestamps);
            timestamps.push(object_relation_timestamps);
            Ok::<_, diesel::result::Error>(timestamps)
        })
        .await
        .expect("load imported core timestamps")
    }

    async fn wait_for_task(
        context: &TestContext,
        task_id: i32,
        expected_terminal_statuses: &[TaskStatus],
    ) -> TaskResponse {
        wait_for_task_with_token(
            &context.pool,
            &context.admin_token,
            task_id,
            expected_terminal_statuses,
        )
        .await
    }

    async fn wait_for_task_with_token(
        pool: &hubuum_storage_postgres::PostgresPool,
        token: &str,
        task_id: i32,
        expected_terminal_statuses: &[TaskStatus],
    ) -> TaskResponse {
        for _ in 0..crate::tests::task_poll_attempts() {
            let resp = get_request(pool, token, &format!("/api/v1/tasks/{task_id}")).await;
            let resp = assert_response_status(resp, StatusCode::OK).await;
            let task: TaskResponse = test::read_body_json(resp).await;
            if expected_terminal_statuses.contains(&task.status) {
                return task;
            }
            if task.status.is_terminal() {
                let response =
                    get_request(pool, token, &format!("/api/v1/imports/{task_id}/results")).await;
                let response = assert_response_status(response, StatusCode::OK).await;
                let results: Vec<ImportTaskResultResponse> = test::read_body_json(response).await;
                panic!(
                    "Task {task_id} reached unexpected terminal status {:?}: {:?}; results: {results:#?}",
                    task.status, task.summary,
                );
            }
            sleep(Duration::from_millis(100)).await;
        }

        panic!("Task {task_id} did not reach a terminal status in time");
    }

    async fn submit_import(context: &TestContext, request: &ImportRequest) -> TaskResponse {
        let response = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            request,
            Vec::new(),
        )
        .await;
        let response = assert_response_status(response, StatusCode::ACCEPTED).await;
        test::read_body_json(response).await
    }

    fn collection_import_request(
        name: String,
        description: &str,
        mode: ImportMode,
    ) -> ImportRequest {
        ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(false),
            mode: Some(mode),
            graph: ImportGraph {
                collections: vec![ImportCollectionInput {
                    ref_: Some("collection:primary".to_string()),
                    name,
                    description: description.to_string(),
                    condition: None,
                    timestamps: None,
                    parent_collection_ref: None,
                    parent_collection_key: None,
                }],
                ..ImportGraph::default()
            },
        }
    }

    fn shared_computed_field_import_request(
        class: &HubuumClass,
        collection_name: &str,
        key: &str,
        label: &str,
        dry_run: bool,
    ) -> ImportRequest {
        ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(dry_run),
            mode: Some(ImportMode {
                atomicity: Some(ImportAtomicity::Strict),
                collision_policy: Some(ImportCollisionPolicy::Overwrite),
                permission_policy: Some(ImportPermissionPolicy::Abort),
            }),
            graph: ImportGraph {
                computed_fields: vec![ImportComputedFieldInput {
                    ref_: Some("computed-field:shared".to_string()),
                    class_ref: None,
                    class_key: Some(ClassKey {
                        name: class.name.clone(),
                        collection_ref: None,
                        collection_key: Some(CollectionKey {
                            name: collection_name.to_string(),
                            path: None,
                        }),
                    }),
                    visibility: ImportComputedFieldVisibility::Shared,
                    owner_ref: None,
                    owner_key: None,
                    key: key.to_string(),
                    label: label.to_string(),
                    description: String::new(),
                    operation: serde_json::json!({
                        "type": "first_non_null",
                        "paths": ["/name"]
                    }),
                    result_type: ComputedResultType::String,
                    enabled: true,
                    condition: Some(ImportWriteCondition::Overwrite),
                    timestamps: None,
                }],
                ..ImportGraph::default()
            },
        }
    }

    #[rstest]
    #[actix_web::test]
    async fn administrator_imports_deterministic_identity_and_permission_graph(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let scope_name = context.scoped_name("import_identity_scope");
        let group_name = context.scoped_name("import_identity_group");
        let user_name = context.scoped_name("import_identity_user");
        let collection_name = context.scoped_name("import_identity_collection");
        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(false),
            mode: Some(ImportMode {
                atomicity: Some(ImportAtomicity::Strict),
                collision_policy: Some(ImportCollisionPolicy::Abort),
                permission_policy: Some(ImportPermissionPolicy::Abort),
            }),
            graph: ImportGraph {
                identity_scopes: vec![ImportIdentityScopeInput {
                    ref_: Some("identity:benchmark".to_string()),
                    name: scope_name.clone(),
                    provider_kind: "local".to_string(),
                    condition: None,
                    timestamps: None,
                }],
                groups: vec![ImportGroupInput {
                    ref_: Some("group:benchmark".to_string()),
                    groupname: group_name.clone(),
                    description: "Benchmark permission group".to_string(),
                    identity_scope_ref: Some("identity:benchmark".to_string()),
                    identity_scope_key: None,
                    managed_by: "local".to_string(),
                    external_key: None,
                    last_sync_attempted_at: None,
                    last_sync_success_at: None,
                    condition: None,
                    timestamps: None,
                }],
                principals: vec![ImportPrincipalInput {
                    ref_: Some("principal:benchmark".to_string()),
                    name: user_name.clone(),
                    identity_scope_ref: None,
                    identity_scope_key: Some(IdentityScopeKey {
                        name: scope_name.clone(),
                    }),
                    provider_managed: false,
                    settings: serde_json::json!({}),
                    external_subject: None,
                    last_sync_attempted_at: None,
                    last_sync_success_at: None,
                    subtype: ImportPrincipalSubtype::Human {
                        password: None,
                        password_hash: None,
                        proper_name: Some("Benchmark User".to_string()),
                        email: None,
                        anonymized_at: None,
                    },
                    condition: None,
                    timestamps: None,
                }],
                group_memberships: vec![ImportGroupMembershipInput {
                    ref_: Some("membership:benchmark".to_string()),
                    principal_ref: Some("principal:benchmark".to_string()),
                    principal_key: None,
                    group_ref: Some("group:benchmark".to_string()),
                    group_key: None,
                    sources: Vec::new(),
                    condition: None,
                    timestamps: None,
                }],
                collections: vec![ImportCollectionInput {
                    ref_: Some("collection:benchmark".to_string()),
                    name: collection_name,
                    description: "Benchmark collection".to_string(),
                    condition: None,
                    timestamps: None,
                    parent_collection_ref: None,
                    parent_collection_key: None,
                }],
                collection_permissions: vec![ImportCollectionPermissionInput {
                    ref_: Some("permission:benchmark".to_string()),
                    collection_ref: Some("collection:benchmark".to_string()),
                    collection_key: None,
                    group_key: GroupKey {
                        identity_scope: Some(scope_name),
                        groupname: group_name,
                    },
                    permissions: vec![Permissions::ReadCollection, Permissions::ReadClass],
                    replace_existing: Some(false),
                    condition: None,
                }],
                ..ImportGraph::default()
            },
        };

        let response = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            Vec::new(),
        )
        .await;
        let response = assert_response_status(response, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(response).await;
        let completed = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        assert_eq!(completed.progress.success_items, 6);
        assert_eq!(completed.progress.failed_items, 0);
    }

    #[rstest]
    #[actix_web::test]
    async fn core_graph_timestamp_only_overwrite_is_a_noop(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let names = CoreTimestampImportNames::new(&context);
        let initial = restore_timestamps("2020-01-02T03:04:05", "2020-02-03T04:05:06");
        let restored = restore_timestamps("2020-01-02T03:04:05", "2021-06-07T08:09:10");

        for body in [
            core_timestamp_import_request(&names, initial.clone(), ImportCollisionPolicy::Abort),
            core_timestamp_import_request(&names, restored, ImportCollisionPolicy::Overwrite),
        ] {
            let task = submit_import(&context, &body).await;
            wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

            let timestamps = load_core_timestamp_pairs(&context.pool, &names).await;
            assert_eq!(
                timestamps,
                vec![(initial.created_at(), initial.updated_at()); 7]
            );
        }
    }

    #[rstest]
    #[actix_web::test]
    async fn unchanged_permission_overwrite_returns_the_current_row(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let fixture = context
            .collection_fixture("permission_overwrite_noop")
            .await;
        let group = create_test_group(&context.pool).await;
        fixture
            .collection
            .grant_one(
                &context.pool,
                GroupID::new(group.id).unwrap(),
                Permissions::ReadCollection,
            )
            .await
            .unwrap();
        let before =
            crate::models::collection::group_on(&context.pool, fixture.collection.id, group.id)
                .await
                .unwrap();

        let task = submit_import(
            &context,
            &ImportRequest {
                version: CURRENT_IMPORT_VERSION,
                dry_run: Some(false),
                mode: Some(ImportMode {
                    atomicity: Some(ImportAtomicity::Strict),
                    collision_policy: Some(ImportCollisionPolicy::Overwrite),
                    permission_policy: Some(ImportPermissionPolicy::Abort),
                }),
                graph: ImportGraph {
                    collection_permissions: vec![ImportCollectionPermissionInput {
                        ref_: None,
                        collection_ref: None,
                        collection_key: Some(CollectionKey {
                            name: fixture.collection.name.clone(),
                            path: None,
                        }),
                        group_key: GroupKey {
                            identity_scope: None,
                            groupname: group.groupname.clone(),
                        },
                        permissions: vec![Permissions::ReadCollection],
                        replace_existing: Some(true),
                        condition: None,
                    }],
                    ..ImportGraph::default()
                },
            },
        )
        .await;
        wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        let returned =
            crate::models::collection::group_on(&context.pool, fixture.collection.id, group.id)
                .await
                .unwrap();

        assert_eq!(returned.id, before.id);
        assert_eq!(returned.updated_at, before.updated_at);
        fixture.cleanup().await.unwrap();
        group.delete_without_events(&context.pool).await.unwrap();
    }

    #[rstest]
    #[actix_web::test]
    async fn class_relation_import_preserves_object_relation_limits(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let jack_name = context.scoped_name("import_cardinality_jack");
        let room_name = context.scoped_name("import_cardinality_room");
        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(false),
            mode: Some(ImportMode {
                atomicity: Some(ImportAtomicity::Strict),
                collision_policy: Some(ImportCollisionPolicy::Abort),
                permission_policy: Some(ImportPermissionPolicy::Abort),
            }),
            graph: ImportGraph {
                collections: vec![ImportCollectionInput {
                    ref_: Some("collection:cardinality".to_string()),
                    name: context.scoped_name("import_cardinality"),
                    description: "Relation cardinality import".to_string(),
                    parent_collection_ref: None,
                    parent_collection_key: None,
                    condition: None,
                    timestamps: None,
                }],
                classes: vec![
                    ImportClassInput {
                        schema_activation: None,
                        ref_: Some("class:jack".to_string()),
                        name: jack_name.clone(),
                        description: "Jack".to_string(),
                        json_schema: None,
                        validate_schema: Some(false),
                        collection_ref: Some("collection:cardinality".to_string()),
                        collection_key: None,
                        condition: None,
                        timestamps: None,
                    },
                    ImportClassInput {
                        schema_activation: None,
                        ref_: Some("class:room".to_string()),
                        name: room_name.clone(),
                        description: "Room".to_string(),
                        json_schema: None,
                        validate_schema: Some(false),
                        collection_ref: Some("collection:cardinality".to_string()),
                        collection_key: None,
                        condition: None,
                        timestamps: None,
                    },
                ],
                class_relations: vec![ImportClassRelationInput {
                    ref_: Some("relation:jack-room".to_string()),
                    from_class_ref: Some("class:jack".to_string()),
                    from_class_key: None,
                    to_class_ref: Some("class:room".to_string()),
                    to_class_key: None,
                    forward_label: Some(RelationLabel::new("is in".into()).unwrap()),
                    reverse_label: Some(RelationLabel::new("contains".into()).unwrap()),
                    forward_template_alias: Some(TemplateAlias::new("room").unwrap()),
                    reverse_template_alias: Some(TemplateAlias::new("jacks").unwrap()),
                    from_max_relations: Some(ObjectRelationLimit::new(1).unwrap()),
                    to_max_relations: None,
                    condition: None,
                    timestamps: None,
                }],
                ..ImportGraph::default()
            },
        };

        let response = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            Vec::new(),
        )
        .await;
        let response = assert_response_status(response, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(response).await;
        let completed = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        assert_eq!(completed.progress.success_items, 4);

        let (
            jack_id,
            room_id,
            relation_from,
            relation_to,
            from_limit,
            to_limit,
            forward_label,
            reverse_label,
        ) = with_connection(&context.pool, async |conn| {
            let jack_id = hubuumclass
                .filter(class_name.eq(jack_name))
                .select(class_id)
                .first::<i32>(conn)
                .await?;
            let room_id = hubuumclass
                .filter(class_name.eq(room_name))
                .select(class_id)
                .first::<i32>(conn)
                .await?;
            let relation = hubuumclass_relation
                .filter(from_hubuum_class_id.eq(jack_id.min(room_id)))
                .filter(to_hubuum_class_id.eq(jack_id.max(room_id)))
                .select((
                    from_hubuum_class_id,
                    to_hubuum_class_id,
                    class_relation::from_max_relations,
                    class_relation::to_max_relations,
                    class_relation::forward_label,
                    class_relation::reverse_label,
                ))
                .first::<(
                    i32,
                    i32,
                    Option<i32>,
                    Option<i32>,
                    Option<String>,
                    Option<String>,
                )>(conn)
                .await?;
            Ok::<_, diesel::result::Error>((
                jack_id, room_id, relation.0, relation.1, relation.2, relation.3, relation.4,
                relation.5,
            ))
        })
        .await
        .unwrap();
        let (jack_limit, room_limit) = if relation_from == jack_id {
            assert_eq!(relation_to, room_id);
            (from_limit, to_limit)
        } else {
            assert_eq!(relation_from, room_id);
            assert_eq!(relation_to, jack_id);
            (to_limit, from_limit)
        };
        let (jack_label, room_label) = if relation_from == jack_id {
            (forward_label, reverse_label)
        } else {
            (reverse_label, forward_label)
        };
        assert_eq!(jack_label.as_deref(), Some("is in"));
        assert_eq!(room_label.as_deref(), Some("contains"));
        assert_eq!(jack_limit, Some(1));
        assert_eq!(room_limit, None);
    }

    #[rstest]
    #[actix_web::test]
    async fn dry_run_rejects_an_unresolved_extended_graph_reference(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(true),
            mode: Some(ImportMode {
                atomicity: Some(ImportAtomicity::Strict),
                collision_policy: Some(ImportCollisionPolicy::Abort),
                permission_policy: Some(ImportPermissionPolicy::Abort),
            }),
            graph: ImportGraph {
                groups: vec![ImportGroupInput {
                    ref_: Some("group:unresolved".to_string()),
                    groupname: context.scoped_name("dry_run_unresolved_group"),
                    description: "Unresolved dry-run group".to_string(),
                    identity_scope_ref: Some("identity:missing".to_string()),
                    identity_scope_key: None,
                    managed_by: "local".to_string(),
                    external_key: None,
                    last_sync_attempted_at: None,
                    last_sync_success_at: None,
                    condition: None,
                    timestamps: None,
                }],
                ..ImportGraph::default()
            },
        };

        let response = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            Vec::new(),
        )
        .await;
        let response = assert_response_status(response, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(response).await;
        let completed = wait_for_task(&context, task.id, &[TaskStatus::Failed]).await;
        assert_eq!(completed.progress.failed_items, 1);

        let response = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/imports/{}/results", task.id),
        )
        .await;
        let response = assert_response_status(response, StatusCode::OK).await;
        let results: Vec<ImportTaskResultResponse> = test::read_body_json(response).await;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].entity_kind, "group");
        assert_eq!(results[0].outcome, "failed");
    }

    #[rstest]
    #[actix_web::test]
    async fn import_rejects_duplicate_extended_refs(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(true),
            mode: Some(ImportMode {
                atomicity: Some(ImportAtomicity::BestEffort),
                collision_policy: Some(ImportCollisionPolicy::Overwrite),
                permission_policy: Some(ImportPermissionPolicy::Continue),
            }),
            graph: ImportGraph {
                identity_scopes: vec![
                    ImportIdentityScopeInput {
                        ref_: Some("identity:duplicate".to_string()),
                        name: context.scoped_name("duplicate_identity_scope_one"),
                        provider_kind: "local".to_string(),
                        condition: None,
                        timestamps: None,
                    },
                    ImportIdentityScopeInput {
                        ref_: Some("identity:duplicate".to_string()),
                        name: context.scoped_name("duplicate_identity_scope_two"),
                        provider_kind: "local".to_string(),
                        condition: None,
                        timestamps: None,
                    },
                ],
                ..ImportGraph::default()
            },
        };

        let response = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            Vec::new(),
        )
        .await;
        let response = assert_response_status(response, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(response).await;
        let completed = wait_for_task(&context, task.id, &[TaskStatus::Failed]).await;
        assert_eq!(completed.progress.failed_items, 1);

        let response = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/imports/{}/results", task.id),
        )
        .await;
        let response = assert_response_status(response, StatusCode::OK).await;
        let results: Vec<ImportTaskResultResponse> = test::read_body_json(response).await;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].entity_kind, "identity_scope");
        assert!(
            results[0]
                .error
                .as_deref()
                .is_some_and(|error| error.contains("Duplicate identity_scope ref"))
        );
    }

    #[rstest]
    #[actix_web::test]
    async fn import_rejects_an_invalid_event_subscription_filter(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(false),
            mode: None,
            graph: ImportGraph {
                event_subscriptions: vec![ImportEventSubscriptionInput {
                    ref_: Some("subscription:invalid-filter".to_string()),
                    collection_ref: None,
                    collection_key: None,
                    sink_ref: None,
                    sink_key: None,
                    name: context.scoped_name("invalid_filter_subscription"),
                    description: "Invalid filter fixture".to_string(),
                    entity_types: vec!["collection".to_string()],
                    actions: vec!["created".to_string()],
                    filter: serde_json::json!({"collection_ids": "invalid"}),
                    routing: serde_json::json!({}),
                    enabled: true,
                    condition: None,
                    timestamps: None,
                }],
                ..ImportGraph::default()
            },
        };

        let response = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            Vec::new(),
        )
        .await;

        assert_response_status(response, StatusCode::BAD_REQUEST).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_import_creates_task_events_results_and_redacts_payload(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let delegate_group = create_test_group(&context.pool).await;
        let import_collection_name = context.scoped_name("import_collection");
        let import_class_name = context.scoped_name("import_class");
        let object_name = context.scoped_name("import_object");

        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(false),
            mode: Some(ImportMode {
                atomicity: Some(ImportAtomicity::Strict),
                collision_policy: None,
                permission_policy: None,
            }),
            graph: ImportGraph {
                collections: vec![ImportCollectionInput {
                    ref_: Some("collection:primary".to_string()),
                    name: import_collection_name.clone(),
                    description: "Imported collection".to_string(),
                    condition: None,
                    timestamps: None,
                    parent_collection_ref: None,
                    parent_collection_key: None,
                }],
                classes: vec![ImportClassInput {
                    schema_activation: None,
                    ref_: Some("class:primary".to_string()),
                    name: import_class_name.clone(),
                    description: "Imported class".to_string(),
                    condition: None,
                    timestamps: None,
                    json_schema: None,
                    validate_schema: Some(false),
                    collection_ref: Some("collection:primary".to_string()),
                    collection_key: None,
                }],
                objects: vec![ImportObjectInput {
                    ref_: Some("object:primary".to_string()),
                    name: object_name.clone(),
                    description: "Imported object".to_string(),
                    condition: None,
                    timestamps: None,
                    data: serde_json::json!({"hostname": object_name}),
                    class_ref: Some("class:primary".to_string()),
                    class_key: None,
                }],
                collection_permissions: vec![ImportCollectionPermissionInput {
                    ref_: Some("acl:primary".to_string()),
                    collection_ref: Some("collection:primary".to_string()),
                    collection_key: None,
                    group_key: GroupKey {
                        identity_scope: None,
                        groupname: delegate_group.groupname.clone(),
                    },
                    permissions: vec![Permissions::ReadCollection, Permissions::ReadClass],
                    replace_existing: Some(false),
                    condition: None,
                }],
                ..ImportGraph::default()
            },
        };

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            vec![(
                actix_web::http::header::HeaderName::from_static("idempotency-key"),
                context.scoped_name("import-idempotency"),
            )],
        )
        .await;

        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let location = header_value(&resp, "Location");
        let task: TaskResponse = test::read_body_json(resp).await;
        assert_eq!(location, Some(format!("/api/v1/tasks/{}", task.id)));
        assert_eq!(task.kind, TaskKind::Import);
        assert!(matches!(
            task.status,
            TaskStatus::Queued
                | TaskStatus::Validating
                | TaskStatus::Running
                | TaskStatus::Succeeded
        ));
        assert!(task.links.import.is_some());

        let completed = wait_for_task(
            &context,
            task.id,
            &[TaskStatus::Succeeded, TaskStatus::PartiallySucceeded],
        )
        .await;
        assert_eq!(completed.status, TaskStatus::Succeeded);
        assert!(completed.request_redacted_at.is_some());
        let finished_at = completed
            .finished_at
            .expect("completed import task should have finished_at");

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/tasks/{}/events", task.id),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let events: Vec<TaskEventResponse> = test::read_body_json(resp).await;
        let event_types = events
            .iter()
            .map(|event| event.event_type.as_str())
            .collect::<Vec<_>>();
        assert!(event_types.contains(&"queued"));
        assert!(event_types.contains(&"validating"));
        assert!(event_types.contains(&"running"));
        assert!(event_types.contains(&"succeeded"));
        let last_event_at = events
            .iter()
            .map(|event| event.created_at)
            .max()
            .expect("task should have events");
        assert!(finished_at >= last_event_at);

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/imports/{}/results", task.id),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let results: Vec<ImportTaskResultResponse> = test::read_body_json(resp).await;
        assert_eq!(results.len(), 4);
        assert!(results.iter().all(|result| result.outcome == "succeeded"));
        let last_result_at = results
            .iter()
            .map(|result| result.created_at)
            .max()
            .expect("import should have results");
        assert!(finished_at >= last_result_at);

        let stored_payload = with_connection(&context.pool, async |conn| {
            tasks
                .filter(task_id_field.eq(task.id))
                .select((request_payload, request_redacted_at))
                .first::<(Option<serde_json::Value>, Option<NaiveDateTime>)>(conn)
                .await
        })
        .await
        .unwrap();
        assert!(stored_payload.0.is_none());
        assert!(stored_payload.1.is_some());
    }

    #[rstest]
    #[actix_web::test]
    async fn test_generic_task_endpoint_supports_non_import_kind(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let task = crate::test_support::create_persisted_test_task(
            context.pool.get_ref(),
            crate::test_support::persisted_test_task_request(
                TaskKind::Export,
                TaskStatus::Succeeded,
                context.admin_user.id,
            )
            .expect("synthetic export task request must be valid")
            .request_payload(None)
            .summary(Some("Synthetic export task".to_string())),
        )
        .await
        .expect("synthetic export task should be persisted");

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/tasks/{}", task.id),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let task_response: TaskResponse = test::read_body_json(resp).await;
        assert_eq!(task_response.kind, TaskKind::Export);
        assert_eq!(task_response.status, TaskStatus::Succeeded);
        assert!(task_response.links.import.is_none());
        let expected_export_link = format!("/api/v1/exports/{}", task.id);
        let expected_output_link = format!("/api/v1/exports/{}/output", task.id);
        assert_eq!(
            task_response.links.export.as_deref(),
            Some(expected_export_link.as_str())
        );
        assert_eq!(
            task_response.links.export_output.as_deref(),
            Some(expected_output_link.as_str())
        );
        assert!(
            task_response
                .details
                .as_ref()
                .and_then(|details| details.as_export())
                .is_some()
        );
    }

    #[rstest]
    #[actix_web::test]
    async fn test_import_idempotency_returns_same_task(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let import_collection_name = context.scoped_name("idempotent_import_collection");
        let idempotency = context.scoped_name("same-task");

        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(true),
            mode: None,
            graph: ImportGraph {
                collections: vec![ImportCollectionInput {
                    ref_: Some("collection:dry".to_string()),
                    name: import_collection_name,
                    description: "Dry run collection".to_string(),
                    condition: None,
                    timestamps: None,
                    parent_collection_ref: None,
                    parent_collection_key: None,
                }],
                ..ImportGraph::default()
            },
        };

        let first = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            vec![(
                actix_web::http::header::HeaderName::from_static("idempotency-key"),
                idempotency.clone(),
            )],
        )
        .await;
        let first = assert_response_status(first, StatusCode::ACCEPTED).await;
        let first_task: TaskResponse = test::read_body_json(first).await;

        let second = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            vec![(
                actix_web::http::header::HeaderName::from_static("idempotency-key"),
                idempotency,
            )],
        )
        .await;
        let second = assert_response_status(second, StatusCode::ACCEPTED).await;
        let second_task: TaskResponse = test::read_body_json(second).await;

        assert_eq!(first_task.id, second_task.id);
    }

    #[rstest]
    #[actix_web::test]
    async fn test_import_idempotency_reuses_task_under_concurrent_submissions(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;

        for iteration in 0..10 {
            let idempotency = context.scoped_name(&format!("same-task-concurrent-{iteration}"));
            let body = ImportRequest {
                version: CURRENT_IMPORT_VERSION,
                dry_run: Some(true),
                mode: None,
                graph: ImportGraph {
                    collections: vec![ImportCollectionInput {
                        ref_: Some("collection:dry".to_string()),
                        name: context.scoped_name(&format!(
                            "idempotent_import_collection_concurrent_{iteration}"
                        )),
                        description: "Dry run collection".to_string(),
                        condition: None,
                        timestamps: None,
                        parent_collection_ref: None,
                        parent_collection_key: None,
                    }],
                    ..ImportGraph::default()
                },
            };

            let first = post_request_with_headers(
                &context.pool,
                &context.admin_token,
                IMPORTS_ENDPOINT,
                body.clone(),
                vec![(
                    actix_web::http::header::HeaderName::from_static("idempotency-key"),
                    idempotency.clone(),
                )],
            );
            let second = post_request_with_headers(
                &context.pool,
                &context.admin_token,
                IMPORTS_ENDPOINT,
                body,
                vec![(
                    actix_web::http::header::HeaderName::from_static("idempotency-key"),
                    idempotency,
                )],
            );

            let (first, second) = join!(first, second);
            let first = assert_response_status(first, StatusCode::ACCEPTED).await;
            let second = assert_response_status(second, StatusCode::ACCEPTED).await;
            let first_task: TaskResponse = test::read_body_json(first).await;
            let second_task: TaskResponse = test::read_body_json(second).await;

            assert_eq!(first_task.id, second_task.id);
        }
    }

    #[rstest]
    #[actix_web::test]
    async fn test_import_idempotency_conflicts_for_non_import_task_or_changed_payload(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let export_key = context.scoped_name("export-task-idempotency");
        let export_task = crate::test_support::create_persisted_test_task(
            context.pool.get_ref(),
            crate::test_support::persisted_test_task_request(
                TaskKind::Export,
                TaskStatus::Queued,
                context.admin_user.id,
            )
            .expect("synthetic export task request must be valid")
            .idempotency_key(Some(export_key.clone()))
            .request_hash(Some(context.scoped_name("export-task-hash"))),
        )
        .await
        .expect("synthetic export task should be persisted");

        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(true),
            mode: None,
            graph: ImportGraph {
                collections: vec![ImportCollectionInput {
                    ref_: Some("collection:conflict".to_string()),
                    name: context.scoped_name("idempotency_conflict_collection"),
                    description: "Dry run collection".to_string(),
                    condition: None,
                    timestamps: None,
                    parent_collection_ref: None,
                    parent_collection_key: None,
                }],
                ..ImportGraph::default()
            },
        };

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            vec![(
                actix_web::http::header::HeaderName::from_static("idempotency-key"),
                export_key,
            )],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::CONFLICT).await;
        let error: serde_json::Value = test::read_body_json(resp).await;
        assert!(
            error["message"]
                .as_str()
                .unwrap_or_default()
                .contains("Idempotency-Key")
        );

        let reused = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/tasks/{}", export_task.id),
        )
        .await;
        assert_response_status(reused, StatusCode::OK).await;

        let import_key = context.scoped_name("import-task-idempotency");
        let first = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            vec![(
                actix_web::http::header::HeaderName::from_static("idempotency-key"),
                import_key.clone(),
            )],
        )
        .await;
        let first = assert_response_status(first, StatusCode::ACCEPTED).await;
        let first_task: TaskResponse = test::read_body_json(first).await;

        let changed_body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(true),
            mode: None,
            graph: ImportGraph {
                collections: vec![ImportCollectionInput {
                    ref_: Some("collection:conflict".to_string()),
                    name: context.scoped_name("idempotency_conflict_collection_changed"),
                    description: "Changed dry run collection".to_string(),
                    condition: None,
                    timestamps: None,
                    parent_collection_ref: None,
                    parent_collection_key: None,
                }],
                ..ImportGraph::default()
            },
        };

        let second = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &changed_body,
            vec![(
                actix_web::http::header::HeaderName::from_static("idempotency-key"),
                import_key,
            )],
        )
        .await;
        assert_response_status(second, StatusCode::CONFLICT).await;

        let completed = wait_for_task(&context, first_task.id, &[TaskStatus::Succeeded]).await;
        assert_eq!(completed.status, TaskStatus::Succeeded);
    }

    #[rstest]
    #[actix_web::test]
    async fn test_import_rejects_unsupported_version(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let body = ImportRequest {
            version: 1,
            dry_run: Some(true),
            mode: None,
            graph: ImportGraph {
                collections: vec![ImportCollectionInput {
                    ref_: Some("collection:unsupported".to_string()),
                    name: context.scoped_name("unsupported_import_version"),
                    description: "unsupported".to_string(),
                    condition: None,
                    timestamps: None,
                    parent_collection_ref: None,
                    parent_collection_key: None,
                }],
                ..ImportGraph::default()
            },
        };

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::BAD_REQUEST).await;
        let error: serde_json::Value = test::read_body_json(resp).await;
        assert!(
            error["message"]
                .as_str()
                .unwrap_or_default()
                .contains("Unsupported import version")
        );
    }

    #[rstest]
    #[actix_web::test]
    async fn test_task_events_and_import_results_cursor_pagination(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let delegate_group = create_test_group(&context.pool).await;
        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(false),
            mode: Some(ImportMode {
                atomicity: Some(ImportAtomicity::Strict),
                collision_policy: None,
                permission_policy: None,
            }),
            graph: ImportGraph {
                collections: vec![ImportCollectionInput {
                    ref_: Some("collection:page".to_string()),
                    name: context.scoped_name("paged_import_collection"),
                    description: "Imported collection".to_string(),
                    condition: None,
                    timestamps: None,
                    parent_collection_ref: None,
                    parent_collection_key: None,
                }],
                classes: vec![ImportClassInput {
                    schema_activation: None,
                    ref_: Some("class:page".to_string()),
                    name: context.scoped_name("paged_import_class"),
                    description: "Imported class".to_string(),
                    condition: None,
                    timestamps: None,
                    json_schema: None,
                    validate_schema: Some(false),
                    collection_ref: Some("collection:page".to_string()),
                    collection_key: None,
                }],
                objects: vec![ImportObjectInput {
                    ref_: Some("object:page".to_string()),
                    name: context.scoped_name("paged_import_object"),
                    description: "Imported object".to_string(),
                    condition: None,
                    timestamps: None,
                    data: serde_json::json!({"hostname": "paged"}),
                    class_ref: Some("class:page".to_string()),
                    class_key: None,
                }],
                collection_permissions: vec![ImportCollectionPermissionInput {
                    ref_: Some("acl:page".to_string()),
                    collection_ref: Some("collection:page".to_string()),
                    collection_key: None,
                    group_key: GroupKey {
                        identity_scope: None,
                        groupname: delegate_group.groupname.clone(),
                    },
                    permissions: vec![Permissions::ReadCollection],
                    replace_existing: Some(false),
                    condition: None,
                }],
                ..ImportGraph::default()
            },
        };

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/tasks/{}/events?limit=2&sort=id", task.id),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let next_cursor = header_value(&resp, NEXT_CURSOR_HEADER);
        let first_event_total =
            header_value(&resp, TOTAL_COUNT_HEADER).and_then(|value| value.parse::<i64>().ok());
        let first_events: Vec<TaskEventResponse> = test::read_body_json(resp).await;
        assert_eq!(first_events.len(), 2);
        assert!(first_event_total.unwrap_or_default() >= first_events.len() as i64);
        assert!(next_cursor.is_some());

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!(
                "/api/v1/tasks/{}/events?limit=2&sort=id&cursor={}",
                task.id,
                next_cursor.clone().unwrap()
            ),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let second_event_total =
            header_value(&resp, TOTAL_COUNT_HEADER).and_then(|value| value.parse::<i64>().ok());
        let second_events: Vec<TaskEventResponse> = test::read_body_json(resp).await;
        assert_eq!(second_event_total, first_event_total);
        assert!(!second_events.is_empty());
        assert!(second_events[0].id > first_events.last().unwrap().id);

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/imports/{}/results?limit=2&sort=id", task.id),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let next_cursor = header_value(&resp, NEXT_CURSOR_HEADER);
        let first_result_total =
            header_value(&resp, TOTAL_COUNT_HEADER).and_then(|value| value.parse::<i64>().ok());
        let first_results: Vec<ImportTaskResultResponse> = test::read_body_json(resp).await;
        assert_eq!(first_results.len(), 2);
        assert!(first_result_total.unwrap_or_default() >= first_results.len() as i64);
        assert!(next_cursor.is_some());

        let resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!(
                "/api/v1/imports/{}/results?limit=2&sort=id&cursor={}",
                task.id,
                next_cursor.unwrap()
            ),
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let second_result_total =
            header_value(&resp, TOTAL_COUNT_HEADER).and_then(|value| value.parse::<i64>().ok());
        let second_results: Vec<ImportTaskResultResponse> = test::read_body_json(resp).await;
        assert_eq!(second_result_total, first_result_total);
        assert!(!second_results.is_empty());
        assert!(second_results[0].id > first_results.last().unwrap().id);
    }

    #[rstest]
    #[actix_web::test]
    async fn test_import_collision_abort_keeps_existing_data(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let fixture = context.collection_fixture("collision_abort").await;

        let body = collection_import_request(
            fixture.collection.name.clone(),
            "updated-by-import",
            ImportMode {
                atomicity: Some(ImportAtomicity::Strict),
                collision_policy: Some(ImportCollisionPolicy::Abort),
                permission_policy: Some(ImportPermissionPolicy::Abort),
            },
        );

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let completed = wait_for_task(&context, task.id, &[TaskStatus::Failed]).await;
        assert_eq!(completed.status, TaskStatus::Failed);

        let description = with_connection(&context.pool, async |conn| {
            collections
                .filter(collection_id_field.eq(fixture.collection.id))
                .select(collection_description)
                .first::<String>(conn)
                .await
        })
        .await
        .unwrap();
        assert_eq!(description, fixture.collection.description);
    }

    #[rstest]
    #[actix_web::test]
    async fn test_import_collision_overwrite_updates_existing_data(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let fixture = context.collection_fixture("collision_overwrite").await;
        let updated_description = context.scoped_name("collision_overwrite_description");

        let body = collection_import_request(
            fixture.collection.name.clone(),
            &updated_description,
            ImportMode {
                atomicity: Some(ImportAtomicity::Strict),
                collision_policy: Some(ImportCollisionPolicy::Overwrite),
                permission_policy: Some(ImportPermissionPolicy::Abort),
            },
        );

        let task = submit_import(&context, &body).await;
        let completed = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        assert_eq!(completed.status, TaskStatus::Succeeded);

        let description = with_connection(&context.pool, async |conn| {
            collections
                .filter(collection_id_field.eq(fixture.collection.id))
                .select(collection_description)
                .first::<String>(conn)
                .await
        })
        .await
        .unwrap();
        assert_eq!(description, updated_description);
    }

    #[rstest]
    #[actix_web::test]
    async fn shared_computed_field_import_overwrites_the_null_owner_scope(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let fixture = context
            .class_fixture(
                "shared_computed_import_overwrite",
                vec![NewHubuumClass {
                    name: context.scoped_name("shared_computed_import_class"),
                    collection_id: 0,
                    json_schema: None,
                    validate_schema: Some(false),
                    description: "Shared computed import class".to_string(),
                }],
            )
            .await
            .unwrap();
        let class = &fixture.classes[0];
        let key = context.scoped_name("shared_computed_import_key");

        for label in ["Original label", "Updated label"] {
            let body = shared_computed_field_import_request(
                class,
                &fixture.collection.collection.name,
                &key,
                label,
                false,
            );
            let task = submit_import(&context, &body).await;
            wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        }

        let labels = with_connection(&context.pool, async |conn| {
            use crate::schema::computed_field_definitions::dsl as definition;
            definition::computed_field_definitions
                .filter(definition::class_id.eq(class.id))
                .filter(definition::owner_user_id.is_null())
                .filter(definition::key.eq(&key))
                .select(definition::label)
                .load::<String>(conn)
                .await
        })
        .await
        .unwrap();
        assert_eq!(labels, vec!["Updated label".to_string()]);

        fixture.cleanup().await.unwrap();
    }

    #[rstest]
    #[actix_web::test]
    async fn dry_run_reports_a_shared_computed_field_revision(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let fixture = context
            .class_fixture(
                "shared_computed_import_dry_run",
                vec![NewHubuumClass {
                    name: context.scoped_name("shared_computed_dry_run_class"),
                    collection_id: 0,
                    json_schema: None,
                    validate_schema: Some(false),
                    description: "Shared computed dry-run class".to_string(),
                }],
            )
            .await
            .unwrap();
        let class = &fixture.classes[0];
        let key = context.scoped_name("shared_computed_dry_run_key");
        let initial = shared_computed_field_import_request(
            class,
            &fixture.collection.collection.name,
            &key,
            "Original label",
            false,
        );
        let task = submit_import(&context, &initial).await;
        wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        let revision = with_connection(&context.pool, async |conn| {
            use crate::schema::computed_field_definitions::dsl as definition;
            definition::computed_field_definitions
                .filter(definition::class_id.eq(class.id))
                .filter(definition::owner_user_id.is_null())
                .filter(definition::key.eq(&key))
                .select(definition::revision)
                .first::<PostgresRevision>(conn)
                .await
        })
        .await
        .unwrap()
        .into_domain();

        let dry_run = shared_computed_field_import_request(
            class,
            &fixture.collection.collection.name,
            &key,
            "Dry-run label",
            true,
        );
        let task = submit_import(&context, &dry_run).await;
        wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        let response = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/imports/{}/results", task.id),
        )
        .await;
        let response = assert_response_status(response, StatusCode::OK).await;
        let results: Vec<ImportTaskResultResponse> = test::read_body_json(response).await;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].observed_revision, Some(revision));

        fixture.cleanup().await.unwrap();
    }

    #[rstest]
    #[actix_web::test]
    async fn dry_run_reports_the_observed_resource_revision(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let fixture = context
            .collection_fixture("dry_run_observed_revision")
            .await;
        let mut body = collection_import_request(
            fixture.collection.name.clone(),
            "dry-run-only update",
            ImportMode {
                atomicity: Some(ImportAtomicity::Strict),
                collision_policy: Some(ImportCollisionPolicy::Overwrite),
                permission_policy: Some(ImportPermissionPolicy::Abort),
            },
        );
        body.dry_run = Some(true);
        body.graph.collections[0].condition = Some(ImportWriteCondition::Overwrite);

        let response = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            Vec::new(),
        )
        .await;
        let response = assert_response_status(response, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(response).await;
        wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        let response = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/imports/{}/results", task.id),
        )
        .await;
        let response = assert_response_status(response, StatusCode::OK).await;
        let results: Vec<ImportTaskResultResponse> = test::read_body_json(response).await;
        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].observed_revision,
            Some(fixture.collection.revision)
        );

        let description = with_connection(&context.pool, async |conn| {
            collections
                .filter(collection_id_field.eq(fixture.collection.id))
                .select(collection_description)
                .first::<String>(conn)
                .await
        })
        .await
        .unwrap();
        assert_eq!(description, fixture.collection.description);
    }

    #[rstest]
    #[actix_web::test]
    async fn best_effort_import_reports_stale_revision_without_overwriting(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let fixture = context
            .collection_fixture("best_effort_stale_revision")
            .await;
        let mut body = collection_import_request(
            fixture.collection.name.clone(),
            "must not be written",
            ImportMode {
                atomicity: Some(ImportAtomicity::BestEffort),
                collision_policy: Some(ImportCollisionPolicy::Overwrite),
                permission_policy: Some(ImportPermissionPolicy::Continue),
            },
        );
        body.graph.collections[0].condition = Some(ImportWriteCondition::IfRevision {
            expected_revision: ResourceRevision::new(fixture.collection.revision.get() + 1)
                .unwrap(),
        });

        let response = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            Vec::new(),
        )
        .await;
        let response = assert_response_status(response, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(response).await;
        wait_for_task(&context, task.id, &[TaskStatus::Failed]).await;

        let response = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/imports/{}/results", task.id),
        )
        .await;
        let response = assert_response_status(response, StatusCode::OK).await;
        let results: Vec<ImportTaskResultResponse> = test::read_body_json(response).await;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].outcome, "stale_revision");

        let description = with_connection(&context.pool, async |conn| {
            collections
                .filter(collection_id_field.eq(fixture.collection.id))
                .select(collection_description)
                .first::<String>(conn)
                .await
        })
        .await
        .unwrap();
        assert_eq!(description, fixture.collection.description);
    }

    #[rstest]
    #[actix_web::test]
    async fn test_normal_user_import_applies_collection_permissions(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let allowed = context
            .collection_fixture("permission_import_allowed")
            .await;
        let forbidden = context
            .collection_fixture("permission_import_forbidden")
            .await;
        allowed
            .owner_group
            .add_member_without_events(&context.pool, &context.normal_user)
            .await
            .unwrap();

        let allowed_class = context.scoped_name("permission_import_allowed_class");
        let forbidden_class = context.scoped_name("permission_import_forbidden_class");
        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(false),
            mode: Some(ImportMode {
                atomicity: Some(ImportAtomicity::BestEffort),
                collision_policy: Some(ImportCollisionPolicy::Abort),
                permission_policy: Some(ImportPermissionPolicy::Continue),
            }),
            graph: ImportGraph {
                classes: vec![
                    ImportClassInput {
                        schema_activation: None,
                        ref_: Some("class:allowed".to_string()),
                        name: allowed_class.clone(),
                        description: "allowed".to_string(),
                        condition: None,
                        timestamps: None,
                        json_schema: None,
                        validate_schema: Some(false),
                        collection_ref: None,
                        collection_key: Some(CollectionKey {
                            name: allowed.collection.name.clone(),
                            path: None,
                        }),
                    },
                    ImportClassInput {
                        schema_activation: None,
                        ref_: Some("class:forbidden".to_string()),
                        name: forbidden_class.clone(),
                        description: "forbidden".to_string(),
                        condition: None,
                        timestamps: None,
                        json_schema: None,
                        validate_schema: Some(false),
                        collection_ref: None,
                        collection_key: Some(CollectionKey {
                            name: forbidden.collection.name.clone(),
                            path: None,
                        }),
                    },
                ],
                ..ImportGraph::default()
            },
        };

        let resp = post_request_with_headers(
            &context.pool,
            &context.normal_token,
            IMPORTS_ENDPOINT,
            &body,
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let completed = wait_for_task_with_token(
            &context.pool,
            &context.normal_token,
            task.id,
            &[TaskStatus::PartiallySucceeded],
        )
        .await;
        assert_eq!(completed.status, TaskStatus::PartiallySucceeded);

        let created = with_connection(&context.pool, async |conn| {
            hubuumclass
                .filter(class_name.eq(&allowed_class))
                .filter(class_collection_id.eq(allowed.collection.id))
                .count()
                .get_result::<i64>(conn)
                .await
        })
        .await
        .unwrap();
        let blocked = with_connection(&context.pool, async |conn| {
            hubuumclass
                .filter(class_name.eq(&forbidden_class))
                .filter(class_collection_id.eq(forbidden.collection.id))
                .count()
                .get_result::<i64>(conn)
                .await
        })
        .await
        .unwrap();
        assert_eq!(created, 1);
        assert_eq!(blocked, 0);
    }

    #[derive(Clone, Copy)]
    enum ImportCaller {
        NonAdmin,
        ScopedAdmin,
    }

    #[rstest]
    #[case::non_admin(ImportCaller::NonAdmin)]
    #[case::scoped_admin(ImportCaller::ScopedAdmin)]
    #[actix_web::test]
    async fn test_import_submission_accepts_normal_and_scoped_callers(
        #[future(awt)] test_context: TestContext,
        #[case] caller: ImportCaller,
    ) {
        let context = test_context;
        let token = match caller {
            ImportCaller::NonAdmin => context.normal_token.clone(),
            ImportCaller::ScopedAdmin => {
                scoped_token(
                    &context.pool,
                    context.admin_user.id,
                    &[Permissions::ReadCollection],
                )
                .await
            }
        };
        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(true),
            mode: None,
            graph: ImportGraph::default(),
        };

        let resp =
            post_request_with_headers(&context.pool, &token, IMPORTS_ENDPOINT, &body, vec![]).await;

        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let completed =
            wait_for_task_with_token(&context.pool, &token, task.id, &[TaskStatus::Succeeded])
                .await;
        assert_eq!(completed.status, TaskStatus::Succeeded);
    }

    #[rstest]
    #[actix_web::test]
    async fn test_import_accepts_unscoped_admin_service_account(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let owner_group = create_test_group(&context.pool).await;
        let admin_group = ensure_admin_group(&context.pool).await;
        let service_account =
            create_test_service_account(&context.pool, &owner_group, Some(context.admin_user.id))
                .await;
        admin_group
            .add_member_without_events(&context.pool, &service_account)
            .await
            .unwrap();
        let token = service_account_token(&context.pool, &service_account, None, None).await;
        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(true),
            mode: None,
            graph: ImportGraph::default(),
        };

        let resp =
            post_request_with_headers(&context.pool, &token, IMPORTS_ENDPOINT, &body, vec![]).await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let completed =
            wait_for_task_with_token(&context.pool, &token, task.id, &[TaskStatus::Succeeded])
                .await;

        assert_eq!(completed.status, TaskStatus::Succeeded);
    }

    #[rstest]
    #[actix_web::test]
    async fn test_scoped_administrator_cannot_create_collection(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let token = scoped_token(
            &context.pool,
            context.admin_user.id,
            &[Permissions::ReadCollection],
        )
        .await;
        let collection_name = context.scoped_name("scoped_admin_collection_create");
        let body = collection_import_request(
            collection_name.clone(),
            "scoped administrators cannot create collections",
            ImportMode {
                atomicity: Some(ImportAtomicity::Strict),
                collision_policy: Some(ImportCollisionPolicy::Abort),
                permission_policy: Some(ImportPermissionPolicy::Abort),
            },
        );

        let resp =
            post_request_with_headers(&context.pool, &token, IMPORTS_ENDPOINT, &body, vec![]).await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let completed =
            wait_for_task_with_token(&context.pool, &token, task.id, &[TaskStatus::Failed]).await;
        assert_eq!(completed.status, TaskStatus::Failed);

        let created = with_connection(&context.pool, async |conn| {
            collections
                .filter(crate::schema::collections::name.eq(&collection_name))
                .count()
                .get_result::<i64>(conn)
                .await
        })
        .await
        .unwrap();
        assert_eq!(created, 0);
    }

    async fn import_reader(context: &TestContext) -> String {
        scoped_token(
            &context.pool,
            context.admin_user.id,
            &[Permissions::ReadCollection],
        )
        .await
    }

    async fn submit_empty_import(context: &TestContext, token: &str, key: &str) -> TaskResponse {
        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(true),
            mode: None,
            graph: ImportGraph::default(),
        };
        let response = post_request_with_headers(
            &context.pool,
            token,
            IMPORTS_ENDPOINT,
            &body,
            vec![(
                actix_web::http::header::HeaderName::from_static("idempotency-key"),
                key.to_owned(),
            )],
        )
        .await;
        let response = assert_response_status(response, StatusCode::ACCEPTED).await;
        test::read_body_json(response).await
    }

    #[rstest]
    #[actix_web::test]
    async fn import_replay_redacts_details_outside_the_reader_scope(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let reader = import_reader(&context).await;
        let key = context.scoped_name("import_replay");
        let original = submit_empty_import(&context, &context.admin_token, &key).await;
        assert!(original.details.is_some());
        let replay = submit_empty_import(&context, &reader, &key).await;
        assert_eq!(replay.id, original.id);
        assert!(replay.details.is_none());
    }

    #[rstest]
    #[actix_web::test]
    async fn import_filters_page_and_count_only_scope_visible_details(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let reader = import_reader(&context).await;
        let visible = submit_empty_import(&context, &reader, "visible").await;
        submit_empty_import(&context, &context.admin_token, "hidden").await;
        let response = get_request(
            &context.pool,
            &reader,
            "/api/v1/tasks?kind=import&import_dry_run=true&sort=id.desc&limit=1&include_total=true",
        )
        .await;
        let response = assert_response_status(response, StatusCode::OK).await;
        assert_eq!(
            header_value(&response, TOTAL_COUNT_HEADER).as_deref(),
            Some("1")
        );
        assert!(header_value(&response, NEXT_CURSOR_HEADER).is_none());
        let page: Vec<TaskResponse> = test::read_body_json(response).await;
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].id, visible.id);
        assert!(page[0].details.is_some());
    }

    #[rstest]
    #[case::unscoped_submission(false, StatusCode::FORBIDDEN)]
    #[case::matching_scope(true, StatusCode::OK)]
    #[actix_web::test]
    async fn retained_import_results_check_the_submitting_scope(
        #[future(awt)] test_context: TestContext,
        #[case] submitted_scoped: bool,
        #[case] expected: StatusCode,
    ) {
        let context = test_context;
        let reader = import_reader(&context).await;
        let submitter = if submitted_scoped {
            &reader
        } else {
            &context.admin_token
        };
        let task = submit_empty_import(&context, submitter, "retained").await;
        wait_for_task_with_token(&context.pool, submitter, task.id, &[TaskStatus::Succeeded]).await;
        let url = format!("{IMPORTS_ENDPOINT}/{}/results", task.id);
        let response = get_request(&context.pool, &reader, &url).await;
        let _ = assert_response_status(response, expected).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_task_and_import_endpoints_forbid_non_owner_access(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let body = ImportRequest {
            version: CURRENT_IMPORT_VERSION,
            dry_run: Some(true),
            mode: None,
            graph: ImportGraph {
                collections: vec![ImportCollectionInput {
                    ref_: Some("collection:private".to_string()),
                    name: context.scoped_name("private_task_collection"),
                    description: "private".to_string(),
                    condition: None,
                    timestamps: None,
                    parent_collection_ref: None,
                    parent_collection_key: None,
                }],
                ..ImportGraph::default()
            },
        };

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            IMPORTS_ENDPOINT,
            &body,
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        for endpoint in [
            format!("/api/v1/tasks/{}", task.id),
            format!("/api/v1/tasks/{}/events", task.id),
            format!("/api/v1/imports/{}", task.id),
            format!("/api/v1/imports/{}/results", task.id),
        ] {
            let resp = get_request(&context.pool, &context.normal_token, &endpoint).await;
            assert_response_status(resp, StatusCode::NOT_FOUND).await;
        }
    }
}
