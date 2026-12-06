#[cfg(test)]
mod tests {
    use actix_rt::time::sleep;
    use actix_web::{
        http::{StatusCode, header},
        test,
    };
    use hubuum_domain::RelationLabel;
    use hubuum_domain::{ClassId, ClassRelationId, TemplateAlias};
    use rstest::rstest;
    use std::time::Duration;

    use crate::models::{
        CollectionID, ExportContentType, ExportJsonResponse, ExportRelationContext, ExportRequest,
        ExportScope, ExportScopeKind, ExportTaskOutputStatus, ExportTemplate, ExportTemplateID,
        ExportTemplateKind, HubuumClass, HubuumClassRelation, HubuumObjectRelation,
        NewExportTemplate, NewHubuumClass, NewHubuumClassRelation, NewHubuumObject,
        NewHubuumObjectRelation, Permissions, TaskEventResponse, TaskKind, TaskResponse,
        TaskStatus, TokenResourceScope, UpdateExportTemplate,
    };
    use crate::tests::api_operations::{
        get_request, get_request_with_headers, post_request_with_headers,
    };
    use crate::tests::asserts::{assert_response_status, header_value};
    use crate::tests::{
        TestContext, TestMutex, cleanup_test_classes as cleanup, create_test_classes,
        create_test_group, create_test_service_account, create_test_user, ensure_admin_group,
        lock_test_mutex, resource_scoped_token, scoped_token, service_account_token, test_context,
        test_mutex,
    };
    use crate::traits::{CanSave, CanUpdate};
    use hubuum_storage_core::TaskExecutionStorage;
    use hubuum_storage_postgres::{PostgresStorage, capture_queries};
    const EXPORTS_ENDPOINT: &str = "/api/v1/exports";

    /// Serializes only the two tests that contend over the process-wide set of expired export
    /// outputs: one runs the global `purge_expired_export_outputs`, the other needs its expired
    /// row to survive until it has queried it. They cannot safely interleave; every other test in
    /// the suite remains free to run in parallel.
    static EXPIRED_OUTPUT_PURGE_LOCK: TestMutex = test_mutex();

    #[derive(Clone, Copy)]
    enum DownloadResourceBoundary {
        Same,
        Broader,
        OtherCollection,
        Unscoped,
    }

    #[rstest]
    #[case::unscoped_artifact(
        false,
        DownloadResourceBoundary::OtherCollection,
        StatusCode::FORBIDDEN
    )]
    #[case::different_scope(true, DownloadResourceBoundary::OtherCollection, StatusCode::FORBIDDEN)]
    #[case::same_scope(true, DownloadResourceBoundary::Same, StatusCode::OK)]
    #[case::broader_scope(true, DownloadResourceBoundary::Broader, StatusCode::OK)]
    #[case::unscoped_reader(true, DownloadResourceBoundary::Unscoped, StatusCode::OK)]
    #[actix_web::test]
    async fn export_download_enforces_resource_boundary(
        #[future(awt)] test_context: TestContext,
        #[case] scoped_submission: bool,
        #[case] reader: DownloadResourceBoundary,
        #[case] expected: StatusCode,
    ) {
        let context = test_context;
        let exported = context.collection_fixture("export_download_source").await;
        let other = context.collection_fixture("export_download_other").await;
        for fixture in [&exported, &other] {
            fixture
                .owner_group
                .add_member_without_events(&context.pool, &context.normal_user)
                .await
                .unwrap();
        }
        let resource = |id| TokenResourceScope::Collection(CollectionID::new(id).unwrap());
        let submitter = if scoped_submission {
            resource_scoped_token(
                &context.pool,
                context.normal_user.id,
                vec![resource(exported.collection.id)],
            )
            .await
        } else {
            context.normal_token.clone()
        };
        let reader = match reader {
            DownloadResourceBoundary::Unscoped => context.normal_token.clone(),
            boundary => {
                let resources = match boundary {
                    DownloadResourceBoundary::Same => vec![resource(exported.collection.id)],
                    DownloadResourceBoundary::Broader => vec![
                        resource(exported.collection.id),
                        resource(other.collection.id),
                    ],
                    DownloadResourceBoundary::OtherCollection => {
                        vec![resource(other.collection.id)]
                    }
                    DownloadResourceBoundary::Unscoped => unreachable!(),
                };
                resource_scoped_token(&context.pool, context.normal_user.id, resources).await
            }
        };
        let response = post_request_with_headers(
            &context.pool, &submitter, EXPORTS_ENDPOINT,
            &serde_json::json!({"scope": {"kind": "collections"}, "query": format!("id={}", exported.collection.id)}), vec![],
        ).await;
        let response = assert_response_status(response, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(response).await;
        wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        let response = get_request(
            &context.pool,
            &reader,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let response = assert_response_status(response, expected).await;
        if expected == StatusCode::OK {
            let output: ExportJsonResponse = test::read_body_json(response).await;
            assert_eq!(
                output
                    .items
                    .iter()
                    .map(|item| item["id"].clone())
                    .collect::<Vec<_>>(),
                vec![serde_json::json!(exported.collection.id)]
            );
        }
        exported.cleanup().await.unwrap();
        other.cleanup().await.unwrap();
    }

    #[rstest]
    #[case::unscoped_artifact(false, false, StatusCode::FORBIDDEN)]
    #[case::narrower_permissions(true, false, StatusCode::FORBIDDEN)]
    #[case::matching_permissions(true, true, StatusCode::OK)]
    #[actix_web::test]
    async fn export_download_requires_object_read_boundary(
        #[future(awt)] test_context: TestContext,
        #[case] scoped_submission: bool,
        #[case] reader_can_read_objects: bool,
        #[case] expected: StatusCode,
        #[values(false, true)] templated: bool,
    ) {
        let context = test_context;
        let fixture = context
            .collection_fixture("export_download_permissions")
            .await;
        fixture
            .owner_group
            .add_member_without_events(&context.pool, &context.normal_user)
            .await
            .unwrap();
        let class = create_named_class(
            &context.pool,
            fixture.collection.id,
            &context.scoped_name("download_class"),
        )
        .await;
        let _ = create_export_objects(&context.pool, &class).await;
        let permissions = [
            Permissions::ReadClass,
            Permissions::ReadObject,
            Permissions::ReadTemplate,
        ];
        let submitter = if scoped_submission {
            scoped_token(&context.pool, context.normal_user.id, &permissions).await
        } else {
            context.normal_token.clone()
        };
        let reader = scoped_token(
            &context.pool,
            context.normal_user.id,
            if reader_can_read_objects {
                &permissions
            } else {
                &[Permissions::ReadClass, Permissions::ReadTemplate]
            },
        )
        .await;
        let (endpoint, body) = if templated {
            let template_id = create_template(
                &context.pool,
                fixture.collection.id,
                class.id,
                ExportScopeKind::ObjectsInClass,
                &context.scoped_name("download_template"),
                ExportContentType::TextPlain,
                "{% for item in items %}{{ item.data.hostname }}\n{% endfor %}",
            )
            .await;
            (
                format!("/api/v1/export-templates/{template_id}/exports"),
                serde_json::json!({}),
            )
        } else {
            (
                EXPORTS_ENDPOINT.to_string(),
                serde_json::json!({"scope": {"kind": "objects_in_class", "class_id": class.id}}),
            )
        };
        let response =
            post_request_with_headers(&context.pool, &submitter, &endpoint, &body, vec![]).await;
        let response = assert_response_status(response, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(response).await;
        wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        let response = get_request(
            &context.pool,
            &reader,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        assert_response_status(response, expected).await;
        fixture.cleanup().await.unwrap();
    }

    #[derive(Clone, Copy)]
    enum ExportCaller {
        NonAdmin,
        ScopedAdmin,
    }

    #[rstest]
    #[case::non_admin(ExportCaller::NonAdmin)]
    #[case::scoped_admin(ExportCaller::ScopedAdmin)]
    #[actix_web::test]
    async fn test_export_submission_accepts_normal_and_scoped_callers(
        #[future(awt)] test_context: TestContext,
        #[case] caller: ExportCaller,
    ) {
        let context = test_context;
        let token = match caller {
            ExportCaller::NonAdmin => context.normal_token.clone(),
            ExportCaller::ScopedAdmin => {
                scoped_token(
                    &context.pool,
                    context.admin_user.id,
                    &[Permissions::ReadCollection],
                )
                .await
            }
        };
        let body = collection_export_request();

        let resp =
            post_request_with_headers(&context.pool, &token, EXPORTS_ENDPOINT, &body, vec![]).await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let completed =
            wait_for_task_with_token(&context.pool, &token, task.id, &[TaskStatus::Succeeded])
                .await;
        assert_eq!(completed.status, TaskStatus::Succeeded);
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_worker_enforces_persisted_resource_scope(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let visible = context.collection_fixture("scoped_export_visible").await;
        let hidden = context.collection_fixture("scoped_export_hidden").await;
        for fixture in [&visible, &hidden] {
            fixture
                .owner_group
                .add_member_without_events(&context.pool, &context.normal_user)
                .await
                .unwrap();
        }
        let token = resource_scoped_token(
            &context.pool,
            context.normal_user.id,
            vec![TokenResourceScope::Collection(
                CollectionID::new(visible.collection.id).unwrap(),
            )],
        )
        .await;

        let resp = post_request_with_headers(
            &context.pool,
            &token,
            EXPORTS_ENDPOINT,
            &collection_export_request(),
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let completed =
            wait_for_task_with_token(&context.pool, &token, task.id, &[TaskStatus::Succeeded])
                .await;
        assert_eq!(completed.status, TaskStatus::Succeeded);

        let output = get_request(
            &context.pool,
            &token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output = assert_response_status(output, StatusCode::OK).await;
        let output: ExportJsonResponse = test::read_body_json(output).await;
        let exported_ids = output
            .items
            .iter()
            .filter_map(|item| item["id"].as_i64())
            .collect::<Vec<_>>();
        assert_eq!(exported_ids, vec![i64::from(visible.collection.id)]);
    }

    #[rstest]
    #[case::zero_class_id(ExportScopeKind::ObjectsInClass, Some(0), None)]
    #[case::negative_class_id(ExportScopeKind::ObjectsInClass, Some(-1), None)]
    #[case::zero_object_id(ExportScopeKind::RelatedObjects, Some(1), Some(0))]
    #[actix_web::test]
    async fn test_export_rejects_non_positive_scope_ids(
        #[future(awt)] test_context: TestContext,
        #[case] kind: ExportScopeKind,
        #[case] class_id: Option<i32>,
        #[case] object_id: Option<i32>,
    ) {
        let context = test_context;
        let body = ExportRequest {
            scope: ExportScope {
                kind,
                class_id,
                object_id,
            },
            query: None,
            missing_data_policy: None,
            limits: None,
            include: None,
            relation_context: None,
        };

        let response = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            EXPORTS_ENDPOINT,
            &body,
            vec![],
        )
        .await;

        assert_response_status(response, StatusCode::BAD_REQUEST).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_accepts_unscoped_admin_service_account(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let fixture = context
            .collection_fixture("unscoped_admin_service_account_export")
            .await;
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
        let mut body = collection_export_request();
        body.query = Some(format!("name__equals={}", fixture.collection.name));

        let resp =
            post_request_with_headers(&context.pool, &token, EXPORTS_ENDPOINT, &body, vec![]).await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let completed = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        assert_eq!(completed.status, TaskStatus::Succeeded);
    }

    fn collection_export_request() -> ExportRequest {
        ExportRequest {
            scope: ExportScope {
                kind: ExportScopeKind::Collections,
                class_id: None,
                object_id: None,
            },
            query: None,
            missing_data_policy: None,
            limits: None,
            include: None,
            relation_context: None,
        }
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
        let mut last_task = None;
        for _ in 0..crate::tests::task_poll_attempts() {
            let resp = get_request(pool, token, &format!("/api/v1/tasks/{task_id}")).await;
            let resp = assert_response_status(resp, StatusCode::OK).await;
            let task: TaskResponse = test::read_body_json(resp).await;
            if matches!(
                task.status,
                TaskStatus::Succeeded | TaskStatus::Failed | TaskStatus::Cancelled
            ) && !expected_terminal_statuses.contains(&task.status)
            {
                panic!(
                    "Task {task_id} reached terminal status {:?} with summary {:?}",
                    task.status, task.summary
                );
            }
            if expected_terminal_statuses.contains(&task.status) {
                return task;
            }
            last_task = Some(task);
            sleep(Duration::from_millis(100)).await;
        }

        panic!(
            "Task {task_id} did not reach a terminal status in time; last observed state: {:?}",
            last_task.as_ref().map(|task| (&task.status, &task.summary))
        );
    }

    async fn create_export_objects(
        pool: &hubuum_storage_postgres::PostgresPool,
        class: &HubuumClass,
    ) -> Vec<crate::models::HubuumObject> {
        let objects = vec![
            NewHubuumObject {
                name: "export-app-01".to_string(),
                description: "App server".to_string(),
                collection_id: class.collection_id,
                hubuum_class_id: class.id,
                data: serde_json::json!({"hostname": "export-app-01", "owner": "alice"}),
            },
            NewHubuumObject {
                name: "export-db-01".to_string(),
                description: "Database server".to_string(),
                collection_id: class.collection_id,
                hubuum_class_id: class.id,
                data: serde_json::json!({"hostname": "export-db-01", "owner": "bob"}),
            },
        ];

        let mut created = Vec::new();
        for object in objects {
            created.push(object.save_without_events(pool).await.unwrap());
        }
        created
    }

    async fn create_class_relation(
        pool: &hubuum_storage_postgres::PostgresPool,
        from_class_id: i32,
        to_class_id: i32,
    ) -> HubuumClassRelation {
        NewHubuumClassRelation {
            from_hubuum_class_id: ClassId::new(from_class_id).unwrap(),
            to_hubuum_class_id: ClassId::new(to_class_id).unwrap(),
            forward_label: None,
            reverse_label: None,
            forward_template_alias: None,
            reverse_template_alias: None,
            from_max_relations: None,
            to_max_relations: None,
        }
        .save_without_events(pool)
        .await
        .unwrap()
    }

    async fn create_named_class(
        pool: &hubuum_storage_postgres::PostgresPool,
        collection_id: i32,
        name: &str,
    ) -> HubuumClass {
        NewHubuumClass {
            name: name.to_string(),
            description: format!("{name} description"),
            collection_id,
            json_schema: None,
            validate_schema: Some(false),
        }
        .save_without_events(pool)
        .await
        .unwrap()
    }

    async fn create_object_relation(
        pool: &hubuum_storage_postgres::PostgresPool,
        from_object_id: i32,
        to_object_id: i32,
        class_relation_id: ClassRelationId,
    ) -> HubuumObjectRelation {
        NewHubuumObjectRelation {
            from_hubuum_object_id: from_object_id,
            to_hubuum_object_id: to_object_id,
            class_relation_id: class_relation_id.id(),
        }
        .save_without_events(pool)
        .await
        .unwrap()
    }

    async fn create_template(
        pool: &hubuum_storage_postgres::PostgresPool,
        collection_id: i32,
        class_id: i32,
        scope_kind: ExportScopeKind,
        name: &str,
        content_type: ExportContentType,
        template: &str,
    ) -> i32 {
        let template = NewExportTemplate {
            collection_id,
            name: name.to_string(),
            description: "export template".to_string(),
            content_type,
            template: template.to_string(),
            kind: ExportTemplateKind::Export,
            scope_kind: Some(scope_kind),
            class_id: Some(class_id),
            default_query: None,
            include: None,
            relation_context: None,
            default_missing_data_policy: None,
            default_limits: None,
        }
        .save_without_events(pool)
        .await
        .unwrap();

        template.id
    }

    fn empty_update_template_payload() -> UpdateExportTemplate {
        UpdateExportTemplate {
            collection_id: None,
            name: None,
            description: None,
            template: None,
            kind: None,
            scope_kind: None,
            class_id: None,
            default_query: None,
            include: None,
            relation_context: None,
            default_missing_data_policy: None,
            default_limits: None,
        }
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_submission_returns_task_and_json_output_is_refetchable(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_async_json").await;
        let class = classes[0].clone();
        let created_objects = create_export_objects(&context.pool, &class).await;

        let body = ExportRequest {
            scope: ExportScope {
                kind: ExportScopeKind::ObjectsInClass,
                class_id: Some(class.id),
                object_id: None,
            },
            query: Some("name__contains=export-&sort=name".to_string()),
            missing_data_policy: None,
            limits: None,
            include: None,
            relation_context: None,
        };

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            EXPORTS_ENDPOINT,
            &body,
            vec![(
                header::HeaderName::from_static("idempotency-key"),
                context.scoped_name("export-json-idempotency"),
            )],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let location = header_value(&resp, "Location");
        let task: TaskResponse = test::read_body_json(resp).await;

        assert_eq!(location, Some(format!("/api/v1/tasks/{}", task.id)));
        assert_eq!(task.kind, TaskKind::Export);
        assert!(task.links.export.is_some());
        assert!(task.links.export_output.is_some());
        assert!(
            task.details
                .as_ref()
                .and_then(|details| details.as_export())
                .is_some()
        );

        let completed = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        assert_eq!(completed.status, TaskStatus::Succeeded);
        assert!(completed.request_redacted_at.is_some());

        let resp = get_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
            vec![
                (header::RANGE, "bytes=1-2".into()),
                (header::ACCEPT_ENCODING, "gzip".into()),
            ],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        assert!(header_value(&resp, "Content-Range").is_none());
        let bytes = super::super::read_verified_output(resp).await;
        let export: ExportJsonResponse = serde_json::from_slice(&bytes).unwrap();

        assert_eq!(export.meta.count, created_objects.len());
        assert_eq!(export.meta.scope.kind, ExportScopeKind::ObjectsInClass);
        assert_eq!(export.meta.content_type, ExportContentType::ApplicationJson);
        assert_eq!(export.items.len(), 2);
        assert_eq!(export.items[0]["name"], "export-app-01");
        assert_eq!(export.items[1]["name"], "export-db-01");

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_json_output_includes_bounded_related_objects(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let collection = context
            .collection_fixture("export_json_related_include")
            .await;
        let host_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("Host"),
        )
        .await;
        let room_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("Room"),
        )
        .await;
        let host = NewHubuumObject {
            name: "host-include-01".to_string(),
            description: "host".to_string(),
            collection_id: collection.collection.id,
            hubuum_class_id: host_class.id,
            data: serde_json::json!({}),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let room = NewHubuumObject {
            name: "room-include-101".to_string(),
            description: "room".to_string(),
            collection_id: collection.collection.id,
            hubuum_class_id: room_class.id,
            data: serde_json::json!({}),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let class_relation =
            create_class_relation(&context.pool, host_class.id, room_class.id).await;
        let _ = create_object_relation(&context.pool, host.id, room.id, class_relation.id).await;

        let body = serde_json::json!({
            "scope": {
                "kind": "objects_in_class",
                "class_id": host_class.id
            },
            "query": "name=host-include-01",
            "include": {
                "related_objects": {
                    "rooms": {
                        "class_id": room_class.id,
                        "class_relation_id": class_relation.id,
                        "direction": "outgoing",
                        "sort": "name",
                        "max_depth": 1,
                        "limit": 5
                    }
                }
            }
        });

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            EXPORTS_ENDPOINT,
            &body,
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output = assert_response_status(output, StatusCode::OK).await;
        let export: ExportJsonResponse = test::read_body_json(output).await;

        assert_eq!(export.items.len(), 1);
        assert_eq!(
            export.items[0]["related"]["rooms"][0]["name"],
            "room-include-101"
        );
        assert_eq!(
            export.items[0]["related"]["rooms"][0]["path"],
            serde_json::json!([host.id, room.id])
        );

        collection.cleanup().await.unwrap();
    }

    #[rstest]
    #[actix_web::test]
    async fn template_export_worker_renders_a_same_collection_fragment(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_worker_fragment").await;
        let class = &classes[0];
        NewExportTemplate {
            collection_id: class.collection_id,
            name: "footer.txt".into(),
            description: String::new(),
            content_type: ExportContentType::TextPlain,
            template: "from the collection fragment".into(),
            kind: ExportTemplateKind::Fragment,
            scope_kind: None,
            class_id: None,
            default_query: None,
            include: None,
            relation_context: None,
            default_missing_data_policy: None,
            default_limits: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let template = create_template(
            &context.pool,
            class.collection_id,
            class.id,
            ExportScopeKind::ObjectsInClass,
            "with-footer",
            ExportContentType::TextPlain,
            r#"{% include "footer.txt" %}"#,
        )
        .await;
        let accepted = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{template}/exports"),
            &serde_json::json!({}),
            vec![],
        )
        .await;
        let task: TaskResponse =
            test::read_body_json(assert_response_status(accepted, StatusCode::ACCEPTED).await)
                .await;
        wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let bytes = test::read_body(assert_response_status(output, StatusCode::OK).await).await;
        assert_eq!(&bytes[..], b"from the collection fragment");
        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_output_stays_stable_after_template_and_data_changes(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_output_stable").await;
        let class = classes[0].clone();
        let _ = create_export_objects(&context.pool, &class).await;
        let template_id = create_template(
            &context.pool,
            class.collection_id,
            class.id,
            ExportScopeKind::ObjectsInClass,
            "stable-template",
            ExportContentType::TextPlain,
            "{% for item in items %}{{ item.name }}={{ item.data.owner }}\n{% endfor %}",
        )
        .await;

        let body = serde_json::json!({
            "query": "name__contains=export-&sort=name"
        });

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{template_id}/exports"),
            &body,
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;

        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        let first_output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let first_output = assert_response_status(first_output, StatusCode::OK).await;
        let first_body = String::from_utf8(test::read_body(first_output).await.to_vec()).unwrap();
        assert_eq!(first_body, "export-app-01=alice\nexport-db-01=bob\n");

        UpdateExportTemplate {
            collection_id: None,
            name: None,
            description: None,
            template: Some("changed output".to_string()),
            ..empty_update_template_payload()
        }
        .update_without_events(&context.pool, ExportTemplateID::new(template_id).unwrap())
        .await
        .unwrap();

        let _ = NewHubuumObject {
            name: "export-cache-01".to_string(),
            description: "new object".to_string(),
            collection_id: class.collection_id,
            hubuum_class_id: class.id,
            data: serde_json::json!({"hostname": "export-cache-01", "owner": "carol"}),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let second_output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let second_output = assert_response_status(second_output, StatusCode::OK).await;
        let second_body = String::from_utf8(test::read_body(second_output).await.to_vec()).unwrap();

        assert_eq!(second_body, first_body);

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_run_related_objects_template_requires_object_id(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_run_requires_object").await;
        let class = classes[0].clone();
        let template_id = create_template(
            &context.pool,
            class.collection_id,
            class.id,
            ExportScopeKind::RelatedObjects,
            "needs-object-id",
            ExportContentType::TextPlain,
            "{% for item in items %}{{ item.name }}{% endfor %}",
        )
        .await;

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{template_id}/exports"),
            &serde_json::json!({}),
            vec![],
        )
        .await;
        assert_response_status(resp, StatusCode::BAD_REQUEST).await;

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_run_objects_in_class_template_rejects_object_id(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_run_rejects_object").await;
        let class = classes[0].clone();
        let template_id = create_template(
            &context.pool,
            class.collection_id,
            class.id,
            ExportScopeKind::ObjectsInClass,
            "rejects-object-id",
            ExportContentType::TextPlain,
            "{% for item in items %}{{ item.name }}{% endfor %}",
        )
        .await;

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{template_id}/exports"),
            &serde_json::json!({ "object_id": 1 }),
            vec![],
        )
        .await;
        assert_response_status(resp, StatusCode::BAD_REQUEST).await;

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn template_submission_reads_only_the_run_projection(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_run_projection").await;
        let class = &classes[0];
        let template_id = create_template(
            &context.pool,
            class.collection_id,
            class.id,
            ExportScopeKind::ObjectsInClass,
            "projection",
            ExportContentType::TextPlain,
            "rendered by the worker",
        )
        .await;
        let (resp, queries) = capture_queries(post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{template_id}/exports"),
            &serde_json::json!({}),
            vec![],
        ))
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        cleanup(&classes).await;

        // Task evidence can fetch the template's identity separately. Inspect every
        // template query issued by the request, including that evidence read.
        assert_eq!(
            queries.queries_matching("hubuum_export_template_run_source_bytes"),
            1
        );
        for query in queries.query_counts().keys() {
            if query.contains("hubuum_export_template_run_source_bytes") {
                assert!(query.contains("t.default_query"), "{query}");
                for excluded in ["t.template", "t.description", "t.content_type", "t.*"] {
                    assert!(!query.contains(excluded), "{query}");
                }
            } else if let Some((columns, _)) = query.split_once(r#" FROM "export_templates""#) {
                assert!(!columns.contains('*'), "{columns}");
                for column in ["template", "description", "content_type", "default_query"] {
                    assert!(!columns.contains(&format!(r#""{column}""#)), "{columns}");
                }
            }
        }
    }

    #[rstest]
    #[actix_web::test]
    async fn test_run_template_uses_default_query_and_runtime_override(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_run_default_query").await;
        let class = classes[0].clone();
        let _ = create_export_objects(&context.pool, &class).await;

        // Template carries a default query that selects only the "app" host.
        let template = NewExportTemplate {
            collection_id: class.collection_id,
            name: "export.default-query".to_string(),
            description: "default query export".to_string(),
            content_type: ExportContentType::TextPlain,
            template: "{% for item in items %}{{ item.name }}\n{% endfor %}".to_string(),
            kind: ExportTemplateKind::Export,
            scope_kind: Some(ExportScopeKind::ObjectsInClass),
            class_id: Some(class.id),
            default_query: Some("name__contains=app-&sort=name".to_string()),
            include: None,
            relation_context: None,
            default_missing_data_policy: None,
            default_limits: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        // An empty run body falls back to the template's default query.
        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{}/exports", template.id),
            &serde_json::json!({}),
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output = assert_response_status(output, StatusCode::OK).await;
        let body = String::from_utf8(test::read_body(output).await.to_vec()).unwrap();
        assert_eq!(body, "export-app-01\n");

        // A runtime query overrides the template default entirely.
        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{}/exports", template.id),
            &serde_json::json!({ "query": "name__contains=db-&sort=name" }),
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output = assert_response_status(output, StatusCode::OK).await;
        let body = String::from_utf8(test::read_body(output).await.to_vec()).unwrap();
        assert_eq!(body, "export-db-01\n");

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_run_template_csv_output_end_to_end(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_run_csv").await;
        let class = classes[0].clone();
        let _ = create_export_objects(&context.pool, &class).await;
        let template_id = create_template(
            &context.pool,
            class.collection_id,
            class.id,
            ExportScopeKind::ObjectsInClass,
            "export.csv",
            ExportContentType::TextCsv,
            "host,owner\n{% for item in items %}{{ item.name|csv_cell }},{{ item.data.owner|csv_cell }}\n{% endfor %}",
        )
        .await;

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{template_id}/exports"),
            &serde_json::json!({ "query": "sort=name" }),
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output = assert_response_status(output, StatusCode::OK).await;
        let content_type = header_value(&output, header::CONTENT_TYPE.as_str()).unwrap_or_default();
        assert!(
            content_type.starts_with("text/csv"),
            "expected text/csv output, got {content_type}"
        );
        let body = String::from_utf8(test::read_body(output).await.to_vec()).unwrap();
        assert_eq!(body, "host,owner\nexport-app-01,alice\nexport-db-01,bob\n");

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_run_collections_scope_template(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_collection_scope").await;
        let collection_name = classes.collection.collection.name.clone();

        let template = NewExportTemplate {
            collection_id: classes[0].collection_id,
            name: "export.collections".to_string(),
            description: "collection listing".to_string(),
            content_type: ExportContentType::TextPlain,
            template: "{% for item in items %}{{ item.name }}\n{% endfor %}".to_string(),
            kind: ExportTemplateKind::Export,
            scope_kind: Some(ExportScopeKind::Collections),
            class_id: None,
            default_query: Some(format!("name__equals={collection_name}")),
            include: None,
            relation_context: None,
            default_missing_data_policy: None,
            default_limits: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{}/exports", template.id),
            &serde_json::json!({}),
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output = assert_response_status(output, StatusCode::OK).await;
        let body = String::from_utf8(test::read_body(output).await.to_vec()).unwrap();
        assert_eq!(body, format!("{collection_name}\n"));

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_run_classes_scope_template(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_cls_scope").await;

        let template = NewExportTemplate {
            collection_id: classes[0].collection_id,
            name: "export.classes".to_string(),
            description: "class listing".to_string(),
            content_type: ExportContentType::TextPlain,
            template: "{% for item in items %}{{ item.name }}\n{% endfor %}".to_string(),
            kind: ExportTemplateKind::Export,
            scope_kind: Some(ExportScopeKind::Classes),
            class_id: None,
            default_query: Some("name__contains=export_cls_scope_api_class_&sort=name".to_string()),
            include: None,
            relation_context: None,
            default_missing_data_policy: None,
            default_limits: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{}/exports", template.id),
            &serde_json::json!({}),
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output = assert_response_status(output, StatusCode::OK).await;
        let body = String::from_utf8(test::read_body(output).await.to_vec()).unwrap();
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), classes.len());
        assert!(body.contains(&classes[0].name));

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_run_class_relations_scope_template(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_rel_scope").await;
        let relation = create_class_relation(&context.pool, classes[0].id, classes[1].id).await;

        let template = NewExportTemplate {
                collection_id: classes[0].collection_id,
                name: "export.class-relations".to_string(),
                description: "class relation listing".to_string(),
                content_type: ExportContentType::TextPlain,
                template:
                    "{% for item in items %}[{{ item.from_hubuum_class_id }}->{{ item.to_hubuum_class_id }}]{% endfor %}"
                        .to_string(),
                kind: ExportTemplateKind::Export,
                scope_kind: Some(ExportScopeKind::ClassRelations),
                class_id: None,
                default_query: None,
                include: None,
                relation_context: None,
                default_missing_data_policy: None,
                default_limits: None,
            }
.save_without_events(&context.pool)
        .await
        .unwrap();

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{}/exports", template.id),
            &serde_json::json!({ "limits": { "max_items": 1000 } }),
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output = assert_response_status(output, StatusCode::OK).await;
        let body = String::from_utf8(test::read_body(output).await.to_vec()).unwrap();
        assert!(
            body.contains(&format!(
                "[{}->{}]",
                relation.from_hubuum_class_id, relation.to_hubuum_class_id
            )),
            "expected relation marker in output, got: {body}"
        );

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_run_collection_scope_template_rejects_object_id(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_collection_object_id").await;

        let template = NewExportTemplate {
            collection_id: classes[0].collection_id,
            name: "export.collections-no-object".to_string(),
            description: "collection listing".to_string(),
            content_type: ExportContentType::TextPlain,
            template: "{% for item in items %}{{ item.name }}{% endfor %}".to_string(),
            kind: ExportTemplateKind::Export,
            scope_kind: Some(ExportScopeKind::Collections),
            class_id: None,
            default_query: None,
            include: None,
            relation_context: None,
            default_missing_data_policy: None,
            default_limits: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{}/exports", template.id),
            &serde_json::json!({ "object_id": 1 }),
            vec![],
        )
        .await;
        assert_response_status(resp, StatusCode::BAD_REQUEST).await;

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_output_counts_template_missing_value_warnings(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_warning_count").await;
        let class = classes[0].clone();
        let _ = create_export_objects(&context.pool, &class).await;
        let template_id = create_template(
            &context.pool,
            class.collection_id,
            class.id,
            ExportScopeKind::ObjectsInClass,
            "warning-template",
            ExportContentType::TextPlain,
            "{% for item in items %}{{ item.name }}={{ item.data.primary_contact }}\n{% endfor %}",
        )
        .await;

        let body = serde_json::json!({
            "query": "sort=name",
            "missing_data_policy": "omit"
        });

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{template_id}/exports"),
            &body,
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;

        let completed = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        assert_eq!(completed.status, TaskStatus::Succeeded);

        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output = assert_response_status(output, StatusCode::OK).await;
        assert_eq!(
            header_value(&output, "X-Hubuum-Export-Warnings"),
            Some("1".to_string())
        );
        let body =
            String::from_utf8(super::super::read_verified_output(output).await.to_vec()).unwrap();
        assert_eq!(body, "export-app-01=\nexport-db-01=\n");

        let projection = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}", task.id),
        )
        .await;
        let projection = assert_response_status(projection, StatusCode::OK).await;
        let projection: TaskResponse = test::read_body_json(projection).await;
        let details = projection
            .details
            .as_ref()
            .and_then(|details| details.as_export())
            .expect("export details");
        match details.state() {
            ExportTaskOutputStatus::Available {
                template_name,
                content_type,
                warning_count,
                truncated,
                ..
            } => {
                assert_eq!(template_name, Some("warning-template"));
                assert_eq!(content_type, ExportContentType::TextPlain.as_mime());
                assert_eq!(warning_count, 1);
                assert!(!truncated);
            }
            state => panic!("expected available export details, got {state:?}"),
        }

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_idempotency_returns_same_task(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_same_task").await;
        let class = classes[0].clone();
        let _ = create_export_objects(&context.pool, &class).await;
        let idempotency_key = context.scoped_name("same-task");

        let body = ExportRequest {
            scope: ExportScope {
                kind: ExportScopeKind::ObjectsInClass,
                class_id: Some(class.id),
                object_id: None,
            },
            query: Some("sort=name".to_string()),
            missing_data_policy: None,
            limits: None,
            include: None,
            relation_context: None,
        };

        let first = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            EXPORTS_ENDPOINT,
            &body,
            vec![(
                header::HeaderName::from_static("idempotency-key"),
                idempotency_key.clone(),
            )],
        )
        .await;
        let first = assert_response_status(first, StatusCode::ACCEPTED).await;
        let first_task: TaskResponse = test::read_body_json(first).await;

        let second = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            EXPORTS_ENDPOINT,
            &body,
            vec![(
                header::HeaderName::from_static("idempotency-key"),
                idempotency_key,
            )],
        )
        .await;
        let second = assert_response_status(second, StatusCode::ACCEPTED).await;
        let second_task: TaskResponse = test::read_body_json(second).await;

        assert_eq!(first_task.id, second_task.id);

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_idempotency_conflicts_for_non_export_task_or_changed_payload(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let export_key = context.scoped_name("foreign-task-idempotency");
        let export_task = crate::test_support::create_persisted_test_task(
            context.pool.get_ref(),
            crate::test_support::persisted_test_task_request(
                TaskKind::Import,
                TaskStatus::Queued,
                context.admin_user.id,
            )
            .expect("foreign task request must be valid")
            .idempotency_key(Some(export_key.clone()))
            .request_hash(Some(context.scoped_name("foreign-task-hash")))
            .progress(
                hubuum_storage_core::StorageTaskProgress::try_new(1, 0, 0, 0)
                    .expect("non-negative progress should be valid"),
            ),
        )
        .await
        .expect("foreign task should be persisted");

        let classes = create_test_classes(&context, "export_conflict").await;
        let class = classes[0].clone();

        let body = ExportRequest {
            scope: ExportScope {
                kind: ExportScopeKind::ObjectsInClass,
                class_id: Some(class.id),
                object_id: None,
            },
            query: Some("sort=name".to_string()),
            missing_data_policy: None,
            limits: None,
            include: None,
            relation_context: None,
        };

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            EXPORTS_ENDPOINT,
            &body,
            vec![(
                header::HeaderName::from_static("idempotency-key"),
                export_key,
            )],
        )
        .await;
        assert_response_status(resp, StatusCode::CONFLICT).await;

        let reused = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/tasks/{}", export_task.id),
        )
        .await;
        assert_response_status(reused, StatusCode::OK).await;

        let export_idempotency = context.scoped_name("export-task-idempotency");
        let first = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            EXPORTS_ENDPOINT,
            &body,
            vec![(
                header::HeaderName::from_static("idempotency-key"),
                export_idempotency.clone(),
            )],
        )
        .await;
        let first = assert_response_status(first, StatusCode::ACCEPTED).await;
        let first_task: TaskResponse = test::read_body_json(first).await;

        let changed_body = ExportRequest {
            query: Some("sort=name.desc".to_string()),
            ..body
        };

        let second = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            EXPORTS_ENDPOINT,
            &changed_body,
            vec![(
                header::HeaderName::from_static("idempotency-key"),
                export_idempotency,
            )],
        )
        .await;
        assert_response_status(second, StatusCode::CONFLICT).await;

        let completed = wait_for_task(&context, first_task.id, &[TaskStatus::Succeeded]).await;
        assert_eq!(completed.status, TaskStatus::Succeeded);

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_normal_user_runs_template_export_with_collection_permissions(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_template_permission").await;
        let class = classes[0].clone();
        classes
            .collection
            .owner_group
            .add_member_without_events(&context.pool, &context.normal_user)
            .await
            .unwrap();
        let objects = create_export_objects(&context.pool, &class).await;
        let template = NewExportTemplate {
            collection_id: class.collection_id,
            name: "normal-user-template".to_string(),
            description: "normal user export template".to_string(),
            content_type: ExportContentType::TextPlain,
            template: "{{ items|length }}".to_string(),
            kind: ExportTemplateKind::Export,
            scope_kind: Some(ExportScopeKind::ObjectsInClass),
            class_id: Some(class.id),
            default_query: None,
            include: None,
            relation_context: None,
            default_missing_data_policy: None,
            default_limits: None,
        };
        let create = post_request_with_headers(
            &context.pool,
            &context.normal_token,
            "/api/v1/export-templates",
            &template,
            vec![],
        )
        .await;
        let create = assert_response_status(create, StatusCode::CREATED).await;
        let template: ExportTemplate = test::read_body_json(create).await;

        let body = serde_json::json!({});

        let resp = post_request_with_headers(
            &context.pool,
            &context.normal_token,
            &format!("/api/v1/export-templates/{}/exports", template.id),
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
            &[TaskStatus::Succeeded],
        )
        .await;
        assert_eq!(completed.status, TaskStatus::Succeeded);

        let output = get_request(
            &context.pool,
            &context.normal_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output = assert_response_status(output, StatusCode::OK).await;
        assert_eq!(test::read_body(output).await, objects.len().to_string());

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_template_export_requires_read_template_permission(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_template_read_permission").await;
        let class = classes[0].clone();
        let template_id = create_template(
            &context.pool,
            class.collection_id,
            class.id,
            ExportScopeKind::ObjectsInClass,
            "unreadable-template",
            ExportContentType::TextPlain,
            "{{ items|length }}",
        )
        .await;

        let (resp, queries) = capture_queries(post_request_with_headers(
            &context.pool,
            &context.normal_token,
            &format!("/api/v1/export-templates/{template_id}/exports"),
            &serde_json::json!({}),
            vec![],
        ))
        .await;
        assert_response_status(resp, StatusCode::FORBIDDEN).await;
        assert_eq!(
            queries.queries_matching("hubuum_export_template_run_source_bytes"),
            0
        );

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_projection_and_output_hide_foreign_tasks(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_visibility").await;
        let class = classes[0].clone();
        let _ = create_export_objects(&context.pool, &class).await;

        let body = ExportRequest {
            scope: ExportScope {
                kind: ExportScopeKind::ObjectsInClass,
                class_id: Some(class.id),
                object_id: None,
            },
            query: Some("sort=name".to_string()),
            missing_data_policy: None,
            limits: None,
            include: None,
            relation_context: None,
        };

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            EXPORTS_ENDPOINT,
            &body,
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        let other_user = create_test_user(&context.pool).await;
        let other_token = other_user
            .create_token(&context.pool)
            .await
            .unwrap()
            .get_token();

        let export_resp = get_request(
            &context.pool,
            &other_token,
            &format!("/api/v1/exports/{}", task.id),
        )
        .await;
        assert_response_status(export_resp, StatusCode::NOT_FOUND).await;

        let output_resp = get_request(
            &context.pool,
            &other_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        assert_response_status(output_resp, StatusCode::NOT_FOUND).await;

        cleanup(&classes).await;
        other_user
            .delete_without_events(&context.pool)
            .await
            .unwrap();
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_events_include_running_steps_and_related_output(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let collection = context.collection_fixture("export_related_output").await;
        let host_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("Host"),
        )
        .await;
        let room_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("Room"),
        )
        .await;
        let person_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("Person"),
        )
        .await;

        let host = NewHubuumObject {
            name: "host-01".to_string(),
            description: "host".to_string(),
            collection_id: collection.collection.id,
            hubuum_class_id: host_class.id,
            data: serde_json::json!({}),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let room = NewHubuumObject {
            name: "room-101".to_string(),
            description: "room".to_string(),
            collection_id: collection.collection.id,
            hubuum_class_id: room_class.id,
            data: serde_json::json!({}),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let person = NewHubuumObject {
            name: "alice".to_string(),
            description: "person".to_string(),
            collection_id: collection.collection.id,
            hubuum_class_id: person_class.id,
            data: serde_json::json!({}),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let host_room_relation = NewHubuumClassRelation {
            from_hubuum_class_id: ClassId::new(host_class.id).unwrap(),
            to_hubuum_class_id: ClassId::new(room_class.id).unwrap(),
            forward_label: Some(RelationLabel::new("is in".into()).unwrap()),
            reverse_label: Some(RelationLabel::new("contains".into()).unwrap()),
            forward_template_alias: Some(TemplateAlias::new("rooms").unwrap()),
            reverse_template_alias: Some(TemplateAlias::new("hosts").unwrap()),
            from_max_relations: None,
            to_max_relations: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let room_person_relation = NewHubuumClassRelation {
            from_hubuum_class_id: ClassId::new(room_class.id).unwrap(),
            to_hubuum_class_id: ClassId::new(person_class.id).unwrap(),
            forward_label: None,
            reverse_label: None,
            forward_template_alias: Some(TemplateAlias::new("persons").unwrap()),
            reverse_template_alias: Some(TemplateAlias::new("rooms").unwrap()),
            from_max_relations: None,
            to_max_relations: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let _ =
            create_object_relation(&context.pool, host.id, room.id, host_room_relation.id).await;
        let _ = create_object_relation(&context.pool, room.id, person.id, room_person_relation.id)
            .await;

        let template_id = create_template(
            &context.pool,
            collection.collection.id,
            host_class.id,
            ExportScopeKind::RelatedObjects,
            "reachable-template",
            ExportContentType::TextPlain,
            "{% for host in items %}Host: {{ host.name }} {{ host.relation_labels.rooms }} {% for person in host.reachable.persons %}{{ person.name }}{% endfor %}{% endfor %}",
        )
        .await;

        let body = serde_json::json!({
            "object_id": host.id,
            "query": "sort=depth"
        });

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{template_id}/exports"),
            &body,
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;

        let completed = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;
        assert_eq!(completed.status, TaskStatus::Succeeded);

        let output_resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output_resp = assert_response_status(output_resp, StatusCode::OK).await;
        let rendered = String::from_utf8(test::read_body(output_resp).await.to_vec()).unwrap();
        assert_eq!(rendered, "Host: host-01 is in alice");

        let events_resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/tasks/{}/events", task.id),
        )
        .await;
        let events_resp = assert_response_status(events_resp, StatusCode::OK).await;
        let events: Vec<TaskEventResponse> = test::read_body_json(events_resp).await;
        let messages = events
            .iter()
            .map(|event| event.message.as_str())
            .collect::<Vec<_>>();

        assert!(messages.contains(&"Export execution started"));
        assert!(messages.contains(&"Query execution started"));
        assert!(messages.contains(&"Hydrating relation-aware template context"));
        assert!(messages.contains(&"Rendering export output"));
        assert!(messages.contains(&"Persisting export output"));

        collection.cleanup().await.unwrap();
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_relation_aliases_and_paths_are_available_in_templates(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let collection = context.collection_fixture("export_paths_aliases").await;
        let host_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("Host"),
        )
        .await;
        let room_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("Room"),
        )
        .await;
        let person_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("Person"),
        )
        .await;

        let host = NewHubuumObject {
            name: "host-01".to_string(),
            description: "host".to_string(),
            collection_id: collection.collection.id,
            hubuum_class_id: host_class.id,
            data: serde_json::json!({}),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let room_a = NewHubuumObject {
            name: "room-101".to_string(),
            description: "room".to_string(),
            collection_id: collection.collection.id,
            hubuum_class_id: room_class.id,
            data: serde_json::json!({}),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let room_b = NewHubuumObject {
            name: "room-102".to_string(),
            description: "room".to_string(),
            collection_id: collection.collection.id,
            hubuum_class_id: room_class.id,
            data: serde_json::json!({}),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let person = NewHubuumObject {
            name: "alice".to_string(),
            description: "person".to_string(),
            collection_id: collection.collection.id,
            hubuum_class_id: person_class.id,
            data: serde_json::json!({}),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let host_room_relation = NewHubuumClassRelation {
            from_hubuum_class_id: ClassId::new(host_class.id).unwrap(),
            to_hubuum_class_id: ClassId::new(room_class.id).unwrap(),
            forward_label: None,
            reverse_label: None,
            forward_template_alias: Some(TemplateAlias::new("rooms").unwrap()),
            reverse_template_alias: Some(TemplateAlias::new("hosts").unwrap()),
            from_max_relations: None,
            to_max_relations: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let room_person_relation = NewHubuumClassRelation {
            from_hubuum_class_id: ClassId::new(room_class.id).unwrap(),
            to_hubuum_class_id: ClassId::new(person_class.id).unwrap(),
            forward_label: None,
            reverse_label: None,
            forward_template_alias: Some(TemplateAlias::new("persons").unwrap()),
            reverse_template_alias: Some(TemplateAlias::new("rooms").unwrap()),
            from_max_relations: None,
            to_max_relations: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let _ =
            create_object_relation(&context.pool, host.id, room_a.id, host_room_relation.id).await;
        let _ =
            create_object_relation(&context.pool, host.id, room_b.id, host_room_relation.id).await;
        let _ =
            create_object_relation(&context.pool, room_a.id, person.id, room_person_relation.id)
                .await;
        let _ =
            create_object_relation(&context.pool, room_b.id, person.id, room_person_relation.id)
                .await;

        let template_id = create_template(
            &context.pool,
            collection.collection.id,
            host_class.id,
            ExportScopeKind::RelatedObjects,
            "paths-template",
            ExportContentType::TextPlain,
            "{% for host in items %}rooms={% for room in host.related.rooms %}{{ room.name }} {% endfor %}|reachable={% for person in host.reachable.persons %}{{ person.name }} {% endfor %}|paths={% for person in host.paths.persons %}[{{ person.name }} via {{ person.path_objects[1].name }}]{% endfor %}{% endfor %}",
        )
        .await;

        let body = serde_json::json!({
            "object_id": host.id
        });

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{template_id}/exports"),
            &body,
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output = assert_response_status(output, StatusCode::OK).await;
        let rendered = String::from_utf8(test::read_body(output).await.to_vec()).unwrap();

        assert_eq!(
            rendered,
            "rooms=room-101 room-102 |reachable=alice |paths=[alice via room-101][alice via room-102]"
        );

        collection.cleanup().await.unwrap();
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_output_cleanup_removes_expired_artifacts(
        #[future(awt)] test_context: TestContext,
    ) {
        use hubuum_storage_postgres::diesel_async_prelude::*;

        let context = test_context;
        let classes = create_test_classes(&context, "export_cleanup").await;
        let class = classes[0].clone();
        let _ = create_export_objects(&context.pool, &class).await;
        let template_id = create_template(
            &context.pool,
            class.collection_id,
            class.id,
            ExportScopeKind::ObjectsInClass,
            "cleanup-template",
            ExportContentType::TextPlain,
            "{% for item in items %}{{ item.name }}\n{% endfor %}",
        )
        .await;

        let body = serde_json::json!({
            "query": "sort=name"
        });

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{template_id}/exports"),
            &body,
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        // Hold the purge lock from here: the global purge below must not race the expired-output
        // test, which relies on its own expired row surviving.
        let _purge_guard = lock_test_mutex(&EXPIRED_OUTPUT_PURGE_LOCK).await;

        hubuum_storage_postgres::with_connection(&context.pool, async |conn| {
            use crate::schema::export_task_outputs::dsl::{
                export_task_outputs, output_expires_at, task_id,
            };

            diesel::update(export_task_outputs.filter(task_id.eq(task.id)))
                .set(
                    output_expires_at
                        .eq(chrono::Utc::now().naive_utc() - chrono::Duration::hours(1)),
                )
                .execute(conn)
                .await
        })
        .await
        .unwrap();

        // The purge is process-wide; assert it cleaned *our* task rather than asserting it cleaned
        // nothing else, so other suites' expired rows can't make this brittle.
        let cleaned = PostgresStorage::unobserved(context.pool.get_ref().clone())
            .purge_expired_export_outputs()
            .await
            .unwrap();
        assert!(
            cleaned >= 1,
            "expected the purge to remove an expired output"
        );

        let projection = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}", task.id),
        )
        .await;
        let projection = assert_response_status(projection, StatusCode::OK).await;
        let projection: TaskResponse = test::read_body_json(projection).await;
        let details = projection
            .details
            .as_ref()
            .and_then(|details| details.as_export())
            .expect("export details");
        assert!(matches!(
            details.state(),
            ExportTaskOutputStatus::Expired { .. }
        ));
        let retained = serde_json::to_value(details).unwrap();
        assert_eq!(retained["retained"]["output_state"], "expired");
        assert_eq!(retained["retained"]["template_id"], template_id);
        assert_eq!(retained["retained"]["warning_count"], 0);

        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        assert_response_status(output, StatusCode::NOT_FOUND).await;

        let events_resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/tasks/{}/events", task.id),
        )
        .await;
        let events_resp = assert_response_status(events_resp, StatusCode::OK).await;
        let events: Vec<TaskEventResponse> = test::read_body_json(events_resp).await;
        let assert_provenance = |event_type: &str, actor_kind: &str| {
            let event = events
                .iter()
                .find(|event| event.event_type == event_type)
                .unwrap_or_else(|| panic!("missing {event_type} task event"));
            assert_eq!(event.provenance.actor.kind.as_deref(), Some(actor_kind));
            assert_eq!(
                event
                    .provenance
                    .initiator
                    .as_ref()
                    .map(|principal| principal.principal_id),
                Some(crate::events::PrincipalId::new(context.admin_user.id).unwrap())
            );
            assert_eq!(
                event.provenance.task_id,
                Some(crate::events::TaskId::new(task.id).unwrap())
            );
            event
        };
        assert_provenance("queued", "user");
        assert_provenance("running", "worker");
        let cleanup_event = assert_provenance("cleanup", "system");
        assert!(
            cleanup_event.message.contains("cleaned up"),
            "cleanup event should describe the expired output"
        );

        cleanup(&classes).await;
    }

    /// An output whose retention has lapsed but which the purge job has not yet deleted must read as
    /// explicitly expired (410 Gone + `output_expired`) rather than as a generic 404 that looks like
    /// the export was never produced.
    #[rstest]
    #[actix_web::test]
    async fn test_export_output_returns_gone_when_expired_before_purge(
        #[future(awt)] test_context: TestContext,
    ) {
        use hubuum_storage_postgres::diesel_async_prelude::*;

        let context = test_context;
        let classes = create_test_classes(&context, "export_expired").await;
        let class = classes[0].clone();
        let _ = create_export_objects(&context.pool, &class).await;
        let template_id = create_template(
            &context.pool,
            class.collection_id,
            class.id,
            ExportScopeKind::ObjectsInClass,
            "expired-template",
            ExportContentType::TextPlain,
            "{% for item in items %}{{ item.name }}\n{% endfor %}",
        )
        .await;

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{template_id}/exports"),
            &serde_json::json!({ "query": "sort=name" }),
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        // Hold the purge lock so the cleanup test's global purge cannot delete our expired row
        // out from under the assertions below.
        let _purge_guard = lock_test_mutex(&EXPIRED_OUTPUT_PURGE_LOCK).await;

        // Fixed, whole-second timestamp in the past: deterministically expired and round-trips
        // through Postgres' microsecond-resolution `timestamp` column without precision loss.
        // (A `now()`-derived value carries nanosecond precision on Linux that the column
        // truncates, which would break the exact-equality assertions below.)
        let backdated_expiry = chrono::NaiveDate::from_ymd_opt(2000, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap();
        hubuum_storage_postgres::with_connection(&context.pool, async |conn| {
            use crate::schema::export_task_outputs::dsl::{
                export_task_outputs, output_expires_at, task_id,
            };

            diesel::update(export_task_outputs.filter(task_id.eq(task.id)))
                .set(output_expires_at.eq(backdated_expiry))
                .execute(conn)
                .await
        })
        .await
        .unwrap();

        // Deliberately do NOT purge: the row still exists but is past its retention window.
        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        assert_response_status(output, StatusCode::GONE).await;

        let projection = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}", task.id),
        )
        .await;
        let projection = assert_response_status(projection, StatusCode::OK).await;
        let projection: TaskResponse = test::read_body_json(projection).await;
        let details = projection
            .details
            .as_ref()
            .and_then(|details| details.as_export())
            .expect("export details");
        assert_eq!(
            details.state(),
            ExportTaskOutputStatus::Expired {
                expires_at: &backdated_expiry,
            }
        );

        // The batch task-list endpoint must classify expiry the same way as the single-task
        // endpoints, not silently drop the expired row. Filtering by this test's (unique) admin
        // keeps the result isolated under parallel execution.
        let list_resp = get_request(
            &context.pool,
            &context.admin_token,
            &format!(
                "/api/v1/tasks?submitted_by={}&kind=export&limit=50",
                context.admin_user.id
            ),
        )
        .await;
        let list_resp = assert_response_status(list_resp, StatusCode::OK).await;
        let listed: Vec<TaskResponse> = test::read_body_json(list_resp).await;
        let listed_details = listed
            .iter()
            .find(|entry| entry.id == task.id)
            .and_then(|entry| entry.details.as_ref())
            .and_then(|details| details.as_export())
            .expect("expired export task present in task list with export details");
        assert_eq!(
            listed_details.state(),
            ExportTaskOutputStatus::Expired {
                expires_at: &backdated_expiry,
            }
        );

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_text_output_exceeding_max_bytes_fails(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let classes = create_test_classes(&context, "export_text_limit").await;
        let class = classes[0].clone();
        let _ = create_export_objects(&context.pool, &class).await;
        let template_id = create_template(
            &context.pool,
            class.collection_id,
            class.id,
            ExportScopeKind::ObjectsInClass,
            "oversized-template",
            ExportContentType::TextPlain,
            "{% for item in items %}{{ item.name }} has a description of {{ item.description }} and lives forever\n{% endfor %}",
        )
        .await;

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{template_id}/exports"),
            &serde_json::json!({ "limits": { "max_output_bytes": 8 } }),
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let task = wait_for_task(&context, task.id, &[TaskStatus::Failed]).await;

        let summary = task.summary.unwrap_or_default();
        assert!(
            summary.contains("Payload too large") && summary.contains("(> 8)"),
            "unexpected summary: {summary}"
        );

        cleanup(&classes).await;
    }

    #[rstest]
    #[actix_web::test]
    async fn test_export_objects_in_class_hydration_keys_per_root(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let collection = context
            .collection_fixture("export_multiroot_hydration")
            .await;
        let host_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("MultiHost"),
        )
        .await;
        let room_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("MultiRoom"),
        )
        .await;

        let make_object = |name: &str, class_id: i32| NewHubuumObject {
            name: name.to_string(),
            description: "obj".to_string(),
            collection_id: collection.collection.id,
            hubuum_class_id: class_id,
            data: serde_json::json!({}),
        };

        let host_a = make_object("host-a", host_class.id)
            .save_without_events(&context.pool)
            .await
            .unwrap();
        let host_b = make_object("host-b", host_class.id)
            .save_without_events(&context.pool)
            .await
            .unwrap();
        let room_a = make_object("room-a", room_class.id)
            .save_without_events(&context.pool)
            .await
            .unwrap();
        let room_b = make_object("room-b", room_class.id)
            .save_without_events(&context.pool)
            .await
            .unwrap();

        let host_room_relation = NewHubuumClassRelation {
            from_hubuum_class_id: ClassId::new(host_class.id).unwrap(),
            to_hubuum_class_id: ClassId::new(room_class.id).unwrap(),
            forward_label: None,
            reverse_label: None,
            forward_template_alias: Some(TemplateAlias::new("rooms").unwrap()),
            reverse_template_alias: Some(TemplateAlias::new("hosts").unwrap()),
            from_max_relations: None,
            to_max_relations: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        let _ = create_object_relation(&context.pool, host_a.id, room_a.id, host_room_relation.id)
            .await;
        let _ = create_object_relation(&context.pool, host_b.id, room_b.id, host_room_relation.id)
            .await;

        let template = NewExportTemplate {
                collection_id: collection.collection.id,
                name: "multiroot-template".to_string(),
                description: "export template".to_string(),
                content_type: ExportContentType::TextPlain,
                template: "{% for host in items %}{{ host.name }}:{% for room in host.related.rooms %}{{ room.name }},{% endfor %};{% endfor %}".to_string(),
                kind: ExportTemplateKind::Export,
                scope_kind: Some(ExportScopeKind::ObjectsInClass),
                class_id: Some(host_class.id),
                default_query: Some("sort=name".to_string()),
                include: None,
                relation_context: Some(ExportRelationContext { depth: Some(1) }),
                default_missing_data_policy: None,
                default_limits: None,
            }
.save_without_events(&context.pool)
        .await
        .unwrap();

        let resp = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/export-templates/{}/exports", template.id),
            &serde_json::json!({}),
            vec![],
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
        let task: TaskResponse = test::read_body_json(resp).await;
        let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

        let output = get_request(
            &context.pool,
            &context.admin_token,
            &format!("/api/v1/exports/{}/output", task.id),
        )
        .await;
        let output = assert_response_status(output, StatusCode::OK).await;
        let rendered = String::from_utf8(test::read_body(output).await.to_vec()).unwrap();

        // Each host shows only its own room — no cross-root leakage from the batched fetch.
        assert_eq!(rendered, "host-a:room-a,;host-b:room-b,;");

        collection.cleanup().await.unwrap();
    }

    // Pins the include path's `sort` option, which the unified SQL builder now threads through
    // GraphWalkRanking::ByTargetClass. Rooms are created so that creation order (and id order)
    // differs from name order, so `name` and `created_at` produce distinct, unambiguous orderings.
    #[rstest]
    #[actix_web::test]
    async fn test_export_include_related_objects_respects_sort_order(
        #[future(awt)] test_context: TestContext,
    ) {
        let context = test_context;
        let collection = context.collection_fixture("export_include_sort").await;
        let host_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("SortHost"),
        )
        .await;
        let room_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("SortRoom"),
        )
        .await;
        let host = NewHubuumObject {
            name: "sort-host".to_string(),
            description: "host".to_string(),
            collection_id: collection.collection.id,
            hubuum_class_id: host_class.id,
            data: serde_json::json!({}),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        // Creation/id order: zulu, alpha, mike. Name order: alpha, mike, zulu.
        let mut rooms = Vec::new();
        for name in ["room-zulu", "room-alpha", "room-mike"] {
            rooms.push(
                NewHubuumObject {
                    name: name.to_string(),
                    description: "room".to_string(),
                    collection_id: collection.collection.id,
                    hubuum_class_id: room_class.id,
                    data: serde_json::json!({}),
                }
                .save_without_events(&context.pool)
                .await
                .unwrap(),
            );
        }

        let class_relation =
            create_class_relation(&context.pool, host_class.id, room_class.id).await;
        for room in &rooms {
            let _ =
                create_object_relation(&context.pool, host.id, room.id, class_relation.id).await;
        }

        async fn related_room_names(
            context: &TestContext,
            host_class_id: i32,
            room_class_id: i32,
            class_relation_id: ClassRelationId,
            sort: &str,
        ) -> Vec<String> {
            let body = serde_json::json!({
                "scope": { "kind": "objects_in_class", "class_id": host_class_id },
                "query": "name=sort-host",
                "include": {
                    "related_objects": {
                        "rooms": {
                            "class_id": room_class_id,
                            "class_relation_id": class_relation_id,
                            "direction": "outgoing",
                            "sort": sort,
                            "max_depth": 1,
                            "limit": 10
                        }
                    }
                }
            });
            let resp = post_request_with_headers(
                &context.pool,
                &context.admin_token,
                EXPORTS_ENDPOINT,
                &body,
                vec![],
            )
            .await;
            let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
            let task: TaskResponse = test::read_body_json(resp).await;
            let _ = wait_for_task(context, task.id, &[TaskStatus::Succeeded]).await;
            let output = get_request(
                &context.pool,
                &context.admin_token,
                &format!("/api/v1/exports/{}/output", task.id),
            )
            .await;
            let output = assert_response_status(output, StatusCode::OK).await;
            let export: ExportJsonResponse = test::read_body_json(output).await;
            export.items[0]["related"]["rooms"]
                .as_array()
                .unwrap()
                .iter()
                .map(|room| room["name"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        }

        assert_eq!(
            related_room_names(
                &context,
                host_class.id,
                room_class.id,
                class_relation.id,
                "name"
            )
            .await,
            vec!["room-alpha", "room-mike", "room-zulu"]
        );
        assert_eq!(
            related_room_names(
                &context,
                host_class.id,
                room_class.id,
                class_relation.id,
                "created_at"
            )
            .await,
            vec!["room-zulu", "room-alpha", "room-mike"]
        );

        collection.cleanup().await.unwrap();
    }

    // Ignored benchmark: prints hydration_duration_ms for templated ObjectsInClass exports at
    // increasing root counts, so the O(N)->O(1) round-trip change can be observed empirically.
    // Run with: source .env && ./run_tests.sh bench_objects_in_class_hydration_scaling -- --ignored --nocapture
    #[rstest]
    #[actix_web::test]
    #[ignore]
    async fn bench_objects_in_class_hydration_scaling(#[future(awt)] test_context: TestContext) {
        let context = test_context;
        let collection = context.collection_fixture("export_hydration_bench").await;
        let host_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("BenchHost"),
        )
        .await;
        let room_class = create_named_class(
            &context.pool,
            collection.collection.id,
            &context.scoped_name("BenchRoom"),
        )
        .await;
        let class_relation = NewHubuumClassRelation {
            from_hubuum_class_id: ClassId::new(host_class.id).unwrap(),
            to_hubuum_class_id: ClassId::new(room_class.id).unwrap(),
            forward_label: None,
            reverse_label: None,
            forward_template_alias: Some(TemplateAlias::new("rooms").unwrap()),
            reverse_template_alias: Some(TemplateAlias::new("hosts").unwrap()),
            from_max_relations: None,
            to_max_relations: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let template = NewExportTemplate {
                collection_id: collection.collection.id,
                name: "bench-template".to_string(),
                description: "export template".to_string(),
                content_type: ExportContentType::TextPlain,
                template: "{% for host in items %}{{ host.name }}:{% for room in host.related.rooms %}{{ room.name }},{% endfor %};{% endfor %}".to_string(),
                kind: ExportTemplateKind::Export,
                scope_kind: Some(ExportScopeKind::ObjectsInClass),
                class_id: Some(host_class.id),
                default_query: None,
                include: None,
                relation_context: Some(ExportRelationContext { depth: Some(1) }),
                default_missing_data_policy: None,
                default_limits: None,
            }
.save_without_events(&context.pool)
        .await
        .unwrap();

        let mut created_hosts = 0usize;
        let mut results: Vec<(usize, i64, i64)> = Vec::new();

        for target in [10usize, 50, 100, 200] {
            // Each host gets two related rooms so hydration has real per-root work.
            for index in created_hosts..target {
                let host = NewHubuumObject {
                    name: format!("bench-host-{index:04}"),
                    description: "host".to_string(),
                    collection_id: collection.collection.id,
                    hubuum_class_id: host_class.id,
                    data: serde_json::json!({}),
                }
                .save_without_events(&context.pool)
                .await
                .unwrap();
                for room_index in 0..2 {
                    let room = NewHubuumObject {
                        name: format!("bench-room-{index:04}-{room_index}"),
                        description: "room".to_string(),
                        collection_id: collection.collection.id,
                        hubuum_class_id: room_class.id,
                        data: serde_json::json!({}),
                    }
                    .save_without_events(&context.pool)
                    .await
                    .unwrap();
                    let _ =
                        create_object_relation(&context.pool, host.id, room.id, class_relation.id)
                            .await;
                }
            }
            created_hosts = target;

            let resp = post_request_with_headers(
                &context.pool,
                &context.admin_token,
                &format!("/api/v1/export-templates/{}/exports", template.id),
                &serde_json::json!({}),
                vec![],
            )
            .await;
            let resp = assert_response_status(resp, StatusCode::ACCEPTED).await;
            let task: TaskResponse = test::read_body_json(resp).await;
            let _ = wait_for_task(&context, task.id, &[TaskStatus::Succeeded]).await;

            let events_resp = get_request(
                &context.pool,
                &context.admin_token,
                &format!("/api/v1/tasks/{}/events", task.id),
            )
            .await;
            let events_resp = assert_response_status(events_resp, StatusCode::OK).await;
            let events: Vec<TaskEventResponse> = test::read_body_json(events_resp).await;
            let timing = events
                .iter()
                .rev()
                .find_map(|event| event.data.as_ref())
                .expect("an export event carrying timing data");
            let hydration_ms = timing["hydration_duration_ms"].as_i64().unwrap_or(-1);
            let total_ms = timing["total_duration_ms"].as_i64().unwrap_or(-1);
            results.push((target, hydration_ms, total_ms));
        }

        println!("\n=== ObjectsInClass hydration scaling ===");
        println!(
            "{:>6} | {:>14} | {:>10}",
            "roots", "hydration_ms", "total_ms"
        );
        for (roots, hydration_ms, total_ms) in &results {
            println!("{roots:>6} | {hydration_ms:>14} | {total_ms:>10}");
        }
        println!();

        collection.cleanup().await.unwrap();
    }
}
