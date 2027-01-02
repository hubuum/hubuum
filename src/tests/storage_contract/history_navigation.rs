use super::history_fixtures::update;
use super::*;
use crate::models::{HistoryDirection, HistoryMarker};
use hubuum_domain::HistoryRecordId;
use hubuum_storage_core::{
    ApiRequestAdmissionStorage, ApiRequestClass, ApiRequestExactTotal, ApiRequestRejection,
    StorageHistoryEntry, StorageHistoryEntryQuery, StorageHistoryNavigationQuery,
    StorageHistoryPageBudget, StorageHistoryResource, StorageHistorySelection,
};

#[rstest::rstest]
#[case::reread_class(false, ApiRequestRejection::Candidates)]
#[case::object_with_lookahead(true, ApiRequestRejection::Candidates)]
#[case::class_metadata(false, ApiRequestRejection::SourceBytes)]
#[case::object_metadata(true, ApiRequestRejection::SourceBytes)]
#[actix_web::test]
async fn admitted_history_markers_charge_the_original_request(
    #[case] object: bool,
    #[case] reason: ApiRequestRejection,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let fixture = create_backend_object_fixture(
            &backend,
            &prefix("marker_budget"),
            vec![serde_json::json!({"payload": "x".repeat(32_768)})],
        )
        .await;
        let class_id = fixture.class.id();
        let resource = if object {
            let object_id = fixture.objects[0].id();
            update(
                &backend,
                object_id,
                StorageObjectUpdate::builder()
                    .name(Some(prefix("renamed")))
                    .build(),
            )
            .await;
            StorageHistoryResource::Object {
                class_id,
                object_id,
            }
        } else {
            StorageHistoryResource::Class(class_id)
        };
        let options = QueryOptions::new(
            vec![],
            HistoryDirection::Older.sorts(),
            Some(1),
            None,
            false,
        )
        .unwrap();
        let query = StorageHistoryNavigationQuery::try_new(
            resource,
            prepare_db_pagination::<HistoryMarker>(&options).unwrap(),
            StorageHistoryCollectionScope::All,
        )
        .unwrap();
        let user = create_backend_user(&backend, &prefix("marker_reader")).await;
        let permit = backend
            .admit_api_request(user.principal_id, ApiRequestClass::History, 0)
            .await
            .unwrap();
        let scope = StorageExecutionScope::default().with_api_request(permit.clone());
        let budget = scope.history_page_budget().unwrap();
        let read = |query| backend.run_in_scope(scope.clone(), backend.list_history_markers(query));
        let query = match reason {
            ApiRequestRejection::Candidates => {
                // The object has a lookahead version. Both markers fit in 8 KiB,
                // but neither object's JSON snapshot does.
                let rows = if object { 2 } else { 1 };
                budget
                    .charge(
                        ApiRequestExactTotal::MAX_MATCHES - rows,
                        StorageHistoryPageBudget::MAX_BYTES - 8192,
                    )
                    .unwrap();
                let (markers, total) = read(query.clone()).await.unwrap().into_parts();
                assert_eq!(total, None);
                assert_eq!(markers.len() as i64, rows);
                let (_, _, _, metadata) = markers.into_iter().next().unwrap().into_parts();
                query.selection(StorageHistorySelection::Entry(
                    metadata.into_parts().history_entry_id(),
                ))
            }
            ApiRequestRejection::SourceBytes => {
                budget
                    .charge(0, StorageHistoryPageBudget::MAX_BYTES - 1)
                    .unwrap();
                query
            }
            _ => unreachable!(),
        };
        let error = read(query).await.err();
        backend.settle_api_request(permit).await.unwrap();
        delete_backend_object_fixture(&backend, fixture).await;
        delete_backend_user(&backend, user).await;
        assert_eq!(
            error
                .expect("exhausted marker allowance")
                .api_request_rejection(),
            Some(reason)
        );
    }
}

#[rstest::rstest]
#[case::last_row(ApiRequestRejection::Candidates)]
#[case::snapshot_bytes(ApiRequestRejection::SourceBytes)]
#[actix_web::test]
async fn admitted_history_entry_shares_the_marker_allowance(
    #[values(false, true)] object: bool,
    #[case] reason: ApiRequestRejection,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let payload = || serde_json::json!({"description": "x".repeat(32_768)});
        let fixture = create_backend_object_fixture(
            &backend,
            &prefix("entry_budget"),
            if object { vec![payload()] } else { vec![] },
        )
        .await;
        let class_id = fixture.class.id();
        let resource = if object {
            StorageHistoryResource::Object {
                class_id,
                object_id: fixture.objects[0].id(),
            }
        } else {
            let class = backend
                .class_store()
                .resolve_class(StorageClassSelector::Id(class_id))
                .await
                .unwrap();
            backend
                .class_store()
                .update_class(
                    &class,
                    StorageClassUpdate::builder()
                        .json_schema(Some(payload()))
                        .build(),
                    &EventContext::system(),
                )
                .await
                .unwrap()
                .into_value();
            StorageHistoryResource::Class(class_id)
        };
        let options = QueryOptions::new(
            vec![],
            HistoryDirection::Older.sorts(),
            Some(1),
            None,
            false,
        )
        .unwrap();
        let query = StorageHistoryNavigationQuery::try_new(
            resource,
            options,
            StorageHistoryCollectionScope::All,
        )
        .unwrap();
        let user = create_backend_user(&backend, &prefix("entry_reader")).await;
        let permit = backend
            .admit_api_request(user.principal_id, ApiRequestClass::History, 0)
            .await
            .unwrap();
        let scope = StorageExecutionScope::default().with_api_request(permit.clone());
        let budget = scope.history_page_budget().unwrap();
        // The marker fits in either case. The full version needs both another
        // row and the 32 KiB JSON field omitted from the marker.
        match reason {
            ApiRequestRejection::Candidates => {
                budget.charge(ApiRequestExactTotal::MAX_MATCHES - 1, 0)
            }
            ApiRequestRejection::SourceBytes => {
                budget.charge(0, StorageHistoryPageBudget::MAX_BYTES - 8192)
            }
            _ => unreachable!(),
        }
        .unwrap();
        let error = backend
            .run_in_scope(scope, async {
                let (mut markers, _) = backend
                    .list_history_markers(query)
                    .await
                    .unwrap()
                    .into_parts();
                let id = markers
                    .pop()
                    .unwrap()
                    .into_parts()
                    .3
                    .into_parts()
                    .history_entry_id();
                backend
                    .get_history_entry(StorageHistoryEntryQuery::new(resource, id))
                    .await
                    .err()
            })
            .await;
        backend.settle_api_request(permit).await.unwrap();
        delete_backend_object_fixture(&backend, fixture).await;
        delete_backend_user(&backend, user).await;
        assert_eq!(
            error
                .expect("full version must consume the request allowance")
                .api_request_rejection(),
            Some(reason)
        );
    }
}

#[rstest::rstest]
#[case::class(false)]
#[case::object(true)]
#[actix_web::test]
async fn every_backend_navigates_history(#[case] object: bool) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let fixture = create_backend_object_fixture(
            &backend,
            &prefix("timeline_contract"),
            vec![serde_json::json!({"value": 1})],
        )
        .await;
        let resource = if object {
            StorageHistoryResource::Object {
                class_id: fixture.class.id(),
                object_id: fixture.objects[0].id(),
            }
        } else {
            StorageHistoryResource::Class(fixture.class.id())
        };
        let options = QueryOptions::new(
            Vec::new(),
            HistoryDirection::Older.sorts(),
            Some(10),
            None,
            true,
        )
        .unwrap();
        let options = prepare_db_pagination::<HistoryMarker>(&options).unwrap();
        let query = || {
            StorageHistoryNavigationQuery::try_new(
                resource,
                options.clone(),
                StorageHistoryCollectionScope::All,
            )
            .unwrap()
        };
        let (rows, count) = backend
            .list_history_markers(query())
            .await
            .unwrap()
            .into_parts();
        assert_eq!(count, Some(rows.len() as i64));
        assert!(!rows.is_empty());
        let (actual, collection_id, _, metadata) = rows.into_iter().next().unwrap().into_parts();
        assert_eq!(actual, resource);
        assert_eq!(collection_id, fixture.collection.id());
        let id = metadata.into_parts().history_entry_id();
        let entry = backend
            .get_history_entry(StorageHistoryEntryQuery::new(resource, id))
            .await
            .unwrap()
            .unwrap();
        let metadata = match entry {
            StorageHistoryEntry::Class(row) => row.into_parts().1,
            StorageHistoryEntry::Object(row) => row.into_parts().1,
        };
        assert_eq!(metadata.into_parts().history_entry_id(), id);
        assert!(
            backend
                .list_history_markers(query().selection(StorageHistorySelection::Entry(
                    HistoryRecordId::new(i64::MAX).unwrap()
                )))
                .await
                .unwrap()
                .into_parts()
                .0
                .is_empty()
        );
        let wrong = if object {
            StorageHistoryResource::Object {
                class_id: fixture.class.id(),
                object_id: ObjectId::new(i32::MAX).unwrap(),
            }
        } else {
            StorageHistoryResource::Class(ClassId::new(i32::MAX).unwrap())
        };
        assert!(
            backend
                .get_history_entry(StorageHistoryEntryQuery::new(wrong, id))
                .await
                .unwrap()
                .is_none()
        );
        delete_backend_object_fixture(&backend, fixture).await;
    }
}

#[rstest::rstest]
#[case::counted(true)]
#[case::uncounted(false)]
#[actix_web::test]
async fn every_backend_pages_history_with_optional_totals(
    #[values(false, true)] object: bool,
    #[values(false, true)] descending: bool,
    #[case] include_total: bool,
) {
    use crate::models::{HubuumClassID, HubuumObjectID, UpdateHubuumClass, UpdateHubuumObject};
    use crate::traits::CanUpdate;
    use hubuum_query::{CursorValue, FilterField, SortParam, encode_cursor_values};
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let fixture = create_backend_object_fixture(
            &backend,
            &prefix("timeline_pages"),
            vec![serde_json::json!({})],
        )
        .await;
        let resource = if object {
            StorageHistoryResource::Object {
                class_id: fixture.class.id(),
                object_id: fixture.objects[0].id(),
            }
        } else {
            StorageHistoryResource::Class(fixture.class.id())
        };
        for version in ["second", "third"] {
            if object {
                UpdateHubuumObject {
                    name: None,
                    collection_id: None,
                    hubuum_class_id: None,
                    description: Some(version.into()),
                    data: None,
                }
                .update(
                    &backend,
                    HubuumObjectID::new(fixture.objects[0].id().id()).unwrap(),
                    &EventContext::system(),
                )
                .await
                .unwrap();
            } else {
                UpdateHubuumClass {
                    name: None,
                    collection_id: None,
                    description: Some(version.into()),
                    json_schema: None,
                    validate_schema: None,
                }
                .update(
                    &backend,
                    HubuumClassID::new(fixture.class.id().id()).unwrap(),
                    &EventContext::system(),
                )
                .await
                .unwrap();
            }
        }
        let sorts = vec![
            SortParam::new(FilterField::ValidFrom, descending),
            SortParam::new(FilterField::HistoryId, descending),
        ];
        let options =
            QueryOptions::new(vec![], sorts.clone(), Some(1), None, include_total).unwrap();
        let query = StorageHistoryNavigationQuery::try_new(
            resource,
            options.clone(),
            StorageHistoryCollectionScope::All,
        )
        .unwrap();
        let (first, total) = backend
            .list_history_markers(query)
            .await
            .unwrap()
            .into_parts();
        assert_eq!(total, include_total.then_some(3));
        let (_, _, _, metadata) = first.into_iter().next().unwrap().into_parts();
        let metadata = metadata.into_parts();
        let first_id = metadata.history_entry_id();
        let cursor = encode_cursor_values(
            &sorts,
            vec![
                CursorValue::DateTime(metadata.valid_from().naive_utc()),
                CursorValue::Integer(first_id.id()),
            ],
        )
        .unwrap();
        let mut options = options;
        options.set_cursor(Some(cursor)).unwrap();
        options.set_limit(Some(5)).unwrap();
        let query = StorageHistoryNavigationQuery::try_new(
            resource,
            options,
            StorageHistoryCollectionScope::All,
        )
        .unwrap();
        let (next, total) = backend
            .list_history_markers(query)
            .await
            .unwrap()
            .into_parts();
        assert_eq!(total, include_total.then_some(3));
        assert_eq!(next.len(), 2);
        for row in next {
            let id = row.into_parts().3.into_parts().history_entry_id();
            assert!(if descending {
                id.id() < first_id.id()
            } else {
                id.id() > first_id.id()
            });
        }
        delete_backend_object_fixture(&backend, fixture).await;
    }
}
