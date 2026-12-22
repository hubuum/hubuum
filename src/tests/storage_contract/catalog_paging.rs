use super::*;
use hubuum_query::{
    CursorValue, QueryContinuation, SortParam, encode_cursor_values, parse_query_parameter,
};
use hubuum_storage_core::StorageResourceScope;
use rstest::rstest;
use serde_json::json;

#[derive(Debug, Clone, Copy)]
enum Catalog {
    Collections,
    Classes,
    Objects,
}

impl Catalog {
    fn id(self, fixture: &BackendObjectFixture) -> i32 {
        match self {
            Self::Collections => fixture.collection.id().id(),
            Self::Classes => fixture.class.id().id(),
            Self::Objects => fixture.objects[0].id().id(),
        }
    }

    async fn list(
        self,
        backend: &StorageHandle,
        query: StorageCatalogListQuery,
    ) -> (Vec<i32>, Option<i64>) {
        match self {
            Self::Collections => {
                let (rows, total) = backend.list_collections(query).await.unwrap().into_parts();
                (rows.iter().map(|row| row.id().id()).collect(), total)
            }
            Self::Classes => {
                let (rows, total) = backend.list_classes(query).await.unwrap().into_parts();
                (rows.iter().map(|row| row.id().id()).collect(), total)
            }
            Self::Objects => {
                let (rows, total) = backend.list_objects(query).await.unwrap().into_parts();
                (rows.iter().map(|row| row.id().id()).collect(), total)
            }
        }
    }
}

#[rstest]
#[case::collections(Catalog::Collections)]
#[case::classes(Catalog::Classes)]
#[case::objects(Catalog::Objects)]
#[actix_web::test]
async fn every_backend_pages_visible_catalog_rows_in_requested_order(
    #[case] catalog: Catalog,
    #[values(false, true)] descending: bool,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let first =
            create_backend_object_fixture(&backend, &prefix("page_first"), vec![json!({})]).await;
        let last =
            create_backend_object_fixture(&backend, &prefix("page_last"), vec![json!({})]).await;
        let visibility = StorageVisibility::new(
            principal_id(i32::MAX),
            true,
            None::<Vec<StorageAuthorizationPermission>>,
            Some(StorageResourceScope::new(
                [first.collection.id(), last.collection.id()],
                [],
                [],
            )),
        );
        let mut ids = [catalog.id(&first), catalog.id(&last)];
        if descending {
            ids.reverse();
        }
        let sorts = [SortParam::new(FilterField::Id, descending)];
        let mut options = QueryOptions::new(vec![], sorts.to_vec(), Some(1), None, true).unwrap();
        let query = |options| StorageCatalogListQuery::new(options, visibility.clone());
        let initial = catalog.list(&backend, query(options.clone())).await;
        let values = vec![CursorValue::Integer(ids[0].into())];
        options
            .set_cursor(Some(encode_cursor_values(&sorts, values.clone()).unwrap()))
            .unwrap();
        let public = catalog.list(&backend, query(options.clone())).await;
        options.set_continuation(QueryContinuation::new(&sorts, values).unwrap());
        let internal = catalog.list(&backend, query(options.clone())).await;
        let end = vec![CursorValue::Integer(ids[1].into())];
        options.set_continuation(QueryContinuation::new(&sorts, end).unwrap());
        let exhausted = catalog.list(&backend, query(options)).await;
        let expected = [
            (vec![ids[0]], Some(2)),
            (vec![ids[1]], Some(2)),
            (vec![], Some(2)),
        ];
        delete_backend_object_fixture(&backend, last).await;
        delete_backend_object_fixture(&backend, first).await;
        assert_eq!(internal, public);
        assert_eq!([initial, public, exhausted], expected);
    }
}

#[actix_web::test]
async fn every_backend_seeks_past_equal_object_sort_keys_by_ascending_id() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let fixture = create_backend_object_fixture(
            &backend,
            &prefix("page_tie"),
            vec![json!({}), json!({})],
        )
        .await;
        let visibility = StorageVisibility::new(
            principal_id(i32::MAX),
            true,
            None::<Vec<StorageAuthorizationPermission>>,
            Some(StorageResourceScope::new([], [fixture.class.id()], [])),
        );
        let first = &fixture.objects[0];
        let sort = SortParam::new(FilterField::Description, true);
        let cursor = encode_cursor_values(
            &[sort.clone(), SortParam::new(FilterField::Id, false)],
            vec![
                CursorValue::String(first.description().into()),
                CursorValue::Integer(first.id().id().into()),
            ],
        )
        .unwrap();
        let options = QueryOptions::new(vec![], vec![sort], Some(1), Some(cursor), false).unwrap();
        let result = Catalog::Objects
            .list(&backend, StorageCatalogListQuery::new(options, visibility))
            .await;
        let expected = fixture.objects[1].id().id();
        delete_backend_object_fixture(&backend, fixture).await;
        assert_eq!(result, (vec![expected], None));
    }
}

#[rstest]
#[case::unsupported_sort(FilterField::ClassId, None)]
#[case::malformed_token(FilterField::Id, Some("invalid".into()))]
#[case::wrong_value_type(FilterField::Id, Some(encode_cursor_values(&[SortParam::new(FilterField::Id, false)], vec![CursorValue::String("1".into())]).unwrap()))]
#[actix_web::test]
async fn every_backend_rejects_invalid_collection_paging(
    #[case] field: FilterField,
    #[case] cursor: Option<String>,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let visibility = StorageVisibility::new(
            principal_id(i32::MAX),
            true,
            None::<Vec<StorageAuthorizationPermission>>,
            None,
        );
        let options = QueryOptions::new(
            vec![],
            vec![SortParam::new(field.clone(), false)],
            Some(1),
            cursor.clone(),
            false,
        )
        .unwrap();
        let error = backend
            .list_collections(StorageCatalogListQuery::new(options, visibility))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::InvalidInput);
    }
}

#[rstest]
#[case::empty_token_scope(true, Some(vec![]))]
#[case::no_local_grants(false, None)]
#[actix_web::test]
async fn every_backend_counts_only_authorized_catalog_rows(
    #[case] admin: bool,
    #[case] permissions: Option<Vec<StorageAuthorizationPermission>>,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let fixture =
            create_backend_object_fixture(&backend, &prefix("page_grant"), vec![json!({})]).await;
        let visibility = StorageVisibility::new(
            principal_id(i32::MAX),
            admin,
            permissions.clone(),
            Some(StorageResourceScope::new([fixture.collection.id()], [], [])),
        );
        let options = QueryOptions::new(vec![], vec![], Some(1), None, true).unwrap();
        let query = StorageCatalogListQuery::new(options, visibility);
        let rows = Catalog::Objects.list(&backend, query).await;
        delete_backend_object_fixture(&backend, fixture).await;
        assert_eq!(rows, (vec![], Some(0)));
    }
}

async fn create_collection(
    backend: &StorageHandle,
    owner: GroupId,
    parent: Option<CollectionId>,
) -> CollectionId {
    backend
        .collection_store()
        .create_collection(
            StorageCollectionCreate::new(prefix("owned"), "owner grant", owner, parent),
            &EventContext::system(),
        )
        .await
        .unwrap()
        .into_value()
        .id()
}

#[rstest]
#[case::owner_and_inherited(false, false)]
#[case::explicit_permission(true, false)]
#[case::restricted_token(true, true)]
#[actix_web::test]
async fn every_backend_applies_collection_grants_before_counting(
    #[case] require_delete: bool,
    #[case] restricted: bool,
) {
    use StorageAuthorizationPermission::{DeleteCollection, ReadCollection};
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let user = create_backend_user(&backend, &prefix("owner_user")).await;
        let owner = create_backend_group(&backend).await;
        let other = create_backend_group(&backend).await;
        backend
            .add_group_member(user.principal_id, owner.id(), &EventContext::system())
            .await
            .unwrap()
            .into_value();
        let parent = create_collection(&backend, owner.id(), None).await;
        let child = create_collection(&backend, other.id(), Some(parent)).await;
        let readable = create_collection(&backend, other.id(), None).await;
        let hidden = create_collection(&backend, other.id(), None).await;
        backend
            .apply_local_collection_grant(StorageAuthorizationGrantMutation::new(
                StorageAuthorizationGrantKey::new(readable, owner.id()),
                [ReadCollection],
                false,
                EventContext::system(),
            ))
            .await
            .unwrap()
            .into_value();
        let visibility = StorageVisibility::new(
            user.principal_id,
            restricted,
            restricted.then_some([ReadCollection]),
            Some(StorageResourceScope::new(
                [parent, child, readable, hidden],
                [],
                [],
            )),
        );
        let filters = require_delete
            .then(|| {
                ParsedQueryParam::from_parts(
                    FilterField::Permissions,
                    SearchOperator::Equals { is_negated: false },
                    DeleteCollection.as_str(),
                )
                .unwrap()
            })
            .into_iter()
            .collect();
        let options = QueryOptions::new(filters, vec![], Some(2), None, true).unwrap();
        let page = Catalog::Collections
            .list(&backend, StorageCatalogListQuery::new(options, visibility))
            .await;
        for id in [child, parent, readable, hidden] {
            backend
                .collection_store()
                .delete_collection(id, &EventContext::system())
                .await
                .unwrap()
                .into_value();
        }
        delete_backend_user(&backend, user).await;
        delete_backend_group(&backend, owner.id()).await;
        delete_backend_group(&backend, other.id()).await;
        let expected = if restricted {
            (vec![], Some(0))
        } else {
            (
                vec![parent.id(), child.id()],
                Some(if require_delete { 2 } else { 3 }),
            )
        };
        assert_eq!(page, expected);
    }
}

#[actix_web::test]
async fn every_backend_removes_owner_grants_with_the_collection() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let owner = create_backend_group(&backend).await;
        let id = create_collection(&backend, owner.id(), None).await;
        let key = StorageAuthorizationGrantKey::new(id, owner.id());
        let grant = backend
            .get_local_collection_grant(key)
            .await
            .unwrap()
            .unwrap();
        assert!(
            StorageAuthorizationPermission::ALL
                .iter()
                .all(|p| grant.permissions().contains(p))
        );
        backend
            .collection_store()
            .delete_collection(id, &EventContext::system())
            .await
            .unwrap()
            .into_value();
        let after = backend.get_local_collection_grant(key).await.unwrap();
        delete_backend_group(&backend, owner.id()).await;
        assert!(after.is_none());
    }
}

#[actix_web::test]
async fn memory_storage_rejects_unknown_owners_without_creating_a_collection() {
    let backend = StorageHandle::from_registered_backend(MemoryStorage::new());
    let result = backend
        .collection_store()
        .create_collection(
            StorageCollectionCreate::new("unknown", "", group_id(i32::MAX), None),
            &EventContext::system(),
        )
        .await;
    assert!(matches!(result, Err(error) if error.kind() == StorageErrorKind::NotFound));
    assert!(
        backend
            .collection_store()
            .list_collection_children(collection_id(1))
            .await
            .unwrap()
            .is_empty()
    );
}

#[rstest]
#[case::collections("collections={collection}", true)]
#[case::collection_id("collection_id={collection}", true)]
#[case::multi_id("id={first},{absent}", true)]
#[case::negated("id__not_equals={second},{absent}", true)]
#[case::revision("revision=99", false)]
#[case::timestamp("created_at__lt=2000-01-01", false)]
#[case::validation("validate_schema=true", false)]
#[case::schema_path("json_schema=type=object", false)]
#[actix_web::test]
async fn every_backend_filters_classes_before_counting(
    #[case] filter: &str,
    #[case] matches_first: bool,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let first = create_backend_object_fixture(&backend, &prefix("class_first"), vec![]).await;
        let second = create_backend_object_fixture(&backend, &prefix("class_second"), vec![]).await;
        let visibility = StorageVisibility::new(
            principal_id(i32::MAX),
            true,
            None::<Vec<StorageAuthorizationPermission>>,
            Some(StorageResourceScope::new(
                [first.collection.id(), second.collection.id()],
                [],
                [],
            )),
        );
        let first_id = first.class.id().id();
        let filter = filter
            .replace("{collection}", &first.collection.id().id().to_string())
            .replace("{first}", &first_id.to_string())
            .replace("{second}", &second.class.id().id().to_string())
            .replace("{absent}", &i32::MAX.to_string());
        let options =
            parse_query_parameter(&format!("{filter}&limit=1&include_total=true")).unwrap();
        let page = Catalog::Classes
            .list(&backend, StorageCatalogListQuery::new(options, visibility))
            .await;
        delete_backend_object_fixture(&backend, second).await;
        delete_backend_object_fixture(&backend, first).await;
        let expected = if matches_first {
            (vec![first_id], Some(1))
        } else {
            (vec![], Some(0))
        };
        assert_eq!(page, expected);
    }
}

#[rstest]
#[case::delete_group(true)]
#[case::revoke_grant(false)]
#[actix_web::test]
async fn every_backend_versions_owner_grant_removal(#[case] delete_group: bool) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let owner = create_backend_group(&backend).await;
        let id = create_collection(&backend, owner.id(), None).await;
        let query = || StorageAuthorizationPermissionSetQuery::new(id, None);
        let (_, initial, _) = backend
            .get_local_collection_permission_set(query())
            .await
            .unwrap()
            .into_parts();
        if delete_group {
            delete_backend_group(&backend, owner.id()).await;
        } else {
            backend
                .revoke_all_local_collection_grants(StorageAuthorizationGrantDelete::new(
                    StorageAuthorizationGrantKey::new(id, owner.id()),
                    EventContext::system(),
                ))
                .await
                .unwrap()
                .into_value();
        }
        let (_, revision, grants) = backend
            .get_local_collection_permission_set(query())
            .await
            .unwrap()
            .into_parts();
        backend
            .collection_store()
            .delete_collection(id, &EventContext::system())
            .await
            .unwrap()
            .into_value();
        if !delete_group {
            delete_backend_group(&backend, owner.id()).await;
        }
        assert_eq!((initial.get(), revision.get(), grants.len()), (1, 2, 0));
    }
}

#[rstest]
#[case::unsupported_field(FilterField::ClassId, SearchOperator::Equals { is_negated: false }, "1")]
#[case::invalid_comparison(FilterField::Revision, SearchOperator::Contains { is_negated: false }, "1")]
#[case::too_many_ids(FilterField::Id, SearchOperator::Equals { is_negated: false }, "1-51")]
#[actix_web::test]
async fn every_backend_rejects_invalid_catalog_filters_before_scanning(
    #[case] field: FilterField,
    #[case] operator: SearchOperator,
    #[case] value: &str,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let visibility = StorageVisibility::new(
            principal_id(i32::MAX),
            true,
            None::<Vec<StorageAuthorizationPermission>>,
            Some(StorageResourceScope::new([], [], [])),
        );
        let filter = ParsedQueryParam::from_parts(field.clone(), operator.clone(), value).unwrap();
        let options = QueryOptions::new(vec![filter], vec![], Some(1), None, true).unwrap();
        let result = backend
            .list_collections(StorageCatalogListQuery::new(options, visibility))
            .await;
        assert!(matches!(result, Err(error) if error.kind() == StorageErrorKind::InvalidInput));
    }
}

#[actix_web::test]
async fn every_backend_combines_structured_class_predicates_before_counting() {
    use hubuum_query::{StructuredQueryExpression as Expr, StructuredQueryField as Field};
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let fixture = create_backend_relation_fixture(&backend, &prefix("structured")).await;
        let visibility = StorageVisibility::new(
            principal_id(i32::MAX),
            true,
            None::<Vec<StorageAuthorizationPermission>>,
            Some(StorageResourceScope::new([fixture.collection.id()], [], [])),
        );
        let equal = |field, value| {
            ParsedQueryParam::from_parts(field, SearchOperator::Equals { is_negated: false }, value)
                .unwrap()
        };
        let id = fixture.classes[0].id().id();
        let mut options = QueryOptions::new(vec![], vec![], Some(1), None, true).unwrap();
        options.set_structured_filter(Some(Expr::And(vec![
            Expr::Field {
                field: Field::CollectionId,
                parameter: equal(
                    FilterField::Collections,
                    fixture.collection.id().id().to_string(),
                ),
            },
            Expr::Not(Box::new(Expr::Or(vec![
                Expr::Field {
                    field: Field::Id,
                    parameter: equal(FilterField::Id, fixture.classes[1].id().id().to_string()),
                },
                Expr::Field {
                    field: Field::ValidateSchema,
                    parameter: equal(FilterField::ValidateSchema, "true".into()),
                },
            ]))),
        ])));
        let page = Catalog::Classes
            .list(&backend, StorageCatalogListQuery::new(options, visibility))
            .await;
        delete_backend_relation_fixture(&backend, fixture).await;
        assert_eq!(page, (vec![id], Some(1)));
    }
}
