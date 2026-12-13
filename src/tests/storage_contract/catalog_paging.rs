use super::*;
use hubuum_query::{CursorValue, QueryContinuation, SortParam, encode_cursor_values};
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
