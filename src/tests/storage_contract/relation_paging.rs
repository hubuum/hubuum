use super::*;
use hubuum_query::{
    CursorValue, QueryContinuation, SortParam, TraversalBudget, encode_cursor_values,
};
use hubuum_storage_core::StorageResourceScope;
use rstest::rstest;
use serde_json::json;

#[derive(Debug, Clone, Copy)]
enum Kind {
    Class,
    Object,
}

struct Chain {
    fixture: BackendRelationFixture,
    nodes: [i32; 3],
    edges: [i32; 2],
    kind: Kind,
}

impl Chain {
    async fn create(backend: &StorageHandle, kind: Kind) -> Self {
        let fixture = create_backend_relation_fixture(backend, &prefix("chain")).await;
        let context = EventContext::system();
        let (nodes, edges) = match kind {
            Kind::Class => {
                let last = backend
                    .class_store()
                    .create_class(
                        StorageClassCreate::builder(prefix("third"), fixture.collection.id(), "")
                            .build(),
                        &context,
                    )
                    .await
                    .unwrap()
                    .into_value();
                let prepared = backend
                    .class_relation_store()
                    .prepare_class_relation(
                        StorageClassRelationCreate::builder(fixture.classes[1].id(), last.id())
                            .build(),
                    )
                    .await
                    .unwrap();
                let edge = backend
                    .class_relation_store()
                    .create_class_relation(&prepared, &context)
                    .await
                    .unwrap()
                    .into_value();
                (
                    [
                        fixture.classes[0].id().id(),
                        fixture.classes[1].id().id(),
                        last.id().id(),
                    ],
                    [
                        fixture.class_relation_id.id(),
                        edge.relation().metadata().id().id(),
                    ],
                )
            }
            Kind::Object => {
                let class = backend
                    .class_store()
                    .resolve_class(StorageClassSelector::Id(fixture.classes[0].id()))
                    .await
                    .unwrap();
                let last = backend
                    .object_store()
                    .create_object(
                        &class,
                        StorageObjectCreate::new(
                            prefix("third"),
                            fixture.collection.id(),
                            fixture.classes[0].id(),
                            json!({}),
                            "",
                        ),
                        &context,
                    )
                    .await
                    .unwrap()
                    .into_value();
                let prepared = backend
                    .object_relation_store()
                    .prepare_object_relation(StorageObjectRelationCreateSelector::Explicit(
                        StorageObjectRelationCreate::new(
                            fixture.objects[1].id(),
                            last.id(),
                            fixture.class_relation_id,
                        ),
                    ))
                    .await
                    .unwrap();
                let edge = backend
                    .object_relation_store()
                    .create_object_relation(&prepared, &context)
                    .await
                    .unwrap()
                    .into_value();
                (
                    [
                        fixture.objects[0].id().id(),
                        fixture.objects[1].id().id(),
                        last.id().id(),
                    ],
                    [
                        fixture.object_relation_id.id(),
                        edge.relation().metadata().id().id(),
                    ],
                )
            }
        };
        Self {
            fixture,
            nodes,
            edges,
            kind,
        }
    }

    async fn delete(self, backend: &StorageHandle) {
        backend
            .collection_store()
            .delete_collection(self.fixture.collection.id(), &EventContext::system())
            .await
            .unwrap()
            .into_value();
        delete_backend_group(backend, self.fixture.owner_group.id()).await;
    }

    fn visibility(&self) -> StorageVisibility {
        StorageVisibility::new(
            principal_id(i32::MAX),
            true,
            None::<Vec<StorageAuthorizationPermission>>,
            Some(StorageResourceScope::new(
                [self.fixture.collection.id()],
                [],
                [],
            )),
        )
    }

    async fn list(
        &self,
        backend: &StorageHandle,
        options: QueryOptions,
        touching: bool,
    ) -> (Vec<i32>, Option<i64>) {
        let middle = ResourceId::new(self.nodes[1]).unwrap();
        let list = || StorageRelationListQuery::new(options.clone(), self.visibility());
        let anchored =
            || StorageRelationTouchingQuery::new(middle, options.clone(), self.visibility());
        match self.kind {
            Kind::Class => {
                let (rows, total) = if touching {
                    backend.list_class_relations_touching(anchored()).await
                } else {
                    backend.list_class_relations(list()).await
                }
                .unwrap()
                .into_parts();
                (rows.iter().map(|r| r.metadata().id().id()).collect(), total)
            }
            Kind::Object => {
                let (rows, total) = if touching {
                    backend.list_object_relations_touching(anchored()).await
                } else {
                    backend.list_object_relations(list()).await
                }
                .unwrap()
                .into_parts();
                (rows.iter().map(|r| r.metadata().id().id()).collect(), total)
            }
        }
    }

    async fn graph(
        &self,
        backend: &StorageHandle,
        options: QueryOptions,
        budget: TraversalBudget,
        visibility: StorageVisibility,
    ) -> Result<(Vec<Vec<i32>>, Option<i64>), StorageError> {
        let query = StorageRelationGraphQuery::new(
            ResourceId::new(self.nodes[0]).unwrap(),
            budget,
            options,
            visibility,
        );
        match self.kind {
            Kind::Class => {
                let (rows, total) = backend.list_related_classes(query).await?.into_parts();
                Ok((
                    rows.into_iter()
                        .map(|row| row.into_parts().3.into_iter().map(ClassId::id).collect())
                        .collect(),
                    total,
                ))
            }
            Kind::Object => {
                let (rows, total) = backend.list_related_objects(query).await?.into_parts();
                Ok((
                    rows.into_iter()
                        .map(|row| row.into_parts().3.into_iter().map(ObjectId::id).collect())
                        .collect(),
                    total,
                ))
            }
        }
    }
}

#[rstest]
#[case::class(Kind::Class, FilterField::ClassFrom)]
#[case::object(Kind::Object, FilterField::ObjectFrom)]
#[actix_web::test]
async fn every_backend_seeks_relation_pages(
    #[case] kind: Kind,
    #[case] field: FilterField,
    #[values(false, true)] touching: bool,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let chain = Chain::create(&backend, kind).await;
        let [first, second] = chain.edges;
        let sorts = [
            SortParam::new(field.clone(), true),
            SortParam::new(FilterField::Id, false),
        ];
        let values = vec![
            CursorValue::Integer(chain.nodes[1].into()),
            CursorValue::Integer(second.into()),
        ];
        let mut options =
            QueryOptions::new(vec![], vec![sorts[0].clone()], Some(1), None, true).unwrap();
        let initial = chain.list(&backend, options.clone(), touching).await;
        options
            .set_cursor(Some(encode_cursor_values(&sorts, values.clone()).unwrap()))
            .unwrap();
        let public = chain.list(&backend, options.clone(), touching).await;
        options.set_continuation(QueryContinuation::new(&sorts, values).unwrap());
        let typed = chain.list(&backend, options, touching).await;
        chain.delete(&backend).await;
        assert_eq!(public, typed);
        assert_eq!(
            [initial, public],
            [(vec![second], Some(2)), (vec![first], Some(2))]
        );
    }
}

#[rstest]
#[case::class(Kind::Class, FilterField::ClassId)]
#[case::object(Kind::Object, FilterField::Id)]
#[actix_web::test]
async fn every_backend_pages_recursive_graph_paths(#[case] kind: Kind, #[case] id: FilterField) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let chain = Chain::create(&backend, kind).await;
        let short = chain.nodes[..2].to_vec();
        let long = chain.nodes.to_vec();
        let budget = TraversalBudget::new(2, 2).unwrap();
        let mut options = QueryOptions::new(vec![], vec![], Some(1), None, true).unwrap();
        let first = chain
            .graph(&backend, options.clone(), budget, chain.visibility())
            .await
            .unwrap();
        let sorts = [
            SortParam::new(FilterField::Path, false),
            SortParam::new(id.clone(), false),
        ];
        let values = vec![
            CursorValue::IntegerArray(short.clone()),
            CursorValue::Integer(chain.nodes[1].into()),
        ];
        options
            .set_cursor(Some(encode_cursor_values(&sorts, values.clone()).unwrap()))
            .unwrap();
        let second = chain
            .graph(&backend, options.clone(), budget, chain.visibility())
            .await
            .unwrap();
        options.set_continuation(QueryContinuation::new(&sorts, values).unwrap());
        let typed = chain
            .graph(&backend, options, budget, chain.visibility())
            .await
            .unwrap();
        chain.delete(&backend).await;
        assert_eq!(typed, second);
        assert_eq!(
            [first, second],
            [(vec![short], Some(2)), (vec![long], Some(2))]
        );
    }
}

#[rstest]
#[case::class(Kind::Class)]
#[case::object(Kind::Object)]
#[actix_web::test]
async fn every_backend_filters_depth_after_traversing_intermediate_nodes(#[case] kind: Kind) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let chain = Chain::create(&backend, kind).await;
        let long = chain.nodes.to_vec();
        let depth = ParsedQueryParam::from_parts(
            FilterField::Depth,
            SearchOperator::Equals { is_negated: false },
            "2",
        )
        .unwrap();
        let options = QueryOptions::new(vec![depth], vec![], Some(1), None, true).unwrap();
        let page = chain
            .graph(
                &backend,
                options,
                TraversalBudget::new(2, 2).unwrap(),
                chain.visibility(),
            )
            .await
            .unwrap();
        chain.delete(&backend).await;
        assert_eq!(page, (vec![long], Some(1)));
    }
}

#[rstest]
#[case::class(Kind::Class)]
#[case::object(Kind::Object)]
#[actix_web::test]
async fn every_backend_excludes_paths_through_hidden_nodes(#[case] kind: Kind) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let chain = Chain::create(&backend, kind).await;
        let endpoints = [chain.nodes[0], chain.nodes[2]];
        let scope = match kind {
            Kind::Class => {
                StorageResourceScope::new([], endpoints.map(|id| ClassId::new(id).unwrap()), [])
            }
            Kind::Object => {
                StorageResourceScope::new([], [], endpoints.map(|id| ObjectId::new(id).unwrap()))
            }
        };
        let visibility = StorageVisibility::new(
            principal_id(i32::MAX),
            true,
            None::<Vec<StorageAuthorizationPermission>>,
            Some(scope),
        );
        let options = QueryOptions::new(vec![], vec![], Some(1), None, true).unwrap();
        let page = chain
            .graph(
                &backend,
                options,
                TraversalBudget::new(2, 2).unwrap(),
                visibility,
            )
            .await
            .unwrap();
        chain.delete(&backend).await;
        assert_eq!(page, (vec![], Some(0)));
    }
}

#[rstest]
#[case::class(Kind::Class)]
#[case::object(Kind::Object)]
#[actix_web::test]
async fn memory_walks_charge_work_before_applying_page_limits(#[case] kind: Kind) {
    let backend = StorageHandle::from_registered_backend(MemoryStorage::new());
    let chain = Chain::create(&backend, kind).await;
    let options = QueryOptions::new(vec![], vec![], Some(1), None, false).unwrap();
    let result = chain
        .graph(
            &backend,
            options,
            TraversalBudget::new(2, 1).unwrap(),
            chain.visibility(),
        )
        .await;
    chain.delete(&backend).await;
    assert_eq!(result.unwrap_err().kind(), StorageErrorKind::InvalidInput);
}

#[rstest]
#[case::class_name(Kind::Class)]
#[case::object_id(Kind::Object)]
#[actix_web::test]
async fn every_backend_filters_relation_endpoints_before_counting(
    #[case] kind: Kind,
    #[values(false, true)] touching: bool,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let chain = Chain::create(&backend, kind).await;
        let (field, value) = match kind {
            Kind::Class => (
                FilterField::ClassFromName,
                chain.fixture.classes[1].name().to_owned(),
            ),
            Kind::Object => (FilterField::ObjectFrom, chain.nodes[1].to_string()),
        };
        let filter = ParsedQueryParam::from_parts(
            field,
            SearchOperator::Equals { is_negated: false },
            value,
        )
        .unwrap();
        let options = QueryOptions::new(vec![filter], vec![], Some(1), None, true).unwrap();
        let page = chain.list(&backend, options, touching).await;
        let expected = chain.edges[1];
        chain.delete(&backend).await;
        assert_eq!(page, (vec![expected], Some(1)));
    }
}
