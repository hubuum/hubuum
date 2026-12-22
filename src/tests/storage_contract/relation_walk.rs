use super::*;
use hubuum_query::TraversalBudget;
use hubuum_storage_conformance::verify_related_object_limits;
use hubuum_storage_core::StorageResourceScope;
use rstest::rstest;

fn visible() -> StorageVisibility {
    StorageVisibility::new(
        principal_id(i32::MAX),
        true,
        None::<Vec<StorageAuthorizationPermission>>,
        None,
    )
}

// Both roots have edges to both targets. Each root reaches the other
// by two different paths of length two.
struct Diamond {
    fixture: BackendRelationFixture,
    extra_edges: Vec<ObjectRelationId>,
}

impl Diamond {
    async fn create(backend: &StorageHandle) -> Self {
        let needle = prefix("walk");
        let mut fixture = create_backend_relation_fixture(backend, &needle).await;
        for (class, name) in fixture.classes.iter().zip(["second", "a"]) {
            let resolved = backend
                .class_store()
                .resolve_class(StorageClassSelector::Id(class.id()))
                .await
                .unwrap();
            let object = backend
                .object_store()
                .create_object(
                    &resolved,
                    StorageObjectCreate::new(
                        format!("{needle}_{name}"),
                        fixture.collection.id(),
                        class.id(),
                        serde_json::json!({}),
                        "walk",
                    ),
                    &EventContext::system(),
                )
                .await
                .unwrap()
                .into_value();
            fixture.objects.push(object);
        }
        let mut extra_edges = Vec::new();
        for (from, to) in [(0, 3), (1, 2), (2, 3)] {
            let request = StorageObjectRelationCreate::new(
                fixture.objects[from].id(),
                fixture.objects[to].id(),
                fixture.class_relation_id,
            );
            let prepared = backend
                .object_relation_store()
                .prepare_object_relation(StorageObjectRelationCreateSelector::Explicit(request))
                .await
                .unwrap();
            let row = backend
                .object_relation_store()
                .create_object_relation(&prepared, &EventContext::system())
                .await
                .unwrap()
                .into_value();
            extra_edges.push(ObjectRelationId::from(row.relation().metadata().id()));
        }
        Self {
            fixture,
            extra_edges,
        }
    }

    fn ids(&self) -> [ObjectId; 4] {
        std::array::from_fn(|i| self.fixture.objects[i].id())
    }

    async fn delete(self, backend: &StorageHandle) {
        for id in self.extra_edges {
            let resolved = backend
                .object_relation_store()
                .resolve_object_relation(StorageObjectRelationSelector::Id(id))
                .await
                .unwrap();
            backend
                .object_relation_store()
                .delete_object_relation(&resolved, &EventContext::system())
                .await
                .unwrap()
                .into_value();
        }
        delete_backend_relation_fixture(backend, self.fixture).await;
    }
}

#[actix_web::test]
async fn every_backend_ranks_and_limits_includes_per_root() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let graph = Diamond::create(&backend).await;
        let [first, _, second, _] = graph.ids();
        let result = verify_related_object_limits(
            &backend,
            [first, second],
            &graph.fixture.objects[3],
            visible(),
        )
        .await;
        graph.delete(&backend).await;
        result.unwrap();
    }
}

#[rstest]
#[case::canonical(false)]
#[case::all_paths(true)]
#[actix_web::test]
async fn every_backend_walks_distinct_acyclic_paths(#[case] preserve: bool) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let graph = Diamond::create(&backend).await;
        let [root, left, target, right] = graph.ids();
        let budget = TraversalBudget::new(2, 4).unwrap();
        let query = StorageRelatedObjectsForRootsQuery::new(
            [root],
            graph.fixture.classes[0].id(),
            visible(),
        )
        .traversal_budget(budget)
        .preserve_alternative_paths(preserve)
        .limit(10);
        let paths = backend
            .list_related_objects_for_roots(query)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.into_parts().1.into_parts().3)
            .collect::<Vec<_>>();
        let query =
            StorageBidirectionalRelatedObjectsQuery::new([root], budget, 10, preserve, visible());
        let hydrated = backend
            .list_bidirectionally_related_objects_for_roots(query)
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.into_parts().3)
            .collect::<Vec<_>>();
        graph.delete(&backend).await;
        let mut expected = vec![vec![root, left, target]];
        if preserve {
            expected.push(vec![root, right, target]);
        }
        assert_eq!(paths, expected);
        expected.insert(0, vec![root, left]);
        expected.push(vec![root, right]);
        assert_eq!(hydrated, expected);
    }
}

#[rstest]
#[case::denied_permission(true)]
#[case::hidden_intermediate(false)]
#[actix_web::test]
async fn every_backend_applies_visibility_at_each_hop(#[case] denied: bool) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let graph = Diamond::create(&backend).await;
        let [root, _, target, _] = graph.ids();
        let visibility = StorageVisibility::new(
            principal_id(i32::MAX),
            true,
            denied.then_some([StorageAuthorizationPermission::ReadObject]),
            (!denied).then(|| StorageResourceScope::new([], [], [root, target])),
        );
        let budget = TraversalBudget::new(2, 10).unwrap();
        let query = StorageRelatedObjectsForRootsQuery::new(
            [root],
            graph.fixture.classes[1].id(),
            visibility.clone(),
        )
        .traversal_budget(budget);
        let included = backend.list_related_objects_for_roots(query).await.unwrap();
        let query =
            StorageBidirectionalRelatedObjectsQuery::new([root], budget, 10, false, visibility);
        let hydrated = backend
            .list_bidirectionally_related_objects_for_roots(query)
            .await
            .unwrap();
        graph.delete(&backend).await;
        assert!(included.is_empty() && hydrated.is_empty());
    }
}

#[actix_web::test]
async fn every_backend_charges_walk_work_before_limiting_results() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let graph = Diamond::create(&backend).await;
        let [root, ..] = graph.ids();
        let query = StorageRelatedObjectsForRootsQuery::new(
            [root],
            graph.fixture.classes[1].id(),
            visible(),
        )
        .traversal_budget(TraversalBudget::new(2, 3).unwrap())
        .limit(1);
        let result = backend.list_related_objects_for_roots(query).await;
        graph.delete(&backend).await;
        assert_eq!(result.unwrap_err().kind(), StorageErrorKind::InvalidInput);
    }
}

#[rstest]
#[case::zero(0)]
#[case::exceeded(1)]
#[case::exact(2)]
#[actix_web::test]
async fn every_backend_enforces_combined_hydration_limit(#[case] limit: usize) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let fixture = create_backend_relation_fixture(&backend, &prefix("capture")).await;
        let roots = fixture.objects.iter().map(StorageObject::id);
        let query = StorageBidirectionalRelatedObjectsQuery::new(
            roots,
            TraversalBudget::new(1, 2).unwrap(),
            1,
            false,
            visible(),
        )
        .with_capture_limit(limit);
        let result = backend
            .list_bidirectionally_related_objects_for_roots(query)
            .await;
        delete_backend_relation_fixture(&backend, fixture).await;
        if limit < 2 {
            assert_eq!(result.unwrap_err().kind(), StorageErrorKind::InvalidInput);
        } else {
            assert_eq!(result.unwrap().len(), 2);
        }
    }
}

#[rstest]
#[case::outgoing(StorageRelatedDirection::Outgoing, 3)]
#[case::incoming(StorageRelatedDirection::Incoming, 1)]
#[case::either(StorageRelatedDirection::Any, 1)]
#[actix_web::test]
async fn every_backend_filters_direction_before_ranking(
    #[case] direction: StorageRelatedDirection,
    #[case] target: usize,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let graph = Diamond::create(&backend).await;
        let ids = graph.ids();
        let query = StorageRelatedObjectsForRootsQuery::new(
            [ids[2]],
            graph.fixture.classes[1].id(),
            visible(),
        )
        .class_relation_id(Some(graph.fixture.class_relation_id))
        .direction(direction)
        .sort(StorageRelatedSort::CreatedAt)
        .limit(1);
        let rows = backend.list_related_objects_for_roots(query).await.unwrap();
        graph.delete(&backend).await;
        let paths = rows
            .into_iter()
            .map(|row| row.into_parts().1.into_parts().3)
            .collect::<Vec<_>>();
        assert_eq!(paths, [vec![ids[2], ids[target]]]);
    }
}

#[rstest]
#[case::coalesced(false, 1)]
#[case::preserved(true, 2)]
#[actix_web::test]
async fn every_backend_ranks_duplicate_roots_together(
    #[case] preserve: bool,
    #[case] expected: usize,
) {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let fixture = create_backend_relation_fixture(&backend, &prefix("duplicates")).await;
        let root = fixture.objects[0].id();
        let query = StorageRelatedObjectsForRootsQuery::new(
            [root, root, root],
            fixture.classes[1].id(),
            visible(),
        )
        .preserve_alternative_paths(preserve)
        .limit(2);
        let rows = backend.list_related_objects_for_roots(query).await.unwrap();
        delete_backend_relation_fixture(&backend, fixture).await;
        assert_eq!(rows.len(), expected);
    }
}

#[actix_web::test]
async fn every_backend_requires_both_relation_endpoints_to_be_visible() {
    let _permit = postgres_permit().await;
    for backend in available_backends() {
        let fixture = create_backend_relation_fixture(&backend, &prefix("scoped_edges")).await;
        let visibility = StorageVisibility::new(
            principal_id(i32::MAX),
            true,
            None::<Vec<StorageAuthorizationPermission>>,
            Some(StorageResourceScope::new([], [fixture.classes[0].id()], [])),
        );
        let class_ids = fixture
            .classes
            .iter()
            .map(|row| ResourceId::new(row.id().id()).unwrap());
        let object_ids = fixture
            .objects
            .iter()
            .map(|row| ResourceId::new(row.id().id()).unwrap());
        let classes = backend
            .list_class_relations_touching_ids(StorageRelationIdsQuery::new(
                class_ids,
                visibility.clone(),
            ))
            .await
            .unwrap();
        let objects = backend
            .list_object_relations_between_ids(StorageRelationIdsQuery::new(object_ids, visibility))
            .await
            .unwrap();
        delete_backend_relation_fixture(&backend, fixture).await;
        assert!(classes.is_empty() && objects.is_empty());
    }
}
