//! Bounded graph walks for includes and template hydration. Keep only
//! references and paths until each root's result has been ranked and capped.

use std::collections::BTreeMap;

use hubuum_domain::{ClassId, ClassRelationId, ObjectId};
use hubuum_query::TraversalBudget;
use hubuum_storage_core::{
    StorageAuthorizationPermission, StorageBidirectionalRelatedObjectsQuery, StorageError,
    StorageGraphCapture, StorageObject, StorageObjectGraphRow, StorageRelatedDirection,
    StorageRelatedObjectForRootRow, StorageRelatedObjectIncludeRow,
    StorageRelatedObjectsForRootsQuery, StorageRelatedSort, StorageVisibility,
};

use crate::MemoryState;
use crate::support::{graph_object, invalid_contract_value};
use crate::visibility::VisibleResources;

struct Visit<'a> {
    target: &'a StorageObject,
    path: Vec<ObjectId>,
}

impl Visit<'_> {
    fn depth(&self) -> i32 {
        // TraversalBudget bounds path length to MAX_TRAVERSAL_DEPTH + 1.
        (self.path.len() - 1) as i32
    }
}

enum Ranking {
    Descendant,
    Include(ClassId, StorageRelatedSort),
}

struct Walk<'a> {
    roots: Vec<ObjectId>,
    class_relation_id: Option<ClassRelationId>,
    direction: StorageRelatedDirection,
    traversal: TraversalBudget,
    per_root_limit: i32,
    preserve_alternative_paths: bool,
    visibility: &'a StorageVisibility,
    ranking: Ranking,
}

impl Walk<'_> {
    fn edges<'a>(&self, state: &'a MemoryState) -> BTreeMap<ObjectId, Vec<&'a StorageObject>> {
        let visible = VisibleResources::new(
            state,
            self.visibility,
            &[
                StorageAuthorizationPermission::ReadObject,
                StorageAuthorizationPermission::ReadObjectRelation,
            ],
        );
        let mut edges = BTreeMap::<_, Vec<_>>::new();
        for relation in state.object_relations.values() {
            if self
                .class_relation_id
                .is_some_and(|id| relation.class_relation_id() != id)
            {
                continue;
            }
            let Some(from) = state.objects.get(&relation.from_object_id().id()) else {
                continue;
            };
            let Some(to) = state.objects.get(&relation.to_object_id().id()) else {
                continue;
            };
            if !visible.object(from) || !visible.object(to) {
                continue;
            }
            if self.direction != StorageRelatedDirection::Incoming {
                edges.entry(from.id()).or_default().push(to);
            }
            if self.direction != StorageRelatedDirection::Outgoing {
                edges.entry(to.id()).or_default().push(from);
            }
        }
        edges
    }

    fn rank(&self, visits: &mut Vec<Visit<'_>>) {
        // The first path per target is the shortest, then lexically first.
        visits.sort_unstable_by(|a, b| {
            (a.target.id(), a.depth(), &a.path).cmp(&(b.target.id(), b.depth(), &b.path))
        });
        if !self.preserve_alternative_paths {
            visits.dedup_by_key(|visit| visit.target.id());
        }
        if let Ranking::Include(class, sort) = self.ranking {
            visits.retain(|visit| visit.target.class_id() == class);
            visits.sort_unstable_by(|a, b| {
                match sort {
                    StorageRelatedSort::Path => a.path.cmp(&b.path),
                    StorageRelatedSort::Name => a.target.name().cmp(b.target.name()),
                    StorageRelatedSort::CreatedAt => {
                        a.target.created_at().cmp(&b.target.created_at())
                    }
                }
                .then_with(|| a.target.id().cmp(&b.target.id()))
                .then_with(|| a.path.cmp(&b.path))
            });
        }
    }

    fn collect<T>(
        mut self,
        state: &MemoryState,
        mut project: impl FnMut(&StorageObject, Visit<'_>) -> Result<T, StorageError>,
    ) -> Result<Vec<T>, StorageError> {
        if self.roots.is_empty() {
            return Ok(Vec::new());
        }
        let limit = usize::try_from(self.per_root_limit).map_err(|_| {
            StorageError::invalid_input("relation graph result limit cannot be negative")
        })?;
        let edges = self.edges(state);
        let mut remaining = self.traversal.max_work_rows() as usize;
        let mut rows = Vec::new();
        self.roots.sort_unstable();
        for roots in self.roots.chunk_by(|a, b| a == b) {
            let Some(root) = state.objects.get(&roots[0].id()) else {
                continue;
            };
            let mut visits = Vec::new();
            for &id in roots {
                extend_paths(&edges, &[id], id, &mut remaining, &mut visits)?;
            }
            // The growing vector is also the breadth-first work queue.
            let mut index = 0;
            while index < visits.len() && visits[index].depth() < self.traversal.max_depth() {
                let visit = &visits[index];
                let id = visit.target.id();
                let path = visit.path.clone();
                extend_paths(&edges, &path, id, &mut remaining, &mut visits)?;
                index += 1;
            }
            self.rank(&mut visits);
            for visit in visits.into_iter().take(limit) {
                rows.push(project(root, visit)?);
            }
        }
        Ok(rows)
    }
}

fn extend_paths<'a>(
    edges: &BTreeMap<ObjectId, Vec<&'a StorageObject>>,
    path: &[ObjectId],
    id: ObjectId,
    remaining: &mut usize,
    visits: &mut Vec<Visit<'a>>,
) -> Result<(), StorageError> {
    for &target in edges.get(&id).into_iter().flatten() {
        if path.contains(&target.id()) {
            continue;
        }
        *remaining = remaining.checked_sub(1).ok_or_else(|| {
            StorageError::invalid_input("Graph traversal exceeded the server work budget")
        })?;
        let mut next = Vec::with_capacity(path.len() + 1);
        next.extend_from_slice(path);
        next.push(target.id());
        visits.push(Visit { target, path: next });
    }
    Ok(())
}

pub(super) fn includes(
    state: &MemoryState,
    query: StorageRelatedObjectsForRootsQuery,
) -> Result<Vec<StorageRelatedObjectIncludeRow>, StorageError> {
    let (
        roots,
        class_id,
        class_relation_id,
        direction,
        sort,
        traversal,
        per_root_limit,
        preserve_alternative_paths,
        visibility,
    ) = query.into_parts();
    let walk = Walk {
        roots,
        class_relation_id,
        direction,
        traversal,
        per_root_limit,
        preserve_alternative_paths,
        visibility: &visibility,
        ranking: Ranking::Include(class_id, sort),
    };
    let mut capture = StorageGraphCapture::default();
    walk.collect(state, |root, visit| {
        let graph = StorageObjectGraphRow::try_new(
            graph_object(root)?,
            graph_object(visit.target)?,
            visit.depth(),
            visit.path,
        )
        .map_err(invalid_contract_value)?;
        let row = StorageRelatedObjectIncludeRow::try_new(root.id(), graph)
            .map_err(invalid_contract_value)?;
        capture.charge_include(&row)?;
        Ok(row)
    })
}

pub(super) fn hydrate(
    state: &MemoryState,
    query: StorageBidirectionalRelatedObjectsQuery,
) -> Result<Vec<StorageRelatedObjectForRootRow>, StorageError> {
    let mut remaining = query.capture_limit().unwrap_or(usize::MAX);
    let walk = Walk {
        roots: query.root_object_ids().to_vec(),
        class_relation_id: None,
        direction: StorageRelatedDirection::Any,
        traversal: query.traversal_budget(),
        per_root_limit: query.per_root_cap(),
        preserve_alternative_paths: query.preserve_alternative_paths(),
        visibility: query.visibility(),
        ranking: Ranking::Descendant,
    };
    let mut capture = StorageGraphCapture::default();
    walk.collect(state, |root, visit| {
        remaining = remaining.checked_sub(1).ok_or_else(|| {
            StorageError::invalid_input("Hydrated template object limit exceeded")
        })?;
        let row = StorageRelatedObjectForRootRow::try_new(
            root.id(),
            graph_object(visit.target)?,
            visit.depth(),
            visit.path,
        )
        .map_err(invalid_contract_value)?;
        capture.charge_hydration(&row)?;
        Ok(row)
    })
}
