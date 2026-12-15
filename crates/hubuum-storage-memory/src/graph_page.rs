//! Single-root queries select a canonical path to each reachable node before
//! applying endpoint filters, counting and seeking on the graph projection.

use std::collections::BTreeMap;

use hubuum_query::{
    FilterField as Field, ParsedQueryParam, QueryOptions, SearchOperator, TraversalBudget,
    parse_integer_list,
};
use hubuum_storage_core::{
    StorageAuthorizationPermission as Permission, StorageClass, StorageClassGraphRow, StorageError,
    StorageObject, StorageObjectGraphRow, StoragePage, StorageRelationGraphQuery,
};

use crate::MemoryState;
use crate::graph_walk::paths;
use crate::object_filters::{FilterKind, ValueFilter};
use crate::paging::{Column, PageRecord, Predicate, column_predicate, page_records};
use crate::support::{graph_class, graph_object, invalid_contract_value};
use crate::visibility::{VisibleResources, required_permissions};

struct Row<'a, T> {
    root: &'a T,
    target: &'a T,
    // State keys also serve as the integer-array cursor projection.
    path: Vec<i32>,
}

impl<T> Row<'_, T> {
    fn depth(&self) -> i32 {
        (self.path.len() - 1) as i32
    }
}

impl PageRecord for Row<'_, StorageClass> {
    const TIE_BREAKERS: &'static [Field] = &[Field::Path, Field::ClassId];

    fn column(field: &Field) -> Option<Column<Self>> {
        Some(match field {
            Field::ClassFrom => Column::Integer(|r| r.root.id().id().into()),
            Field::Id | Field::ClassTo | Field::ClassId | Field::Classes => {
                Column::Integer(|r| r.target.id().id().into())
            }
            Field::CollectionsFrom => Column::Integer(|r| r.root.collection_id().id().into()),
            Field::Collections | Field::CollectionId | Field::CollectionsTo => {
                Column::Integer(|r| r.target.collection_id().id().into())
            }
            Field::NameFrom => Column::Text(|r| r.root.name()),
            Field::Name | Field::NameTo => Column::Text(|r| r.target.name()),
            Field::DescriptionFrom => Column::Text(|r| r.root.description()),
            Field::Description | Field::DescriptionTo => Column::Text(|r| r.target.description()),
            Field::CreatedAtFrom => Column::Timestamp(|r| r.root.created_at()),
            Field::CreatedAt | Field::CreatedAtTo => Column::Timestamp(|r| r.target.created_at()),
            Field::UpdatedAtFrom => Column::Timestamp(|r| r.root.updated_at()),
            Field::UpdatedAt | Field::UpdatedAtTo => Column::Timestamp(|r| r.target.updated_at()),
            Field::Depth => Column::Integer(|r| r.depth().into()),
            Field::Path => Column::Path(|r| &r.path),
            _ => return None,
        })
    }
}

impl PageRecord for Row<'_, StorageObject> {
    const TIE_BREAKERS: &'static [Field] = &[Field::Path, Field::Id];

    fn predicate<'a>(filter: &ParsedQueryParam) -> Result<Predicate<'a, Self>, StorageError>
    where
        Self: 'a,
    {
        match filter.field() {
            Field::JsonDataFrom | Field::JsonDataTo => {
                let predicate = ValueFilter::new(filter, FilterKind::Json)?;
                let from = *filter.field() == Field::JsonDataFrom;
                Ok(Box::new(move |row| {
                    let object = if from { row.root } else { row.target };
                    predicate.document(Some(object.data()))
                }))
            }
            _ => column_predicate(filter),
        }
    }

    fn column(field: &Field) -> Option<Column<Self>> {
        Some(match field {
            Field::ObjectFrom => Column::Integer(|r| r.root.id().id().into()),
            Field::Id | Field::ObjectTo => Column::Integer(|r| r.target.id().id().into()),
            Field::ClassFrom => Column::Integer(|r| r.root.class_id().id().into()),
            Field::ClassTo | Field::ClassId | Field::Classes => {
                Column::Integer(|r| r.target.class_id().id().into())
            }
            Field::CollectionsFrom => Column::Integer(|r| r.root.collection_id().id().into()),
            Field::Collections | Field::CollectionId | Field::CollectionsTo => {
                Column::Integer(|r| r.target.collection_id().id().into())
            }
            Field::NameFrom => Column::Text(|r| r.root.name()),
            Field::Name | Field::NameTo => Column::Text(|r| r.target.name()),
            Field::DescriptionFrom => Column::Text(|r| r.root.description()),
            Field::Description | Field::DescriptionTo => Column::Text(|r| r.target.description()),
            Field::CreatedAtFrom => Column::Timestamp(|r| r.root.created_at()),
            Field::CreatedAt | Field::CreatedAtTo => Column::Timestamp(|r| r.target.created_at()),
            Field::UpdatedAtFrom => Column::Timestamp(|r| r.root.updated_at()),
            Field::UpdatedAt | Field::UpdatedAtTo => Column::Timestamp(|r| r.target.updated_at()),
            Field::Depth => Column::Integer(|r| r.depth().into()),
            Field::Path => Column::Path(|r| &r.path),
            _ => return None,
        })
    }
}

// Restrict work only for positive upper bounds. A lower bound must not
// prevent traversal through shallower intermediates.
fn max_depth(options: &QueryOptions, budget: TraversalBudget) -> Result<i32, StorageError> {
    let mut depth = budget.max_depth();
    for filter in options
        .filters()
        .iter()
        .filter(|f| *f.field() == Field::Depth)
    {
        let values = parse_integer_list(filter.value())
            .map_err(|e| StorageError::invalid_input(e.to_string()))?;
        let upper = match filter.operator() {
            SearchOperator::Equals { is_negated: false }
            | SearchOperator::Between { is_negated: false } => values.into_iter().max(),
            SearchOperator::Lte { is_negated: false } => values.into_iter().min(),
            SearchOperator::Lt { is_negated: false } => {
                values.into_iter().min().map(|v| v.saturating_sub(1))
            }
            _ => None,
        };
        if let Some(upper) = upper {
            depth = depth.min(upper);
        }
    }
    Ok(depth)
}

fn rows<'a, T>(
    nodes: &'a BTreeMap<i32, T>,
    root_id: i32,
    edges: impl Iterator<Item = (i32, i32)>,
    options: &QueryOptions,
    budget: TraversalBudget,
    canonical_pair: bool,
) -> Result<Vec<Row<'a, T>>, StorageError> {
    let Some(root) = nodes.get(&root_id) else {
        return Ok(Vec::new());
    };
    let mut adjacency = BTreeMap::<_, Vec<_>>::new();
    for (from, to) in edges {
        adjacency.entry(from).or_default().push(to);
        adjacency.entry(to).or_default().push(from);
    }
    let mut remaining = budget.max_work_rows() as usize;
    let mut paths = paths(
        &adjacency,
        &[root_id],
        max_depth(options, budget)?,
        &mut remaining,
    )?;
    // The class reachability cache chooses ties from the smaller endpoint.
    // An object walk always chooses ties starting at the requested root.
    paths.sort_unstable_by(|a, b| {
        (a.last(), a.len()).cmp(&(b.last(), b.len())).then_with(|| {
            if canonical_pair && a.last() < a.first() {
                a.iter().rev().cmp(b.iter().rev())
            } else {
                a.cmp(b)
            }
        })
    });
    paths.dedup_by(|a, b| a.last() == b.last());
    Ok(paths
        .into_iter()
        .map(|path| {
            let target = &nodes[path.last().expect("nonempty walk")];
            Row { root, target, path }
        })
        .collect())
}

pub(super) fn classes(
    state: &MemoryState,
    query: StorageRelationGraphQuery,
) -> Result<StoragePage<StorageClassGraphRow>, StorageError> {
    let (root, budget, options, visibility) = query.into_parts();
    let permissions = required_permissions(
        options.filters(),
        &[Permission::ReadClass, Permission::ReadClassRelation],
    )?;
    let visible = VisibleResources::new(state, &visibility, &permissions);
    let edges = state
        .class_relations
        .values()
        .map(|edge| (edge.from_class_id().id(), edge.to_class_id().id()))
        .filter(|(a, b)| {
            [a, b]
                .into_iter()
                .all(|id| state.classes.get(id).is_some_and(|row| visible.class(row)))
        });
    let rows = rows(&state.classes, root.id(), edges, &options, budget, true)?;
    page_records(rows.iter(), &options, |row| {
        StorageClassGraphRow::try_new(
            graph_class(row.root)?,
            graph_class(row.target)?,
            row.depth(),
            row.path.iter().map(|id| state.classes[id].id()).collect(),
        )
        .map_err(invalid_contract_value)
    })
}

pub(super) fn objects(
    state: &MemoryState,
    query: StorageRelationGraphQuery,
) -> Result<StoragePage<StorageObjectGraphRow>, StorageError> {
    let (root, budget, options, visibility) = query.into_parts();
    let permissions = required_permissions(
        options.filters(),
        &[Permission::ReadObject, Permission::ReadObjectRelation],
    )?;
    let visible = VisibleResources::new(state, &visibility, &permissions);
    let edges = state
        .object_relations
        .values()
        .map(|edge| (edge.from_object_id().id(), edge.to_object_id().id()))
        .filter(|(a, b)| {
            [a, b]
                .into_iter()
                .all(|id| state.objects.get(id).is_some_and(|row| visible.object(row)))
        });
    let rows = rows(&state.objects, root.id(), edges, &options, budget, false)?;
    page_records(rows.iter(), &options, |row| {
        StorageObjectGraphRow::try_new(
            graph_object(row.root)?,
            graph_object(row.target)?,
            row.depth(),
            row.path.iter().map(|id| state.objects[id].id()).collect(),
        )
        .map_err(invalid_contract_value)
    })
}
