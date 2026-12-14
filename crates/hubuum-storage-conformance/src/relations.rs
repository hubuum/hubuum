use hubuum_domain::ObjectId;
use hubuum_storage_core::{
    RelationQueryStorage, StorageObject, StorageRelatedObjectsForRootsQuery, StorageRelatedSort,
    StorageVisibility,
};

use crate::FixtureError;

/// Check the ordering and per-root limit of a related-object include.
///
/// Supply two distinct roots, each directly connected to the same two visible
/// targets of one class. Give the later target the lexically earlier name and
/// pass it as `first_by_name`. The fixture owns setup and teardown.
///
/// # Errors
///
/// Returns an error for an invalid fixture, a failed read, or any missing,
/// extra, incorrectly ranked or out-of-order result.
pub async fn verify_related_object_limits(
    storage: &dyn RelationQueryStorage,
    mut roots: [ObjectId; 2],
    first_by_name: &StorageObject,
    visibility: StorageVisibility,
) -> Result<(), FixtureError> {
    if roots[0] == roots[1] {
        return Err("related-object fixture requires distinct roots".into());
    }
    roots.sort_unstable();
    let query = StorageRelatedObjectsForRootsQuery::new(
        [roots[1], roots[0]],
        first_by_name.class_id(),
        visibility,
    )
    .sort(StorageRelatedSort::Name)
    .limit(1);
    let rows = storage.list_related_objects_for_roots(query).await?;
    if rows.len() != roots.len() {
        return Err(format!(
            "expected one result for each of two roots, got {} rows",
            rows.len()
        )
        .into());
    }
    for (expected_root, row) in roots.into_iter().zip(rows) {
        let (root, graph) = row.into_parts();
        let (_, target, depth, _) = graph.into_parts();
        if root != expected_root {
            return Err("expected related objects in ascending root order".into());
        }
        if depth != 1 || target.id() != first_by_name.id() {
            return Err("expected the first directly related object by name for each root".into());
        }
    }
    Ok(())
}
