//! Resolve only the dependency UUIDs committed in the verified frames.
//! At most eight versions can fit the group. No catalog discovery or I/O.
use super::{ApiError, Coverage, HistoryArchivePoint, HistoryArchiveView, result_coverage};
use hubuum_domain::VersionIdentity;
use std::collections::BTreeMap;

#[derive(Clone, Copy, PartialEq)]
enum Visit {
    Pending,
    Visiting,
    Verified,
}

struct Node<'a> {
    required: &'a [VersionIdentity],
    visit: Visit,
}

// Recursion is bounded by the number of distinct prepared readers. A
// shared descendant may be reached twice, but a back edge is a cycle.
fn visit(nodes: &mut BTreeMap<VersionIdentity, Node<'_>>, version: VersionIdentity) -> bool {
    let Some(node) = nodes.get_mut(&version) else {
        return false;
    };
    match node.visit {
        Visit::Verified => return true,
        Visit::Visiting => return false,
        Visit::Pending => node.visit = Visit::Visiting,
    }
    let required = node.required;
    if !required.iter().all(|next| visit(nodes, *next)) {
        return false;
    }
    nodes.get_mut(&version).expect("fixed set of pins").visit = Visit::Verified;
    true
}

pub(super) fn coverage(views: &[HistoryArchiveView]) -> Result<Coverage, ApiError> {
    let mut nodes = BTreeMap::new();
    let mut rows = Vec::with_capacity(views.len());
    for (index, view) in views.iter().enumerate() {
        if !matches!(
            view.coverage(),
            Coverage::Complete | Coverage::DependencyIncomplete
        ) {
            return Ok(view.coverage());
        }
        let Some(prepared) = &view.row else {
            return Ok(Coverage::DependencyIncomplete);
        };
        let Some(descriptor) = &prepared.grouped else {
            return Ok(Coverage::DependencyIncomplete);
        };
        let row = &prepared.value;
        if !view.scope().matches(row)
            || descriptor.identity() != row.identity()
            || (index != 0 && !matches!(view.scope().point(), HistoryArchivePoint::Exact { .. }))
        {
            return Ok(Coverage::DependencyIncomplete);
        }
        let node = Node {
            required: descriptor.dependencies(),
            visit: Visit::Pending,
        };
        if nodes.insert(row.identity().version(), node).is_some() {
            return Ok(Coverage::DependencyIncomplete);
        }
        rows.push(row);
    }

    let Some(root) = rows.first() else {
        return Ok(Coverage::DependencyIncomplete);
    };
    if !visit(&mut nodes, root.identity().version())
        || nodes.values().any(|node| node.visit != Visit::Verified)
    {
        return Ok(Coverage::DependencyIncomplete);
    }
    result_coverage(&rows)
}
