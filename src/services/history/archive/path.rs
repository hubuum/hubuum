//! Release an entire historical collection path or withhold every row.
//! A shared read allowance alone proves neither ancestry nor permission.
use super::*;
use crate::permissions::{PermissionDecision, PermissionRequest, PrincipalRef};
use crate::storage::ImportStorage;
use crate::traits::{scope_allows, scope_allows_resources};
use hubuum_storage_core::{StorageIdentityEvidence, history_archive_encoded_size};
use serde::Deserialize;

use HistoryArchiveCoverageState as Coverage;

// At 8 MiB per grouped read even without discovery, at most eight pins
// can succeed under H5. Bound the authorization request independently.
const MAX_PINS: usize = 8;
const RESULT_BYTES: usize = 16 * 1024 * 1024;

/// A local projection. Each reader and join proof stays attached until
/// consumption finishes, including when an incomplete path has no rows.
pub struct HistoryArchivePath {
    coverage: Coverage,
    views: Vec<HistoryArchiveView>,
}

impl HistoryArchivePath {
    /// Supply the grouped leaf and its ancestors in order, excluding the
    /// built-in root. No current parent edges are used to fill gaps.
    pub async fn access<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        leaf: HistoryArchiveResult,
        ancestors: Vec<HistoryArchiveResult>,
    ) -> Result<Self, ApiError> {
        if ancestors.len() >= MAX_PINS {
            return Err(ApiError::PayloadTooLarge(
                "Archive path exceeds the read allowance".into(),
            ));
        }
        let storage = storage_handle(context);
        let subject = subject.validated_principal_id()?;
        let first = &leaf.prepared.query;
        let actor = first.principal;
        let root_id = first.id;
        if !first.storage.same_instance(&storage) {
            return Err(archive_unavailable());
        }
        let scope = first
            .permit
            .reenter_scope(&storage.current_execution_scope())?;
        if storage
            .run_in_scope(scope.clone(), principal(context, &subject))
            .await?
            != actor
        {
            return Err(archive_unavailable());
        }
        let mut pins = Vec::with_capacity(1 + ancestors.len());
        for mut result in std::iter::once(leaf).chain(ancestors) {
            let query = &mut result.prepared.query;
            if query.principal != actor || !query.storage.same_instance(&storage) {
                return Err(archive_unavailable());
            }
            let (_, facts) = query.path_pin(Inspection::BeforePolicy).await?;
            pins.push((result, facts));
        }

        // The policy call runs without a transaction. Other pins must enter
        // their own, distinct execution scopes outside this one.
        let boundary = storage
            .run_in_scope(scope, async {
                let principal_ref = PrincipalRef::load(context, &subject).await?;
                let resources = pins.iter().flat_map(|(_, pin)| pin.resources()).collect();
                authorize_path(context, &principal_ref, scopes, resources).await?;
                if principal(context, &subject).await? != actor
                    || PrincipalRef::load(context, &subject).await? != principal_ref
                {
                    return Err(archive_unavailable());
                }
                let root = storage.get_import_root_collection().await?;
                Ok::<_, ApiError>(Link {
                    collection: root.id(),
                    resource: collection_resource(&storage, root.id()).await?,
                })
            })
            .await?;

        let mut views = Vec::with_capacity(pins.len());
        let mut same_group = true;
        // Recheck the shared owner last, after inspecting every member.
        for (mut result, facts) in pins.into_iter().rev() {
            let (capture, current) = result
                .prepared
                .query
                .path_pin(Inspection::AfterPolicy)
                .await?;
            if current != facts {
                return Err(archive_unavailable());
            }
            same_group &= facts.root == root_id;
            views.push(result.into_view(&capture)?);
        }
        views.reverse();

        let mut coverage = if same_group {
            path_coverage(&views, boundary)?
        } else {
            Coverage::DependencyIncomplete
        };
        // Include time spent checking later pins and bounding the result.
        let now = Utc::now();
        for view in &views {
            let permit = view._owner.permit();
            permit.validate_scope(&permit.reenter_scope(&storage.current_execution_scope())?)?;
            if permit
                .execution_deadline()
                .is_some_and(|deadline| now >= deadline)
            {
                return Err(archive_unavailable());
            }
            if now >= view.available_until {
                coverage = Coverage::Expired;
            }
        }
        if coverage != Coverage::Complete {
            for view in &mut views {
                view.row = None;
            }
        }
        Ok(Self { coverage, views })
    }

    pub const fn coverage(&self) -> Coverage {
        self.coverage
    }

    /// Only a complete path exposes individual pins and their capture metadata.
    pub fn pins(&self) -> &[HistoryArchiveView] {
        if self.coverage == Coverage::Complete {
            &self.views
        } else {
            &[]
        }
    }

    pub fn rows(&self) -> impl Iterator<Item = &HistoryArchiveRow> {
        self.pins().iter().filter_map(HistoryArchiveView::row)
    }

    #[cfg(all(test, unix, feature = "integration-test-support"))]
    pub(crate) async fn finish_in_process(
        self,
        storage: &StorageHandle,
    ) -> Result<(), StorageError> {
        for view in self.views {
            view.finish_in_process(storage).await?;
        }
        Ok(())
    }
}

enum Inspection {
    BeforePolicy,
    AfterPolicy,
}

/// Keep only the immutable selection and the inputs to the decision. Concurrent
/// reservations can increase the original capture's counter during policy I/O.
#[derive(PartialEq)]
struct PathPin {
    root: Uuid,
    current_name: String,
    historical: HistoryArchiveAuthorization,
    selection: HistoryArchiveSelection,
    generation: HistoryArchiveCatalogGeneration,
}

impl PathPin {
    fn resources(&self) -> [ResourceRef; 2] {
        let id = self.historical.collection().id();
        [self.current_name.as_str(), self.historical.name()]
            .map(|name| HistoryAuthorizationSnapshot::collection(id, name.into()).into_resource())
    }
}

impl HistoryArchiveQuery {
    async fn path_pin(
        &mut self,
        phase: Inspection,
    ) -> Result<(HistoryArchiveCapture, PathPin), ApiError> {
        let storage = self.storage.clone();
        let scope = self
            .permit
            .reenter_scope(&storage.current_execution_scope())?;
        storage
            .run_in_scope(scope, async {
                let capture =
                    if matches!(phase, Inspection::AfterPolicy) && self.read_window.is_none() {
                        // Direct reads have no subscription to inspect. Revalidate
                        // withdrawal, expiry and the root under the adapter's locks.
                        storage
                            .reserve_history_archive_read(self.id, self.principal, 0, &self.permit)
                            .await?
                    } else {
                        self.load_capture().await?
                    };
                let root = capture.read_budget_root().ok_or_else(archive_unavailable)?;
                let historical = capture
                    .authorization()
                    .ok_or_else(archive_unavailable)?
                    .clone();
                if capture.id() != self.id
                    || capture.principal() != self.principal
                    || capture.selection().resource() != self.resource
                    || historical.collection() != self.collection
                {
                    return Err(archive_unavailable());
                }
                self.bind_current_subscription(&capture).await?;
                let facts = PathPin {
                    root,
                    current_name: live_collection_name(&storage, self.collection, self.resource)
                        .await?,
                    historical,
                    selection: capture.selection().clone(),
                    generation: capture.generation(),
                };
                Ok((capture, facts))
            })
            .await
    }
}

async fn authorize_path(
    context: &AppContext,
    principal: &PrincipalRef,
    scopes: Option<&TokenScope>,
    resources: Vec<ResourceRef>,
) -> Result<(), ApiError> {
    let permission = Permissions::ReadCollection;
    let denied = || ApiError::Forbidden("Permission denied".into());
    if !scope_allows(scopes, &[permission]) || !scope_allows_resources(scopes, &resources) {
        return Err(denied());
    }
    let expected = resources.len();
    let requests = resources
        .into_iter()
        .map(|resource| PermissionRequest {
            resource: resource.normalized_for_permission(permission),
            permissions: vec![permission],
        })
        .collect();
    let decisions = context
        .permission_backend()
        .authorize_many(principal, requests)
        .await?;
    if decisions.len() != expected || decisions.iter().any(|d| *d != PermissionDecision::Allow) {
        return Err(denied());
    }
    Ok(())
}

#[derive(PartialEq)]
struct Link {
    collection: CollectionId,
    resource: ResourceIdentity,
}

impl Link {
    fn parent(row: &HistoryArchiveRow) -> Option<Self> {
        let evidence =
            StorageIdentityEvidence::deserialize(&row.payload()["logical_identity"]).ok()?;
        Some(Self {
            collection: row.collection().parent_collection_id()?,
            resource: evidence.resource_reference(
                "/parent_collection_id",
                StorageIdentityResourceKind::Collection,
            )?,
        })
    }
}

fn path_coverage(views: &[HistoryArchiveView], boundary: Link) -> Result<Coverage, ApiError> {
    if let Some(failed) = views
        .iter()
        .find(|view| view.coverage != Coverage::Complete)
    {
        return Ok(failed.coverage);
    }
    let Some(leaf) = views[0].row() else {
        return Ok(Coverage::DependencyIncomplete);
    };
    let at = match views[0].scope.point() {
        HistoryArchivePoint::Exact { .. } => leaf.valid_from(),
        HistoryArchivePoint::AsOf { at } => *at,
    };
    let mut expected = None;
    let mut rows = Vec::with_capacity(views.len());
    for (index, view) in views.iter().enumerate() {
        let Some(row) = view.row() else {
            return Ok(Coverage::DependencyIncomplete);
        };
        let link = Link {
            collection: row.collection().id(),
            resource: row.identity().resource(),
        };
        if !view.scope.matches(row)
            || link.collection == boundary.collection
            || link.resource == boundary.resource
            || views[..index]
                .iter()
                .any(|previous| previous.scope.resource() == link.resource)
            || (index != 0
                && (expected != Some(link)
                    || view.scope.point() != &(HistoryArchivePoint::AsOf { at })))
        {
            return Ok(Coverage::DependencyIncomplete);
        }
        expected = Link::parent(row);
        rows.push(row);
    }
    if expected != Some(boundary) {
        return Ok(Coverage::DependencyIncomplete);
    }
    match history_archive_encoded_size(&rows, RESULT_BYTES) {
        Ok(_) => Ok(Coverage::Complete),
        Err(error) if error.kind() == StorageErrorKind::InputTooLarge => {
            Ok(Coverage::BudgetLimited)
        }
        Err(error) => Err(error.into()),
    }
}
