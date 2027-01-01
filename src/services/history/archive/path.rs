//! Release a verified collection path or version dependency graph as a unit.
//! A shared read allowance alone proves neither ancestry nor permission.
mod dependencies;
use super::*;
use crate::permissions::{PermissionBackend, PermissionDecision, PermissionRequest, PrincipalRef};
use crate::storage::ImportStorage;
use crate::traits::{scope_allows, scope_allows_resources};
use hubuum_storage_core::{
    HistoryArchivePathCheck, HistoryArchivePathPin, StorageIdentityEvidence,
    history_archive_encoded_size,
};
use serde::Deserialize;

use HistoryArchiveCoverageState as Coverage;

const RESULT_BYTES: usize = 16 * 1024 * 1024;

/// A path follows historical parent identity and time, in leaf-first order.
pub struct HistoryArchivePath(Group);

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
        Group::access(
            context,
            subject,
            scopes,
            leaf,
            ancestors,
            Projection::Ancestry,
        )
        .await
        .map(Self)
    }

    pub const fn coverage(&self) -> Coverage {
        self.0.coverage
    }

    pub fn pins(&self) -> &[HistoryArchiveView] {
        self.0.pins()
    }

    pub fn rows(&self) -> impl Iterator<Item = &HistoryArchiveRow> {
        self.pins().iter().filter_map(HistoryArchiveView::row)
    }

    #[cfg(all(test, unix, feature = "integration-test-support"))]
    pub(crate) async fn finish_in_process(
        self,
        storage: &StorageHandle,
    ) -> Result<(), StorageError> {
        self.0.finish_in_process(storage).await
    }
}

/// The root and the exact versions referenced by its verified descriptor
/// and their transitive dependencies. This makes no ancestry claim.
pub struct HistoryArchiveDependencies(Group);

impl HistoryArchiveDependencies {
    /// Supply each reachable version exactly once, in any order after the root.
    pub async fn access<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        root: HistoryArchiveResult,
        dependencies: Vec<HistoryArchiveResult>,
    ) -> Result<Self, ApiError> {
        Group::access(
            context,
            subject,
            scopes,
            root,
            dependencies,
            Projection::Versions,
        )
        .await
        .map(Self)
    }

    pub const fn coverage(&self) -> Coverage {
        self.0.coverage
    }

    pub fn pins(&self) -> &[HistoryArchiveView] {
        self.0.pins()
    }

    /// The entire projection expires with the first reader. Each pin also
    /// retains its own original deadline for accounting.
    pub fn available_until(&self) -> Option<DateTime<Utc>> {
        self.pins()
            .iter()
            .map(HistoryArchiveView::available_until)
            .min()
    }

    pub fn rows(&self) -> impl Iterator<Item = &HistoryArchiveRow> {
        self.pins().iter().filter_map(HistoryArchiveView::row)
    }

    #[cfg(all(test, unix, feature = "integration-test-support"))]
    pub(crate) async fn finish_in_process(
        self,
        storage: &StorageHandle,
    ) -> Result<(), StorageError> {
        self.0.finish_in_process(storage).await
    }
}

enum Projection {
    Ancestry,
    Versions,
}

/// A local projection. Each reader and join proof stays attached until
/// consumption finishes, including when an incomplete path has no rows.
struct Group {
    coverage: Coverage,
    views: Vec<HistoryArchiveView>,
}

impl Group {
    async fn access<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        leaf: HistoryArchiveResult,
        ancestors: Vec<HistoryArchiveResult>,
        projection: Projection,
    ) -> Result<Self, ApiError> {
        if ancestors.len() >= HistoryArchivePathCheck::MAX_PINS {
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
        let ambient = storage.current_execution_scope();
        let scope = first.permit.reenter_scope(&ambient)?;
        if storage
            .run_in_scope(scope.clone(), principal(context, &subject))
            .await?
            != actor
        {
            return Err(archive_unavailable());
        }
        let mut views = Vec::with_capacity(1 + ancestors.len());
        let mut pins = Vec::with_capacity(views.capacity());
        let mut same_group = true;
        for mut result in std::iter::once(leaf).chain(ancestors) {
            let query = &mut result.prepared.query;
            if query.principal != actor || !query.storage.same_instance(&storage) {
                return Err(archive_unavailable());
            }
            let (capture, pin) = query.path_pin().await?;
            same_group &= capture.read_budget_root() == Some(root_id);
            pins.push(pin);
            views.push(result.into_view(&capture)?);
        }

        // Never call a policy provider while holding the final storage snapshot.
        // Keep even the locally prepared views private through the last check.
        let policy = context.permission_snapshot();
        let coverage = storage
            .run_in_scope(scope, async {
                let authorized = storage.get_authorization_principal(subject).await?;
                let reader = PrincipalRef::new(
                    subject.id(),
                    authorized.group_ids().iter().map(|id| id.id()),
                );
                let resources = pins
                    .iter()
                    .flat_map(|pin| {
                        [pin.current_name(), pin.historical().name()].map(|name| {
                            HistoryAuthorizationSnapshot::collection(
                                pin.collection().id(),
                                name.into(),
                            )
                            .into_resource()
                        })
                    })
                    .collect();
                authorize_collections(policy.as_ref(), &reader, scopes, resources).await?;
                if !same_group {
                    return Ok::<_, ApiError>(Coverage::DependencyIncomplete);
                }
                let boundary = storage.get_import_root_collection().await?.id();
                let resource = collection_resource(&storage, boundary).await?;
                let coverage = match projection {
                    Projection::Ancestry => path_coverage(
                        &views,
                        Link {
                            collection: boundary,
                            resource,
                        },
                    )?,
                    Projection::Versions => dependencies::coverage(&views)?,
                };
                let check = HistoryArchivePathCheck::new(
                    pins,
                    authorized,
                    policy.local_admin_membership(subject)?,
                    boundary,
                    resource,
                    &ambient,
                )?;
                storage.validate_history_archive_path(&check).await?;
                check.validate_time(Utc::now())?;
                Ok(coverage)
            })
            .await?;
        for view in &mut views {
            if coverage == Coverage::Complete {
                // Only the joint projection can discharge a pending dependency.
                view.coverage = Coverage::Complete;
            } else {
                view.row = None;
            }
        }
        Ok(Self { coverage, views })
    }

    /// Only complete groups expose individual pins and their capture metadata.
    fn pins(&self) -> &[HistoryArchiveView] {
        if self.coverage == Coverage::Complete {
            &self.views
        } else {
            &[]
        }
    }

    #[cfg(all(test, unix, feature = "integration-test-support"))]
    async fn finish_in_process(self, storage: &StorageHandle) -> Result<(), StorageError> {
        for view in self.views {
            view.finish_in_process(storage).await?;
        }
        Ok(())
    }
}

impl HistoryArchiveQuery {
    async fn path_pin(
        &mut self,
    ) -> Result<(HistoryArchiveCapture, HistoryArchivePathPin), ApiError> {
        let storage = self.storage.clone();
        let scope = self
            .permit
            .reenter_scope(&storage.current_execution_scope())?;
        storage
            .run_in_scope(scope, async {
                let capture = self.load_capture().await?;
                if capture.id() != self.id
                    || capture.principal() != self.principal
                    || capture.selection().resource() != self.resource
                    || capture
                        .authorization()
                        .is_none_or(|facts| facts.collection() != self.collection)
                    || capture.read_budget_root().is_none()
                {
                    return Err(archive_unavailable());
                }
                self.bind_current_subscription(&capture).await?;
                let current_name =
                    live_collection_name(&storage, self.collection, self.resource).await?;
                let pin = HistoryArchivePathPin::new(
                    &capture,
                    current_name,
                    self.permit.clone(),
                    self.read_window,
                )?;
                Ok((capture, pin))
            })
            .await
    }
}

pub(super) async fn authorize_collections(
    policy: &dyn PermissionBackend,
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
    let decisions = policy.authorize_many(principal, requests).await?;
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
    result_coverage(&rows)
}

fn result_coverage(rows: &[&HistoryArchiveRow]) -> Result<Coverage, ApiError> {
    match history_archive_encoded_size(&rows, RESULT_BYTES) {
        Ok(_) => Ok(Coverage::Complete),
        Err(error) if error.kind() == StorageErrorKind::InputTooLarge => {
            Ok(Coverage::BudgetLimited)
        }
        Err(error) => Err(error.into()),
    }
}
