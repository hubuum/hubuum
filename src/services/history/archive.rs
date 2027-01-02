//! Collection archive queries preserve their registered execution and historical scope.
mod output;
mod path;
mod submission;
mod timeline;
mod worker;
pub(crate) use output::{ArchiveDownloadBody, ArchiveTaskDocument};
pub use output::{ArchiveTaskDownload, StagedArchiveTaskResult};
pub use path::{HistoryArchiveDependencies, HistoryArchivePath};
pub use submission::{ArchiveTaskReference, ArchiveTaskSubmission};
pub use timeline::{
    HistoryArchiveTimeline, PreparedTimeline, TimelineCancellation, TimelineCursor,
    TimelineOmission, TimelinePage, TimelinePredicate, TimelineReceipt,
};
pub(crate) use worker::{execute_task, poll_provider};

#[cfg(test)]
pub(crate) static ARCHIVE_EXAMPLES: std::sync::LazyLock<serde_json::Value> =
    std::sync::LazyLock::new(|| {
        serde_json::from_str(include_str!(
            "../../../docs/contracts/history-archive/examples.json"
        ))
        .unwrap()
    });

#[cfg(unix)]
mod migration;
#[cfg(all(unix, test, feature = "integration-test-support"))]
pub(crate) use migration::prepare_owned_warm_migration;
#[cfg(unix)]
pub use migration::{ReservedWarmMigration, VerifiedWarmMigration};
#[cfg(unix)]
mod publication;
#[cfg(unix)]
pub use publication::{ClaimedFilesystemHistory, SealedFilesystemHistory};

use chrono::{DateTime, Utc};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Bound,
    sync::{Arc, Mutex},
};

use hubuum_artifacts::ArtifactResult;
use hubuum_artifacts::{ArtifactError, ArtifactReference, ArtifactStore, DestinationId};
use hubuum_budget::ByteLimit;
use hubuum_domain::{
    CollectionId, PrincipalIdentity, ResourceId, ResourceIdentity, TaskId, TaskIdentity,
};
use hubuum_storage_core::{
    AuthorizationDataStorage, ExecutionStorage, HistoryArchiveAuthorization,
    HistoryArchiveBudgetEvidence, HistoryArchiveCapture, HistoryArchiveCaptureRequest,
    HistoryArchiveCatalogGeneration, HistoryArchiveCoverageState, HistoryArchiveDescriptor,
    HistoryArchiveExecutionOwner, HistoryArchiveExecutionPermit, HistoryArchivePoint,
    HistoryArchiveRefusalCheck, HistoryArchiveRetrievalAdmission, HistoryArchiveRetrievalBlock,
    HistoryArchiveRetrievalRequest, HistoryArchiveRow, HistoryArchiveSelection,
    HistoryArchiveStorage, HistoryLifecycleStorage, HistoryProducerContext, LogicalIdentityStorage,
    StorageAuthorizationResource, StorageAuthorizationResourceKey,
    StorageAuthorizationResourcesQuery, StorageBackupHistorySection, StorageError,
    StorageErrorKind, StorageExecutionScope, StorageIdentityResourceKind, StorageIdentitySubject,
    StorageIdentityTarget, StorageRecordIdentity,
};
use hubuum_storage_core::{
    HistoryArchiveReadGroup, HistoryArchiveReadOutcome,
    HistoryArchiveReadWindow as ArchiveReadWindow, HistoryArchiveReceiptScope,
    HistoryArchiveRetrievalAccess, HistoryArchiveRetrievalObservation, HistoryArchiveRetrievalPoll,
    HistoryArchiveRetrievalSnapshot, HistoryArchiveRetrievalState,
};
use tracing::{Instrument, instrument::WithSubscriber};
use uuid::Uuid;

use super::access::authorize_history_snapshot;
use super::segments::{RetainedHistorySegment, SegmentScope};
use crate::config::artifacts::{HistoryArchiveFilesystem, RegisteredHistoryStore};
use crate::errors::ApiError;
use crate::models::{HistoryAuthorizationSnapshot, Permissions, TokenScope};
use crate::permissions::{AppContext, PrincipalRef, ResourceRef};
use crate::services::tasks::load_authorized_task;
use crate::storage::{StorageHandle, storage_handle};
use crate::traits::AuthzSubject;

/// Authorized status at the time of inspection. No pinned row or provider
/// ticket leaves the service through this projection.
pub struct HistoryArchiveRetrievalStatus {
    capture_id: Uuid,
    captured_at: DateTime<Utc>,
    request_expires_at: DateTime<Utc>,
    source_readable_until: Option<DateTime<Utc>>,
    state: HistoryArchiveRetrievalState,
}

impl HistoryArchiveRetrievalStatus {
    fn from_snapshot(snapshot: &HistoryArchiveRetrievalSnapshot) -> Self {
        let capture = snapshot.capture();
        Self {
            capture_id: capture.id(),
            captured_at: capture.captured_at(),
            request_expires_at: capture.available_until(),
            source_readable_until: snapshot.readable_until(),
            state: snapshot.state(),
        }
    }

    pub const fn capture_id(&self) -> Uuid {
        self.capture_id
    }
    pub const fn captured_at(&self) -> DateTime<Utc> {
        self.captured_at
    }
    pub const fn request_expires_at(&self) -> DateTime<Utc> {
        self.request_expires_at
    }
    /// The current source and temporary-copy cutoffs. A result still requires a verified read.
    pub const fn source_readable_until(&self) -> Option<DateTime<Utc>> {
        self.source_readable_until
    }
    pub const fn state(&self) -> HistoryArchiveRetrievalState {
        self.state
    }
}

/// The observation describes attached blocks. A completed read carries the
/// verified row and requires a final authorization before projecting it.
pub enum HistoryArchiveResumption {
    Observed {
        status: HistoryArchiveRetrievalStatus,
        owner: Box<HistoryArchiveExecutionOwner>,
    },
    Read(Box<HistoryArchiveResult>),
}

/// Run one observation under the current worker's archive execution. The lease
/// transaction commits before provider I/O and settlement checks ownership again.
pub async fn reconcile_archive_retrieval(
    storage: &StorageHandle,
    destination: DestinationId,
    permit: &HistoryArchiveExecutionPermit,
    observe: impl AsyncFnOnce(
        &HistoryArchiveRetrievalPoll,
    ) -> ArtifactResult<HistoryArchiveRetrievalObservation>,
) -> Result<Option<HistoryArchiveRetrievalObservation>, ApiError> {
    let scope = permit.reenter_scope(&storage.current_execution_scope())?;
    storage
        .run_in_scope(
            scope,
            observe_due_retrieval(storage, destination, permit, observe),
        )
        .await
}

async fn observe_due_retrieval(
    storage: &StorageHandle,
    destination: DestinationId,
    permit: &HistoryArchiveExecutionPermit,
    observe: impl AsyncFnOnce(
        &HistoryArchiveRetrievalPoll,
    ) -> ArtifactResult<HistoryArchiveRetrievalObservation>,
) -> Result<Option<HistoryArchiveRetrievalObservation>, ApiError> {
    let Some(poll) = storage
        .claim_history_archive_retrieval_poll(destination, permit)
        .await?
    else {
        return Ok(None);
    };
    let observed = match observe(&poll).await {
        Ok(observation) => observation,
        Err(ArtifactError::NotFound) => HistoryArchiveRetrievalObservation::Missing,
        Err(ArtifactError::Corrupt(_)) => HistoryArchiveRetrievalObservation::Corrupt,
        Err(_) => HistoryArchiveRetrievalObservation::Unavailable,
    };
    storage
        .record_history_archive_retrieval_observation(&poll, observed, permit)
        .await?;
    Ok(Some(observed))
}

/// Reader selection for immutable archive references captured by this process.
#[derive(Clone)]
pub struct HistoryArchiveReaders {
    primary: Arc<dyn ArtifactStore>,
    filesystem: Option<(DestinationId, Arc<RegisteredHistoryStore>)>,
    read_filesystems: Arc<BTreeMap<DestinationId, Arc<RegisteredHistoryStore>>>,
    migration_source_cursor: Arc<Mutex<Option<DestinationId>>>,
}

impl HistoryArchiveReaders {
    pub(crate) fn new(primary: Arc<dyn ArtifactStore>) -> Self {
        Self {
            primary,
            filesystem: None,
            read_filesystems: Arc::default(),
            migration_source_cursor: Arc::default(),
        }
    }

    pub(crate) async fn configure_filesystems(
        &mut self,
        active: Option<&HistoryArchiveFilesystem>,
        readers: &[HistoryArchiveFilesystem],
    ) -> Result<(), ApiError> {
        HistoryArchiveFilesystem::validate_bindings(active, readers)?;
        let mut read_filesystems = BTreeMap::new();
        for reader in readers {
            let (id, store) = reader.open().await?;
            read_filesystems.insert(id, store);
        }
        self.filesystem = match active {
            Some(config) => {
                let (id, store) = config.open().await?;
                read_filesystems.insert(id, store.clone());
                Some((id, store))
            }
            None => None,
        };
        self.read_filesystems = Arc::new(read_filesystems);
        self.migration_source_cursor = Arc::default();
        Ok(())
    }

    pub(crate) fn filesystem_destination(&self) -> Option<DestinationId> {
        self.filesystem
            .as_ref()
            .map(|(destination, _)| *destination)
    }

    pub(crate) fn serves_filesystem(&self, destination: DestinationId) -> bool {
        self.read_filesystems.contains_key(&destination)
    }

    /// Each eligible poll advertises one source and the active replacement. Cloned
    /// worker contexts rotate through the same registered stores in UUID order.
    pub(crate) fn next_migration_source(&self) -> Option<DestinationId> {
        let active = self.filesystem_destination()?;
        let mut cursor = self
            .migration_source_cursor
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let next = |after| {
            self.filesystem_destinations_after(after)
                .find(|id| *id != active)
        };
        *cursor = next(*cursor).or_else(|| next(None));
        *cursor
    }

    /// Registered destinations on this replica in stable UUID order.
    pub(crate) fn filesystem_destinations_after(
        &self,
        after: Option<DestinationId>,
    ) -> impl Iterator<Item = DestinationId> + '_ {
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        self.read_filesystems
            .range((start, Bound::Unbounded))
            .map(|(id, _)| *id)
    }

    pub(crate) fn filesystem_for_reference(
        &self,
        reference: &ArtifactReference,
    ) -> Option<&Arc<RegisteredHistoryStore>> {
        self.read_filesystems
            .get(&reference.identity().destination())
    }

    pub fn for_reference(&self, reference: &ArtifactReference) -> Arc<dyn ArtifactStore> {
        if let Some(store) = self.filesystem_for_reference(reference) {
            return store.clone();
        }
        self.primary.clone()
    }
}

pub struct HistoryArchiveRequest {
    collection: CollectionId,
    family: StorageBackupHistorySection,
    point: HistoryArchivePoint,
    available_until: DateTime<Utc>,
    read_group: Option<HistoryArchiveReadGroup>,
}
impl HistoryArchiveRequest {
    pub const fn collection(
        collection: CollectionId,
        point: HistoryArchivePoint,
        available_until: DateTime<Utc>,
    ) -> Self {
        Self {
            collection,
            family: StorageBackupHistorySection::CollectionHistory,
            point,
            available_until,
            read_group: None,
        }
    }
    /// The returned capture owns the cumulative allowance for its members.
    #[must_use]
    pub const fn start_read_group(mut self) -> Self {
        self.read_group = Some(HistoryArchiveReadGroup::start());
        self
    }

    /// A member retains its own selection, authorization and source checks.
    pub fn join_read_group(mut self, root: Uuid) -> Result<Self, ApiError> {
        self.read_group = Some(HistoryArchiveReadGroup::join(root)?);
        Ok(self)
    }
    /// Other families remain explicitly unsupported, never complete-empty.
    pub const fn with_family(mut self, family: StorageBackupHistorySection) -> Self {
        self.family = family;
        self
    }
}

enum ArchiveCaptureDecision {
    Authorized {
        id: Uuid,
        principal: PrincipalIdentity,
        resource: ResourceIdentity,
        archive_reader: Option<Arc<dyn ArtifactStore>>,
    },
    BudgetLimited,
}

pub enum HistoryArchiveAdmission {
    Captured(Box<HistoryArchiveQuery>),
    BudgetLimited(Box<HistoryArchiveBudgetLimited>),
}

/// Authorized bounded rejection still owns its publication obligation. Dropping
/// it is not physical settlement, a pin refund or transport completion.
pub struct HistoryArchiveBudgetLimited {
    _owner: HistoryArchiveExecutionOwner,
}

/// Opaque request handle: neither the captured payload nor coverage can be read
/// without a fresh configured authorization and original-fence check.
pub struct HistoryArchiveQuery {
    id: Uuid,
    principal: PrincipalIdentity,
    collection: CollectionId,
    resource: ResourceIdentity,
    permit: HistoryArchiveExecutionPermit,
    owner: HistoryArchiveExecutionOwner,
    storage: StorageHandle,
    archive_reader: Option<Arc<dyn ArtifactStore>>,
    read_window: Option<ArchiveReadWindow>,
}

async fn principal<S: AuthzSubject + ?Sized>(
    context: &AppContext,
    subject: &S,
) -> Result<PrincipalIdentity, ApiError> {
    let identity = storage_handle(context)
        .resolve_logical_identity(StorageIdentityTarget::Principal(
            subject.validated_principal_id()?,
        ))
        .await?;
    match identity.subject() {
        Some(StorageIdentitySubject::Principal { identity }) => identity
            .known_identity()
            .ok_or_else(|| ApiError::ServiceUnavailable("Principal identity unavailable".into())),
        _ => Err(ApiError::ServiceUnavailable(
            "Principal identity unavailable".into(),
        )),
    }
}
async fn collection_resource(
    storage: &StorageHandle,
    collection: CollectionId,
) -> Result<ResourceIdentity, ApiError> {
    storage
        .resolve_logical_identity(StorageIdentityTarget::Resource {
            kind: StorageIdentityResourceKind::Collection,
            id: ResourceId::from(collection),
        })
        .await?
        .subject()
        .and_then(StorageIdentitySubject::record_identity)
        .map(|id| id.resource())
        .ok_or_else(|| ApiError::ServiceUnavailable("Collection identity unavailable".into()))
}

async fn live_collection_name(
    storage: &StorageHandle,
    collection: CollectionId,
    resource: ResourceIdentity,
) -> Result<String, ApiError> {
    let current_name = storage
        .load_authorization_resources(StorageAuthorizationResourcesQuery::new([
            StorageAuthorizationResourceKey::Collection(collection),
        ]))
        .await?
        .into_iter()
        .find_map(|resource| match resource {
            StorageAuthorizationResource::Collection { id, name } if id == collection => Some(name),
            _ => None,
        })
        .ok_or_else(|| ApiError::NotFound("History request unavailable".into()))?;
    let identity = storage
        .resolve_logical_identity(StorageIdentityTarget::Resource {
            kind: StorageIdentityResourceKind::Collection,
            id: ResourceId::from(collection),
        })
        .await?;
    if identity
        .subject()
        .and_then(StorageIdentitySubject::record_identity)
        .is_none_or(|id| id.resource() != resource)
    {
        return Err(ApiError::NotFound("History request unavailable".into()));
    }
    Ok(current_name)
}

async fn authorize<S: AuthzSubject + ?Sized>(
    context: &AppContext,
    subject: &S,
    scopes: Option<&TokenScope>,
    collection: CollectionId,
    resource: ResourceIdentity,
    captured: Option<&HistoryArchiveAuthorization>,
) -> Result<(), ApiError> {
    let current_name = live_collection_name(&storage_handle(context), collection, resource).await?;
    authorize_history_snapshot(
        context,
        subject,
        scopes,
        Permissions::ReadCollection,
        HistoryAuthorizationSnapshot::collection(collection.id(), current_name),
    )
    .await?;
    if let Some(captured) = captured {
        if captured.collection() != collection {
            return Err(ApiError::NotFound("History request unavailable".into()));
        }
        authorize_history_snapshot(
            context,
            subject,
            scopes,
            Permissions::ReadCollection,
            HistoryAuthorizationSnapshot::collection(collection.id(), captured.name().into()),
        )
        .await?;
    }
    Ok(())
}

async fn authorize_task_source<S: AuthzSubject + ?Sized>(
    context: &AppContext,
    subject: &S,
    scopes: Option<&TokenScope>,
    task_id: TaskId,
    stable: Uuid,
    collection: CollectionId,
) -> Result<(), ApiError> {
    let task = load_authorized_task(context, subject, task_id, scopes).await?;
    if task
        .identity
        .is_none_or(|identity| identity.as_bytes() != stable.as_bytes())
    {
        return Err(ApiError::NotFound("History request unavailable".into()));
    }
    if task.submitted_token_scoped {
        let original = TokenScope::from_snapshot_json(&task.submitted_token_scopes)?;
        if !original.allows_permissions(&[Permissions::ReadCollection])
            || !original.allows_resource(&ResourceRef::collection(collection.id()))
        {
            return Err(ApiError::Forbidden(
                "Submitting token cannot read this collection".into(),
            ));
        }
    }
    Ok(())
}

/// A result or receipt can outlive its staging pin. Reproduce the historical
/// selection under this reader's current authority before disclosing it.
async fn authorize_retained_source<S: AuthzSubject + ?Sized>(
    context: &AppContext,
    subject: &S,
    scopes: Option<&TokenScope>,
    task: TaskIdentity,
    scope: HistoryArchiveReceiptScope,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<(), ApiError> {
    let storage = storage_handle(context);
    let actor = principal(context, subject).await?;
    let resource = collection_resource(&storage, scope.collection()).await?;
    let catalog = storage.history_archive_catalog(resource, permit).await?;
    let request = HistoryArchiveCaptureRequest::with_default_lifetime(
        actor,
        HistoryArchiveSelection::new(
            StorageBackupHistorySection::CollectionHistory,
            resource,
            scope.point(),
        ),
        catalog.generation(),
    );
    let review = || storage.review_history_archive_task(request.clone(), permit);
    let original = review().await?;
    if !scope.matches_review(task, &original) {
        return Err(archive_unavailable());
    }
    authorize(
        context,
        subject,
        scopes,
        scope.collection(),
        resource,
        original.authorization(),
    )
    .await?;
    if principal(context, subject).await? != actor || !scope.matches_review(task, &review().await?)
    {
        return Err(archive_unavailable());
    }
    Ok(())
}

fn archive_unavailable() -> ApiError {
    ApiError::NotFound("History request unavailable".into())
}

async fn authorize_capture<S: AuthzSubject + ?Sized>(
    context: &AppContext,
    subject: &S,
    scopes: Option<&TokenScope>,
    collection: CollectionId,
    capture: &HistoryArchiveCapture,
) -> Result<(), ApiError> {
    if let Some(task_id) = capture.task_id() {
        authorize_task_source(context, subject, scopes, task_id, capture.id(), collection).await?;
    }
    authorize(
        context,
        subject,
        scopes,
        collection,
        capture.selection().resource(),
        capture.authorization(),
    )
    .await
}

struct AdmittedArchiveRead {
    owner: HistoryArchiveExecutionOwner,
    scope: StorageExecutionScope,
}

async fn admit_archive_read(storage: &StorageHandle) -> Result<AdmittedArchiveRead, ApiError> {
    let permit = storage.admit_application_work().await?;
    if permit.owner().is_none() {
        return Err(ApiError::ServiceUnavailable(
            "Archive reads require a registered Legacy runtime".into(),
        ));
    }
    let scope = storage
        .current_execution_scope()
        .with_application_access(permit);
    let owner = storage
        .run_in_scope(scope, storage.admit_history_archive_execution())
        .await?;
    match owner
        .permit()
        .reenter_scope(&storage.current_execution_scope())
    {
        Ok(scope) => Ok(AdmittedArchiveRead { owner, scope }),
        Err(error) => {
            settle_unused_execution(storage, owner).await?;
            Err(error.into())
        }
    }
}

// A bare preparation error proves neither historical authorization nor a
// bounded coverage outcome. Keep independent API and task limits intact.
fn capture_error(error: StorageError) -> ApiError {
    if error.kind() == StorageErrorKind::InputTooLarge
        && error.api_request_rejection().is_none()
        && error.task_capacity_rejection().is_none()
    {
        ApiError::ServiceUnavailable("History request unavailable".into())
    } else {
        error.into()
    }
}

/// Only an authorized staging refusal returns None. A successful capture
/// represents missing history explicitly, even for a point in a timeline gap.
async fn capture_read_point<S: AuthzSubject + ?Sized>(
    context: &AppContext,
    subject: &S,
    scopes: Option<&TokenScope>,
    collection: CollectionId,
    request: HistoryArchiveCaptureRequest,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<Option<HistoryArchiveCapture>, ApiError> {
    let storage = storage_handle(context);
    let error = match storage
        .capture_history_archive(request.clone(), permit)
        .await
    {
        Ok(capture) => return Ok(Some(capture)),
        Err(error) => error,
    };
    let Some(evidence) = error.history_archive_budget_evidence() else {
        return Err(capture_error(error));
    };
    let refused = RefusedPoint {
        request,
        evidence: evidence.clone(),
    };
    authorize_capture_refusal(context, subject, scopes, collection, permit, &refused, None).await?;
    Ok(None)
}

struct RefusedPoint {
    request: HistoryArchiveCaptureRequest,
    evidence: HistoryArchiveBudgetEvidence,
}

fn collection_read_resources<'a>(
    collection: CollectionId,
    current: &'a str,
    historical: impl Iterator<Item = &'a HistoryArchiveAuthorization>,
) -> Result<Vec<ResourceRef>, ApiError> {
    let mut names = BTreeSet::from([current]);
    for facts in historical {
        if facts.collection() != collection {
            return Err(archive_unavailable());
        }
        names.insert(facts.name());
    }
    Ok(names
        .into_iter()
        .map(|name| {
            HistoryAuthorizationSnapshot::collection(collection.id(), name.into()).into_resource()
        })
        .collect())
}

async fn authorize_capture_refusal<S: AuthzSubject + ?Sized>(
    context: &AppContext,
    subject: &S,
    scopes: Option<&TokenScope>,
    collection: CollectionId,
    permit: &HistoryArchiveExecutionPermit,
    refused: &RefusedPoint,
    prefix: Option<&timeline::Captures>,
) -> Result<(), ApiError> {
    let RefusedPoint { request, evidence } = refused;
    let storage = storage_handle(context);
    let id = subject.validated_principal_id()?;
    let actor = storage.get_authorization_principal(id).await?;
    let reader = PrincipalRef::new(id.id(), actor.group_ids().iter().map(|group| group.id()));
    let policy = context.permission_snapshot();
    let current =
        live_collection_name(&storage, collection, request.selection().resource()).await?;
    let check = HistoryArchiveRefusalCheck::new(
        evidence,
        request,
        permit,
        actor,
        policy.local_admin_membership(id)?,
        collection,
        current,
    )?;
    check.validate_time(Utc::now())?;
    // A refusal describes every point seen so far. Separate authorization
    // calls could succeed under mutually exclusive policy revisions.
    let prefix = prefix.map(|pins| pins.prefix_check(&check)).transpose()?;
    let historical = prefix
        .iter()
        .flat_map(|prefix| prefix.pins())
        .filter_map(|pin| pin.authorization())
        .chain(evidence.authorization());
    let resources = collection_read_resources(collection, check.current_name(), historical)?;
    path::authorize_collections(policy.as_ref(), &reader, scopes, resources).await?;
    storage.validate_history_archive_refusal(&check).await?;
    if let Some(prefix) = &prefix {
        storage.validate_history_archive_timeline(prefix).await?;
        prefix.validate_time(Utc::now())?;
    }
    check.validate_time(Utc::now())?;
    Ok(())
}

/// Only for a completed admission that issued no provider or output work.
async fn settle_unused_execution(
    storage: &StorageHandle,
    owner: HistoryArchiveExecutionOwner,
) -> Result<(), StorageError> {
    let drained = owner
        .after_drained(std::future::ready(Ok(())), std::future::ready(Ok(())))
        .await?;
    storage.settle_history_producer(drained.producer()).await?;
    storage
        .settle_history_publication(drained.into_publication())
        .await
}

impl HistoryArchiveQuery {
    pub const fn id(&self) -> Uuid {
        self.id
    }
    pub async fn capture<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        request: HistoryArchiveRequest,
    ) -> Result<HistoryArchiveAdmission, ApiError> {
        let storage = storage_handle(context);
        let AdmittedArchiveRead { owner, scope } = admit_archive_read(&storage).await?;
        let permit = owner.permit().clone();
        let admitted = storage
            .run_in_scope(scope, async {
                let resource = collection_resource(&storage, request.collection).await?;
                authorize(context, subject, scopes, request.collection, resource, None).await?;
                let principal = principal(context, subject).await?;
                let catalog = storage.history_archive_catalog(resource, &permit).await?;
                let selection =
                    HistoryArchiveSelection::new(request.family, resource, request.point);
                let capture_request = HistoryArchiveCaptureRequest::new(
                    principal,
                    selection,
                    catalog.generation(),
                    request.available_until,
                )
                .for_retained_read();
                let capture_request = match request.read_group {
                    Some(group) => capture_request.with_read_group(group),
                    None => capture_request,
                };
                let Some(capture) = capture_read_point(
                    context,
                    subject,
                    scopes,
                    request.collection,
                    capture_request,
                    &permit,
                )
                .await?
                else {
                    return Ok(ArchiveCaptureDecision::BudgetLimited);
                };
                authorize(
                    context,
                    subject,
                    scopes,
                    request.collection,
                    resource,
                    capture.authorization(),
                )
                .await?;
                // Configured authorization may outlive the original runtime or
                // application fence. Never admit a handle using stale authority.
                Self::load_admitted_capture(&storage, capture.id(), principal, &permit).await?;
                Ok(ArchiveCaptureDecision::Authorized {
                    id: capture.id(),
                    principal,
                    resource,
                    archive_reader: capture.archive().map(|descriptor| {
                        context
                            .history_archive_readers()
                            .for_reference(descriptor.location())
                    }),
                })
            })
            .await;
        match admitted {
            Ok(ArchiveCaptureDecision::Authorized {
                id,
                principal,
                resource,
                archive_reader,
            }) => Ok(HistoryArchiveAdmission::Captured(Box::new(Self {
                id,
                principal,
                collection: request.collection,
                resource,
                permit,
                owner,
                storage,
                read_window: None,
                archive_reader,
            }))),
            Ok(ArchiveCaptureDecision::BudgetLimited) => {
                Ok(HistoryArchiveAdmission::BudgetLimited(Box::new(
                    HistoryArchiveBudgetLimited { _owner: owner },
                )))
            }
            Err(error) => {
                // Admission returned without issuing provider work or handing a
                // result to a consumer. A dropped future cannot reach this path.
                settle_unused_execution(&storage, owner).await?;
                Err(error)
            }
        }
    }
    /// Poll progress without starting a segment read or charging its work, even
    /// when every attached provider block has become readable.
    pub async fn retrieval_status<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        id: Uuid,
        owner: &HistoryArchiveExecutionOwner,
    ) -> Result<HistoryArchiveRetrievalStatus, ApiError> {
        let snapshot = Self::authorized_retrieval(
            context,
            subject,
            scopes,
            id,
            owner.permit(),
            HistoryArchiveRetrievalAccess::Inspect,
        )
        .await?;
        Ok(HistoryArchiveRetrievalStatus::from_snapshot(&snapshot))
    }

    /// Read the same principal-owned enrollment with a newly admitted execution.
    /// Current and captured authorization both run before exposing even progress.
    pub async fn resume_retrieval<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        id: Uuid,
        owner: HistoryArchiveExecutionOwner,
    ) -> Result<HistoryArchiveResumption, ApiError> {
        let permit = owner.permit().clone();
        let snapshot = Self::authorized_retrieval(
            context,
            subject,
            scopes,
            id,
            &permit,
            HistoryArchiveRetrievalAccess::Inspect,
        )
        .await?;
        let status = HistoryArchiveRetrievalStatus::from_snapshot(&snapshot);
        let Some(horizon) = snapshot.preparation_until() else {
            return Ok(HistoryArchiveResumption::Observed {
                status,
                owner: Box::new(owner),
            });
        };
        let read =
            Self::prepare_retrieved(context, subject, scopes, owner, &snapshot, horizon).await?;
        Ok(HistoryArchiveResumption::Read(Box::new(read)))
    }

    async fn prepare_retrieved<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        owner: HistoryArchiveExecutionOwner,
        snapshot: &HistoryArchiveRetrievalSnapshot,
        horizon: DateTime<Utc>,
    ) -> Result<HistoryArchiveResult, ApiError> {
        let capture = snapshot.capture();
        let query = Self {
            id: capture.id(),
            principal: capture.principal(),
            collection: snapshot.collection(),
            resource: capture.selection().resource(),
            permit: owner.permit().clone(),
            owner,
            storage: storage_handle(context),
            read_window: Some(
                if snapshot.state() == HistoryArchiveRetrievalState::Preparing {
                    ArchiveReadWindow::Direct(horizon)
                } else {
                    ArchiveReadWindow::Retrieved(horizon)
                },
            ),
            archive_reader: capture.archive().map(|descriptor| {
                context
                    .history_archive_readers()
                    .for_reference(descriptor.location())
            }),
        };
        query.execute(context, subject, scopes).await
    }

    /// Cancel only this principal's subscription using a current registered execution.
    /// Acknowledging the same cancellation again does not refund a second slot.
    pub async fn cancel_retrieval<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        id: Uuid,
        owner: &HistoryArchiveExecutionOwner,
    ) -> Result<(), ApiError> {
        let snapshot = Self::authorized_retrieval(
            context,
            subject,
            scopes,
            id,
            owner.permit(),
            HistoryArchiveRetrievalAccess::Withdraw,
        )
        .await?;
        if snapshot.state() != HistoryArchiveRetrievalState::Withdrawn {
            return Err(ApiError::ServiceUnavailable(
                "Archive withdrawal was not confirmed".into(),
            ));
        }
        Ok(())
    }

    async fn authorized_retrieval<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        id: Uuid,
        permit: &HistoryArchiveExecutionPermit,
        access: HistoryArchiveRetrievalAccess,
    ) -> Result<HistoryArchiveRetrievalSnapshot, ApiError> {
        let storage = storage_handle(context);
        let scope = permit.reenter_scope(&storage.current_execution_scope())?;
        let subject = subject.validated_principal_id()?;
        storage
            .run_in_scope_send(scope, async {
                let actor = principal(context, &subject).await?;
                let absent = || ApiError::NotFound("History request unavailable".into());
                let lookup =
                    |mode| storage.resume_history_archive_retrieval(id, actor, mode, permit);
                let observed = lookup(HistoryArchiveRetrievalAccess::Inspect)
                    .await?
                    .ok_or_else(absent)?;
                authorize_capture(
                    context,
                    &subject,
                    scopes,
                    observed.collection(),
                    observed.capture(),
                )
                .await?;
                if access == HistoryArchiveRetrievalAccess::Withdraw
                    && observed.capture().task_id().is_some()
                {
                    return Err(ApiError::Conflict(
                        "Cancel this archive query through its task".into(),
                    ));
                }
                if principal(context, &subject).await? != actor {
                    return Err(absent());
                }
                lookup(access).await?.ok_or_else(absent)
            })
            .await
    }

    /// A caller can subscribe or withdraw after its original query was created,
    /// including after that query prepared a row. Consult the same durable
    /// subscription before issuing work and again before releasing the row.
    async fn bind_current_subscription(
        &mut self,
        capture: &HistoryArchiveCapture,
    ) -> Result<(), ApiError> {
        if self.read_window.is_some() || !capture.can_read_retained(Utc::now()) {
            return Ok(());
        }
        if let Some(subscription) = self
            .storage
            .resume_history_archive_retrieval(
                self.id,
                self.principal,
                HistoryArchiveRetrievalAccess::Inspect,
                &self.permit,
            )
            .await?
        {
            let until = subscription.readable_until().ok_or_else(|| {
                if subscription.state() == HistoryArchiveRetrievalState::Withdrawn {
                    ApiError::NotFound("History request unavailable".into())
                } else {
                    ApiError::ServiceUnavailable("Archive retrieval is not readable".into())
                }
            })?;
            self.read_window = Some(ArchiveReadWindow::Retrieved(until));
        }
        Ok(())
    }

    async fn resumed_capture(
        &self,
        access: HistoryArchiveRetrievalAccess,
        window: ArchiveReadWindow,
    ) -> Result<HistoryArchiveCapture, StorageError> {
        let snapshot: HistoryArchiveRetrievalSnapshot = self
            .storage
            .resume_history_archive_retrieval(self.id, self.principal, access, &self.permit)
            .await?
            .ok_or_else(|| StorageError::not_found("History request unavailable"))?;
        if snapshot.state() == HistoryArchiveRetrievalState::Withdrawn {
            return Err(StorageError::not_found("History request unavailable"));
        }
        if window.permits(&snapshot, Utc::now()) {
            return Ok(snapshot.into_capture());
        }
        Err(StorageError::unavailable(
            "Archive retrieval availability changed",
        ))
    }

    async fn checked<S: AuthzSubject + ?Sized>(
        &self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
    ) -> Result<HistoryArchiveCapture, ApiError> {
        if !self.storage.same_instance(&storage_handle(context))
            || principal(context, subject).await? != self.principal
        {
            return Err(ApiError::NotFound("History request unavailable".into()));
        }
        let capture = self.load_capture().await?;
        if capture.selection().resource() != self.resource {
            return Err(ApiError::NotFound("History request unavailable".into()));
        }
        authorize_capture(context, subject, scopes, self.collection, &capture).await?;
        // Recheck the same permit after external policy work, including the
        // adapter's current expiry observation, before exposing any projection.
        self.load_capture().await
    }
    async fn load_capture(&self) -> Result<HistoryArchiveCapture, ApiError> {
        if let Some(window) = self.read_window {
            return Ok(self
                .resumed_capture(HistoryArchiveRetrievalAccess::Inspect, window)
                .await?);
        }
        Self::load_admitted_capture(&self.storage, self.id, self.principal, &self.permit).await
    }

    async fn load_admitted_capture(
        storage: &StorageHandle,
        id: Uuid,
        principal: PrincipalIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<HistoryArchiveCapture, ApiError> {
        storage
            .history_archive_capture(id, principal, permit)
            .await?
            .ok_or_else(|| ApiError::Gone("History request expired or unavailable".into()))
    }
    /// Attach this authorized capture to the shared provider obligation before dispatch.
    pub async fn reserve_retrieval<S: AuthzSubject + ?Sized>(
        &self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        block: HistoryArchiveRetrievalBlock,
    ) -> Result<HistoryArchiveRetrievalAdmission, ApiError> {
        let scope = self
            .permit
            .reenter_scope(&self.storage.current_execution_scope())?;
        self.storage
            .run_in_scope(scope, async {
                let capture = self.checked(context, subject, scopes).await?;
                let request = HistoryArchiveRetrievalRequest::for_capture(&capture, block)?;
                Ok(self
                    .storage
                    .reserve_history_archive_retrieval(&request, &self.permit)
                    .await?)
            })
            .await
    }

    /// Discover the enrolled source using the query's own producer and reader.
    /// A fixture-wide permit cannot inspect a different execution's capture.
    #[cfg(all(test, unix, feature = "integration-test-support"))]
    pub(crate) async fn retrieval_source_for_test<S: AuthzSubject + ?Sized>(
        &self,
        context: &AppContext,
        subject: &S,
    ) -> Result<hubuum_storage_core::HistoryArchiveRetrievalSource, ApiError> {
        use hubuum_artifacts::{ArtifactLimits, ArtifactManifest};
        use hubuum_storage_core::HistoryArchiveRetrievalSource;

        let scope = self
            .permit
            .reenter_scope(&self.storage.current_execution_scope())?;
        self.storage
            .run_in_scope(scope, async {
                let capture = self.checked(context, subject, None).await?;
                assert!(capture.can_read_retained(Utc::now()));
                let location = capture.archive().expect("retained fixture").location();
                let reader = self
                    .archive_reader
                    .as_ref()
                    .expect("selected archive reader");
                if capture.read_budget_root().is_some() {
                    self.storage
                        .reserve_history_archive_read(
                            self.id,
                            self.principal,
                            u64::from(ArtifactLimits::format_ceiling().manifest_bytes()),
                            &self.permit,
                        )
                        .await?;
                }
                let bytes = reader.published_manifest(location).await.unwrap();
                let manifest = ArtifactManifest::decode(
                    &bytes,
                    location.identity(),
                    ArtifactLimits::format_ceiling(),
                )
                .unwrap();
                let source = HistoryArchiveRetrievalSource::new(manifest);
                assert_eq!(source.reference(), location);
                Ok(source)
            })
            .await
    }

    /// Withdraw this capture from every shared provider block it requested.
    pub async fn withdraw_retrieval<S: AuthzSubject + ?Sized>(
        &self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
    ) -> Result<(), ApiError> {
        let scope = self
            .permit
            .reenter_scope(&self.storage.current_execution_scope())?;
        self.storage
            .run_in_scope(scope, async {
                self.checked(context, subject, scopes).await?;
                self.storage
                    .withdraw_history_archive_retrieval(self.id, self.principal, &self.permit)
                    .await?;
                Ok(())
            })
            .await
    }

    pub async fn execute<S: AuthzSubject + ?Sized>(
        self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
    ) -> Result<HistoryArchiveResult, ApiError> {
        let storage = self.storage.clone();
        let scope = self
            .permit
            .reenter_scope(&storage.current_execution_scope())?;
        self.permit.validate_scope(&scope)?;
        let context = context.clone();
        let subject = subject.validated_principal_id()?;
        let scopes = scopes.cloned();
        #[cfg(test)]
        let candidates = crate::permissions::visibility::CandidateFetchCapture::current();
        // The pair was committed before this task can issue work. The task owns
        // the original query/epoch/API override/deadline and every issued await.
        // Dropping the caller cannot drop a provider/blocking await underneath
        // it. Lost/failed completion still retains the native owner obligation.
        let work = async move {
            storage
                .run_in_scope_send(
                    scope,
                    self.execute_in_scope(&context, &subject, scopes.as_ref()),
                )
                .await
        }
        .in_current_span()
        .with_current_subscriber();
        let work = crate::storage::SpawnObservationContext::current().run(work);
        #[cfg(test)]
        let work = candidates.run(work);
        let prepared = tokio::spawn(work).await.map_err(|_| {
            ApiError::ServiceUnavailable("Archive read task completion unavailable".into())
        })??;
        let task_joined = ArchiveReadTaskJoined(prepared.query.permit.producer().clone());
        Ok(HistoryArchiveResult {
            prepared,
            task_joined,
        })
    }

    async fn execute_in_scope(
        mut self,
        context: &AppContext,
        subject: &crate::models::PrincipalID,
        scopes: Option<&TokenScope>,
    ) -> Result<PreparedArchiveRead, ApiError> {
        let capture = self.checked(context, subject, scopes).await?;
        self.bind_current_subscription(&capture).await?;
        use HistoryArchiveReadOutcome::{Coverage, MissingPinnedArtifact};
        let now = Utc::now();
        let mut outcome = Coverage(capture.coverage(now));
        let mut row = None;
        let mut charged = 0;
        if capture.can_read_retained(now) {
            let reservation = if let Some(window) = self.read_window {
                self.resumed_capture(HistoryArchiveRetrievalAccess::ReserveRead, window)
                    .await
            } else {
                self.storage
                    .reserve_history_archive_read(
                        self.id,
                        self.principal,
                        capture.read_attempt_bytes() as u64,
                        &self.permit,
                    )
                    .await
            };
            match reservation {
                Ok(reserved)
                    if reserved.id() == capture.id()
                        && reserved.principal() == capture.principal()
                        && reserved.read_budget_root() == capture.read_budget_root()
                        && reserved.archive() == capture.archive()
                        && reserved.coverage(now) == outcome.coverage() => {}
                Ok(_) => return Err(archive_unavailable()),
                Err(error)
                    if error.kind() == StorageErrorKind::InputTooLarge
                        && error.api_request_rejection().is_none()
                        && error.task_capacity_rejection().is_none() =>
                {
                    return Ok(PreparedArchiveRead {
                        query: self,
                        row: None,
                        outcome: Coverage(HistoryArchiveCoverageState::BudgetLimited),
                        charged_read_bytes: 0,
                    });
                }
                Err(error) => return Err(error.into()),
            };
            let descriptor = capture.archive().ok_or_else(archive_unavailable)?;
            let store = self.archive_reader.as_ref().ok_or_else(|| {
                ApiError::ServiceUnavailable("Captured archive destination unavailable".into())
            })?;
            let mut budget = ByteLimit::new(capture.read_attempt_bytes()).start();
            let read = async {
                let (_, record) = RetainedHistorySegment::open_for_lookup(
                    store.as_ref(),
                    descriptor.location(),
                    &mut budget,
                )
                .await?
                .read(
                    descriptor.format_version(),
                    &SegmentScope::new(
                        StorageBackupHistorySection::CollectionHistory,
                        self.resource,
                    ),
                    self.resource,
                    HistoryArchivePoint::Exact {
                        version: descriptor.identity().version(),
                    },
                )
                .await?;
                let record = record.ok_or_else(|| {
                    ArtifactError::Corrupt("Pinned archive version missing".into())
                })?;
                let (interval, dependencies, payload) = record.into_parts();
                capture
                    .resolve_retained_row(
                        StorageRecordIdentity::new(interval.resource(), interval.version()),
                        interval.valid_from()..interval.valid_to(),
                        &dependencies,
                        payload,
                    )
                    .map_err(|_| {
                        ArtifactError::Corrupt(
                            "Pinned archive differs from captured version".into(),
                        )
                    })
            }
            .await;
            charged = budget.used();
            match read {
                Ok(value) => {
                    row = Some(PreparedRow {
                        value,
                        grouped: capture
                            .read_budget_root()
                            .map(|_| Box::new(descriptor.clone())),
                    });
                }
                Err(ArtifactError::Limit(_)) => {
                    outcome = Coverage(HistoryArchiveCoverageState::BudgetLimited)
                }
                Err(ArtifactError::Corrupt(_)) => {
                    outcome = Coverage(HistoryArchiveCoverageState::Corrupt)
                }
                Err(ArtifactError::NotFound) => {
                    outcome = if store
                        .confirm_missing_publication(descriptor.location())
                        .await
                        .unwrap_or(false)
                    {
                        MissingPinnedArtifact
                    } else {
                        Coverage(HistoryArchiveCoverageState::Unavailable)
                    };
                }
                Err(_) => outcome = Coverage(HistoryArchiveCoverageState::Unavailable),
            }
        } else if outcome.coverage() == HistoryArchiveCoverageState::Complete
            && capture.archive().is_none()
        {
            row = capture.hot().cloned().map(|value| PreparedRow {
                value,
                grouped: None,
            });
        }
        let latest = self.checked(context, subject, scopes).await?;
        if latest.coverage(Utc::now()) == HistoryArchiveCoverageState::Expired {
            outcome = Coverage(HistoryArchiveCoverageState::Expired);
            row = None;
        }
        Ok(PreparedArchiveRead {
            query: self,
            row,
            outcome,
            charged_read_bytes: charged,
        })
    }
}

// This receipt proves this application task joined, not remote provider or
// transport quiescence. It cannot retire an owner or release byte accounting.
struct ArchiveReadTaskJoined(HistoryProducerContext);

impl ArchiveReadTaskJoined {
    fn confirm(self, owner: &HistoryArchiveExecutionOwner) -> Result<(), StorageError> {
        if &self.0 != owner.permit().producer() {
            return Err(StorageError::unavailable(
                "Joined archive reader does not own this execution",
            ));
        }
        Ok(())
    }
}

pub struct HistoryArchiveResult {
    prepared: PreparedArchiveRead,
    task_joined: ArchiveReadTaskJoined,
}

/// Retain the descriptor checked against the actual frame. A later lookup
/// cannot substitute a shorter list of required versions.
struct PreparedRow {
    value: HistoryArchiveRow,
    grouped: Option<Box<HistoryArchiveDescriptor>>,
}

struct PreparedArchiveRead {
    query: HistoryArchiveQuery,
    row: Option<PreparedRow>,
    outcome: HistoryArchiveReadOutcome,
    charged_read_bytes: usize,
}
/// Authorized projection, deliberately distinct from the opaque retained result.
pub struct HistoryArchiveView {
    // This affine owner follows the authorized projection. No detached wire
    // representation or Drop implementation can retire its physical work.
    _owner: HistoryArchiveExecutionOwner,
    _task_joined: ArchiveReadTaskJoined,
    capture_id: Uuid,
    scope: HistoryArchiveSelection,
    generation: HistoryArchiveCatalogGeneration,
    captured_at: DateTime<Utc>,
    available_until: DateTime<Utc>,
    coverage: HistoryArchiveCoverageState,
    row: Option<PreparedRow>,
    charged_read_bytes: usize,
}
impl HistoryArchiveView {
    /// A local test has consumed the result without handing bytes to a transport.
    #[cfg(all(test, feature = "integration-test-support"))]
    pub(crate) async fn finish_in_process(
        self,
        storage: &StorageHandle,
    ) -> Result<(), StorageError> {
        let owner = self._owner;
        let joined = self._task_joined.confirm(&owner);
        drop(self.row);
        let drained = owner
            .after_drained(std::future::ready(Ok(())), std::future::ready(joined))
            .await?;
        storage.settle_history_producer(drained.producer()).await?;
        storage
            .settle_history_publication(drained.into_publication())
            .await
    }

    pub const fn capture_id(&self) -> Uuid {
        self.capture_id
    }
    pub const fn scope(&self) -> &HistoryArchiveSelection {
        &self.scope
    }
    pub const fn captured_at(&self) -> DateTime<Utc> {
        self.captured_at
    }
    pub const fn available_until(&self) -> DateTime<Utc> {
        self.available_until
    }

    pub const fn coverage(&self) -> HistoryArchiveCoverageState {
        self.coverage
    }
    pub const fn row(&self) -> Option<&HistoryArchiveRow> {
        match (&self.row, self.coverage) {
            (Some(row), HistoryArchiveCoverageState::Complete) => Some(&row.value),
            _ => None,
        }
    }
    pub const fn generation(&self) -> HistoryArchiveCatalogGeneration {
        self.generation
    }
    pub const fn charged_read_bytes(&self) -> usize {
        self.charged_read_bytes
    }
}
impl HistoryArchiveResult {
    pub async fn access<S: AuthzSubject + ?Sized>(
        mut self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
    ) -> Result<HistoryArchiveView, ApiError> {
        let storage = self.prepared.query.storage.clone();
        let scope = self
            .prepared
            .query
            .permit
            .reenter_scope(&storage.current_execution_scope())?;
        storage
            .run_in_scope(scope, async move {
                let query = &mut self.prepared.query;
                let capture = query.checked(context, subject, scopes).await?;
                query.bind_current_subscription(&capture).await?;
                self.into_view(&capture)
            })
            .await
    }

    fn into_view(self, capture: &HistoryArchiveCapture) -> Result<HistoryArchiveView, ApiError> {
        let Self {
            prepared,
            task_joined,
        } = self;
        let now = Utc::now();
        let expired = capture.coverage(now) == HistoryArchiveCoverageState::Expired;
        if let Some(descriptor) = prepared.row.as_ref().and_then(|row| row.grouped.as_deref())
            && Some(descriptor) != capture.archive()
        {
            return Err(archive_unavailable());
        }
        if !expired
            && prepared
                .query
                .read_window
                .is_some_and(|window| now >= window.until())
        {
            return Err(ApiError::Gone(
                "Archive retrieval availability expired".into(),
            ));
        }
        Ok(HistoryArchiveView {
            capture_id: capture.id(),
            scope: capture.selection().clone(),
            generation: capture.generation(),
            captured_at: capture.captured_at(),
            available_until: prepared
                .query
                .read_window
                .map_or(capture.available_until(), ArchiveReadWindow::until),
            coverage: if expired {
                HistoryArchiveCoverageState::Expired
            } else {
                prepared.outcome.coverage()
            },
            row: if expired { None } else { prepared.row },
            charged_read_bytes: prepared.charged_read_bytes,
            _owner: prepared.query.owner,
            _task_joined: task_joined,
        })
    }
}
