use async_trait::async_trait;
use chrono::{DateTime, Utc};
use hubuum_domain::{
    ClassId, CollectionId, HistoryRecordId, ObjectId, PrincipalId, PrincipalIdentity, ResourceId,
    ResourceIdentity, ResourceRevision, TaskId,
};
use hubuum_query::{FilterField, QueryOptions, SortParam};

use crate::{
    StorageClass, StorageCollection, StorageError, StorageExportTemplate, StorageIdentityEvidence,
    StorageObject, StoragePage, StorageRemoteTarget, StorageValidationError,
};

mod navigation;
pub use navigation::*;
mod computed;
pub use computed::*;
mod relations;
pub use relations::*;

mod page_budget;
pub use page_budget::StorageHistoryPageBudget;

/// Collection visibility applied by the adapter before counting or paging.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StorageHistoryCollectionScope {
    All,
    Visible(Vec<CollectionId>),
}

/// Backend-neutral request for one resource's temporal history page.
#[derive(Clone)]
pub struct StorageHistoryListQuery {
    entity_id: ResourceId,
    query_options: QueryOptions,
    collection_scope: StorageHistoryCollectionScope,
}

impl StorageHistoryListQuery {
    #[must_use]
    pub const fn new(
        entity_id: ResourceId,
        query_options: QueryOptions,
        collection_scope: StorageHistoryCollectionScope,
    ) -> Self {
        Self {
            entity_id,
            query_options,
            collection_scope,
        }
    }

    #[must_use]
    pub const fn entity_id(&self) -> ResourceId {
        self.entity_id
    }

    #[must_use]
    pub const fn query_options(&self) -> &QueryOptions {
        &self.query_options
    }

    #[must_use]
    pub const fn collection_scope(&self) -> &StorageHistoryCollectionScope {
        &self.collection_scope
    }

    #[must_use]
    pub fn into_parts(self) -> (ResourceId, QueryOptions, StorageHistoryCollectionScope) {
        (self.entity_id, self.query_options, self.collection_scope)
    }
}

/// Backend-neutral request for one object's temporal history page.
#[derive(Clone)]
pub struct StorageObjectHistoryListQuery {
    object_id: ObjectId,
    class_id: ClassId,
    query_options: QueryOptions,
    collection_scope: StorageHistoryCollectionScope,
}

impl StorageObjectHistoryListQuery {
    #[must_use]
    pub const fn new(
        object_id: ObjectId,
        class_id: ClassId,
        query_options: QueryOptions,
        collection_scope: StorageHistoryCollectionScope,
    ) -> Self {
        Self {
            object_id,
            class_id,
            query_options,
            collection_scope,
        }
    }

    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        ObjectId,
        ClassId,
        QueryOptions,
        StorageHistoryCollectionScope,
    ) {
        (
            self.object_id,
            self.class_id,
            self.query_options,
            self.collection_scope,
        )
    }
}

/// Exact historical name selection across object identities within one class.
///
/// Visibility applies to both the stored snapshot and the current object. A
/// missing current object is included only when `include_deleted` is enabled by
/// the application's deleted-history policy. A moved object remains live and
/// requires access to its actual current collection.
#[derive(Clone)]
pub struct StorageObjectHistoryNameQuery {
    class_id: ClassId,
    name: String,
    options: QueryOptions,
    collection_scope: StorageHistoryCollectionScope,
    include_deleted: bool,
}

impl StorageObjectHistoryNameQuery {
    pub fn try_new(
        class_id: ClassId,
        name: String,
        mut options: QueryOptions,
    ) -> Result<Self, StorageValidationError> {
        if name.contains('\0') {
            return Err(StorageValidationError::invalid(
                "Historical name cannot contain NUL",
            ));
        }
        validate_object_history_options(&mut options)?;
        Ok(Self {
            class_id,
            name,
            options,
            collection_scope: StorageHistoryCollectionScope::All,
            include_deleted: false,
        })
    }

    #[must_use]
    pub fn visibility(
        mut self,
        scope: StorageHistoryCollectionScope,
        include_deleted: bool,
    ) -> Self {
        self.collection_scope = scope;
        self.include_deleted = include_deleted;
        self
    }

    pub fn with_options(self, options: QueryOptions) -> Result<Self, StorageValidationError> {
        Ok(Self::try_new(self.class_id, self.name, options)?
            .visibility(self.collection_scope, self.include_deleted))
    }

    #[must_use]
    pub const fn class_id(&self) -> ClassId {
        self.class_id
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[must_use]
    pub const fn options(&self) -> &QueryOptions {
        &self.options
    }

    #[must_use]
    pub const fn collection_scope(&self) -> &StorageHistoryCollectionScope {
        &self.collection_scope
    }

    #[must_use]
    pub const fn include_deleted(&self) -> bool {
        self.include_deleted
    }
}

fn validate_object_history_options(
    options: &mut QueryOptions,
) -> Result<(), StorageValidationError> {
    if options
        .filters()
        .iter()
        .any(|filter| *filter.field() != FilterField::Revision)
        || options.structured_filter().is_some()
    {
        return Err(StorageValidationError::invalid(
            "Only revision filters are supported for history",
        ));
    }
    if options
        .sort()
        .iter()
        .any(|sort| !matches!(sort.field, FilterField::HistoryId | FilterField::Revision))
    {
        return Err(StorageValidationError::invalid(
            "History can only be ordered by history_id or revision",
        ));
    }
    if !options
        .sort()
        .iter()
        .any(|sort| sort.field == FilterField::HistoryId)
    {
        options
            .sort_mut()
            .append_tie_breaker(SortParam::new(FilterField::HistoryId, true))
            .map_err(|error| StorageValidationError::invalid(error.to_string()))?;
    }
    Ok(())
}

/// A bounded class population selected from retained object validity intervals.
/// Current and historical collections must both be visible. Only callers with
/// deleted-history authority may include objects without a live identity.
#[derive(Clone)]
pub struct StorageClassObjectsAsOfQuery {
    class_id: ClassId,
    at: DateTime<Utc>,
    expected_resource: Option<ResourceIdentity>,
    options: QueryOptions,
    collection_scope: StorageHistoryCollectionScope,
    include_deleted: bool,
}

impl StorageClassObjectsAsOfQuery {
    pub fn try_new(
        class_id: ClassId,
        at: DateTime<Utc>,
        mut options: QueryOptions,
    ) -> Result<Self, StorageValidationError> {
        validate_object_history_options(&mut options)?;
        if options.limit().is_none() {
            return Err(StorageValidationError::invalid(
                "Historical population requires an explicit page limit",
            ));
        }
        Ok(Self {
            class_id,
            at,
            expected_resource: None,
            options,
            collection_scope: StorageHistoryCollectionScope::All,
            include_deleted: false,
        })
    }

    #[must_use]
    pub fn visibility(
        mut self,
        scope: StorageHistoryCollectionScope,
        include_deleted: bool,
    ) -> Self {
        self.collection_scope = scope;
        self.include_deleted = include_deleted;
        self
    }

    pub fn with_options(self, options: QueryOptions) -> Result<Self, StorageValidationError> {
        let mut next = Self::try_new(self.class_id, self.at, options)?
            .visibility(self.collection_scope, self.include_deleted);
        next.expected_resource = self.expected_resource;
        Ok(next)
    }

    /// Original canonical class selection, resolved before population I/O.
    /// This expected identity is not authorization; the adapter rechecks it
    /// under the original productive scope before COUNT or page selection.
    #[must_use]
    pub const fn for_resource(mut self, resource: ResourceIdentity) -> Self {
        self.expected_resource = Some(resource);
        self
    }

    pub const fn expected_resource(&self) -> Option<ResourceIdentity> {
        self.expected_resource
    }

    #[must_use]
    pub const fn class_id(&self) -> ClassId {
        self.class_id
    }
    #[must_use]
    pub const fn at(&self) -> DateTime<Utc> {
        self.at
    }
    #[must_use]
    pub const fn options(&self) -> &QueryOptions {
        &self.options
    }
    #[must_use]
    pub const fn collection_scope(&self) -> &StorageHistoryCollectionScope {
        &self.collection_scope
    }
    #[must_use]
    pub const fn include_deleted(&self) -> bool {
        self.include_deleted
    }
}

/// Point-in-time lookup shared by non-object history resources.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageHistoryAsOfQuery {
    entity_id: ResourceId,
    at: DateTime<Utc>,
    expected_resource: Option<ResourceIdentity>,
}

impl StorageHistoryAsOfQuery {
    #[must_use]
    pub const fn new(entity_id: ResourceId, at: DateTime<Utc>) -> Self {
        Self {
            entity_id,
            at,
            expected_resource: None,
        }
    }

    /// Original canonical identity resolved by the caller before history I/O.
    /// This is an expected selection input, not authorization or a validated
    /// read proof. The adapter must compare it in its productive snapshot.
    #[must_use]
    pub const fn for_resource(mut self, resource: ResourceIdentity) -> Self {
        self.expected_resource = Some(resource);
        self
    }

    pub const fn expected_resource(&self) -> Option<ResourceIdentity> {
        self.expected_resource
    }

    #[must_use]
    pub const fn into_parts(self) -> (ResourceId, DateTime<Utc>) {
        (self.entity_id, self.at)
    }
}

/// Point-in-time lookup for an object constrained by its class route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageObjectHistoryAsOfQuery {
    object_id: ObjectId,
    class_id: ClassId,
    at: DateTime<Utc>,
    expected_resource: Option<ResourceIdentity>,
}

impl StorageObjectHistoryAsOfQuery {
    #[must_use]
    pub const fn new(object_id: ObjectId, class_id: ClassId, at: DateTime<Utc>) -> Self {
        Self {
            object_id,
            class_id,
            at,
            expected_resource: None,
        }
    }

    /// Original canonical object identity captured before historical I/O.
    /// This selection binding is not an authorization or publication proof.
    #[must_use]
    pub const fn for_resource(mut self, resource: ResourceIdentity) -> Self {
        self.expected_resource = Some(resource);
        self
    }

    pub const fn expected_resource(&self) -> Option<ResourceIdentity> {
        self.expected_resource
    }

    #[must_use]
    pub const fn into_parts(self) -> (ObjectId, ClassId, DateTime<Utc>) {
        (self.object_id, self.class_id, self.at)
    }
}

/// Backend-neutral kind of change represented by a temporal history entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageHistoryOperation {
    Create,
    Update,
    Delete,
}

impl StorageHistoryOperation {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
}

/// Common temporal and provenance values for one history entry.
#[derive(Clone, PartialEq, Eq)]
pub struct StorageHistoryMetadata {
    logical_identity: Option<StorageIdentityEvidence>,
    operation: StorageHistoryOperation,
    valid_from: DateTime<Utc>,
    valid_to: Option<DateTime<Utc>>,
    actor_id: Option<PrincipalId>,
    history_entry_id: HistoryRecordId,
    actor_kind: Option<String>,
    initiator_principal_id: Option<PrincipalId>,
    task_id: Option<TaskId>,
    revision: ResourceRevision,
}

/// Named temporal and provenance values used by application mappers.
pub struct StorageHistoryMetadataParts {
    logical_identity: Option<StorageIdentityEvidence>,
    operation: StorageHistoryOperation,
    valid_from: DateTime<Utc>,
    valid_to: Option<DateTime<Utc>>,
    actor_id: Option<PrincipalId>,
    history_entry_id: HistoryRecordId,
    actor_kind: Option<String>,
    initiator_principal_id: Option<PrincipalId>,
    task_id: Option<TaskId>,
    revision: ResourceRevision,
}

impl StorageHistoryMetadataParts {
    pub fn logical_identity(&self) -> Option<&StorageIdentityEvidence> {
        self.logical_identity.as_ref()
    }

    #[must_use]
    pub const fn operation(&self) -> StorageHistoryOperation {
        self.operation
    }

    #[must_use]
    pub const fn valid_from(&self) -> DateTime<Utc> {
        self.valid_from
    }

    #[must_use]
    pub const fn valid_to(&self) -> Option<DateTime<Utc>> {
        self.valid_to
    }

    #[must_use]
    pub const fn actor_id(&self) -> Option<PrincipalId> {
        self.actor_id
    }

    #[must_use]
    pub const fn history_entry_id(&self) -> HistoryRecordId {
        self.history_entry_id
    }

    #[must_use]
    pub fn actor_kind(&self) -> Option<&str> {
        self.actor_kind.as_deref()
    }

    #[must_use]
    pub const fn initiator_principal_id(&self) -> Option<PrincipalId> {
        self.initiator_principal_id
    }

    #[must_use]
    pub const fn task_id(&self) -> Option<TaskId> {
        self.task_id
    }

    #[must_use]
    pub const fn revision(&self) -> ResourceRevision {
        self.revision
    }
}

impl StorageHistoryMetadata {
    pub fn logical_identity(&self) -> Option<&StorageIdentityEvidence> {
        self.logical_identity.as_ref()
    }
    #[must_use]
    pub fn with_logical_identity(mut self, identity: StorageIdentityEvidence) -> Self {
        self.logical_identity = Some(identity);
        self
    }

    pub const fn operation(&self) -> StorageHistoryOperation {
        self.operation
    }
    pub const fn valid_from(&self) -> DateTime<Utc> {
        self.valid_from
    }
    pub const fn valid_to(&self) -> Option<DateTime<Utc>> {
        self.valid_to
    }
    pub const fn history_entry_id(&self) -> HistoryRecordId {
        self.history_entry_id
    }

    pub fn try_new(
        operation: StorageHistoryOperation,
        valid_from: DateTime<Utc>,
        valid_to: Option<DateTime<Utc>>,
        history_entry_id: HistoryRecordId,
        revision: ResourceRevision,
    ) -> Result<Self, StorageValidationError> {
        if valid_to.is_some_and(|timestamp| timestamp < valid_from) {
            return Err(StorageValidationError::invalid(
                "history valid_to must not be earlier than valid_from",
            ));
        }
        Ok(Self {
            logical_identity: None,
            operation,
            valid_from,
            valid_to,
            actor_id: None,
            history_entry_id,
            actor_kind: None,
            initiator_principal_id: None,
            task_id: None,
            revision,
        })
    }

    #[must_use]
    pub fn actor(mut self, actor_id: Option<PrincipalId>, actor_kind: Option<String>) -> Self {
        self.actor_id = actor_id;
        self.actor_kind = actor_kind;
        self
    }

    #[must_use]
    pub const fn initiator_principal_id(
        mut self,
        initiator_principal_id: Option<PrincipalId>,
    ) -> Self {
        self.initiator_principal_id = initiator_principal_id;
        self
    }

    #[must_use]
    pub const fn task_id(mut self, task_id: Option<TaskId>) -> Self {
        self.task_id = task_id;
        self
    }

    #[must_use]
    pub fn into_parts(self) -> StorageHistoryMetadataParts {
        StorageHistoryMetadataParts {
            logical_identity: self.logical_identity,
            operation: self.operation,
            valid_from: self.valid_from,
            valid_to: self.valid_to,
            actor_id: self.actor_id,
            history_entry_id: self.history_entry_id,
            actor_kind: self.actor_kind,
            initiator_principal_id: self.initiator_principal_id,
            task_id: self.task_id,
            revision: self.revision,
        }
    }

    #[must_use]
    pub const fn revision(&self) -> ResourceRevision {
        self.revision
    }
}

/// One resolved principal name used to enrich history provenance.
#[derive(Clone, PartialEq, Eq)]
pub struct StorageHistoryPrincipalName {
    principal_id: PrincipalIdentity,
    name: String,
}

impl StorageHistoryPrincipalName {
    #[must_use]
    pub const fn identity(&self) -> PrincipalIdentity {
        self.principal_id
    }
    #[must_use]
    pub fn new(principal_id: PrincipalIdentity, name: impl Into<String>) -> Self {
        Self {
            principal_id,
            name: name.into(),
        }
    }

    #[must_use]
    pub fn into_parts(self) -> (PrincipalIdentity, String) {
        (self.principal_id, self.name)
    }
}

/// One collection revision returned by [`HistoryStorage`].
#[derive(Clone, PartialEq, Eq)]
pub struct StorageCollectionHistoryRecord {
    record: StorageCollection,
    metadata: StorageHistoryMetadata,
}

impl StorageCollectionHistoryRecord {
    pub fn try_new(
        record: StorageCollection,
        metadata: StorageHistoryMetadata,
    ) -> Result<Self, StorageValidationError> {
        if record.revision() != metadata.revision() {
            return Err(StorageValidationError::invalid(
                "collection history record and metadata revisions must match",
            ));
        }
        Ok(Self { record, metadata })
    }

    #[must_use]
    pub fn into_parts(self) -> (StorageCollection, StorageHistoryMetadata) {
        (self.record, self.metadata)
    }
}

/// One class revision returned by [`HistoryStorage`].
#[derive(Clone, PartialEq)]
pub struct StorageClassHistoryRecord {
    record: StorageClass,
    metadata: StorageHistoryMetadata,
}

impl StorageClassHistoryRecord {
    pub fn try_new(
        record: StorageClass,
        metadata: StorageHistoryMetadata,
    ) -> Result<Self, StorageValidationError> {
        if record.revision() != metadata.revision() {
            return Err(StorageValidationError::invalid(
                "class history record and metadata revisions must match",
            ));
        }
        Ok(Self { record, metadata })
    }

    #[must_use]
    pub fn into_parts(self) -> (StorageClass, StorageHistoryMetadata) {
        (self.record, self.metadata)
    }
}

/// One object revision returned by [`HistoryStorage`].
#[derive(Clone, PartialEq)]
pub struct StorageObjectHistoryRecord {
    record: StorageObject,
    metadata: StorageHistoryMetadata,
}

impl StorageObjectHistoryRecord {
    pub fn try_new(
        record: StorageObject,
        metadata: StorageHistoryMetadata,
    ) -> Result<Self, StorageValidationError> {
        Self::validate_revision(&record, &metadata)?;
        Ok(Self { record, metadata })
    }

    pub(crate) fn validate_revision(
        record: &StorageObject,
        metadata: &StorageHistoryMetadata,
    ) -> Result<(), StorageValidationError> {
        if record.revision() != metadata.revision() {
            return Err(StorageValidationError::invalid(
                "object history record and metadata revisions must match",
            ));
        }
        Ok(())
    }

    #[must_use]
    pub fn into_parts(self) -> (StorageObject, StorageHistoryMetadata) {
        (self.record, self.metadata)
    }
}

/// One export-template revision returned by [`HistoryStorage`].
#[derive(Clone, PartialEq)]
pub struct StorageExportTemplateHistoryRecord {
    record: StorageExportTemplate,
    metadata: StorageHistoryMetadata,
}

impl StorageExportTemplateHistoryRecord {
    pub fn try_new(
        record: StorageExportTemplate,
        metadata: StorageHistoryMetadata,
    ) -> Result<Self, StorageValidationError> {
        if record.metadata().revision() != metadata.revision() {
            return Err(StorageValidationError::invalid(
                "export-template history record and metadata revisions must match",
            ));
        }
        Ok(Self { record, metadata })
    }

    #[must_use]
    pub fn into_parts(self) -> (StorageExportTemplate, StorageHistoryMetadata) {
        (self.record, self.metadata)
    }
}

/// One remote-target revision returned by [`HistoryStorage`].
///
/// Deliberately does not implement `Debug`: transport templates and
/// authentication configuration may contain secrets.
#[derive(Clone, PartialEq)]
pub struct StorageRemoteTargetHistoryRecord {
    record: StorageRemoteTarget,
    metadata: StorageHistoryMetadata,
}

impl StorageRemoteTargetHistoryRecord {
    pub fn try_new(
        record: StorageRemoteTarget,
        metadata: StorageHistoryMetadata,
    ) -> Result<Self, StorageValidationError> {
        if record.metadata().revision() != metadata.revision() {
            return Err(StorageValidationError::invalid(
                "remote-target history record and metadata revisions must match",
            ));
        }
        Ok(Self { record, metadata })
    }

    #[must_use]
    pub fn into_parts(self) -> (StorageRemoteTarget, StorageHistoryMetadata) {
        (self.record, self.metadata)
    }
}

/// Complete temporal-history capability required of every selectable backend.
#[async_trait]
pub trait HistoryStorage: Send + Sync {
    /// The complete shared definition set at this instant, including known empty sets.
    /// None means retained history is unavailable; never substitute live definitions.
    async fn get_computed_field_history(
        &self,
        query: StorageComputedFieldHistoryQuery,
    ) -> Result<Option<StorageHistoricalComputedFields>, StorageError>;

    /// Raw bounded candidates with endpoint context from the same instant.
    /// The application authorizes current and historical edges/endpoints before
    /// exposing rows, counts or cursors. Adapters hydrate each page in bounded batches.
    async fn list_relation_history(
        &self,
        query: StorageRelationHistoryQuery,
    ) -> Result<StoragePage<StorageRelationHistoryEntry>, StorageError>;

    async fn list_history_markers(
        &self,
        query: StorageHistoryNavigationQuery,
    ) -> Result<StoragePage<StorageHistoryMarker>, StorageError>;

    async fn get_history_entry(
        &self,
        query: StorageHistoryEntryQuery,
    ) -> Result<Option<StorageHistoryEntry>, StorageError>;

    async fn resolve_history_principal_names(
        &self,
        principal_ids: Vec<PrincipalIdentity>,
    ) -> Result<Vec<StorageHistoryPrincipalName>, StorageError>;

    async fn list_collection_history(
        &self,
        query: StorageHistoryListQuery,
    ) -> Result<StoragePage<StorageCollectionHistoryRecord>, StorageError>;

    async fn get_collection_history_as_of(
        &self,
        query: StorageHistoryAsOfQuery,
    ) -> Result<Option<StorageCollectionHistoryRecord>, StorageError>;

    async fn list_class_history(
        &self,
        query: StorageHistoryListQuery,
    ) -> Result<StoragePage<StorageClassHistoryRecord>, StorageError>;

    async fn get_class_history_as_of(
        &self,
        query: StorageHistoryAsOfQuery,
    ) -> Result<Option<StorageClassHistoryRecord>, StorageError>;

    async fn list_object_history(
        &self,
        query: StorageObjectHistoryListQuery,
    ) -> Result<StoragePage<StorageObjectHistoryRecord>, StorageError>;

    async fn list_class_objects_as_of(
        &self,
        query: StorageClassObjectsAsOfQuery,
    ) -> Result<StoragePage<StorageObjectHistoryRecord>, StorageError>;

    async fn list_object_history_by_name(
        &self,
        query: StorageObjectHistoryNameQuery,
    ) -> Result<StoragePage<StorageObjectHistoryRecord>, StorageError>;

    async fn get_object_history_as_of(
        &self,
        query: StorageObjectHistoryAsOfQuery,
    ) -> Result<Option<StorageObjectHistoryRecord>, StorageError>;

    async fn list_export_template_history(
        &self,
        query: StorageHistoryListQuery,
    ) -> Result<StoragePage<StorageExportTemplateHistoryRecord>, StorageError>;

    async fn get_export_template_history_as_of(
        &self,
        query: StorageHistoryAsOfQuery,
    ) -> Result<Option<StorageExportTemplateHistoryRecord>, StorageError>;

    async fn list_remote_target_history(
        &self,
        query: StorageHistoryListQuery,
    ) -> Result<StoragePage<StorageRemoteTargetHistoryRecord>, StorageError>;

    async fn get_remote_target_history_as_of(
        &self,
        query: StorageHistoryAsOfQuery,
    ) -> Result<Option<StorageRemoteTargetHistoryRecord>, StorageError>;
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn history_queries_own_their_visibility_boundary() {
        let query = StorageHistoryListQuery::new(
            ResourceId::new(17).unwrap(),
            QueryOptions::new(Vec::new(), Vec::new(), Some(25), None, true).unwrap(),
            StorageHistoryCollectionScope::Visible(vec![
                CollectionId::new(3).unwrap(),
                CollectionId::new(5).unwrap(),
            ]),
        );

        let (entity_id, options, scope) = query.into_parts();
        assert_eq!(entity_id, ResourceId::new(17).unwrap());
        assert_eq!(options.limit(), Some(25));
        assert_eq!(
            scope,
            StorageHistoryCollectionScope::Visible(vec![
                CollectionId::new(3).unwrap(),
                CollectionId::new(5).unwrap(),
            ])
        );
    }

    #[test]
    fn population_pagination_preserves_original_class_and_visibility() {
        let original = ResourceIdentity::generate();
        let scope = StorageHistoryCollectionScope::Visible(vec![CollectionId::new(3).unwrap()]);
        let query = StorageClassObjectsAsOfQuery::try_new(
            ClassId::new(7).unwrap(),
            Utc::now(),
            QueryOptions::new(vec![], vec![], Some(10), None, false).unwrap(),
        )
        .unwrap()
        .for_resource(original)
        .visibility(scope.clone(), true);
        let next = query
            .with_options(QueryOptions::new(vec![], vec![], Some(2), None, true).unwrap())
            .unwrap();
        assert_eq!(next.expected_resource(), Some(original));
        assert_eq!(next.collection_scope(), &scope);
        assert!(next.include_deleted());
        assert_eq!(next.options().limit(), Some(2));
    }

    #[test]
    fn history_metadata_preserves_complete_provenance() {
        let valid_from = Utc.with_ymd_and_hms(2026, 8, 10, 12, 0, 0).unwrap();
        let revision = ResourceRevision::new(7).unwrap();
        let history_entry_id = HistoryRecordId::new(41).unwrap();
        let metadata = StorageHistoryMetadata::try_new(
            StorageHistoryOperation::Update,
            valid_from,
            None,
            history_entry_id,
            revision,
        )
        .unwrap()
        .actor(PrincipalId::new(11).ok(), Some("human".to_string()))
        .initiator_principal_id(PrincipalId::new(13).ok())
        .task_id(TaskId::new(17).ok());
        let parts = metadata.into_parts();

        assert_eq!(parts.operation, StorageHistoryOperation::Update);
        assert_eq!(parts.valid_from, valid_from);
        assert_eq!(parts.valid_to, None);
        assert_eq!(parts.actor_id, PrincipalId::new(11).ok());
        assert_eq!(parts.history_entry_id, history_entry_id);
        assert_eq!(parts.actor_kind, Some("human".to_string()));
        assert_eq!(parts.initiator_principal_id, PrincipalId::new(13).ok());
        assert_eq!(parts.task_id, TaskId::new(17).ok());
        assert_eq!(parts.revision, revision);
    }

    #[test]
    fn history_metadata_rejects_reversed_validity_windows() {
        let valid_from = Utc.with_ymd_and_hms(2026, 8, 10, 12, 0, 0).unwrap();

        assert!(
            StorageHistoryMetadata::try_new(
                StorageHistoryOperation::Update,
                valid_from,
                Some(valid_from - chrono::Duration::seconds(1)),
                HistoryRecordId::new(41).unwrap(),
                ResourceRevision::new(7).unwrap(),
            )
            .is_err()
        );
    }
}
