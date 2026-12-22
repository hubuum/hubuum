use hubuum_budget::{ByteBudget, ByteLimit};
use hubuum_domain::{ObjectRelationLimit, RelationLabel, TemplateAlias};
use hubuum_query::TraversalBudget;
use std::fmt;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use hubuum_domain::{
    ClassId, ClassRelationId, CollectionId, ObjectId, ObjectRelationId, ResourceId,
    ResourceRevision,
};
use hubuum_query::QueryOptions;
use serde::Serialize;
use serde_json::Value;

use crate::{
    StorageClassSchemaPolicy, StorageError, StoragePage, StorageRecordMetadata,
    StorageValidationError, StorageVisibility,
};

fn validate_graph_path<T>(
    depth: i32,
    path: &[T],
    ancestor: T,
    descendant: T,
) -> Result<(), StorageValidationError>
where
    T: Copy + Eq + std::hash::Hash,
{
    let depth = usize::try_from(depth).map_err(|_| {
        StorageValidationError::invalid("relation graph depth must be greater than zero")
    })?;
    if depth == 0
        || path.len() != depth.saturating_add(1)
        || path.first().copied() != Some(ancestor)
        || path.last().copied() != Some(descendant)
        || path
            .iter()
            .copied()
            .collect::<std::collections::HashSet<_>>()
            .len()
            != path.len()
    {
        return Err(StorageValidationError::invalid(
            "relation graph depth, endpoints, and path are inconsistent",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageClassRelation {
    metadata: StorageRecordMetadata,
    from_class_id: ClassId,
    to_class_id: ClassId,
    forward_label: Option<RelationLabel>,
    reverse_label: Option<RelationLabel>,
    forward_template_alias: Option<TemplateAlias>,
    reverse_template_alias: Option<TemplateAlias>,
    from_max_relations: Option<ObjectRelationLimit>,
    to_max_relations: Option<ObjectRelationLimit>,
}

/// Named, validated components of a class relation.
#[derive(Clone, Debug)]
pub struct StorageClassRelationParts {
    relation: StorageClassRelation,
}
impl StorageClassRelationParts {
    pub fn id(&self) -> ClassRelationId {
        ClassRelationId::from(self.relation.metadata.id())
    }
    pub fn metadata(&self) -> StorageRecordMetadata {
        self.relation.metadata
    }
    pub fn from_class_id(&self) -> ClassId {
        self.relation.from_class_id
    }
    pub fn to_class_id(&self) -> ClassId {
        self.relation.to_class_id
    }
    pub fn forward_label(&self) -> Option<&RelationLabel> {
        self.relation.forward_label.as_ref()
    }
    pub fn reverse_label(&self) -> Option<&RelationLabel> {
        self.relation.reverse_label.as_ref()
    }
    pub fn forward_alias(&self) -> Option<&TemplateAlias> {
        self.relation.forward_template_alias.as_ref()
    }
    pub fn reverse_alias(&self) -> Option<&TemplateAlias> {
        self.relation.reverse_template_alias.as_ref()
    }
    pub fn from_limit(&self) -> Option<ObjectRelationLimit> {
        self.relation.from_max_relations
    }
    pub fn to_limit(&self) -> Option<ObjectRelationLimit> {
        self.relation.to_max_relations
    }
}

impl StorageClassRelation {
    pub fn try_new(
        metadata: StorageRecordMetadata,
        from_class_id: ClassId,
        to_class_id: ClassId,
    ) -> Result<Self, StorageValidationError> {
        if from_class_id >= to_class_id {
            return Err(StorageValidationError::invalid(
                "class relation endpoints must be distinct and canonically ordered",
            ));
        }
        Ok(Self {
            metadata,
            from_class_id,
            to_class_id,
            forward_label: None,
            reverse_label: None,
            forward_template_alias: None,
            reverse_template_alias: None,
            from_max_relations: None,
            to_max_relations: None,
        })
    }

    /// Replace revision/timestamps while preserving this relation's identity and details.
    pub fn try_with_metadata(
        mut self,
        metadata: StorageRecordMetadata,
    ) -> Result<Self, StorageValidationError> {
        if metadata.id() != self.metadata.id() {
            return Err(StorageValidationError::invalid(
                "updated class relation metadata must preserve its identifier",
            ));
        }
        self.metadata = metadata;
        Ok(self)
    }

    #[must_use]
    pub fn with_labels(
        mut self,
        forward: Option<RelationLabel>,
        reverse: Option<RelationLabel>,
    ) -> Self {
        self.forward_label = forward;
        self.reverse_label = reverse;
        self
    }

    pub fn try_with_template_aliases(
        mut self,
        forward: Option<String>,
        reverse: Option<String>,
    ) -> Result<Self, StorageValidationError> {
        self.forward_template_alias = forward
            .map(TemplateAlias::from_canonical)
            .transpose()
            .map_err(|e| StorageValidationError::invalid(e.to_string()))?;
        self.reverse_template_alias = reverse
            .map(TemplateAlias::from_canonical)
            .transpose()
            .map_err(|e| StorageValidationError::invalid(e.to_string()))?;
        Ok(self)
    }

    pub fn try_with_relation_limits(
        mut self,
        from: Option<i32>,
        to: Option<i32>,
    ) -> Result<Self, StorageValidationError> {
        self.from_max_relations = from
            .map(ObjectRelationLimit::new)
            .transpose()
            .map_err(|e| StorageValidationError::invalid(e.to_string()))?;
        self.to_max_relations = to
            .map(ObjectRelationLimit::new)
            .transpose()
            .map_err(|e| StorageValidationError::invalid(e.to_string()))?;
        Ok(self)
    }

    pub fn with_relation_details(
        mut self,
        forward: Option<TemplateAlias>,
        reverse: Option<TemplateAlias>,
        from: Option<ObjectRelationLimit>,
        to: Option<ObjectRelationLimit>,
    ) -> Self {
        self.forward_template_alias = forward;
        self.reverse_template_alias = reverse;
        self.from_max_relations = from;
        self.to_max_relations = to;
        self
    }

    #[must_use]
    pub const fn metadata(&self) -> StorageRecordMetadata {
        self.metadata
    }

    #[must_use]
    pub const fn from_class_id(&self) -> ClassId {
        self.from_class_id
    }

    #[must_use]
    pub const fn to_class_id(&self) -> ClassId {
        self.to_class_id
    }

    #[must_use]
    pub fn forward_label(&self) -> Option<&RelationLabel> {
        self.forward_label.as_ref()
    }

    #[must_use]
    pub fn reverse_label(&self) -> Option<&RelationLabel> {
        self.reverse_label.as_ref()
    }

    #[must_use]
    pub fn forward_template_alias(&self) -> Option<&str> {
        self.forward_template_alias
            .as_ref()
            .map(TemplateAlias::as_str)
    }

    #[must_use]
    pub fn reverse_template_alias(&self) -> Option<&str> {
        self.reverse_template_alias
            .as_ref()
            .map(TemplateAlias::as_str)
    }

    #[must_use]
    pub fn from_max_relations(&self) -> Option<i32> {
        self.from_max_relations.map(ObjectRelationLimit::value)
    }

    #[must_use]
    pub fn to_max_relations(&self) -> Option<i32> {
        self.to_max_relations.map(ObjectRelationLimit::value)
    }

    #[must_use]
    pub fn into_parts(self) -> StorageClassRelationParts {
        StorageClassRelationParts { relation: self }
    }

    /// Return the canonical class-relation snapshot stored in audit documents.
    #[must_use]
    pub fn audit_snapshot(&self) -> Value {
        serde_json::json!({
            "id": ClassRelationId::from(self.metadata.id()).id(),
            "from_hubuum_class_id": self.from_class_id.id(),
            "to_hubuum_class_id": self.to_class_id.id(),
            "forward_label": self.forward_label,
            "reverse_label": self.reverse_label,
            "forward_template_alias": self.forward_template_alias,
            "reverse_template_alias": self.reverse_template_alias,
            "from_max_relations": self.from_max_relations,
            "to_max_relations": self.to_max_relations,
            "created_at": self.metadata.created_at().naive_utc(),
            "updated_at": self.metadata.updated_at().naive_utc(),
            "revision": self.metadata.revision().get(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageObjectRelation {
    metadata: StorageRecordMetadata,
    from_object_id: ObjectId,
    to_object_id: ObjectId,
    class_relation_id: ClassRelationId,
}

impl StorageObjectRelation {
    pub fn try_new(
        metadata: StorageRecordMetadata,
        from_object_id: ObjectId,
        to_object_id: ObjectId,
        class_relation_id: ClassRelationId,
    ) -> Result<Self, StorageValidationError> {
        if from_object_id >= to_object_id {
            return Err(StorageValidationError::invalid(
                "object relation endpoints must be distinct and canonically ordered",
            ));
        }
        Ok(Self {
            metadata,
            from_object_id,
            to_object_id,
            class_relation_id,
        })
    }

    #[must_use]
    pub const fn metadata(&self) -> StorageRecordMetadata {
        self.metadata
    }

    #[must_use]
    pub const fn from_object_id(&self) -> ObjectId {
        self.from_object_id
    }

    #[must_use]
    pub const fn to_object_id(&self) -> ObjectId {
        self.to_object_id
    }

    #[must_use]
    pub const fn class_relation_id(&self) -> ClassRelationId {
        self.class_relation_id
    }

    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        ObjectRelationId,
        ObjectId,
        ObjectId,
        ClassRelationId,
        DateTime<Utc>,
        DateTime<Utc>,
        ResourceRevision,
    ) {
        let (id, created_at, updated_at, revision) = self.metadata.into_parts();
        (
            ObjectRelationId::from(id),
            self.from_object_id,
            self.to_object_id,
            self.class_relation_id,
            created_at,
            updated_at,
            revision,
        )
    }

    /// Return the canonical object-relation snapshot stored in audit documents.
    #[must_use]
    pub fn audit_snapshot(&self) -> Value {
        serde_json::json!({
            "id": ObjectRelationId::from(self.metadata.id()).id(),
            "from_hubuum_object_id": self.from_object_id.id(),
            "to_hubuum_object_id": self.to_object_id.id(),
            "class_relation_id": self.class_relation_id.id(),
            "created_at": self.metadata.created_at().naive_utc(),
            "updated_at": self.metadata.updated_at().naive_utc(),
            "revision": self.metadata.revision().get(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageGraphResource {
    metadata: StorageRecordMetadata,
    name: String,
    collection_id: CollectionId,
    description: String,
}

impl StorageGraphResource {
    #[must_use]
    pub fn new(
        metadata: StorageRecordMetadata,
        name: String,
        collection_id: CollectionId,
        description: String,
    ) -> Self {
        Self {
            metadata,
            name,
            collection_id,
            description,
        }
    }

    #[must_use]
    pub fn into_parts(self) -> (StorageRecordMetadata, String, CollectionId, String) {
        (
            self.metadata,
            self.name,
            self.collection_id,
            self.description,
        )
    }

    #[must_use]
    pub const fn metadata(&self) -> StorageRecordMetadata {
        self.metadata
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct StorageGraphClass {
    resource: StorageGraphResource,
    schema_policy: StorageClassSchemaPolicy,
}

impl StorageGraphClass {
    #[must_use]
    pub fn new(resource: StorageGraphResource, schema_policy: StorageClassSchemaPolicy) -> Self {
        Self {
            resource,
            schema_policy,
        }
    }

    #[must_use]
    pub fn id(&self) -> ClassId {
        ClassId::from(self.resource.metadata().id())
    }

    #[must_use]
    #[allow(clippy::type_complexity)]
    pub fn into_parts(
        self,
    ) -> (
        ClassId,
        String,
        CollectionId,
        Option<Value>,
        bool,
        String,
        DateTime<Utc>,
        DateTime<Utc>,
        ResourceRevision,
    ) {
        let (metadata, name, collection_id, description) = self.resource.into_parts();
        let (id, created_at, updated_at, revision) = metadata.into_parts();
        let (json_schema, validate_schema) = self.schema_policy.into_parts();
        (
            ClassId::from(id),
            name,
            collection_id,
            json_schema,
            validate_schema,
            description,
            created_at,
            updated_at,
            revision,
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct StorageGraphObject {
    resource: StorageGraphResource,
    class_id: ClassId,
    data: Value,
}

impl StorageGraphObject {
    #[must_use]
    pub fn new(resource: StorageGraphResource, class_id: ClassId, data: Value) -> Self {
        Self {
            resource,
            class_id,
            data,
        }
    }

    #[must_use]
    pub fn id(&self) -> ObjectId {
        ObjectId::from(self.resource.metadata().id())
    }

    #[must_use]
    #[allow(clippy::type_complexity)]
    pub fn into_parts(
        self,
    ) -> (
        ObjectId,
        String,
        CollectionId,
        ClassId,
        String,
        Value,
        DateTime<Utc>,
        DateTime<Utc>,
        ResourceRevision,
    ) {
        let (metadata, name, collection_id, description) = self.resource.into_parts();
        let (id, created_at, updated_at, revision) = metadata.into_parts();
        (
            ObjectId::from(id),
            name,
            collection_id,
            self.class_id,
            description,
            self.data,
            created_at,
            updated_at,
            revision,
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct StorageClassGraphRow {
    ancestor: StorageGraphClass,
    descendant: StorageGraphClass,
    depth: i32,
    path: Vec<ClassId>,
}

impl StorageClassGraphRow {
    pub fn try_new(
        ancestor: StorageGraphClass,
        descendant: StorageGraphClass,
        depth: i32,
        path: Vec<ClassId>,
    ) -> Result<Self, StorageValidationError> {
        validate_graph_path(depth, &path, ancestor.id(), descendant.id())?;
        Ok(Self {
            ancestor,
            descendant,
            depth,
            path,
        })
    }

    #[must_use]
    pub fn into_parts(self) -> (StorageGraphClass, StorageGraphClass, i32, Vec<ClassId>) {
        (self.ancestor, self.descendant, self.depth, self.path)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct StorageObjectGraphRow {
    ancestor: StorageGraphObject,
    descendant: StorageGraphObject,
    depth: i32,
    path: Vec<ObjectId>,
}

impl StorageObjectGraphRow {
    pub fn try_new(
        ancestor: StorageGraphObject,
        descendant: StorageGraphObject,
        depth: i32,
        path: Vec<ObjectId>,
    ) -> Result<Self, StorageValidationError> {
        validate_graph_path(depth, &path, ancestor.id(), descendant.id())?;
        Ok(Self {
            ancestor,
            descendant,
            depth,
            path,
        })
    }

    #[must_use]
    pub fn into_parts(self) -> (StorageGraphObject, StorageGraphObject, i32, Vec<ObjectId>) {
        (self.ancestor, self.descendant, self.depth, self.path)
    }
}

/// Cumulative logical size of an export capture. Each multi-root query must
/// charge both ends of a row before retaining it, including repeated objects.
/// The service also accounts for the combined projection across aliases.
pub struct StorageGraphCapture {
    bytes: ByteBudget,
}

impl Default for StorageGraphCapture {
    fn default() -> Self {
        Self {
            bytes: ByteLimit::new(16 * 1024 * 1024).start(),
        }
    }
}

impl StorageGraphCapture {
    fn exceeded() -> StorageError {
        StorageError::invalid_input(
            "Export capture exceeds 16 MiB. Narrow the query or reduce related objects",
        )
    }

    /// Charge compact JSON without allocating a serialized copy.
    ///
    /// # Errors
    ///
    /// Returns an invalid-input error on budget exhaustion and an internal
    /// error on serialization failure. Discard the capture on either error,
    /// since bytes written before the failure remain charged.
    pub fn charge_value<T: Serialize>(&mut self, value: &T) -> Result<(), StorageError> {
        let limit = self.bytes.limit();
        let mut writer = self.bytes.writer(std::io::sink(), limit);
        serde_json::to_writer(&mut writer, value).map_err(|_| {
            if writer.budget().exceeded() {
                Self::exceeded()
            } else {
                StorageError::internal("Unable to serialize graph capture value")
            }
        })
    }

    fn charge_object(&mut self, object: &StorageGraphObject) -> Result<(), StorageError> {
        let resource = &object.resource;
        self.bytes
            .consume(resource.name.len() + resource.description.len())
            .map_err(|_| Self::exceeded())?;
        self.charge_value(&object.data)
    }

    pub fn charge_include(
        &mut self,
        row: &StorageRelatedObjectIncludeRow,
    ) -> Result<(), StorageError> {
        self.charge_object(&row.row.ancestor)?;
        self.charge_object(&row.row.descendant)
    }

    pub fn charge_hydration(
        &mut self,
        row: &StorageRelatedObjectForRootRow,
    ) -> Result<(), StorageError> {
        self.charge_object(&row.descendant)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct StorageRelatedObjectIncludeRow {
    root_object_id: ObjectId,
    row: StorageObjectGraphRow,
}

impl StorageRelatedObjectIncludeRow {
    pub fn try_new(
        root_object_id: ObjectId,
        row: StorageObjectGraphRow,
    ) -> Result<Self, StorageValidationError> {
        if row.ancestor.id() != root_object_id {
            return Err(StorageValidationError::invalid(
                "related-object include root must match the graph ancestor",
            ));
        }
        Ok(Self {
            root_object_id,
            row,
        })
    }

    #[must_use]
    pub fn into_parts(self) -> (ObjectId, StorageObjectGraphRow) {
        (self.root_object_id, self.row)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct StorageRelatedObjectForRootRow {
    root_object_id: ObjectId,
    descendant: StorageGraphObject,
    depth: i32,
    path: Vec<ObjectId>,
}

impl StorageRelatedObjectForRootRow {
    pub fn try_new(
        root_object_id: ObjectId,
        descendant: StorageGraphObject,
        depth: i32,
        path: Vec<ObjectId>,
    ) -> Result<Self, StorageValidationError> {
        validate_graph_path(depth, &path, root_object_id, descendant.id())?;
        Ok(Self {
            root_object_id,
            descendant,
            depth,
            path,
        })
    }

    #[must_use]
    pub fn into_parts(self) -> (ObjectId, StorageGraphObject, i32, Vec<ObjectId>) {
        (self.root_object_id, self.descendant, self.depth, self.path)
    }
}

/// Relation-query page retained as a domain-specific API name.
#[derive(Clone, PartialEq)]
pub struct StorageRelationListQuery {
    options: QueryOptions,
    visibility: StorageVisibility,
}

impl StorageRelationListQuery {
    #[must_use]
    pub const fn new(options: QueryOptions, visibility: StorageVisibility) -> Self {
        Self {
            options,
            visibility,
        }
    }

    #[must_use]
    pub const fn options(&self) -> &QueryOptions {
        &self.options
    }

    #[must_use]
    pub fn into_parts(self) -> (QueryOptions, StorageVisibility) {
        (self.options, self.visibility)
    }
}

impl fmt::Debug for StorageRelationListQuery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        query_debug(
            formatter,
            "StorageRelationListQuery",
            &self.options,
            &self.visibility,
        )
    }
}

#[derive(Clone, PartialEq)]
pub struct StorageRelationTouchingQuery {
    anchor_id: ResourceId,
    options: QueryOptions,
    visibility: StorageVisibility,
}

impl StorageRelationTouchingQuery {
    #[must_use]
    pub const fn new(
        anchor_id: ResourceId,
        options: QueryOptions,
        visibility: StorageVisibility,
    ) -> Self {
        Self {
            anchor_id,
            options,
            visibility,
        }
    }

    #[must_use]
    pub const fn options(&self) -> &QueryOptions {
        &self.options
    }

    #[must_use]
    pub fn into_parts(self) -> (ResourceId, QueryOptions, StorageVisibility) {
        (self.anchor_id, self.options, self.visibility)
    }
}

impl fmt::Debug for StorageRelationTouchingQuery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        query_debug(
            formatter,
            "StorageRelationTouchingQuery",
            &self.options,
            &self.visibility,
        )
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct StorageRelationIdsQuery {
    ids: Vec<ResourceId>,
    visibility: StorageVisibility,
    max_results: Option<u32>,
}

impl StorageRelationIdsQuery {
    #[must_use]
    pub fn new(ids: impl IntoIterator<Item = ResourceId>, visibility: StorageVisibility) -> Self {
        let mut ids = ids.into_iter().collect::<Vec<_>>();
        ids.sort_unstable();
        ids.dedup();
        Self {
            ids,
            visibility,
            max_results: None,
        }
    }

    /// Limit the rows read from storage; zero requests an empty result.
    #[must_use]
    pub fn with_max_results(mut self, max_results: u32) -> Self {
        self.max_results = Some(max_results);
        self
    }

    /// Adapters must apply this bound before materializing matching rows.
    #[must_use]
    pub const fn max_results(&self) -> Option<u32> {
        self.max_results
    }

    /// Sorted, distinct endpoints to match against visible relations.
    #[must_use]
    pub fn ids(&self) -> &[ResourceId] {
        &self.ids
    }

    #[must_use]
    pub const fn visibility(&self) -> &StorageVisibility {
        &self.visibility
    }

    /// Compatibility tuple. This omits `max_results`. Adapters should read
    /// `ids()`, `visibility()`, and `max_results()` from the intact request.
    #[must_use]
    pub fn into_parts(self) -> (Vec<ResourceId>, StorageVisibility) {
        (self.ids, self.visibility)
    }
}

impl fmt::Debug for StorageRelationIdsQuery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StorageRelationIdsQuery")
            .field("id_count", &self.ids.len())
            .field("max_results", &self.max_results)
            .field("visibility", &self.visibility)
            .finish()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct StorageObjectRelationsTouchingIdsQuery {
    object_ids: Vec<ObjectId>,
    excluded_relation_ids: Vec<ObjectRelationId>,
    max_results: usize,
    visibility: StorageVisibility,
}

impl StorageObjectRelationsTouchingIdsQuery {
    #[must_use]
    pub fn new(
        object_ids: impl IntoIterator<Item = ObjectId>,
        max_results: usize,
        visibility: StorageVisibility,
    ) -> Self {
        let mut object_ids = object_ids.into_iter().collect::<Vec<_>>();
        object_ids.sort_unstable();
        object_ids.dedup();
        Self {
            object_ids,
            excluded_relation_ids: Vec::new(),
            max_results,
            visibility,
        }
    }

    #[must_use]
    pub fn excluding_relation_ids(
        mut self,
        relation_ids: impl IntoIterator<Item = ObjectRelationId>,
    ) -> Self {
        self.excluded_relation_ids = relation_ids.into_iter().collect();
        self.excluded_relation_ids.sort_unstable();
        self.excluded_relation_ids.dedup();
        self
    }

    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        Vec<ObjectId>,
        Vec<ObjectRelationId>,
        usize,
        StorageVisibility,
    ) {
        (
            self.object_ids,
            self.excluded_relation_ids,
            self.max_results,
            self.visibility,
        )
    }
}

impl fmt::Debug for StorageObjectRelationsTouchingIdsQuery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StorageObjectRelationsTouchingIdsQuery")
            .field("object_id_count", &self.object_ids.len())
            .field(
                "excluded_relation_id_count",
                &self.excluded_relation_ids.len(),
            )
            .field("max_results", &self.max_results)
            .field("visibility", &self.visibility)
            .finish()
    }
}

#[derive(Clone, PartialEq)]
pub struct StorageRelationGraphQuery {
    root_id: ResourceId,
    traversal: TraversalBudget,
    options: QueryOptions,
    visibility: StorageVisibility,
}

impl StorageRelationGraphQuery {
    #[must_use]
    pub const fn new(
        root_id: ResourceId,
        traversal: TraversalBudget,
        options: QueryOptions,
        visibility: StorageVisibility,
    ) -> Self {
        Self {
            root_id,
            traversal,
            options,
            visibility,
        }
    }

    #[must_use]
    pub const fn options(&self) -> &QueryOptions {
        &self.options
    }

    #[must_use]
    pub fn into_parts(self) -> (ResourceId, TraversalBudget, QueryOptions, StorageVisibility) {
        (self.root_id, self.traversal, self.options, self.visibility)
    }
}

impl fmt::Debug for StorageRelationGraphQuery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        query_debug(
            formatter,
            "StorageRelationGraphQuery",
            &self.options,
            &self.visibility,
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageRelatedDirection {
    Any,
    Outgoing,
    Incoming,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageRelatedSort {
    Path,
    Name,
    CreatedAt,
}

#[derive(Clone, PartialEq, Eq)]
pub struct StorageRelatedObjectsForRootsQuery {
    root_object_ids: Vec<ObjectId>,
    class_id: ClassId,
    class_relation_id: Option<ClassRelationId>,
    direction: StorageRelatedDirection,
    sort: StorageRelatedSort,
    traversal: TraversalBudget,
    limit: i32,
    preserve_alternative_paths: bool,
    visibility: StorageVisibility,
}

impl StorageRelatedObjectsForRootsQuery {
    #[must_use]
    pub fn new(
        root_object_ids: impl IntoIterator<Item = ObjectId>,
        class_id: ClassId,
        visibility: StorageVisibility,
    ) -> Self {
        Self {
            root_object_ids: root_object_ids.into_iter().collect(),
            class_id,
            class_relation_id: None,
            direction: StorageRelatedDirection::Any,
            sort: StorageRelatedSort::Path,
            traversal: TraversalBudget::new(1, hubuum_query::MAX_TRAVERSAL_WORK_ROWS)
                .expect("default traversal budget is valid"),
            limit: 1,
            preserve_alternative_paths: false,
            visibility,
        }
    }

    #[must_use]
    pub const fn class_relation_id(mut self, class_relation_id: Option<ClassRelationId>) -> Self {
        self.class_relation_id = class_relation_id;
        self
    }

    #[must_use]
    pub const fn direction(mut self, direction: StorageRelatedDirection) -> Self {
        self.direction = direction;
        self
    }

    #[must_use]
    pub const fn sort(mut self, sort: StorageRelatedSort) -> Self {
        self.sort = sort;
        self
    }

    #[must_use]
    pub const fn traversal_budget(mut self, traversal: TraversalBudget) -> Self {
        self.traversal = traversal;
        self
    }

    #[must_use]
    pub const fn limit(mut self, limit: i32) -> Self {
        self.limit = limit;
        self
    }

    #[must_use]
    pub const fn preserve_alternative_paths(mut self, preserve: bool) -> Self {
        self.preserve_alternative_paths = preserve;
        self
    }

    #[must_use]
    #[allow(clippy::type_complexity)]
    pub fn into_parts(
        self,
    ) -> (
        Vec<ObjectId>,
        ClassId,
        Option<ClassRelationId>,
        StorageRelatedDirection,
        StorageRelatedSort,
        TraversalBudget,
        i32,
        bool,
        StorageVisibility,
    ) {
        (
            self.root_object_ids,
            self.class_id,
            self.class_relation_id,
            self.direction,
            self.sort,
            self.traversal,
            self.limit,
            self.preserve_alternative_paths,
            self.visibility,
        )
    }
}

impl fmt::Debug for StorageRelatedObjectsForRootsQuery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StorageRelatedObjectsForRootsQuery")
            .field("root_count", &self.root_object_ids.len())
            .field("direction", &self.direction)
            .field("sort", &self.sort)
            .field("traversal", &self.traversal)
            .field("limit", &self.limit)
            .field(
                "preserve_alternative_paths",
                &self.preserve_alternative_paths,
            )
            .field("visibility", &self.visibility)
            .finish()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct StorageBidirectionalRelatedObjectsQuery {
    root_object_ids: Vec<ObjectId>,
    traversal: TraversalBudget,
    per_root_cap: i32,
    capture_limit: Option<usize>,
    preserve_alternative_paths: bool,
    visibility: StorageVisibility,
}

impl StorageBidirectionalRelatedObjectsQuery {
    #[must_use]
    pub fn new(
        root_object_ids: impl IntoIterator<Item = ObjectId>,
        traversal: TraversalBudget,
        per_root_cap: i32,
        preserve_alternative_paths: bool,
        visibility: StorageVisibility,
    ) -> Self {
        Self {
            root_object_ids: root_object_ids.into_iter().collect(),
            traversal,
            per_root_cap,
            capture_limit: None,
            preserve_alternative_paths,
            visibility,
        }
    }

    /// Bound the combined result across roots. Return an error on overflow
    /// so a caller never renders an incomplete neighborhood as complete.
    #[must_use]
    pub fn with_capture_limit(mut self, limit: usize) -> Self {
        self.capture_limit = Some(limit);
        self
    }

    #[must_use]
    pub fn root_object_ids(&self) -> &[ObjectId] {
        &self.root_object_ids
    }

    #[must_use]
    pub const fn traversal_budget(&self) -> TraversalBudget {
        self.traversal
    }

    #[must_use]
    pub const fn per_root_cap(&self) -> i32 {
        self.per_root_cap
    }

    #[must_use]
    pub const fn preserve_alternative_paths(&self) -> bool {
        self.preserve_alternative_paths
    }

    #[must_use]
    pub const fn visibility(&self) -> &StorageVisibility {
        &self.visibility
    }

    /// Combined row cap across roots, applied after per-root ranking.
    #[must_use]
    pub const fn capture_limit(&self) -> Option<usize> {
        self.capture_limit
    }

    /// Compatibility tuple. This omits `capture_limit`. Adapters should use
    /// the named accessors so the combined limit stays available.
    #[must_use]
    pub fn into_parts(self) -> (Vec<ObjectId>, TraversalBudget, i32, bool, StorageVisibility) {
        (
            self.root_object_ids,
            self.traversal,
            self.per_root_cap,
            self.preserve_alternative_paths,
            self.visibility,
        )
    }
}

impl fmt::Debug for StorageBidirectionalRelatedObjectsQuery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StorageBidirectionalRelatedObjectsQuery")
            .field("root_count", &self.root_object_ids.len())
            .field("traversal", &self.traversal)
            .field("per_root_cap", &self.per_root_cap)
            .field("capture_limit", &self.capture_limit)
            .field(
                "preserve_alternative_paths",
                &self.preserve_alternative_paths,
            )
            .field("visibility", &self.visibility)
            .finish()
    }
}

fn query_debug(
    formatter: &mut fmt::Formatter<'_>,
    name: &str,
    options: &QueryOptions,
    visibility: &StorageVisibility,
) -> fmt::Result {
    formatter
        .debug_struct(name)
        .field("filter_count", &options.filters().len())
        .field("sort_count", &options.sort().len())
        .field("limit", &options.limit())
        .field("has_cursor", &options.has_cursor())
        .field("include_total", &options.include_total())
        .field("visibility", visibility)
        .finish()
}

/// Mandatory backend contract for relation listing and graph traversal.
#[async_trait]
pub trait RelationQueryStorage: Send + Sync {
    async fn list_class_relations(
        &self,
        query: StorageRelationListQuery,
    ) -> Result<StoragePage<StorageClassRelation>, StorageError>;

    async fn list_object_relations(
        &self,
        query: StorageRelationListQuery,
    ) -> Result<StoragePage<StorageObjectRelation>, StorageError>;

    async fn list_class_relations_touching(
        &self,
        query: StorageRelationTouchingQuery,
    ) -> Result<StoragePage<StorageClassRelation>, StorageError>;

    async fn list_object_relations_touching(
        &self,
        query: StorageRelationTouchingQuery,
    ) -> Result<StoragePage<StorageObjectRelation>, StorageError>;

    async fn list_class_relations_touching_ids(
        &self,
        query: StorageRelationIdsQuery,
    ) -> Result<Vec<StorageClassRelation>, StorageError>;

    async fn list_class_relations_between_ids(
        &self,
        query: StorageRelationIdsQuery,
    ) -> Result<Vec<StorageClassRelation>, StorageError>;

    async fn list_object_relations_touching_ids(
        &self,
        query: StorageObjectRelationsTouchingIdsQuery,
    ) -> Result<Vec<StorageObjectRelation>, StorageError>;

    async fn list_object_relations_between_ids(
        &self,
        query: StorageRelationIdsQuery,
    ) -> Result<Vec<StorageObjectRelation>, StorageError>;

    async fn list_related_classes(
        &self,
        query: StorageRelationGraphQuery,
    ) -> Result<StoragePage<StorageClassGraphRow>, StorageError>;

    async fn list_related_objects(
        &self,
        query: StorageRelationGraphQuery,
    ) -> Result<StoragePage<StorageObjectGraphRow>, StorageError>;

    async fn list_related_objects_for_roots(
        &self,
        query: StorageRelatedObjectsForRootsQuery,
    ) -> Result<Vec<StorageRelatedObjectIncludeRow>, StorageError>;

    async fn list_bidirectionally_related_objects_for_roots(
        &self,
        query: StorageBidirectionalRelatedObjectsQuery,
    ) -> Result<Vec<StorageRelatedObjectForRootRow>, StorageError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn graph_capture_distinguishes_serialization_failure_from_size_overflow() {
        let invalid = std::collections::BTreeMap::from([((1, 2), 3)]);
        let error = StorageGraphCapture::default()
            .charge_value(&invalid)
            .unwrap_err();
        assert_eq!(error.kind(), crate::StorageErrorKind::Internal);
    }

    #[test]
    fn graph_capture_counts_bytes_across_values() {
        let mut capture = StorageGraphCapture {
            bytes: ByteLimit::new(4).start(),
        };
        capture.charge_value(&"ab").unwrap();
        let error = capture.charge_value(&0).unwrap_err();
        assert_eq!(error.kind(), crate::StorageErrorKind::InvalidInput);
    }

    fn metadata() -> StorageRecordMetadata {
        let now = Utc::now();
        StorageRecordMetadata::try_new(
            ResourceId::new(1).unwrap(),
            now,
            now,
            ResourceRevision::INITIAL,
        )
        .unwrap()
    }

    #[test]
    fn persisted_relations_require_distinct_canonical_endpoints() {
        let class_id = ClassId::new(2).unwrap();
        let object_id = ObjectId::new(3).unwrap();

        assert!(StorageClassRelation::try_new(metadata(), class_id, class_id).is_err());
        assert!(
            StorageObjectRelation::try_new(
                metadata(),
                object_id,
                object_id,
                ClassRelationId::new(1).unwrap(),
            )
            .is_err()
        );
    }

    #[test]
    fn persisted_relation_aliases_must_be_canonical() {
        let relation = StorageClassRelation::try_new(
            metadata(),
            ClassId::new(1).unwrap(),
            ClassId::new(2).unwrap(),
        )
        .unwrap();

        assert!(
            relation
                .try_with_template_aliases(Some("HostName".to_string()), None)
                .is_err()
        );
    }

    #[test]
    fn query_debug_redacts_ids_filters_and_cursors() {
        let options = QueryOptions::new(
            vec![
                hubuum_query::ParsedQueryParam::from_parts(
                    hubuum_query::FilterField::Name,
                    hubuum_query::SearchOperator::Equals { is_negated: false },
                    "secret relation",
                )
                .unwrap(),
            ],
            Vec::new(),
            Some(10),
            Some("secret cursor".to_string()),
            true,
        )
        .unwrap();
        let visibility = StorageVisibility::new(
            hubuum_domain::PrincipalId::new(42).unwrap(),
            true,
            None::<[crate::StorageAuthorizationPermission; 0]>,
            None,
        );
        let debug = format!(
            "{:?}",
            StorageRelationTouchingQuery::new(ResourceId::new(73).unwrap(), options, visibility)
        );

        assert!(debug.contains("filter_count: 1"));
        assert!(debug.contains("has_cursor: true"));
        assert!(!debug.contains("secret relation"));
        assert!(!debug.contains("secret cursor"));
        assert!(!debug.contains("42"));
        assert!(!debug.contains("73"));
    }

    #[test]
    fn touching_ids_debug_redacts_endpoint_and_exclusion_ids() {
        let visibility = StorageVisibility::new(
            hubuum_domain::PrincipalId::new(42).unwrap(),
            true,
            None::<[crate::StorageAuthorizationPermission; 0]>,
            None,
        );
        let query = StorageObjectRelationsTouchingIdsQuery::new(
            [ObjectId::new(73).unwrap()],
            20,
            visibility,
        )
        .excluding_relation_ids([ObjectRelationId::new(99).unwrap()]);

        let debug = format!("{query:?}");

        assert!(debug.contains("object_id_count: 1"));
        assert!(debug.contains("excluded_relation_id_count: 1"));
        assert!(debug.contains("max_results: 20"));
        for id in [42, 73, 99] {
            assert!(!debug.contains(&id.to_string()));
        }
    }
}
