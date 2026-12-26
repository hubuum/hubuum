use super::*;

#[async_trait]
impl ObjectAggregateStorage for StorageHandle {
    async fn aggregate_objects(
        &self,
        query: StorageObjectAggregateQuery,
        authorization: StorageObjectAggregateAuthorization<'_>,
    ) -> Result<StorageObjectAggregatePage, StorageError> {
        observed_backend!(
            self,
            ObjectAggregate,
            aggregate_objects(query, authorization)
        )
    }
}

#[async_trait]
impl RelationQueryStorage for StorageHandle {
    async fn list_class_relations(
        &self,
        query: StorageRelationListQuery,
    ) -> Result<StoragePage<StorageClassRelation>, StorageError> {
        observed_backend!(self, RelationQuery, list_class_relations(query))
    }

    async fn list_object_relations(
        &self,
        query: StorageRelationListQuery,
    ) -> Result<StoragePage<StorageObjectRelation>, StorageError> {
        observed_backend!(self, RelationQuery, list_object_relations(query))
    }

    async fn list_class_relations_touching(
        &self,
        query: StorageRelationTouchingQuery,
    ) -> Result<StoragePage<StorageClassRelation>, StorageError> {
        observed_backend!(self, RelationQuery, list_class_relations_touching(query))
    }

    async fn list_object_relations_touching(
        &self,
        query: StorageRelationTouchingQuery,
    ) -> Result<StoragePage<StorageObjectRelation>, StorageError> {
        observed_backend!(self, RelationQuery, list_object_relations_touching(query))
    }

    async fn list_class_relations_touching_ids(
        &self,
        query: StorageRelationIdsQuery,
    ) -> Result<Vec<StorageClassRelation>, StorageError> {
        observed_backend!(
            self,
            RelationQuery,
            list_class_relations_touching_ids(query)
        )
    }

    async fn list_class_relations_between_ids(
        &self,
        query: StorageRelationIdsQuery,
    ) -> Result<Vec<StorageClassRelation>, StorageError> {
        observed_backend!(self, RelationQuery, list_class_relations_between_ids(query))
    }

    async fn list_object_relations_between_ids(
        &self,
        query: StorageRelationIdsQuery,
    ) -> Result<Vec<StorageObjectRelation>, StorageError> {
        observed_backend!(
            self,
            RelationQuery,
            list_object_relations_between_ids(query)
        )
    }

    async fn list_object_relations_touching_ids(
        &self,
        query: StorageObjectRelationsTouchingIdsQuery,
    ) -> Result<Vec<StorageObjectRelation>, StorageError> {
        observed_backend!(
            self,
            RelationQuery,
            list_object_relations_touching_ids(query)
        )
    }

    async fn list_related_classes(
        &self,
        query: StorageRelationGraphQuery,
    ) -> Result<StoragePage<StorageClassGraphRow>, StorageError> {
        observed_backend!(self, RelationQuery, list_related_classes(query))
    }

    async fn list_related_objects(
        &self,
        query: StorageRelationGraphQuery,
    ) -> Result<StoragePage<StorageObjectGraphRow>, StorageError> {
        observed_backend!(self, RelationQuery, list_related_objects(query))
    }

    async fn list_related_objects_for_roots(
        &self,
        query: StorageRelatedObjectsForRootsQuery,
    ) -> Result<Vec<StorageRelatedObjectIncludeRow>, StorageError> {
        observed_backend!(self, RelationQuery, list_related_objects_for_roots(query))
    }

    async fn list_bidirectionally_related_objects_for_roots(
        &self,
        query: StorageBidirectionalRelatedObjectsQuery,
    ) -> Result<Vec<StorageRelatedObjectForRootRow>, StorageError> {
        observed_backend!(
            self,
            RelationQuery,
            list_bidirectionally_related_objects_for_roots(query)
        )
    }
}

#[async_trait]
impl UnifiedSearchStorage for StorageHandle {
    async fn search_collections(
        &self,
        query: StorageUnifiedSearchQuery,
    ) -> Result<StorageCandidatePage<StorageUnifiedSearchCandidate<StorageCollection>>, StorageError>
    {
        observed_backend!(self, UnifiedSearch, search_collections(query))
    }

    async fn search_classes(
        &self,
        query: StorageUnifiedSearchQuery,
    ) -> Result<
        StorageCandidatePage<StorageUnifiedSearchCandidate<StorageClassWithCollection>>,
        StorageError,
    > {
        observed_backend!(self, UnifiedSearch, search_classes(query))
    }

    async fn search_objects(
        &self,
        query: StorageUnifiedSearchQuery,
    ) -> Result<StorageCandidatePage<StorageUnifiedSearchCandidate<StorageObject>>, StorageError>
    {
        observed_backend!(self, UnifiedSearch, search_objects(query))
    }
}
