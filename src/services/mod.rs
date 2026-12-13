pub(crate) mod artifacts;
pub mod authentication;
pub(crate) mod authorization;
pub(crate) mod authorization_resources;
pub(crate) mod authorized_traversal;
pub(crate) mod catalog;
pub(crate) mod class_fields;
mod class_relations;
mod classes;
mod collections;
#[doc(hidden)]
pub mod computed_fields;
pub(crate) mod computed_objects;
pub(crate) mod delegated_access;
pub(crate) mod event_administration;
pub(crate) mod groups;
pub(crate) mod history;
pub mod identity;
pub(crate) mod import_boundary;
pub(crate) mod import_payload;
pub(crate) mod inventory;
pub(crate) mod object_aggregates;
mod object_relations;
mod objects;
pub(crate) mod operational_administration;
pub(crate) mod related_filter_authorization;
pub(crate) mod relation_queries;
pub(crate) mod remote_targets;
pub(crate) mod search_hydration;
pub(crate) mod storage_boundary;
#[doc(hidden)]
mod task_discovery;
pub mod tasks;
pub(crate) mod unified_search;

pub use class_relations::ClassRelationService;
pub(crate) use class_relations::{
    prepare_and_create_class_relation, resolve_and_delete_class_relation,
};
pub use classes::ClassService;
pub use collections::CollectionService;
pub use object_relations::ObjectRelationService;
pub(crate) use object_relations::{
    prepare_and_create_object_relation, resolve_and_delete_object_relation,
};
pub use objects::ObjectService;

#[cfg(test)]
use std::sync::Arc;

use crate::storage::StorageHandle;
#[cfg(test)]
use crate::storage::{
    ClassRelationStorage, ClassStorage, CollectionStorage, ObjectRelationStorage, ObjectStorage,
    ObservedStorage, StorageObservation, StorageObserver,
};

#[cfg(test)]
struct TestStorageObserver;

#[cfg(test)]
impl StorageObserver for TestStorageObserver {
    fn operation_finished(&self, _observation: &StorageObservation) {}
}

/// Application use-case facade.
#[derive(Clone)]
pub struct Services {
    classes: ClassService,
    class_relations: ClassRelationService,
    collections: CollectionService,
    objects: ObjectService,
    object_relations: ObjectRelationService,
}

impl Services {
    pub(crate) fn from_storage(storage: StorageHandle) -> Self {
        Self {
            classes: ClassService::new(storage.class_store()),
            class_relations: ClassRelationService::new(storage.class_relation_store()),
            collections: CollectionService::new(storage.collection_store()),
            objects: ObjectService::new(storage.object_store()),
            object_relations: ObjectRelationService::new(storage.object_relation_store()),
        }
    }

    #[cfg(test)]
    pub(crate) fn from_resource_storage<S>(storage: S) -> Self
    where
        S: CollectionStorage
            + ClassStorage
            + ObjectStorage
            + ClassRelationStorage
            + ObjectRelationStorage
            + 'static,
    {
        let storage = Arc::new(ObservedStorage::new(
            storage,
            "test",
            Arc::new(TestStorageObserver),
        ));
        Self {
            classes: ClassService::new(storage.clone()),
            class_relations: ClassRelationService::new(storage.clone()),
            collections: CollectionService::new(storage.clone()),
            objects: ObjectService::new(storage.clone()),
            object_relations: ObjectRelationService::new(storage),
        }
    }

    pub fn classes(&self) -> &ClassService {
        &self.classes
    }

    pub fn class_relations(&self) -> &ClassRelationService {
        &self.class_relations
    }

    pub fn collections(&self) -> &CollectionService {
        &self.collections
    }

    pub fn objects(&self) -> &ObjectService {
        &self.objects
    }

    pub fn object_relations(&self) -> &ObjectRelationService {
        &self.object_relations
    }
}

pub mod schema_evolution;

pub mod credential_approvals;

pub mod query_usage;
pub mod runtime_settings;

pub mod auth_sessions;

pub mod credential_activity;

pub(crate) mod exports;

pub(crate) mod deletion_recovery;
pub(crate) mod schema_profiling;

pub use history::archive;
pub mod security_candidates;

pub mod auth_interactions;
