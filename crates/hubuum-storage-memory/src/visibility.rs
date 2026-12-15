//! Resolve local permissions independently of token resource scope.

use std::collections::BTreeSet;

use hubuum_domain::CollectionId;
use hubuum_query::{FilterField, ParsedQueryParam};
use hubuum_storage_core::{
    StorageAuthorizationPermission, StorageClass, StorageClassRelation, StorageCollection,
    StorageError, StorageObject, StorageObjectRelation, StorageResourceScope, StorageVisibility,
};

use crate::MemoryState;
use crate::support::principal_has_collection_permissions;

pub(super) fn required_permissions(
    filters: &[ParsedQueryParam],
    baseline: &[StorageAuthorizationPermission],
) -> Result<Vec<StorageAuthorizationPermission>, StorageError> {
    let mut required = baseline.to_vec();
    for filter in filters
        .iter()
        .filter(|filter| *filter.field() == FilterField::Permissions)
    {
        let permission = StorageAuthorizationPermission::from_name(filter.value())
            .map_err(|err| StorageError::invalid_input(err.to_string()))?;
        required.push(permission);
    }
    Ok(required)
}

/// Local grants restrict parent collections. Token scope independently
/// restricts each resource, including intermediate nodes in a graph walk.
pub(super) struct VisibleResources<'a> {
    allowed: Option<BTreeSet<CollectionId>>,
    scope: Option<&'a StorageResourceScope>,
}

impl<'a> VisibleResources<'a> {
    pub(super) fn new(
        state: &MemoryState,
        visibility: &'a StorageVisibility,
        required: &[StorageAuthorizationPermission],
    ) -> Self {
        let allowed = if !visibility.allows_permissions(required) {
            Some(BTreeSet::new())
        } else if visibility.is_admin() {
            None
        } else {
            Some(
                state
                    .collections
                    .values()
                    .map(StorageCollection::id)
                    .filter(|id| {
                        principal_has_collection_permissions(
                            state,
                            visibility.principal_id(),
                            *id,
                            required,
                        )
                    })
                    .collect(),
            )
        };
        Self {
            allowed,
            scope: visibility.resources(),
        }
    }

    /// Apply token limits before the delegated backend decides object access.
    pub(super) fn delegated_candidates(
        visibility: &'a StorageVisibility,
        required: &[StorageAuthorizationPermission],
    ) -> Self {
        Self {
            allowed: (!visibility.allows_permissions(required)).then(BTreeSet::new),
            scope: visibility.resources(),
        }
    }

    fn allowed(&self, id: CollectionId) -> bool {
        self.allowed.as_ref().is_none_or(|ids| ids.contains(&id))
    }

    pub(super) fn collection(&self, id: CollectionId) -> bool {
        self.allowed(id)
            && self
                .scope
                .is_none_or(|scope| scope.collection_ids().binary_search(&id).is_ok())
    }

    pub(super) fn class(&self, class: &StorageClass) -> bool {
        self.allowed(class.collection_id())
            && self.scope.is_none_or(|scope| {
                scope.class_ids().binary_search(&class.id()).is_ok()
                    || scope
                        .collection_ids()
                        .binary_search(&class.collection_id())
                        .is_ok()
            })
    }

    pub(super) fn object(&self, object: &StorageObject) -> bool {
        self.allowed(object.collection_id())
            && self.scope.is_none_or(|scope| {
                scope.object_ids().binary_search(&object.id()).is_ok()
                    || scope.class_ids().binary_search(&object.class_id()).is_ok()
                    || scope
                        .collection_ids()
                        .binary_search(&object.collection_id())
                        .is_ok()
            })
    }
}

impl MemoryState {
    pub(super) fn visible_class_relations<'a>(
        &'a self,
        visibility: &'a StorageVisibility,
        filters: &[ParsedQueryParam],
    ) -> Result<impl Iterator<Item = &'a StorageClassRelation>, StorageError> {
        let required = required_permissions(
            filters,
            &[StorageAuthorizationPermission::ReadClassRelation],
        )?;
        let visible = VisibleResources::new(self, visibility, &required);
        Ok(self.class_relations.values().filter(move |relation| {
            [relation.from_class_id(), relation.to_class_id()]
                .into_iter()
                .all(|id| {
                    self.classes
                        .get(&id.id())
                        .is_some_and(|class| visible.class(class))
                })
        }))
    }

    pub(super) fn visible_object_relations<'a>(
        &'a self,
        visibility: &'a StorageVisibility,
        filters: &[ParsedQueryParam],
    ) -> Result<impl Iterator<Item = &'a StorageObjectRelation>, StorageError> {
        let required = required_permissions(
            filters,
            &[StorageAuthorizationPermission::ReadObjectRelation],
        )?;
        let visible = VisibleResources::new(self, visibility, &required);
        Ok(self.object_relations.values().filter(move |relation| {
            [relation.from_object_id(), relation.to_object_id()]
                .into_iter()
                .all(|id| {
                    self.objects
                        .get(&id.id())
                        .is_some_and(|object| visible.object(object))
                })
        }))
    }
}
