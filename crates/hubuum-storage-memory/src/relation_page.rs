//! Relation lists share their filter and cursor semantics with anchored lists.

use hubuum_domain::{ClassId, ObjectId};
use hubuum_query::{FilterField, QueryOptions};
use hubuum_storage_core::{
    StorageAuthorizationPermission as Permission, StorageClassRelation, StorageError,
    StorageObjectRelation, StoragePage, StorageVisibility,
};

use crate::MemoryState;
use crate::object_filters::{FilterKind, ValueFilter};
use crate::paging::{Column, PageRecord, page_records};
use crate::visibility::VisibleResources;

impl PageRecord for StorageClassRelation {
    fn column(field: &FilterField) -> Option<Column<Self>> {
        Some(match field {
            FilterField::Id => Column::Integer(|row| row.metadata().id().id().into()),
            FilterField::ClassFrom => Column::Integer(|row| row.from_class_id().id().into()),
            FilterField::ClassTo => Column::Integer(|row| row.to_class_id().id().into()),
            FilterField::CreatedAt => Column::Timestamp(|row| row.metadata().created_at()),
            FilterField::UpdatedAt => Column::Timestamp(|row| row.metadata().updated_at()),
            FilterField::Revision => Column::Integer(|row| row.metadata().revision().get()),
            _ => return None,
        })
    }
}

impl PageRecord for StorageObjectRelation {
    fn column(field: &FilterField) -> Option<Column<Self>> {
        Some(match field {
            FilterField::Id => Column::Integer(|row| row.metadata().id().id().into()),
            FilterField::ClassRelation => {
                Column::Integer(|row| row.class_relation_id().id().into())
            }
            FilterField::ObjectFrom => Column::Integer(|row| row.from_object_id().id().into()),
            FilterField::ObjectTo => Column::Integer(|row| row.to_object_id().id().into()),
            FilterField::CreatedAt => Column::Timestamp(|row| row.metadata().created_at()),
            FilterField::UpdatedAt => Column::Timestamp(|row| row.metadata().updated_at()),
            FilterField::Revision => Column::Integer(|row| row.metadata().revision().get()),
            _ => return None,
        })
    }
}

impl MemoryState {
    pub(super) fn class_relation_page(
        &self,
        anchor: Option<ClassId>,
        mut options: QueryOptions,
        visibility: &StorageVisibility,
    ) -> Result<StoragePage<StorageClassRelation>, StorageError> {
        // Endpoint names additionally require read access to the class itself.
        let name_filter = |field| {
            options
                .filters()
                .iter()
                .find(|p| *p.field() == field)
                .map(|p| ValueFilter::new(p, FilterKind::Text))
                .transpose()
        };
        let from = name_filter(FilterField::ClassFromName)?;
        let to = name_filter(FilterField::ClassToName)?;
        let names = (from.is_some() || to.is_some()).then(|| {
            VisibleResources::new(
                self,
                visibility,
                &[Permission::ReadCollection, Permission::ReadClass],
            )
        });
        options
            .filters_mut()
            .try_retain(|p| {
                !matches!(
                    p.field(),
                    FilterField::ClassFromName | FilterField::ClassToName
                )
            })
            .map_err(|e| StorageError::invalid_input(e.to_string()))?;
        let matches = |id: ClassId, filter: &Option<ValueFilter>| {
            filter.as_ref().is_none_or(|filter| {
                self.classes.get(&id.id()).is_some_and(|class| {
                    names.as_ref().is_some_and(|visible| visible.class(class))
                        && filter.text(class.name())
                })
            })
        };
        let rows = self
            .visible_class_relations(visibility, options.filters())?
            .filter(|row| {
                anchor.is_none_or(|id| row.from_class_id() == id || row.to_class_id() == id)
            })
            .filter(|row| matches(row.from_class_id(), &from) && matches(row.to_class_id(), &to));
        page_records(rows, &options, |row| Ok(row.clone()))
    }

    pub(super) fn object_relation_page(
        &self,
        anchor: Option<ObjectId>,
        options: &QueryOptions,
        visibility: &StorageVisibility,
    ) -> Result<StoragePage<StorageObjectRelation>, StorageError> {
        let rows = self
            .visible_object_relations(visibility, options.filters())?
            .filter(|row| {
                anchor.is_none_or(|id| row.from_object_id() == id || row.to_object_id() == id)
            });
        page_records(rows, options, |row| Ok(row.clone()))
    }
}
