//! Catalog fields and visibility for in-memory resource lists.

use async_trait::async_trait;
use hubuum_query::{FilterField, ParsedQueryParam};
use hubuum_storage_core::{
    CatalogStorage, StorageAuthorizationPermission as Permission, StorageCatalogListQuery,
    StorageClass, StorageClassWithCollection, StorageCollection, StorageError, StorageObject,
    StoragePage,
};

use crate::MemoryStorage;
use crate::object_filters::{FilterKind, ValueFilter};
use crate::paging::{Column, PageRecord, Predicate, column_predicate, page_records};
use crate::support::class_with_collection;
use crate::visibility::{VisibleResources, required_permissions};

impl PageRecord for StorageCollection {
    fn column(field: &FilterField) -> Option<Column<Self>> {
        Some(match field {
            FilterField::Id => Column::Integer(|row| row.id().id().into()),
            FilterField::Name => Column::Text(Self::name),
            FilterField::Description => Column::Text(Self::description),
            FilterField::CreatedAt => Column::Timestamp(Self::created_at),
            FilterField::UpdatedAt => Column::Timestamp(Self::updated_at),
            FilterField::Revision => Column::Integer(|row| row.revision().get()),
            _ => return None,
        })
    }
}

impl PageRecord for StorageClass {
    fn predicate<'a>(filter: &ParsedQueryParam) -> Result<Predicate<'a, Self>, StorageError>
    where
        Self: 'a,
    {
        match filter.field() {
            FilterField::ValidateSchema => {
                let predicate = ValueFilter::new(filter, FilterKind::Boolean)?;
                Ok(Box::new(move |row| {
                    predicate.boolean(row.validates_schema())
                }))
            }
            FilterField::JsonSchema => {
                let predicate = ValueFilter::new(filter, FilterKind::Json)?;
                Ok(Box::new(move |row| predicate.document(row.json_schema())))
            }
            _ => column_predicate(filter),
        }
    }

    fn column(field: &FilterField) -> Option<Column<Self>> {
        Some(match field {
            FilterField::Id => Column::Integer(|row| row.id().id().into()),
            FilterField::Name => Column::Text(Self::name),
            FilterField::Description => Column::Text(Self::description),
            FilterField::CreatedAt => Column::Timestamp(Self::created_at),
            FilterField::UpdatedAt => Column::Timestamp(Self::updated_at),
            FilterField::Revision => Column::Integer(|row| row.revision().get()),
            FilterField::Collections | FilterField::CollectionId => {
                Column::Integer(|row| row.collection_id().id().into())
            }
            _ => return None,
        })
    }
}

impl PageRecord for StorageObject {
    fn predicate<'a>(filter: &ParsedQueryParam) -> Result<Predicate<'a, Self>, StorageError>
    where
        Self: 'a,
    {
        if *filter.field() == FilterField::JsonData {
            let predicate = ValueFilter::new(filter, FilterKind::Json)?;
            return Ok(Box::new(move |row| predicate.document(Some(row.data()))));
        }
        column_predicate(filter)
    }

    fn column(field: &FilterField) -> Option<Column<Self>> {
        Some(match field {
            FilterField::Id => Column::Integer(|row| row.id().id().into()),
            FilterField::Name => Column::Text(Self::name),
            FilterField::Description => Column::Text(Self::description),
            FilterField::CreatedAt => Column::Timestamp(Self::created_at),
            FilterField::UpdatedAt => Column::Timestamp(Self::updated_at),
            FilterField::Revision => Column::Integer(|row| row.revision().get()),
            FilterField::Collections | FilterField::CollectionId => {
                Column::Integer(|row| row.collection_id().id().into())
            }
            FilterField::Classes | FilterField::ClassId => {
                Column::Integer(|row| row.class_id().id().into())
            }
            _ => return None,
        })
    }
}

#[async_trait]
impl CatalogStorage for MemoryStorage {
    async fn list_collections(
        &self,
        query: StorageCatalogListQuery,
    ) -> Result<StoragePage<StorageCollection>, StorageError> {
        let (options, visibility) = query.into_parts();
        let required = required_permissions(options.filters(), &[Permission::ReadCollection])?;
        let state = self.state.read().await?;
        let visible = VisibleResources::new(&state, &visibility, &required);
        let rows = state
            .collections
            .values()
            .filter(|row| visible.collection(row.id()));
        page_records(rows, &options, |row| Ok(row.clone()))
    }

    async fn list_classes(
        &self,
        query: StorageCatalogListQuery,
    ) -> Result<StoragePage<StorageClassWithCollection>, StorageError> {
        let (options, visibility) = query.into_parts();
        let required = required_permissions(
            options.filters(),
            &[Permission::ReadCollection, Permission::ReadClass],
        )?;
        let state = self.state.read().await?;
        let visible = VisibleResources::new(&state, &visibility, &required);
        let rows = state.classes.values().filter(|row| visible.class(row));
        page_records(rows, &options, |row| class_with_collection(&state, row))
    }

    async fn list_objects(
        &self,
        query: StorageCatalogListQuery,
    ) -> Result<StoragePage<StorageObject>, StorageError> {
        let (options, visibility) = query.into_parts();
        let required = required_permissions(
            options.filters(),
            &[Permission::ReadCollection, Permission::ReadObject],
        )?;
        let state = self.state.read().await?;
        let visible = VisibleResources::new(&state, &visibility, &required);
        let rows = state.objects.values().filter(|row| visible.object(row));
        page_records(rows, &options, |row| Ok(row.clone()))
    }
}
