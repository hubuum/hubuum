//! Select and seek on borrowed records. Project only the requested page so
//! discarded objects never require a clone of their JSON documents.

use std::cmp::Ordering;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use hubuum_query::{CursorValue, FilterField, QueryOptions, SortParam};
use hubuum_storage_core::{
    CatalogStorage, StorageAuthorizationPermission as Permission, StorageCatalogListQuery,
    StorageClass, StorageClassWithCollection, StorageCollection, StorageError, StorageObject,
    StoragePage,
};

use crate::MemoryStorage;
use crate::object_filters::ObjectFilters;
use crate::support::{ResourceFilters, class_with_collection, invalid_contract_value};
use crate::visibility::{VisibleResources, required_permissions};

enum Column<T> {
    Integer(fn(&T) -> i64),
    Text(fn(&T) -> &str),
    Timestamp(fn(&T) -> DateTime<Utc>),
}

#[derive(PartialOrd, Ord, PartialEq, Eq)]
enum Key<'a> {
    Integer(i64),
    Text(&'a str),
    Timestamp(chrono::NaiveDateTime),
}

impl<T> Column<T> {
    fn key<'a>(&self, row: &'a T) -> Key<'a> {
        match self {
            Self::Integer(get) => Key::Integer(get(row)),
            Self::Text(get) => Key::Text(get(row)),
            Self::Timestamp(get) => Key::Timestamp(get(row).naive_utc()),
        }
    }

    fn bound<'a>(&self, value: &'a CursorValue) -> Result<Key<'a>, StorageError> {
        match (self, value) {
            (Self::Integer(_), CursorValue::Integer(value)) => Ok(Key::Integer(*value)),
            (Self::Text(_), CursorValue::String(value)) => Ok(Key::Text(value)),
            (Self::Timestamp(_), CursorValue::DateTime(value)) => Ok(Key::Timestamp(*value)),
            _ => Err(StorageError::invalid_input(
                "Cursor value does not match catalog sort field",
            )),
        }
    }
}

trait CatalogRecord: Sized {
    fn column(field: &FilterField) -> Option<Column<Self>>;
}

impl CatalogRecord for StorageCollection {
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

impl CatalogRecord for StorageClass {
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

impl CatalogRecord for StorageObject {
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

fn compare(sorts: &[SortParam], comparisons: impl Iterator<Item = Ordering>) -> Ordering {
    for (sort, order) in sorts.iter().zip(comparisons) {
        if order != Ordering::Equal {
            return if sort.descending {
                order.reverse()
            } else {
                order
            };
        }
    }
    Ordering::Equal
}

fn catalog_page<'a, T: CatalogRecord + 'a, U>(
    rows: impl Iterator<Item = &'a T>,
    options: &QueryOptions,
    project: impl Fn(&T) -> Result<U, StorageError>,
) -> Result<StoragePage<U>, StorageError> {
    let mut sorts = options.sort().clone();
    if !sorts.iter().any(|sort| sort.field == FilterField::Id) {
        sorts
            .append_tie_breaker(SortParam::new(FilterField::Id, false))
            .map_err(|error| StorageError::invalid_input(error.to_string()))?;
    }
    let columns = sorts
        .iter()
        .map(|sort| {
            T::column(&sort.field).ok_or_else(|| {
                StorageError::invalid_input(format!(
                    "Field '{}' is not orderable for this catalog",
                    sort.field
                ))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut rows = rows.collect::<Vec<_>>();
    let total = options.include_total().then_some(rows.len() as i64);
    if let Some(cursor) = options
        .cursor_values(&sorts)
        .map_err(|error| StorageError::invalid_input(error.to_string()))?
    {
        let bounds = columns
            .iter()
            .zip(cursor.iter())
            .map(|(column, value)| column.bound(value))
            .collect::<Result<Vec<_>, _>>()?;
        rows.retain(|row| {
            compare(
                &sorts,
                columns
                    .iter()
                    .zip(&bounds)
                    .map(|(column, bound)| column.key(row).cmp(bound)),
            )
            .is_gt()
        });
    }
    rows.sort_unstable_by(|left, right| {
        compare(
            &sorts,
            columns
                .iter()
                .map(|column| column.key(left).cmp(&column.key(right))),
        )
    });
    if let Some(limit) = options.limit() {
        rows.truncate(limit);
    }
    let page = rows.into_iter().map(project).collect::<Result<_, _>>()?;
    StoragePage::try_new(page, total).map_err(invalid_contract_value)
}

#[async_trait]
impl CatalogStorage for MemoryStorage {
    async fn list_collections(
        &self,
        query: StorageCatalogListQuery,
    ) -> Result<StoragePage<StorageCollection>, StorageError> {
        let (options, visibility) = query.into_parts();
        let filters = ResourceFilters::new(&options)?;
        let required = required_permissions(options.filters(), &[Permission::ReadCollection])?;
        let state = self.state.read().await;
        let visible = VisibleResources::new(&state, &visibility, &required);
        let rows = state.collections.values().filter(|row| {
            visible.collection(row.id())
                && filters.matches(row.id().id(), row.name(), row.description())
        });
        catalog_page(rows, &options, |row| Ok(row.clone()))
    }

    async fn list_classes(
        &self,
        query: StorageCatalogListQuery,
    ) -> Result<StoragePage<StorageClassWithCollection>, StorageError> {
        let (options, visibility) = query.into_parts();
        let filters = ResourceFilters::new(&options)?;
        let required = required_permissions(
            options.filters(),
            &[Permission::ReadCollection, Permission::ReadClass],
        )?;
        let state = self.state.read().await;
        let visible = VisibleResources::new(&state, &visibility, &required);
        let rows = state.classes.values().filter(|row| {
            visible.class(row) && filters.matches(row.id().id(), row.name(), row.description())
        });
        catalog_page(rows, &options, |row| class_with_collection(&state, row))
    }

    async fn list_objects(
        &self,
        query: StorageCatalogListQuery,
    ) -> Result<StoragePage<StorageObject>, StorageError> {
        let (options, visibility) = query.into_parts();
        let filters = ObjectFilters::new(options.filters())?;
        let required = required_permissions(
            options.filters(),
            &[Permission::ReadCollection, Permission::ReadObject],
        )?;
        let state = self.state.read().await;
        let visible = VisibleResources::new(&state, &visibility, &required);
        let rows = state
            .objects
            .values()
            .filter(|row| visible.object(row) && filters.matches(row));
        catalog_page(rows, &options, |row| Ok(row.clone()))
    }
}
