//! Select and seek on borrowed records. Project only the requested page so
//! discarded objects never require a clone of their JSON documents.

use std::cmp::Ordering;

use chrono::{DateTime, Utc};
use hubuum_query::{
    CursorValue, FilterField, Operator, ParsedQueryParam, QueryOptions, SortParam,
    StructuredQueryExpression, StructuredQueryField, parse_integer_list,
};
use hubuum_storage_core::{StorageError, StoragePage};

use crate::object_filters::{FilterKind, ValueFilter};
use crate::support::invalid_contract_value;

pub(super) enum Column<T> {
    Integer(fn(&T) -> i64),
    Text(fn(&T) -> &str),
    Path(fn(&T) -> &[i32]),
    Timestamp(fn(&T) -> DateTime<Utc>),
}

#[derive(PartialOrd, Ord, PartialEq, Eq)]
enum Key<'a> {
    Integer(i64),
    Text(&'a str),
    Path(&'a [i32]),
    Timestamp(chrono::NaiveDateTime),
}

impl<T> Column<T> {
    fn key<'a>(&self, row: &'a T) -> Key<'a> {
        match self {
            Self::Integer(get) => Key::Integer(get(row)),
            Self::Text(get) => Key::Text(get(row)),
            Self::Path(get) => Key::Path(get(row)),
            Self::Timestamp(get) => Key::Timestamp(get(row).naive_utc()),
        }
    }

    fn bound<'a>(&self, value: &'a CursorValue) -> Result<Key<'a>, StorageError> {
        match (self, value) {
            (Self::Integer(_), CursorValue::Integer(value)) => Ok(Key::Integer(*value)),
            (Self::Text(_), CursorValue::String(value)) => Ok(Key::Text(value)),
            (Self::Path(_), CursorValue::IntegerArray(value)) => Ok(Key::Path(value)),
            (Self::Timestamp(_), CursorValue::DateTime(value)) => Ok(Key::Timestamp(*value)),
            _ => Err(StorageError::invalid_input(
                "Cursor value does not match sort field",
            )),
        }
    }
}

pub(super) trait PageRecord: Sized {
    const TIE_BREAKERS: &'static [FilterField] = &[FilterField::Id];

    fn predicate<'a>(filter: &ParsedQueryParam) -> Result<Predicate<'a, Self>, StorageError>
    where
        Self: 'a,
    {
        column_predicate(filter)
    }

    fn column(field: &FilterField) -> Option<Column<Self>>;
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

pub(super) fn page_records<'a, T: PageRecord + 'a, U>(
    rows: impl Iterator<Item = &'a T>,
    options: &QueryOptions,
    project: impl Fn(&T) -> Result<U, StorageError>,
) -> Result<StoragePage<U>, StorageError> {
    let filters = predicates::<T>(options)?;
    let mut sorts = options.sort().to_vec();
    for field in T::TIE_BREAKERS {
        if !sorts.iter().any(|sort| sort.field == *field) {
            sorts.push(SortParam::new(field.clone(), false));
        }
    }
    let columns = sorts
        .iter()
        .map(|sort| {
            T::column(&sort.field).ok_or_else(|| {
                StorageError::invalid_input(format!(
                    "Field '{}' is not orderable for this query",
                    sort.field
                ))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut rows = rows
        .filter(|row| filters.iter().all(|predicate| predicate(row)))
        .collect::<Vec<_>>();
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

pub(super) type Predicate<'a, T> = Box<dyn Fn(&T) -> bool + Send + Sync + 'a>;

pub(super) fn column_predicate<'a, T: PageRecord + 'a>(
    filter: &ParsedQueryParam,
) -> Result<Predicate<'a, T>, StorageError> {
    let column = T::column(filter.field()).ok_or_else(|| {
        StorageError::invalid_input(format!(
            "Field '{}' is not searchable for this query",
            filter.field()
        ))
    })?;
    Ok(match column {
        Column::Integer(get) => {
            let kind = if *filter.field() == FilterField::Revision {
                FilterKind::Revision
            } else {
                FilterKind::Integer
            };
            let predicate = ValueFilter::new(filter, kind)?;
            Box::new(move |row| predicate.integer(get(row)))
        }
        Column::Timestamp(get) => {
            let predicate = ValueFilter::new(filter, FilterKind::Date)?;
            Box::new(move |row| predicate.date(get(row).naive_utc()))
        }
        Column::Text(get) => {
            let predicate = ValueFilter::new(filter, FilterKind::Text)?;
            Box::new(move |row| predicate.text(get(row)))
        }
        Column::Path(get) => {
            let (op, negated) = filter.operator().op_and_neg();
            let values = parse_integer_list(filter.value())
                .map_err(|e| StorageError::invalid_input(e.to_string()))?;
            match op {
                Operator::Equals => Box::new(move |row| (get(row) == values) != negated),
                Operator::Contains => {
                    Box::new(move |row| values.iter().all(|id| get(row).contains(id)) != negated)
                }
                _ => return Err(StorageError::invalid_input("Unsupported path operator")),
            }
        }
    })
}

fn predicates<'a, T: PageRecord + 'a>(
    options: &QueryOptions,
) -> Result<Vec<Predicate<'a, T>>, StorageError> {
    let mut filters = options
        .filters()
        .iter()
        .filter(|param| !param.is_permission())
        .map(T::predicate)
        .collect::<Result<Vec<_>, _>>()?;
    if let Some(expression) = options.structured_filter() {
        filters.push(structured(expression)?);
    }
    Ok(filters)
}

fn structured<'a, T: PageRecord + 'a>(
    expression: &StructuredQueryExpression,
) -> Result<Predicate<'a, T>, StorageError> {
    use StructuredQueryExpression as Expr;
    use StructuredQueryField as Field;
    match expression {
        Expr::And(args) | Expr::Or(args) => {
            let all = matches!(expression, Expr::And(_));
            let children = args
                .iter()
                .map(structured::<T>)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Box::new(move |row| {
                if all {
                    children.iter().all(|test| test(row))
                } else {
                    children.iter().any(|test| test(row))
                }
            }))
        }
        Expr::Not(arg) => {
            let child = structured::<T>(arg)?;
            Ok(Box::new(move |row| !child(row)))
        }
        Expr::Field { field, parameter } => {
            let field = match field {
                Field::Id => FilterField::Id,
                Field::Name => FilterField::Name,
                Field::Description => FilterField::Description,
                Field::CollectionId => FilterField::CollectionId,
                Field::CreatedAt => FilterField::CreatedAt,
                Field::UpdatedAt => FilterField::UpdatedAt,
                Field::Revision => FilterField::Revision,
                Field::JsonData => FilterField::JsonData,
                Field::JsonSchema => FilterField::JsonSchema,
                Field::ValidateSchema => FilterField::ValidateSchema,
                _ => {
                    return Err(StorageError::invalid_input(
                        "Unsupported structured query field",
                    ));
                }
            };
            T::predicate(
                &parameter
                    .clone()
                    .with_field(field)
                    .map_err(|e| StorageError::invalid_input(e.to_string()))?,
            )
        }
        Expr::Related(_) => Err(StorageError::invalid_input("Unsupported related predicate")),
    }
}
