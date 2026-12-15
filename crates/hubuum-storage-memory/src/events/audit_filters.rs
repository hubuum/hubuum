//! Match the visible audit projection before counting or seeking a page.
use hubuum_query::{
    FilterField, ParsedQueryParam, QueryOptions, StructuredQueryExpression, StructuredQueryField,
};
use hubuum_storage_core::{StorageAuditEvent, StorageError};

use crate::object_filters::{FilterKind, ValueFilter};

pub(super) struct AuditFilters(Vec<Predicate>);

enum Predicate {
    All(Vec<Self>),
    Any(Vec<Self>),
    Not(Box<Self>),
    Field(Field, Box<ValueFilter>),
}

enum Field {
    BeforeRevision,
    AfterRevision,
    Structured(StructuredQueryField),
}

impl AuditFilters {
    pub(super) fn for_query(options: &QueryOptions) -> Result<Self, StorageError> {
        let mut filters = Vec::new();
        for parameter in options.filters() {
            let field = match parameter.field() {
                FilterField::BeforeRevision => Field::BeforeRevision,
                FilterField::AfterRevision => Field::AfterRevision,
                other => {
                    return Err(StorageError::invalid_input(format!(
                        "Field '{other}' is not searchable for events"
                    )));
                }
            };
            filters.push(Predicate::field(
                field,
                FilterField::Revision,
                FilterKind::Revision,
                parameter,
            )?);
        }
        if let Some(expression) = options.structured_filter() {
            filters.push(Predicate::structured(expression)?);
        }
        Ok(Self(filters))
    }

    pub(super) fn matches(&self, row: &StorageAuditEvent) -> bool {
        self.0.iter().all(|predicate| predicate.matches(row))
    }
}

impl Predicate {
    fn field(
        field: Field,
        filter: FilterField,
        kind: FilterKind,
        parameter: &ParsedQueryParam,
    ) -> Result<Self, StorageError> {
        let operand = parameter
            .clone()
            .with_field(filter)
            .map_err(|error| StorageError::invalid_input(error.to_string()))?;
        Ok(Self::Field(
            field,
            Box::new(ValueFilter::new(&operand, kind)?),
        ))
    }

    fn structured(expression: &StructuredQueryExpression) -> Result<Self, StorageError> {
        use StructuredQueryExpression as Expr;
        use StructuredQueryField as Key;
        match expression {
            Expr::And(children) => children
                .iter()
                .map(Self::structured)
                .collect::<Result<_, _>>()
                .map(Self::All),
            Expr::Or(children) => children
                .iter()
                .map(Self::structured)
                .collect::<Result<_, _>>()
                .map(Self::Any),
            Expr::Not(child) => Ok(Self::Not(Box::new(Self::structured(child)?))),
            Expr::Field { field, parameter } => {
                let (filter, kind) = match field {
                    // Event sequences use the same positive i64 comparisons as revisions.
                    Key::Id => (FilterField::Revision, FilterKind::Revision),
                    Key::EntityId | Key::ActorUserId | Key::InitiatorUserId | Key::CollectionId => {
                        (FilterField::Id, FilterKind::Integer)
                    }
                    Key::OccurredAt => (FilterField::CreatedAt, FilterKind::Date),
                    Key::EntityName
                    | Key::Summary
                    | Key::Action
                    | Key::ActorKind
                    | Key::EntityType => (FilterField::Name, FilterKind::Text),
                    Key::Metadata => (FilterField::JsonData, FilterKind::Json),
                    _ => {
                        return Err(StorageError::invalid_input(
                            "Unsupported structured audit field",
                        ));
                    }
                };
                Self::field(Field::Structured(*field), filter, kind, parameter)
            }
            Expr::Related(_) => Err(StorageError::invalid_input(
                "Related predicates are only valid for object searches",
            )),
        }
    }

    fn matches(&self, row: &StorageAuditEvent) -> bool {
        match self {
            Self::All(filters) => filters.iter().all(|filter| filter.matches(row)),
            Self::Any(filters) => filters.iter().any(|filter| filter.matches(row)),
            Self::Not(child) => !child.matches(row),
            Self::Field(field, condition) => field.matches(row, condition),
        }
    }
}

impl Field {
    fn matches(&self, row: &StorageAuditEvent, condition: &ValueFilter) -> bool {
        use StructuredQueryField as Key;
        let (event, before, after) = row.as_parts();
        let integer = |value: Option<i64>| {
            value.map_or_else(|| condition.missing(), |n| condition.integer(n))
        };
        match self {
            Self::BeforeRevision => integer(before.map(|r| r.get())),
            Self::AfterRevision => integer(after.map(|r| r.get())),
            Self::Structured(key) => match key {
                Key::Id => condition.integer(event.id().get()),
                Key::EntityId => integer(event.entity_id().map(|id| id.get().into())),
                Key::CollectionId => integer(event.collection_id().map(|id| id.id().into())),
                Key::ActorUserId => integer(event.actor_user_id().map(|id| id.id().into())),
                Key::InitiatorUserId => integer(
                    event
                        .provenance()
                        .initiator
                        .as_ref()
                        .map(|principal| principal.principal_id.id().into()),
                ),
                Key::OccurredAt => condition.date(event.occurred_at().naive_utc()),
                Key::EntityName => event
                    .entity_name()
                    .map_or_else(|| condition.missing(), |name| condition.text(name)),
                Key::EntityType => condition.text(event.entity_type().as_str()),
                Key::Action => condition.text(event.action().as_str()),
                Key::ActorKind => condition.text(event.actor_kind().as_str()),
                Key::Summary => condition.text(event.summary()),
                Key::Metadata => condition.document(Some(event.metadata())),
                _ => unreachable!("structured audit fields are validated at construction"),
            },
        }
    }
}
