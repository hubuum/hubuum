//! Compile typed predicates once for direct fields and JSON documents.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::str::FromStr;

use crate::paging::{PageRecord, Predicate};
use crate::regex_compiler::{MemoryRegex, MemoryRegexCompiler};
use bigdecimal::{BigDecimal, Zero};
use chrono::{DateTime, NaiveDateTime};
use hubuum_query::{
    DataType, FilterField, JsonFieldPath, Operator, ParsedQueryParam, QueryFilters,
    QueryScalarType, infer_query_scalar_type, parse_boolean_value, parse_datetime_list,
    parse_integer_list,
};
use hubuum_regex::Compiler;
use hubuum_storage_core::{StorageError, StorageObject};
use ipnet::IpNet;
use regex::Regex;
use serde_json::Value;

pub(super) struct ObjectFilters(Vec<Predicate<'static, StorageObject>>);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FilterKind {
    Integer,
    Revision,
    Text,
    Date,
    Boolean,
    Json,
}

pub(super) struct ValueFilter {
    path: Option<JsonFieldPath>,
    operator: Operator,
    negated: bool,
    operand: Operand,
}

enum Operand {
    Text(String),
    Pattern(Regex),
    Regex(MemoryRegex),
    Numbers(Vec<NumericValue>),
    Dates(Vec<NaiveDateTime>),
    Boolean(bool),
    Items(Vec<String>),
    Network(IpNet),
    Null,
}

// PostgreSQL orders NaN above infinity, and both above every finite number.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum NumericValue {
    NegativeInfinity,
    Finite(BigDecimal),
    Infinity,
    NaN,
}

impl NumericValue {
    fn integer(value: impl Into<BigDecimal>) -> Self {
        Self::Finite(value.into())
    }

    fn parse(value: &str) -> Option<Self> {
        let value = value.trim();
        match value.to_ascii_lowercase().as_str() {
            "nan" => return Some(Self::NaN),
            "inf" | "+inf" | "infinity" | "+infinity" => return Some(Self::Infinity),
            "-inf" | "-infinity" => return Some(Self::NegativeInfinity),
            _ => {}
        }
        if let Some((_, exponent)) = value.split_once(['e', 'E']) {
            // PostgreSQL bounds the input exponent even for a zero coefficient.
            if exponent.parse::<i64>().ok()?.unsigned_abs() > (i32::MAX / 2) as u64 {
                return None;
            }
        }
        let value = BigDecimal::from_str(value).ok()?;
        let scale = value.fractional_digit_count();
        // Check PostgreSQL's unconstrained numeric limits without expanding an
        // exponent into an arbitrarily large string or rounding excess scale.
        let integer_digits = i128::from(value.decimal_digit_count()) - i128::from(scale);
        if scale > 16_383 || (!value.is_zero() && integer_digits > 131_072) {
            return None;
        }
        Some(Self::Finite(value))
    }
}

impl ObjectFilters {
    pub(super) fn new(filters: &QueryFilters) -> Result<Self, StorageError> {
        filters
            .iter()
            .filter(|filter| {
                filter.field().computed_query().is_none()
                    && filter.field().related_query().is_none()
                    && *filter.field() != FilterField::Permissions
            })
            .map(StorageObject::predicate)
            .collect::<Result<_, _>>()
            .map(Self)
    }

    pub(super) fn matches(&self, object: &StorageObject) -> bool {
        self.0.iter().all(|filter| filter(object))
    }
}

impl ValueFilter {
    pub(super) fn new(filter: &ParsedQueryParam, kind: FilterKind) -> Result<Self, StorageError> {
        let (mut operator, mut negated) = filter.operator().op_and_neg();
        let data_type = match kind {
            FilterKind::Integer | FilterKind::Revision | FilterKind::Date => {
                Some(DataType::NumericOrDate)
            }
            FilterKind::Text => Some(DataType::String),
            FilterKind::Boolean => Some(DataType::Boolean),
            FilterKind::Json => None,
        };
        if data_type.is_some_and(|ty| !filter.operator().is_applicable_to(ty)) {
            return Err(StorageError::invalid_input(format!(
                "Invalid operator for '{}'",
                filter.field()
            )));
        }
        if kind == FilterKind::Text && filter.value().is_empty() && operator != Operator::Regex {
            return Err(StorageError::invalid_input("Text filter requires a value"));
        }
        if operator == Operator::IsNull && kind != FilterKind::Json {
            negated ^= !parse_boolean_value(filter.value()).map_err(invalid)?;
        }
        let (path, value) = if kind == FilterKind::Json {
            let (path, value) = if operator == Operator::IsNull {
                (filter.value(), "")
            } else {
                filter.value().split_once('=').ok_or_else(|| {
                    StorageError::invalid_input("Expected exactly two parts of key=value")
                })?
            };
            (Some(JsonFieldPath::new(path).map_err(invalid)?), value)
        } else {
            (None, filter.value())
        };
        // PostgreSQL's JSON LIKE filter adds substring wildcards; ordinary
        // string fields apply the caller's LIKE pattern as written.
        if path.is_some() && operator == Operator::Like {
            operator = Operator::Contains;
        }
        let scalar = match kind {
            FilterKind::Json => infer_query_scalar_type(value, operator.clone()),
            FilterKind::Integer | FilterKind::Revision => Some(QueryScalarType::Numeric),
            FilterKind::Date => Some(QueryScalarType::Date),
            FilterKind::Text => Some(QueryScalarType::String),
            FilterKind::Boolean => Some(QueryScalarType::Boolean),
        };
        let operand = match operator {
            Operator::IsNull => Operand::Null,
            Operator::HasKey => Operand::Text(value.to_string()),
            Operator::ArrayLength => Operand::Numbers(vec![NumericValue::integer(
                value.parse::<i32>().map_err(invalid)?,
            )]),
            Operator::In | Operator::All
                if !matches!(
                    scalar,
                    Some(QueryScalarType::Numeric | QueryScalarType::Date)
                ) || operator == Operator::All =>
            {
                Operand::Items(value.split(',').map(str::to_string).collect())
            }
            _ if operator.is_ip_operator() => Operand::Network(
                parse_network(value)
                    .ok_or_else(|| StorageError::invalid_input("Invalid IP/CIDR"))?,
            ),
            _ => match scalar {
                Some(QueryScalarType::Numeric) => {
                    let numbers = if kind == FilterKind::Revision {
                        hubuum_query::parse_positive_bigint_list_with_limit(
                            value,
                            hubuum_query::MAX_INTEGER_FILTER_VALUES,
                        )
                        .map_err(invalid)?
                        .into_iter()
                        .map(NumericValue::integer)
                        .collect()
                    } else {
                        parse_integer_list(value)
                            .map_err(invalid)?
                            .into_iter()
                            .map(NumericValue::integer)
                            .collect()
                    };
                    Operand::Numbers(numbers)
                }
                Some(QueryScalarType::Date) => {
                    Operand::Dates(parse_datetime_list(value).map_err(invalid)?)
                }
                Some(QueryScalarType::Boolean) => {
                    Operand::Boolean(parse_boolean_value(value).map_err(invalid)?)
                }
                Some(QueryScalarType::String | QueryScalarType::None) => match operator {
                    Operator::Equals => Operand::Text(value.to_string()),
                    Operator::Regex => Operand::Regex(
                        MemoryRegexCompiler
                            .compile(filter.regex_pattern().expect("validated regex operand"))
                            .map_err(|error| StorageError::internal(error.to_string()))?,
                    ),
                    Operator::IEquals
                    | Operator::Contains
                    | Operator::IContains
                    | Operator::StartsWith
                    | Operator::IStartsWith
                    | Operator::EndsWith
                    | Operator::IEndsWith
                    | Operator::Like => Operand::Pattern(like_pattern(value, &operator)?),
                    _ => {
                        return Err(StorageError::invalid_input(
                            "Invalid operator for text filter",
                        ));
                    }
                },
                None => {
                    return Err(StorageError::invalid_input(
                        "Invalid JSON type/operator combination",
                    ));
                }
            },
        };
        if matches!(&operand, Operand::Numbers(values) if values.is_empty())
            || matches!(&operand, Operand::Dates(values) if values.is_empty())
        {
            return Err(StorageError::invalid_input("Filter requires a value"));
        }
        if kind == FilterKind::Integer
            && matches!(operator, Operator::Equals | Operator::In)
            && matches!(&operand, Operand::Numbers(values) if values.len() > 50)
        {
            return Err(StorageError::invalid_input(
                "Integer equality filter is limited to 50 values",
            ));
        }
        if path.is_none()
            && kind != FilterKind::Revision
            && operator == Operator::Equals
            && matches!(operand, Operand::Numbers(_) | Operand::Dates(_))
        {
            operator = Operator::In;
        }
        if matches!(
            operand,
            Operand::Numbers(_) | Operand::Dates(_) | Operand::Boolean(_)
        ) && operator != Operator::ArrayLength
            && operator != Operator::In
        {
            if !matches!(
                operator,
                Operator::Equals
                    | Operator::Gt
                    | Operator::Gte
                    | Operator::Lt
                    | Operator::Lte
                    | Operator::Between
            ) {
                return Err(StorageError::invalid_input(
                    "Invalid operator for typed filter",
                ));
            }
            let length = match &operand {
                Operand::Numbers(values) => values.len(),
                Operand::Dates(values) => values.len(),
                _ => 1,
            };
            if (operator == Operator::Between && length != 2)
                || ((path.is_some() || kind == FilterKind::Revision)
                    && operator != Operator::Between
                    && length != 1)
            {
                return Err(StorageError::invalid_input(
                    "Invalid number of typed filter operands",
                ));
            }
        }
        Ok(Self {
            path,
            operator,
            negated,
            operand,
        })
    }

    // SQL NULL does not satisfy a negated comparison. Only an explicit
    // positive null predicate can match a missing scalar audit field.
    pub(super) fn missing(&self) -> bool {
        matches!(self.operand, Operand::Null) && !self.negated
    }

    pub(super) fn integer(&self, actual: i64) -> bool {
        matches!(&self.operand, Operand::Numbers(expected)
            if compare(&NumericValue::integer(actual), expected, &self.operator))
            != self.negated
    }

    pub(super) fn date(&self, actual: NaiveDateTime) -> bool {
        matches!(&self.operand, Operand::Dates(expected)
            if compare(&actual, expected, &self.operator))
            != self.negated
    }

    pub(super) fn boolean(&self, actual: bool) -> bool {
        matches!(self.operand, Operand::Boolean(expected) if actual == expected) != self.negated
    }

    pub(super) fn text(&self, actual: &str) -> bool {
        let matched = match &self.operand {
            Operand::Text(expected) => actual == expected,
            Operand::Pattern(pattern) => pattern.is_match(actual),
            Operand::Regex(pattern) => pattern.is_match(actual),
            Operand::Items(values) => values.iter().any(|value| value == actual),
            Operand::Null => false,
            _ => unreachable!("compiled text predicate"),
        };
        matched != self.negated
    }

    pub(super) fn document(&self, document: Option<&Value>) -> bool {
        let path = self.path.as_ref().expect("compiled JSON predicate");
        let value = document.and_then(|document| {
            path.segments()
                .try_fold(document, |value, segment| match value {
                    Value::Array(values) => segment
                        .parse::<usize>()
                        .ok()
                        .and_then(|index| values.get(index)),
                    _ => value.get(segment),
                })
        });
        // Typed predicates need only scalar text. Render a container only for
        // text predicates, avoiding copies and serialization for structural tests.
        let text = || value.and_then(scalar_text);
        let matched = match &self.operand {
            Operand::Null => Some(value.is_none_or(Value::is_null)),
            Operand::Text(expected) if self.operator == Operator::HasKey => value.map(|value| {
                value
                    .as_object()
                    .is_some_and(|object| object.contains_key(expected))
                    || value.as_array().is_some_and(|array| {
                        array.iter().any(|value| value.as_str() == Some(expected))
                    })
                    || value.as_str() == Some(expected)
            }),
            Operand::Text(expected) => value.and_then(json_text).map(|actual| actual == *expected),
            Operand::Pattern(pattern) => value
                .and_then(json_text)
                .map(|actual| pattern.is_match(&actual)),
            Operand::Regex(pattern) => value
                .and_then(json_text)
                .map(|actual| pattern.is_match(&actual)),
            Operand::Numbers(expected) if self.operator == Operator::ArrayLength => {
                let Some(array) = value.and_then(Value::as_array) else {
                    return false;
                };
                Some(expected[0] == NumericValue::integer(array.len() as u64))
            }
            Operand::Numbers(expected) => text()
                .as_deref()
                .and_then(NumericValue::parse)
                .map(|actual| compare(&actual, expected, &self.operator)),
            Operand::Dates(expected) => text()
                .as_deref()
                .and_then(parse_date)
                .map(|actual| compare(&actual, expected, &self.operator)),
            Operand::Boolean(expected) => value
                .and_then(parse_stored_boolean)
                .map(|actual| compare(&actual, &[*expected], &self.operator)),
            Operand::Network(expected) => {
                text()
                    .as_deref()
                    .and_then(parse_network)
                    .map(|actual| match self.operator {
                        Operator::InetEquals => actual == *expected,
                        Operator::WithinNetwork => network_contains(expected, &actual),
                        Operator::ContainsNetwork => network_contains(&actual, expected),
                        Operator::ContainsIp => {
                            actual.prefix_len() < expected.prefix_len()
                                && network_contains(&actual, expected)
                        }
                        Operator::OverlapsNetwork => {
                            network_contains(&actual, expected)
                                || network_contains(expected, &actual)
                        }
                        _ => false,
                    })
            }
            Operand::Items(expected) => {
                let items = value.and_then(Value::as_array).map(|array| {
                    array
                        .iter()
                        .filter_map(json_text)
                        .collect::<std::collections::BTreeSet<_>>()
                });
                if self.operator == Operator::All {
                    value.map(|_| {
                        items.is_some_and(|items| {
                            items.iter().filter(|item| expected.contains(item)).count()
                                == expected.len()
                        })
                    })
                } else {
                    let text = value.and_then(json_text);
                    if text.as_ref().is_some_and(|text| expected.contains(text))
                        || items
                            .is_some_and(|items| items.iter().any(|item| expected.contains(item)))
                    {
                        Some(true)
                    } else {
                        text.map(|_| false)
                    }
                }
            }
        };
        // SQL NULL and failed try_* conversions never match, including negation.
        matched.is_some_and(|matched| matched != self.negated)
    }
}

fn compare<T: Ord>(actual: &T, expected: &[T], operator: &Operator) -> bool {
    if *operator == Operator::In {
        return expected.contains(actual);
    }
    match operator {
        Operator::Equals => actual == &expected[0],
        Operator::Gt => expected.iter().max().is_some_and(|value| actual > value),
        Operator::Gte => expected.iter().max().is_some_and(|value| actual >= value),
        Operator::Lt => expected.iter().min().is_some_and(|value| actual < value),
        Operator::Lte => expected.iter().min().is_some_and(|value| actual <= value),
        Operator::Between => actual >= &expected[0] && actual <= &expected[1],
        _ => false,
    }
}

fn scalar_text(value: &Value) -> Option<Cow<'_, str>> {
    match value {
        Value::String(value) => Some(Cow::Borrowed(value)),
        Value::Number(_) | Value::Bool(_) => Some(Cow::Owned(value.to_string())),
        _ => None,
    }
}

fn json_text(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(value) => Some(value.clone()),
        _ => {
            let mut output = String::new();
            write_json_text(value, &mut output);
            Some(output)
        }
    }
}

// Match PostgreSQL JSONB's text projection locally; native adapters keep their
// own extraction expressions and indexes. This does not change stored JSON.
fn write_json_text(value: &Value, output: &mut String) {
    match value {
        Value::Array(values) => {
            output.push('[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    output.push_str(", ");
                }
                write_json_text(value, output);
            }
            output.push(']');
        }
        Value::Object(values) => {
            let mut entries = values.iter().collect::<Vec<_>>();
            entries.sort_unstable_by(|(left, _), (right, _)| {
                left.len().cmp(&right.len()).then_with(|| left.cmp(right))
            });
            output.push('{');
            for (index, (key, value)) in entries.into_iter().enumerate() {
                if index > 0 {
                    output.push_str(", ");
                }
                output.push_str(&serde_json::to_string(key).expect("JSON key serializes"));
                output.push_str(": ");
                write_json_text(value, output);
            }
            output.push('}');
        }
        Value::Number(value) => {
            let source = value.to_string();
            // Validate the exponent and output size before expanding notation.
            // Typed comparisons use scalar_text instead and never expand it.
            if let Some(NumericValue::Finite(value)) = NumericValue::parse(&source) {
                if value.is_zero() && value.fractional_digit_count() < 0 {
                    output.push('0');
                } else {
                    value
                        .write_plain_string(output)
                        .expect("String write succeeds");
                }
            } else {
                output.push_str(&source);
            }
        }
        _ => output.push_str(&value.to_string()),
    }
}

fn parse_date(value: &str) -> Option<NaiveDateTime> {
    let value = value.trim();
    parse_datetime_list(value)
        .ok()
        .and_then(|values| match values.as_slice() {
            [value] => Some(*value),
            _ => None,
        })
        .or_else(|| {
            ["%Y-%m-%d %H:%M:%S%.f %#z", "%Y-%m-%dT%H:%M:%S%.f %#z"]
                .iter()
                .find_map(|format| DateTime::parse_from_str(value, format).ok())
                .map(|value| value.naive_utc())
        })
        .or_else(|| NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f").ok())
}

fn parse_stored_boolean(value: &Value) -> Option<bool> {
    let value = match value {
        Value::Bool(value) => return Some(*value),
        Value::String(value) => value,
        Value::Number(value) => {
            let NumericValue::Finite(value) = NumericValue::parse(&value.to_string())? else {
                return None;
            };
            // JSONB prints exponent notation as a plain decimal. Boolean casts
            // accept only the resulting "0" or "1", without a fractional part.
            return match value.fractional_digit_count() <= 0 {
                true if value.is_zero() => Some(false),
                true if value == 1 => Some(true),
                _ => None,
            };
        }
        _ => return None,
    };
    let value = value.trim().to_ascii_lowercase();
    if value == "1" {
        return Some(true);
    }
    if value == "0" {
        return Some(false);
    }
    if value.is_empty() {
        return None;
    }
    let yes = ["true", "yes", "on"]
        .iter()
        .any(|word| word.starts_with(&value));
    let no = ["false", "no", "off"]
        .iter()
        .any(|word| word.starts_with(&value));
    match (yes, no) {
        (true, false) => Some(true),
        (false, true) => Some(false),
        _ => None,
    }
}

fn parse_network(value: &str) -> Option<IpNet> {
    value
        .parse()
        .ok()
        .or_else(|| value.parse::<std::net::IpAddr>().ok().map(IpNet::from))
}

fn network_contains(outer: &IpNet, inner: &IpNet) -> bool {
    outer.prefix_len().cmp(&inner.prefix_len()) != Ordering::Greater
        && outer.contains(&inner.network())
}

fn like_pattern(value: &str, operator: &Operator) -> Result<Regex, StorageError> {
    let insensitive = matches!(
        operator,
        Operator::IEquals | Operator::IContains | Operator::IStartsWith | Operator::IEndsWith
    );
    let mut pattern = String::from(if insensitive { "(?is)\\A" } else { "(?s)\\A" });
    if matches!(
        operator,
        Operator::Contains | Operator::IContains | Operator::EndsWith | Operator::IEndsWith
    ) {
        pattern.push_str(".*");
    }
    let mut chars = value.chars();
    while let Some(character) = chars.next() {
        match character {
            '%' => pattern.push_str(".*"),
            '_' => pattern.push('.'),
            '\\' => {
                let escaped = chars.next().ok_or_else(|| {
                    StorageError::invalid_input("LIKE pattern ends with an escape")
                })?;
                pattern.push_str(&regex::escape(&escaped.to_string()));
            }
            _ => pattern.push_str(&regex::escape(&character.to_string())),
        }
    }
    if matches!(
        operator,
        Operator::Contains | Operator::IContains | Operator::StartsWith | Operator::IStartsWith
    ) {
        pattern.push_str(".*");
    }
    pattern.push_str("\\z");
    Regex::new(&pattern).map_err(invalid)
}

fn invalid(error: impl std::fmt::Display) -> StorageError {
    StorageError::invalid_input(error.to_string())
}
