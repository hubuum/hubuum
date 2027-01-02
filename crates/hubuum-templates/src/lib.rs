//! Bounded MiniJinja helpers shared by Hubuum templating surfaces.
//!
//! This crate owns the reusable template execution boundary: fuel and recursion
//! limits, simple validation/rendering helpers, and the curated filters/functions
//! that should behave consistently across exports, remote targets, webhook
//! sinks, and future template consumers.
//!
//! It intentionally does not own Hubuum-specific concerns such as export
//! database models, collection template loading, permission checks, export output
//! persistence, API error types, or global app configuration. Callers pass
//! `TemplateLimits` explicitly, usually through `prepare_template`, and may
//! provide an optional missing-value recorder callback when they need
//! app-specific warning collection.

mod isolation;
#[cfg(unix)]
pub use isolation::configure_template_process_isolation;
mod spool;
#[cfg(windows)]
mod windows_environment;
mod worker;
use hubuum_budget::{ByteLimit, LimitedWriter};
pub use isolation::{
    MAX_WORKER_EXECUTION_TIME, MAX_WORKER_HEAP_BYTES, MissingDataPolicy, RenderedTemplate,
    TemplateBatch, TemplateExecution, WorkerEvent, set_worker_event_handler,
    shutdown_template_workers, template_workers_idle,
};
use serde::{Deserialize, Serialize};
pub use spool::{MAX_SPOOL_ROW_BYTES, RenderedSpool, TemplateRows};
use std::fmt;
use std::io::{self, Write};
#[cfg(windows)]
pub use windows_environment::windows_worker_environment;
pub use worker::serve_template_worker;

use minijinja::value::Value;
use minijinja::{Environment, Error as MiniJinjaError, ErrorKind as MiniJinjaErrorKind, State};

pub type MissingValueRecorder = fn(MissingValue);

pub fn prepare_template(source: &str) -> PreparedTemplate<'_> {
    PreparedTemplate::new(source)
}

/// Auto-escaping policy used while validating a composed template set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TemplateAutoEscape {
    None,
    Html,
    Csv,
}

/// Validate one named template together with every source it may include.
///
/// The loader deliberately rejects path-like names. Hubuum fragments are
/// collection-local names, not filesystem paths or namespace lookups.
pub async fn validate_template_composition(
    template_name: &str,
    template_source: &str,
    sources: &[(String, String)],
    context: &serde_json::Value,
    auto_escape: TemplateAutoEscape,
    limits: TemplateLimits,
) -> Result<(), TemplateError> {
    TemplateExecution::new(template_name, template_source, limits)
        .sources(sources)
        .auto_escape(auto_escape)
        .missing_data(MissingDataPolicy::Omit)
        .render(context)
        .await
        .map(|_| ())
}

/// Converts JSON into a MiniJinja value without exposing serde_json's internal
/// arbitrary-precision number representation as a template map.
pub fn json_value_to_template_value(value: &serde_json::Value) -> Value {
    match value {
        serde_json::Value::Null => Value::from(()),
        serde_json::Value::Bool(value) => Value::from(*value),
        serde_json::Value::Number(value) => json_number_to_template_value(value),
        serde_json::Value::String(value) => Value::from(value.clone()),
        serde_json::Value::Array(values) => {
            values.iter().map(json_value_to_template_value).collect()
        }
        serde_json::Value::Object(values) => Value::from_pairs(
            values
                .iter()
                .map(|(key, value)| (key.clone(), json_value_to_template_value(value))),
        ),
    }
}

fn json_number_to_template_value(value: &serde_json::Number) -> Value {
    if let Some(value) = value.as_i64() {
        return Value::from(value);
    }
    if let Some(value) = value.as_u64() {
        return Value::from(value);
    }

    let raw = value.to_string();
    if !raw.contains(['.', 'e', 'E']) {
        if let Ok(value) = raw.parse::<i128>() {
            return Value::from(value);
        }
        if let Ok(value) = raw.parse::<u128>() {
            return Value::from(value);
        }
    }

    value
        .as_f64()
        .map(Value::from)
        .unwrap_or_else(|| Value::from(raw))
}

/// Size-bounded `Write` sink for render paths that must stop at a byte budget.
///
/// The writer stores bytes until the configured cap is reached. A write that
/// would exceed the cap returns an `io::Error` and marks the writer as exceeded,
/// allowing callers to map that condition into their own error type.
pub struct SizeLimitedWriter {
    writer: LimitedWriter<Vec<u8>>,
}

impl SizeLimitedWriter {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            // Template renderers emit many small fragments. Avoid repeated early
            // reallocations without reserving the entire output budget.
            writer: LimitedWriter::new(
                Vec::with_capacity(max_bytes.min(1024)),
                ByteLimit::new(max_bytes),
            ),
        }
    }

    pub fn exceeded(&self) -> bool {
        self.writer.budget().exceeded()
    }

    pub fn into_string(self) -> Result<String, std::string::FromUtf8Error> {
        String::from_utf8(self.writer.into_inner())
    }
}

impl Write for SizeLimitedWriter {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.writer
            .write(buf)
            .map_err(|_| io::Error::other("template output limit exceeded"))
    }

    #[inline]
    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        // Writes either append the entire slice or fail at the byte limit.
        self.write(buf).map(|_| ())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissingValue {
    template_name: String,
    path: Option<String>,
}

impl MissingValue {
    pub fn new(template_name: impl Into<String>, path: Option<String>) -> Self {
        Self {
            template_name: template_name.into(),
            path,
        }
    }

    pub fn template_name(&self) -> &str {
        &self.template_name
    }

    pub fn path(&self) -> Option<&str> {
        self.path.as_deref()
    }

    pub fn into_path(self) -> Option<String> {
        self.path
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct TemplateLimits {
    recursion_limit: usize,
    fuel: u64,
    max_output_bytes: usize,
}

impl TemplateLimits {
    pub fn new(recursion_limit: usize, fuel: u64) -> Self {
        Self {
            recursion_limit,
            fuel,
            max_output_bytes: 1024 * 1024,
        }
    }

    pub fn with_max_output_bytes(mut self, value: usize) -> Self {
        self.max_output_bytes = value;
        self
    }
    pub fn max_output_bytes(self) -> usize {
        self.max_output_bytes
    }

    pub fn recursion_limit(self) -> usize {
        self.recursion_limit
    }

    pub fn fuel(self) -> u64 {
        self.fuel
    }
}

#[derive(Debug)]
pub struct TemplateError {
    message: String,
    source: Option<MiniJinjaError>,
    template_index: Option<usize>,
}

impl TemplateError {
    /// The failing entry's insertion index, when the worker identified one.
    /// Admission, transport and process failures affect the batch as a whole.
    pub fn template_index(&self) -> Option<usize> {
        self.template_index
    }

    fn at_template(mut self, index: usize) -> Self {
        self.template_index = Some(index);
        self
    }

    fn boundary(message: &str) -> Self {
        Self {
            message: message.to_string(),
            source: None,
            template_index: None,
        }
    }

    fn missing_limit(name: &str) -> Self {
        Self {
            message: format!("template {name} limit is not configured"),
            source: None,
            template_index: None,
        }
    }
}

impl fmt::Display for TemplateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for TemplateError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_ref()
            .map(|source| source as &(dyn std::error::Error + 'static))
    }
}

pub struct PreparedTemplate<'source> {
    source: &'source str,
    recursion_limit: Option<usize>,
    fuel: Option<u64>,
    max_output_bytes: usize,
}

impl<'source> PreparedTemplate<'source> {
    fn new(source: &'source str) -> Self {
        Self {
            source,
            recursion_limit: None,
            fuel: None,
            max_output_bytes: 1024 * 1024,
        }
    }

    pub fn limits(mut self, limits: TemplateLimits) -> Self {
        self.recursion_limit = Some(limits.recursion_limit());
        self.fuel = Some(limits.fuel());
        self.max_output_bytes = limits.max_output_bytes();
        self
    }

    pub fn limit_recursion(mut self, recursion_limit: usize) -> Self {
        self.recursion_limit = Some(recursion_limit);
        self
    }

    pub fn limit_fuel(mut self, fuel: u64) -> Self {
        self.fuel = Some(fuel);
        self
    }

    pub fn context<'context>(
        self,
        context: &'context serde_json::Value,
    ) -> PreparedTemplateRender<'source, 'context> {
        PreparedTemplateRender {
            template: self,
            context,
        }
    }

    pub async fn validate(self) -> Result<(), TemplateError> {
        let limits = self.limits_or_error()?;
        isolation::validate_syntax(self.source, limits).await
    }

    fn limits_or_error(&self) -> Result<TemplateLimits, TemplateError> {
        let recursion_limit = self
            .recursion_limit
            .ok_or_else(|| TemplateError::missing_limit("recursion"))?;
        let fuel = self
            .fuel
            .ok_or_else(|| TemplateError::missing_limit("fuel"))?;
        Ok(TemplateLimits::new(recursion_limit, fuel).with_max_output_bytes(self.max_output_bytes))
    }
}

pub struct PreparedTemplateRender<'source, 'context> {
    template: PreparedTemplate<'source>,
    context: &'context serde_json::Value,
}

impl PreparedTemplateRender<'_, '_> {
    pub async fn render(self) -> Result<String, TemplateError> {
        let limits = self.template.limits_or_error()?;
        TemplateExecution::new("template", self.template.source, limits)
            .keep_trailing_newline(false)
            .missing_data(MissingDataPolicy::Lenient)
            .render(self.context)
            .await
            .map(|result| result.into_parts().0)
    }
}

pub fn register_curated_helpers(
    env: &mut Environment<'static>,
    missing_value_recorder: Option<MissingValueRecorder>,
) {
    env.add_filter("csv_cell", csv_cell_filter);
    env.add_filter("tojson", tojson_filter);
    env.add_filter(
        "default_if_empty",
        move |state: &State<'_, '_>, value: Value, fallback: Value| {
            default_if_empty_filter(state, value, fallback, missing_value_recorder)
        },
    );
    env.add_filter("format_datetime", format_datetime_filter);
    env.add_filter("join_nonempty", join_nonempty_filter);
    env.add_function(
        "coalesce",
        move |state: &State<'_, '_>, values: minijinja::value::Rest<Value>| {
            coalesce_function(state, values, missing_value_recorder)
        },
    );
}

pub fn csv_cell_filter(value: Value) -> String {
    let rendered = if value.is_none() || value.is_undefined() {
        String::new()
    } else {
        value.to_string()
    };
    let guarded = if csv_cell_needs_formula_guard(&rendered) {
        format!("'{rendered}")
    } else {
        rendered
    };
    if guarded.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", guarded.replace('"', "\"\""))
    } else {
        guarded
    }
}

fn csv_cell_needs_formula_guard(rendered: &str) -> bool {
    match rendered.chars().next() {
        Some('\t' | '\r' | '\n') => true,
        Some(_) => rendered
            .trim_start_matches([' ', '\t'])
            .starts_with(['=', '+', '-', '@']),
        None => false,
    }
}

fn tojson_filter(value: Value) -> Result<String, MiniJinjaError> {
    serde_json::to_string(&value).map_err(|error| {
        MiniJinjaError::new(
            MiniJinjaErrorKind::InvalidOperation,
            "unable to serialize template value as JSON",
        )
        .with_source(error)
    })
}

fn default_if_empty_filter(
    state: &State<'_, '_>,
    value: Value,
    fallback: Value,
    missing_value_recorder: Option<MissingValueRecorder>,
) -> Value {
    if value.is_undefined()
        && let Some(record) = missing_value_recorder
    {
        record(MissingValue::new(state.name(), None));
    }
    if value_is_missing_or_empty(&value) {
        fallback
    } else {
        value
    }
}

fn format_datetime_filter(value: Value, format: Option<String>) -> Result<String, MiniJinjaError> {
    let format = format.unwrap_or_else(|| "iso".to_string());
    let raw = match value.as_str() {
        Some(raw) if !raw.trim().is_empty() => raw.trim(),
        _ if value.is_none() || value.is_undefined() => return Ok(String::new()),
        _ => {
            return Err(MiniJinjaError::new(
                MiniJinjaErrorKind::InvalidOperation,
                "format_datetime expects an RFC3339 or Hubuum timestamp string",
            ));
        }
    };

    let parsed = parse_template_datetime(raw).ok_or_else(|| {
        MiniJinjaError::new(
            MiniJinjaErrorKind::InvalidOperation,
            format!("Unable to parse '{raw}' as a supported datetime"),
        )
    })?;

    Ok(match format.as_str() {
        "iso" => parsed.to_rfc3339(),
        "date" => parsed.format("%Y-%m-%d").to_string(),
        "datetime" => parsed.format("%Y-%m-%d %H:%M:%S").to_string(),
        "time" => parsed.format("%H:%M:%S").to_string(),
        other => {
            return Err(MiniJinjaError::new(
                MiniJinjaErrorKind::InvalidOperation,
                format!("Unsupported datetime format '{other}'"),
            ));
        }
    })
}

fn join_nonempty_filter(value: Value, sep: Option<String>) -> Result<String, MiniJinjaError> {
    let joiner = sep.unwrap_or_else(|| ", ".to_string());
    let items = value.try_iter().map_err(|_| {
        MiniJinjaError::new(
            MiniJinjaErrorKind::InvalidOperation,
            "join_nonempty expects a list-like value",
        )
    })?;

    Ok(items
        .filter(|item| !value_is_missing_or_empty(item))
        .map(|item| item.to_string())
        .filter(|item| !item.is_empty())
        .collect::<Vec<_>>()
        .join(&joiner))
}

fn coalesce_function(
    state: &State<'_, '_>,
    values: minijinja::value::Rest<Value>,
    missing_value_recorder: Option<MissingValueRecorder>,
) -> Value {
    if values.iter().any(Value::is_undefined)
        && let Some(record) = missing_value_recorder
    {
        record(MissingValue::new(state.name(), None));
    }
    values
        .iter()
        .find(|value| !value_is_missing_or_empty(value))
        .cloned()
        .unwrap_or(Value::UNDEFINED)
}

fn value_is_missing_or_empty(value: &Value) -> bool {
    if value.is_undefined() || value.is_none() {
        return true;
    }

    if let Some(text) = value.as_str() {
        return text.is_empty();
    }

    matches!(value.len(), Some(0))
}

fn parse_template_datetime(raw: &str) -> Option<chrono::DateTime<chrono::FixedOffset>> {
    chrono::DateTime::parse_from_rfc3339(raw)
        .ok()
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S")
                .ok()
                .and_then(|value| {
                    chrono::FixedOffset::east_opt(0)
                        .map(|offset| value.and_utc().with_timezone(&offset))
                })
        })
        .or_else(|| {
            chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d")
                .ok()
                .and_then(|value| value.and_hms_opt(0, 0, 0))
                .and_then(|value| {
                    chrono::FixedOffset::east_opt(0)
                        .map(|offset| value.and_utc().with_timezone(&offset))
                })
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;
    use std::io::Write;

    #[rstest]
    #[case::unterminated("Alert {{ summary }}", "Alert ready")]
    #[case::one_newline("Alert {{ summary }}\n", "Alert ready")]
    #[case::two_newlines("Alert {{ summary }}\n\n", "Alert ready\n")]
    #[case::rendered_newline("Alert {{ summary }}{{ '\n' }}", "Alert ready\n")]
    #[tokio::test]
    async fn integration_templates_strip_one_source_newline(
        #[case] source: &str,
        #[case] expected: &str,
    ) {
        let output = prepare_template(source)
            .limits(TemplateLimits::new(64, 50_000))
            .context(&serde_json::json!({ "summary": "ready" }))
            .render()
            .await
            .unwrap();
        assert_eq!(output, expected);
    }

    #[rstest]
    #[case::root("Alert {{ summary }}\n", &[], "Alert ready\n")]
    #[case::fragment("{% include 'fragment' %}\n", &[("fragment".into(), "Alert {{ summary }}\n".into())], "Alert ready\n\n")]
    #[tokio::test]
    async fn composed_exports_preserve_source_newlines(
        #[case] source: &str,
        #[case] sources: &[(String, String)],
        #[case] expected: &str,
    ) {
        let output = TemplateExecution::new("export", source, TemplateLimits::new(64, 50_000))
            .sources(sources)
            .render(&serde_json::json!({ "summary": "ready" }))
            .await
            .unwrap();
        assert_eq!(output.into_parts().0, expected);
    }

    #[rstest]
    #[case::empty(0, 0, 0)]
    #[case::under_limit(16, 6, 5)]
    #[case::at_limit(11, 6, 5)]
    #[case::growing(2048, 1024, 1024)]
    #[case::large_budget(usize::MAX, 6, 5)]
    fn size_limited_writer_accumulates_under_limit(
        #[case] max_bytes: usize,
        #[case] first_bytes: usize,
        #[case] second_bytes: usize,
    ) {
        let mut writer = SizeLimitedWriter::new(max_bytes);
        writer
            .write_all("a".repeat(first_bytes).as_bytes())
            .unwrap();
        writer
            .write_all("b".repeat(second_bytes).as_bytes())
            .unwrap();
        assert!(!writer.exceeded());
        assert_eq!(
            writer.into_string().unwrap(),
            format!("{}{}", "a".repeat(first_bytes), "b".repeat(second_bytes))
        );
    }

    #[rstest]
    #[case::zero_budget(0, "", "a")]
    #[case::first_write(4, "", "toolong")]
    #[case::remaining_budget(4, "abc", "de")]
    #[case::full(4, "abcd", "e")]
    fn size_limited_writer_aborts_over_limit(
        #[case] max_bytes: usize,
        #[case] retained: &str,
        #[case] rejected: &str,
    ) {
        let mut writer = SizeLimitedWriter::new(max_bytes);
        writer.write_all(retained.as_bytes()).unwrap();
        let err = writer.write_all(rejected.as_bytes()).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::Other);
        assert!(writer.exceeded());
        assert_eq!(writer.into_string().unwrap(), retained);
    }

    #[test]
    fn csv_cell_neutralizes_formula_injection() {
        assert_eq!(
            csv_cell_filter(Value::from("=HYPERLINK(\"http://evil\")")),
            "\"'=HYPERLINK(\"\"http://evil\"\")\""
        );
        assert_eq!(csv_cell_filter(Value::from("@SUM(A1:A9)")), "'@SUM(A1:A9)");
        assert_eq!(csv_cell_filter(Value::from("+1+1")), "'+1+1");
        assert_eq!(csv_cell_filter(Value::from("-2+3")), "'-2+3");
        assert_eq!(csv_cell_filter(Value::from("  =1+1")), "'  =1+1");
        assert_eq!(csv_cell_filter(Value::from("\t=1+1")), "'\t=1+1");
        assert_eq!(csv_cell_filter(Value::from("\rdata")), "\"'\rdata\"");
        assert_eq!(csv_cell_filter(Value::from("plain value")), "plain value");
        assert_eq!(csv_cell_filter(Value::from("a,b")), "\"a,b\"");
        assert_eq!(csv_cell_filter(Value::from("3.14")), "3.14");
    }

    #[tokio::test]
    async fn render_template_supports_curated_filters() {
        let context = serde_json::json!({ "object": { "data": { "host": "h1" } } });
        let rendered = prepare_template("{{ object.data | tojson }}")
            .limit_recursion(64)
            .limit_fuel(50_000)
            .context(&context)
            .render()
            .await
            .unwrap();
        assert_eq!(rendered, "{\"host\":\"h1\"}");
    }

    #[tokio::test]
    async fn arbitrary_precision_numbers_are_template_scalars() {
        let context: serde_json::Value = serde_json::from_str(
            r#"{"integer":1234567890123456789012345678901234,"decimal":0.1234567890123456789012345678901234}"#,
        )
        .unwrap();
        let rendered = prepare_template("{{ integer }}|{{ decimal }}")
            .limit_recursion(64)
            .limit_fuel(50_000)
            .context(&context)
            .render()
            .await
            .unwrap();
        assert!(rendered.starts_with("1234567890123456789012345678901234|0.123456789"));
        assert!(!rendered.contains("$serde_json"));
    }

    #[tokio::test]
    async fn render_template_is_fuel_bounded() {
        let context = serde_json::json!({});
        let error = prepare_template("{% for _ in range(1000000000) %}x{% endfor %}")
            .limit_recursion(64)
            .limit_fuel(100)
            .context(&context)
            .render()
            .await
            .unwrap_err();

        assert!(
            error.to_string().contains("fuel")
                || error.to_string().contains("operation")
                || error.to_string().contains("limit")
        );
    }

    #[tokio::test]
    async fn composed_template_resolves_named_fragment() {
        let sources = vec![("fragment.txt".to_string(), "fragment".to_string())];

        validate_template_composition(
            "export.txt",
            "{% include \"fragment.txt\" %}",
            &sources,
            &serde_json::json!({}),
            TemplateAutoEscape::None,
            TemplateLimits::new(64, 50_000),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn composed_template_rejects_missing_fragment() {
        let error = validate_template_composition(
            "export.txt",
            "{% include \"missing.txt\" %}",
            &[],
            &serde_json::json!({}),
            TemplateAutoEscape::None,
            TemplateLimits::new(64, 50_000),
        )
        .await
        .unwrap_err();

        assert!(error.to_string().contains("missing.txt"));
    }
}
