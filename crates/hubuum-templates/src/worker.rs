//! Worker-side execution. Called only by the dedicated bounded-allocator binary.
use std::cell::RefCell;
use std::collections::HashMap;
use std::io::{Read, Write};

use hubuum_budget::{ByteBudget, ByteLimit};
use minijinja::syntax::SyntaxConfig;
use minijinja::value::Value;
use minijinja::{AutoEscape, Environment, UndefinedBehavior, escape_formatter};

use crate::isolation::{
    MAX_BATCH_TEMPLATES, MAX_OUTPUT_BYTES, MAX_REQUEST_BYTES, MissingDataPolicy, Operation,
    RenderedTemplate, WorkerFailure, WorkerRequest, WorkerTemplate,
};
use crate::{
    MissingValue, TemplateAutoEscape, csv_cell_filter, json_value_to_template_value,
    register_curated_helpers,
};

thread_local! {
    static MISSING: RefCell<Vec<MissingValue>> = const { RefCell::new(Vec::new()) };
}
fn record(missing: MissingValue) {
    MISSING.with(|values| {
        let mut values = values.borrow_mut();
        if values.len() < 1024 && !values.contains(&missing) {
            values.push(missing);
        }
    });
}

/// Worker protocol entry point. Embedders must invoke the executable, whose
/// allocator and process lifetime enforce the memory and time boundaries.
pub fn serve_template_worker(heap_peak: fn() -> usize) -> Result<(), Box<dyn std::error::Error>> {
    let mut stdin = std::io::stdin().lock();
    let mut first = [0];
    stdin.read_exact(&mut first)?;
    let spooled = first[0] == crate::spool::transport::START;
    let mut bytes = Vec::new();
    if spooled {
        let mut len = [0; 4];
        stdin.read_exact(&mut len)?;
        let size = u32::from_be_bytes(len) as usize;
        if size > MAX_REQUEST_BYTES {
            return Err("template request too large".into());
        }
        bytes.resize(size, 0);
        stdin.read_exact(&mut bytes)?;
    } else {
        bytes.push(first[0]);
        stdin
            .by_ref()
            .take(MAX_REQUEST_BYTES as u64)
            .read_to_end(&mut bytes)?;
    }
    drop(stdin);
    if bytes.len() > MAX_REQUEST_BYTES {
        return Err("template request too large".into());
    }
    let request: WorkerRequest = serde_json::from_slice(&bytes)?;
    if spooled != matches!(request.operation, Operation::Spool { .. })
        || request.templates.is_empty()
        || request.templates.len() > MAX_BATCH_TEMPLATES
        || request.max_output_bytes as u64
            > if matches!(request.operation, Operation::Spool { .. }) {
                crate::spool::MAX_SPOOL_BYTES
            } else {
                MAX_OUTPUT_BYTES as u64
            }
        || (matches!(request.operation, Operation::Spool { .. }) && request.templates.len() != 1)
    {
        return Err("invalid template batch limits".into());
    }
    let result = render_batch(request).map(|mut outputs| {
        let peak = heap_peak();
        for output in &mut outputs {
            output.set_peak_heap_bytes(peak);
        }
        outputs
    });
    let mut stdout = std::io::stdout().lock();
    if spooled {
        stdout.write_all(&[crate::spool::transport::FINISH])?;
    }
    serde_json::to_writer(&mut stdout, &result)?;
    stdout.flush()?;
    Ok(())
}

fn render_batch(request: WorkerRequest<'_>) -> Result<Vec<RenderedTemplate>, WorkerFailure> {
    // Convert the shared context once. MiniJinja values share immutable context
    // storage; each render still receives a separate environment and state.
    let replay = match &request.operation {
        Operation::Spool { rows } => Some(crate::spool::ReplayRows::new(*rows)),
        _ => None,
    };
    let context = if let Some(rows) = &replay {
        let fields = request.context.as_object().ok_or_else(|| WorkerFailure {
            template_index: 0,
            message: "spooled context must be an object".into(),
        })?;
        Value::from_pairs(
            fields
                .iter()
                .filter(|(key, _)| key.as_str() != "items")
                .map(|(key, value)| (key.clone(), json_value_to_template_value(value)))
                .chain(std::iter::once((
                    "items".into(),
                    Value::from_dyn_object(rows.clone()),
                ))),
        )
    } else {
        json_value_to_template_value(&request.context)
    };
    let mut output_budget = ByteLimit::new(request.max_output_bytes).start();
    let mut remaining_warnings = 1024;
    let mut outputs = Vec::with_capacity(request.templates.len());
    for (template_index, template) in request.templates.into_iter().enumerate() {
        let mut output = render(template, &request.operation, &context, &mut output_budget)
            .map_err(|error| WorkerFailure {
                template_index,
                message: error.to_string(),
            })?;
        output.truncate_missing_values(remaining_warnings);
        remaining_warnings -= output.missing_value_count();
        outputs.push(output);
    }
    if replay.as_ref().is_some_and(|rows| rows.failed()) {
        return Err(WorkerFailure {
            template_index: 0,
            message: "template replay input was lost or corrupted".into(),
        });
    }
    Ok(outputs)
}

fn render(
    request: WorkerTemplate<'_>,
    operation: &Operation,
    context: &Value,
    output_budget: &mut ByteBudget,
) -> Result<RenderedTemplate, minijinja::Error> {
    MISSING.with(|values| values.borrow_mut().clear());
    let mut environment = Environment::new();
    environment.set_syntax(
        SyntaxConfig::builder()
            .keep_trailing_newline(request.keep_trailing_newline)
            .build()?,
    );
    environment.set_recursion_limit(request.limits.recursion_limit());
    environment.set_fuel(Some(request.limits.fuel()));
    environment.set_undefined_behavior(match request.missing_data {
        MissingDataPolicy::Lenient => UndefinedBehavior::Lenient,
        MissingDataPolicy::Strict => UndefinedBehavior::Strict,
        MissingDataPolicy::Omit | MissingDataPolicy::Null => UndefinedBehavior::Chainable,
    });
    environment.set_auto_escape_callback(move |_| match request.auto_escape {
        TemplateAutoEscape::None => AutoEscape::None,
        // MiniJinja marks rendered macros and captured blocks safe only when
        // autoescaping is enabled. Their interpolations have already run here.
        TemplateAutoEscape::Csv => AutoEscape::Custom("csv".into()),
        TemplateAutoEscape::Html => AutoEscape::Html,
    });
    environment.set_formatter(move |out, state, value| {
        if matches!(
            request.missing_data,
            MissingDataPolicy::Omit | MissingDataPolicy::Null
        ) && (value.is_undefined() || value.is_none())
        {
            if value.is_undefined() {
                record(MissingValue::new(state.name(), None));
            }
            if matches!(request.missing_data, MissingDataPolicy::Null) {
                out.write_str("null")?;
            }
            Ok(())
        } else if request.auto_escape == TemplateAutoEscape::Csv {
            if value.is_safe() || value.is_undefined() || value.is_number() {
                write!(out, "{value}")?;
            } else {
                out.write_str(&csv_cell_filter(value.clone()))?;
            }
            Ok(())
        } else {
            escape_formatter(out, state, value)
        }
    });
    let mut sources: HashMap<_, _> = request.sources.into_owned().into_iter().collect();
    sources.insert(request.name.to_string(), request.source.to_string());
    environment.set_loader(move |name| {
        if name.contains('/') || name.contains("::") {
            return Ok(None);
        }
        Ok(sources.get(name).cloned())
    });
    register_curated_helpers(&mut environment, Some(record));
    if request.auto_escape == TemplateAutoEscape::Csv {
        // Mark explicitly escaped cells safe only in CSV. An HTML template
        // using the same filter must still go through HTML escaping.
        environment.add_filter("csv_cell", |value: Value| {
            Value::from_safe_string(csv_cell_filter(value))
        });
    }
    environment.add_template_owned(request.name.to_string(), request.source.into_owned())?;
    if matches!(operation, Operation::Syntax) {
        return Ok(RenderedTemplate::new(String::new(), vec![]));
    }
    let buffer = Vec::with_capacity(
        request
            .max_output_bytes
            .min(output_budget.remaining())
            .min(1024),
    );
    let sink = match operation {
        Operation::Spool { .. } => {
            RenderSink::Spool(std::io::BufWriter::new(crate::spool::transport::Output))
        }
        _ => RenderSink::Memory(buffer),
    };
    let mut writer = output_budget.writer(sink, ByteLimit::new(request.max_output_bytes));
    let rendered = environment
        .get_template(&request.name)?
        .render_captured_to(context.clone(), &mut writer);
    if writer.budget().exceeded() {
        return Err(minijinja::Error::new(
            minijinja::ErrorKind::InvalidOperation,
            if writer.parent_exceeded() {
                "template batch output limit exceeded"
            } else {
                "template output limit exceeded"
            },
        ));
    }
    rendered?;
    writer.flush().map_err(|error| {
        minijinja::Error::new(minijinja::ErrorKind::InvalidOperation, error.to_string())
    })?;
    let bytes = writer.budget().used() as u64;
    let output = match writer.into_inner() {
        RenderSink::Memory(bytes) => String::from_utf8(bytes).map_err(|_| {
            minijinja::Error::new(
                minijinja::ErrorKind::InvalidOperation,
                "invalid template output",
            )
        })?,
        RenderSink::Spool(_) => String::new(),
    };
    let mut result = RenderedTemplate::new(output, MISSING.with(|values| values.take()));
    result.set_output_bytes(bytes);
    Ok(result)
}

enum RenderSink {
    Memory(Vec<u8>),
    Spool(std::io::BufWriter<crate::spool::transport::Output>),
}
impl Write for RenderSink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Memory(sink) => sink.write(bytes),
            Self::Spool(sink) => sink.write(bytes),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Memory(sink) => sink.flush(),
            Self::Spool(sink) => sink.flush(),
        }
    }
}
