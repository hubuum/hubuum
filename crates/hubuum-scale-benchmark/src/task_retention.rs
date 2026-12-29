//! Actual HTTP admission/protection workload. No clocks or task rows are synthesized.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use clap::Args;
use futures_util::{StreamExt, stream};
use hubuum_domain::{TaskId, TaskIdentity};
use hubuum_storage_postgres::scale_benchmark::PostgresScaleBackend;
use reqwest::{Client, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::metrics::MetricSnapshot;
use crate::{Result, now_ms, write_json};

const MAX_INPUT_BYTES: u64 = 4 * 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_IDLE_PER_HOST: usize = 0;

// Publications can leave a replica's connections idle while the other replica
// serves a burst of retries. Count fresh connection setup in the measurement
// so a POST cannot reuse an idle socket while the peer is closing it.
fn admission_client(timeout: Duration) -> Result<Client> {
    Ok(Client::builder()
        .timeout(timeout)
        .pool_max_idle_per_host(MAX_IDLE_PER_HOST)
        .build()?)
}

#[derive(Debug, Args)]
pub struct TaskRetentionArgs {
    /// Running production API origins; the driver owns their lifecycle and resource limits
    #[arg(long, required = true, num_args = 1..)]
    origins: Vec<String>,
    /// Owner-only JSON array of bearer tokens; never copied to measurement output
    #[arg(long)]
    token_file: PathBuf,
    /// Versioned synthetic request recipe and exact cohort/concurrency settings
    #[arg(
        long,
        default_value = "scale-benchmarks/lifecycle/task-retention-v1.json"
    )]
    workload_spec: PathBuf,
    /// Unique safe ASCII prefix for this fresh cohort's idempotency keys
    #[arg(long)]
    cohort: String,
    #[arg(long)]
    output: PathBuf,
    /// Disposable database connection used only to pin exact admitted task identities
    #[arg(long)]
    database_url: String,
    /// Optional existing artifact directory for before/after production metric scrapes
    #[arg(long)]
    metric_directory: Option<PathBuf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Workload {
    version: u32,
    count: usize,
    concurrency: usize,
    timeout_seconds: u64,
    duplicate_every: usize,
    conflict_every: usize,
    endpoint: String,
    body: Value,
    conflict_body: Value,
    interleave: Option<InterleavedRequest>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InterleavedRequest {
    every: NonZeroUsize,
    endpoint: String,
    body: Value,
    conflict_body: Value,
}

impl Workload {
    // Choose by logical sequence so changing concurrency keeps the same
    // principal, request, duplicate and conflict schedule.
    fn request(&self, sequence: usize) -> (&str, &Value, &Value) {
        if let Some(other) = &self.interleave
            && sequence.is_multiple_of(other.every.get())
        {
            return (&other.endpoint, &other.body, &other.conflict_body);
        }
        (&self.endpoint, &self.body, &self.conflict_body)
    }

    fn valid_requests(&self) -> bool {
        let valid = |endpoint: &str, body: &Value, conflict: &Value| {
            endpoint.starts_with("/api/v1/") && body.is_object() && body != conflict
        };
        valid(&self.endpoint, &self.body, &self.conflict_body)
            && self.interleave.as_ref().is_none_or(|other| {
                other.every.get() > 1 && valid(&other.endpoint, &other.body, &other.conflict_body)
            })
    }
}

#[derive(Serialize)]
struct Admission {
    sequence: usize,
    principal_index: usize,
    origin_index: usize,
    task_id: i64,
    task_identity: Option<TaskIdentity>,
    admission_ms: u128,
    duplicate_ms: Option<u128>,
    conflict_ms: Option<u128>,
    unavailable_attempts: u64,
    fresh_retries: RetryTiming,
    duplicate_retries: Option<RetryTiming>,
    conflict_retries: Option<RetryTiming>,
}

#[derive(Default, Serialize)]
struct RetryTiming {
    attempts: u64,
    response_us: u128,
    backoff_us: u128,
}

fn read_input(path: &Path) -> Result<Vec<u8>> {
    if fs::metadata(path)?.len() > MAX_INPUT_BYTES {
        return Err("Task-retention workload input exceeds 4 MiB".into());
    }
    Ok(fs::read(path)?)
}

fn instantiate(value: &Value, sequence: usize, cohort: &str) -> Value {
    match value {
        Value::String(value) => Value::String(
            value
                .replace("${sequence}", &sequence.to_string())
                .replace("${cohort}", cohort),
        ),
        Value::Array(values) => Value::Array(
            values
                .iter()
                .map(|value| instantiate(value, sequence, cohort))
                .collect(),
        ),
        Value::Object(values) => Value::Object(
            values
                .iter()
                .map(|(key, value)| (key.clone(), instantiate(value, sequence, cohort)))
                .collect(),
        ),
        value => value.clone(),
    }
}

async fn response_json(mut response: reqwest::Response) -> Result<Value> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if bytes.len() + chunk.len() > MAX_RESPONSE_BYTES {
            return Err("Task admission response exceeds the measurement bound".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(serde_json::from_slice(&bytes)?)
}

async fn submit(
    client: &Client,
    url: &str,
    token: &str,
    key: &str,
    body: &Value,
) -> Result<(StatusCode, Value)> {
    let response = client
        .post(url)
        .bearer_auth(token)
        .header("Idempotency-Key", key)
        .json(body)
        .send()
        .await?;
    let status = response.status();
    Ok((status, response_json(response).await?))
}

async fn submit_until(
    client: &Client,
    url: &str,
    token: &str,
    key: &str,
    body: &Value,
    deadline: Instant,
) -> Result<(StatusCode, Value, RetryTiming)> {
    let mut retries = RetryTiming::default();
    loop {
        let started = Instant::now();
        let (status, body) = tokio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            submit(client, url, token, key, body),
        )
        .await??;
        if status != StatusCode::SERVICE_UNAVAILABLE {
            return Ok((status, body, retries));
        }
        retries.attempts += 1;
        retries.response_us += started.elapsed().as_micros();
        if Instant::now() >= deadline {
            return Err(format!(
                "Admission unavailable after {} actual attempts",
                retries.attempts
            )
            .into());
        }
        let backoff = Instant::now();
        tokio::time::sleep(Duration::from_millis(20)).await;
        retries.backoff_us += backoff.elapsed().as_micros();
    }
}

async fn one(
    client: &Client,
    workload: &Workload,
    origins: &[String],
    tokens: &[String],
    cohort: &str,
    sequence: usize,
    backend: &PostgresScaleBackend,
) -> Result<Admission> {
    let principal_index = if tokens.len() == 1 || sequence % 10 < 8 {
        0
    } else {
        1 + sequence % (tokens.len() - 1)
    };
    let origin_index = sequence % origins.len();
    let (endpoint, body, conflict_body) = workload.request(sequence);
    let url = format!("{}{endpoint}", origins[origin_index]);
    let key = format!("{cohort}-{sequence}");
    let body = instantiate(body, sequence, cohort);
    let started = Instant::now();
    let (status, response, fresh_retries) = submit_until(
        client,
        &url,
        &tokens[principal_index],
        &key,
        &body,
        started + Duration::from_secs(workload.timeout_seconds),
    )
    .await?;
    if status != StatusCode::ACCEPTED {
        return Err(format!("Fresh admission returned HTTP {status}").into());
    }
    let task_id = response
        .get("id")
        .and_then(Value::as_i64)
        .filter(|id| *id > 0)
        .ok_or("Admission response has no positive task ID")?;
    let admission_ms = started.elapsed().as_millis();
    let native_id = TaskId::new(i32::try_from(task_id)?)?;
    let resolved = backend.resolve_task_retention_cohort(&[native_id]).await?;
    let task_identity = resolved
        .first()
        .filter(|(id, _)| *id == native_id)
        .map(|(_, identity)| *identity)
        .ok_or("Admitted task identity is missing")?;
    if response.get("task_identity") != Some(&json!(task_identity)) {
        return Err("Admission returned a different task generation".into());
    }
    let retry_url = format!("{}{endpoint}", origins[(origin_index + 1) % origins.len()]);
    let (duplicate_ms, duplicate_retries) = if sequence.is_multiple_of(workload.duplicate_every) {
        let started = Instant::now();
        let (status, duplicate, unavailable) = submit_until(
            client,
            &retry_url,
            &tokens[principal_index],
            &key,
            &body,
            started + Duration::from_secs(workload.timeout_seconds),
        )
        .await?;
        if status != StatusCode::ACCEPTED
            || duplicate.get("id").and_then(Value::as_i64) != Some(task_id)
            || duplicate.get("task_identity") != response.get("task_identity")
        {
            return Err(
                "Duplicate admission did not recognize the original task generation".into(),
            );
        }
        (Some(started.elapsed().as_millis()), Some(unavailable))
    } else {
        (None, None)
    };
    let (conflict_ms, conflict_retries) = if sequence.is_multiple_of(workload.conflict_every) {
        let changed = instantiate(conflict_body, sequence, cohort);
        let started = Instant::now();
        let (status, conflict, unavailable) = submit_until(
            client,
            &retry_url,
            &tokens[principal_index],
            &key,
            &changed,
            started + Duration::from_secs(workload.timeout_seconds),
        )
        .await?;
        if status != StatusCode::CONFLICT || conflict["reason"] != "idempotency_key_conflict" {
            return Err(format!(
                "Changed request returned HTTP {status}, expected idempotency key conflict"
            )
            .into());
        }
        (Some(started.elapsed().as_millis()), Some(unavailable))
    } else {
        (None, None)
    };
    Ok(Admission {
        sequence,
        principal_index,
        origin_index,
        task_id,
        task_identity: Some(task_identity),
        admission_ms,
        duplicate_ms,
        conflict_ms,
        unavailable_attempts: fresh_retries.attempts
            + duplicate_retries.as_ref().map_or(0, |retry| retry.attempts)
            + conflict_retries.as_ref().map_or(0, |retry| retry.attempts),
        fresh_retries,
        duplicate_retries,
        conflict_retries,
    })
}

// The archived JSON contains only these fixed series. Full scrapes stay local.
fn admission_snapshot(text: &str) -> Result<Value> {
    let snapshot = MetricSnapshot::parse(
        &text
            .lines()
            .filter(|line| {
                line.starts_with("hubuum_control_checkpoint_")
                    || line.starts_with("hubuum_process_start_time_seconds ")
                    || line.starts_with("hubuum_api_errors_total{")
            })
            .collect::<Vec<_>>()
            .join("\n"),
    )?;
    let duration = |operation| {
        snapshot.value(
            "hubuum_control_checkpoint_operation_duration_seconds_sum",
            &[("operation", operation), ("outcome", "success")],
        )
    };
    let errors = |class| snapshot.value("hubuum_api_errors_total", &[("class", class)]);
    Ok(json!({
        "process_start_seconds": snapshot.optional_value("hubuum_process_start_time_seconds", &[]),
        "admission_lock_timeouts": snapshot.optional_value("hubuum_control_checkpoint_admission_timeouts_total", &[]),
        "contended_lock_attempts": snapshot.value("hubuum_control_checkpoint_lock_attempts_total", &[("outcome", "contended")]),
        "verify_seconds": duration("verify"),
        "publish_seconds": duration("publish"),
        "coalescing_wait_seconds": duration("coalescing_wait"),
        "service_unavailable": errors("service_unavailable"),
        "api_identity_unavailable": errors("api_capacity_identity_unavailable"),
        "api_reconciliation_required": errors("api_capacity_reconciliation_required"),
        "task_identity_unavailable": errors("task_capacity_identity_unavailable"),
        "task_reconciliation_required": errors("task_capacity_reconciliation_required"),
    }))
}

async fn metrics(
    client: &Client,
    origins: &[String],
    directory: Option<&Path>,
    phase: &str,
) -> Result<Vec<Value>> {
    let mut snapshots = Vec::new();
    let Some(directory) = directory else {
        return Ok(snapshots);
    };
    for (index, origin) in origins.iter().enumerate() {
        let mut response = client.get(format!("{origin}/metrics")).send().await?;
        if !response.status().is_success() {
            return Err("Production metrics endpoint is unavailable".into());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if bytes.len() + chunk.len() > MAX_INPUT_BYTES as usize {
                return Err("Production metrics scrape exceeds 4 MiB".into());
            }
            bytes.extend_from_slice(&chunk);
        }
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(directory.join(format!("{phase}-api-{index}.prom")))?;
        file.write_all(&bytes)?;
        snapshots.push(admission_snapshot(std::str::from_utf8(&bytes)?)?);
    }
    Ok(snapshots)
}

pub async fn run(options: TaskRetentionArgs) -> Result<()> {
    let entered_ms = now_ms()?;
    let setup = Instant::now();
    let workload: Workload = serde_json::from_slice(&read_input(&options.workload_spec)?)?;
    let tokens: Vec<String> = serde_json::from_slice(&read_input(&options.token_file)?)?;
    if workload.version != 1
        || !(1..=10000).contains(&workload.count)
        || !(1..=128).contains(&workload.concurrency)
        || workload.timeout_seconds == 0
        || workload.timeout_seconds > 600
        || workload.duplicate_every == 0
        || workload.conflict_every == 0
        || !workload.valid_requests()
        || tokens.is_empty()
        || tokens.len() > 32
        || tokens.iter().any(String::is_empty)
        || options.cohort.is_empty()
        || options.cohort.len() > 64
        || !options
            .cohort
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return Err("Invalid bounded task-retention workload settings".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if fs::metadata(&options.token_file)?.permissions().mode() & 0o077 != 0 {
            return Err("Bearer token file must be owner-only".into());
        }
    }
    if options.output.exists() {
        return Err("Refusing an existing measurement output path".into());
    }
    let origins = options
        .origins
        .iter()
        .map(|origin| {
            let url = Url::parse(origin)?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host_str().is_none()
                || url.path() != "/"
                || url.query().is_some()
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return Err(
                    "Measurement origins must be HTTP(S) origins without credentials or paths"
                        .into(),
                );
            }
            Ok(origin.trim_end_matches('/').to_owned())
        })
        .collect::<Result<Vec<_>>>()?;
    let client = admission_client(Duration::from_secs(workload.timeout_seconds))?;
    let before = metrics(
        &client,
        &origins,
        options.metric_directory.as_deref(),
        "before-admission",
    )
    .await?;
    let started = Instant::now();
    let setup_ms = setup.elapsed().as_millis();
    let backend = PostgresScaleBackend::connect(&options.database_url, 8)?;
    let results = stream::iter(0..workload.count)
        .map(|sequence| {
            one(
                &client,
                &workload,
                &origins,
                &tokens,
                &options.cohort,
                sequence,
                &backend,
            )
        })
        .buffer_unordered(workload.concurrency)
        .collect::<Vec<_>>()
        .await;
    let workload_ms = started.elapsed().as_millis();
    let mut admissions = Vec::new();
    let mut failures = Vec::new();
    for result in results {
        match result {
            Ok(value) => admissions.push(value),
            Err(error) => failures.push(error.to_string()),
        }
    }
    admissions.sort_unstable_by_key(|value| value.sequence);
    let after = metrics(
        &client,
        &origins,
        options.metric_directory.as_deref(),
        "after-admission",
    )
    .await?;
    write_json(
        &options.output,
        &json!({
            "format_version":1, "phase":"protected_admission", "workload_file":options.workload_spec,
            "cohort":options.cohort, "requested":workload.count, "completed":admissions.len(), "failures":failures,
            "concurrency":workload.concurrency, "principals":tokens.len(), "origins":origins.len(),
            "http_max_idle_per_host":MAX_IDLE_PER_HOST,
            "producer_entered_ms":entered_ms, "setup_ms":setup_ms, "workload_ms":workload_ms,
            "api_before":before, "api_after":after,
            "elapsed_ms":started.elapsed().as_millis(), "admissions":admissions,
            "expiry_acceptance_measured":false,
        }),
    )?;
    if !failures.is_empty() {
        return Err("Protected admission workload failed; retained all results in report".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    fn recipe() -> Value {
        json!({
            "version": 1, "count": 10, "concurrency": 2, "timeout_seconds": 5,
            "duplicate_every": 2, "conflict_every": 2,
            "endpoint": "/api/v1/imports", "body": {"a": 0}, "conflict_body": {"a": 1},
        })
    }

    #[rstest]
    #[case::original(None, 0, "/api/v1/imports", "a")]
    #[case::primary(Some(3), 2, "/api/v1/imports", "a")]
    #[case::alternate(Some(3), 3, "/api/v1/exports", "b")]
    fn logical_sequence_selects_one_endpoint_and_both_bodies(
        #[case] every: Option<usize>,
        #[case] sequence: usize,
        #[case] endpoint: &str,
        #[case] field: &str,
    ) {
        let mut value = recipe();
        if let Some(every) = every {
            value["interleave"] = json!({
                "every": every, "endpoint": "/api/v1/exports",
                "body": {"b": 0}, "conflict_body": {"b": 1},
            });
        }
        let workload: Workload = serde_json::from_value(value).unwrap();
        assert!(workload.valid_requests());
        let (path, body, conflict) = workload.request(sequence);
        assert_eq!(
            (path, &body[field], &conflict[field]),
            (endpoint, &json!(0), &json!(1))
        );
    }

    #[rstest]
    #[case::zero(0, "/api/v1/exports")]
    #[case::only_alternate(1, "/api/v1/exports")]
    #[case::outside_api(3, "/metrics")]
    fn rejects_invalid_alternate_requests(#[case] every: usize, #[case] path: &str) {
        let mut value = recipe();
        value["interleave"] = json!({
            "every": every, "endpoint": path, "body": {"b": 0}, "conflict_body": {"b": 1}
        });
        assert!(!serde_json::from_value::<Workload>(value).is_ok_and(|w| w.valid_requests()));
    }

    #[rstest]
    #[case::missing("", Value::Null)]
    #[case::no_timeouts("hubuum_control_checkpoint_admission_timeouts_total 0", json!(0.0))]
    #[case::batch("hubuum_control_checkpoint_admission_timeouts_total 17", json!(17.0))]
    fn admission_report_distinguishes_unmeasured_and_zero_timeouts(
        #[case] counter: &str,
        #[case] expected: Value,
    ) {
        let sample = admission_snapshot(counter).unwrap();
        assert_eq!(sample["admission_lock_timeouts"], expected);
    }

    #[test]
    fn admission_snapshot_keeps_only_bounded_diagnostics() {
        let sample = admission_snapshot(concat!(
            "hubuum_control_checkpoint_lock_attempts_total{outcome=\"contended\"} 34\n",
            "hubuum_api_errors_total{class=\"service_unavailable\"} 4\n",
            "hubuum_control_checkpoint_operation_duration_seconds_sum{outcome=\"success\",operation=\"verify\"} 0.25\n",
            "hubuum_build_info{git_sha=\"private\"} 1\n",
        )).unwrap();
        assert_eq!(sample["contended_lock_attempts"], 34.0);
        assert_eq!(sample["service_unavailable"], 4.0);
        assert_eq!(sample["verify_seconds"], 0.25);
        assert!(!sample.to_string().contains("private"));
    }

    #[tokio::test]
    async fn retry_timing_counts_only_unavailable_responses_and_their_backoff() {
        use std::io::{BufRead, BufReader, Read};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let timeout = Duration::from_secs(5);
        let server = tokio::task::spawn_blocking(move || {
            for status in ["503 Service Unavailable", "202 Accepted"] {
                let (mut socket, _) = listener.accept().unwrap();
                socket.set_read_timeout(Some(timeout)).unwrap();
                let mut reader = BufReader::new(&socket);
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap() != 0 && line != "\r\n" {
                    line.clear();
                }
                let mut body = [0; 2];
                reader.read_exact(&mut body).unwrap();
                assert_eq!(&body, b"{}");
                write!(
                    socket,
                    "HTTP/1.1 {status}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
                )
                .unwrap();
            }
        });
        let client = admission_client(timeout).unwrap();
        let (status, _, retries) = submit_until(
            &client,
            &url,
            "token",
            "key",
            &json!({}),
            Instant::now() + timeout,
        )
        .await
        .unwrap();
        server.await.unwrap();
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(retries.attempts, 1);
        assert!(retries.response_us > 0 && retries.backoff_us > 0);
    }

    #[tokio::test]
    async fn admission_client_releases_idle_http_connections() {
        use std::io::{BufRead, BufReader, Read};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let timeout = Duration::from_secs(5);
        let server = tokio::task::spawn_blocking(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(timeout)).unwrap();
            let mut reader = BufReader::new(&socket);
            let mut line = String::new();
            while reader.read_line(&mut line).unwrap() != 0 && line != "\r\n" {
                line.clear();
            }
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\n{}",
                )
                .unwrap();
            socket.read(&mut [0; 1]).unwrap()
        });
        let client = admission_client(timeout).unwrap();
        client.get(url).send().await.unwrap().bytes().await.unwrap();
        // Keep the client alive through the check. Dropping it would also
        // close a pooled connection and mask an unintended configuration.
        assert_eq!(server.await.unwrap(), 0);
        drop(client);
    }

    #[test]
    fn workload_substitution_preserves_json_types_and_only_changes_declared_strings() {
        let value = json!({"description":"${cohort}-${sequence}", "count":2, "nested":["${sequence}",true]});
        assert_eq!(
            instantiate(&value, 7, "run"),
            json!({"description":"run-7", "count":2, "nested":["7",true]})
        );
    }
}
