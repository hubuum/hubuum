//! Offline diagnostic for #514. The in-memory store is a fixture, not a worker
//! RSS measurement or a persistent archive catalog.
use chrono::{DateTime, Duration, Utc};
use hubuum::benchmark_support::history_segments::{
    HistorySegment, MAX_RECORDS, RetainedHistorySegment, SEGMENT_BYTES, SegmentRecord,
    SegmentScope, SegmentTimelineBudget, VersionInterval,
};
use hubuum_artifacts::{ArtifactIdentity, ArtifactStore, Destination, DestinationId};
use hubuum_budget::ByteLimit;
use hubuum_domain::{ResourceIdentity, VersionIdentity};
use hubuum_storage_core::{HistoryArchiveCatalogWindow, StorageBackupHistorySection};
use hubuum_storage_memory::MemoryStorage;
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let count = args
        .next()
        .map(|value| value.parse::<usize>())
        .transpose()?
        .unwrap_or(MAX_RECORDS);
    if !(1..=MAX_RECORDS).contains(&count) {
        return Err(format!("Record count must be between 1 and {MAX_RECORDS}").into());
    }
    let window_versions = args
        .next()
        .map(|value| value.parse::<usize>())
        .transpose()?
        .unwrap_or(1);
    if !(1..=count).contains(&window_versions) || args.next().is_some() {
        return Err(format!("Expected a timeline window of 1..={count} versions").into());
    }
    let store = MemoryStorage::new();
    let destination = Destination::new(DestinationId::generate(), "history-diagnostic")?;
    store.register_destination(&destination).await?;
    let scope = SegmentScope::new(
        StorageBackupHistorySection::ObjectHistory,
        ResourceIdentity::generate(),
    );
    let sample_resource = ResourceIdentity::generate();
    let expected: Vec<_> = (0..window_versions)
        .map(|_| VersionIdentity::generate())
        .collect();
    let sample_version = expected[window_versions / 2];
    let first = count / 2 - window_versions / 2;
    let versions = expected.clone();
    let row_scope = scope.clone();
    let window_start: DateTime<Utc> = DateTime::from_timestamp(1_000, 0).unwrap();
    let width = Duration::seconds(1_000);
    let sample_at = window_start + width * (window_versions / 2) as i32;
    let records = (0..count).map(move |position| {
        let (resource, version, from) = match position.checked_sub(first) {
            Some(i) if i < versions.len() => (
                sample_resource,
                versions[i],
                window_start + width * i as i32,
            ),
            _ => (
                ResourceIdentity::generate(),
                VersionIdentity::generate(),
                window_start,
            ),
        };
        SegmentRecord::new(
            row_scope.clone(),
            VersionInterval::new(resource, version, from, from + width).unwrap(),
            json!({"data": "x".repeat(4096)}),
        )
    });
    let segment = HistorySegment::stage(
        &store,
        ArtifactIdentity::new(destination.id()),
        scope,
        records,
    )
    .await?;
    let mut exact_budget = ByteLimit::new(SEGMENT_BYTES).start();
    let exact = segment
        .exact(&store, sample_resource, sample_version, &mut exact_budget)
        .await?
        .ok_or("Missing exact record")?;
    let mut as_of_budget = ByteLimit::new(SEGMENT_BYTES).start();
    let as_of = segment
        .as_of(&store, sample_resource, sample_at, &mut as_of_budget)
        .await?
        .ok_or("Missing as-of record")?;
    if exact != as_of {
        return Err("Exact/as-of records disagree".into());
    }
    let reference = store.publish(segment.proof()).await?;
    let block_bytes = segment.proof().manifest().block_bytes();
    let segment_bytes = segment.proof().manifest().byte_size();
    let manifest_bytes = segment.proof().manifest().encoded_len();
    drop(segment);
    let mut cold_exact_budget = ByteLimit::new(SEGMENT_BYTES).start();
    let reader = RetainedHistorySegment::open(&store, &reference, &mut cold_exact_budget).await?;
    let cold_open_bytes = cold_exact_budget.used();
    let cold_exact = reader
        .exact(
            &store,
            sample_resource,
            sample_version,
            &mut cold_exact_budget,
        )
        .await?;
    drop(reader);
    let mut cold_as_of_budget = ByteLimit::new(SEGMENT_BYTES).start();
    let reader = RetainedHistorySegment::open(&store, &reference, &mut cold_as_of_budget).await?;
    let cold_as_of = reader
        .as_of(&store, sample_resource, sample_at, &mut cold_as_of_budget)
        .await?;
    if cold_exact.as_ref() != Some(&exact) || cold_as_of.as_ref() != Some(&as_of) {
        return Err("Published and staged history lookups disagree".into());
    }
    let mut timeline_budget = SegmentTimelineBudget::default();
    let timeline =
        RetainedHistorySegment::open(&store, &reference, timeline_budget.reads()).await?;
    let window = HistoryArchiveCatalogWindow::new(
        sample_resource,
        window_start,
        window_start + width * window_versions as i32,
    )?;
    let rows = timeline
        .read_window(&store, window, &mut timeline_budget, |_| Ok(true))
        .await?;
    if !rows.iter().map(|row| row.interval().version()).eq(expected)
        || rows[window_versions / 2] != exact
    {
        return Err("Published timeline differs from the expected versions".into());
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "diagnostic_only": true,
            "records": reader.record_count(),
            "format_version": reader.format_version(),
            "block_bytes": block_bytes,
            "segment_bytes": segment_bytes,
            "index_bytes": reader.index_bytes(),
            "manifest_bytes": manifest_bytes,
            "result_bytes": serde_json::to_vec(&exact)?.len(),
            "exact_block_bytes": exact_budget.used(),
            "as_of_block_bytes": as_of_budget.used(),
            "timeline_candidates": timeline_budget.examined(),
            "timeline_retained_frame_bytes": timeline_budget.retained_bytes(),
            "cold_timeline_total_bytes": timeline_budget.reads().used(),
            "cold_open_bytes": cold_open_bytes,
            "cold_exact_total_bytes": cold_exact_budget.used(),
            "cold_as_of_total_bytes": cold_as_of_budget.used(),
            "unqualified": ["production RSS", "durable catalog/index recovery", "authorization and dependency coverage", "task snapshots and source retirement"]
        }))?
    );
    Ok(())
}
