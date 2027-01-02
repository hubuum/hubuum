//! Offline P2 traffic for a known graph of immutable pins, outside the collection API.
use std::collections::btree_map::Entry;
use std::sync::Arc;

use hubuum_storage_core::StorageBackupHistorySection::{
    ClassHistory, ClassSchemaHistory, ObjectHistory, ObjectRelationHistory,
};
use tokio::sync::Barrier;
use tokio::task::JoinSet;

use super::*;

struct Graph {
    families: Vec<(SegmentScope, Vec<SegmentRecord>)>,
    expected: BTreeMap<VersionIdentity, SegmentRecord>,
    object: VersionIdentity,
    large_object: VersionIdentity,
    relation: VersionIdentity,
}

#[derive(Clone, Copy, Debug)]
enum Layout {
    Whole,
    Batch64,
    Batch32,
    Batch16,
}

#[derive(Default)]
struct Footprint {
    segments: usize,
    index_bytes: usize,
    manifest_bytes: usize,
    stored_bytes: u64,
}

struct Fixture {
    expected: BTreeMap<VersionIdentity, SegmentRecord>,
    store: MemoryStorage,
    publications: BTreeMap<VersionIdentity, ArtifactReference>,
    footprint: Footprint,
}

struct Traffic {
    segments: usize,
    frames: usize,
    open_bytes: usize,
    root_bytes: usize,
    dependency_bytes: usize,
}

impl Graph {
    fn new(count: usize, small_position: usize, large_position: usize) -> Self {
        let collection = ResourceIdentity::generate();
        let mut expected = BTreeMap::new();
        let mut pin = |family, size, dependencies| {
            // A class keeps its original schema pin even after the schema changes.
            let (start, end) = match family {
                ClassSchemaHistory => (1, 10),
                ClassHistory => (5, 20),
                _ => (10, 20),
            };
            let mut row = record(
                SegmentScope::new(family, collection),
                ResourceIdentity::generate(),
                start,
                end,
            )
            .with_dependencies(dependencies)
            .unwrap();
            row.payload = json!({"data": "x".repeat(size)});
            let version = row.interval.version;
            expected.insert(version, row);
            version
        };
        let schema = pin(ClassSchemaHistory, 256, vec![]);
        let class = pin(ClassHistory, 256, vec![schema]);
        let object = pin(ObjectHistory, 256, vec![class]);
        let large_object = pin(ObjectHistory, 64 * 1024, vec![class]);
        let relation = pin(ObjectRelationHistory, 256, vec![object, large_object]);

        let mut families = Vec::new();
        for family in [
            ClassSchemaHistory,
            ClassHistory,
            ObjectHistory,
            ObjectRelationHistory,
        ] {
            let scope = SegmentScope::new(family, collection);
            let mut rows: Vec<_> = (0..count)
                .map(|i| {
                    let mut row = record(scope.clone(), ResourceIdentity::generate(), 10, 20);
                    let size = if (i + 1).is_multiple_of(100) {
                        64 * 1024
                    } else {
                        256
                    };
                    row.payload = json!({"data": "x".repeat(size)});
                    row
                })
                .collect();
            if family == ClassSchemaHistory {
                // Looking up the schema as of the root would return this different version.
                // Keep the successor next to an interior pin, even after splitting.
                let successor = if small_position.is_multiple_of(HISTORY_ARCHIVE_BATCH_ROWS) {
                    0
                } else {
                    small_position - 1
                };
                rows[successor].interval.resource = expected[&schema].interval.resource;
            }
            for row in expected.values().filter(|row| row.scope == scope) {
                let index = if row.interval.version == large_object {
                    large_position
                } else {
                    small_position
                };
                rows[index] = row.clone();
            }
            families.push((scope, rows));
        }
        Self {
            families,
            expected,
            object,
            large_object,
            relation,
        }
    }

    async fn publish(&self, layout: Layout) -> Fixture {
        let store = MemoryStorage::new();
        let destination = Destination::new(DestinationId::generate(), "history-p2").unwrap();
        store.register_destination(&destination).await.unwrap();
        let mut publications = BTreeMap::new();
        let mut footprint = Footprint::default();
        let rows_per_segment = match layout {
            Layout::Whole => MAX_RECORDS,
            Layout::Batch64 | Layout::Batch32 | Layout::Batch16 => HISTORY_ARCHIVE_BATCH_ROWS,
        };
        for (scope, rows) in &self.families {
            for batch in rows.chunks(rows_per_segment) {
                let identity = ArtifactIdentity::new(destination.id());
                let segment = match layout {
                    Layout::Whole | Layout::Batch64 => {
                        HistorySegment::stage(&store, identity, scope.clone(), batch.to_vec()).await
                    }
                    Layout::Batch32 => {
                        let limits = ArtifactLimits::builder()
                            .block_bytes(32 * 1024)
                            .artifact_bytes(HISTORY_ARCHIVE_BATCH_BYTES as u64)
                            .build()
                            .unwrap();
                        HistorySegment::stage_with_limits(
                            &store,
                            identity,
                            scope.clone(),
                            batch.to_vec(),
                            limits,
                            IndexPolicy::Fresh,
                        )
                        .await
                    }
                    Layout::Batch16 => {
                        HistorySegment::stage_dependency_batch(
                            &store,
                            identity,
                            scope.clone(),
                            batch.to_vec(),
                        )
                        .await
                    }
                }
                .unwrap();
                let manifest = segment.proof().manifest();
                footprint.segments += 1;
                footprint.index_bytes += segment.index_bytes();
                footprint.manifest_bytes += manifest.encoded_len();
                footprint.stored_bytes += manifest.stored_bytes();
                let reference = store.publish(segment.proof()).await.unwrap();
                // Capture only the selected pins, from their actual publication.
                for row in batch {
                    let version = row.interval.version;
                    if self.expected.contains_key(&version) {
                        assert!(publications.insert(version, reference.clone()).is_none());
                    }
                }
            }
        }
        assert_eq!(publications.len(), self.expected.len());
        Fixture {
            expected: self.expected.clone(),
            store,
            publications,
            footprint,
        }
    }
}

impl Fixture {
    async fn measure(
        &self,
        root: VersionIdentity,
        point: HistoryArchivePoint,
        budget: &mut ByteBudget,
    ) -> ArtifactResult<Traffic> {
        let start = budget.used();
        let mut readers = BTreeMap::<_, RetainedHistorySegment>::new();
        let mut visited = BTreeSet::new();
        let mut pending = vec![(root, point)];
        let mut root_bytes = 0;
        let mut open_bytes = 0;
        while let Some((version, point)) = pending.pop() {
            if !visited.insert(version) {
                continue;
            }
            let expected = self.expected.get(&version).ok_or(ArtifactError::NotFound)?;
            // A family can span multiple segments. Even with a warm sibling,
            // resolve every full pin before consulting the per-query reader cache.
            let reference = self
                .publications
                .get(&version)
                .ok_or(ArtifactError::NotFound)?;
            let resource = expected.interval.resource;
            let format = SegmentFormat::CompressedIndex as u16;
            let row = match readers.entry(reference) {
                Entry::Occupied(entry) => {
                    let reader = entry.into_mut();
                    reader.require_format_and_scope(format, &expected.scope)?;
                    match point {
                        HistoryArchivePoint::Exact { version } => {
                            reader.exact(&self.store, resource, version, budget).await?
                        }
                        HistoryArchivePoint::AsOf { at } => {
                            reader.as_of(&self.store, resource, at, budget).await?
                        }
                    }
                }
                Entry::Vacant(entry) => {
                    let before = budget.used();
                    let first =
                        RetainedHistorySegment::open_for_lookup(&self.store, reference, budget)
                            .await?;
                    open_bytes += first.budget.used() - before;
                    let (reader, row) =
                        first.read(format, &expected.scope, resource, point).await?;
                    entry.insert(reader);
                    row
                }
            }
            .ok_or(ArtifactError::NotFound)?;
            assert_eq!(&row, expected);
            if version == root {
                root_bytes = budget.used() - start;
            }
            // Resolve the returned pins exactly, even for an as-of root.
            pending.extend(
                row.dependencies
                    .into_iter()
                    .map(|version| (version, HistoryArchivePoint::Exact { version })),
            );
        }
        Ok(Traffic {
            segments: readers.len(),
            frames: visited.len(),
            open_bytes,
            root_bytes,
            dependency_bytes: budget.used() - start - root_bytes,
        })
    }
}

#[rstest]
#[case::same_object_segment(8, 4)]
#[case::split_object_segments(HISTORY_ARCHIVE_BATCH_ROWS + 1, 5)]
#[tokio::test]
async fn relation_reads_both_endpoints_and_their_shared_class_and_schema_once(
    #[case] count: usize,
    #[case] segments: usize,
) {
    let graph = Graph::new(count, count / 2, count - 1);
    let fixture = graph.publish(Layout::Batch16).await;
    let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
    let traffic = fixture
        .measure(
            graph.relation,
            HistoryArchivePoint::AsOf { at: at(10) },
            &mut budget,
        )
        .await
        .unwrap();
    assert_eq!((traffic.segments, traffic.frames), (segments, 5));
    assert!(traffic.dependency_bytes > 64 * 1024);
}

#[tokio::test]
async fn missing_transitive_pin_prevents_a_complete_measurement() {
    let graph = Graph::new(8, 4, 7);
    let mut fixture = graph.publish(Layout::Whole).await;
    let class = graph.expected[&graph.object].dependencies[0];
    let schema = graph.expected[&class].dependencies[0];
    fixture.publications.remove(&schema);
    let version = graph.object;
    let result = fixture
        .measure(
            version,
            HistoryArchivePoint::Exact { version },
            &mut ByteLimit::new(SEGMENT_BYTES).start(),
        )
        .await;
    assert!(matches!(result, Err(ArtifactError::NotFound)));
}

#[tokio::test]
async fn dependency_open_uses_the_remaining_root_budget() {
    let graph = Graph::new(8, 4, 7);
    let fixture = graph.publish(Layout::Whole).await;
    // After a successful root read the next manifest envelope no longer fits.
    let mut budget =
        ByteLimit::new(ArtifactLimits::format_ceiling().manifest_bytes() as usize).start();
    let version = graph.object;
    let result = fixture
        .measure(version, HistoryArchivePoint::Exact { version }, &mut budget)
        .await;
    assert!(budget.used() > 0);
    assert!(matches!(result, Err(ArtifactError::Limit(_))));
}

#[tokio::test]
async fn a_sibling_segment_cannot_satisfy_a_missing_endpoint() {
    let graph = Graph::new(
        HISTORY_ARCHIVE_BATCH_ROWS + 1,
        4,
        HISTORY_ARCHIVE_BATCH_ROWS,
    );
    let mut fixture = graph.publish(Layout::Batch16).await;
    let sibling = fixture.publications[&graph.large_object].clone();
    fixture.publications.insert(graph.object, sibling);
    let result = fixture
        .measure(
            graph.relation,
            HistoryArchivePoint::Exact {
                version: graph.relation,
            },
            &mut ByteLimit::new(SEGMENT_BYTES).start(),
        )
        .await;
    assert!(matches!(result, Err(ArtifactError::NotFound)));
}

fn p2_allowance(payload_bytes: usize, point: &HistoryArchivePoint) -> usize {
    let (factor, slack) = match point {
        HistoryArchivePoint::Exact { .. } => (8, 1024 * 1024),
        HistoryArchivePoint::AsOf { .. } => (16, 2 * 1024 * 1024),
    };
    (payload_bytes * factor + slack).min(payload_bytes + 2 * slack)
}

// Keep the original graph and also move pins away from the edges where the
// header and index blocks could otherwise satisfy the first frame read.
#[tokio::test]
#[ignore = "local P2 cold segment and cross-family dependency traffic diagnostic"]
async fn archive_dependency_read_traffic() {
    for (placement, small, large) in [
        ("original", MAX_RECORDS / 2, MAX_RECORDS - 1),
        ("interior", 5_500, 8_499),
    ] {
        let graph = Graph::new(MAX_RECORDS, small, large);
        for layout in [
            Layout::Whole,
            Layout::Batch64,
            Layout::Batch32,
            Layout::Batch16,
        ] {
            let fixture = graph.publish(layout).await;
            let footprint = &fixture.footprint;
            println!(
                "ARCHIVE_DEPENDENCY_STORAGE {}",
                json!({
                    "placement": placement, "layout": format!("{layout:?}"),
                    "segments": footprint.segments, "index_bytes": footprint.index_bytes,
                    "manifest_bytes": footprint.manifest_bytes, "stored_bytes": footprint.stored_bytes,
                })
            );
            for version in [graph.object, graph.large_object, graph.relation] {
                let root = &graph.expected[&version];
                let payload_bytes = serde_json::to_vec(root.payload()).unwrap().len();
                for (kind, point) in [
                    ("exact", HistoryArchivePoint::Exact { version }),
                    (
                        "as_of",
                        HistoryArchivePoint::AsOf {
                            at: root.interval.valid_from,
                        },
                    ),
                ] {
                    let allowance = p2_allowance(payload_bytes, &point);
                    let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
                    let traffic = fixture.measure(version, point, &mut budget).await.unwrap();
                    println!(
                        "ARCHIVE_DEPENDENCY_READ {}",
                        json!({
                            "placement": placement, "layout": format!("{layout:?}"),
                            "family": root.scope.family, "lookup": kind, "payload_bytes": payload_bytes,
                            "segments": traffic.segments, "frames": traffic.frames,
                            "open_bytes": traffic.open_bytes,
                            "root_bytes": traffic.root_bytes, "dependency_bytes": traffic.dependency_bytes,
                            "total_bytes": budget.used(), "p2_allowance_bytes": allowance,
                            "within_allowance": budget.used() <= allowance,
                        })
                    );
                    if matches!(layout, Layout::Batch16) {
                        assert!(budget.used() <= allowance, "dependency traffic exceeded P2");
                    }
                }
            }
        }
    }
}

#[rstest]
#[case::whole(Layout::Whole)]
#[case::batch64(Layout::Batch64)]
#[case::batch32(Layout::Batch32)]
#[case::batch16(Layout::Batch16)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "local P2 concurrent relation reads and repeated cold traffic"]
async fn concurrent_dependency_reads(#[case] layout: Layout) {
    let graph = Graph::new(MAX_RECORDS, 5_500, 8_499);
    let version = graph.relation;
    let payload_bytes = serde_json::to_vec(graph.expected[&version].payload())
        .unwrap()
        .len();
    let allowance = p2_allowance(payload_bytes, &HistoryArchivePoint::Exact { version });
    let fixture = Arc::new(graph.publish(layout).await);
    drop(graph);
    let barrier = Arc::new(Barrier::new(4));
    let mut readers = JoinSet::new();
    for _ in 0..4 {
        let fixture = Arc::clone(&fixture);
        let barrier = Arc::clone(&barrier);
        readers.spawn(async move {
            let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
            let point = HistoryArchivePoint::Exact { version };
            barrier.wait().await;
            let first = fixture
                .measure(version, point.clone(), &mut budget)
                .await
                .unwrap();
            let initial = budget.used();
            // Simulate a lost result. Reopen every segment against the same task budget.
            let retry = fixture.measure(version, point, &mut budget).await.unwrap();
            assert_eq!((first.frames, retry.frames), (5, 5));
            assert_eq!(budget.used(), 2 * initial);
            initial
        });
    }
    let mut reads = Vec::new();
    while let Some(cost) = readers.join_next().await {
        reads.push(cost.unwrap());
    }
    assert_eq!(reads, [reads[0]; 4]);
    let per_task = 2 * reads[0];
    println!(
        "ARCHIVE_DEPENDENCY_CONCURRENT {}",
        json!({
            "layout": format!("{layout:?}"), "readers": reads.len(),
            "per_read_bytes": reads[0], "per_task_with_retry_bytes": per_task,
            "including_retries_bytes": per_task * reads.len(),
            "payload_bytes": payload_bytes, "p2_allowance_bytes": allowance,
            "within_allowance_with_retry": per_task <= allowance,
        })
    );
    if matches!(layout, Layout::Batch16) {
        assert!(
            per_task <= allowance,
            "cold retry exceeded the exact allowance"
        );
    }
}
