//! Offline P2 traffic for a known graph of immutable pins, outside the collection API.
use std::collections::btree_map::Entry;

use hubuum_storage_core::StorageBackupHistorySection::{
    ClassHistory, ClassSchemaHistory, ObjectHistory, ObjectRelationHistory,
};

use super::*;

struct Fixture {
    store: MemoryStorage,
    publications: BTreeMap<StorageBackupHistorySection, ArtifactReference>,
    expected: BTreeMap<VersionIdentity, SegmentRecord>,
    object: VersionIdentity,
    large_object: VersionIdentity,
    relation: VersionIdentity,
}

struct Traffic {
    segments: usize,
    frames: usize,
    open_bytes: usize,
    root_bytes: usize,
    dependency_bytes: usize,
}

impl Fixture {
    async fn publish(count: usize) -> Self {
        let store = MemoryStorage::new();
        let destination = Destination::new(DestinationId::generate(), "history-p2").unwrap();
        store.register_destination(&destination).await.unwrap();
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

        let mut publications = BTreeMap::new();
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
                rows[0].interval.resource = expected[&schema].interval.resource;
            }
            for row in expected.values().filter(|row| row.scope == scope) {
                let index = if row.interval.version == large_object {
                    count - 1
                } else {
                    count / 2
                };
                rows[index] = row.clone();
            }
            let segment =
                HistorySegment::stage(&store, ArtifactIdentity::new(destination.id()), scope, rows)
                    .await
                    .unwrap();
            publications.insert(family, store.publish(segment.proof()).await.unwrap());
        }
        Self {
            store,
            publications,
            expected,
            object,
            large_object,
            relation,
        }
    }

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
            // This fixture publishes exactly one segment per family in one collection.
            let family = expected.scope.family;
            let resource = expected.interval.resource;
            let format = SegmentFormat::CompressedIndex as u16;
            let row = match readers.entry(family) {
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
                    let reference = self
                        .publications
                        .get(&family)
                        .ok_or(ArtifactError::NotFound)?;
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

#[tokio::test]
async fn relation_reads_both_endpoints_and_their_shared_class_and_schema_once() {
    let fixture = Fixture::publish(8).await;
    let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
    let traffic = fixture
        .measure(
            fixture.relation,
            HistoryArchivePoint::AsOf { at: at(10) },
            &mut budget,
        )
        .await
        .unwrap();
    assert_eq!((traffic.segments, traffic.frames), (4, 5));
    assert!(traffic.dependency_bytes > 64 * 1024);
}

#[tokio::test]
async fn missing_transitive_pin_prevents_a_complete_measurement() {
    let mut fixture = Fixture::publish(8).await;
    fixture.publications.remove(&ClassSchemaHistory);
    let version = fixture.object;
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
    let fixture = Fixture::publish(8).await;
    // After a successful root read the next manifest envelope no longer fits.
    let mut budget =
        ByteLimit::new(ArtifactLimits::format_ceiling().manifest_bytes() as usize).start();
    let version = fixture.object;
    let result = fixture
        .measure(version, HistoryArchivePoint::Exact { version }, &mut budget)
        .await;
    assert!(budget.used() > 0);
    assert!(matches!(result, Err(ArtifactError::Limit(_))));
}

#[tokio::test]
#[ignore = "local P2 cold segment and cross-family dependency traffic diagnostic"]
async fn archive_dependency_read_traffic() {
    let fixture = Fixture::publish(MAX_RECORDS).await;
    for version in [fixture.object, fixture.large_object, fixture.relation] {
        let root = &fixture.expected[&version];
        let payload_bytes = serde_json::to_vec(root.payload()).unwrap().len();
        for (kind, point, factor, slack) in [
            (
                "exact",
                HistoryArchivePoint::Exact { version },
                8,
                1024 * 1024,
            ),
            (
                "as_of",
                HistoryArchivePoint::AsOf {
                    at: root.interval.valid_from,
                },
                16,
                2 * 1024 * 1024,
            ),
        ] {
            let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
            let traffic = fixture.measure(version, point, &mut budget).await.unwrap();
            let allowance = (payload_bytes * factor + slack).min(payload_bytes + 2 * slack);
            println!(
                "ARCHIVE_DEPENDENCY_READ {}",
                json!({
                    "family": root.scope.family, "lookup": kind, "payload_bytes": payload_bytes,
                    "segments": traffic.segments, "frames": traffic.frames,
                    "open_bytes": traffic.open_bytes,
                    "root_bytes": traffic.root_bytes, "dependency_bytes": traffic.dependency_bytes,
                    "total_bytes": budget.used(), "p2_allowance_bytes": allowance,
                    "within_allowance": budget.used() <= allowance,
                })
            );
        }
    }
}
