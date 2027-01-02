use super::super::fixture::ArchiveLayout;
use std::collections::BTreeMap;
use std::path::Path;

use hubuum_storage_core::StorageRecordIdentity;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use uuid::Builder;

use super::*;

mod admission;
#[cfg(unix)]
mod owned;
mod whole;

fn identity(record: &SegmentRecord) -> StorageRecordIdentity {
    StorageRecordIdentity::new(record.interval.resource(), record.interval.version())
}

#[rstest]
#[case::empty(0)]
#[case::repeated(1)]
#[case::over_limit(2)]
fn rewrite_selection_refuses_invalid_members(#[case] case: u8) {
    let id = StorageRecordIdentity::new(ResourceIdentity::generate(), VersionIdentity::generate());
    let members = match case {
        0 => vec![],
        1 => vec![id, id],
        _ => (0..=1000).map(|_| id.next_version()).collect(),
    };
    assert!(SegmentRewriteSelection::new(members).is_err());
}

#[rstest]
#[case::replacement_excludes_selected(0)]
#[case::survivor_preserves_record(1)]
#[case::source_stays_readable(2)]
#[case::replacement_is_unpublished(3)]
#[case::dependency_batch_preserves_survivor(4)]
#[tokio::test]
async fn mixed_segment_stages_verified_survivors(#[case] case: u8) {
    let scope = scope();
    let resource = ResourceIdentity::generate();
    let target = record(scope.clone(), resource, 1, 2);
    let mut survivor = record(scope.clone(), resource, 2, 3)
        .with_dependencies(vec![VersionIdentity::generate()])
        .unwrap();
    survivor.payload = json!({"multi_block": "s".repeat(2 * BLOCK_BYTES as usize)});
    let selection = SegmentRewriteSelection::new([identity(&target)]).unwrap();
    let records = vec![target.clone(), survivor.clone()];
    let (store, source) = if case == 4 {
        let (store, identity) = staging_store().await;
        let source = ArchiveLayout::DependencyBatch
            .stage(&store, identity, scope, records)
            .await;
        (store, source)
    } else {
        fixture(records, scope).await.unwrap()
    };
    let reference = store.publish(source.proof()).await.unwrap();
    let reference: ArtifactReference =
        serde_json::from_slice(&serde_json::to_vec(&reference).unwrap()).unwrap();
    let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
    let retained = RetainedHistorySegment::open(&store, &reference, &mut budget)
        .await
        .unwrap();
    let output = retained
        .rewrite_into(
            &store,
            &store,
            ArtifactIdentity::new(reference.identity().destination()),
            &selection,
            &mut budget,
        )
        .await
        .unwrap();
    let segment = output.segment();
    assert_eq!(segment.proof().manifest().block_bytes(), BLOCK_BYTES);
    match case {
        0 => assert_eq!(
            segment
                .exact(&store, resource, target.interval.version, &mut budget)
                .await
                .unwrap(),
            None
        ),
        1 | 4 => assert_eq!(
            segment
                .exact(&store, resource, survivor.interval.version, &mut budget)
                .await
                .unwrap(),
            Some(survivor)
        ),
        2 => assert_eq!(
            retained
                .exact(&store, resource, target.interval.version, &mut budget)
                .await
                .unwrap(),
            Some(target)
        ),
        _ => assert!(
            store
                .published_manifest(&segment.proof().reference())
                .await
                .is_err()
        ),
    }
}

#[rstest]
#[case::stale_shortened_version(0)]
#[case::dependent_survivor(1)]
#[case::wrong_resource(2)]
#[case::read_budget(3)]
#[case::all_selected(4)]
#[tokio::test]
async fn failed_rewrite_preserves_published_source(#[case] case: u8) {
    let scope = scope();
    let resource = ResourceIdentity::generate();
    let target = record(scope.clone(), resource, 1, 2);
    let mut survivor = record(scope.clone(), resource, 2, 3);
    let mut members = vec![identity(&target)];
    match case {
        0 => {
            let mut bytes = *target.interval.version.as_bytes();
            bytes[15] ^= 1;
            members[0] =
                StorageRecordIdentity::new(resource, VersionIdentity::from_bytes(bytes).unwrap());
        }
        1 => {
            survivor = survivor
                .with_dependencies(vec![target.interval.version])
                .unwrap()
        }
        2 => {
            members[0] =
                StorageRecordIdentity::new(ResourceIdentity::generate(), target.interval.version)
        }
        4 => members.push(identity(&survivor)),
        _ => {}
    }
    let selection = SegmentRewriteSelection::new(members).unwrap();
    let (store, source) = fixture(vec![target.clone(), survivor], scope)
        .await
        .unwrap();
    let reference = store.publish(source.proof()).await.unwrap();
    let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
    let retained = RetainedHistorySegment::open(&store, &reference, &mut budget)
        .await
        .unwrap();
    let mut scan = ByteLimit::new(if case == 3 { 0 } else { SEGMENT_BYTES }).start();
    let result = retained
        .rewrite_into(
            &store,
            &store,
            ArtifactIdentity::new(reference.identity().destination()),
            &selection,
            &mut scan,
        )
        .await;
    match case {
        3 => assert!(matches!(result, Err(ArtifactError::Limit(_)))),
        4 => assert!(matches!(result, Err(ArtifactError::Invalid(_)))),
        _ => assert!(matches!(result, Err(ArtifactError::Conflict(_)))),
    }
    assert_eq!(
        retained
            .exact(&store, resource, target.interval.version, &mut budget)
            .await
            .unwrap(),
        Some(target)
    );
}

#[rstest]
#[case::mixed(false)]
#[case::whole(true)]
#[tokio::test]
async fn a_rewrite_checks_corruption_even_in_a_frame_selected_for_omission(#[case] whole: bool) {
    let scope = scope();
    let target = record(scope.clone(), ResourceIdentity::generate(), 1, 2);
    let selection = SegmentRewriteSelection::new([identity(&target)]).unwrap();
    let mut records = vec![target];
    if !whole {
        records.push(record(scope.clone(), ResourceIdentity::generate(), 1, 2));
    }
    let (store, original) = fixture(records, scope).await.unwrap();
    let mut bytes = staged_bytes(&store, &original).await;
    // Keep the authenticated artifact and its retained index internally valid
    // while making the first JSON frame undecodable.
    bytes[original.reader.entries[0].offset as usize + 4] = b'!';
    let (store, proof) = verified_bytes(&bytes, BLOCK_BYTES).await;
    let reference = store.publish(&proof).await.unwrap();
    let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
    let retained = RetainedHistorySegment::open(&store, &reference, &mut budget)
        .await
        .unwrap();
    let result = if whole {
        retained
            .verify_fully_selected(&store, &selection, &mut budget)
            .await
            .map(|_| ())
    } else {
        retained
            .rewrite_into(
                &store,
                &store,
                ArtifactIdentity::new(reference.identity().destination()),
                &selection,
                &mut budget,
            )
            .await
            .map(|_| ())
    };
    assert!(matches!(result, Err(ArtifactError::Corrupt(_))));
}

#[rstest]
#[case::mixed(false)]
#[case::whole(true)]
#[tokio::test]
async fn selected_frame_budget_is_enforced_before_source_payload_io(#[case] whole: bool) {
    let scope = scope();
    let mut rows: Vec<_> = (0..5)
        .map(|_| {
            let mut row = record(scope.clone(), ResourceIdentity::generate(), 1, 2);
            row.payload = json!("x".repeat(3_500_000));
            row
        })
        .collect();
    let selection = SegmentRewriteSelection::new(rows.iter().map(identity)).unwrap();
    if !whole {
        rows.push(record(scope.clone(), ResourceIdentity::generate(), 1, 2));
    }
    let (store, source) = fixture(rows, scope).await.unwrap();
    let reference = store.publish(source.proof()).await.unwrap();
    let retained = RetainedHistorySegment::open(
        &store,
        &reference,
        &mut ByteLimit::new(SEGMENT_BYTES).start(),
    )
    .await
    .unwrap();
    let mut scan = ByteLimit::new(SEGMENT_BYTES).start();
    let result = if whole {
        retained
            .verify_fully_selected(&store, &selection, &mut scan)
            .await
            .map(|_| ())
    } else {
        retained
            .rewrite_into(
                &store,
                &store,
                ArtifactIdentity::new(reference.identity().destination()),
                &selection,
                &mut scan,
            )
            .await
            .map(|_| ())
    };
    assert!(matches!(result, Err(ArtifactError::Limit(_))));
    assert_eq!(scan.used(), 0);
}

#[rstest]
#[case::empty(|_| vec![])]
#[case::absent_member(|id: StorageRecordIdentity| vec![id.next_version()])]
#[case::wrong_resource(|id: StorageRecordIdentity| vec![StorageRecordIdentity::new(ResourceIdentity::generate(), id.version())])]
#[case::duplicate_member(|id| vec![id, id])]
fn source_projection_rejects_invalid_members(
    #[case] members: fn(StorageRecordIdentity) -> Vec<StorageRecordIdentity>,
) {
    let target =
        StorageRecordIdentity::new(ResourceIdentity::generate(), VersionIdentity::generate());
    let batch = SegmentRewriteSelection::new([target]).unwrap();
    assert!(matches!(
        batch.for_source(members(target)),
        Err(ArtifactError::Invalid(_))
    ));
}

enum OtherSegmentContents {
    Independent,
    Dependent,
    ContainsUnexpectedTarget,
}

#[rstest]
#[case::independent(OtherSegmentContents::Independent)]
#[case::dependent(OtherSegmentContents::Dependent)]
#[case::unexpected_selected_frame(OtherSegmentContents::ContainsUnexpectedTarget)]
#[tokio::test]
async fn other_published_segments_check_the_entire_rewrite_batch(
    #[case] contents: OtherSegmentContents,
    #[values(true, false)] mixed: bool,
) {
    let scope = scope();
    let resource = ResourceIdentity::generate();
    let other = record(scope.clone(), resource, 0, 1);
    let local = record(scope.clone(), resource, 1, 2);
    let mut survivor = record(scope.clone(), resource, 2, 3);
    if matches!(contents, OtherSegmentContents::Dependent) {
        survivor = survivor
            .with_dependencies(vec![other.interval.version])
            .unwrap();
    }
    let mut other_records = vec![other.clone()];
    if !mixed {
        other_records.push(local.clone());
    }
    let (store, first) = fixture(other_records, scope.clone()).await.unwrap();
    let first_ref = store.publish(first.proof()).await.unwrap();
    let mut records = vec![survivor.clone()];
    if mixed {
        records.push(local.clone());
    }
    if matches!(contents, OtherSegmentContents::ContainsUnexpectedTarget) {
        records.push(other.clone());
    }
    let second = HistorySegment::stage(
        &store,
        ArtifactIdentity::new(first_ref.identity().destination()),
        scope,
        records,
    )
    .await
    .unwrap();
    let reference = store.publish(second.proof()).await.unwrap();
    let mut budget = ByteLimit::new(SEGMENT_BYTES).start();
    let retained = RetainedHistorySegment::open(&store, &reference, &mut budget)
        .await
        .unwrap();
    let batch = SegmentRewriteSelection::new([identity(&other), identity(&local)]).unwrap();
    let result = if mixed {
        let selection = batch.for_source([identity(&local)]).unwrap();
        retained
            .rewrite_into(
                &store,
                &store,
                ArtifactIdentity::new(reference.identity().destination()),
                &selection,
                &mut budget,
            )
            .await
            .map(|_| ())
    } else {
        retained
            .verify_unaffected_by_rewrite(&store, &batch, &mut budget)
            .await
    };
    if matches!(contents, OtherSegmentContents::Independent) {
        result.unwrap();
    } else {
        assert!(matches!(result, Err(ArtifactError::Conflict(_))));
    }
    assert_eq!(
        retained
            .exact(&store, resource, survivor.interval.version, &mut budget)
            .await
            .unwrap(),
        Some(survivor)
    );
}

#[tokio::test]
async fn an_unaffected_segment_needs_budget_to_read_its_dependency_frames() {
    let scope = scope();
    let survivor = record(scope.clone(), ResourceIdentity::generate(), 0, 1);
    let batch = SegmentRewriteSelection::new([identity(&survivor).next_version()]).unwrap();
    let (store, segment) = fixture(vec![survivor], scope).await.unwrap();
    let reference = store.publish(segment.proof()).await.unwrap();
    let source = RetainedHistorySegment::open(
        &store,
        &reference,
        &mut ByteLimit::new(SEGMENT_BYTES).start(),
    )
    .await
    .unwrap();
    let result = source
        .verify_unaffected_by_rewrite(&store, &batch, &mut ByteLimit::new(0).start())
        .await;
    assert!(matches!(result, Err(ArtifactError::Limit(_))));
}

fn profile_class(object: usize) -> usize {
    let group = object / 100;
    let within = object % 100;
    if within < 60 {
        (group * 60 + within) % 8
    } else {
        8 + (group * 40 + within - 60) % 120
    }
}

/// Local data-path diagnostic for P8. The named deployment has separate
/// process, database, retention and recovery requirements.
#[rstest]
#[case::ten_thousand(10_000)]
#[case::hundred_thousand(100_000)]
#[tokio::test]
#[ignore = "archive-exact-v1 local subset-rewrite traffic diagnostic"]
async fn one_percent_subset_rewrite_traffic(#[case] versions: usize) {
    measure_subset_rewrite(
        &MemoryStorage::new(),
        None,
        versions,
        ArchiveLayout::Default,
        rand::random(),
    )
    .await;
}

#[cfg(unix)]
#[rstest]
#[case::ten_thousand(10_000)]
#[case::hundred_thousand(100_000)]
#[tokio::test]
#[ignore = "archive-exact-v1 durable filesystem subset-rewrite traffic diagnostic"]
async fn filesystem_subset_rewrite_traffic(#[case] versions: usize) {
    measure_filesystem_rewrite(versions, ArchiveLayout::Default, rand::random()).await;
}

#[cfg(unix)]
#[rstest]
#[case::ten_thousand(10_000)]
#[case::hundred_thousand(100_000)]
#[tokio::test]
#[ignore = "paired archive-exact-v1 filesystem subset-rewrite diagnostic"]
async fn filesystem_dependency_rewrite_traffic(#[case] versions: usize) {
    for layout in [ArchiveLayout::Default, ArchiveLayout::DependencyBatch] {
        measure_filesystem_rewrite(versions, layout, 514).await;
    }
}

#[cfg(unix)]
async fn measure_filesystem_rewrite(versions: usize, layout: ArchiveLayout, seed: u64) {
    let root = owned::PrivateRoot::new();
    let store = hubuum_artifacts::FilesystemArtifactStore::open(&root)
        .await
        .unwrap();
    measure_subset_rewrite(&store, Some(root.as_ref()), versions, layout, seed).await;
}

fn regular_files(root: &Path) -> usize {
    std::fs::read_dir(root)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                regular_files(&entry.path())
            } else {
                assert!(kind.is_file());
                1
            }
        })
        .sum()
}

// Partition the offline input before staging. Leave room for the entire
// permitted v3 index so block sizes or index compression cannot change the cut.
fn source_batches<'a>(
    scope: &SegmentScope,
    layout: ArchiveLayout,
    mut remaining: &'a [usize],
    make_record: impl Fn(usize) -> SegmentRecord,
) -> impl Iterator<Item = (&'a [usize], Vec<SegmentRecord>)> {
    let (limit, bytes) = match layout {
        ArchiveLayout::Default => (MAX_RECORDS, SEGMENT_BYTES),
        ArchiveLayout::DependencyBatch => (HISTORY_ARCHIVE_BATCH_ROWS, HISTORY_ARCHIVE_BATCH_BYTES),
        ArchiveLayout::SingleBlock => panic!("single-block probes do not support rewrite batching"),
    };
    let format = SegmentFormat::CompressedIndex;
    let overhead =
        segment_header(scope, format).unwrap().len() + format.max_index_bytes() + MARKER_BYTES;
    std::iter::from_fn(move || {
        if remaining.is_empty() {
            return None;
        }
        let mut frames = ByteLimit::new(bytes - overhead).start();
        let mut rows = Vec::new();
        for &ordinal in remaining.iter().take(limit) {
            let row = make_record(ordinal);
            let encoded = encode(&row, ROW_BYTES - 4).unwrap();
            if frames.consume(encoded.len() + 4).is_err() {
                break;
            }
            rows.push(row);
        }
        assert!(!rows.is_empty(), "one valid row must fit a fresh segment");
        let (selected, rest) = remaining.split_at(rows.len());
        remaining = rest;
        Some((selected, rows))
    })
}

#[test]
fn dependency_source_resumes_at_the_first_deferred_frame() {
    let scope = scope();
    let ordinals = [0, 1, 2, 3];
    let groups: Vec<_> = source_batches(&scope, ArchiveLayout::DependencyBatch, &ordinals, |i| {
        let mut row = record(scope.clone(), ResourceIdentity::generate(), 0, 1);
        // Four frames fit 16 MiB alone, but leave no room for a full v3 index.
        row.payload = json!({"ordinal": i, "value": "x".repeat(15 * 1024 * 1024 / 4)});
        row
    })
    .map(|(indices, rows)| {
        assert!(
            rows.iter()
                .zip(indices)
                .all(|(row, &i)| row.payload()["ordinal"] == i)
        );
        indices
    })
    .collect();
    assert_eq!(groups, [&ordinals[..3], &ordinals[3..]]);
}

async fn measure_subset_rewrite(
    store: &dyn ArtifactStore,
    root: Option<&Path>,
    versions: usize,
    layout: ArchiveLayout,
    seed: u64,
) {
    let backend = if root.is_some() {
        "filesystem"
    } else {
        "memory"
    };
    let destination =
        Destination::new(DestinationId::generate(), "history-subset-rewrite").unwrap();
    store.register_destination(&destination).await.unwrap();
    let registered_files = root.map(regular_files).unwrap_or_default();
    // Generate logical identities before partitioning. The two layouts must
    // carry identical version prefixes, intervals, payloads and selections.
    let mut rng = StdRng::seed_from_u64(seed);
    let mut uuid = || {
        Builder::from_random_bytes(rng.random())
            .into_uuid()
            .into_bytes()
    };
    let objects: Vec<_> = (0..10_000)
        .map(|_| ResourceIdentity::from_bytes(uuid()).unwrap())
        .collect();
    let ids: Vec<_> = (0..versions)
        .map(|ordinal| {
            StorageRecordIdentity::new(
                objects[ordinal % objects.len()],
                VersionIdentity::from_bytes(uuid()).unwrap(),
            )
        })
        .collect();
    // Rotate targets across classes and both payload sizes. All touched sources
    // see the same complete batch, including versions in other collections.
    let targets_by_ordinal: BTreeMap<_, _> = (0..versions)
        .filter(|ordinal| ordinal % 100 == (ordinal / 100) % 100)
        .map(|ordinal| (ordinal, ids[ordinal]))
        .collect();
    let batch = SegmentRewriteSelection::new(targets_by_ordinal.values().copied()).unwrap();
    let mut collections: Vec<Vec<usize>> = vec![Vec::new(); 32];
    for ordinal in 0..versions {
        let object = ordinal % objects.len();
        let class = profile_class(object);
        collections[class / 4].push(ordinal);
    }
    let mut touched = 0;
    let mut removed = 0;
    let mut total_segments = 0;
    let mut source_stored_bytes = 0;
    let mut unaffected_read_bytes = 0;
    struct Input<'a> {
        collection: usize,
        part: usize,
        ordinals: &'a [usize],
        rows: Vec<SegmentRecord>,
        targets: Vec<StorageRecordIdentity>,
        retained: RetainedHistorySegment,
        source_read: ByteBudget,
    }
    let mut inputs = Vec::new();
    let mut admission = batch.start_admission();
    for (collection, ordinals) in collections.iter().enumerate() {
        let scope = SegmentScope::new(
            StorageBackupHistorySection::ObjectHistory,
            ResourceIdentity::from_bytes(uuid()).unwrap(),
        );
        let batches = source_batches(&scope, layout, ordinals, |ordinal| {
            let object = ordinal % objects.len();
            let revision = (ordinal / objects.len()) as i64;
            let size = if (object + 1).is_multiple_of(100) {
                64 * 1024
            } else {
                256
            };
            SegmentRecord::new(
                scope.clone(),
                VersionInterval::new(
                    objects[object],
                    ids[ordinal].version(),
                    at(revision),
                    at(revision + 1),
                )
                .unwrap(),
                json!({"class": profile_class(object), "object": object, "revision": revision, "data": "a".repeat(size)}),
            )
        });
        for (part, (ordinals, rows)) in batches.enumerate() {
            total_segments += 1;
            let targets: Vec<_> = ordinals
                .iter()
                .filter_map(|ordinal| targets_by_ordinal.get(ordinal).copied())
                .collect();
            let identity = ArtifactIdentity::new(destination.id());
            let source = layout
                .stage(store, identity, scope.clone(), rows.clone())
                .await;
            let manifest = source.proof().manifest();
            source_stored_bytes += manifest.stored_bytes();
            let reference = store.publish(source.proof()).await.unwrap();
            let mut source_read = ByteLimit::new(2 * SEGMENT_BYTES).start();
            let retained = RetainedHistorySegment::open(store, &reference, &mut source_read)
                .await
                .unwrap();
            // Smaller batches can leave entire segments outside the selection.
            // Their dependency checks still consume provider reads.
            if targets.is_empty() {
                retained
                    .verify_unaffected_by_rewrite(store, &batch, &mut source_read)
                    .await
                    .unwrap();
                unaffected_read_bytes += source_read.used() as u64;
                continue;
            }
            touched += 1;
            removed += targets.len();
            admission = admission
                .include(&retained, targets.iter().copied())
                .unwrap();
            inputs.push(Input {
                collection,
                part,
                ordinals,
                rows,
                targets,
                retained,
                source_read,
            });
        }
    }
    let admitted = admission.finish().unwrap();
    let published_files = root.map(regular_files).unwrap_or_default();
    let mut source_open_bytes = 0;
    let mut source_frame_scan_bytes = 0;
    let mut destination_written_bytes = 0;
    let mut destination_verification_bytes = 0;
    let mut max_source_plus_destination_bytes = 0;
    let mut touched_rows = 0;
    for Input {
        collection,
        part,
        ordinals,
        rows,
        targets,
        retained,
        mut source_read,
    } in inputs
    {
        let selection = admitted.for_source(&retained).unwrap();
        let open_bytes = source_read.used();
        let output = retained
            .rewrite_into(
                store,
                store,
                ArtifactIdentity::new(retained.manifest.identity().destination()),
                selection,
                &mut source_read,
            )
            .await
            .unwrap();
        let replacement = output.segment();
        let manifest = replacement.proof().manifest();
        assert_eq!(manifest.block_bytes(), BLOCK_BYTES);
        let written = manifest.stored_bytes();
        let combined = source_read.used() as u64 + written;
        assert!(combined <= 2 * SEGMENT_BYTES as u64);
        assert_eq!(replacement.record_count() + targets.len(), rows.len());
        touched_rows += rows.len();
        source_open_bytes += open_bytes as u64;
        source_frame_scan_bytes += (source_read.used() - open_bytes) as u64;
        destination_written_bytes += written;
        destination_verification_bytes += output.verification_bytes();
        max_source_plus_destination_bytes = max_source_plus_destination_bytes.max(combined);
        println!(
            "SUBSET_REWRITE_SEGMENT {}",
            json!({
                "backend": backend, "versions": versions, "layout": layout.label(), "seed": seed,
                "collection": collection, "part": part, "rows": rows.len(),
                "removed": targets.len(), "source_open_bytes": open_bytes,
                "source_frame_scan_bytes": source_read.used() - open_bytes,
                "destination_written_bytes": written, "destination_verification_bytes": output.verification_bytes(),
                "source_plus_destination_bytes": combined,
            })
        );
        // Verify the published replacement independently of the counted rewrite.
        let published = store.publish(replacement.proof()).await.unwrap();
        let verified = RetainedHistorySegment::open(
            store,
            &published,
            &mut ByteLimit::new(SEGMENT_BYTES).start(),
        )
        .await
        .unwrap();
        for (row, &ordinal) in rows.into_iter().zip(ordinals) {
            let actual = verified
                .exact(
                    store,
                    row.interval.resource,
                    row.interval.version,
                    &mut ByteLimit::new(SEGMENT_BYTES).start(),
                )
                .await
                .unwrap();
            assert_eq!(
                actual,
                (!targets_by_ordinal.contains_key(&ordinal)).then_some(row)
            );
        }
    }
    assert_eq!(removed, versions / 100);
    let source_files = root.map(|_| published_files - registered_files);
    let replacement_files = root.map(|path| regular_files(path) - published_files);
    let source_plus_destination_bytes =
        source_open_bytes + source_frame_scan_bytes + destination_written_bytes;
    println!(
        "SUBSET_REWRITE_TOTAL {}",
        json!({
            "backend": backend, "versions": versions, "layout": layout.label(), "seed": seed,
            "segments": total_segments, "touched": touched, "rows": touched_rows, "removed": removed,
            "source_block_bytes": layout.block_bytes(), "destination_block_bytes": BLOCK_BYTES,
            "source_files": source_files, "replacement_files": replacement_files,
            "source_stored_bytes": source_stored_bytes, "source_open_bytes": source_open_bytes,
            "source_frame_scan_bytes": source_frame_scan_bytes, "unaffected_read_bytes": unaffected_read_bytes,
            "destination_written_bytes": destination_written_bytes, "destination_verification_bytes": destination_verification_bytes,
            "source_plus_destination_bytes": source_plus_destination_bytes,
            "max_source_plus_destination_bytes": max_source_plus_destination_bytes,
            "total_provider_bytes": source_plus_destination_bytes + destination_verification_bytes + unaffected_read_bytes,
        })
    );
}
