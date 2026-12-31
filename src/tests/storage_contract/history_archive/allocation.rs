//! Native catalog plus embedded index and manifest bytes for the same retained records.
use chrono::{DateTime, Duration};
use futures_util::{StreamExt, stream};
use hubuum_artifacts::{
    ArtifactIdentity, ArtifactManifest, ArtifactStore, Destination, DestinationId,
};
use hubuum_domain::{IdentityReference, ResourceIdentity, VersionIdentity};
use hubuum_storage_core::{
    HISTORY_ARCHIVE_BATCH_ROWS, HistoryArchiveCatalog, HistoryArchiveDescriptor, HistoryArchiveRow,
    StorageBackupHistorySection, StorageIdentityEvidence, StorageIdentitySubject,
    StorageRecordIdentity,
};
use hubuum_storage_memory::MemoryStorage;
use hubuum_storage_postgres::test_support::measure_archive_catalog_allocation;
use rstest::rstest;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::services::history::segments::{
    SegmentRecord, SegmentScope, VersionInterval, fixture::ArchiveLayout,
};

const LARGE_DESCRIPTION_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy)]
pub(super) enum DescriptionProfile {
    Repeated,
    LowCompression,
}

impl DescriptionProfile {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Repeated => "repeated",
            Self::LowCompression => "low_compression",
        }
    }

    /// One-based resource and revision, then zero-based chunk, all big-endian
    /// u64s. Concatenate lowercase SHA-256 hex digests up to the requested size.
    pub(super) fn description(self, resource: usize, revision: usize, size: usize) -> String {
        if matches!(self, Self::Repeated) {
            return "x".repeat(size);
        }
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut text = Vec::with_capacity(size.next_multiple_of(64));
        for chunk in 0..size.div_ceil(64) {
            let digest = Sha256::new()
                .chain_update((resource as u64).to_be_bytes())
                .chain_update((revision as u64).to_be_bytes())
                .chain_update((chunk as u64).to_be_bytes())
                .finalize();
            for byte in digest {
                text.push(HEX[usize::from(byte >> 4)]);
                text.push(HEX[usize::from(byte & 15)]);
            }
        }
        text.truncate(size);
        String::from_utf8(text).expect("hexadecimal ASCII")
    }
}

// Reuse identities across the two isolated stores. Materialize one resource
// at a time, regardless of the number of artifacts its catalog needs.
struct Resource {
    identity: ResourceIdentity,
    versions: Vec<VersionIdentity>,
    artifact: ArtifactIdentity,
}

#[derive(Default)]
struct RetainedFixture {
    record_bytes: u64,
    segment_bytes: u64,
    index_bytes: u64,
    manifest_bytes: u64,
    block_count: u64,
    large_descriptions: usize,
    record_digests: Vec<[u8; 32]>,
    single_artifacts: Vec<SegmentSample>,
}

struct SegmentSample {
    index_bytes: u64,
    blocks: u32,
    stream_digest: [u8; 32],
    manifest_digest: [u8; 32],
}

#[derive(Clone, Copy)]
enum CatalogWriter {
    Fresh(ArchiveLayout),
    LegacyLevel3,
}

impl CatalogWriter {
    fn layout(self) -> ArchiveLayout {
        match self {
            Self::Fresh(layout) => layout,
            Self::LegacyLevel3 => ArchiveLayout::Default,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Fresh(layout) => layout.label(),
            Self::LegacyLevel3 => "legacy_level3",
        }
    }
}

type ArtifactBlocks = (ArtifactManifest, Vec<Vec<u8>>);

struct Publication {
    catalog: HistoryArchiveCatalog,
    artifacts: Vec<ArtifactBlocks>,
    record_digest: [u8; 32],
    descriptions: Vec<String>,
    record_bytes: u64,
    index_bytes: u64,
}

impl Publication {
    async fn build(
        number: usize,
        input: &Resource,
        destination: &Destination,
        writer: CatalogWriter,
        profile: DescriptionProfile,
    ) -> Self {
        let store = MemoryStorage::new();
        store.register_destination(destination).await.unwrap();
        let resource = input.identity;
        let scope = SegmentScope::new(StorageBackupHistorySection::CollectionHistory, resource);
        let start = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let mut rows = Vec::with_capacity(input.versions.len());
        let mut records = Vec::with_capacity(input.versions.len());
        let mut record_bytes = 0;
        // Cover identities, intervals and complete descriptions independently
        // of segment boundaries, block layout or catalog location.
        let mut digest = Sha256::new();
        for (revision, &version) in input.versions.iter().enumerate() {
            let identity = StorageRecordIdentity::new(resource, version);
            let evidence = StorageIdentityEvidence::try_new(
                Some(StorageIdentitySubject::Resource {
                    identity: IdentityReference::Known { identity: resource },
                    version,
                }),
                Default::default(),
            )
            .unwrap();
            let from = start + Duration::seconds(revision as i64);
            let to = from + Duration::seconds(1);
            // The segment writer is uncompressed. These are the small/large
            // payload byte counts of the lifecycle overlay, applied to collection history.
            let size = if (revision + 1).is_multiple_of(100) {
                LARGE_DESCRIPTION_BYTES
            } else {
                256
            };
            let payload = json!({
                "id": number + 1,
                "name": format!("catalog-{number}"),
                "description": profile.description(number + 1, revision + 1, size),
                "parent_collection_id": null,
                "revision": revision + 1,
                "created_at": start,
                "updated_at": from,
                "logical_identity": evidence,
            });
            let row = HistoryArchiveRow::new(identity, from, Some(to), payload).unwrap();
            let record = SegmentRecord::new(
                scope.clone(),
                VersionInterval::new(resource, version, from, to).unwrap(),
                row.payload().clone(),
            );
            let bytes = serde_json::to_vec(&record).unwrap();
            record_bytes += bytes.len() as u64 + 4;
            digest.update((bytes.len() as u32).to_le_bytes());
            digest.update(bytes);
            rows.push(row);
            records.push(record);
        }
        let rows_per_segment = match writer.layout() {
            ArchiveLayout::Default | ArchiveLayout::SingleBlock => rows.len(),
            ArchiveLayout::DependencyBatch => HISTORY_ARCHIVE_BATCH_ROWS,
        };
        let mut catalog = HistoryArchiveCatalog::empty(resource);
        let mut artifacts = Vec::new();
        let mut index_bytes = 0;
        let mut records = records.into_iter();
        for group in rows.chunks(rows_per_segment) {
            let artifact = if artifacts.is_empty() {
                input.artifact.clone()
            } else {
                ArtifactIdentity::new(destination.id())
            };
            let batch = records.by_ref().take(group.len()).collect();
            let segment = match writer {
                CatalogWriter::Fresh(layout) => {
                    layout.stage(&store, artifact, scope.clone(), batch).await
                }
                CatalogWriter::LegacyLevel3 => {
                    ArchiveLayout::stage_original(&store, artifact, scope.clone(), batch).await
                }
            };
            assert_eq!(segment.record_count(), group.len());
            index_bytes += segment.index_bytes() as u64;
            let reference = store.publish(segment.proof()).await.unwrap();
            let manifest = segment.proof().manifest().clone();
            assert_eq!(manifest.block_bytes(), writer.layout().block_bytes());
            if artifacts.is_empty() {
                assert_eq!(manifest.identity(), &input.artifact);
            }
            let mut blocks = Vec::with_capacity(manifest.block_count() as usize);
            for ordinal in 0..manifest.block_count() {
                blocks.push(
                    store
                        .block(manifest.identity(), ordinal)
                        .await
                        .unwrap()
                        .unwrap(),
                );
            }
            artifacts.push((manifest, blocks));
            // All writers obey the same catalog admission limit, including
            // when a single default segment covers several additions.
            for additions in group.chunks(HISTORY_ARCHIVE_BATCH_ROWS) {
                let descriptors = additions
                    .iter()
                    .map(|row| {
                        HistoryArchiveDescriptor::new(
                            row,
                            Vec::new(),
                            segment.format_version(),
                            reference.clone(),
                        )
                        .unwrap()
                    })
                    .collect();
                catalog = catalog.publish(catalog.generation(), descriptors).unwrap();
            }
        }
        let descriptions = rows
            .iter()
            .map(|row| row.collection().description().to_owned())
            .collect();
        Self {
            catalog,
            artifacts,
            descriptions,
            record_bytes,
            record_digest: digest.finalize().into(),
            index_bytes,
        }
    }
}

#[rstest]
#[case::ten_thousand(10_000, 100)]
#[case::hundred_thousand(100_000, 100)]
#[case::ten_thousand_full_batches(10_000, HISTORY_ARCHIVE_BATCH_ROWS)]
#[case::hundred_thousand_full_batches(100_000, HISTORY_ARCHIVE_BATCH_ROWS)]
#[actix_web::test]
#[ignore = "PostgreSQL archive catalog allocation diagnostic"]
async fn postgres_archive_catalog_allocation(
    #[case] versions: usize,
    #[case] versions_per_resource: usize,
) {
    measure_layouts(versions, versions_per_resource).await;
}

#[rstest]
#[case::ten_thousand(10_000)]
#[case::hundred_thousand(100_000)]
#[actix_web::test]
#[ignore = "PostgreSQL archive allocation for multiple artifacts per catalog"]
async fn postgres_split_archive_catalog_allocation(#[case] versions: usize) {
    measure_layouts(versions, 5_000).await;
}

async fn measure_layouts(versions: usize, versions_per_resource: usize) {
    let (baseline, batch) = measure_pair(
        versions,
        versions_per_resource,
        CatalogWriter::Fresh(ArchiveLayout::DependencyBatch),
        DescriptionProfile::Repeated,
    )
    .await;
    if versions_per_resource <= HISTORY_ARCHIVE_BATCH_ROWS {
        assert_eq!(baseline.index_bytes, batch.index_bytes);
        assert_eq!(baseline.segment_bytes, batch.segment_bytes);
    }
    assert!(batch.block_count > baseline.block_count);
    assert!(batch.manifest_bytes > baseline.manifest_bytes);
}

#[actix_web::test]
#[ignore = "PostgreSQL archive allocation for fresh and original small indexes"]
async fn postgres_archive_small_index_allocation() {
    let (fresh, original) = measure_pair(
        100_000,
        100,
        CatalogWriter::LegacyLevel3,
        DescriptionProfile::Repeated,
    )
    .await;
    // Each resource occupies a single three-block artifact in both cases.
    // A smaller index must account for the entire difference in encoded bytes.
    assert_eq!(fresh.block_count, 3_000);
    assert_eq!(fresh.block_count, original.block_count);
    assert_eq!(fresh.manifest_bytes, original.manifest_bytes);
    assert_eq!(
        fresh.segment_bytes - fresh.index_bytes,
        original.segment_bytes - original.index_bytes
    );
    let current = fresh.single_artifacts;
    let previous = original.single_artifacts;
    assert_eq!(current.len(), 1_000);
    assert_eq!(current.len(), previous.len());
    let mut smaller = 0;
    for (candidate, baseline) in current.iter().zip(previous) {
        if candidate.index_bytes < baseline.index_bytes {
            smaller += 1;
        } else {
            // The fallback must preserve every published byte, including on ties.
            assert_eq!(candidate.index_bytes, baseline.index_bytes);
            assert_eq!(candidate.manifest_digest, baseline.manifest_digest);
        }
    }
    println!(
        "ARCHIVE_SMALL_INDEX_COMPARISON {}",
        json!({
            "resources": current.len(),
            "smaller_indexes": smaller,
            "unchanged_indexes": current.len() - smaller,
            "saved_index_bytes": original.index_bytes - fresh.index_bytes,
        })
    );
}

#[rstest]
#[case::ten_thousand(10_000)]
#[case::hundred_thousand(100_000)]
#[actix_web::test]
#[ignore = "PostgreSQL archive allocation at 100 versions per single-block segment"]
async fn postgres_archive_single_block_allocation(#[case] versions: usize) {
    for profile in [
        DescriptionProfile::Repeated,
        DescriptionProfile::LowCompression,
    ] {
        let (baseline, candidate) = measure_pair(
            versions,
            100,
            CatalogWriter::Fresh(ArchiveLayout::SingleBlock),
            profile,
        )
        .await;
        // One complete stream per resource. The manifest must change when
        // rechunking, but even the compressed index and framing must be identical.
        assert_eq!(baseline.single_artifacts.len(), versions / 100);
        assert_eq!(
            baseline.single_artifacts.len(),
            candidate.single_artifacts.len()
        );
        for (old, new) in baseline
            .single_artifacts
            .iter()
            .zip(&candidate.single_artifacts)
        {
            assert_eq!((old.blocks, new.blocks), (3, 1));
            assert_eq!(old.index_bytes, new.index_bytes);
            assert_eq!(old.stream_digest, new.stream_digest);
            assert_ne!(old.manifest_digest, new.manifest_digest);
        }
        assert_eq!(baseline.segment_bytes, candidate.segment_bytes);
        assert!(candidate.manifest_bytes < baseline.manifest_bytes);
    }
}

async fn measure_pair(
    versions: usize,
    versions_per_resource: usize,
    other: CatalogWriter,
    profile: DescriptionProfile,
) -> (RetainedFixture, RetainedFixture) {
    let destination = Destination::new(DestinationId::generate(), "catalog-profile").unwrap();
    let resources: Vec<_> = (0..versions / versions_per_resource)
        .map(|_| Resource {
            identity: ResourceIdentity::generate(),
            versions: (0..versions_per_resource)
                .map(|_| VersionIdentity::generate())
                .collect(),
            artifact: ArtifactIdentity::new(destination.id()),
        })
        .collect();
    let baseline = measure(
        versions,
        &resources,
        &destination,
        CatalogWriter::Fresh(ArchiveLayout::Default),
        profile,
    )
    .await;
    let comparison = measure(versions, &resources, &destination, other, profile).await;
    assert_eq!(baseline.record_bytes, comparison.record_bytes);
    assert_eq!(baseline.record_digests, comparison.record_digests);
    (baseline, comparison)
}

async fn measure(
    versions: usize,
    resources: &[Resource],
    destination: &Destination,
    writer: CatalogWriter,
    profile: DescriptionProfile,
) -> RetainedFixture {
    let versions_per_resource = versions / resources.len();
    let artifacts_per_resource = match writer.layout() {
        ArchiveLayout::Default | ArchiveLayout::SingleBlock => 1,
        ArchiveLayout::DependencyBatch => {
            versions_per_resource.div_ceil(HISTORY_ARCHIVE_BATCH_ROWS)
        }
    };
    let mut retained = RetainedFixture::default();
    let publications = stream::iter(resources.iter().enumerate())
        .then(|(number, input)| Publication::build(number, input, destination, writer, profile))
        .map(|publication| {
            assert_eq!(publication.artifacts.len(), artifacts_per_resource);
            retained.record_digests.push(publication.record_digest);
            if let [(manifest, _)] = publication.artifacts.as_slice() {
                retained.single_artifacts.push(SegmentSample {
                    index_bytes: publication.index_bytes,
                    blocks: manifest.block_count(),
                    stream_digest: *manifest.stream_digest(),
                    manifest_digest: manifest.manifest_digest(),
                });
            }
            for (manifest, _) in &publication.artifacts {
                retained.block_count += u64::from(manifest.block_count());
                retained.segment_bytes += manifest.byte_size();
                retained.manifest_bytes += manifest.encoded_len() as u64;
            }
            retained.large_descriptions += publication
                .descriptions
                .iter()
                .filter(|value| value.len() == LARGE_DESCRIPTION_BYTES)
                .count();
            retained.record_bytes += publication.record_bytes;
            retained.index_bytes += publication.index_bytes;
            (
                publication.catalog,
                publication.artifacts,
                publication.descriptions,
            )
        });
    let (native, packed, provider) = measure_archive_catalog_allocation(publications, versions)
        .await
        .unwrap();
    assert_eq!(retained.large_descriptions, versions / 100);
    let allowance = retained.record_bytes / 20 + 1024 * 1024;
    // Provider metadata already includes the manifests. Count them separately
    // only for the historical lower bound that excludes provider allocation.
    let overhead = retained.index_bytes + provider.metadata_bytes();
    let packed_metadata = packed.online_bytes() + overhead;
    let legacy_metadata = native.online_bytes() + overhead;
    // The framed records include their length prefixes. All remaining segment
    // bytes are the scope header, embedded index and footer. Keep the earlier
    // index-only totals above to compare directly with historical diagnostics.
    let segment_metadata = retained.segment_bytes - retained.record_bytes;
    let other_framing = segment_metadata - retained.index_bytes;
    let inclusive = packed.online_bytes() + provider.metadata_bytes() + segment_metadata;
    assert_eq!(inclusive, packed_metadata + other_framing);
    println!(
        "ARCHIVE_CATALOG_ALLOCATION {}",
        json!({
            "versions": versions,
            "versions_per_resource": versions_per_resource,
            "artifacts_per_resource": artifacts_per_resource,
            "layout": writer.label(),
            "description_profile": profile.label(),
            "block_bytes": writer.layout().block_bytes(),
            "block_count": retained.block_count,
            "large_descriptions": retained.large_descriptions,
            "native_catalog": native,
            "native_catalog_bytes": native.total_bytes(),
            "packed_catalog": packed,
            "packed_catalog_bytes": packed.total_bytes(),
            "packed_metadata_lower_bound_bytes": packed.online_bytes() + retained.index_bytes + retained.manifest_bytes,
            "postgres_artifacts": provider,
            "postgres_artifact_metadata_bytes": provider.metadata_bytes(),
            "packed_online_catalog_bytes": packed.online_bytes(),
            "packed_metadata_including_postgres_artifacts": packed_metadata,
            "packed_catalog_within_p1": packed.online_bytes() <= allowance,
            "packed_metadata_within_p1": packed_metadata <= allowance,
            "other_framing_bytes": other_framing,
            "segment_metadata_bytes": segment_metadata,
            "packed_metadata_including_segment_framing": inclusive,
            "packed_metadata_with_framing_within_p1": inclusive <= allowance,
            "legacy_metadata_including_postgres_artifacts": legacy_metadata,
            "framed_record_bytes": retained.record_bytes,
            "segment_bytes_including_index": retained.segment_bytes,
            "embedded_index_bytes": retained.index_bytes,
            "manifest_bytes": retained.manifest_bytes,
            "metadata_lower_bound_bytes": native.online_bytes() + retained.index_bytes + retained.manifest_bytes,
            "p1_allowance_using_framed_records": allowance,
            "p1_allowance_including_index_in_denominator": retained.segment_bytes / 20 + 1024 * 1024,
        })
    );
    retained
}
