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

use crate::services::history::segments::{
    SegmentRecord, SegmentScope, VersionInterval, fixture::ArchiveLayout,
};

const LARGE_DESCRIPTION_BYTES: usize = 64 * 1024;

// Reuse only identities across the two isolated stores. Materializing one
// segment at a time keeps the 100k case independent of total payload size.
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
}

struct Publication {
    catalog: HistoryArchiveCatalog,
    manifest: ArtifactManifest,
    blocks: Vec<Vec<u8>>,
    descriptions: Vec<String>,
    record_bytes: u64,
    index_bytes: u64,
}

impl Publication {
    async fn build(
        number: usize,
        input: &Resource,
        destination: &Destination,
        layout: ArchiveLayout,
    ) -> Self {
        let store = MemoryStorage::new();
        store.register_destination(destination).await.unwrap();
        let resource = input.identity;
        let scope = SegmentScope::new(StorageBackupHistorySection::CollectionHistory, resource);
        let start = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        let mut rows = Vec::with_capacity(input.versions.len());
        let mut records = Vec::with_capacity(input.versions.len());
        let mut record_bytes = 0;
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
                "description": "x".repeat(size),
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
            record_bytes += serde_json::to_vec(&record).unwrap().len() as u64 + 4;
            rows.push(row);
            records.push(record);
        }
        let artifact = input.artifact.clone();
        let segment = layout.stage(&store, artifact, scope, records).await;
        let reference = store.publish(segment.proof()).await.unwrap();
        let manifest = segment.proof().manifest().clone();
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
        let descriptors = rows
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
        let descriptions = rows
            .iter()
            .map(|row| row.collection().description().to_owned())
            .collect();
        let empty = HistoryArchiveCatalog::empty(resource);
        Self {
            catalog: empty.publish(empty.generation(), descriptors).unwrap(),
            manifest,
            blocks,
            descriptions,
            record_bytes,
            index_bytes: segment.index_bytes() as u64,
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
    let baseline = measure(versions, &resources, &destination, ArchiveLayout::Default).await;
    let batch = measure(
        versions,
        &resources,
        &destination,
        ArchiveLayout::DependencyBatch,
    )
    .await;
    assert_eq!(baseline.record_bytes, batch.record_bytes);
    assert_eq!(baseline.index_bytes, batch.index_bytes);
    assert_eq!(baseline.segment_bytes, batch.segment_bytes);
    assert!(batch.block_count > baseline.block_count);
    assert!(batch.manifest_bytes > baseline.manifest_bytes);
}

async fn measure(
    versions: usize,
    resources: &[Resource],
    destination: &Destination,
    layout: ArchiveLayout,
) -> RetainedFixture {
    let mut retained = RetainedFixture::default();
    let publications = stream::iter(resources.iter().enumerate())
        .then(|(number, input)| Publication::build(number, input, destination, layout))
        .map(|publication| {
            retained.block_count += u64::from(publication.manifest.block_count());
            retained.large_descriptions += publication
                .descriptions
                .iter()
                .filter(|value| value.len() == LARGE_DESCRIPTION_BYTES)
                .count();
            retained.record_bytes += publication.record_bytes;
            retained.segment_bytes += publication.manifest.byte_size();
            retained.manifest_bytes += publication.manifest.encoded_len() as u64;
            retained.index_bytes += publication.index_bytes;
            (
                publication.catalog,
                publication.manifest,
                publication.blocks,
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
    println!(
        "ARCHIVE_CATALOG_ALLOCATION {}",
        json!({
            "versions": versions,
            "versions_per_resource": versions / resources.len(),
            "layout": layout.label(),
            "block_bytes": layout.block_bytes(),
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
