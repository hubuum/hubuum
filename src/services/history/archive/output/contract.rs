//! Shared client examples must match the server's bounded wire encoding.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use hubuum_storage_core::{HistoryArchiveCoverageState as Coverage, HistoryArchiveTaskQuery};
use rstest::rstest;
use serde_json::Value;
use sha2::{Digest, Sha256};
use utoipa::PartialSchema;

#[test]
fn openapi_history_families_match_the_wire_names() {
    let schema = serde_json::to_value(StorageBackupHistorySection::schema()).unwrap();
    assert_eq!(
        schema["enum"],
        serde_json::to_value(StorageBackupHistorySection::ALL).unwrap()
    );
}

#[rstest]
#[case::exact("exact", "complete_row")]
#[case::as_of("as_of", "complete_empty")]
fn request_selects_the_document_point(#[case] request: &str, #[case] document: &str) {
    let value = &ARCHIVE_EXAMPLES["requests"][request];
    let query: HistoryArchiveTaskQuery = serde_json::from_value(value.clone()).unwrap();
    let point = &ARCHIVE_EXAMPLES["documents"][document]["selection"]["point"];
    assert_eq!(
        query,
        HistoryArchiveTaskQuery::new(
            CollectionId::new(12).unwrap(),
            serde_json::from_value(point.clone()).unwrap(),
        )
    );
    assert_eq!(serde_json::to_value(query).unwrap(), *value);
}

fn encode_example(name: &str, coverage: Coverage) -> Vec<u8> {
    let example = &ARCHIVE_EXAMPLES["documents"][name];
    let selection: HistoryArchiveSelection =
        serde_json::from_value(example["selection"].clone()).unwrap();
    assert_eq!(
        selection.family(),
        StorageBackupHistorySection::CollectionHistory
    );
    let row = (name == "complete_row").then(|| {
        let HistoryArchivePoint::Exact { version } = selection.point() else {
            panic!("the example row must be the requested exact version")
        };
        ArchiveCollectionVersion {
            version: *version,
            valid_from: "2026-12-01T00:00:00Z".parse().unwrap(),
            valid_to: Some("2026-12-10T00:00:00Z".parse().unwrap()),
            collection: serde_json::from_value(example["row"]["collection"].clone()).unwrap(),
        }
    });
    let document = ArchiveTaskDocument {
        capture_id: serde_json::from_value(example["capture_id"].clone()).unwrap(),
        selection: &selection,
        catalog_generation: HistoryArchiveCatalogGeneration::try_from(9).unwrap(),
        captured_at: "2026-12-15T10:00:00Z".parse().unwrap(),
        coverage,
        row,
    };
    history_archive_encoded_bytes(&document, RESULT_BYTES).unwrap()
}

#[rstest]
#[case::row("complete_row", Coverage::Complete)]
#[case::empty("complete_empty", Coverage::Complete)]
#[case::unavailable("unavailable", Coverage::Unavailable)]
#[case::corrupt("corrupt", Coverage::Corrupt)]
#[case::expired("expired", Coverage::Expired)]
#[case::dependency("dependency_incomplete", Coverage::DependencyIncomplete)]
#[case::budget("budget_limited", Coverage::BudgetLimited)]
#[case::unsupported("unsupported", Coverage::Unsupported)]
fn coverage_document_matches_server_encoding(#[case] name: &str, #[case] coverage: Coverage) {
    let bytes = encode_example(name, coverage);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap(),
        ARCHIVE_EXAMPLES["documents"][name]
    );
}

#[test]
fn download_integrity_headers_cover_the_exact_result_bytes() {
    let bytes = encode_example("complete_row", Coverage::Complete);
    let headers = &ARCHIVE_EXAMPLES["download_headers"];
    assert_eq!(headers["content-length"], bytes.len().to_string());
    let digest = STANDARD.encode(Sha256::digest(&bytes));
    assert_eq!(headers["content-digest"], format!("sha-256=:{digest}:"));
}
