//! Explicit concurrent read diagnostic. The parent owns the fixtures and slow
//! clients. Worker and download API each start in their own fresh test process.
pub(super) use crate::tests::storage_contract::history_archive::memory::Monitor;

use super::*;
use crate::services::history::segments::fixture::ArchiveLayout;
use crate::tests::storage_contract::history_archive::{
    allocation::DescriptionProfile,
    read_traffic::{Revisions, close_revisions, publish_layout},
};
use hubuum_artifacts::ArtifactReader;
use serde_json::Value;
use std::time::Instant;

const RATE: u64 = 1024 * 1024;
const PAIR_TIMEOUT: Duration = Duration::from_secs(180);

pub(super) async fn execute_pair(context: &AppContext, root: &Path) {
    // The restore fixture can have unrelated tasks ahead of these reads.
    // Standard scheduling reserves one slot for internal work. Three
    // registered loops allow two ordinary reads to overlap without
    // weakening the reservation or advertising fictitious capacity.
    let slot = async || {
        let worker = TaskWorkerId::generate();
        for _ in 0..32 {
            if !Box::pin(crate::tasks::run_standard_iteration_for_test(
                context, worker,
            ))
            .await
            .unwrap()
            {
                return;
            }
        }
        panic!("isolated archive queue did not drain");
    };
    tokio::join!(slot(), slot(), slot());
    fs::write(root.join("pair-done"), b"").unwrap();
    // Remain registered until the parent finishes both rounds of downloads.
    tokio::task::spawn_blocking(|| assert_eq!(std::io::stdin().read(&mut [0]).unwrap(), 0))
        .await
        .unwrap();
}

async fn overlap_us(ctx: &TestContext, tasks: [TaskId; 2]) -> i64 {
    let lifecycle = async |id| {
        let (row, _) = ctx
            .with_archive(ctx.storage.get_task_access(id))
            .await
            .unwrap()
            .into_parts();
        assert_eq!(
            row.status(),
            StorageTaskStatus::Succeeded,
            "{:?}",
            row.summary()
        );
        assert_eq!(row.attempt_count(), 1);
        (row.started_at().unwrap(), row.finished_at().unwrap())
    };
    let (a, b) = tokio::join!(lifecycle(tasks[0]), lifecycle(tasks[1]));
    let overlap = b.1.min(a.1) - b.0.max(a.0);
    assert!(
        overlap > TimeDelta::zero(),
        "the two task lifetimes must overlap"
    );
    overlap.num_microseconds().unwrap()
}

struct Request {
    original: Login,
    reference: Reference,
    bytes: u64,
    digest: [u8; 32],
}

impl Request {
    async fn published(ctx: &TestContext, (original, reference): (Login, Reference)) -> Self {
        let result = ctx
            .with_archive(ctx.storage.history_archive_task_result(
                reference.task_identity,
                ctx.principal,
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .unwrap();
        let store = ctx.storage.artifact_store();
        let reader = ctx
            .with_archive(ArtifactReader::open(store.as_ref(), result.reference()))
            .await
            .unwrap();
        let bytes = reader.manifest().byte_size();
        Self {
            original,
            reference,
            bytes,
            digest: *reader.manifest().stream_digest(),
        }
    }

    async fn download(
        &self,
        api: &Api,
        name: &str,
        row: &HistoryArchiveRow,
        generation: HistoryArchiveCatalogGeneration,
    ) -> u128 {
        let mut response = api.discover(&self.original, name, &self.reference).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()["content-digest"].to_str().unwrap(),
            format!("sha-256=:{}:", STANDARD.encode(self.digest))
        );
        let mut digest = Sha256::new();
        // The unmeasured client owns the bounded output for independent JSON checks.
        assert!(self.bytes <= (HISTORY_ARCHIVE_ROW_BYTES + 4096) as u64);
        let mut document = Vec::with_capacity(self.bytes as usize);
        let mut downloaded = 0;
        let start = Instant::now();
        while let Some(bytes) = response.chunk().await.unwrap() {
            downloaded += bytes.len() as u64;
            assert!(downloaded <= self.bytes);
            digest.update(&bytes);
            document.extend_from_slice(&bytes);
            let elapsed = Duration::from_secs_f64(downloaded as f64 / RATE as f64);
            sleep(elapsed.saturating_sub(start.elapsed())).await;
        }
        assert_eq!(downloaded, self.bytes);
        assert_eq!(<[u8; 32]>::from(digest.finalize()), self.digest);
        let elapsed = start.elapsed().as_millis();
        let value: Value = serde_json::from_slice(&document).unwrap();
        assert_eq!(value["capture_id"], json!(self.reference.task_identity));
        assert_eq!(value["catalog_generation"], json!(generation));
        assert_eq!(
            value["coverage"],
            json!(HistoryArchiveCoverageState::Complete)
        );
        assert_eq!(value["row"]["version"], json!(row.identity().version()));
        assert!(
            value["row"]["collection"]["description"].as_str()
                == Some(row.collection().description())
        );
        elapsed
    }
}

async fn exercise(
    ctx: &TestContext,
    rows: &[HistoryArchiveRow],
    profile: DescriptionProfile,
    layout: ArchiveLayout,
) {
    let publication = publish_layout(ctx, rows, layout).await;
    let location = publication.source.reference();
    let generation = publication.generation;
    let manifest = publication.source.manifest();
    let row = rows.last().unwrap();
    let description_bytes = row.collection().description().len();
    let name = ctx.subject.name();
    let processes = ArchiveProcesses::new(location.identity().destination(), Utc::now());
    let exact = HistoryArchivePoint::Exact {
        version: row.identity().version(),
    };
    let as_of = HistoryArchivePoint::AsOf {
        at: row.valid_from(),
    };
    // No simulated retrieval provider. The two reads use the original
    // retained source and independent execution owners.
    let (left, right) = processes
        .with_api(RuntimePhase::Read, async |api| {
            let submit = async |point| {
                let query = HistoryArchiveTaskQuery::new(ctx.fixture.collection.id(), point);
                api.submit_and_logout(name, &query).await
            };
            (submit(exact).await, submit(as_of).await)
        })
        .await;
    assert_ne!(left.1.task_identity, right.1.task_identity);
    let root = &processes.root.0;
    let mut worker = processes.spawn(RuntimePhase::MeasureWorker);
    timeout(PAIR_TIMEOUT, async {
        while !root.join("pair-done").try_exists().unwrap() {
            assert!(
                worker.try_wait().unwrap().is_none(),
                "worker exited before publication"
            );
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let overlap = overlap_us(ctx, [left.1.id, right.1.id]).await;

    let left = Request::published(ctx, left).await;
    let right = Request::published(ctx, right).await;
    assert!(left.bytes >= description_bytes as u64 && right.bytes >= description_bytes as u64);
    let downloads = processes
        .with_api(RuntimePhase::MeasureDownloads, async |api| {
            let round = async || {
                tokio::join!(
                    left.download(api, name, row, generation),
                    right.download(api, name, row, generation)
                )
            };
            // A second authenticated fetch of each immutable result exercises
            // output replay without executing either source task a second time.
            [round().await, round().await]
        })
        .await;
    assert!(worker.try_wait().unwrap().is_none());
    drop(worker.stdin.take());
    assert!(
        timeout(STARTUP, worker.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );

    let report =
        |file| -> Value { serde_json::from_slice(&fs::read(root.join(file)).unwrap()).unwrap() };
    let worker = report("worker.json");
    let api = report("api.json");
    println!(
        "ARCHIVE_WORKER_RESOURCES {}",
        json!({
            "profile":profile.label(),"layout":layout.label(),"revisions":rows.len(),
            "description_bytes":description_bytes,"source_bytes":manifest.byte_size(),
            "source_stored_bytes":manifest.stored_bytes(),"source_block_bytes":manifest.block_bytes(),
            "source_block_count":manifest.block_count(),
            "worker":worker,"download_api":api,"slots":3,"read_tasks":2,"task_overlap_us":overlap,
            "encoded_row_bytes":history_archive_encoded_size(row, HISTORY_ARCHIVE_ROW_BYTES).unwrap(),
            "output_bytes":[left.bytes,right.bytes],"client_bytes_per_second":RATE,
            "downloads_ms":downloads
        })
    );
    for name in ["native_peak_bytes", "sampled_peak_bytes"] {
        assert!(worker[name].as_u64().unwrap() <= 512 * 1024 * 1024);
    }
    assert_eq!(worker["child_native_peak_bytes"], 0);
}

enum Workload {
    NearLimit(DescriptionProfile),
    Short(ArchiveLayout),
}

#[rstest]
#[case::near_limit_repeated(Workload::NearLimit(DescriptionProfile::Repeated))]
#[case::near_limit_low_compression(Workload::NearLimit(DescriptionProfile::LowCompression))]
#[case::short_default(Workload::Short(ArchiveLayout::Default))]
#[case::short_single(Workload::Short(ArchiveLayout::SingleBlock))]
#[actix_web::test]
#[ignore = "fresh PostgreSQL worker and two paced archive downloads per round"]
async fn archive_worker_memory_and_slow_downloads(#[case] workload: Workload) {
    let runtime_url = archive_test_runtime_database_url();
    with_isolated_archive_backend(StorageBackendKind::Postgres, &runtime_url, async |ctx| {
        enable_local_reader(ctx).await;
        match workload {
            Workload::NearLimit(profile) => {
                // Leave room for the identity, timestamps and framing.
                let size = HISTORY_ARCHIVE_ROW_BYTES - 4096;
                let description = profile.description(1, 1, size);
                ctx.storage
                    .collection_store()
                    .update_collection(
                        ctx.fixture.collection.id(),
                        StorageCollectionUpdate::new(None, Some(description)),
                        &EventContext::system(),
                    )
                    .await
                    .unwrap()
                    .into_value();
                let row = ctx.closed().await;
                assert_eq!(row.collection().description().len(), size);
                Box::pin(exercise(ctx, &[row], profile, ArchiveLayout::Default)).await;
            }
            Workload::Short(layout) => {
                let rows = close_revisions(ctx, Revisions::Short).await;
                assert_eq!(rows.len(), 100);
                assert_eq!(
                    rows.last().unwrap().collection().description().len(),
                    64 * 1024
                );
                Box::pin(exercise(
                    ctx,
                    &rows,
                    DescriptionProfile::LowCompression,
                    layout,
                ))
                .await;
            }
        }
    })
    .await;
}
