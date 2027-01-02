//! Start each runtime against the same isolated PostgreSQL and optional simulated provider.
//! The only provider state carried between processes is the set of dispatched blocks.
mod resources;
mod timeline;

use super::*;
use crate::permissions::LocalPermissionBackend;
use crate::test_support::{archive_test_runtime_database_url, postgres_test_pool};
use crate::tests::storage_contract::history_archive::filesystem::ArchiveRoot;
use serde::{Deserialize, Serialize};
use std::{fs, io::Read, path::Path, process::Stdio};
use tokio::{
    process::{Child, Command},
    time::{sleep, timeout},
};

const CHILD: &str =
    "tests::storage_contract::history_archive::task::review::reconnect::process::archive_runtime";
const STARTUP: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) enum RuntimePhase {
    Submit,
    Park(TaskId),
    Deliver(TaskId),
    DeliverQueued(TaskId),
    PrepareWarm(TaskId),
    FailWaiting(TaskId),
    Read,
    ReadTimeline,
    MeasureWorker,
    MeasureDownloads,
}

#[derive(Serialize, Deserialize)]
struct Settings {
    destination: DestinationId,
    ready_at: chrono::DateTime<Utc>,
}

pub(super) struct ArchiveProcesses {
    root: ArchiveRoot,
}

impl ArchiveProcesses {
    pub(super) fn new(destination: DestinationId, ready_at: chrono::DateTime<Utc>) -> Self {
        let root = ArchiveRoot::create();
        fs::create_dir(root.0.join("provider-grants")).unwrap();
        let settings = Settings {
            destination,
            ready_at,
        };
        fs::write(
            root.0.join("settings"),
            serde_json::to_vec(&settings).unwrap(),
        )
        .unwrap();
        Self { root }
    }

    pub(super) fn dispatched_blocks(&self) -> usize {
        IssuedBlocks::Directory(self.root.0.join("provider-grants")).len()
    }

    fn spawn(&self, phase: RuntimePhase) -> Child {
        fs::write(
            self.root.0.join("phase"),
            serde_json::to_vec(&phase).unwrap(),
        )
        .unwrap();
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CHILD, "--ignored", "--nocapture"])
            .current_dir(&self.root.0)
            .stdin(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    }

    pub(super) async fn worker(&self, phase: RuntimePhase) {
        let mut child = self.spawn(phase);
        assert!(
            timeout(STARTUP, child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }

    pub(super) async fn with_api<T>(
        &self,
        phase: RuntimePhase,
        request: impl AsyncFnOnce(&Api) -> T,
    ) -> T {
        let signal = self.root.0.join("listener");
        let mut child = self.spawn(phase);
        let origin = timeout(STARTUP, async {
            loop {
                match fs::read_to_string(&signal) {
                    Ok(origin) => break origin,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                    Err(error) => panic!("archive test listener: {error}"),
                }
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "archive listener exited before startup"
                );
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("archive listener failed to start");
        fs::remove_file(signal).unwrap();
        let api = Api::new(origin);
        let outcome = AssertUnwindSafe(request(&api)).catch_unwind().await;
        drop(api);
        drop(child.stdin.take());
        assert!(
            timeout(STARTUP, child.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
        match outcome {
            Ok(value) => value,
            Err(panic) => resume_unwind(panic),
        }
    }
}

async fn serve(context: AppContext, root: &Path) {
    let (origin, server) = http::listen(context);
    let handle = server.handle();
    let server = actix_web::rt::spawn(server);
    fs::write(root.join("listener.tmp"), origin).unwrap();
    fs::rename(root.join("listener.tmp"), root.join("listener")).unwrap();
    // The parent closes its pipe after the HTTP response has been read.
    tokio::task::spawn_blocking(|| assert_eq!(std::io::stdin().read(&mut [0]).unwrap(), 0))
        .await
        .unwrap();
    handle.stop(true).await;
    server.await.unwrap().unwrap();
}

#[actix_web::test]
#[ignore = "subprocess for the isolated delayed archive reconnect contract"]
async fn archive_runtime() {
    let root = std::env::current_dir().unwrap();
    let phase = serde_json::from_slice(&fs::read(root.join("phase")).unwrap()).unwrap();
    let monitor = match phase {
        RuntimePhase::MeasureWorker => Some(resources::Monitor::start(root.join("worker.json"))),
        RuntimePhase::MeasureDownloads => Some(resources::Monitor::start(root.join("api.json"))),
        _ => None,
    };
    let settings: Settings =
        serde_json::from_slice(&fs::read(root.join("settings")).unwrap()).unwrap();
    LazyLock::force(&ARCHIVE_METRICS);
    let storage =
        StorageHandle::postgres(postgres_test_pool(&archive_test_runtime_database_url(), 8));
    // Each process must acquire and settle its own publication owners, including
    // the worker that resumes the original wait after the submitting API exits.
    let runtime = storage.register_history_runtime(None).await.unwrap();
    let bound = storage.clone().with_runtime_owner(runtime.owner());
    let permissions = Arc::new(LocalPermissionBackend::new(bound.clone(), "admin".into()));
    let mut context = AppContext::new(bound.clone(), permissions);
    if !matches!(
        phase,
        RuntimePhase::Read
            | RuntimePhase::ReadTimeline
            | RuntimePhase::PrepareWarm(_)
            | RuntimePhase::MeasureWorker
            | RuntimePhase::MeasureDownloads
    ) {
        let requests = Arc::new(DelayedRetrievals {
            ready_at: settings.ready_at,
            issued: IssuedBlocks::Directory(root.join("provider-grants")),
        });
        let observed = if matches!(
            phase,
            RuntimePhase::Deliver(_)
                | RuntimePhase::DeliverQueued(_)
                | RuntimePhase::FailWaiting(_)
        ) {
            settings.ready_at
        } else {
            settings.ready_at - TimeDelta::minutes(1)
        };
        context = context.with_archive_retrieval_provider(
            settings.destination,
            Arc::new(DelayedArchiveProvider {
                requests,
                store: bound.artifact_store(),
                reply: ProviderReply::At(observed),
            }),
        );
    }
    let work = match phase {
        RuntimePhase::Submit | RuntimePhase::Read | RuntimePhase::MeasureDownloads => {
            serve(context.clone(), &root).await;
            None
        }
        RuntimePhase::ReadTimeline => {
            timeline::resume(&context, &root).await;
            None
        }
        RuntimePhase::MeasureWorker => {
            resources::execute_pair(&context, &root).await;
            None
        }
        RuntimePhase::Park(task) => {
            Some((task, StorageTaskStatus::Queued, StorageTaskStatus::Waiting))
        }
        RuntimePhase::Deliver(task) => Some((
            task,
            StorageTaskStatus::Waiting,
            StorageTaskStatus::Succeeded,
        )),
        RuntimePhase::DeliverQueued(task) | RuntimePhase::PrepareWarm(task) => Some((
            task,
            StorageTaskStatus::Queued,
            StorageTaskStatus::Succeeded,
        )),
        RuntimePhase::FailWaiting(task) => {
            Some((task, StorageTaskStatus::Waiting, StorageTaskStatus::Failed))
        }
    };
    if let Some((task, initial, expected)) = work {
        let (before, _) = storage.get_task_access(task).await.unwrap().into_parts();
        assert_eq!(before.status(), initial);
        let after = process_archive_request(&storage, &context, &before).await;
        assert_eq!(after.status(), expected, "{:?}", after.summary());
    }
    storage.unregister_runtime(runtime).await.unwrap();
    if let Some(monitor) = monitor {
        monitor.finish();
    }
}
