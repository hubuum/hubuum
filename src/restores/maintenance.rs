use crate::storage::with_storage_call_site_send;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use tokio::task::JoinHandle;
use tracing::Instrument;

use crate::storage::{ExecutionStorage, StorageError, StorageHandle};

static ACTIVE_MAINTENANCE_WORK: LazyLock<Arc<AtomicUsize>> =
    LazyLock::new(|| Arc::new(AtomicUsize::new(0)));
static ABANDONED_APPLICATION_WORK: LazyLock<Arc<AtomicBool>> =
    LazyLock::new(|| Arc::new(AtomicBool::new(false)));

/// Counts local request/worker activity across the maintenance state check and
/// the work it protects. The restore coordinator reports this instance drained
/// only after every such guard has dropped.
/// The activity counter can only be acquired through `begin`.
///
/// ```compile_fail
/// use hubuum::restores::MaintenanceActivityGuard;
/// let guard = MaintenanceActivityGuard;
/// ```
pub struct MaintenanceActivityGuard {
    counter: Arc<AtomicUsize>,
}

impl MaintenanceActivityGuard {
    pub fn begin() -> Self {
        Self::begin_with_counter(Arc::clone(&ACTIVE_MAINTENANCE_WORK))
    }

    fn begin_with_counter(counter: Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self { counter }
    }

    #[cfg(test)]
    pub(crate) fn isolated() -> (Arc<AtomicUsize>, Self) {
        let counter = Arc::new(AtomicUsize::new(0));
        let guard = Self::begin_with_counter(Arc::clone(&counter));
        (counter, guard)
    }

    /// Transfer an admitted operation to a worker before its caller can be cancelled.
    pub(crate) fn spawn<F>(self, storage: StorageHandle, work: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let site = StorageHandle::current_call_site();
        tokio::spawn(
            async move {
                let _activity = self;
                with_storage_call_site_send(&storage, site, work).await
            }
            .in_current_span(),
        )
    }
}

impl Drop for MaintenanceActivityGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) fn active_maintenance_work() -> usize {
    ACTIVE_MAINTENANCE_WORK.load(Ordering::Acquire)
}

pub(crate) fn local_work_is_settled() -> bool {
    active_maintenance_work() == 0
        && crate::middlewares::maintenance::http_work_is_settled()
        && application_work_is_settled()
        && hubuum_templates::template_workers_idle()
}

pub(crate) fn application_work_is_settled() -> bool {
    !ABANDONED_APPLICATION_WORK.load(Ordering::Acquire)
}

pub(crate) struct ApplicationWorkCompletion {
    abandoned: Arc<AtomicBool>,
    complete: bool,
}

impl ApplicationWorkCompletion {
    #[cfg(test)]
    pub(crate) fn isolated() -> (Arc<AtomicBool>, Self) {
        let abandoned = Arc::new(AtomicBool::new(false));
        (
            Arc::clone(&abandoned),
            Self {
                abandoned,
                complete: false,
            },
        )
    }

    pub(crate) fn begin() -> Self {
        Self {
            abandoned: Arc::clone(&ABANDONED_APPLICATION_WORK),
            complete: false,
        }
    }

    pub(crate) fn confirm(&mut self) {
        self.complete = true;
    }
}

impl Drop for ApplicationWorkCompletion {
    fn drop(&mut self) {
        if !self.complete {
            self.abandoned.store(true, Ordering::Release);
        }
    }
}

/// Cancellation cannot establish that external sends or detached work settled.
/// Retain that uncertainty until an independent process-exclusion recovery.
pub(crate) async fn track_application_completion<F: Future>(future: F) -> F::Output {
    track_completion(future, Arc::clone(&ABANDONED_APPLICATION_WORK)).await
}

async fn track_completion<F: Future>(future: F, abandoned: Arc<AtomicBool>) -> F::Output {
    let mut completion = ApplicationWorkCompletion {
        abandoned,
        complete: false,
    };
    let result = future.await;
    completion.complete = true;
    result
}

/// Admit one ordinary worker batch before starting any of its storage work.
/// Admission inherits an existing permit, so nested work cannot refresh an old
/// producer after a deletion barrier or application replacement.
pub(crate) async fn with_application_work<F, T, E>(
    storage: &StorageHandle,
    future: F,
) -> Result<T, E>
where
    F: Future<Output = Result<T, E>>,
    E: From<StorageError>,
{
    let _activity = MaintenanceActivityGuard::begin();
    let permit = storage.admit_application_work().await?;
    let scope = storage
        .current_execution_scope()
        .with_application_access(permit);
    storage
        .run_in_scope(scope, track_application_completion(future))
        .await
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod authentication_tests {
    use std::sync::Arc;

    use actix_web::{App, HttpResponse, middleware::from_fn, test, web};

    use crate::permissions::{AppContext, LocalPermissionBackend};
    use crate::storage::StorageHandle;

    #[tokio::test]
    async fn detached_worker_stays_counted_after_its_caller_leaves() {
        use super::{AtomicUsize, MaintenanceActivityGuard, Ordering};
        let count = Arc::new(AtomicUsize::new(1));
        let guard = MaintenanceActivityGuard {
            counter: Arc::clone(&count),
        };
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        let task = guard.spawn(StorageHandle::memory(), async move { wait.await.unwrap() });
        let worker = task.abort_handle();
        drop(task);
        tokio::task::yield_now().await;
        assert_eq!(count.load(Ordering::Acquire), 1);
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !worker.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(count.load(Ordering::Acquire), 0);
    }

    #[rstest::rstest]
    #[case::request(crate::storage::StorageCallSite::HttpRequest)]
    #[case::task_worker(crate::storage::StorageCallSite::TaskWorker)]
    #[tokio::test]
    async fn worker_inherits_its_originating_storage_call_site(
        #[case] site: crate::storage::StorageCallSite,
    ) {
        use crate::storage::{with_mutation_provenance, with_storage_call_site};
        let storage = StorageHandle::memory();
        let observed = with_storage_call_site(
            &storage,
            site,
            with_mutation_provenance(&storage, None, async {
                super::MaintenanceActivityGuard::begin()
                    .spawn(storage.clone(), async {
                        StorageHandle::current_call_site()
                    })
                    .await
                    .unwrap()
            }),
        )
        .await;
        assert_eq!(observed, site);
    }

    #[actix_web::test]
    async fn admitted_http_handler_remains_counted_until_it_returns() {
        let storage = StorageHandle::memory();
        let permissions = Arc::new(LocalPermissionBackend::new(storage.clone(), "admin".into()));
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(AppContext::new(storage, permissions)))
                .wrap(from_fn(crate::middlewares::reject_during_maintenance))
                .route(
                    "/api/v1/auth/interactions",
                    web::get().to(|| async {
                        tokio::task::yield_now().await;
                        assert!(
                            super::active_maintenance_work() > 0,
                            "restore draining must still see the admitted handler"
                        );
                        HttpResponse::Ok().finish()
                    }),
                ),
        )
        .await;
        let response = test::TestRequest::get()
            .uri("/api/v1/auth/interactions")
            .send_request(&app)
            .await;
        assert!(response.status().is_success());
    }
}
