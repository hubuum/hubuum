//! Independent recovery evidence for protected deletion authority.
//!
//! Recovery restores only authenticated control material. Retained decisions
//! impose deployment-wide restrictions until lifecycle consumers can reapply
//! narrower restrictions; importing authority never releases those restrictions.

mod archive_erasure;
pub(crate) use archive_erasure::{
    ArchiveErasureSelection, ArchiveWithdrawalOptions, withdraw_archive_catalogs,
};
mod cleanup;
pub(crate) mod history_expiry;
pub(crate) mod history_policy;
mod reapplication;
mod repository;
mod status;
pub(crate) use reapplication::reapply;
pub(crate) use status::{
    ArchiveCopyReview, confirm_archive_migration, erasure_receipt, preview_archive_catalog_window,
    preview_archive_migration, status,
};
mod task_admin;
mod task_key;
pub(crate) use task_key::ReceiptInput;
mod task_receipts;
pub(crate) use task_admin::{
    TaskRetentionAdminAction, administer_task_retention, task_retention_status,
};
pub(crate) use task_receipts::{RetentionPoll, TaskReceiptService, TaskRetentionSweep};

pub(crate) use cleanup::cleanup_object_history;

#[cfg(unix)]
use hubuum_artifacts::{ArtifactCreationIntent, FilesystemArtifactStore};
#[cfg(feature = "integration-test-support")]
use hubuum_storage_core::{DeletionCheckpointIdentity, HistoryExposureProtection};
#[cfg(unix)]
use hubuum_storage_core::{HISTORY_ARCHIVE_PUBLICATION_BYTES, HistoryArchivePublicationManifest};
use hubuum_storage_core::{HistoryArchiveCleanupRequest, HistoryLifecycleStorage};
use std::path::Path;
use uuid::Uuid;

use hubuum_storage_core::{
    ApplicationControlState, ControlCheckpointCapture, DeletionControlState,
    DeletionControlStorage, RuntimeIsolationDomain, StorageValidationError, TaskControlRecovery,
    TaskReceiptActivation, TaskRetentionStorage,
};
use serde::Serialize;

use crate::config::ControlRecoveryOptions;
use crate::errors::ApiError;
use crate::storage::{StorageContext, storage_handle};

use repository::{CheckpointRepository, RecoveryEvidence, RuntimeIsolationGuard};

/// Startup composition requires a successful authority/exposure check before
/// it may construct services that serve traffic or originate background work.
pub(crate) struct RuntimeRecoveryPermit {
    isolation: Option<RuntimeIsolationGuard>,
}

/// Once producers may exist, cancellation/unwinding is not a shutdown proof.
/// A dropped lifetime conservatively retains its OS lock until process exit.
pub(crate) struct RuntimeRecoveryLifetime {
    permit: Option<RuntimeRecoveryPermit>,
}

impl RuntimeRecoveryLifetime {
    pub(crate) fn protect_renderers(mut self) -> Result<Self, ApiError> {
        self.permit
            .as_mut()
            .expect("unreleased runtime lifetime")
            .pin_renderers()?;
        Ok(self)
    }

    pub(crate) fn isolation_domain(&self) -> Option<RuntimeIsolationDomain> {
        self.permit
            .as_ref()
            .and_then(RuntimeRecoveryPermit::isolation_domain)
    }

    pub(crate) fn release(mut self) {
        drop(self.permit.take());
    }
}

impl Drop for RuntimeRecoveryLifetime {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            std::mem::forget(permit);
        }
    }
}

impl RuntimeRecoveryPermit {
    pub(crate) fn protect_renderers(mut self) -> Result<Self, ApiError> {
        self.pin_renderers()?;
        Ok(self)
    }

    fn pin_renderers(&mut self) -> Result<(), ApiError> {
        if let Some(isolation) = &mut self.isolation {
            isolation.protect_renderers()?;
        }
        Ok(())
    }

    pub(crate) fn into_runtime_lifetime(self) -> RuntimeRecoveryLifetime {
        RuntimeRecoveryLifetime { permit: Some(self) }
    }
    pub(crate) fn isolation_domain(&self) -> Option<RuntimeIsolationDomain> {
        self.isolation.as_ref().map(RuntimeIsolationGuard::domain)
    }
}

async fn runtime_isolation(
    directory: &Path,
    key_file: &Path,
    exclusive: bool,
) -> Result<RuntimeIsolationGuard, ApiError> {
    let directory = directory.to_owned();
    let key_file = key_file.to_owned();
    tokio::task::spawn_blocking(move || {
        CheckpointRepository::open(&directory, &key_file)?
            .into_session()?
            .runtime_isolation(exclusive)
    })
    .await
    .map_err(|_| unavailable("Runtime isolation worker failed"))?
}

async fn evidence(directory: &Path, key_file: &Path) -> Result<RecoveryEvidence, ApiError> {
    let directory = directory.to_owned();
    let key_file = key_file.to_owned();
    tokio::task::spawn_blocking(move || {
        CheckpointRepository::open(&directory, &key_file)?.recovery_evidence()
    })
    .await
    .map_err(|_| unavailable("Recovery evidence worker failed"))?
}

/// Capture the same signed authority and application fence used by exact-copy
/// recovery, so a fixture can queue that request across a logical restore.
#[cfg(feature = "integration-test-support")]
pub async fn history_replay_fixture_protection(
    storage: &impl StorageContext,
    directory: &Path,
    key_file: &Path,
) -> Result<HistoryExposureProtection, ApiError> {
    checkpoint(storage, directory, key_file, false).await?;
    let evidence = evidence(directory, key_file).await?;
    let signed = evidence.checkpoint();
    let authority = signed
        .history_lifecycle()
        .cloned()
        .ok_or_else(|| unavailable("Missing protected history authority"))?;
    let identity =
        DeletionCheckpointIdentity::new(signed.identity().to_owned()).map_err(invalid_control)?;
    Ok(HistoryExposureProtection::new(
        authority,
        storage_handle(storage)
            .read_application_control()
            .await?
            .fence(),
        identity,
    ))
}

/// Restore executors need current authority and process exclusion while they
/// hold replay buffers, but must be able to finish a quarantined replacement.
pub(crate) async fn require_control_runtime_lifetime(
    context: &impl StorageContext,
    options: &ControlRecoveryOptions,
) -> Result<RuntimeRecoveryLifetime, ApiError> {
    let isolation = match options.paths()? {
        Some((directory, key)) => {
            let isolation = runtime_isolation(directory, key, false).await?;
            let required = evidence(directory, key).await?;
            let current = storage_handle(context).capture_control_checkpoint().await?;
            if !covers_checkpoint(&current, required.checkpoint()) {
                return Err(unavailable(
                    "Restore authority is behind independently acknowledged control; stop producers and run --recover-control",
                ));
            }
            Some(isolation)
        }
        None => {
            require_unprotected_tasks(context).await?;
            None
        }
    };
    Ok(RuntimeRecoveryPermit { isolation }.into_runtime_lifetime())
}

pub(crate) async fn require_runtime_permit(
    context: &impl StorageContext,
    options: &ControlRecoveryOptions,
) -> Result<RuntimeRecoveryPermit, ApiError> {
    let isolation = match options.paths()? {
        Some((directory, key)) => Some(runtime_isolation(directory, key, false).await?),
        None => None,
    };
    let required = match options.paths()? {
        Some((directory, key)) => Some(evidence(directory, key).await?),
        None => None,
    };
    let capture = storage_handle(context).capture_control_checkpoint().await?;
    let current = capture.deletion().state();
    if required.is_none() {
        require_unprotected_tasks(context).await?;
    }
    if required
        .as_ref()
        .is_some_and(|required| !covers_checkpoint(&capture, required.checkpoint()))
    {
        return Err(unavailable(
            "Recovered control does not cover the latest independent checkpoint; run hubuum-admin --recover-control while all replicas remain stopped",
        ));
    }
    if let Some(required) = &required {
        require_activation_checkpoint(&capture, required.checkpoint())?;
    }
    let application = storage_handle(context).read_application_control().await?;
    if !application.is_released_for(current) {
        return Err(unavailable(
            "Retained deletion decisions restrict application exposure and worker execution; keep the deployment quarantined until lifecycle restrictions can be reapplied",
        ));
    }
    if !reapplication_is_protected(
        &capture,
        &application,
        required.as_ref().map(RecoveryEvidence::checkpoint),
    ) {
        return Err(unavailable(
            "Application release does not match independently protected reapplication; run --reapply-control",
        ));
    }
    Ok(RuntimeRecoveryPermit { isolation })
}

pub(crate) async fn recover(
    context: &impl StorageContext,
    directory: &Path,
    key_file: &Path,
) -> Result<ControlRecoveryReport, ApiError> {
    recover_with_archive_cleanup(context, directory, key_file, None).await
}

pub(crate) async fn recover_with_archive_cleanup(
    context: &impl StorageContext,
    directory: &Path,
    key_file: &Path,
    cleanup: Option<(Uuid, &Path)>,
) -> Result<ControlRecoveryReport, ApiError> {
    // Hold the independent publication lock through commit and read-back.
    // The exact predecessor fences a concurrent primary transition; any error
    // leaves the independent checkpoint intact and can be retried after restart.
    let isolation = runtime_isolation(directory, key_file, true).await?;
    let required = evidence(directory, key_file).await?;
    let storage = storage_handle(context);
    let before = storage.read_deletion_control().await?;
    let change = before.recover_from(required.state())
        .map_err(|_| unavailable("Control recovery conflicts with local lineage, epoch, or decisions; keep the deployment quarantined"))?;
    let fence = storage
        .recover_application_control(change, isolation.domain())
        .await?;
    let recovered = storage.read_deletion_control().await?;
    if !recovered.covers(required.state()) {
        return Err(unavailable(
            "Recovered authority read-back did not cover the checkpoint; keep the deployment quarantined",
        ));
    }
    if let Some(history) = required.checkpoint().history_lifecycle() {
        let snapshot = storage.capture_history_lifecycle().await?;
        let recovery = hubuum_storage_core::HistoryLifecycleRecovery::new(snapshot, history.clone())
            .map_err(|_| unavailable("History retention recovery conflicts with local authority; keep the deployment quarantined"))?;
        storage.recover_history_lifecycle(recovery).await?;
    }
    if let Some(tasks) = required.checkpoint().task_control() {
        let current = storage.read_task_control().await?;
        let change = TaskControlRecovery::new(current, tasks.clone()).map_err(|_| unavailable(
            "Task recovery conflicts with retained receipts or retention authority; keep the deployment quarantined",
        ))?;
        storage.recover_task_control(change).await?;
    }
    if !covers_checkpoint(
        &storage.capture_control_checkpoint().await?,
        required.checkpoint(),
    ) {
        return Err(unavailable(
            "Recovered task authority does not cover independent evidence; keep the deployment quarantined",
        ));
    }
    if let Some((publication, root)) = cleanup {
        let request = HistoryArchiveCleanupRequest::new(publication, fence, isolation.domain())?;
        reconcile_archive_cleanup(context, request, root).await?;
    }
    Ok(report(&recovered, required.state()))
}

#[cfg(unix)]
async fn reconcile_archive_cleanup(
    context: &impl StorageContext,
    request: HistoryArchiveCleanupRequest,
    root: &Path,
) -> Result<(), ApiError> {
    use crate::services::history::segments::RetainedHistorySegment;
    use hubuum_budget::ByteLimit;
    use hubuum_storage_core::{HistoryArchiveHandoffStatus, HistoryArchiveStorage};

    let storage = storage_handle(context);
    match storage.load_history_archive_handoff(&request).await? {
        HistoryArchiveHandoffStatus::Reconciled => return Ok(()),
        HistoryArchiveHandoffStatus::Published(handoff) => {
            let attempt = handoff.attempt();
            let (provider, intent) =
                recovery_provider(root, attempt.manifest(), attempt.encoded_intent()).await?;
            let proof = provider
                .verify_owned_publication(&intent, handoff.reference())
                .await
                .map_err(|_| {
                    unavailable(
                        "Cannot verify the original published filesystem copy; keep quarantine",
                    )
                })?;
            let mut budget = ByteLimit::new(HISTORY_ARCHIVE_PUBLICATION_BYTES as usize).start();
            let segment = RetainedHistorySegment::open(&provider, handoff.reference(), &mut budget)
                .await
                .map_err(|_| unavailable("Cannot reopen the catalogued history segment"))?;
            let identity = attempt.manifest().identity();
            let record = segment
                .claimed_collection_member(&provider, identity, &mut budget)
                .await
                .map_err(|_| unavailable("Cannot read the catalogued history version"))?
                .ok_or_else(|| {
                    unavailable(
                        "Published history segment does not contain the claimed collection version",
                    )
                })?;
            storage
                .settle_history_archive_handoff(handoff.after_readback(
                    &proof,
                    segment.format_version(),
                    &record.archive_frame(),
                )?)
                .await?;
            return Ok(());
        }
        HistoryArchiveHandoffStatus::Unrecorded => {}
    }
    let claim = storage.load_history_archive_cleanup(&request).await?;
    let (provider, intent) =
        recovery_provider(root, claim.manifest(), claim.encoded_intent()).await?;
    loop {
        if let Some(receipt) = provider.cancel_owned_step(&intent).await.map_err(|_| {
            unavailable("Cannot prove cleanup of the original filesystem attempt; keep quarantine")
        })? {
            storage
                .settle_history_archive_cleanup(claim.after_cleanup(&receipt)?)
                .await?;
            return Ok(());
        }
    }
}

#[cfg(unix)]
async fn recovery_provider(
    root: &Path,
    manifest: &HistoryArchivePublicationManifest,
    encoded: &[u8],
) -> Result<(FilesystemArtifactStore, ArtifactCreationIntent), ApiError> {
    let intent = ArtifactCreationIntent::decode(encoded)
        .map_err(|_| unavailable("Cannot decode the retained filesystem intent"))?;
    if intent.identity() != manifest.location()
        || intent.operation() != manifest.producer_id().as_bytes()
        || intent.incarnation() != manifest.original_history().incarnation().as_bytes()
        || *intent.request_commitment() != manifest.request_commitment()?
        || intent.limits().artifact_bytes() > HISTORY_ARCHIVE_PUBLICATION_BYTES
        || intent.limits().artifact_bytes() < manifest.source_bytes()
    {
        return Err(unavailable(
            "Filesystem intent differs from the original archive claim",
        ));
    }
    let provider =
        FilesystemArtifactStore::open_registered_destination(root, intent.identity().destination())
            .await
            .map_err(|_| unavailable("Cannot open the original filesystem provider"))?;
    Ok((provider, intent))
}

#[cfg(not(unix))]
async fn reconcile_archive_cleanup(
    _: &impl StorageContext,
    _: HistoryArchiveCleanupRequest,
    _: &Path,
) -> Result<(), ApiError> {
    Err(unavailable("Filesystem archive recovery requires Unix"))
}

#[derive(Serialize)]
pub(crate) struct ControlRecoveryReport {
    control_revision: i64,
    checkpoint_revision: i64,
    retained_intents: usize,
    authority_covered: bool,
    application_quarantine_released: bool,
}

pub(crate) async fn checkpoint(
    context: &impl StorageContext,
    directory: &Path,
    key_file: &Path,
    initialize: bool,
) -> Result<ControlRecoveryReport, ApiError> {
    let capture = storage_handle(context).capture_control_checkpoint().await?;
    let directory = directory.to_owned();
    let key_file = key_file.to_owned();
    tokio::task::spawn_blocking(move || {
        let repository = CheckpointRepository::open(&directory, &key_file)?;
        let checkpoint = repository.publish_control(&capture, initialize)?;
        Ok(report(capture.deletion().state(), checkpoint.state()))
    })
    .await
    .map_err(|_| unavailable("Checkpoint worker failed"))?
}

pub(crate) async fn verify(
    context: &impl StorageContext,
    directory: &Path,
    key_file: &Path,
) -> Result<ControlRecoveryReport, ApiError> {
    let required = evidence(directory, key_file).await?;
    let capture = storage_handle(context).capture_control_checkpoint().await?;
    if !covers_checkpoint(&capture, required.checkpoint()) {
        return Err(unavailable(
            "Recovered control does not cover the latest independent checkpoint; keep the deployment quarantined",
        ));
    }
    Ok(report(capture.deletion().state(), required.state()))
}

fn covers_checkpoint(
    current: &ControlCheckpointCapture,
    required: &repository::DurableCheckpoint,
) -> bool {
    required.history_lifecycle().is_none_or(|history| {
        current
            .history_lifecycle()
            .is_some_and(|current| current.covers(history))
    }) && current.deletion().state().covers(required.state())
        && required
            .task_control()
            .is_none_or(|tasks| current.task_control().covers(tasks))
}

fn reapplication_is_protected(
    current: &ControlCheckpointCapture,
    application: &ApplicationControlState,
    required: Option<&repository::DurableCheckpoint>,
) -> bool {
    let needs_proof = !current.deletion().state().intents().is_empty()
        || application.reapplication().is_some()
        || current.task_reapplication().is_some()
        || required.is_some_and(|checkpoint| {
            checkpoint.reapplication().is_some() || checkpoint.task_reapplication().is_some()
        });
    !needs_proof
        || required.is_some_and(|checkpoint| {
            application.reapplication() == checkpoint.reapplication()
                && current.task_reapplication() == checkpoint.task_reapplication()
        })
}

fn require_activation_checkpoint(
    current: &ControlCheckpointCapture,
    required: &repository::DurableCheckpoint,
) -> Result<(), ApiError> {
    if !matches!(
        current.task_control().activation(),
        TaskReceiptActivation::Disabled
    ) && required
        .task_control()
        .is_none_or(|tasks| tasks.activation() != current.task_control().activation())
    {
        return Err(unavailable(
            "Task receipt activation requires independent publication before producers start",
        ));
    }
    Ok(())
}

async fn require_unprotected_tasks(context: &impl StorageContext) -> Result<(), ApiError> {
    if !matches!(
        storage_handle(context)
            .read_task_receipt_activation()
            .await?,
        TaskReceiptActivation::Disabled
    ) {
        return Err(unavailable(
            "Protected task receipts require independent recovery configuration on every producer",
        ));
    }
    Ok(())
}

fn report(
    current: &DeletionControlState,
    required: &DeletionControlState,
) -> ControlRecoveryReport {
    ControlRecoveryReport {
        control_revision: current.revision(),
        checkpoint_revision: required.revision(),
        retained_intents: current.intents().len(),
        authority_covered: current.covers(required),
        application_quarantine_released: false,
    }
}

fn unavailable(message: &str) -> ApiError {
    ApiError::ServiceUnavailable(message.into())
}

fn invalid_control(error: StorageValidationError) -> ApiError {
    unavailable(&format!("Invalid protected control state: {error}"))
}

#[cfg(all(test, unix))]
pub(crate) mod tests;

/// Integration-only authority fixture. It exercises the real checkpoint,
/// exclusive isolation, recovery and reapplication paths without enabling
/// generic online intent admission or representing executor/removal evidence.
#[cfg(feature = "integration-test-support")]
pub(crate) async fn prepare_history_read_fixture(
    storage: &impl StorageContext,
    required: hubuum_storage_core::HistoryLifecycleAuthority,
    directory: &Path,
    key: &Path,
) -> Result<(), ApiError> {
    // This prepares restrictions and protected exact replay for fixture-owned
    // history. It is not native selection/input-budget qualification.
    // Use genuine isolation/quarantine and sign the actual native capture;
    // never override a captured component or initialize acknowledged authority.
    let isolation = runtime_isolation(directory, key, true).await?;
    let storage = storage_handle(storage);
    let before = storage.read_deletion_control().await?;
    let change = before.recover_from(&before).map_err(invalid_control)?;
    storage
        .recover_application_control(change, isolation.domain())
        .await?;
    let snapshot = storage.capture_history_lifecycle().await?;
    let recovery = hubuum_storage_core::HistoryLifecycleRecovery::new(snapshot, required)
        .map_err(invalid_control)?;
    storage.recover_history_lifecycle(recovery).await?;
    checkpoint(&storage, directory, key, false).await?;
    reapply(&storage, directory, key).await?;
    Ok(())
}
