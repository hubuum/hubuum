//! Prepare the bounded, private result of a claimed archive query.
#[cfg(test)]
mod contract;

use super::*;
use crate::models::{Collection, NewTaskEventRecord, TaskKind, TaskResultCounts, TaskStatus};
use crate::services::artifacts::{TaskOutput, TaskPublication, error as artifact_error};
use crate::services::tasks::{ClaimedTask, TaskStateChange, complete_task};
use hubuum_artifacts::{ArtifactReader, ArtifactWriter, VerifiedArtifact, verify};
use hubuum_domain::VersionIdentity;
use hubuum_storage_core::{
    HISTORY_ARCHIVE_ROW_BYTES, HistoryArchiveTaskResultPublication, StorageTaskCompletionPayload,
    history_archive_encoded_bytes,
};
use serde::Serialize;
use utoipa::ToSchema;

// The source row has already been bounded, but the public envelope adds clocks,
// version and selection. Reserve the complete encoded document before writing.
const RESULT_BYTES: usize = HISTORY_ARCHIVE_ROW_BYTES + 4096;

#[derive(Serialize, ToSchema)]
pub(crate) struct ArchiveTaskDocument<'a> {
    capture_id: Uuid,
    selection: &'a HistoryArchiveSelection,
    /// Absent from documents produced before captured generations were included.
    #[schema(required = false, value_type = i64, minimum = 0)]
    catalog_generation: HistoryArchiveCatalogGeneration,
    captured_at: DateTime<Utc>,
    coverage: HistoryArchiveCoverageState,
    row: Option<ArchiveCollectionVersion>,
}

#[derive(Serialize, ToSchema)]
struct ArchiveCollectionVersion {
    version: VersionIdentity,
    valid_from: DateTime<Utc>,
    valid_to: Option<DateTime<Utc>>,
    collection: Collection,
}

impl ArchiveTaskDocument<'_> {
    fn encode(
        capture: HistoryArchiveCapture,
        prepared: &PreparedArchiveRead,
    ) -> Result<Vec<u8>, StorageError> {
        if capture.read_budget_root().is_some()
            || prepared
                .row
                .as_ref()
                .is_some_and(|row| row.grouped.is_some())
        {
            return Err(StorageError::unavailable(
                "Grouped reads cannot produce task output",
            ));
        }
        let document = ArchiveTaskDocument {
            capture_id: capture.id(),
            selection: capture.selection(),
            catalog_generation: capture.generation(),
            captured_at: capture.captured_at(),
            coverage: prepared.outcome.coverage(),
            row: prepared.row.as_ref().map(|row| ArchiveCollectionVersion {
                version: row.value.identity().version(),
                valid_from: row.value.valid_from(),
                valid_to: row.value.valid_to(),
                collection: Collection::from(row.value.collection().clone()),
            }),
        };
        history_archive_encoded_bytes(&document, RESULT_BYTES)
    }
}

/// A sealed, independently read-back result still owned by its original task
/// lease. Its source owner stays attached until final publication or cleanup.
pub struct StagedArchiveTaskResult {
    result: HistoryArchiveResult,
    output: TaskOutput,
    publication: TaskPublication,
    verified: VerifiedArtifact,
}

impl StagedArchiveTaskResult {
    pub fn byte_size(&self) -> u64 {
        self.verified.manifest().byte_size()
    }

    pub fn sha256(&self) -> [u8; 32] {
        *self.verified.manifest().stream_digest()
    }

    #[cfg(all(test, feature = "integration-test-support"))]
    pub(crate) fn sealed_result(&self) -> &VerifiedArtifact {
        &self.verified
    }

    /// Abort the exact lease-owned staging attempt before returning the joined
    /// source read to its supervisor. Failure leaves its obligation outstanding.
    pub async fn discard(mut self) -> Result<HistoryArchiveResult, ApiError> {
        self.output.abort(&mut self.publication).await?;
        Ok(self.result)
    }

    /// Reauthorize the prepared document immediately before the lease-fenced
    /// commit. Release the reader only after its producer joined and the output
    /// driver confirmed publication or accepted cleanup of the staging attempt.
    pub async fn publish<S: AuthzSubject + ?Sized>(
        mut self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        task: &ClaimedTask,
        retention_seconds: u64,
    ) -> Result<TaskStatus, ApiError> {
        let query = &self.result.prepared.query;
        let storage = query.storage.clone();
        let completion = async {
            let active = query
                .permit
                .reenter_scope(&storage.current_execution_scope())?;
            storage
                .run_in_scope(active, async {
                    let capture = query.checked(context, subject, scopes).await?;
                    let window = query.read_window.ok_or_else(|| {
                        ApiError::NotFound("Archive task source unavailable".into())
                    })?;
                    let payload = HistoryArchiveTaskResultPublication::new(
                        &capture,
                        window,
                        self.result.prepared.outcome,
                        &query.permit,
                        self.verified,
                        retention_seconds,
                    )?;
                    let finished = complete_task(
                        context,
                        task,
                        TaskStateChange::new(
                            TaskStatus::Succeeded,
                            TaskResultCounts::from_outcomes(1, 0)?,
                        )
                        .summary("Archive result ready")
                        .started_at(task.started_at),
                        NewTaskEventRecord {
                            event_type: TaskStatus::Succeeded.as_str().into(),
                            message: "Archive result ready".into(),
                            data: None,
                        },
                        StorageTaskCompletionPayload::ArchiveQuery(Box::new(payload)),
                    )
                    .await?;
                    TaskStatus::from_db(&finished.status)
                })
                .await
        }
        .await;
        let owner = self.result.prepared.query.owner;
        let joined = self.result.task_joined.confirm(&owner);
        drop(self.result.prepared.row);
        let driver = async {
            let status = self.output.finish(&mut self.publication, completion).await;
            self.publication.confirm_output()?;
            Ok(status)
        };
        let (completed, status) = owner
            .after_drained_with_evidence(driver, std::future::ready(joined))
            .await?;
        storage
            .settle_history_producer(completed.producer())
            .await?;
        storage
            .settle_history_publication(completed.into_publication())
            .await?;
        status
    }
}

impl HistoryArchiveResult {
    /// Materialize only the public collection projection. Recheck the captured
    /// authority and the current subscription after all artifact I/O.
    pub async fn stage_task_result<S: AuthzSubject + ?Sized>(
        mut self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        task: &ClaimedTask,
    ) -> Result<StagedArchiveTaskResult, ApiError> {
        let query = &self.prepared.query;
        if task.kind != TaskKind::ArchiveQuery.as_str()
            || task
                .identity
                .is_none_or(|id| id.as_bytes() != query.id.as_bytes())
        {
            return Err(ApiError::NotFound("History request unavailable".into()));
        }
        let storage = query.storage.clone();
        let scope = query
            .permit
            .reenter_scope(&storage.current_execution_scope())?;
        storage
            .run_in_scope(scope, async {
                let capture = self
                    .prepared
                    .query
                    .checked(context, subject, scopes)
                    .await?;
                self.prepared
                    .query
                    .bind_current_subscription(&capture)
                    .await?;
                if capture.task_id() != Some(task.lease().task_id()) {
                    return Err(ApiError::NotFound("History request unavailable".into()));
                }
                let expires = self
                    .prepared
                    .query
                    .read_window
                    .map_or(capture.available_until(), ArchiveReadWindow::until);
                if expires <= Utc::now()
                    || self.prepared.outcome.coverage() == HistoryArchiveCoverageState::Expired
                {
                    return Err(ApiError::Gone(
                        "Archive input expired before result staging".into(),
                    ));
                }

                let mut publication = TaskPublication::admit(&storage, None).await?;
                let output = TaskOutput::begin(
                    &mut publication,
                    task,
                    RESULT_BYTES,
                    RESULT_BYTES as u64,
                    expires,
                )
                .await?;
                let verified = async {
                    let encoded = ArchiveTaskDocument::encode(capture, &self.prepared)?;
                    let mut writer = ArtifactWriter::new(
                        output.store.as_ref(),
                        output.identity.clone(),
                        output.limits,
                    )
                    .await
                    .map_err(artifact_error)?;
                    writer.write(&encoded).await.map_err(artifact_error)?;
                    drop(encoded);
                    let manifest = writer.seal().await.map_err(artifact_error)?;
                    let verified = verify(output.store.as_ref(), &manifest)
                        .await
                        .map_err(artifact_error)?;
                    let latest = self
                        .prepared
                        .query
                        .checked(context, subject, scopes)
                        .await?;
                    if latest.coverage(Utc::now()) == HistoryArchiveCoverageState::Expired
                        || Utc::now() >= expires
                    {
                        return Err(ApiError::Gone(
                            "Archive input expired during result staging".into(),
                        ));
                    }
                    Ok(verified)
                }
                .await;
                match verified {
                    Ok(verified) => Ok(StagedArchiveTaskResult {
                        result: self,
                        output,
                        publication,
                        verified,
                    }),
                    Err(error) => {
                        output.abort(&mut publication).await?;
                        Err(error)
                    }
                }
            })
            .await
    }
}

/// Bounded, verified JSON held with its admitted reader through delivery.
pub struct ArchiveTaskDownload {
    body: ArchiveDownloadBody,
    _owner: HistoryArchiveExecutionOwner,
}

impl ArchiveTaskDownload {
    pub fn bytes(&self) -> &[u8] {
        &self.body.bytes
    }
    pub fn ready_at(&self) -> DateTime<Utc> {
        self.body.ready_at
    }
    pub fn expires_at(&self) -> DateTime<Utc> {
        self.body.expires_at
    }

    pub async fn read<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        task: TaskIdentity,
        owner: HistoryArchiveExecutionOwner,
    ) -> Result<Self, ApiError> {
        let body =
            ArchiveDownloadBody::read(context, subject, scopes, task, owner.permit()).await?;
        Ok(Self {
            body,
            _owner: owner,
        })
    }
}

/// The calling HTTP supervisor retains the original archive owner until the
/// response producer and physical connection driver both confirm completion.
pub(crate) struct ArchiveDownloadBody {
    pub(crate) bytes: Vec<u8>,
    pub(crate) digest: [u8; 32],
    pub(crate) ready_at: DateTime<Utc>,
    pub(crate) expires_at: DateTime<Utc>,
}

impl ArchiveDownloadBody {
    pub(crate) async fn read<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        task: TaskIdentity,
        permit: &HistoryArchiveExecutionPermit,
    ) -> Result<Self, ApiError> {
        let storage = storage_handle(context);
        let active = permit.reenter_scope(&storage.current_execution_scope())?;
        storage
            .run_in_scope(active, async {
                let actor = principal(context, subject).await?;
                let lookup = || storage.history_archive_task_result(task, actor, permit);
                let result = lookup().await?.ok_or_else(archive_unavailable)?;
                let check = async || {
                    authorize_task_source(
                        context,
                        subject,
                        scopes,
                        result.task_id(),
                        Uuid::from_bytes(*task.as_bytes()),
                        result.scope().collection(),
                    )
                    .await?;
                    authorize_retained_source(
                        context,
                        subject,
                        scopes,
                        task,
                        result.scope(),
                        permit,
                    )
                    .await?;
                    if Utc::now() >= result.expires_at()
                        || lookup().await?.as_ref() != Some(&result)
                    {
                        return Err(archive_unavailable());
                    }
                    Ok(())
                };
                check().await?;
                let store = storage.artifact_store();
                let mut reader = ArtifactReader::open(store.as_ref(), result.reference())
                    .await
                    .map_err(artifact_error)?;
                let size = reader.manifest().byte_size();
                if size > RESULT_BYTES as u64 {
                    return Err(ApiError::InternalServerError(
                        "Archive result exceeds its byte limit".into(),
                    ));
                }
                let mut bytes = Vec::with_capacity(size as usize);
                while let Some(block) = reader.next_block().await.map_err(artifact_error)? {
                    bytes.extend_from_slice(&block);
                }
                check().await?;
                Ok(Self {
                    bytes,
                    digest: *reader.manifest().stream_digest(),
                    ready_at: result.ready_at(),
                    expires_at: result.expires_at(),
                })
            })
            .await
    }
}
