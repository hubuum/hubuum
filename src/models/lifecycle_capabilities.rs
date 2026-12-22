use hubuum_artifacts::DestinationId;
use hubuum_storage_core::{HistoryPolicyPreview, HistoryPreviewImpact};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::config::artifacts::ArchiveColdRetrieval;
use crate::config::running::RunningConfig;
use crate::errors::ApiError;
use crate::extractors::UnscopedRuntimeAdmin;
use crate::models::history_lifecycle::HISTORY_LIFECYCLE_MAX_REQUEST_BYTES;
use crate::permissions::AppContext;
use crate::services::archive::HistoryArchiveReaders;

#[derive(Clone, Copy, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LifecycleAvailability {
    Available,
    Disabled,
    Unconfigured,
    Unsupported,
}

/// Public archived-history query modes. Ordinary hot-history routes are independent.
#[derive(Serialize, ToSchema)]
pub(crate) struct ArchiveQueryModes {
    exact_version: LifecycleAvailability,
    as_of: LifecycleAvailability,
    timeline: LifecycleAvailability,
    predicate: LifecycleAvailability,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct LifecycleCapabilities {
    task_discovery: LifecycleAvailability,
    /// Supports X-Hubuum-Expected-Task-Identity on task actions and result reads.
    task_identity_precondition: LifecycleAvailability,
    archive_queries: ArchiveQueryModes,
    /// Present only for unscoped runtime administrators.
    #[serde(skip_serializing_if = "Option::is_none")]
    erasure_receipt: Option<LifecycleAvailability>,
    /// Current-catalog version discovery for unscoped runtime administrators.
    #[serde(skip_serializing_if = "Option::is_none")]
    archive_catalog_preview: Option<LifecycleAvailability>,
    /// Deployment information visible to unscoped human administrators.
    #[serde(skip_serializing_if = "Option::is_none")]
    history_management: Option<HistoryManagementCapabilities>,
}

impl LifecycleCapabilities {
    pub(crate) fn for_authenticated_session(archive_reads: bool) -> Self {
        let archive = if archive_reads {
            LifecycleAvailability::Available
        } else {
            LifecycleAvailability::Unsupported
        };
        Self {
            task_discovery: LifecycleAvailability::Available,
            task_identity_precondition: LifecycleAvailability::Available,
            archive_queries: ArchiveQueryModes {
                exact_version: archive,
                as_of: archive,
                timeline: LifecycleAvailability::Unsupported,
                predicate: LifecycleAvailability::Unsupported,
            },
            erasure_receipt: None,
            archive_catalog_preview: None,
            history_management: None,
        }
    }

    pub(crate) fn with_administration(
        mut self,
        admin: &UnscopedRuntimeAdmin,
        context: &AppContext,
        config: &RunningConfig,
    ) -> Self {
        let protected = if context.history_retention().configured() {
            LifecycleAvailability::Available
        } else {
            LifecycleAvailability::Unconfigured
        };
        self.erasure_receipt = Some(protected);
        self.archive_catalog_preview = Some(self.archive_queries.exact_version);
        if admin.principal().is_human() {
            let preview_warm_migration = match self.archive_queries.exact_version {
                LifecycleAvailability::Available
                    if config.history_archive_filesystem_configured
                        && config.history_archive_filesystem_readers > 0 =>
                {
                    LifecycleAvailability::Available
                }
                LifecycleAvailability::Available => LifecycleAvailability::Unconfigured,
                state => state,
            };
            self.history_management = Some(HistoryManagementCapabilities {
                list_policies: LifecycleAvailability::Available,
                list_warm_filesystems: LifecycleAvailability::Available,
                preview_warm_migration,
                run_warm_migration: match preview_warm_migration {
                    LifecycleAvailability::Available if !cfg!(unix) => {
                        LifecycleAvailability::Unsupported
                    }
                    LifecycleAvailability::Available
                        if !context.backend().uses_online_history() =>
                    {
                        LifecycleAvailability::Disabled
                    }
                    LifecycleAvailability::Available => protected,
                    state => state,
                },
                inspect: LifecycleAvailability::Available,
                preview_policy: LifecycleAvailability::Available,
                apply_policy: protected,
                manage_holds: protected,
                size_accounting: protected,
                run_hot_expiry: if context.backend().uses_online_history() {
                    protected
                } else {
                    LifecycleAvailability::Disabled
                },
                max_request_bytes: HISTORY_LIFECYCLE_MAX_REQUEST_BYTES,
                max_preview_rows: HistoryPreviewImpact::MAX_SCANNED,
                max_preview_samples: HistoryPreviewImpact::MAX_SAMPLES,
                preview_lifetime_seconds: HistoryPolicyPreview::LIFETIME_SECONDS,
                warm_filesystem_configured: config.history_archive_filesystem_configured,
                warm_filesystem_readers: config.history_archive_filesystem_readers,
                cold_retrieval: config.artifacts.cold_retrieval,
            });
        }
        self
    }
}

#[derive(Serialize, ToSchema)]
pub(crate) struct HistoryManagementCapabilities {
    list_policies: LifecycleAvailability,
    list_warm_filesystems: LifecycleAvailability,
    preview_warm_migration: LifecycleAvailability,
    run_warm_migration: LifecycleAvailability,
    inspect: LifecycleAvailability,
    preview_policy: LifecycleAvailability,
    apply_policy: LifecycleAvailability,
    manage_holds: LifecycleAvailability,
    size_accounting: LifecycleAvailability,
    run_hot_expiry: LifecycleAvailability,
    max_request_bytes: usize,
    max_preview_rows: u32,
    max_preview_samples: usize,
    preview_lifetime_seconds: i64,
    /// Whether this replica has an active warm filesystem destination.
    warm_filesystem_configured: bool,
    /// Additional registered destinations that can serve previously captured references.
    warm_filesystem_readers: usize,
    cold_retrieval: ArchiveColdRetrieval,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WarmFilesystemListRequest {
    after: Option<DestinationId>,
    limit: Option<u16>,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct WarmFilesystemPage {
    #[schema(max_items = 100)]
    destinations: Vec<WarmFilesystemEntry>,
    /// Exclusive destination UUID for the next page on this replica.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = "uuid")]
    next_after: Option<DestinationId>,
}

#[derive(Serialize, ToSchema)]
struct WarmFilesystemEntry {
    #[schema(value_type = String, format = "uuid")]
    destination: DestinationId,
    role: WarmFilesystemRole,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum WarmFilesystemRole {
    /// Serves existing references and accepts eligible new archive publications.
    Active,
    /// Serves existing references while new publications use another assignment.
    ReadOnly,
}

impl WarmFilesystemListRequest {
    pub(crate) fn page(
        &self,
        readers: &HistoryArchiveReaders,
    ) -> Result<WarmFilesystemPage, ApiError> {
        let limit = self.limit.unwrap_or(100);
        if !(1..=100).contains(&limit) {
            return Err(ApiError::BadRequest(
                "Warm filesystem page limit must be between 1 and 100".into(),
            ));
        }
        let mut remaining = readers.filesystem_destinations_after(self.after);
        let destinations: Vec<_> = remaining
            .by_ref()
            .take(usize::from(limit))
            .map(|destination| {
                let role = if Some(destination) == readers.filesystem_destination() {
                    WarmFilesystemRole::Active
                } else {
                    WarmFilesystemRole::ReadOnly
                };
                WarmFilesystemEntry { destination, role }
            })
            .collect();
        let next_after = remaining
            .next()
            .and_then(|_| destinations.last())
            .map(|last| last.destination);
        Ok(WarmFilesystemPage {
            destinations,
            next_after,
        })
    }
}
