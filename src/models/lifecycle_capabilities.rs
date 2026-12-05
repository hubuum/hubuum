use hubuum_storage_core::{HistoryPolicyPreview, HistoryPreviewImpact};
use serde::Serialize;
use utoipa::ToSchema;

use crate::config::artifacts::ArchiveColdRetrieval;
use crate::config::running::RunningConfig;
use crate::extractors::UnscopedRuntimeAdmin;
use crate::models::history_lifecycle::HISTORY_LIFECYCLE_MAX_REQUEST_BYTES;
use crate::permissions::AppContext;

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
            self.history_management = Some(HistoryManagementCapabilities {
                list_policies: LifecycleAvailability::Available,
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
