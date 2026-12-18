use std::{collections::BTreeSet, path::PathBuf, str::FromStr, sync::Arc};

use clap::{Args, ValueEnum};
use hubuum_artifacts::DestinationId;
use hubuum_storage_core::artifacts::ArtifactLimits;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::errors::ApiError;

/// Cold retrieval modes supported by this server release.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, ToSchema, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum ArchiveColdRetrieval {
    #[default]
    Disabled,
}

// Unix workers use the registered store for verified publication as well as reads.
#[cfg(unix)]
pub(crate) type RegisteredHistoryStore = hubuum_artifacts::FilesystemArtifactStore;
#[cfg(not(unix))]
pub(crate) type RegisteredHistoryStore = dyn hubuum_artifacts::ArtifactStore;

/// A writable assignment and any draining destinations serving existing references.
#[derive(Args, Clone, Default, Deserialize)]
pub(crate) struct HistoryArchiveFilesystems {
    /// Registered warm archive destination and private directory (UUID=ABSOLUTE_DIRECTORY).
    #[arg(
        id = "history_archive_filesystem",
        long = "history-archive-filesystem",
        env = "HUBUUM_HISTORY_ARCHIVE_FILESYSTEM",
        value_name = "UUID=ABSOLUTE_DIRECTORY",
        hide_env_values = true
    )]
    #[serde(rename = "history_archive_filesystem")]
    pub(crate) active: Option<HistoryArchiveFilesystem>,
    /// Additional registered warm archives for reading existing references. Repeat for each destination.
    #[arg(
        id = "history_archive_filesystem_readers",
        long = "history-archive-filesystem-reader",
        env = "HUBUUM_HISTORY_ARCHIVE_FILESYSTEM_READERS",
        value_name = "UUID=ABSOLUTE_DIRECTORY",
        value_delimiter = '\n',
        hide_env_values = true
    )]
    #[serde(default, rename = "history_archive_filesystem_readers")]
    pub(crate) readers: Vec<HistoryArchiveFilesystem>,
}

/// One immutable destination served from an existing private Unix artifact root.
#[derive(Clone, Deserialize)]
#[serde(try_from = "String")]
pub(crate) struct HistoryArchiveFilesystem {
    destination: DestinationId,
    directory: PathBuf,
}

impl FromStr for HistoryArchiveFilesystem {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (id, directory) = value
            .split_once('=')
            .ok_or("expected UUID=ABSOLUTE_DIRECTORY")?;
        let destination = DestinationId::try_from(id.to_owned())
            .map_err(|_| "invalid archive destination UUID")?;
        let directory = PathBuf::from(directory);
        if !directory.is_absolute() {
            return Err("archive directory must be absolute");
        }
        Ok(Self {
            destination,
            directory,
        })
    }
}

impl TryFrom<String> for HistoryArchiveFilesystem {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl HistoryArchiveFilesystem {
    pub(crate) const fn destination(&self) -> DestinationId {
        self.destination
    }

    pub(crate) fn validate_bindings(
        active: Option<&Self>,
        readers: &[Self],
    ) -> Result<(), ApiError> {
        let mut destinations = BTreeSet::new();
        if active
            .into_iter()
            .chain(readers)
            .any(|config| !destinations.insert(config.destination))
        {
            return Err(ApiError::BadRequest(
                "Each history archive filesystem destination must be configured once".into(),
            ));
        }
        Ok(())
    }

    pub(crate) async fn open(
        &self,
    ) -> Result<(DestinationId, Arc<RegisteredHistoryStore>), ApiError> {
        #[cfg(unix)]
        {
            let store = hubuum_artifacts::FilesystemArtifactStore::open_registered_destination(
                &self.directory,
                self.destination,
            )
            .await
            .map_err(|error| {
                ApiError::BadRequest(format!(
                    "Cannot open registered history archive destination: {error}"
                ))
            })?;
            Ok((self.destination, Arc::new(store)))
        }
        #[cfg(not(unix))]
        {
            let _ = (&self.directory, self.destination);
            Err(ApiError::BadRequest(
                "Filesystem archive reads require Unix".into(),
            ))
        }
    }
}

/// Operational admission limits. Retained manifests use a stable format ceiling,
/// so lowering these limits never changes which existing outputs can be read.
#[derive(Args, Clone, Debug, Deserialize, Serialize, ToSchema)]
#[serde(default)]
pub struct ArtifactOptions {
    /// Select the archive cold retrieval mode. This release supports only disabled.
    #[arg(
        long = "archive-cold-retrieval",
        env = "HUBUUM_ARCHIVE_COLD_RETRIEVAL",
        value_enum,
        default_value = "disabled"
    )]
    pub cold_retrieval: ArchiveColdRetrieval,
    /// How long a verified archive task result remains available after publication.
    #[arg(
        long,
        env = "HUBUUM_ARCHIVE_RESULT_RETENTION_SECONDS",
        default_value_t = 172_800
    )]
    pub archive_result_retention_seconds: u64,
    #[arg(long, env = "HUBUUM_ARTIFACT_MAX_SPOOL_BYTES", default_value_t = 256 * 1024 * 1024)]
    pub max_spool_bytes: u64,
    #[arg(long, env = "HUBUUM_ARTIFACT_WORKER_RESIDENT_BYTES", default_value_t = 4 * 1024 * 1024 * 1024)]
    pub worker_resident_bytes: u64,
}
impl Default for ArtifactOptions {
    fn default() -> Self {
        Self {
            cold_retrieval: ArchiveColdRetrieval::Disabled,
            archive_result_retention_seconds: 172_800,
            max_spool_bytes: 256 * 1024 * 1024,
            worker_resident_bytes: 4 * 1024 * 1024 * 1024,
        }
    }
}
impl ArtifactOptions {
    pub(super) fn validate(
        &self,
        export_bytes: usize,
        backup_bytes: usize,
    ) -> Result<(), ApiError> {
        hubuum_storage_core::StorageOutputAvailability::after_ready_seconds(
            self.archive_result_retention_seconds,
        )
        .and_then(|window| window.expires_at(chrono::Utc::now()))
        .map_err(|error| ApiError::BadRequest(error.to_string()))?;
        let ceiling = ArtifactLimits::format_ceiling().artifact_bytes();
        if self.max_spool_bytes == 0
            || self.max_spool_bytes > ceiling
            || self.worker_resident_bytes == 0
            || self.worker_resident_bytes > i64::MAX as u64
            || export_bytes as u64 > ceiling
            || backup_bytes as u64 > ceiling
        {
            return Err(ApiError::BadRequest(
                "Artifact limits exceed the supported format/admission bounds".into(),
            ));
        }
        let manifest_bytes = |bytes: usize| {
            if bytes as u64 <= ArtifactLimits::default().artifact_bytes() {
                ArtifactLimits::default().manifest_bytes() as u64
            } else {
                ArtifactLimits::format_ceiling().manifest_bytes() as u64
            }
        };
        let export_reservation = export_bytes as u64
            + self.max_spool_bytes.max(export_bytes as u64)
            + manifest_bytes(export_bytes);
        let backup_reservation = 2 * backup_bytes as u64 + manifest_bytes(backup_bytes);
        if export_reservation.max(backup_reservation) > self.worker_resident_bytes {
            return Err(ApiError::BadRequest(
                "Artifact worker resident bytes must cover one configured output, manifest and spool"
                    .into(),
            ));
        }
        Ok(())
    }
    #[cfg(any(test, feature = "integration-test-support"))]
    pub(super) fn from_environment() -> Result<Self, ApiError> {
        use clap::Parser;
        #[derive(Parser)]
        struct Environment {
            #[command(flatten)]
            options: ArtifactOptions,
        }
        Environment::try_parse_from(["hubuum-artifacts"])
            .map(|args| args.options)
            .map_err(|error| ApiError::BadRequest(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;
    #[rstest]
    #[case("invalid=/archive")]
    #[case("00000000-0000-0000-0000-000000000000=/archive")]
    #[case("24cdb492-ab19-49b2-8455-397cc61151f0")]
    #[case("24cdb492-ab19-49b2-8455-397cc61151f0=relative/path")]
    #[case("24cdb492-ab19-49b2-8455-397cc61151f0=")]
    fn filesystem_archive_config_requires_a_destination_and_absolute_path(#[case] input: &str) {
        assert!(input.parse::<HistoryArchiveFilesystem>().is_err());
    }

    #[rstest]
    #[case::active_and_reader(true)]
    #[case::two_readers(false)]
    fn archive_bindings_reject_duplicate_destination_uuids(#[case] active: bool) {
        let id = String::from(DestinationId::generate());
        let directory = std::env::temp_dir();
        let [first, second] = ["first", "second"].map(|name| {
            format!("{id}={}", directory.join(name).display())
                .parse::<HistoryArchiveFilesystem>()
                .unwrap()
        });
        let result = if active {
            HistoryArchiveFilesystem::validate_bindings(Some(&first), &[second])
        } else {
            HistoryArchiveFilesystem::validate_bindings(None, &[first, second])
        };
        assert!(result.is_err());
    }

    #[cfg(unix)]
    #[test]
    fn filesystem_archive_config_preserves_equals_in_directory() {
        use crate::config::{AppConfig, running::RunningConfig};
        use clap::Parser;
        let _lock = crate::config::TEST_ENV_LOCK.lock().unwrap();
        let directory = "/private/archive=warm";
        let id = DestinationId::generate();
        let option = format!("{}={directory}", String::from(id));
        let reader_id = DestinationId::generate();
        let reader = format!("{}=/private/previous=warm", String::from(reader_id));
        let second = format!("{}=/private/older", String::from(DestinationId::generate()));
        let config = AppConfig::try_parse_from([
            "hubuum-server",
            "--history-archive-filesystem",
            &option,
            "--history-archive-filesystem-reader",
            &reader,
            "--history-archive-filesystem-reader",
            &second,
        ])
        .unwrap();
        let selected = config.archive_filesystems.active.as_ref().unwrap();
        assert_eq!(selected.destination, id);
        assert_eq!(selected.directory, PathBuf::from(directory));
        let running = serde_json::to_value(RunningConfig::from(&config)).unwrap();
        assert_eq!(running["history_archive_filesystem_configured"], true);
        assert_eq!(running["history_archive_filesystem_readers"], 2);
        assert!(!running.to_string().contains("/private/previous"));
        assert!(!running.to_string().contains(&String::from(reader_id)));
        assert!(!running.to_string().contains(directory));
        assert!(!running.to_string().contains(&String::from(id)));
    }

    #[rstest]
    #[case(0, 4 << 30)]
    #[case(65 << 30, 128 << 30)]
    #[case(1 << 30, 1 << 30)]
    fn invalid_or_unfulfillable_admission_limits_fail(#[case] spool: u64, #[case] worker: u64) {
        assert!(
            ArtifactOptions {
                max_spool_bytes: spool,
                worker_resident_bytes: worker,
                ..ArtifactOptions::default()
            }
            .validate(1 << 30, 1 << 30)
            .is_err()
        );
    }
}
