use super::test_environment::in_test_environment;
use std::collections::BTreeSet;

use clap::Parser;
use hubuum_domain::ResourceRevision;
use hubuum_events_core::EventContext;
use rstest::rstest;

use crate::models::runtime_settings::PaginationSettingsRequest;
use crate::pagination::PageLimits;

#[cfg(feature = "login-rate-limit-valkey")]
use super::LoginRateLimitBackendKind;
use super::{
    AppConfig, DEFAULT_DB_POOL_ACQUIRE_TIMEOUT_MS, DEFAULT_EVENT_DELIVERY_BATCH_SIZE,
    DEFAULT_EVENT_DELIVERY_LOCK_TIMEOUT_MS, DEFAULT_EVENT_DELIVERY_MAX_ATTEMPTS,
    DEFAULT_EVENT_DELIVERY_POLL_INTERVAL_MS, DEFAULT_EVENT_DELIVERY_RETENTION_DAYS,
    DEFAULT_EVENT_DELIVERY_RETRY_BACKOFF_BASE_MS, DEFAULT_EVENT_DELIVERY_RETRY_BACKOFF_MAX_MS,
    DEFAULT_EVENT_DELIVERY_TRANSPORT_TIMEOUT_MS, DEFAULT_EVENT_DELIVERY_WORKERS,
    DEFAULT_EVENT_FANOUT_BATCH_SIZE, DEFAULT_EVENT_FANOUT_LOCK_TIMEOUT_MS,
    DEFAULT_EVENT_FANOUT_POLL_INTERVAL_MS, DEFAULT_EVENT_FANOUT_WORKERS,
    DEFAULT_EVENT_RETENTION_DAYS, DEFAULT_EVENT_RETENTION_FILE_ARCHIVE_ENABLED,
    DEFAULT_EVENT_RETENTION_PURGE_BATCH_SIZE, DEFAULT_EVENT_RETENTION_PURGE_ENABLED,
    DEFAULT_EVENT_RETENTION_PURGE_INTERVAL_SECONDS, DEFAULT_EXPORT_MAX_ACTIVE_TASKS_PER_USER,
    DEFAULT_EXPORT_MAX_OUTPUT_BYTES, DEFAULT_IMPORT_MAX_ACTIVE_TASKS_PER_USER,
    DEFAULT_LOGIN_RATE_LIMIT_MAX_ATTEMPTS, DEFAULT_LOGIN_RATE_LIMIT_WINDOW_SECONDS,
    DEFAULT_MAX_TOKEN_LIFETIME_HOURS, DEFAULT_PAGE_LIMIT,
    DEFAULT_REMOTE_CALL_MAX_ACTIVE_TASKS_PER_USER, DEFAULT_TASK_POLL_INTERVAL_MS,
    DEFAULT_TOKEN_LIFETIME_HOURS, DEFAULT_TOKEN_RETENTION_DAYS,
    DEFAULT_TOKEN_RETENTION_PURGE_BATCH_SIZE, DEFAULT_TOKEN_RETENTION_PURGE_ENABLED,
    DEFAULT_TOKEN_RETENTION_PURGE_INTERVAL_SECONDS, DatabaseRoleMode, MAX_PAGE_LIMIT, RuntimeRole,
    StorageBackendKind, TlsBackend, default_actix_workers, default_task_workers,
    get_config_from_env, token_hash_key_bytes, token_hash_key_is_ephemeral,
};

#[rstest]
#[case("HUBUUM_DB_POOL_SIZE", "not-a-number")]
#[case("HUBUUM_AUTH_BROWSER", "invalid-json")]
#[case("HUBUUM_TRACING_PROPAGATE_OUTBOUND", "perhaps")]
#[case("HUBUUM_ARTIFACT_MAX_SPOOL_BYTES", "invalid-size")]
#[case("HUBUUM_HISTORY_ARCHIVE_FILESYSTEM", "missing-assignment")]
#[case("HUBUUM_TASK_BACKUP_EXECUTION_TIMEOUT_SECONDS", "invalid-duration")]
fn test_configuration_rejects_malformed_server_options(#[case] key: &str, #[case] value: &str) {
    if !in_test_environment(&[(key, Some(value))]) {
        return;
    }
    assert!(AppConfig::try_parse_from(["hubuum-server"]).is_err());
    assert!(get_config_from_env().is_err());
}

#[test]
fn server_preserves_explicit_database_url_provenance() {
    use clap::CommandFactory;
    let matches = AppConfig::command()
        .try_get_matches_from(["hubuum-server", "--database-url", "postgres://cli/db"])
        .unwrap();
    let parsed = AppConfig::from_cli_matches(&matches).unwrap();
    assert_eq!(
        parsed.database_url_override.unwrap().as_str(),
        "postgres://cli/db"
    );
}

#[test]
fn operational_numeric_bounds_reference_registered_runtime_values() {
    let config = AppConfig::parse_from(["hubuum"]);
    super::environment::validate_configuration_bounds(&config).unwrap();

    let bounded_names = super::environment::CONFIGURATION_BOUNDS
        .iter()
        .map(|bound| bound.name)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        bounded_names.len(),
        super::environment::CONFIGURATION_BOUNDS.len(),
        "numeric configuration bounds must be unique"
    );

    let registered_names = super::environment::APP_CONFIG_ENVIRONMENT
        .iter()
        .map(|variable| variable.name)
        .collect::<BTreeSet<_>>();

    assert!(bounded_names.is_subset(&registered_names));
}

#[test]
fn operational_numeric_bounds_validate_the_registered_field_accessor() {
    let mut config = AppConfig::parse_from(["hubuum"]);
    config.computed_reindex_batch_size = 1_001;

    assert_eq!(
        super::environment::validate_configuration_bounds(&config),
        Err(
            "HUBUUM_COMPUTED_REINDEX_BATCH_SIZE must satisfy the registered operational bounds Some(1)..=Some(1000)"
                .to_string()
        )
    );
}

#[test]
fn tls_backend_env_var_is_parsed_by_clap_and_test_config_loader() {
    if !in_test_environment(&[("HUBUUM_TLS_BACKEND", Some("OpEnSsL"))]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.tls_backend, Some(TlsBackend::Openssl));
    assert_eq!(loaded.tls_backend, Some(TlsBackend::Openssl));
}

#[test]
fn tls_backend_defaults_to_none_when_env_var_is_unset() {
    if !in_test_environment(&[("HUBUUM_TLS_BACKEND", None)]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.tls_backend, None);
    assert_eq!(loaded.tls_backend, None);
}

#[test]
fn tls_backend_invalid_env_var_is_rejected_by_clap_parser() {
    if !in_test_environment(&[("HUBUUM_TLS_BACKEND", Some("bogus"))]) {
        return;
    }

    let error = AppConfig::try_parse_from(["hubuum-server"]).unwrap_err();

    assert_eq!(error.kind(), clap::error::ErrorKind::InvalidValue);
    assert!(error.to_string().contains("bogus"));
    assert!(error.to_string().contains("rustls"));
    assert!(error.to_string().contains("openssl"));
}

#[test]
fn page_limits_are_parsed_from_env() {
    if !in_test_environment(&[
        ("HUBUUM_DEFAULT_PAGE_LIMIT", Some("100")),
        ("HUBUUM_MAX_PAGE_LIMIT", Some("500")),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.default_page_limit, 100);
    assert_eq!(parsed.max_page_limit, 500);
    assert_eq!(loaded.default_page_limit, 100);
    assert_eq!(loaded.max_page_limit, 500);
}

#[test]
fn page_limits_default_when_env_vars_are_unset() {
    if !in_test_environment(&[
        ("HUBUUM_DEFAULT_PAGE_LIMIT", None),
        ("HUBUUM_MAX_PAGE_LIMIT", None),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.default_page_limit, DEFAULT_PAGE_LIMIT);
    assert_eq!(parsed.max_page_limit, MAX_PAGE_LIMIT);
    assert_eq!(loaded.default_page_limit, DEFAULT_PAGE_LIMIT);
    assert_eq!(loaded.max_page_limit, MAX_PAGE_LIMIT);
}

#[test]
fn page_limits_are_validated() {
    if !in_test_environment(&[
        ("HUBUUM_DEFAULT_PAGE_LIMIT", Some("80")),
        ("HUBUUM_MAX_PAGE_LIMIT", Some("40")),
    ]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "default_page_limit (80) must be less than or equal to max_page_limit (40)"
    );
}

#[rstest]
#[case::minimum(1, 250, true)]
#[case::ceiling(250, 250, true)]
#[case::zero(0, 250, false)]
#[case::above_ceiling(251, 250, false)]
#[case::storage_maximum(u64::from(u32::MAX), u64::from(u32::MAX), true)]
#[case::above_storage_maximum(u64::from(u32::MAX) + 1, u64::from(u32::MAX) + 1, false)]
fn environment_and_runtime_share_pagination_validation(
    #[case] default: u64,
    #[case] maximum: u64,
    #[case] accepted: bool,
) {
    if !in_test_environment(&[
        ("HUBUUM_DEFAULT_PAGE_LIMIT", Some(&default.to_string())),
        ("HUBUUM_MAX_PAGE_LIMIT", Some(&maximum.to_string())),
    ]) {
        return;
    }
    let environment = get_config_from_env()
        .map(|_| ())
        .map_err(|error| error.to_string());
    let runtime = PaginationSettingsRequest {
        expected_revision: ResourceRevision::INITIAL,
        default_page_limit: default,
        max_page_limit: None,
    }
    .into_update(
        PageLimits::new(1, usize::try_from(maximum).unwrap()).unwrap(),
        EventContext::system(),
    )
    .map(|_| ())
    .map_err(|error| error.to_string());

    assert_eq!(environment.is_ok(), accepted);
    assert_eq!(environment, runtime);
}

#[test]
fn task_worker_settings_are_parsed_from_env() {
    if !in_test_environment(&[
        ("HUBUUM_TASK_WORKERS", Some("3")),
        ("HUBUUM_TASK_POLL_INTERVAL_MS", Some("750")),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.task_workers, 3);
    assert_eq!(parsed.task_poll_interval_ms, 750);
    assert_eq!(loaded.task_workers, 3);
    assert_eq!(loaded.task_poll_interval_ms, 750);
}

#[test]
fn runtime_role_is_parsed_from_env() {
    if !in_test_environment(&[("HUBUUM_RUNTIME_ROLE", Some("worker"))]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.runtime_role, RuntimeRole::Worker);
    assert_eq!(loaded.runtime_role, RuntimeRole::Worker);
    assert!(!loaded.runtime_role.serves_http());
    assert!(loaded.runtime_role.runs_background_workers());
}

#[rstest]
#[case(None, DatabaseRoleMode::Single)]
#[case(Some("split"), DatabaseRoleMode::Split)]
fn database_role_mode_defaults_to_single_and_accepts_split_opt_in(
    #[case] value: Option<&str>,
    #[case] expected: DatabaseRoleMode,
) {
    if !in_test_environment(&[("HUBUUM_DATABASE_ROLE_MODE", value)]) {
        return;
    }
    assert_eq!(get_config_from_env().unwrap().database_role_mode, expected);
    let split =
        AppConfig::try_parse_from(["hubuum-server", "--database-role-mode", "split"]).unwrap();
    assert_eq!(split.database_role_mode, DatabaseRoleMode::Split);
}

#[rstest]
#[case(None)]
#[case(Some(""))]
#[case(Some("postgresql"))]
fn storage_backend_is_explicit_and_strict(#[case] value: Option<&str>) {
    if !in_test_environment(&[("HUBUUM_STORAGE_BACKEND", value)]) {
        return;
    }
    assert_eq!(
        get_config_from_env().unwrap().storage_backend,
        StorageBackendKind::Postgres
    );
    let selected =
        AppConfig::try_parse_from(["hubuum-server", "--storage-backend", "postgresql"]).unwrap();
    assert_eq!(selected.storage_backend, StorageBackendKind::Postgres);
    let error = AppConfig::try_parse_from(["hubuum-server", "--storage-backend", "unsupported"])
        .unwrap_err();
    assert_eq!(error.kind(), clap::error::ErrorKind::InvalidValue);
}

#[test]
fn whitespace_storage_backend_is_rejected() {
    if !in_test_environment(&[("HUBUUM_STORAGE_BACKEND", Some(" "))]) {
        return;
    }
    assert!(get_config_from_env().is_err());
}

#[rstest]
#[case::all(RuntimeRole::All, 3)]
#[case::api(RuntimeRole::Api, 0)]
#[case::worker(RuntimeRole::Worker, 3)]
fn runtime_role_controls_effective_worker_count(
    #[case] runtime_role: RuntimeRole,
    #[case] expected: usize,
) {
    assert_eq!(runtime_role.effective_worker_count(3), expected);
}

#[test]
fn worker_runtime_role_requires_at_least_one_enabled_worker() {
    if !in_test_environment(&[
        ("HUBUUM_RUNTIME_ROLE", Some("worker")),
        ("HUBUUM_TASK_WORKERS", Some("0")),
        ("HUBUUM_EVENT_FANOUT_WORKERS", Some("0")),
        ("HUBUUM_EVENT_DELIVERY_WORKERS", Some("0")),
        ("HUBUUM_EVENT_RETENTION_PURGE_ENABLED", Some("false")),
        ("HUBUUM_TOKEN_RETENTION_PURGE_ENABLED", Some("false")),
    ]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "runtime_role=worker requires at least one enabled task, event fan-out, event delivery, event retention, or token retention worker"
    );
}

#[test]
fn task_lease_settings_are_parsed_from_env() {
    if !in_test_environment(&[
        ("HUBUUM_TASK_LEASE_SECONDS", Some("90")),
        ("HUBUUM_TASK_HEARTBEAT_SECONDS", Some("15")),
        ("HUBUUM_TASK_RECOVERY_INTERVAL_SECONDS", Some("45")),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    for config in [&parsed, &loaded] {
        assert_eq!(config.task_lease_seconds, 90);
        assert_eq!(config.task_heartbeat_seconds, 15);
        assert_eq!(config.task_recovery_interval_seconds, 45);
    }
}

#[test]
fn task_heartbeat_must_be_shorter_than_lease() {
    if !in_test_environment(&[
        ("HUBUUM_TASK_LEASE_SECONDS", Some("30")),
        ("HUBUUM_TASK_HEARTBEAT_SECONDS", Some("30")),
    ]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "task worker heartbeat interval must be greater than zero and shorter than the lease"
    );
}

#[test]
fn task_lease_duration_must_fit_database_timestamps() {
    if !in_test_environment(&[("HUBUUM_TASK_LEASE_SECONDS", Some("18446744073709551615"))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "task worker lease duration is too large for database timestamps"
    );
}

#[test]
fn event_fanout_worker_settings_are_parsed_from_env() {
    if !in_test_environment(&[
        ("HUBUUM_EVENT_FANOUT_WORKERS", Some("2")),
        ("HUBUUM_EVENT_FANOUT_BATCH_SIZE", Some("50")),
        ("HUBUUM_EVENT_FANOUT_POLL_INTERVAL_MS", Some("500")),
        ("HUBUUM_EVENT_FANOUT_LOCK_TIMEOUT_MS", Some("45000")),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.event_fanout_workers, 2);
    assert_eq!(parsed.event_fanout_batch_size, 50);
    assert_eq!(parsed.event_fanout_poll_interval_ms, 500);
    assert_eq!(parsed.event_fanout_lock_timeout_ms, 45000);
    assert_eq!(loaded.event_fanout_workers, 2);
    assert_eq!(loaded.event_fanout_batch_size, 50);
    assert_eq!(loaded.event_fanout_poll_interval_ms, 500);
    assert_eq!(loaded.event_fanout_lock_timeout_ms, 45000);
}

#[test]
fn event_delivery_worker_settings_are_parsed_from_env() {
    if !in_test_environment(&[
        ("HUBUUM_EVENT_DELIVERY_WORKERS", Some("2")),
        ("HUBUUM_EVENT_DELIVERY_BATCH_SIZE", Some("25")),
        ("HUBUUM_EVENT_DELIVERY_POLL_INTERVAL_MS", Some("750")),
        ("HUBUUM_EVENT_DELIVERY_LOCK_TIMEOUT_MS", Some("45000")),
        ("HUBUUM_EVENT_DELIVERY_TRANSPORT_TIMEOUT_MS", Some("20000")),
        ("HUBUUM_EVENT_DELIVERY_RETRY_BACKOFF_BASE_MS", Some("100")),
        ("HUBUUM_EVENT_DELIVERY_RETRY_BACKOFF_MAX_MS", Some("5000")),
        ("HUBUUM_EVENT_DELIVERY_MAX_ATTEMPTS", Some("4")),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.event_delivery_workers, 2);
    assert_eq!(parsed.event_delivery_batch_size, 25);
    assert_eq!(parsed.event_delivery_poll_interval_ms, 750);
    assert_eq!(parsed.event_delivery_lock_timeout_ms, 45000);
    assert_eq!(parsed.event_delivery_transport_timeout_ms, 20000);
    assert_eq!(parsed.event_delivery_retry_backoff_base_ms, 100);
    assert_eq!(parsed.event_delivery_retry_backoff_max_ms, 5000);
    assert_eq!(parsed.event_delivery_max_attempts, 4);
    assert_eq!(loaded.event_delivery_workers, 2);
    assert_eq!(loaded.event_delivery_batch_size, 25);
    assert_eq!(loaded.event_delivery_poll_interval_ms, 750);
    assert_eq!(loaded.event_delivery_lock_timeout_ms, 45000);
    assert_eq!(loaded.event_delivery_transport_timeout_ms, 20000);
    assert_eq!(loaded.event_delivery_retry_backoff_base_ms, 100);
    assert_eq!(loaded.event_delivery_retry_backoff_max_ms, 5000);
    assert_eq!(loaded.event_delivery_max_attempts, 4);
}

#[test]
fn event_retention_settings_are_parsed_from_env() {
    if !in_test_environment(&[
        ("HUBUUM_EVENT_RETENTION_PURGE_ENABLED", Some("true")),
        ("HUBUUM_EVENT_RETENTION_DAYS", Some("90")),
        ("HUBUUM_EVENT_DELIVERY_RETENTION_DAYS", Some("14")),
        ("HUBUUM_EVENT_RETENTION_PURGE_INTERVAL_SECONDS", Some("600")),
        ("HUBUUM_EVENT_RETENTION_PURGE_BATCH_SIZE", Some("250")),
        ("HUBUUM_EVENT_RETENTION_FILE_ARCHIVE_ENABLED", Some("true")),
        (
            "HUBUUM_EVENT_RETENTION_ARCHIVE_PATH",
            Some("/tmp/hubuum-event-archive"),
        ),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert!(parsed.event_retention_purge_enabled);
    assert_eq!(parsed.event_retention_days, 90);
    assert_eq!(parsed.event_delivery_retention_days, 14);
    assert_eq!(parsed.event_retention_purge_interval_seconds, 600);
    assert_eq!(parsed.event_retention_purge_batch_size, 250);
    assert!(parsed.event_retention_file_archive_enabled);
    assert_eq!(
        parsed.event_retention_archive_path.as_deref(),
        Some("/tmp/hubuum-event-archive")
    );
    assert!(loaded.event_retention_purge_enabled);
    assert_eq!(loaded.event_retention_days, 90);
    assert_eq!(loaded.event_delivery_retention_days, 14);
    assert_eq!(loaded.event_retention_purge_interval_seconds, 600);
    assert_eq!(loaded.event_retention_purge_batch_size, 250);
    assert!(loaded.event_retention_file_archive_enabled);
    assert_eq!(
        loaded.event_retention_archive_path.as_deref(),
        Some("/tmp/hubuum-event-archive")
    );
}

#[test]
fn event_retention_settings_are_validated() {
    if !in_test_environment(&[("HUBUUM_EVENT_RETENTION_PURGE_BATCH_SIZE", Some("0"))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "event_retention_purge_batch_size must be greater than 0"
    );
}

#[test]
fn event_retention_file_archive_requires_path() {
    if !in_test_environment(&[
        ("HUBUUM_EVENT_RETENTION_FILE_ARCHIVE_ENABLED", Some("true")),
        ("HUBUUM_EVENT_RETENTION_ARCHIVE_PATH", None),
    ]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "event_retention_archive_path is required when event_retention_file_archive_enabled is true"
    );
}

#[test]
fn event_delivery_transport_timeout_must_be_shorter_than_lock_timeout() {
    if !in_test_environment(&[
        ("HUBUUM_EVENT_DELIVERY_LOCK_TIMEOUT_MS", Some("1000")),
        ("HUBUUM_EVENT_DELIVERY_TRANSPORT_TIMEOUT_MS", Some("1000")),
    ]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "event_delivery_transport_timeout_ms (1000) must be less than event_delivery_lock_timeout_ms (1000)"
    );
}

#[rstest::rstest]
#[case::fanout_timeout(
    "HUBUUM_EVENT_FANOUT_LOCK_TIMEOUT_MS",
    "18446744073709551615",
    "event_fanout_lock_timeout_ms is too large for timestamps"
)]
#[case::delivery_timeout(
    "HUBUUM_EVENT_DELIVERY_LOCK_TIMEOUT_MS",
    "18446744073709551615",
    "event_delivery_lock_timeout_ms is too large for timestamps"
)]
#[case::delivery_retry(
    "HUBUUM_EVENT_DELIVERY_RETRY_BACKOFF_MAX_MS",
    "18446744073709551615",
    "event_delivery_retry_backoff_max_ms is too large for timestamps"
)]
#[case::retention_days(
    "HUBUUM_EVENT_RETENTION_DAYS",
    "9223372036854775807",
    "event_retention_days is too large for timestamps"
)]
fn event_worker_durations_must_be_representable(
    #[case] variable: &'static str,
    #[case] value: &str,
    #[case] expected: &str,
) {
    if !in_test_environment(&[(variable, Some(value))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(error.to_string(), expected);
}

#[test]
fn worker_defaults_scale_from_detected_cpu_count() {
    if !in_test_environment(&[
        ("HUBUUM_ACTIX_WORKERS", None),
        ("HUBUUM_TASK_WORKERS", None),
        ("HUBUUM_TASK_POLL_INTERVAL_MS", None),
        ("HUBUUM_EVENT_FANOUT_WORKERS", None),
        ("HUBUUM_EVENT_FANOUT_BATCH_SIZE", None),
        ("HUBUUM_EVENT_FANOUT_POLL_INTERVAL_MS", None),
        ("HUBUUM_EVENT_FANOUT_LOCK_TIMEOUT_MS", None),
        ("HUBUUM_EVENT_DELIVERY_WORKERS", None),
        ("HUBUUM_EVENT_DELIVERY_BATCH_SIZE", None),
        ("HUBUUM_EVENT_DELIVERY_POLL_INTERVAL_MS", None),
        ("HUBUUM_EVENT_DELIVERY_LOCK_TIMEOUT_MS", None),
        ("HUBUUM_EVENT_DELIVERY_TRANSPORT_TIMEOUT_MS", None),
        ("HUBUUM_EVENT_DELIVERY_RETRY_BACKOFF_BASE_MS", None),
        ("HUBUUM_EVENT_DELIVERY_RETRY_BACKOFF_MAX_MS", None),
        ("HUBUUM_EVENT_DELIVERY_MAX_ATTEMPTS", None),
        ("HUBUUM_EVENT_RETENTION_PURGE_ENABLED", None),
        ("HUBUUM_EVENT_RETENTION_DAYS", None),
        ("HUBUUM_EVENT_DELIVERY_RETENTION_DAYS", None),
        ("HUBUUM_EVENT_RETENTION_PURGE_INTERVAL_SECONDS", None),
        ("HUBUUM_EVENT_RETENTION_PURGE_BATCH_SIZE", None),
        ("HUBUUM_EVENT_RETENTION_FILE_ARCHIVE_ENABLED", None),
        ("HUBUUM_EVENT_RETENTION_ARCHIVE_PATH", None),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.actix_workers, default_actix_workers());
    assert_eq!(parsed.task_workers, default_task_workers());
    assert_eq!(parsed.task_poll_interval_ms, DEFAULT_TASK_POLL_INTERVAL_MS);
    assert_eq!(parsed.event_fanout_workers, DEFAULT_EVENT_FANOUT_WORKERS);
    assert_eq!(
        parsed.event_fanout_batch_size,
        DEFAULT_EVENT_FANOUT_BATCH_SIZE
    );
    assert_eq!(
        parsed.event_fanout_poll_interval_ms,
        DEFAULT_EVENT_FANOUT_POLL_INTERVAL_MS
    );
    assert_eq!(
        parsed.event_fanout_lock_timeout_ms,
        DEFAULT_EVENT_FANOUT_LOCK_TIMEOUT_MS
    );
    assert_eq!(
        parsed.event_delivery_workers,
        DEFAULT_EVENT_DELIVERY_WORKERS
    );
    assert_eq!(
        parsed.event_delivery_batch_size,
        DEFAULT_EVENT_DELIVERY_BATCH_SIZE
    );
    assert_eq!(
        parsed.event_delivery_poll_interval_ms,
        DEFAULT_EVENT_DELIVERY_POLL_INTERVAL_MS
    );
    assert_eq!(
        parsed.event_delivery_lock_timeout_ms,
        DEFAULT_EVENT_DELIVERY_LOCK_TIMEOUT_MS
    );
    assert_eq!(
        parsed.event_delivery_transport_timeout_ms,
        DEFAULT_EVENT_DELIVERY_TRANSPORT_TIMEOUT_MS
    );
    assert_eq!(
        parsed.event_delivery_retry_backoff_base_ms,
        DEFAULT_EVENT_DELIVERY_RETRY_BACKOFF_BASE_MS
    );
    assert_eq!(
        parsed.event_delivery_retry_backoff_max_ms,
        DEFAULT_EVENT_DELIVERY_RETRY_BACKOFF_MAX_MS
    );
    assert_eq!(
        parsed.event_delivery_max_attempts,
        DEFAULT_EVENT_DELIVERY_MAX_ATTEMPTS
    );
    assert_eq!(
        parsed.event_retention_purge_enabled,
        DEFAULT_EVENT_RETENTION_PURGE_ENABLED
    );
    assert_eq!(parsed.event_retention_days, DEFAULT_EVENT_RETENTION_DAYS);
    assert_eq!(
        parsed.event_delivery_retention_days,
        DEFAULT_EVENT_DELIVERY_RETENTION_DAYS
    );
    assert_eq!(
        parsed.event_retention_purge_interval_seconds,
        DEFAULT_EVENT_RETENTION_PURGE_INTERVAL_SECONDS
    );
    assert_eq!(
        parsed.event_retention_purge_batch_size,
        DEFAULT_EVENT_RETENTION_PURGE_BATCH_SIZE
    );
    assert_eq!(
        parsed.event_retention_file_archive_enabled,
        DEFAULT_EVENT_RETENTION_FILE_ARCHIVE_ENABLED
    );
    assert_eq!(parsed.event_retention_archive_path, None);
    assert_eq!(loaded.actix_workers, default_actix_workers());
    assert_eq!(loaded.task_workers, default_task_workers());
    assert_eq!(loaded.task_poll_interval_ms, DEFAULT_TASK_POLL_INTERVAL_MS);
    assert_eq!(loaded.event_fanout_workers, DEFAULT_EVENT_FANOUT_WORKERS);
    assert_eq!(
        loaded.event_fanout_batch_size,
        DEFAULT_EVENT_FANOUT_BATCH_SIZE
    );
    assert_eq!(
        loaded.event_fanout_poll_interval_ms,
        DEFAULT_EVENT_FANOUT_POLL_INTERVAL_MS
    );
    assert_eq!(
        loaded.event_fanout_lock_timeout_ms,
        DEFAULT_EVENT_FANOUT_LOCK_TIMEOUT_MS
    );
    assert_eq!(
        loaded.event_delivery_workers,
        DEFAULT_EVENT_DELIVERY_WORKERS
    );
    assert_eq!(
        loaded.event_delivery_batch_size,
        DEFAULT_EVENT_DELIVERY_BATCH_SIZE
    );
    assert_eq!(
        loaded.event_delivery_poll_interval_ms,
        DEFAULT_EVENT_DELIVERY_POLL_INTERVAL_MS
    );
    assert_eq!(
        loaded.event_delivery_lock_timeout_ms,
        DEFAULT_EVENT_DELIVERY_LOCK_TIMEOUT_MS
    );
    assert_eq!(
        loaded.event_delivery_transport_timeout_ms,
        DEFAULT_EVENT_DELIVERY_TRANSPORT_TIMEOUT_MS
    );
    assert_eq!(
        loaded.event_delivery_retry_backoff_base_ms,
        DEFAULT_EVENT_DELIVERY_RETRY_BACKOFF_BASE_MS
    );
    assert_eq!(
        loaded.event_delivery_retry_backoff_max_ms,
        DEFAULT_EVENT_DELIVERY_RETRY_BACKOFF_MAX_MS
    );
    assert_eq!(
        loaded.event_delivery_max_attempts,
        DEFAULT_EVENT_DELIVERY_MAX_ATTEMPTS
    );
    assert_eq!(
        loaded.event_retention_purge_enabled,
        DEFAULT_EVENT_RETENTION_PURGE_ENABLED
    );
    assert_eq!(loaded.event_retention_days, DEFAULT_EVENT_RETENTION_DAYS);
    assert_eq!(
        loaded.event_delivery_retention_days,
        DEFAULT_EVENT_DELIVERY_RETENTION_DAYS
    );
    assert_eq!(
        loaded.event_retention_purge_interval_seconds,
        DEFAULT_EVENT_RETENTION_PURGE_INTERVAL_SECONDS
    );
    assert_eq!(
        loaded.event_retention_purge_batch_size,
        DEFAULT_EVENT_RETENTION_PURGE_BATCH_SIZE
    );
    assert_eq!(
        loaded.event_retention_file_archive_enabled,
        DEFAULT_EVENT_RETENTION_FILE_ARCHIVE_ENABLED
    );
    assert_eq!(loaded.event_retention_archive_path, None);
}

#[test]
fn export_max_output_bytes_is_parsed_from_env() {
    if !in_test_environment(&[("HUBUUM_EXPORT_MAX_OUTPUT_BYTES", Some("4096"))]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.export_max_output_bytes, 4096);
    assert_eq!(loaded.export_max_output_bytes, 4096);
}

#[test]
fn export_max_output_bytes_defaults_when_env_var_is_unset() {
    if !in_test_environment(&[("HUBUUM_EXPORT_MAX_OUTPUT_BYTES", None)]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(
        parsed.export_max_output_bytes,
        DEFAULT_EXPORT_MAX_OUTPUT_BYTES
    );
    assert_eq!(
        loaded.export_max_output_bytes,
        DEFAULT_EXPORT_MAX_OUTPUT_BYTES
    );
}

#[test]
fn export_max_output_bytes_is_validated() {
    if !in_test_environment(&[("HUBUUM_EXPORT_MAX_OUTPUT_BYTES", Some("0"))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "export_max_output_bytes must be greater than 0"
    );
}

#[rstest]
#[case(
    "HUBUUM_EXPORT_OUTPUT_RETENTION_HOURS",
    "export_output_retention_hours"
)]
#[case(
    "HUBUUM_BACKUP_OUTPUT_RETENTION_HOURS",
    "backup_output_retention_hours"
)]
#[case(
    "HUBUUM_RESTORE_STAGE_RETENTION_MINUTES",
    "restore_stage_retention_minutes"
)]
fn artifact_retention_horizons_must_be_representable(
    #[case] key: &'static str,
    #[case] field: &str,
) {
    if !in_test_environment(&[(key, Some("9223372036854775807"))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        format!("{field} is outside the supported duration range")
    );
}

#[test]
fn export_max_active_tasks_per_user_is_parsed_from_env() {
    if !in_test_environment(&[("HUBUUM_EXPORT_MAX_ACTIVE_TASKS_PER_USER", Some("7"))]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.export_max_active_tasks_per_user, 7);
    assert_eq!(loaded.export_max_active_tasks_per_user, 7);
}

#[rstest]
#[case(Some("7"), Ok(7))]
#[case(None, Ok(DEFAULT_IMPORT_MAX_ACTIVE_TASKS_PER_USER))]
#[case(
    Some("0"),
    Err("import_max_active_tasks_per_user must be greater than 0")
)]
fn import_max_active_tasks_per_user_is_loaded_and_validated(
    #[case] value: Option<&str>,
    #[case] expected: Result<usize, &str>,
) {
    if !in_test_environment(&[("HUBUUM_IMPORT_MAX_ACTIVE_TASKS_PER_USER", value)]) {
        return;
    }
    let result = get_config_from_env()
        .map(|config| config.import_max_active_tasks_per_user)
        .map_err(|e| e.to_string());
    assert_eq!(result, expected.map_err(str::to_owned));
}

#[rstest]
#[case(Some("750"), Ok(750))]
#[case(None, Ok(DEFAULT_DB_POOL_ACQUIRE_TIMEOUT_MS))]
#[case(Some("0"), Err("db_pool_acquire_timeout_ms must be greater than 0"))]
fn db_pool_acquire_timeout_ms_is_loaded_and_validated(
    #[case] value: Option<&str>,
    #[case] expected: Result<u64, &str>,
) {
    if !in_test_environment(&[("HUBUUM_DB_POOL_ACQUIRE_TIMEOUT_MS", value)]) {
        return;
    }
    let result = get_config_from_env()
        .map(|config| config.db_pool_acquire_timeout_ms)
        .map_err(|e| e.to_string());
    assert_eq!(result, expected.map_err(str::to_owned));
}

#[test]
fn export_max_active_tasks_per_user_defaults_when_env_var_is_unset() {
    if !in_test_environment(&[("HUBUUM_EXPORT_MAX_ACTIVE_TASKS_PER_USER", None)]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(
        parsed.export_max_active_tasks_per_user,
        DEFAULT_EXPORT_MAX_ACTIVE_TASKS_PER_USER
    );
    assert_eq!(
        loaded.export_max_active_tasks_per_user,
        DEFAULT_EXPORT_MAX_ACTIVE_TASKS_PER_USER
    );
}

#[test]
fn export_max_active_tasks_per_user_is_validated() {
    if !in_test_environment(&[("HUBUUM_EXPORT_MAX_ACTIVE_TASKS_PER_USER", Some("0"))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "export_max_active_tasks_per_user must be greater than 0"
    );
}

#[test]
fn remote_call_max_active_tasks_per_user_is_parsed_from_env() {
    if !in_test_environment(&[("HUBUUM_REMOTE_CALL_MAX_ACTIVE_TASKS_PER_USER", Some("9"))]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.remote_call_max_active_tasks_per_user, 9);
    assert_eq!(loaded.remote_call_max_active_tasks_per_user, 9);
}

#[test]
fn remote_call_max_active_tasks_per_user_defaults_when_env_var_is_unset() {
    if !in_test_environment(&[("HUBUUM_REMOTE_CALL_MAX_ACTIVE_TASKS_PER_USER", None)]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(
        parsed.remote_call_max_active_tasks_per_user,
        DEFAULT_REMOTE_CALL_MAX_ACTIVE_TASKS_PER_USER
    );
    assert_eq!(
        loaded.remote_call_max_active_tasks_per_user,
        DEFAULT_REMOTE_CALL_MAX_ACTIVE_TASKS_PER_USER
    );
}

#[test]
fn remote_call_max_active_tasks_per_user_is_validated() {
    if !in_test_environment(&[("HUBUUM_REMOTE_CALL_MAX_ACTIVE_TASKS_PER_USER", Some("0"))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "remote_call_max_active_tasks_per_user must be greater than 0"
    );
}

#[test]
fn token_lifetime_hours_are_parsed_from_env() {
    if !in_test_environment(&[("HUBUUM_TOKEN_LIFETIME_HOURS", Some("48"))]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.token_lifetime_hours, 48);
    assert_eq!(loaded.token_lifetime_hours, 48);
}

#[test]
fn token_lifetime_hours_defaults_when_env_var_is_unset() {
    if !in_test_environment(&[("HUBUUM_TOKEN_LIFETIME_HOURS", None)]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.token_lifetime_hours, DEFAULT_TOKEN_LIFETIME_HOURS);
    assert_eq!(loaded.token_lifetime_hours, DEFAULT_TOKEN_LIFETIME_HOURS);
}

#[test]
fn token_lifetime_hours_are_validated() {
    if !in_test_environment(&[("HUBUUM_TOKEN_LIFETIME_HOURS", Some("0"))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "token_lifetime_hours must be greater than 0"
    );
}

#[test]
fn negative_token_lifetime_hours_are_rejected() {
    if !in_test_environment(&[("HUBUUM_TOKEN_LIFETIME_HOURS", Some("-1"))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "token_lifetime_hours must be greater than 0"
    );
}

#[test]
fn token_lifetime_hours_above_the_supported_range_are_rejected() {
    if !in_test_environment(&[("HUBUUM_TOKEN_LIFETIME_HOURS", Some("2147483648"))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "token_lifetime_hours must not exceed 2147483647"
    );
}

#[test]
fn max_token_lifetime_hours_are_parsed_from_env() {
    if !in_test_environment(&[("HUBUUM_MAX_TOKEN_LIFETIME_HOURS", Some("720"))]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.max_token_lifetime_hours, 720);
    assert_eq!(loaded.max_token_lifetime_hours, 720);
}

#[test]
fn max_token_lifetime_hours_default_when_env_var_is_unset() {
    if !in_test_environment(&[("HUBUUM_MAX_TOKEN_LIFETIME_HOURS", None)]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(
        parsed.max_token_lifetime_hours,
        DEFAULT_MAX_TOKEN_LIFETIME_HOURS
    );
    assert_eq!(
        loaded.max_token_lifetime_hours,
        DEFAULT_MAX_TOKEN_LIFETIME_HOURS
    );
}

#[test]
fn max_token_lifetime_hours_must_cover_the_default_lifetime() {
    if !in_test_environment(&[
        ("HUBUUM_TOKEN_LIFETIME_HOURS", Some("48")),
        ("HUBUUM_MAX_TOKEN_LIFETIME_HOURS", Some("24")),
    ]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "token_lifetime_hours must not exceed max_token_lifetime_hours"
    );
}

#[test]
fn max_token_lifetime_hours_are_validated() {
    if !in_test_environment(&[("HUBUUM_MAX_TOKEN_LIFETIME_HOURS", Some("0"))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "max_token_lifetime_hours must be greater than 0"
    );
}

#[test]
fn token_retention_settings_are_parsed_from_env() {
    if !in_test_environment(&[
        ("HUBUUM_TOKEN_RETENTION_PURGE_ENABLED", Some("false")),
        ("HUBUUM_TOKEN_RETENTION_DAYS", Some("45")),
        ("HUBUUM_TOKEN_RETENTION_PURGE_INTERVAL_SECONDS", Some("600")),
        ("HUBUUM_TOKEN_RETENTION_PURGE_BATCH_SIZE", Some("250")),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    for config in [&parsed, &loaded] {
        assert!(!config.token_retention_purge_enabled);
        assert_eq!(config.token_retention_days, 45);
        assert_eq!(config.token_retention_purge_interval_seconds, 600);
        assert_eq!(config.token_retention_purge_batch_size, 250);
    }
}

#[test]
fn token_retention_settings_default_when_env_is_unset() {
    if !in_test_environment(&[
        ("HUBUUM_TOKEN_RETENTION_PURGE_ENABLED", None),
        ("HUBUUM_TOKEN_RETENTION_DAYS", None),
        ("HUBUUM_TOKEN_RETENTION_PURGE_INTERVAL_SECONDS", None),
        ("HUBUUM_TOKEN_RETENTION_PURGE_BATCH_SIZE", None),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    for config in [&parsed, &loaded] {
        assert_eq!(
            config.token_retention_purge_enabled,
            DEFAULT_TOKEN_RETENTION_PURGE_ENABLED
        );
        assert_eq!(config.token_retention_days, DEFAULT_TOKEN_RETENTION_DAYS);
        assert_eq!(
            config.token_retention_purge_interval_seconds,
            DEFAULT_TOKEN_RETENTION_PURGE_INTERVAL_SECONDS
        );
        assert_eq!(
            config.token_retention_purge_batch_size,
            DEFAULT_TOKEN_RETENTION_PURGE_BATCH_SIZE
        );
    }
}

#[rstest]
#[case(
    "HUBUUM_TOKEN_RETENTION_DAYS",
    "0",
    "token_retention_days must be greater than 0"
)]
#[case(
    "HUBUUM_TOKEN_RETENTION_PURGE_INTERVAL_SECONDS",
    "0",
    "token_retention_purge_interval_seconds must be greater than 0"
)]
#[case(
    "HUBUUM_TOKEN_RETENTION_PURGE_BATCH_SIZE",
    "1",
    "token_retention_purge_batch_size must be at least 10"
)]
fn token_retention_settings_are_validated(
    #[case] variable: &'static str,
    #[case] value: &'static str,
    #[case] expected: &'static str,
) {
    if !in_test_environment(&[(variable, Some(value))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(error.to_string(), expected);
}

#[test]
fn token_hash_key_is_initialized_once() {
    let key = token_hash_key_bytes();
    assert!(!key.is_empty());
    let _ = token_hash_key_is_ephemeral();
}

#[test]
fn login_rate_limit_settings_are_parsed_from_env() {
    if !in_test_environment(&[
        ("HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS", Some("9")),
        ("HUBUUM_LOGIN_RATE_LIMIT_WINDOW_SECONDS", Some("120")),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(parsed.login_rate_limit_max_attempts, 9);
    assert_eq!(parsed.login_rate_limit_window_seconds, 120);
    assert_eq!(loaded.login_rate_limit_max_attempts, 9);
    assert_eq!(loaded.login_rate_limit_window_seconds, 120);
}

#[cfg(feature = "login-rate-limit-valkey")]
#[test]
fn shared_login_rate_limit_settings_are_parsed_from_env() {
    if !in_test_environment(&[
        ("HUBUUM_LOGIN_RATE_LIMIT_BACKEND", Some("valkey")),
        (
            "HUBUUM_LOGIN_RATE_LIMIT_VALKEY_URL",
            Some("redis://valkey.internal:6379/"),
        ),
        ("HUBUUM_LOGIN_RATE_LIMIT_VALKEY_PREFIX", Some("hubuum:test")),
        ("HUBUUM_LOGIN_RATE_LIMIT_VALKEY_IO_TIMEOUT_MS", Some("250")),
    ]) {
        return;
    }

    let loaded = get_config_from_env().unwrap();

    assert_eq!(
        loaded.login_rate_limit_backend,
        LoginRateLimitBackendKind::Valkey
    );
    assert_eq!(
        loaded.login_rate_limit_valkey_url.as_deref(),
        Some("redis://valkey.internal:6379/")
    );
    assert_eq!(loaded.login_rate_limit_valkey_prefix, "hubuum:test");
    assert_eq!(loaded.login_rate_limit_valkey_io_timeout_ms, 250);
}

#[cfg(feature = "login-rate-limit-valkey")]
#[test]
fn shared_login_rate_limit_requires_a_url() {
    if !in_test_environment(&[
        ("HUBUUM_LOGIN_RATE_LIMIT_BACKEND", Some("valkey")),
        ("HUBUUM_LOGIN_RATE_LIMIT_VALKEY_URL", None),
    ]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "login_rate_limit_valkey_url is required when login_rate_limit_backend=valkey"
    );
}

#[test]
fn login_rate_limit_settings_default_when_env_vars_are_unset() {
    if !in_test_environment(&[
        ("HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS", None),
        ("HUBUUM_LOGIN_RATE_LIMIT_WINDOW_SECONDS", None),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert_eq!(
        parsed.login_rate_limit_max_attempts,
        DEFAULT_LOGIN_RATE_LIMIT_MAX_ATTEMPTS
    );
    assert_eq!(
        parsed.login_rate_limit_window_seconds,
        DEFAULT_LOGIN_RATE_LIMIT_WINDOW_SECONDS
    );
    assert_eq!(
        loaded.login_rate_limit_max_attempts,
        DEFAULT_LOGIN_RATE_LIMIT_MAX_ATTEMPTS
    );
    assert_eq!(
        loaded.login_rate_limit_window_seconds,
        DEFAULT_LOGIN_RATE_LIMIT_WINDOW_SECONDS
    );
}

#[test]
fn login_rate_limit_settings_are_validated() {
    if !in_test_environment(&[
        ("HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS", Some("0")),
        ("HUBUUM_LOGIN_RATE_LIMIT_WINDOW_SECONDS", Some("0")),
    ]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "login_rate_limit_max_attempts must be greater than 0"
    );
}

#[test]
fn extended_login_rate_limit_settings_are_parsed_from_env() {
    if !in_test_environment(&[
        ("HUBUUM_LOGIN_RATE_LIMIT_ENABLED", Some("false")),
        ("HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_IP", Some("33")),
        (
            "HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_SUBNET",
            Some("77"),
        ),
        ("HUBUUM_LOGIN_RATE_LIMIT_BACKOFF_BASE_SECONDS", Some("60")),
        ("HUBUUM_LOGIN_RATE_LIMIT_BACKOFF_MAX_SECONDS", Some("3600")),
        ("HUBUUM_LOGIN_RATE_LIMIT_SUBNET_PREFIX_V4", Some("16")),
        ("HUBUUM_LOGIN_RATE_LIMIT_SUBNET_PREFIX_V6", Some("48")),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    for config in [&parsed, &loaded] {
        assert!(!config.login_rate_limit_enabled);
        assert_eq!(config.login_rate_limit_max_attempts_per_ip, 33);
        assert_eq!(config.login_rate_limit_max_attempts_per_subnet, 77);
        assert_eq!(config.login_rate_limit_backoff_base_seconds, 60);
        assert_eq!(config.login_rate_limit_backoff_max_seconds, 3600);
        assert_eq!(config.login_rate_limit_subnet_prefix_v4, 16);
        assert_eq!(config.login_rate_limit_subnet_prefix_v6, 48);
    }
}

#[test]
fn per_scope_thresholds_may_be_zero_to_disable() {
    if !in_test_environment(&[
        ("HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_IP", Some("0")),
        ("HUBUUM_LOGIN_RATE_LIMIT_MAX_ATTEMPTS_PER_SUBNET", Some("0")),
    ]) {
        return;
    }

    let loaded = get_config_from_env().unwrap();

    assert_eq!(loaded.login_rate_limit_max_attempts_per_ip, 0);
    assert_eq!(loaded.login_rate_limit_max_attempts_per_subnet, 0);
}

#[test]
fn backoff_max_must_not_be_below_base() {
    if !in_test_environment(&[
        ("HUBUUM_LOGIN_RATE_LIMIT_BACKOFF_BASE_SECONDS", Some("600")),
        ("HUBUUM_LOGIN_RATE_LIMIT_BACKOFF_MAX_SECONDS", Some("300")),
    ]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "login_rate_limit_backoff_max_seconds (300) must be greater than or equal to login_rate_limit_backoff_base_seconds (600)"
    );
}

#[test]
fn subnet_prefixes_are_validated() {
    if !in_test_environment(&[("HUBUUM_LOGIN_RATE_LIMIT_SUBNET_PREFIX_V4", Some("33"))]) {
        return;
    }

    let error = get_config_from_env().unwrap_err();

    assert_eq!(
        error.to_string(),
        "login_rate_limit_subnet_prefix_v4 must be between 1 and 32"
    );
}

#[test]
fn trusted_proxies_parse_from_env() {
    if !in_test_environment(&[
        ("HUBUUM_TRUSTED_PROXIES", Some("10.0.0.0/8, 192.168.1.1")),
        ("HUBUUM_TRUSTED_PROXY_HOPS", Some("2")),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    for config in [&parsed, &loaded] {
        assert_eq!(config.trusted_proxies.nets().len(), 2);
        assert_eq!(config.trusted_proxy_hops, 2);
    }
}

#[test]
fn trusted_proxies_default_to_empty() {
    if !in_test_environment(&[("HUBUUM_TRUSTED_PROXIES", None)]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    assert!(parsed.trusted_proxies.nets().is_empty());
    assert!(loaded.trusted_proxies.nets().is_empty());
}

#[test]
fn metrics_config_parses_from_env() {
    if !in_test_environment(&[
        ("HUBUUM_METRICS_ENABLED", Some("false")),
        ("HUBUUM_METRICS_PATH", Some("/internal/metrics")),
    ]) {
        return;
    }

    let parsed = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    let loaded = get_config_from_env().unwrap();

    for config in [&parsed, &loaded] {
        assert!(!config.metrics_enabled);
        assert_eq!(config.metrics_path.as_str(), "/internal/metrics");
    }
}

#[rstest]
#[case("metrics", "metrics_path must be an absolute non-root path")]
#[case("/{tail}*", "metrics_path must be a literal HTTP path")]
#[case("/metrics/{id}", "metrics_path must be a literal HTTP path")]
#[case("/metrics?format=text", "metrics_path must be a literal HTTP path")]
#[case("/metrics#fragment", "metrics_path must be a literal HTTP path")]
#[case("/metrics path", "metrics_path must be a literal HTTP path")]
#[case(
    "/internal//metrics",
    "metrics_path must not contain empty path segments"
)]
#[case("/metrics/", "metrics_path must not contain empty path segments")]
fn metrics_path_rejects_invalid_paths(#[case] path: &str, #[case] reason: &str) {
    assert_invalid_metrics_path(path, reason);
}

#[rstest]
#[case("/api")]
#[case("/api/v1/metrics")]
#[case("/healthz")]
#[case("/readyz")]
#[case("/api-doc/openapi.json")]
#[case("/swagger-ui")]
#[case("/swagger-ui/index.html")]
fn metrics_path_must_not_collide_with_existing_routes(#[case] path: &str) {
    assert_invalid_metrics_path(
        path,
        &format!("metrics_path '{path}' collides with an existing application route"),
    );
}

fn assert_invalid_metrics_path(path: &str, reason: &str) {
    if !in_test_environment(&[("HUBUUM_METRICS_PATH", Some(path))]) {
        return;
    }
    // Clap adds argument and usage context around the domain validation error.
    let message = get_config_from_env().unwrap_err().to_string();
    assert!(
        message
            .lines()
            .any(|line| line.contains("--metrics-path") && line.ends_with(reason)),
        "{message}"
    );
}

#[rstest]
#[case(None, None, Ok(None))]
#[case(Some("server.crt"), Some("server.key"), Ok(Some(("server.crt", "server.key"))))]
#[case(
    Some("server.crt"),
    None,
    Err("TLS certificate specified but key is missing")
)]
#[case(
    None,
    Some("server.key"),
    Err("TLS key specified but certificate is missing")
)]
fn both_listeners_resolve_the_same_tls_pair(
    #[case] certificate: Option<&str>,
    #[case] private_key: Option<&str>,
    #[case] expected: Result<Option<(&str, &str)>, &str>,
) {
    let mut config = AppConfig::parse_from(["hubuum"]);
    config.tls_cert_path = certificate.map(str::to_owned);
    config.tls_key_path = private_key.map(str::to_owned);
    assert_eq!(config.tls_key_pair(), expected);
}

#[rstest::rstest]
#[case::export(300, 1)]
#[case::backup(1, 300)]
fn runtime_output_limits_must_fit_the_worker_reservation(
    #[case] export_mib: usize,
    #[case] backup_mib: usize,
) {
    let mut candidate = AppConfig::try_parse_from(["hubuum-server"]).unwrap();
    candidate.artifacts.worker_resident_bytes = 512 << 20;
    candidate.export_max_output_bytes = export_mib << 20;
    candidate.backup_max_output_bytes = backup_mib << 20;
    let error = candidate.validate_runtime_policy().unwrap_err();
    assert!(
        error.to_string().contains("worker resident bytes"),
        "{error}"
    );
}
