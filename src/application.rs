use actix_web::{
    App, HttpServer,
    dev::{HttpServiceFactory, Server},
    middleware::from_fn,
    web,
    web::Data,
    web::JsonConfig,
};
use hubuum_storage_core::{DeletionControlStorage, RuntimeRegistration, TaskCapacityStorage};
#[cfg(feature = "swagger-ui")]
use utoipa::OpenApi;
#[cfg(feature = "swagger-ui")]
use utoipa_swagger_ui::SwaggerUi;

use hubuum_storage_core::RuntimeSettingsStorage;
use std::{
    future::Future,
    io,
    net::ToSocketAddrs,
    sync::Arc,
    time::{Duration, Instant},
};
use tracing::{error, info, warn};

use crate::api::openapi::openapi_json as openapi_json_handler;
use crate::backups::BackupSettings;
#[cfg(test)]
use crate::config::get_config;
#[cfg(not(test))]
use crate::config::initialize_config;
use crate::config::running::RunningConfig;
use crate::config::{
    AppConfig, ClientAllowlist, DatabasePrivilegeMode, LoginRateLimitBackendKind, TokenHashKeyRing,
    ValidationMode, token_hash_key_ring,
};
use crate::errors::{
    EXIT_CODE_CONFIG_ERROR, EXIT_CODE_DATABASE_ERROR, EXIT_CODE_INIT_ERROR,
    EXIT_CODE_PERMISSION_BACKEND_ERROR, EXIT_CODE_TLS_ERROR, fatal_error, json_error_handler,
};
use crate::events::{
    ensure_event_delivery_worker_running, ensure_event_fanout_worker_running,
    ensure_event_retention_worker_running,
};
use crate::lifecycle::{
    ShutdownReport, background_worker_count, shutdown_background_workers,
    wait_for_background_worker_exit,
};
use crate::middlewares::maintenance::http_work_is_settled;
use crate::middlewares::rate_limit::{
    LoginRateLimitStoreSettings, initialize_login_rate_limit_store,
};
use crate::permissions::{AppContext, build_permission_backend};
use crate::restores::{
    RestoreSettings, active_maintenance_work, application_work_is_settled,
    ensure_restore_coordinator_running,
};
use crate::secrets::DatabaseCredential;
use crate::services::deletion_recovery::{RuntimeRecoveryLifetime, require_runtime_permit};
use crate::services::event_administration::count_enabled_event_sinks;
use crate::storage::{
    OperationalStateStorage, StorageBackendKind, StorageDatabaseRole, StorageDatabaseRoleNames,
    StorageError, StorageHandle, StorageSettings, initialize_storage,
    inspect_storage_database_privileges,
};
use crate::tasks::{ensure_task_worker_running_with_settings, initialize_task_worker_settings};
use crate::tls::PreparedListener;
use crate::token_retention::ensure_token_retention_worker_running;
use crate::utilities::is_valid_log_level;
use crate::{api, logger, middlewares, observability, tls, utilities};

const HTTP_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

/// Build and run the configured Hubuum process until it shuts down.
///
/// This is the workspace-internal composition boundary used by the server
/// binary. It is not a supported third-party embedding API.
pub async fn run_runtime_from_environment() -> std::io::Result<()> {
    let mut config = load_runtime_config().await;
    let token_hash_key_ring = token_hash_key_ring().unwrap_or_else(|error| {
        fatal_error(
            &format!("Failed to configure token hash keys: {error}"),
            EXIT_CODE_CONFIG_ERROR,
        )
    });
    let listener = PreparedListener::from_config(&config).unwrap_or_else(|error| {
        fatal_error(
            &format!("Failed to configure TLS: {error}"),
            EXIT_CODE_TLS_ERROR,
        )
    });
    let tracing_settings = observability::tracing::TracingSettings::from_config(&config)
        .unwrap_or_else(|error| fatal_error(&error, EXIT_CODE_CONFIG_ERROR));
    let storage_settings = config
        .runtime_storage_settings()
        .await
        .unwrap_or_else(|error| fatal_error(&error, EXIT_CODE_CONFIG_ERROR));
    if let Some(mode) = config.validation {
        (config.bind_ip.as_str(), config.port)
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| {
                std::io::Error::other("Configured listener address cannot be resolved")
            })?;
        if mode == ValidationMode::Full {
            let storage = connect_ready_storage(&config, &storage_settings).await;
            let snapshot = storage
                .load_runtime_settings()
                .await
                .map_err(std::io::Error::other)?;
            let effective = crate::config::runtime::resolve(config.clone(), Some(&snapshot))
                .map_err(|error| std::io::Error::other(error.to_string()))?;
            login_rate_limit_store_settings(&effective).map_err(std::io::Error::other)?;
            match snapshot.authorization() {
                Some(selected) => {
                    crate::permissions::build_permission_backend_for_runtime(
                        &effective, storage, selected,
                    )
                    .await
                }
                None => build_permission_backend(&effective, storage).await,
            }
            .map_err(|error| std::io::Error::other(error.to_string()))?;
            crate::auth::validate_authentication_settings(snapshot.authentication())
                .await
                .map_err(|error| std::io::Error::other(error.to_string()))?;
            println!(
                "Configuration and storage readiness validated for role {}.",
                config.runtime_role.as_str()
            );
        } else {
            login_rate_limit_store_settings(&config).map_err(std::io::Error::other)?;
            println!(
                "Local configuration validated for role {}.",
                config.runtime_role.as_str()
            );
        }
        return Ok(());
    }
    let mut trace_runtime =
        initialize_runtime(&config, &tracing_settings, token_hash_key_ring).await;
    let storage = connect_ready_storage(&config, &storage_settings).await;
    let RuntimeServices {
        app_context,
        backup_settings,
        restore_settings,
        _recovery,
        registration,
    } = initialize_services(&config, storage).await;
    let storage_backend = app_context.storage_backend_descriptor();
    if config.metrics_enabled {
        observability::metrics::storage_backend_identity(storage_backend.kind().as_str());
    }

    // Every process that can serve or originate work must participate in the
    // restore drain barrier. In particular, API-only replicas need their own
    // heartbeat even though they do not run task or event workers.
    ensure_restore_coordinator_running(app_context.clone_backend());

    let active_event_sinks = match count_enabled_event_sinks(&app_context).await {
        Ok(count) => Some(count),
        Err(error) => {
            warn!(
                message = "failed to count active event sinks for startup metadata",
                error = %error,
            );
            None
        }
    };

    let result = if config.runtime_role.serves_http() {
        run_http_role(
            &config,
            &app_context,
            &backup_settings,
            &restore_settings,
            active_event_sinks,
            listener,
        )
        .await
    } else {
        run_worker_role(
            &config,
            &app_context,
            &backup_settings,
            active_event_sinks,
            listener,
        )
        .await
    };
    let workers = shutdown_background_workers(Duration::from_secs(30)).await;
    let templates = hubuum_templates::shutdown_template_workers()
        .await
        .map_err(|error| io::Error::other(error.to_string()));
    let result = RuntimeShutdown {
        role: result,
        workers,
        templates,
        active_work: active_maintenance_work(),
        http_settled: http_work_is_settled(),
        application_settled: application_work_is_settled(),
    }
    .finish(app_context.backend().unregister_runtime(registration))
    .await;
    if let Err(error) = &result {
        error!(
            message = "Runtime shutdown or registration removal could not be confirmed; protected registrations continue to gate offline cleanup",
            reason = %error,
        );
    } else {
        _recovery.release();
    }
    drop(app_context);
    if let Err(error) = trace_runtime.shutdown().await {
        warn!(
            message = "OpenTelemetry shutdown did not complete cleanly",
            error
        );
    }
    result
}

struct RuntimeShutdown {
    role: io::Result<()>,
    workers: ShutdownReport,
    templates: io::Result<()>,
    active_work: usize,
    http_settled: bool,
    application_settled: bool,
}

impl RuntimeShutdown {
    async fn finish(
        self,
        unregister: impl Future<Output = Result<(), StorageError>>,
    ) -> io::Result<()> {
        self.role?;
        if !self.workers.panicked.is_empty() || !self.workers.timed_out.is_empty() {
            return Err(io::Error::other(
                "Background work did not settle; retaining protected runtime registration",
            ));
        }
        self.templates?;
        if self.active_work != 0 {
            return Err(io::Error::other(
                "Request or worker activity remains; retaining protected runtime registration",
            ));
        }
        if !self.http_settled {
            return Err(io::Error::other(
                "HTTP work did not settle; retaining protected runtime registration",
            ));
        }
        if !self.application_settled {
            return Err(io::Error::other(
                "Application work did not settle; retaining protected runtime registration",
            ));
        }
        unregister
            .await
            .map_err(|error| io::Error::other(error.to_string()))
    }
}

async fn load_runtime_config() -> AppConfig {
    if let Err(e) = tls::install_default_crypto_provider() {
        fatal_error(
            &format!("Failed to initialize TLS cryptography: {e}"),
            EXIT_CODE_INIT_ERROR,
        );
    }

    #[cfg(not(test))]
    let config = match initialize_config() {
        Ok(cfg) => cfg.clone(),
        Err(e) => fatal_error(
            &format!("Failed to load configuration: {}", e),
            EXIT_CODE_CONFIG_ERROR,
        ),
    };
    #[cfg(test)]
    let config = match get_config() {
        Ok(cfg) => cfg.clone(),
        Err(e) => fatal_error(
            &format!("Failed to load configuration: {}", e),
            EXIT_CODE_CONFIG_ERROR,
        ),
    };
    if !is_valid_log_level(&config.log_level) {
        fatal_error(
            &format!("Invalid log level: {}", config.log_level),
            EXIT_CODE_CONFIG_ERROR,
        );
    }
    if let Err(error) = crate::secrets::initialize(&config.secrets) {
        fatal_error(
            &format!("Failed to configure secret sources: {error}"),
            EXIT_CODE_CONFIG_ERROR,
        );
    }

    let alias = config.runtime_settings_encryption_key_ref.as_deref().unwrap_or_else(|| {
        fatal_error("HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF or --runtime-settings-encryption-key-ref is required for every API and worker", EXIT_CODE_CONFIG_ERROR)
    });
    crate::secrets::resolve_runtime_settings_key(alias, None)
        .await
        .unwrap_or_else(|error| {
            fatal_error(
                &format!("Cannot resolve HUBUUM_RUNTIME_SETTINGS_ENCRYPTION_KEY_REF: {error}"),
                EXIT_CODE_CONFIG_ERROR,
            )
        });
    config
}

async fn initialize_runtime(
    config: &AppConfig,
    tracing_settings: &observability::tracing::TracingSettings,
    token_hash_key_ring: &TokenHashKeyRing,
) -> observability::tracing::TraceRuntime {
    hubuum_templates::set_worker_event_handler(observability::metrics::template_worker_event);
    let trace_runtime = observability::tracing::initialize(tracing_settings)
        .await
        .unwrap_or_else(|error| fatal_error(&error, EXIT_CODE_INIT_ERROR));
    if let Err(err) =
        logger::init_json_logging_with_tracer(&config.log_level, trace_runtime.tracer())
    {
        fatal_error(&err, EXIT_CODE_CONFIG_ERROR);
    }

    if !token_hash_key_ring.is_stable() {
        warn!(
            message = "The token hash key is unavailable; using an ephemeral in-memory key. Existing tokens will be invalid after restart.",
            recommendation = "Configure a stable token key through the selected Hubuum secret source to preserve token validity across restarts"
        );
    }

    if config.metrics_enabled {
        if let Err(e) = observability::metrics::init() {
            fatal_error(
                &format!("Failed to initialize metrics: {}", e),
                EXIT_CODE_INIT_ERROR,
            );
        }
        observability::metrics::runtime_identity(config.runtime_role);
        observability::metrics::tracing_config(
            if tracing_settings.enabled() {
                tracing_settings.sampling_mode().as_str()
            } else {
                "off"
            },
            tracing_settings.sample_ratio(),
            config.tracing_queue_capacity,
        );
        observability::metrics::token_hash_key_ring(
            if token_hash_key_ring.is_stable() {
                "stable"
            } else {
                "ephemeral"
            },
            token_hash_key_ring.active_key_id().as_str(),
            token_hash_key_ring.identity(),
            1,
            u64::try_from(token_hash_key_ring.previous_key_ids().count()).unwrap_or(u64::MAX),
        );
    }
    trace_runtime
}

struct RuntimeServices {
    _recovery: RuntimeRecoveryLifetime,
    registration: RuntimeRegistration,
    app_context: AppContext,
    backup_settings: BackupSettings,
    restore_settings: RestoreSettings,
}

impl AppConfig {
    async fn runtime_storage_settings(&mut self) -> Result<StorageSettings, String> {
        let settings = match self.storage_backend {
            StorageBackendKind::Memory => StorageSettings::memory(),
            StorageBackendKind::Postgres => {
                self.database_url = crate::secrets::resolve_database_url(
                    DatabaseCredential::Runtime,
                    Some(&self.database_url),
                    self.database_url_override.as_ref(),
                )
                .await
                .map_err(|error| format!("Failed to resolve the database connection secret: {error}"))?
                .ok_or_else(|| "Database URL is missing from the selected secret source; configure HUBUUM_DATABASE_URL or database/url, or pass --database-url".to_string())?;
                StorageSettings::postgres(self.database_url.clone())
                    .max_connections(self.db_pool_size)
                    .statement_timeout_ms(self.db_statement_timeout_ms)
                    .acquire_timeout_ms(self.db_pool_acquire_timeout_ms)
                    .build()
                    .map_err(|error| error.to_string())?
            }
        };
        Ok(settings.with_schema_limits(self.schema_limits()))
    }

    fn runtime_database_roles(&self) -> Result<Option<StorageDatabaseRoleNames>, String> {
        if self.storage_backend != StorageBackendKind::Postgres
            || !self.database_role_mode.uses_split_roles()
        {
            return Ok(None);
        }
        StorageDatabaseRoleNames::new(
            self.database_owner_role.clone(),
            self.database_migrator_role.clone(),
            self.database_runtime_role.clone(),
        )
        .map(Some)
        .map_err(|error| error.to_string())
    }
}

async fn connect_ready_storage(
    config: &AppConfig,
    storage_settings: &StorageSettings,
) -> StorageHandle {
    let storage = initialize_storage(storage_settings)
        .unwrap_or_else(|error| fatal_error(&error.to_string(), EXIT_CODE_CONFIG_ERROR))
        .with_query_observations(config.query_observation_settings());
    let readiness = storage
        .get_readiness_snapshot()
        .await
        .unwrap_or_else(|error| {
            fatal_error(
                &format!("Storage backend is not ready: {error}"),
                EXIT_CODE_DATABASE_ERROR,
            )
        });
    if !readiness.storage_is_ready() {
        fatal_error(
            "Storage backend schema is not ready",
            EXIT_CODE_DATABASE_ERROR,
        );
    }
    if let Some(database_roles) = config
        .runtime_database_roles()
        .unwrap_or_else(|error| fatal_error(&error, EXIT_CODE_CONFIG_ERROR))
    {
        let privilege_report = inspect_storage_database_privileges(
            storage_settings,
            StorageDatabaseRole::Runtime,
            &database_roles,
        )
        .await;
        match privilege_report {
            Ok(Some(report)) if report.is_safe() => {
                info!(
                    message = "Database runtime privileges satisfy the generated manifest",
                    role = report.role(),
                    privilege_mode = config.database_privilege_mode.as_str(),
                );
            }
            Ok(Some(report)) => {
                if config.validation.is_some() {
                    eprintln!(
                        "Database runtime privilege audit found {} dangerous and {} missing privileges.",
                        report.dangerous().len(),
                        report.missing().len()
                    );
                }
                for finding in report.dangerous() {
                    warn!(
                        message = "Dangerous database runtime privilege detected",
                        role = report.role(),
                        code = finding.code(),
                        object = finding.object(),
                        detail = finding.detail(),
                    );
                }
                for finding in report.missing() {
                    warn!(
                        message = "Required database runtime privilege is missing",
                        role = report.role(),
                        code = finding.code(),
                        object = finding.object(),
                        detail = finding.detail(),
                    );
                }
                if config.database_privilege_mode == DatabasePrivilegeMode::Strict {
                    fatal_error(
                        "Database runtime privileges do not satisfy the generated manifest",
                        EXIT_CODE_DATABASE_ERROR,
                    );
                }
            }
            Ok(None) => {}
            Err(error) => {
                if config.validation.is_some() {
                    eprintln!("Database runtime privilege inspection failed: {error}");
                }
                warn!(
                    message = "Database runtime privilege inspection failed",
                    role = database_roles.runtime(),
                    error = %error,
                );
                if config.database_privilege_mode == DatabasePrivilegeMode::Strict {
                    fatal_error(
                        "Database runtime privilege inspection failed in strict mode",
                        EXIT_CODE_DATABASE_ERROR,
                    );
                }
            }
        }
    }

    storage
}

async fn initialize_services(config: &AppConfig, storage: StorageHandle) -> RuntimeServices {
    utilities::auth::initialize_dummy_password_hash();
    let recovery = require_runtime_permit(&storage, &config.control_recovery)
        .await
        .and_then(|permit| permit.protect_renderers())
        .unwrap_or_else(|error| {
            fatal_error(
                &format!("Recovery startup gate: {error}"),
                EXIT_CODE_DATABASE_ERROR,
            )
        });
    // Register under the authority lock before bootstrap writes, services,
    // workers or listeners can start. Failed initialization deliberately leaves
    // this durable membership blocking offline cleanup.
    let registration = storage
        .register_runtime_isolated(recovery.isolation_domain())
        .await
        .unwrap_or_else(|error| {
            fatal_error(
                &format!("Protected runtime registration failed: {error}"),
                EXIT_CODE_DATABASE_ERROR,
            )
        });
    let recovery = recovery.into_runtime_lifetime();
    let storage = storage.with_runtime_owner(registration.owner());
    let startup_storage = storage.clone();
    crate::restores::with_application_work(&startup_storage, async {
        let initial_policy = config
            .initial_task_admission_policy()
            .unwrap_or_else(|error| fatal_error(&error.to_string(), EXIT_CODE_CONFIG_ERROR));
        let task_policy = storage
            .initialize_task_policy(initial_policy)
            .await
            .unwrap_or_else(|error| {
                fatal_error(
                    &format!("Failed to initialize shared task policy: {error}"),
                    EXIT_CODE_DATABASE_ERROR,
                )
            });
        info!(
            task_policy_revision = task_policy.revision().get(),
            "Shared task admission policy loaded"
        );
        let backup_settings = BackupSettings::new(
            config.backup_output_retention_hours,
            config
                .backup_budget()
                .unwrap_or_else(|error| fatal_error(&error.to_string(), EXIT_CODE_CONFIG_ERROR)),
        )
        .unwrap_or_else(|error| fatal_error(&error, EXIT_CODE_CONFIG_ERROR));
        let restore_settings = RestoreSettings::new(
            config.restore_stage_retention_minutes,
            config.restore_max_upload_bytes,
        )
        .unwrap_or_else(|error| fatal_error(&error, EXIT_CODE_CONFIG_ERROR));

        let task_worker_settings = config
            .task_worker_settings()
            .unwrap_or_else(|error| fatal_error(&error.to_string(), EXIT_CODE_CONFIG_ERROR));
        initialize_task_worker_settings(task_worker_settings)
            .unwrap_or_else(|error| fatal_error(&error, EXIT_CODE_INIT_ERROR));

        let initialization_settings =
            utilities::init::InitializationSettings::new(config.admin_groupname.clone())
                .unwrap_or_else(|error| fatal_error(&error, EXIT_CODE_CONFIG_ERROR));
        if let Err(e) = utilities::init::init(&storage, &initialization_settings).await {
            fatal_error(
                &format!("Critical storage initialization failed: {}", e),
                EXIT_CODE_INIT_ERROR,
            );
        }

        // Apply shared runtime settings before this process can serve requests or
        // start background work.
        let applied = storage
            .refresh_runtime_settings()
            .await
            .unwrap_or_else(|error| {
                fatal_error(
                    &format!("Failed to load runtime settings: {error}"),
                    EXIT_CODE_DATABASE_ERROR,
                )
            });
        let permission_backend = match applied
            .snapshot()
            .and_then(|snapshot| snapshot.authorization())
        {
            Some(selected) => crate::permissions::build_permission_backend_for_runtime(
                config,
                storage.clone(),
                selected,
            )
            .await
            .unwrap_or_else(|_| {
                Arc::new(crate::permissions::LocalPermissionBackend::new(
                    storage.clone(),
                    config.admin_groupname.clone(),
                ))
            }),
            None => build_permission_backend(config, storage.clone())
                .await
                .unwrap_or_else(|error| {
                    fatal_error(
                        &format!("Failed to initialize permission backend: {error}"),
                        EXIT_CODE_PERMISSION_BACKEND_ERROR,
                    )
                }),
        };
        let task_receipts = crate::services::deletion_recovery::TaskReceiptService::configured(
            &config.control_recovery,
        )
        .await
        .unwrap_or_else(|error| {
            fatal_error(
                &format!("Task receipt configuration: {error}"),
                EXIT_CODE_CONFIG_ERROR,
            )
        });
        let app_context = AppContext::new(storage, permission_backend)
            .with_history_archive_filesystem(config.history_archive_filesystem.as_ref())
            .await
            .unwrap_or_else(|error| {
                fatal_error(
                    &format!("History archive configuration: {error}"),
                    EXIT_CODE_CONFIG_ERROR,
                )
            })
            .with_task_receipts(task_receipts)
            .with_history_retention(config.control_recovery.clone())
            .with_configured_deployment_authorization(config.permission_backend);
        app_context.apply_runtime_settings(&applied).await;
        if let Err(error) =
            crate::auth::ensure_configured_identity_scopes(app_context.backend()).await
        {
            fatal_error(
                &format!("Failed to initialize authentication identity scopes: {error}"),
                EXIT_CODE_INIT_ERROR,
            );
        }
        app_context.start_runtime_settings_reconciler();
        Ok::<_, crate::storage::StorageError>(RuntimeServices {
            _recovery: recovery,
            registration,
            app_context,
            backup_settings,
            restore_settings,
        })
    })
    .await
    .unwrap_or_else(|error| {
        fatal_error(
            &format!("Registered startup admission failed: {error}"),
            EXIT_CODE_DATABASE_ERROR,
        )
    })
}

async fn run_worker_role(
    config: &AppConfig,
    app_context: &AppContext,
    backup_settings: &BackupSettings,
    active_event_sinks: Option<i64>,
    listener: PreparedListener,
) -> std::io::Result<()> {
    let storage_backend = app_context.storage_backend_descriptor();
    let authorization_backend = app_context.permission_backend().kind();
    let metrics_server = start_worker_metrics_server(config, app_context.clone(), listener)?;
    start_background_workers(app_context, backup_settings);
    info!(
        message = "worker startup",
        version = env!("CARGO_PKG_VERSION"),
        git_sha = crate::build_git_sha(),
        runtime_role = config.runtime_role.as_str(),
        task_workers = config.task_workers,
        event_fanout_workers = config.event_fanout_workers,
        event_delivery_workers = config.event_delivery_workers,
        db_backend = storage_backend.kind().as_str(),
        storage_backend = storage_backend.kind().as_str(),
        authorization_backend,
        active_event_sinks,
        metrics_listener = true,
    );
    let supervision_result = supervise_worker_process(Some(metrics_server)).await;
    if let Err(error) = &supervision_result {
        error!(
            message = "Worker process supervision failed",
            reason = %error,
        );
    }
    supervision_result
}

async fn run_http_role(
    config: &AppConfig,
    app_context: &AppContext,
    backup_settings: &BackupSettings,
    restore_settings: &RestoreSettings,
    active_event_sinks: Option<i64>,
    listener: PreparedListener,
) -> std::io::Result<()> {
    let (server, _) = start_http_role(
        config,
        app_context,
        backup_settings,
        restore_settings,
        active_event_sinks,
        listener,
    )
    .await?;
    supervise_http_server(server, wait_for_runtime_shutdown()).await
}

pub(crate) async fn start_http_role(
    config: &AppConfig,
    app_context: &AppContext,
    backup_settings: &BackupSettings,
    restore_settings: &RestoreSettings,
    active_event_sinks: Option<i64>,
    listener: PreparedListener,
) -> std::io::Result<(Server, std::net::SocketAddr)> {
    let storage_backend = app_context.storage_backend_descriptor();
    let authorization_backend = app_context.permission_backend().kind();
    let login_rate_limit_store_settings = login_rate_limit_store_settings(config)
        .unwrap_or_else(|error| fatal_error(&error, EXIT_CODE_CONFIG_ERROR));
    initialize_login_rate_limit_store(login_rate_limit_store_settings)
        .await
        .unwrap_or_else(|error| {
            fatal_error(
                &format!("Failed to initialize login rate-limit store: {error}"),
                EXIT_CODE_INIT_ERROR,
            )
        });

    let client_allowlist = config.client_allowlist.clone();
    let proxy_trust = middlewares::ProxyTrust::new(
        config.trust_ip_headers,
        config.trusted_proxies.nets().to_vec(),
        config.trusted_proxy_hops,
    );
    let running_config = RunningConfig::from_app_config_and_storage(config, storage_backend);
    let server_app_context = app_context.clone();
    let background_worker_context = app_context.clone();
    let app_backup_settings = backup_settings.clone();
    let app_restore_settings = restore_settings.clone();
    let owned_http_publication = server_app_context.backend().uses_online_history();

    let server = HttpServer::new(move || {
        let app = App::new()
            .wrap(from_fn(middlewares::actor_context))
            .wrap(from_fn(middlewares::history_publication::transmit))
            .wrap(from_fn(middlewares::reject_during_maintenance))
            // Actix runs the last registered middleware first. Reject disallowed
            // clients before bearer-token resolution can touch the database.
            .wrap(middlewares::ClientAllowlistMiddleware::new_with_trust(
                client_allowlist.clone(),
                proxy_trust.clone(),
            ))
            .wrap(from_fn(middlewares::apply_runtime_settings))
            .wrap(middlewares::TracingMiddleware::new_with_trust(
                proxy_trust.clone(),
            ))
            .wrap(from_fn(middlewares::resolve_runtime_settings))
            .app_data(Data::new(proxy_trust.clone()))
            .app_data(Data::new(running_config.clone()))
            .app_data(Data::new(app_backup_settings.clone()))
            .app_data(Data::new(app_restore_settings.clone()))
            .app_data(Data::new(server_app_context.clone()))
            .app_data(JsonConfig::default().error_handler(json_error_handler))
            .route("/api-doc/openapi.json", web::get().to(openapi_json_handler));

        let app = app.default_service(web::to(observability::metrics::runtime_endpoint));

        #[cfg(feature = "swagger-ui")]
        let app = app.service(
            SwaggerUi::new("/swagger-ui/{_:.*}")
                .url("/api-doc/openapi.json", api::openapi::ApiDoc::openapi()),
        );

        app.configure(api::config)
    })
    .on_connect(move |io, extensions| {
        if owned_http_publication {
            middlewares::history_publication::on_connect(io, extensions);
        }
    });

    let bind_address = format!("{}:{}", config.bind_ip, config.port);

    let tls_enabled = !matches!(listener, PreparedListener::Plain);
    let server = listener.bind(server, &bind_address)?;

    if config.runtime_role.runs_background_workers() {
        start_background_workers(&background_worker_context, backup_settings);
    }

    info!(
        message = "server startup",
        version = env!("CARGO_PKG_VERSION"),
        git_sha = crate::build_git_sha(),
        runtime_role = config.runtime_role.as_str(),
        bind_address = bind_address.as_str(),
        tls = tls_enabled,
        log_format = "json",
        log_level = config.log_level.as_str(),
        actix_workers = config.actix_workers,
        task_workers = config.task_workers,
        event_fanout_workers = config.event_fanout_workers,
        event_delivery_workers = config.event_delivery_workers,
        db_backend = storage_backend.kind().as_str(),
        storage_backend = storage_backend.kind().as_str(),
        authorization_backend,
        login_rate_limit_backend = config.login_rate_limit_backend.as_str(),
        active_event_sinks,
    );

    // Own the signal path so every successful exit follows an explicit graceful
    // stop. Actix's built-in forced signal path does not wait for its workers.
    let address = server.addrs()[0];
    let server = server
        .disable_signals()
        .shutdown_timeout(HTTP_SHUTDOWN_TIMEOUT.as_secs())
        .workers(config.actix_workers)
        .run();
    Ok((server, address))
}

async fn supervise_http_server(
    mut server: Server,
    shutdown: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    let handle = server.handle();
    let outcome = tokio::select! {
        result = &mut server => return result.and(Err(io::Error::other(
            "HTTP server stopped without an explicit shutdown",
        ))),
        outcome = shutdown => outcome,
    };
    // Continue polling the server while its stop command drains workers. Merely
    // dropping the Server future does not establish that its listener stopped.
    let started = Instant::now();
    let ((), stopped) = tokio::join!(handle.stop(true), server);
    stopped?;
    // Actix discards the worker's graceful/forced completion flag. A stop that
    // reaches its grace deadline cannot establish clean runtime settlement.
    if started.elapsed() >= HTTP_SHUTDOWN_TIMEOUT {
        return Err(io::Error::other("HTTP shutdown reached its grace deadline"));
    }
    outcome
}

async fn wait_for_runtime_shutdown() -> io::Result<()> {
    if background_worker_count() == 0 {
        return wait_for_shutdown_signal().await;
    }
    tokio::select! {
        shutdown = wait_for_shutdown_signal() => shutdown,
        error = wait_for_background_worker_failure() => Err(error),
    }
}

fn start_background_workers(context: &AppContext, backup_settings: &BackupSettings) {
    ensure_task_worker_running_with_settings(context.clone(), backup_settings.clone());
    ensure_event_fanout_worker_running(context.clone_backend());
    ensure_event_delivery_worker_running(context.clone_backend());
    ensure_event_retention_worker_running(context.clone_backend());
    ensure_token_retention_worker_running(context.clone_backend());
}

async fn wait_for_background_worker_failure() -> std::io::Error {
    let exit = wait_for_background_worker_exit().await;
    std::io::Error::other(format!("Background worker supervision failed: {exit}"))
}

async fn supervise_worker_process(metrics_server: Option<Server>) -> std::io::Result<()> {
    let Some(mut metrics_server) = metrics_server else {
        return tokio::select! {
            shutdown = wait_for_shutdown_signal() => shutdown,
            error = wait_for_background_worker_failure() => Err(error),
        };
    };

    let metrics_server_handle = metrics_server.handle();
    let result = tokio::select! {
        shutdown = wait_for_shutdown_signal() => shutdown,
        error = wait_for_background_worker_failure() => Err(error),
        result = &mut metrics_server => return match result {
            Ok(()) => Err(std::io::Error::other(
                "Worker metrics HTTP server stopped unexpectedly",
            )),
            Err(error) => Err(error),
        },
    };
    let ((), stopped) = tokio::join!(metrics_server_handle.stop(true), metrics_server);
    stopped?;
    result
}

fn worker_metrics_service(
    client_allowlist: ClientAllowlist,
    proxy_trust: middlewares::ProxyTrust,
    context: AppContext,
) -> impl HttpServiceFactory {
    web::scope("")
        .wrap(middlewares::ClientAllowlistMiddleware::new_with_trust(
            client_allowlist,
            proxy_trust.clone(),
        ))
        .wrap(from_fn(middlewares::apply_runtime_settings))
        .wrap(middlewares::TracingMiddleware::new_with_trust(proxy_trust))
        .wrap(from_fn(middlewares::resolve_runtime_settings))
        .app_data(Data::new(context))
        .default_service(web::to(observability::metrics::runtime_endpoint))
}

fn start_worker_metrics_server(
    config: &AppConfig,
    context: AppContext,
    listener: PreparedListener,
) -> std::io::Result<Server> {
    let client_allowlist = config.client_allowlist.clone();
    let proxy_trust = middlewares::ProxyTrust::new(
        config.trust_ip_headers,
        config.trusted_proxies.nets().to_vec(),
        config.trusted_proxy_hops,
    );
    let server = HttpServer::new(move || {
        App::new().service(worker_metrics_service(
            client_allowlist.clone(),
            proxy_trust.clone(),
            context.clone(),
        ))
    });
    let bind_address = format!("{}:{}", config.bind_ip, config.port);
    let server = listener.bind(server, &bind_address)?;

    // The worker supervisor owns SIGINT/SIGTERM handling and initiates a
    // graceful stop through the server handle. Letting Actix install a second
    // signal handler creates a race that can misclassify normal shutdown as an
    // unexpected metrics-server exit.
    Ok(server.disable_signals().workers(1).run())
}

fn login_rate_limit_store_settings(
    config: &AppConfig,
) -> Result<LoginRateLimitStoreSettings, String> {
    match config.login_rate_limit_backend {
        LoginRateLimitBackendKind::Memory => Ok(LoginRateLimitStoreSettings::in_memory()),
        LoginRateLimitBackendKind::Valkey => {
            #[cfg(feature = "login-rate-limit-valkey")]
            {
                let url = config.login_rate_limit_valkey_url.clone().ok_or_else(|| {
                    "login rate-limit Valkey URL is required for the Valkey backend".to_string()
                })?;
                LoginRateLimitStoreSettings::valkey(
                    url,
                    config.login_rate_limit_valkey_prefix.clone(),
                    Duration::from_millis(config.login_rate_limit_valkey_io_timeout_ms),
                )
            }
            #[cfg(not(feature = "login-rate-limit-valkey"))]
            {
                Err("the Valkey login rate-limit backend is not compiled in".to_string())
            }
        }
    }
}

#[cfg(unix)]
async fn wait_for_shutdown_signal() -> std::io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
async fn wait_for_shutdown_signal() -> std::io::Result<()> {
    tokio::signal::ctrl_c().await
}

#[cfg(test)]
mod runtime_shutdown_tests;

#[cfg(test)]
mod history_publication_tests;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use actix_web::{http::StatusCode, test as actix_test};
    use rstest::rstest;

    use crate::config::DatabaseRoleMode;
    use crate::permissions::LocalPermissionBackend;
    use crate::storage::StorageHandle;
    use clap::Parser;
    use hubuum_storage_postgres::{PostgresPool, PostgresPoolSettings, build_postgres_pool};

    use super::*;

    static METRICS_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[rstest]
    #[case(StorageBackendKind::Postgres, DatabaseRoleMode::Split, true)]
    #[case(StorageBackendKind::Postgres, DatabaseRoleMode::Single, false)]
    #[case(StorageBackendKind::Memory, DatabaseRoleMode::Split, false)]
    #[case(StorageBackendKind::Memory, DatabaseRoleMode::Single, false)]
    fn runtime_database_roles_follow_the_selected_backend(
        #[case] backend: StorageBackendKind,
        #[case] roles: DatabaseRoleMode,
        #[case] expected: bool,
    ) {
        let mut config = AppConfig::parse_from(["hubuum"]);
        config.storage_backend = backend;
        config.database_role_mode = roles;
        assert_eq!(config.runtime_database_roles().unwrap().is_some(), expected);
    }

    fn unreachable_pool() -> PostgresPool {
        let settings = PostgresPoolSettings::builder(
            "postgres://hubuum:hubuum@127.0.0.1:1/hubuum_worker_metrics_unreachable",
        )
        .max_size(1)
        .statement_timeout_ms(0)
        .acquire_timeout_ms(5)
        .build()
        .expect("unreachable test pool settings should be valid");
        build_postgres_pool(&settings).expect("unreachable test pool must be constructible")
    }

    fn unreachable_context() -> AppContext {
        let pool = unreachable_pool();
        crate::tests::app_context_with_permission_backend(
            pool.clone(),
            Arc::new(LocalPermissionBackend::new(
                StorageHandle::postgres(pool),
                "admin".to_string(),
            )),
        )
    }

    fn api_metrics_test_service(context: AppContext) -> impl HttpServiceFactory {
        web::scope("")
            .wrap(from_fn(middlewares::actor_context))
            .wrap(from_fn(middlewares::reject_during_maintenance))
            .wrap(middlewares::ClientAllowlistMiddleware::new(
                ClientAllowlist::Any,
            ))
            .wrap(from_fn(middlewares::apply_runtime_settings))
            .wrap(middlewares::TracingMiddleware::new_with_trust(
                middlewares::ProxyTrust::peer_only(),
            ))
            .wrap(from_fn(middlewares::resolve_runtime_settings))
            .app_data(Data::new(RunningConfig::from(
                &crate::config::get_config().unwrap(),
            )))
            .app_data(Data::new(context))
            .default_service(web::to(observability::metrics::runtime_endpoint))
    }

    #[rstest]
    #[case::worker_scrape(true, "/metrics", true, StatusCode::OK)]
    #[case::api_scrape(false, "/metrics", true, StatusCode::OK)]
    #[case::worker_missing_peer(true, "/metrics", false, StatusCode::FORBIDDEN)]
    #[case::api_missing_peer(false, "/metrics", false, StatusCode::FORBIDDEN)]
    #[case::worker_other_path(true, "/other", true, StatusCode::SERVICE_UNAVAILABLE)]
    #[case::api_request(false, "/api/v1/classes", true, StatusCode::SERVICE_UNAVAILABLE)]
    #[actix_web::test]
    async fn metrics_availability_after_settings_refresh_failure(
        #[case] worker: bool,
        #[case] path: &str,
        #[case] has_peer: bool,
        #[case] expected: StatusCode,
    ) {
        let _lock = METRICS_TEST_LOCK.lock().await;
        let context = unreachable_context();
        assert!(context.backend().refresh_runtime_settings().await.is_err());
        assert!(
            context
                .backend()
                .applied_runtime_settings()
                .ensure_security_current()
                .is_err()
        );
        let app = actix_test::init_service(App::new().configure(|cfg| {
            if worker {
                cfg.service(worker_metrics_service(
                    ClientAllowlist::Any,
                    middlewares::ProxyTrust::peer_only(),
                    context,
                ));
            } else {
                cfg.service(api_metrics_test_service(context));
            }
        }))
        .await;
        let mut request = actix_test::TestRequest::get().uri(path);
        if has_peer {
            request = request.peer_addr("127.0.0.1:4242".parse().unwrap());
        }
        match actix_test::try_call_service(&app, request.to_request()).await {
            Ok(response) => {
                assert_eq!(response.status(), expected);
                if expected == StatusCode::OK {
                    let body = actix_test::read_body(response).await;
                    let body = std::str::from_utf8(&body).unwrap();
                    assert!(body.contains("hubuum_process_start_time_seconds"));
                    assert!(body.contains("hubuum_tasks"));
                }
            }
            Err(error) => assert_eq!(error.as_response_error().status_code(), expected),
        }
    }

    #[rstest]
    #[case::allowed(false, StatusCode::OK)]
    #[case::outside_scrape_network(true, StatusCode::NOT_FOUND)]
    #[actix_web::test]
    async fn runtime_metrics_path_skips_maintenance_database_reads(
        #[case] denied: bool,
        #[case] expected: StatusCode,
    ) {
        let _lock = METRICS_TEST_LOCK.lock().await;
        let app = actix_test::init_service(
            App::new().service(api_metrics_test_service(unreachable_context())),
        )
        .await;
        let mut config = crate::config::get_config().unwrap();
        config.metrics_enabled = true;
        config.metrics_path = "/internal/runtime-metrics".parse().unwrap();
        let request = actix_test::TestRequest::get()
            .uri(config.metrics_path.as_str())
            .peer_addr("127.0.0.1:4242".parse().unwrap());
        let request = if denied {
            request.insert_header(("X-Hubuum-Deny-Metrics", "1"))
        } else {
            request
        }
        .to_request();
        // A maintenance-state read would fail against this unreachable database.
        // Both the exemption and the endpoint must use this request's new path.
        let response = crate::config::runtime::scope(
            Arc::new(config),
            actix_test::call_service(&app, request),
        )
        .await;
        assert_eq!(response.status(), expected);
    }

    #[rstest]
    #[case::api(false)]
    #[case::worker(true)]
    #[actix_web::test]
    async fn stale_policy_rejections_are_instrumented(#[case] worker: bool) {
        let _lock = METRICS_TEST_LOCK.lock().await;
        let context = unreachable_context();
        assert!(context.backend().refresh_runtime_settings().await.is_err());
        let app = actix_test::init_service(App::new().configure(|cfg| {
            if worker {
                cfg.service(worker_metrics_service(
                    ClientAllowlist::Any,
                    middlewares::ProxyTrust::peer_only(),
                    context,
                ));
            } else {
                cfg.service(api_metrics_test_service(context));
            }
        }))
        .await;
        let scrape_request = || {
            actix_test::TestRequest::get()
                .uri("/metrics")
                .peer_addr("127.0.0.1:4242".parse().unwrap())
                .to_request()
        };
        let before = actix_test::call_and_read_body(&app, scrape_request()).await;
        let request = actix_test::TestRequest::patch()
            .uri("/api/v1/stale-policy-probe")
            .peer_addr("127.0.0.1:4242".parse().unwrap())
            .to_request();
        let error = actix_test::try_call_service(&app, request)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_response_error().status_code(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let after = actix_test::call_and_read_body(&app, scrape_request()).await;
        for metric in [
            "hubuum_http_requests_total{method=\"PATCH\",route=\"/api/v1/{route}\",status_code=\"503\",status_family=\"5xx\"}",
            "hubuum_http_request_duration_seconds_count{method=\"PATCH\",route=\"/api/v1/{route}\",status_family=\"5xx\"}",
        ] {
            let value = |body: &[u8]| -> f64 {
                std::str::from_utf8(body)
                    .unwrap()
                    .lines()
                    .find_map(|line| line.strip_prefix(metric))
                    .map(|value| value.trim().parse().unwrap())
                    .unwrap_or(0.0)
            };
            assert_eq!(value(&after), value(&before) + 1.0, "{metric}");
        }
    }

    #[actix_web::test]
    async fn worker_metrics_service_instruments_scrape_requests() {
        let _lock = METRICS_TEST_LOCK.lock().await;
        observability::metrics::init().expect("metrics should initialize");
        let app = actix_test::init_service(App::new().service(worker_metrics_service(
            ClientAllowlist::Any,
            middlewares::ProxyTrust::peer_only(),
            unreachable_context(),
        )))
        .await;
        let metrics_request = || {
            actix_test::TestRequest::get()
                .uri("/metrics")
                .peer_addr(
                    "127.0.0.1:4242"
                        .parse()
                        .expect("test peer address should parse"),
                )
                .to_request()
        };

        let response = actix_test::call_service(&app, metrics_request()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().contains_key("x-request-id"));
        actix_test::read_body(response).await;

        let response = actix_test::call_service(&app, metrics_request()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().contains_key("x-request-id"));
        let body = actix_test::read_body(response).await;
        let body = std::str::from_utf8(&body).expect("metrics body should be UTF-8");

        assert!(body.contains(
            "hubuum_http_requests_total{method=\"GET\",route=\"/metrics\",status_code=\"200\",status_family=\"2xx\"}"
        ));
        assert!(body.contains("hubuum_http_requests_in_flight{route=\"/metrics\"} 1"));
    }
}
