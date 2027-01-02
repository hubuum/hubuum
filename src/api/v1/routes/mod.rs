use crate::api::v1::handlers::{
    client_config, event_deliveries, event_sinks, event_subscriptions, events, me,
    system_event_subscriptions,
};
use actix_web::web;

pub mod backups;
pub mod classes;
pub mod collections;
pub mod export_templates;
pub mod exports;
pub mod groups;
pub mod imports;
pub mod relations;
pub mod remote_targets;
pub mod restores;
pub mod search;
pub mod tasks;
pub mod users;

pub fn config(cfg: &mut web::ServiceConfig) {
    cfg.service(
        web::scope("/auth")
            .app_data(
                web::JsonConfig::default()
                    .limit(64 * 1024)
                    .error_handler(|_, req| {
                        if req.path().ends_with("/refresh") {
                            crate::models::auth_session::authentication_failed().into()
                        } else {
                            crate::errors::ApiError::BadRequest(
                                "Invalid authentication request".into(),
                            )
                            .into()
                        }
                    }),
            )
            .wrap(actix_web::middleware::from_fn(
                crate::api::v1::handlers::auth::no_store,
            ))
            .configure(crate::api::v1::handlers::auth::config),
    )
    .service(
        web::scope("/iam/credential-approvals")
            .app_data(
                web::JsonConfig::default()
                    .limit(2 * 1024 * 1024 + 64 * 1024)
                    .error_handler(|_, _| {
                        crate::errors::ApiError::BadRequest(
                            "Invalid credential approval request".into(),
                        )
                        .into()
                    }),
            )
            .configure(crate::api::v1::handlers::credential_approvals::config),
    )
    .service(client_config::get_client_config)
    .service(
        web::scope("/config/lifecycle")
            .wrap(actix_web::middleware::DefaultHeaders::new().add(("Cache-Control", "no-store")))
            .service(client_config::get_lifecycle_capabilities),
    )
    .service(web::scope("/iam/users").configure(users::config))
    .service(web::scope("/iam/groups").configure(groups::config))
    .service(
        web::scope("/iam/service-accounts")
            .configure(crate::api::v1::handlers::service_accounts::config),
    )
    .service(web::scope("/iam/principals").configure(crate::api::v1::handlers::principals::config))
    .service(web::scope("/iam/me").configure(me::config))
    .service(
        web::scope("/archive-queries")
            .app_data(
                web::JsonConfig::default()
                    .limit(4096)
                    .error_handler(|error, request| {
                        use crate::errors::ApiError;
                        use crate::middlewares::api_request_admission::input_limit_exceeded;
                        use actix_web::error::{JsonPayloadError, PayloadError};
                        match error {
                            JsonPayloadError::Overflow { .. }
                            | JsonPayloadError::Payload(PayloadError::Overflow)
                                if input_limit_exceeded(request) =>
                            {
                                return crate::errors::json_error_handler(error, request);
                            }
                            JsonPayloadError::Overflow { .. }
                            | JsonPayloadError::OverflowKnownLength { .. } => {
                                ApiError::PayloadTooLarge("Archive query exceeds 4096 bytes".into())
                            }
                            _ => ApiError::BadRequest("Invalid collection archive query".into()),
                        }
                        .into()
                    }),
            )
            .wrap(actix_web::middleware::DefaultHeaders::new().add(("Cache-Control", "no-store")))
            .service(crate::api::v1::handlers::archive_queries::submit)
            .service(crate::api::v1::handlers::archive_queries::output),
    )
    .service(web::scope("/imports").configure(imports::config))
    .service(web::scope("/backups").configure(backups::config))
    .service(web::scope("/restores").configure(restores::config))
    .service(
        web::scope("/collections")
            .configure(collections::config)
            .configure(event_subscriptions::config)
            .configure(crate::api::v1::handlers::collection_event_sinks::config),
    )
    .service(web::scope("/classes").configure(classes::config))
    .service(web::scope("/search").configure(search::config))
    .service(web::scope("/exports").configure(exports::config))
    .service(web::scope("/event-deliveries").configure(event_deliveries::config))
    .service(web::scope("/event-sinks").configure(event_sinks::config))
    .service(
        web::scope("/system-event-subscriptions").configure(system_event_subscriptions::config),
    )
    .service(web::scope("/tasks").configure(tasks::config))
    .service(web::scope("/events").configure(events::config))
    .service(
        web::scope("/lifecycle-receipts")
            .wrap(actix_web::middleware::DefaultHeaders::new().add(("Cache-Control", "no-store")))
            .service(crate::api::v1::handlers::lifecycle_receipts::get_receipt),
    )
    .service(
        web::scope("/admin/history-lifecycle")
            .wrap(actix_web::middleware::DefaultHeaders::new().add(("Cache-Control", "no-store")))
            .configure(crate::api::v1::handlers::history_lifecycle::config),
    )
    .service(web::scope("/admin").configure(crate::api::v1::handlers::runtime_config::config))
    .service(web::scope("/export-templates").configure(export_templates::config))
    .service(web::scope("/remote-targets").configure(remote_targets::config))
    .service(web::scope("/relations").configure(relations::config));
}
