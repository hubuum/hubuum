//! Public API fixture for warm archive reads and delayed retrieval.
use super::{AppContext, EventContext, StorageHandle, prefix};
use crate::middlewares::{actor_context, history_publication, reject_during_maintenance};
use actix_web::{App, HttpServer, dev::Server, middleware::from_fn, web};
use hubuum_domain::{PrincipalId, TaskId, TaskIdentity};
use hubuum_storage_core::{
    HistoryArchiveTaskQuery, LocalIdentityCredentialStorage, StorageLocalPasswordReset,
};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use serde_json::json;
use std::time::Duration;

pub(super) async fn enable_password(storage: &StorageHandle, name: &str) {
    let changed = storage
        .reset_local_password(StorageLocalPasswordReset::new(
            name,
            crate::tests::TEST_USER_PASSWORD_HASH.as_str(),
            EventContext::system(),
        ))
        .await
        .unwrap()
        .into_value();
    assert_eq!(changed, 1);
}

pub(super) fn listen(context: AppContext) -> (String, Server) {
    let server = HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(context.clone()))
            .wrap(from_fn(actor_context))
            .wrap(from_fn(history_publication::transmit))
            .wrap(from_fn(reject_during_maintenance))
            .configure(crate::api::config)
    })
    .on_connect(history_publication::on_connect)
    .disable_signals()
    .workers(1)
    .bind(("127.0.0.1", 0))
    .unwrap();
    let origin = format!("http://{}", server.addrs()[0]);
    (origin, server.run())
}

#[derive(Deserialize)]
pub(super) struct Login {
    session_id: uuid::Uuid,
    access_token: String,
}

impl Login {
    pub(super) async fn principal(&self, context: &AppContext) -> PrincipalId {
        use crate::models::Token;
        use crate::services::authentication::authenticate_bearer_token;
        let credential = Token::try_from(self.access_token.clone()).unwrap();
        let authenticated = authenticate_bearer_token(context, &credential)
            .await
            .unwrap();
        assert!(!authenticated.is_permission_scoped() && !authenticated.is_resource_scoped());
        authenticated.principal_id()
    }
    pub(super) fn session_id(&self) -> uuid::Uuid {
        self.session_id
    }
}

#[derive(Deserialize)]
pub(super) struct Reference {
    pub(super) id: TaskId,
    pub(super) task_identity: TaskIdentity,
}

pub(super) struct Api {
    client: Client,
    origin: String,
}

impl Api {
    pub(super) async fn preview_archive_catalog(
        &self,
        bearer: &str,
        window: &hubuum_storage_core::HistoryArchiveCatalogWindow,
    ) -> reqwest::Response {
        self.client
            .post(format!(
                "{}/api/v1/admin/history-lifecycle/archive-catalog-preview",
                self.origin
            ))
            .bearer_auth(bearer)
            .json(window)
            .send()
            .await
            .unwrap()
    }

    pub(super) fn new(origin: String) -> Self {
        Self {
            client: Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(30))
                .build()
                .unwrap(),
            origin,
        }
    }

    pub(super) async fn login(&self, name: &str) -> Login {
        let credentials =
            json!({"client_id": "archive-query-test", "name": name, "password": "testpassword"});
        self.client
            .post(format!("{}/api/v1/auth/login", self.origin))
            .json(&credentials)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    pub(super) async fn get(&self, path: &str, session: &Login) -> reqwest::Response {
        self.client
            .get(format!("{}{path}", self.origin))
            .bearer_auth(&session.access_token)
            .send()
            .await
            .unwrap()
    }

    pub(super) async fn cancel(&self, path: &str, session: &Login) -> reqwest::Response {
        self.client
            .post(format!("{}{path}", self.origin))
            .bearer_auth(&session.access_token)
            .json(&json!({}))
            .send()
            .await
            .unwrap()
    }

    pub(super) async fn submit_and_logout(
        &self,
        name: &str,
        query: &HistoryArchiveTaskQuery,
    ) -> (Login, Reference) {
        let session = self.login(name).await;
        let submission = self
            .client
            .post(format!("{}/api/v1/archive-queries", self.origin))
            .bearer_auth(&session.access_token)
            .header("Idempotency-Key", prefix("archive_query"))
            .json(query)
            .send()
            .await
            .unwrap();
        let status = submission.status();
        let body = submission.bytes().await.unwrap();
        assert_eq!(
            status,
            StatusCode::ACCEPTED,
            "{}",
            String::from_utf8_lossy(&body)
        );
        let reference = serde_json::from_slice(&body).unwrap();
        self.logout(&session).await;
        (session, reference)
    }

    pub(super) async fn logout(&self, session: &Login) {
        let logout = self
            .client
            .post(format!("{}/api/v1/auth/logout", self.origin))
            .bearer_auth(&session.access_token)
            .send()
            .await
            .unwrap();
        assert_eq!(logout.status(), StatusCode::OK);
    }

    pub(super) async fn discover(
        &self,
        original: &Login,
        username: &str,
        reference: &Reference,
    ) -> reqwest::Response {
        let uuid = uuid::Uuid::from_bytes(*reference.task_identity.as_bytes());
        let path = format!("/api/v1/tasks?task_identity={uuid}");
        self.discover_from(&path, original, username, reference)
            .await
    }

    pub(super) async fn discover_from(
        &self,
        path: &str,
        original: &Login,
        username: &str,
        reference: &Reference,
    ) -> reqwest::Response {
        assert_eq!(
            self.get(path, original).await.status(),
            StatusCode::UNAUTHORIZED
        );
        let fresh = self.login(username).await;
        assert_ne!(fresh.session_id, original.session_id);
        let tasks: Vec<serde_json::Value> = self
            .get(path, &fresh)
            .await
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let [task] = tasks.as_slice() else {
            panic!("expected exactly the original task")
        };
        assert_eq!(task["id"], json!(reference.id));
        assert_eq!(task["task_identity"], json!(reference.task_identity));
        assert_eq!(task["status"], "succeeded");
        assert_eq!(task["archive_result"]["state"], "available");
        let output = self
            .get(task["links"]["archive_output"].as_str().unwrap(), &fresh)
            .await;
        let expires = output.headers()["x-hubuum-result-expires-at"]
            .to_str()
            .unwrap();
        assert_eq!(
            serde_json::from_value::<chrono::DateTime<chrono::Utc>>(
                task["archive_result"]["expires_at"].clone()
            )
            .unwrap(),
            chrono::DateTime::parse_from_rfc3339(expires).unwrap()
        );
        output
    }
}
