use super::*;
use hubuum_domain::UserId;
use hubuum_events_core::EventContext;
use hubuum_storage_core::{
    ApiRequestRejection, ExecutionStorage, StorageErrorKind, StorageUserCreate, StorageUserDelete,
    UserStorage,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

use crate::test_support::{
    integration_test_database_url, integration_test_migration_pool, integration_test_pool,
};
use crate::{PostgresPoolSettings, build_postgres_pool};

async fn create_request_user(backend: &PostgresStorage) -> UserId {
    backend
        .create_user(StorageUserCreate::new(
            None,
            format!("api_owner_{}", Uuid::new_v4().simple()),
            "test-hash",
            None,
            None,
            EventContext::system(),
        ))
        .await
        .unwrap()
        .into_value()
        .into_parts()
        .id()
}

#[tokio::test]
async fn settlement_pool_timeout_preserves_owner_until_exact_retry() {
    let settings = PostgresPoolSettings::builder(integration_test_database_url())
        .max_size(1)
        .acquire_timeout_ms(1_000)
        .build()
        .unwrap();
    let pool = build_postgres_pool(&settings).unwrap();
    let backend = PostgresStorage::unobserved(pool.clone());
    let user = create_request_user(&backend).await;
    let principal = PrincipalId::new(user.id()).unwrap();
    let admit = async || {
        backend
            .admit_api_request(principal, ApiRequestClass::ExportSubmission, 0)
            .await
    };
    let original = admit().await.unwrap();
    let peer = admit().await.unwrap();

    // Settlement bypasses productive request slots but still needs a checkout.
    // Hold the only connection until the pool itself returns the failure.
    let held = pool.get().await.unwrap();
    let failed = backend.settle_api_request(original.clone()).await;
    drop(held);
    let timeouts = pool.state().statistics.get_timed_out;
    let blocked = admit().await;
    if let Ok(unexpected) = &blocked {
        backend
            .settle_api_request(unexpected.clone())
            .await
            .unwrap();
    }

    backend.settle_api_request(original.clone()).await.unwrap();
    let replacement = admit().await.unwrap();
    // A replay must fence only the original, leaving both other owners live.
    backend.settle_api_request(original.clone()).await.unwrap();
    let read = async |permit| {
        let scope = backend.current_execution_scope().with_api_request(permit);
        backend.run_in_scope(scope, backend.get_user(user)).await
    };
    let stale = read(original).await;
    let unaffected = read(peer.clone()).await;
    let current = read(replacement.clone()).await;
    backend.settle_api_request(peer).await.unwrap();
    backend.settle_api_request(replacement).await.unwrap();
    backend
        .delete_user(StorageUserDelete::new(user, EventContext::system()))
        .await
        .unwrap()
        .into_value();

    assert_eq!(timeouts, 1);
    assert_eq!(failed.unwrap_err().kind(), StorageErrorKind::Unavailable);
    assert_eq!(
        blocked.unwrap_err().api_request_rejection(),
        Some(ApiRequestRejection::Principal)
    );
    assert_eq!(
        stale.unwrap_err().api_request_rejection(),
        Some(ApiRequestRejection::ReconciliationRequired)
    );
    unaffected.unwrap();
    current.unwrap();
}

#[tokio::test]
async fn expired_unsettled_transaction_retains_capacity_until_fenced_settlement() {
    let backend = PostgresStorage::unobserved(integration_test_pool(4));
    let user = create_request_user(&backend).await;
    let principal = PrincipalId::new(user.id()).unwrap();
    let permit = backend
        .admit_api_request(principal, ApiRequestClass::Aggregate, 0)
        .await
        .unwrap();
    let owner = permit.owner();
    crate::with_connection(&integration_test_migration_pool(1),async move |connection| {
        diesel::sql_query("UPDATE hubuum_control.api_request_owners SET deadline=clock_timestamp()+interval '2 seconds' WHERE owner=$1")
            .bind::<SqlUuid,_>(owner).execute(connection).await?;
        Ok::<_,PostgresStorageError>(())
    }).await.unwrap();
    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let work_backend = backend.clone();
    let work_entered = entered.clone();
    let work_resume = resume.clone();
    let scope = backend
        .current_execution_scope()
        .with_api_request(permit.clone());
    let work = tokio::spawn(async move {
        work_backend
            .run_in_scope_send(
                scope,
                work_backend
                    .runtime()
                    .with_transaction(async move |_connection| {
                        work_entered.notify_one();
                        work_resume.notified().await;
                        Ok::<_, PostgresStorageError>(())
                    }),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(2100)).await;
    let second = backend
        .admit_api_request(principal, ApiRequestClass::History, 0)
        .await
        .unwrap();
    let error = backend
        .admit_api_request(principal, ApiRequestClass::Audit, 0)
        .await
        .unwrap_err();
    assert_eq!(
        error.api_request_rejection(),
        Some(ApiRequestRejection::Principal)
    );
    let authority_entered = Arc::new(Notify::new());
    let authority_release = Arc::new(Notify::new());
    let writer_entered = authority_entered.clone();
    let writer_release = authority_release.clone();
    let authority = tokio::spawn(async move {
        crate::with_transaction(
            &integration_test_migration_pool(1),
            async move |connection| {
                diesel::sql_query(
                    "SELECT id FROM hubuum_control.deletion_authority WHERE id=1 FOR UPDATE",
                )
                .execute(connection)
                .await?;
                writer_entered.notify_one();
                writer_release.notified().await;
                Ok::<_, PostgresStorageError>(())
            },
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(5), authority_entered.notified())
        .await
        .unwrap();
    let settle_backend = backend.clone();
    let mut settlement =
        tokio::spawn(async move { settle_backend.settle_api_request(permit).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut settlement)
            .await
            .is_err()
    );
    resume.notify_one();
    work.await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(5), settlement)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    // Settlement completed while global authority was still exclusively held:
    // cleanup waited only for its exact productive owner, never global gates.
    authority_release.notify_one();
    authority.await.unwrap().unwrap();
    backend.settle_api_request(second).await.unwrap();
    backend
        .delete_user(StorageUserDelete::new(user, EventContext::system()))
        .await
        .unwrap()
        .into_value();
}
