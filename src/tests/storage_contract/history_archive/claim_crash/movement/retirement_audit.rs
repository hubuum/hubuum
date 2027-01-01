mod preview;
use super::*;
use crate::services::deletion_recovery::tests::lifecycle_http_context;
use actix_web::{App, http::StatusCode, test, web};
use chrono::DateTime;
use diesel_async::SimpleAsyncConnection;
use hubuum_domain::{CollectionId, PrincipalId, TaskIdentity};
use hubuum_storage_core::{
    HistoryExpiryOrigin, LifecycleAuditFilter, LifecycleAuditMemberFilter,
    LifecycleAuditMembership, StorageAuthenticationResourceScope, StorageAuthenticationTokenScope,
    StorageAuthorizationGrantKey, StorageAuthorizationGrantMutation,
    StorageAuthorizationPermission, StorageHistoryCollectionScope,
};
use hubuum_storage_postgres::with_transaction;
use serde_json::Value;

fn check_assignment(
    fact: &Value,
    assignment: &HistoryWarmArchiveTask,
    membership: &LifecycleAuditMembership,
) {
    let trigger = match assignment.origin() {
        HistoryExpiryOrigin::Manual { .. } => "manual",
        HistoryExpiryOrigin::Scheduled { .. } => "scheduled",
    };
    assert_eq!(
        fact["scope"]["collection_uuid"],
        json!(membership.collection())
    );
    assert_eq!(fact["operation_id"], json!(membership.operation()));
    assert_eq!(fact["run_id"], json!(membership.operation()));
    assert_eq!(fact["batch_id"], json!(membership.membership()));
    assert_eq!(fact["attempt_id"], json!(assignment.location().attempt()));
    assert_eq!(fact["attribution"]["trigger"], trigger);
    assert_eq!(
        fact["attribution"]["initiator_principal_uuid"],
        json!(assignment.principal())
    );
    assert_eq!(
        fact["authority"]["policy_revision"],
        json!(assignment.sample().policy().revision())
    );
    assert_eq!(fact["copies"]["source_tier"], "hot");
    assert_eq!(fact["copies"]["destination_tier"], "warm");
    assert_eq!(
        fact["copies"]["destination_id"],
        json!(assignment.location().destination())
    );
    assert_eq!(
        fact["copies"]["artifact_id"],
        json!(assignment.location().artifact())
    );
    assert_eq!(fact["evidence"]["membership"]["count"], 1);
    assert_eq!(
        fact["evidence"]["membership"]["membership_id"],
        json!(membership.membership())
    );
}

/// Check the audit as soon as the catalog is readable, while the old hot reader
/// still blocks retirement. A published destination cannot imply source removal.
pub(super) async fn check_published_phases(
    source: &ArchiveSource,
    assignment: &HistoryWarmArchiveTask,
    run: TaskIdentity,
    publication: Uuid,
) {
    check_transfer(
        &source.storage,
        source.capture.hot().unwrap(),
        assignment,
        run,
        publication,
        TransferStage::Publication,
    )
    .await;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in super::super) enum TransferStage {
    Claim,
    Verification,
    Publication,
}

/// Return the original event identities in revision order for comparison after recovery.
pub(in super::super) async fn check_transfer(
    storage: &StorageHandle,
    row: &HistoryArchiveRow,
    assignment: &HistoryWarmArchiveTask,
    run: TaskIdentity,
    publication: Uuid,
    stage: TransferStage,
) -> Vec<Uuid> {
    let operation = Uuid::from_bytes(*run.as_bytes());
    let filter = LifecycleAuditFilter::new(None, Some(operation)).unwrap();
    let query = async |member| {
        storage
            .list_audit_events(StorageAuditEventListQuery::new(
                vec![row.collection().id()],
                false,
                StorageAuditEventFilters::new()
                    .lifecycle(filter.clone())
                    .member(member),
                QueryOptions::empty(),
            ))
            .await
            .unwrap()
            .into_parts()
            .0
    };
    let unrelated =
        StorageRecordIdentity::new(row.identity().resource(), VersionIdentity::generate());
    assert!(
        query(Some(LifecycleAuditMemberFilter::Exact(unrelated)))
            .await
            .is_empty()
    );
    // Inspect the whole operation to catch a false success even if its membership
    // is missing. The exact filter must find these same movement events.
    let stored = query(None).await;
    let mut phases = stored
        .iter()
        .map(|entry| entry.as_parts().0)
        .filter(|event| {
            event.metadata()["lifecycle"]["name"]
                .as_str()
                .unwrap()
                .starts_with("lifecycle.archive.")
        })
        .collect::<Vec<_>>();
    phases.sort_by_key(|event| {
        event.metadata()["lifecycle"]["operation_revision"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
    });
    let mut expected = vec![(
        "lifecycle.archive.transfer_started",
        "started",
        "1",
        None,
        None,
    )];
    if stage != TransferStage::Claim {
        expected.push((
            "lifecycle.archive.verified",
            "updated",
            "2",
            Some(publication),
            None,
        ));
    }
    if stage == TransferStage::Publication {
        expected.push((
            "lifecycle.archive.published",
            "updated",
            "3",
            Some(publication),
            Some(publication),
        ));
    }
    assert_eq!(phases.len(), expected.len());
    let exact = query(Some(LifecycleAuditMemberFilter::Exact(row.identity()))).await;
    assert_eq!(exact.len(), phases.len());
    let membership =
        LifecycleAuditMembership::collection_archive_movement(run, publication, row.identity())
            .unwrap();
    let mut identities = Vec::with_capacity(phases.len());
    for (event, (name, action, revision, verification, receipt)) in phases.into_iter().zip(expected)
    {
        let id = event.event_id();
        assert!(
            exact
                .iter()
                .any(|entry| entry.as_parts().0.event_id() == id)
        );
        identities.push(id);
        let fact = &event.metadata()["lifecycle"];
        assert_eq!(fact["name"], name);
        assert_eq!(event.action().as_str(), action);
        assert_eq!(fact["operation_revision"], revision);
        check_assignment(fact, assignment, &membership);
        assert_eq!(fact["evidence"]["verification_id"], json!(verification));
        assert_eq!(fact["evidence"]["receipt_id"], json!(receipt));
        assert_eq!(
            storage
                .read_archive_movement_membership(id, StorageHistoryCollectionScope::All)
                .await
                .unwrap()
                .as_ref(),
            Some(&membership)
        );
    }
    identities
}

pub(super) async fn check_committed_fact(
    source: &ArchiveSource,
    assignment: &HistoryWarmArchiveTask,
    run: TaskIdentity,
    receipt: &Value,
    admin: Option<&PostgresPool>,
    fixture: &Fixture,
    principal: PrincipalId,
) {
    let row = source.capture.hot().unwrap();
    let operation = Uuid::from_bytes(*run.as_bytes());
    let filter =
        LifecycleAuditFilter::new(Some("lifecycle.archive.source_retired"), Some(operation))
            .unwrap();
    let query = |visible| {
        StorageAuditEventListQuery::new(
            visible,
            false,
            StorageAuditEventFilters::new().lifecycle(filter.clone()),
            QueryOptions::empty(),
        )
    };
    let authorized = source
        .storage
        .list_audit_events(query(vec![row.collection().id()]))
        .await
        .unwrap()
        .into_parts()
        .0;
    let [stored] = authorized.as_slice() else {
        panic!(
            "expected one committed source retirement, got {}",
            authorized.len()
        );
    };
    let event = stored.as_parts().0;
    let fact = &event.metadata()["lifecycle"];
    let publication = serde_json::from_value(receipt["publication"].clone()).unwrap();
    let occurred: DateTime<Utc> = serde_json::from_value(receipt["retired_at"].clone()).unwrap();
    let expected =
        LifecycleAuditMembership::collection_archive_movement(run, publication, row.identity())
            .unwrap();
    assert_eq!(event.occurred_at(), occurred);
    assert_eq!(fact["operation_revision"], "4");
    check_assignment(fact, assignment, &expected);
    assert_eq!(fact["evidence"]["receipt_id"], receipt["publication"]);
    assert!(
        source
            .storage
            .list_audit_events(query(vec![]))
            .await
            .unwrap()
            .into_parts()
            .0
            .is_empty()
    );
    Box::pin(preview::check(source, run)).await;
    if let Some(admin) = admin {
        let deleted = with_transaction(admin, async |c| {
            // Advance ordinary event retention in the isolated owner fixture.
            c.batch_execute("SET LOCAL events.allow_purge='on'").await?;
            sql_query("DELETE FROM public.events WHERE event_id=$1")
                .bind::<sql_types::Uuid, _>(event.event_id())
                .execute(c)
                .await
                .map_err(PostgresStorageError::from)
        })
        .await
        .unwrap();
        assert_eq!(deleted, 1);
    }
    // The protected member remains readable through the original collection.
    // An unrelated collection cannot discover the event after ordinary retention.
    let read = async |scope| {
        source
            .storage
            .read_archive_movement_membership(event.event_id(), scope)
            .await
            .unwrap()
    };
    assert_eq!(
        read(StorageHistoryCollectionScope::Visible(vec![
            row.collection().id()
        ]))
        .await
        .as_ref(),
        Some(&expected)
    );
    assert!(
        read(StorageHistoryCollectionScope::Visible(vec![
            CollectionId::new(i32::MAX).unwrap()
        ]))
        .await
        .is_none()
    );
    assert_eq!(
        read(StorageHistoryCollectionScope::All).await.as_ref(),
        Some(&expected)
    );
    Box::pin(check_scoped_http(
        source,
        fixture,
        event.event_id(),
        &expected,
        principal,
    ))
    .await;
}

async fn check_scoped_http(
    source: &ArchiveSource,
    fixture: &Fixture,
    event: Uuid,
    expected: &LifecycleAuditMembership,
    principal: PrincipalId,
) {
    let storage = &source.storage;
    let authentic = source.capture.hot().unwrap().collection().id();
    let grant = || {
        StorageAuthorizationGrantMutation::new(
            StorageAuthorizationGrantKey::new(
                authentic,
                source.fixture.owned_group.as_ref().unwrap().id(),
            ),
            [StorageAuthorizationPermission::ReadAudit],
            false,
            EventContext::system(),
        )
    };
    storage
        .apply_local_collection_grant(grant())
        .await
        .unwrap()
        .into_value();
    let other = CollectionId::new(1).unwrap();
    assert_ne!(authentic, other);
    for (collection, status) in [(other, StatusCode::NOT_FOUND), (authentic, StatusCode::OK)] {
        let scope = StorageAuthenticationTokenScope::new(
            Some(vec![StorageAuthorizationPermission::ReadAudit]),
            Some(StorageAuthenticationResourceScope::new(
                vec![collection],
                vec![],
                vec![],
            )),
        );
        let (context, token, token_id) = lifecycle_http_context(
            storage,
            &fixture.directory,
            &fixture.key,
            principal,
            Some(scope),
        )
        .await;
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(context))
                .configure(crate::api::config),
        )
        .await;
        let request = || {
            test::TestRequest::get()
                .uri(&format!("/api/v1/events/{event}/members"))
                .insert_header(("Authorization", format!("Bearer {token}")))
                .to_request()
        };
        let response = test::call_service(&app, request()).await;
        assert_eq!(response.status(), status);
        let hidden = if status == StatusCode::OK {
            assert_eq!(response.headers().get("Cache-Control").unwrap(), "no-store");
            let page: Value = test::read_body_json(response).await;
            let [target] = expected.targets() else {
                panic!("movement should have exactly one member");
            };
            assert_eq!(
                page,
                json!({
                    "kind":"lifecycle_membership", "coverage":"complete",
                    "operation_id":expected.operation(), "membership_id":expected.membership(),
                    "collection_uuid":expected.collection(), "next_cursor":null,
                    "expires_at":null, "retention":"control_lineage",
                    "members":[{"resource_uuid":target.resource(), "version_uuid":target.version()}]
                })
            );
            // A token that just read retained evidence must lose access immediately.
            storage
                .revoke_local_collection_grant(grant())
                .await
                .unwrap()
                .into_value();
            test::call_service(&app, request()).await
        } else {
            response
        };
        assert_eq!(hidden.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            test::read_body_json::<Value, _>(hidden).await,
            json!({"error":"Not Found","message":"Event membership was not found"})
        );
        crate::services::identity::revoke_token(
            storage,
            token_id,
            principal,
            &EventContext::system(),
        )
        .await
        .unwrap();
    }
}

/// Simulate losing the membership write while the canonical event insert succeeds.
/// Commit must still roll back the hot removal and the ordinary event.
pub(super) async fn set_retirement_index(admin: &PostgresPool, enabled: bool) {
    let sql = if enabled {
        "ALTER TABLE public.events ENABLE TRIGGER index_archive_movement_event"
    } else {
        "ALTER TABLE public.events DISABLE TRIGGER index_archive_movement_event"
    };
    with_connection(admin, async |c| {
        c.batch_execute(sql)
            .await
            .map_err(PostgresStorageError::from)
    })
    .await
    .unwrap();
}

pub(super) async fn check_hot_row_survived(admin: &PostgresPool, target: StorageRecordIdentity) {
    #[derive(QueryableByName)]
    struct AfterRollback {
        #[diesel(sql_type=sql_types::Bool)]
        hot_only: bool,
    }
    let row = with_connection(admin, async |c| {
        sql_query("SELECT EXISTS (SELECT FROM public.collections_history WHERE logical_identity #>> '{subject,version}'=($1::uuid)::text)
            AND NOT EXISTS (SELECT FROM hubuum_control.history_archive_source_retirements WHERE version_uuid=$1)
            AND NOT EXISTS (SELECT FROM hubuum_control.archive_movement_audit WHERE version_uuid=$1 AND name='lifecycle.archive.source_retired') AS hot_only")
            .bind::<sql_types::Uuid,_>(Uuid::from_bytes(*target.version().as_bytes()))
            .get_result::<AfterRollback>(c).await.map_err(PostgresStorageError::from)
    }).await.unwrap();
    assert!(row.hot_only);
}
