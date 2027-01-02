//! PostgreSQL owns the run transition and its audit row in one transaction.
use super::*;
use chrono::{DateTime, NaiveDateTime};
use diesel::sql_types::Timestamp;
use hubuum_events_core::ActorKind;
use serde_json::json;

#[derive(QueryableByName)]
struct RunEvent {
    #[diesel(sql_type = Jsonb)]
    fact: Value,
    #[diesel(sql_type = Timestamp)]
    occurred_at: NaiveDateTime,
    #[diesel(sql_type = Text)]
    actor_kind: String,
}

impl RunEvent {
    fn assert_transition(&self, name: &str, revision: &str, at: DateTime<Utc>) {
        assert_eq!(self.fact["name"], name);
        assert_eq!(self.fact["operation_revision"], revision);
        assert_eq!(self.fact["scope"], json!({"kind":"system"}));
        assert_eq!(self.occurred_at, at.naive_utc());
    }
}

fn uuid(task: &StorageTask) -> Uuid {
    Uuid::from_bytes(*task.identity().unwrap().as_bytes())
}

async fn events(test: &TaskFixture, task: &StorageTask) -> Result<Vec<RunEvent>, StorageError> {
    let operation = uuid(task).to_string();
    let rows = with_transaction(&test.fixture.owner_pool, async |connection| {
        owner(connection).await?;
        Ok::<_, PostgresStorageError>(
            sql_query(
                "SELECT metadata->'lifecycle' AS fact, occurred_at, actor_kind FROM public.events
             WHERE entity_type='lifecycle' AND metadata #>> '{lifecycle,operation_id}'=$1
               AND metadata #>> '{lifecycle,name}' LIKE 'lifecycle.run.%' ORDER BY id",
            )
            .bind::<Text, _>(operation)
            .load::<RunEvent>(connection)
            .await?,
        )
    })
    .await?;
    Ok(rows)
}

pub(super) async fn assert_requested(
    test: &TaskFixture,
    task: &StorageTask,
    origin: &HistoryExpiryOrigin,
) -> Result<(), StorageError> {
    let rows = events(test, task).await?;
    assert_eq!(rows.len(), 1, "coalesced submissions share one request");
    rows[0].assert_transition("lifecycle.run.requested", "1", task.created_at());
    let fact = &rows[0].fact;
    let (trigger, actor, initiator) = match origin {
        HistoryExpiryOrigin::Manual { principal } => ("manual", Some(*principal), Some(*principal)),
        HistoryExpiryOrigin::Scheduled { initiator, .. } => ("scheduled", None, *initiator),
    };
    assert_eq!(fact["run_id"], json!(uuid(task)));
    assert!(fact["batch_id"].is_null());
    assert_eq!(
        fact["attribution"],
        json!({"trigger":trigger, "actor_principal_uuid":actor, "initiator_principal_uuid":initiator})
    );
    Ok(())
}

pub(super) async fn assert_recovered(
    test: &TaskFixture,
    task: &StorageTask,
    batch: Uuid,
    count: i32,
) -> Result<(), StorageError> {
    assert!(
        events(test, &test.task).await?.is_empty(),
        "legacy seed has no scope binding"
    );
    let rows = events(test, task).await?;
    assert_eq!(rows.len(), 3);
    rows[0].assert_transition("lifecycle.run.requested", "1", task.created_at());
    rows[1].assert_transition("lifecycle.run.started", "2", task.started_at().unwrap());
    rows[2].assert_transition("lifecycle.run.completed", "3", task.finished_at().unwrap());
    assert_ne!(uuid(task), uuid(&test.task));
    for row in &rows {
        assert_eq!(row.fact["attribution"]["trigger"], "recovery");
        assert_eq!(row.fact["run_id"], json!(uuid(&test.task)));
        assert_eq!(row.fact["batch_id"], json!(batch));
    }
    assert!(rows[0].fact["counts"]["versions"].is_null());
    assert!(rows[1].fact["counts"]["versions"].is_null());
    assert_eq!(rows[2].fact["counts"]["versions"], count);
    Ok(())
}

#[rstest::rstest]
#[case::queued(ActorKind::User)]
#[case::acknowledged(ActorKind::System)]
#[case::during_finalization(ActorKind::Worker)]
#[tokio::test]
async fn native_run_cancellation_attributes_the_settling_actor(#[case] settling_actor: ActorKind) {
    let _guard = CONTROL_LOCK.lock().await;
    let mut test = TaskFixture::new(StorageIdentityHistoryKind::Object).await;
    let result = async {
        let (manual, periodic) = submissions(&test).await?;
        let HistoryExpiryOrigin::Manual { principal } = manual.payload().origin() else {
            panic!("expected manual principal")
        };
        let HistoryExpiryOrigin::Scheduled { initiator, .. } = periodic.payload().origin() else {
            panic!("expected scheduled initiator")
        };
        let origin = *initiator;
        let storage = &test.fixture.storage;
        let admission = storage
            .run_in_scope(
                test.scope.clone(),
                storage.submit_history_expiry_task(periodic),
            )
            .await?;
        test.cleanup_task = Some(admission.task().id());
        let claim = if settling_actor == ActorKind::User {
            None
        } else {
            let claim = phase(
                &test.fixture,
                &test.scope,
                storage.claim_next_task(TaskFixture::claim_request()),
            )
            .await?
            .unwrap();
            assert_eq!(claim.task().id(), admission.task().id());
            Some(claim)
        };
        let actor = PrincipalId::new(test.user.id()).unwrap();
        let cancelled = phase(
            &test.fixture,
            &test.scope,
            storage.request_task_cancellation(StorageTaskCancellationRequest::new(
                admission.task(),
                EventContext::user(actor, None, None),
            )),
        )
        .await?;
        let settled = match claim {
            None => {
                assert_eq!(
                    cancelled.change(),
                    StorageTaskCancellationChange::CancelledQueued
                );
                cancelled.into_task()
            }
            Some(claim) => {
                assert_eq!(cancelled.change(), StorageTaskCancellationChange::Requested);
                let lease = claim.into_parts().1;
                if settling_actor == ActorKind::System {
                    phase(
                        &test.fixture,
                        &test.scope,
                        storage.acknowledge_task_stop(lease),
                    )
                    .await?
                } else {
                    phase(
                        &test.fixture,
                        &test.scope,
                        storage.fail_task(StorageTaskFailure::new(
                            lease,
                            "Late failure",
                            StorageTaskEventInput::new("failed", "Late failure"),
                        )),
                    )
                    .await?
                }
            }
        };
        assert_eq!(settled.status(), StorageTaskStatus::Cancelled);
        let rows = events(&test, &settled).await?;
        if settling_actor == ActorKind::User {
            assert_eq!(rows.len(), 2);
        } else {
            assert_eq!(rows.len(), 3);
            rows[1].assert_transition("lifecycle.run.started", "2", settled.started_at().unwrap());
        }
        rows[0].assert_transition(
            "lifecycle.run.requested",
            "1",
            admission.task().created_at(),
        );
        let last = rows.last().unwrap();
        last.assert_transition(
            "lifecycle.run.cancelled",
            "3",
            settled.finished_at().unwrap(),
        );
        assert_eq!(last.actor_kind, settling_actor.as_str());
        let fact = &last.fact;
        assert_eq!(
            fact["attribution"]["actor_principal_uuid"],
            json!((settling_actor == ActorKind::User).then_some(principal))
        );
        assert_eq!(
            fact["attribution"]["initiator_principal_uuid"],
            json!(origin)
        );
        assert_eq!(fact["state"]["reasons"], json!(["cancel_requested"]));
        assert!(fact["batch_id"].is_null());
        Ok::<_, StorageError>(())
    }
    .await;
    test.cleanup().await;
    result.unwrap();
}

async fn fault_ddl(test: &TaskFixture, statement: &'static str) -> Result<(), StorageError> {
    with_transaction(&test.fixture.owner_pool, async |connection| {
        owner(connection).await?;
        test.restore_target.validate_connection(connection).await?;
        connection.batch_execute(statement).await?;
        Ok::<_, PostgresStorageError>(())
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn native_failed_run_audit_rolls_back_settlement_and_preserves_the_lease() {
    const INSTALL_FAULT: &str = "
        CREATE FUNCTION public.run_audit_fault() RETURNS trigger LANGUAGE plpgsql AS $fault$
        BEGIN RAISE EXCEPTION 'required expiry run audit fault'; END $fault$;
        CREATE TRIGGER run_audit_fault BEFORE INSERT ON public.events FOR EACH ROW
        WHEN (NEW.metadata #>> '{lifecycle,name}'='lifecycle.run.failed')
        EXECUTE FUNCTION public.run_audit_fault()";
    const REMOVE_FAULT: &str = "
        DROP TRIGGER run_audit_fault ON public.events;
        DROP FUNCTION public.run_audit_fault()";
    let _guard = CONTROL_LOCK.lock().await;
    let mut test = TaskFixture::new(StorageIdentityHistoryKind::Object).await;
    let result = async {
        let (manual, _) = submissions(&test).await?;
        let storage = &test.fixture.storage;
        let admission = storage
            .run_in_scope(
                test.scope.clone(),
                storage.submit_history_expiry_task(manual),
            )
            .await?;
        test.cleanup_task = Some(admission.task().id());
        let claim = phase(
            &test.fixture,
            &test.scope,
            storage.claim_next_task(TaskFixture::claim_request()),
        )
        .await?
        .unwrap();
        assert_eq!(claim.task().id(), admission.task().id());
        let (started, lease) = claim.into_parts();
        let fail = || {
            phase(
                &test.fixture,
                &test.scope,
                storage.fail_task(StorageTaskFailure::new(
                    lease.clone(),
                    "Expiry aborted",
                    StorageTaskEventInput::new("failed", "Expiry aborted"),
                )),
            )
        };
        fault_ddl(&test, INSTALL_FAULT).await?;
        let rejected = fail().await;
        fault_ddl(&test, REMOVE_FAULT).await?;
        assert!(rejected.is_err());
        let failed = fail().await?;
        assert_eq!(failed.status(), StorageTaskStatus::Failed);
        let rows = events(&test, &failed).await?;
        assert_eq!(rows.len(), 3);
        rows[0].assert_transition(
            "lifecycle.run.requested",
            "1",
            admission.task().created_at(),
        );
        rows[1].assert_transition("lifecycle.run.started", "2", started.started_at().unwrap());
        rows[2].assert_transition("lifecycle.run.failed", "3", failed.finished_at().unwrap());
        assert!(rows.iter().all(|row| row.fact["batch_id"].is_null()));
        Ok::<_, StorageError>(())
    }
    .await;
    test.cleanup().await;
    result.unwrap();
}
