//! Check the administrator's actual event projection after coalescing or settlement.
use super::*;
use actix_web::{App, http::StatusCode, test, web};
use hubuum_storage_core::{HistoryExpiryOrigin, HistoryExpiryTaskPayload, StorageTask};
use serde_json::Value;

pub(super) async fn assert_run_audit(fixture: &Fixture, task: &StorageTask, completed: bool) {
    // Token creation and the event query both need an online publication owner.
    crate::tasks::history::run(&storage_handle(&fixture.context), async {
        check_response(fixture, task, completed).await;
        Ok(())
    })
    .await
    .unwrap();
}

async fn check_response(fixture: &Fixture, task: &StorageTask, completed: bool) {
    let operation = Uuid::from_bytes(*task.identity().unwrap().as_bytes());
    let payload = HistoryExpiryTaskPayload::decode(task.request_payload().unwrap()).unwrap();
    let actor = match payload.origin() {
        HistoryExpiryOrigin::Manual { .. } => "user",
        HistoryExpiryOrigin::Scheduled { .. } => "system",
    };
    let token = fixture.bearer(false).await;
    let app = test::init_service(
        App::new()
            .app_data(web::Data::new(fixture.context.clone()))
            .configure(crate::api::config),
    )
    .await;
    let response = test::call_service(
        &app,
        test::TestRequest::get()
            .uri(&format!("/api/v1/events?operation_id={operation}"))
            .insert_header(("Authorization", format!("Bearer {token}")))
            .to_request(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut rows: Vec<Value> = test::read_body_json(response).await;
    rows.sort_by_key(|row| row["id"].as_i64().unwrap());
    let schema: Value = serde_json::from_str(include_str!(
        "../../../../../docs/contracts/lifecycle-audit/audit-event.schema.json"
    ))
    .unwrap();
    let mut expected = vec![("lifecycle.run.requested", "queued", actor)];
    if completed {
        expected.extend([
            ("lifecycle.run.started", "started", "worker"),
            ("lifecycle.run.completed", "succeeded", "worker"),
        ]);
    }
    assert_eq!(rows.len(), expected.len());
    for (mut row, (name, action, actor)) in rows.into_iter().zip(expected) {
        assert_eq!(row["metadata"]["lifecycle"]["name"], name);
        assert_eq!(row["actor_kind"], actor);
        assert_eq!(row["action"], action);
        assert!(row["collection_id"].is_null());
        // The general event API adds two resource revision fields that are
        // absent from the lifecycle interchange format. Neither applies here.
        for key in ["before_revision", "after_revision"] {
            assert_eq!(row.as_object_mut().unwrap().remove(key), Some(Value::Null));
        }
        hubuum_domain::validate_json_value(&schema, &row).unwrap();
    }
}
