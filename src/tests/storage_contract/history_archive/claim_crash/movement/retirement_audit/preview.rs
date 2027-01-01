use super::*;
use crate::models::EventNotificationRequest;
use crate::services::event_administration::preview_event_notification;
use crate::tests::storage_contract::history_archive::preview_sink::ArchivePreviewSink;
use hubuum_domain::validate_json_value;
use hubuum_storage_core::{EventDeliveryAdministrationStorage, StorageEventNotificationSelection};

pub(super) async fn check(source: &ArchiveSource, run: TaskIdentity) {
    let storage = &source.storage;
    let collection = source.capture.hot().unwrap().collection().id();
    let preview_sink = ArchivePreviewSink::new(storage, collection).await;
    let filter = LifecycleAuditFilter::new(None, Some(Uuid::from_bytes(*run.as_bytes()))).unwrap();
    let (phases, _) = storage
        .list_audit_events(StorageAuditEventListQuery::new(
            vec![collection],
            false,
            StorageAuditEventFilters::new().lifecycle(filter),
            QueryOptions::empty(),
        ))
        .await
        .unwrap()
        .into_parts();
    // Resuming the worker must neither duplicate a transition nor claim cleanup
    // of the retained authorization and source captures when the task succeeds.
    let mut committed = phases
        .iter()
        .filter_map(|row| {
            let fact = &row.as_parts().0.metadata()["lifecycle"];
            let name = fact["name"].as_str()?.strip_prefix("lifecycle.archive.")?;
            Some((fact["operation_revision"].as_str().unwrap(), name))
        })
        .collect::<Vec<_>>();
    committed.sort_unstable();
    assert_eq!(
        committed,
        [
            ("1", "transfer_started"),
            ("2", "verified"),
            ("3", "published"),
            ("4", "source_retired")
        ]
    );
    let schema = serde_json::from_str(include_str!(
        "../../../../../../../docs/contracts/lifecycle-audit/sink-event.schema.json"
    ))
    .unwrap();
    let mut allowed = Vec::new();
    for row in &phases {
        let event = row.as_parts().0;
        let request = EventNotificationRequest {
            subscription_id: preview_sink.subscription,
            event_id: event.event_id(),
        };
        let preview = preview_event_notification(storage, preview_sink.sink, &request).await;
        let authority = &event.metadata()["lifecycle"];
        if !matches!(
            authority["name"].as_str(),
            Some("lifecycle.archive.published" | "lifecycle.archive.source_retired")
        ) {
            assert!(preview.is_err(), "pre-publication audit is ineligible");
            continue;
        }
        let document = preview.unwrap().payload;
        validate_json_value(&schema, &document).unwrap();
        allowed.push((authority["name"].as_str().unwrap(), request.clone()));
        assert_eq!(
            document["metadata"],
            json!({"lifecycle":{
                "contract_version":1,"name":authority["name"],"projection":"sink",
                "scope":authority["scope"],"operation_id":authority["operation_id"],
                "operation_revision":authority["operation_revision"],"state":authority["state"],
                "counts":authority["counts"],"availability":null
            }})
        );
        assert_eq!(document["event_id"], json!(event.event_id()));
        assert_eq!(document["summary"], "Lifecycle state changed");
        assert_eq!(
            document["provenance"],
            json!({"actor":{"kind":"worker","principal":null},"initiator":null,"task_id":null})
        );
        for field in [
            "entity_id",
            "entity_name",
            "actor_user_id",
            "request_id",
            "correlation_id",
            "before",
            "after",
        ] {
            assert_eq!(document.get(field), Some(&serde_json::Value::Null));
        }
        assert!(document.to_string().len() <= 8192);
        let selection = StorageEventNotificationSelection::new(
            preview_sink.sink,
            preview_sink.subscription,
            event.event_id(),
        );
        assert!(
            storage
                .enqueue_event_notification_test(selection, EventContext::system())
                .await
                .is_err()
        );
    }
    allowed.sort_by_key(|(name, _)| *name);
    assert_eq!(
        allowed.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
        [
            "lifecycle.archive.published",
            "lifecycle.archive.source_retired"
        ]
    );
    preview_sink.revoke(storage).await;
    for (_, request) in allowed {
        assert!(
            preview_event_notification(storage, preview_sink.sink, &request)
                .await
                .is_err()
        );
    }
    preview_sink.cleanup(storage).await;
}
