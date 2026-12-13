use super::*;

fn restore(snapshot: StorageBackupSnapshot) -> Result<MemoryState, StorageError> {
    super::restore(snapshot, Default::default(), Default::default())
}

pub(super) fn run(future: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(future);
}

fn restored(snapshot: StorageBackupSnapshot) -> MemoryStorage {
    MemoryStorage {
        schema_limits: snapshot.schema_limits(),
        state: Arc::new(MemoryStateLock::new(restore(snapshot).unwrap())),
    }
}

fn edit_history(
    snapshot: StorageBackupSnapshot,
    section: StorageBackupHistorySection,
    edit: impl FnOnce(&mut Vec<StorageBackupRow>),
) -> StorageBackupSnapshot {
    let (state, history) = snapshot.into_parts();
    let mut history = history.unwrap();
    edit(history.get_mut(&section).unwrap());
    StorageBackupSnapshot::try_new(state, Some(history)).unwrap()
}

#[rstest::rstest]
#[case::retained(false)]
#[case::missing_endpoint(true)]
#[test]
fn restored_relationship_history_preserves_endpoint_availability(#[case] prune_endpoint: bool) {
    run(async {
        let storage = MemoryStorage::new();
        let mut classes = Vec::new();
        for name in ["first", "second"] {
            classes.push(
                storage
                    .create_class(
                        StorageClassCreate::builder(name, CollectionId::new(1).unwrap(), "")
                            .build(),
                        &EventContext::system(),
                    )
                    .await
                    .unwrap()
                    .into_value(),
            );
        }
        let prepared = storage
            .prepare_class_relation(
                StorageClassRelationCreate::builder(classes[0].id(), classes[1].id()).build(),
            )
            .await
            .unwrap();
        let relation = storage
            .create_class_relation(&prepared, &EventContext::system())
            .await
            .unwrap()
            .into_value();
        let at = Utc::now();
        let endpoint = storage
            .resolve_class(StorageClassSelector::Id(classes[1].id()))
            .await
            .unwrap();
        storage
            .update_class(
                &endpoint,
                StorageClassUpdate::builder()
                    .name(Some("renamed".into()))
                    .build(),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
        storage
            .delete_class_relation(&relation, &EventContext::system())
            .await
            .unwrap()
            .into_value();
        let snapshot = storage
            .capture_backup_replay(
                true,
                StorageBackupBudget::new(16 * 1024 * 1024, 10000).unwrap(),
            )
            .await
            .unwrap()
            .materialize()
            .expect("replay rows");
        let snapshot = edit_history(
            snapshot,
            StorageBackupHistorySection::ClassHistory,
            |rows| {
                if prune_endpoint {
                    rows.retain(|row| {
                        row.get("id").and_then(Value::as_i64)
                            != Some(i64::from(classes[1].id().id()))
                            || row.get("valid_to").is_some_and(Value::is_null)
                    });
                }
            },
        );
        let restored = restored(snapshot);
        let query = StorageRelationHistoryQuery::try_new(
            StorageRelationHistoryResource::Class(classes[0].id()),
            StorageRelationHistorySelection::At(at),
            QueryOptions::new(vec![], vec![], Some(2), None, false).unwrap(),
        )
        .unwrap();
        let (rows, total) = restored
            .list_relation_history(query)
            .await
            .unwrap()
            .into_parts();
        assert!(total.is_none());
        assert_eq!(rows.len(), 1);
        assert!(rows[0].from().is_some());
        assert_eq!(rows[0].to().is_none(), prune_endpoint);
        assert_eq!(
            rows[0].record().relation(),
            &StorageHistoricalRelation::Class(relation.relation().clone())
        );
    });
}

#[test]
fn schema_history_allocation_survives_reordered_backup_rows() {
    run(async {
        let storage = MemoryStorage::new();
        for name in ["first schema", "second schema"] {
            storage
                .create_class(
                    StorageClassCreate::builder(name, CollectionId::new(1).unwrap(), "history")
                        .build(),
                    &EventContext::system(),
                )
                .await
                .unwrap()
                .into_value();
        }
        let snapshot = edit_history(
            storage
                .capture_backup_replay(
                    true,
                    StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
                )
                .await
                .unwrap()
                .materialize()
                .expect("replay rows"),
            StorageBackupHistorySection::ClassSchemaHistory,
            |rows| rows.reverse(),
        );
        let storage = restored(snapshot);
        storage
            .create_class(
                StorageClassCreate::builder(
                    "third schema",
                    CollectionId::new(1).unwrap(),
                    "history",
                )
                .build(),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
        let (_, history) = storage
            .capture_backup_replay(
                true,
                StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
            )
            .await
            .unwrap()
            .materialize()
            .expect("replay rows")
            .into_parts();
        assert_eq!(
            history.unwrap()[&StorageBackupHistorySection::ClassSchemaHistory].len(),
            3
        );
    });
}

fn set_field(row: &mut StorageBackupRow, field: &str, value: Value) {
    let mut fields = row.fields().clone();
    fields.insert(field.to_string(), value);
    *row = StorageBackupRow::try_from_value(Value::Object(fields)).unwrap();
}

pub(super) async fn queued_task(storage: &MemoryStorage) -> TaskId {
    let outcome = storage
        .create_task(
            StorageTaskCreateRequest::builder(
                StorageTaskKind::Export,
                PrincipalId::new(1).unwrap(),
                json!({}),
                0,
            )
            .try_build()
            .unwrap(),
        )
        .await
        .unwrap();
    let StorageTaskSubmissionOutcome::CreatedReady(task) = outcome else {
        panic!("fresh unkeyed task")
    };
    task.id()
}

async fn completed_task(storage: &MemoryStorage) -> TaskId {
    let id = queued_task(storage).await;
    let mut state = storage.state.write().await.unwrap();
    let task = state.tasks.get_mut(&id.id()).unwrap();
    task.status = StorageTaskStatus::Succeeded;
    task.finished_at = Some(Utc::now());
    task.updated_at = task.finished_at.unwrap();
    state
        .append_task_event_record(
            id,
            StorageTaskEventInput::new("succeeded", "Export finished")
                .with_data(Some(json!({"rows": 3}))),
        )
        .unwrap();
    id
}

async fn task_events(storage: &MemoryStorage, task_id: TaskId) -> Vec<StorageTaskEvent> {
    storage
        .list_task_events(StorageTaskChildListQuery::new(
            task_id,
            QueryOptions::empty(),
        ))
        .await
        .unwrap()
        .into_parts()
        .0
}

#[test]
fn external_memberships_use_directory_revocation_provenance() {
    run(async {
        let storage = MemoryStorage::new();
        let key = "cn=operators,ou=groups,dc=example,dc=com";
        let _ = storage
            .sync_external_user(
                ResourceRevision::INITIAL,
                StorageExternalUserSync::builder("directory", LDAP_PROVIDER_KIND, "alice", "alice")
                    .groups(vec![StorageExternalGroup::new(key, "operators", None)])
                    .build(),
            )
            .await
            .unwrap();
        let (sections, _) = storage
            .capture_backup_replay(
                false,
                StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
            )
            .await
            .unwrap()
            .materialize()
            .expect("replay rows")
            .into_parts();
        let group = sections[&StorageBackupStateSection::Groups]
            .iter()
            .find(|row| row.get("external_key") == Some(&json!(key)))
            .unwrap();
        let source = sections[&StorageBackupStateSection::GroupMembershipSources]
            .iter()
            .find(|row| row.get("group_id") == group.get("id"))
            .unwrap();
        assert_eq!(
            (
                source.get("source"),
                source.get("source_scope_id"),
                source.get("source_key")
            ),
            (
                Some(&json!(EXTERNAL_MEMBERSHIP_SOURCE)),
                group.get("identity_scope_id"),
                Some(&json!(key))
            )
        );
    });
}

#[test]
fn completed_task_logs_survive_repeated_backup_restores() {
    run(async {
        let storage = MemoryStorage::new();
        // Interleave another audit event to exercise the shared event sequence.
        let _ = storage
            .update_collection(
                CollectionId::new(1).unwrap(),
                StorageCollectionUpdate::new(None, Some("Updated root".to_string())),
                &EventContext::system(),
            )
            .await
            .unwrap();
        let id = completed_task(&storage).await;
        let expected = task_events(&storage, id).await;
        assert_eq!(expected.len(), 2);
        let snapshot = storage
            .capture_backup_replay(
                true,
                StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
            )
            .await
            .unwrap()
            .materialize()
            .expect("replay rows");
        let (_, history) = snapshot.clone().into_parts();
        let audit_ids = history.unwrap()[&StorageBackupHistorySection::AuditEvents]
            .iter()
            .map(|row| Row(row).number("id").unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            audit_ids.iter().collect::<BTreeSet<_>>().len(),
            audit_ids.len()
        );
        let first = restored(snapshot);
        let second = restored(
            first
                .capture_backup_replay(
                    true,
                    StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
                )
                .await
                .unwrap()
                .materialize()
                .expect("replay rows"),
        );
        assert!(task_events(&second, id).await == expected);
    });
}

#[test]
fn backups_exclude_active_task_logs() {
    run(async {
        let storage = MemoryStorage::new();
        let id = queued_task(&storage).await;
        assert_eq!(task_events(&storage, id).await.len(), 1);
        let (_, history) = storage
            .capture_backup_replay(
                true,
                StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
            )
            .await
            .unwrap()
            .materialize()
            .expect("replay rows")
            .into_parts();
        assert!(history.unwrap()[&StorageBackupHistorySection::AuditEvents].is_empty());
    });
}

#[test]
fn postgres_task_audit_rows_restore_the_task_event_read_model() {
    run(async {
        let storage = MemoryStorage::new();
        let id = completed_task(&storage).await;
        let now = Utc::now();
        let evidence = task_events(&storage, id)
            .await
            .pop()
            .unwrap()
            .logical_identity()
            .unwrap()
            .clone();
        let event_id = match evidence.subject().unwrap() {
            hubuum_storage_core::StorageIdentitySubject::Event { identity } => identity,
            _ => unreachable!("task audit event"),
        };
        let snapshot = edit_history(
            storage
                .capture_backup_replay(
                    true,
                    StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
                )
                .await
                .unwrap()
                .materialize()
                .expect("replay rows"),
            StorageBackupHistorySection::AuditEvents,
            |rows| {
                *rows = vec![row(json!({
                    "id": 200, "event_id": event_id, "occurred_at": now,
                    "logical_identity": evidence,
                    "entity_type": "task", "entity_id": id.id(), "entity_name": null,
                    "collection_id": null, "action": "succeeded", "actor_principal_id": 1,
                    "actor_kind": "user", "initiator_principal_id": 1, "task_id": id.id(),
                    "request_id": null, "correlation_id": null, "summary": "Imported completion",
                    "before": null, "after": null, "metadata": {"data": {"rows": 7}},
                    "schema_version": 1, "dispatched_at": now,
                    "before_revision": null, "after_revision": null
                })).unwrap()];
            },
        );
        let storage = restored(snapshot);
        let expected = StorageTaskEvent::builder(
            EventSequence::new(200).unwrap(),
            id,
            "succeeded",
            "Imported completion",
            now,
            "user",
        )
        .data(Some(json!({"rows": 7})))
        .actor_principal_id(Some(PrincipalId::new(1).unwrap()))
        .provenance(Some(PrincipalId::new(1).unwrap()), Some(id))
        .logical_identity(evidence)
        .build();
        assert!(task_events(&storage, id).await == vec![expected]);
    });
}

#[rstest::rstest]
#[case::ordinary(200)]
#[case::last_valid(i64::MAX - 2)]
fn task_event_sequences_continue_after_imported_history(#[case] first: i64) {
    run(async {
        let storage = MemoryStorage::new();
        let id = completed_task(&storage).await;
        let snapshot = edit_history(
            storage
                .capture_backup_replay(
                    true,
                    StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
                )
                .await
                .unwrap()
                .materialize()
                .expect("replay rows"),
            StorageBackupHistorySection::AuditEvents,
            |rows| {
                set_field(&mut rows[0], "id", json!(first));
                set_field(&mut rows[1], "id", json!(first + 1));
                rows.reverse();
            },
        );
        let storage = restored(snapshot);
        storage
            .state
            .write()
            .await
            .unwrap()
            .append_task_event_record(
                id,
                StorageTaskEventInput::new("cleanup", "Retained output cleaned up"),
            )
            .unwrap();
        let ids = task_events(&storage, id)
            .await
            .iter()
            .map(|event| event.id().get())
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![first, first + 1, first + 2]);
    });
}

async fn updated_collection_snapshot() -> StorageBackupSnapshot {
    let storage = MemoryStorage::new();
    let _ = storage
        .update_collection(
            CollectionId::new(1).unwrap(),
            StorageCollectionUpdate::new(None, Some("Updated root".to_string())),
            &EventContext::system(),
        )
        .await
        .unwrap();
    storage
        .capture_backup_replay(
            true,
            StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
        )
        .await
        .unwrap()
        .materialize()
        .expect("replay rows")
}

async fn collection_as_of(storage: &MemoryStorage, at: DateTime<Utc>) -> StorageCollection {
    storage
        .get_collection_history_as_of(StorageHistoryAsOfQuery::new(
            ResourceId::new(1).unwrap(),
            at,
        ))
        .await
        .unwrap()
        .unwrap()
        .into_parts()
        .0
}

#[test]
fn imported_temporal_history_uses_timestamps_before_entry_ids() {
    run(async {
        let at = Utc::now() + Duration::seconds(1);
        let snapshot = edit_history(
            updated_collection_snapshot().await,
            StorageBackupHistorySection::CollectionHistory,
            |rows| {
                set_field(&mut rows[0], "history_entry_id", json!(30));
                set_field(&mut rows[0], "valid_from", json!(at - Duration::seconds(1)));
                set_field(&mut rows[0], "valid_to", json!(at));
                set_field(&mut rows[1], "history_entry_id", json!(20));
                set_field(&mut rows[1], "valid_from", json!(at));
                rows.reverse();
            },
        );
        let storage = restored(snapshot);
        assert_eq!(collection_as_of(&storage, at).await.revision().get(), 2);
    });
}

#[test]
fn imported_temporal_history_breaks_timestamp_ties_by_entry_id() {
    run(async {
        let at = Utc::now() + Duration::seconds(1);
        let snapshot = edit_history(
            updated_collection_snapshot().await,
            StorageBackupHistorySection::CollectionHistory,
            |rows| {
                set_field(&mut rows[0], "valid_from", json!(at));
                set_field(&mut rows[0], "valid_to", json!(at));
                set_field(&mut rows[1], "valid_from", json!(at));
                rows.reverse();
            },
        );
        let storage = restored(snapshot);
        assert_eq!(collection_as_of(&storage, at).await.revision().get(), 2);
    });
}

async fn deleted_task_snapshot(
    storage: &MemoryStorage,
) -> (StorageBackupSnapshot, TaskId, DateTime<Utc>) {
    let id = completed_task(storage).await;
    let deleted_at = Utc::now();
    let snapshot = edit_history(
        storage
            .capture_backup_replay(
                true,
                StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
            )
            .await
            .unwrap()
            .materialize()
            .expect("replay rows"),
        StorageBackupHistorySection::TerminalTasks,
        |rows| {
            let row = rows
                .iter_mut()
                .find(|row| row.get("id") == Some(&json!(id.id())))
                .unwrap();
            set_field(row, "deleted_at", json!(deleted_at));
            set_field(row, "deleted_by", json!(1));
            set_field(row, "updated_at", json!(deleted_at));
        },
    );
    (snapshot, id, deleted_at)
}

#[test]
fn restored_task_access_preserves_soft_deletion_metadata() {
    run(async {
        let (snapshot, id, deleted_at) = deleted_task_snapshot(&MemoryStorage::new()).await;
        let task = restored(snapshot)
            .get_task_access(id)
            .await
            .unwrap()
            .into_parts()
            .0;
        assert_eq!(
            (task.deleted_at(), task.deleted_by()),
            (Some(deleted_at), Some(PrincipalId::new(1).unwrap()))
        );
    });
}

#[test]
fn restored_task_list_excludes_soft_deleted_tasks() {
    run(async {
        let storage = MemoryStorage::new();
        let visible = completed_task(&storage).await;
        let (snapshot, _, _) = deleted_task_snapshot(&storage).await;
        let storage = restored(snapshot);
        let tasks = storage
            .list_tasks(StorageTaskListQuery::new(
                None,
                None,
                None,
                QueryOptions::empty(),
            ))
            .await
            .unwrap()
            .into_parts()
            .0;
        assert_eq!(
            tasks.iter().map(StorageTask::id).collect::<Vec<_>>(),
            vec![visible]
        );
    });
}

fn snapshot_with_correlation(correlation: Value) -> StorageBackupSnapshot {
    let mut state = MemoryState::new();
    state
        .append_simple_event(
            EntityType::Restore,
            1,
            None,
            Action::Succeeded,
            &EventContext::system(),
            "Restore completed",
        )
        .unwrap();
    edit_history(
        capture(
            &state,
            true,
            JsonSchemaLimits::default(),
            StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
        )
        .unwrap(),
        StorageBackupHistorySection::AuditEvents,
        |rows| {
            set_field(&mut rows[0], "correlation_id", correlation);
        },
    )
}

#[test]
fn restore_normalizes_supported_legacy_correlation_strings() {
    let state = restore(snapshot_with_correlation(json!(
        "legacy invalid correlation"
    )))
    .unwrap();
    assert!(
        state.events[0]
            .clone()
            .into_parts()
            .0
            .correlation_id()
            .is_none()
    );
}

#[test]
fn restore_preserves_valid_correlation_ids() {
    let correlation = "backup-restore-123";
    let state = restore(snapshot_with_correlation(json!(correlation))).unwrap();
    assert_eq!(
        state.events[0].clone().into_parts().0.correlation_id(),
        Some(&CorrelationId::new(correlation).unwrap())
    );
}

#[test]
fn restore_rejects_malformed_correlation_field_types() {
    assert!(restore(snapshot_with_correlation(json!(123))).is_err());
}

#[test]
fn custom_schema_budgets_survive_memory_restore() {
    run(async {
        let limits = JsonSchemaLimits::builder()
            .schema_bytes(96 * 1024)
            .build()
            .unwrap();
        let storage = MemoryStorage::with_schema_limits(limits);
        storage
            .create_class(
                StorageClassCreate::builder(
                    "custom schema",
                    CollectionId::new(1).unwrap(),
                    "budget restore",
                )
                .schema_policy(StorageClassSchemaPolicy::Advisory(
                    json!({"description":"x".repeat(70_000)}),
                ))
                .build(),
                &EventContext::system(),
            )
            .await
            .unwrap()
            .into_value();
        let snapshot = storage
            .capture_backup_replay(
                true,
                StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
            )
            .await
            .unwrap()
            .materialize()
            .expect("replay rows");
        let restored = restored(snapshot.clone());
        assert_eq!(
            restored
                .capture_backup_replay(
                    true,
                    StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap()
                )
                .await
                .unwrap()
                .materialize()
                .expect("replay rows"),
            snapshot
        );
    });
}

#[test]
fn oversized_history_stops_before_retaining_the_corpus() {
    let mut state = MemoryState::new();
    state.schema_history = (0..1000)
        .map(|id| row(json!({"id": id, "payload": "x".repeat(1024)})).unwrap())
        .collect();
    let mut progress =
        StorageBackupCaptureProgress::new(StorageBackupBudget::new(2500, 1000).unwrap());
    let error = workflows::capture_history(&state, &mut progress).unwrap_err();
    assert_eq!(error.kind(), StorageErrorKind::InputTooLarge);
    assert_eq!(progress.scanned_rows(), 3);
    assert_eq!(progress.retained_rows(), 2);
    assert!(progress.retained_bytes() <= 2500);
}

#[test]
fn oversized_membership_sources_stop_before_building_an_index_of_the_corpus() {
    let mut state = MemoryState::new();
    let mut baseline =
        StorageBackupCaptureProgress::new(StorageBackupBudget::new(1024 * 1024, 2000).unwrap());
    identity::capture(
        &state,
        &mut StorageBackupStateSections::new(),
        &mut baseline,
    )
    .unwrap();
    state.membership_sources = (0..1000).map(|id| row(json!({
        "principal_id": 1, "group_id": 1, "source": "manual", "source_scope_id": 1,
        "source_key": format!("source-{id}"), "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z"
    })).unwrap()).collect();
    let limit = baseline.retained_bytes() + 512;
    let mut progress =
        StorageBackupCaptureProgress::new(StorageBackupBudget::new(limit, 2000).unwrap());
    let error = identity::capture(
        &state,
        &mut StorageBackupStateSections::new(),
        &mut progress,
    )
    .unwrap_err();
    assert_eq!(error.kind(), StorageErrorKind::InputTooLarge);
    assert!(progress.scanned_rows() < 20);
    assert!(progress.retained_bytes() <= limit);
}

#[test]
fn backup_retains_both_manual_and_provider_membership_sources() {
    run(async {
        let storage = MemoryStorage::new();
        let id = storage
            .sync_external_user(
                ResourceRevision::INITIAL,
                StorageExternalUserSync::builder(
                    "directory",
                    LDAP_PROVIDER_KIND,
                    "subject",
                    "alice",
                )
                .groups(vec![StorageExternalGroup::new("stable-key", "team", None)])
                .build(),
            )
            .await
            .unwrap()
            .into_value()
            .id();
        let group = {
            let mut state = storage.state.write().await.unwrap();
            let group = state
                .groups
                .values()
                .find(|group| group.external_key() == Some("stable-key"))
                .unwrap()
                .id();
            state.membership_sources.push(row(json!({"principal_id":id.id(),"group_id":group.id(),"source":"manual","source_scope_id":1,"source_key":"","created_at":Utc::now(),"updated_at":Utc::now()})).unwrap());
            group
        };
        let (sections, _) = storage
            .capture_backup_replay(
                false,
                StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap(),
            )
            .await
            .unwrap()
            .materialize()
            .unwrap()
            .into_parts();
        let sources: BTreeSet<_> = sections[&StorageBackupStateSection::GroupMembershipSources]
            .iter()
            .filter(|row| row.get("group_id") == Some(&json!(group.id())))
            .map(|row| row.get("source").and_then(Value::as_str).unwrap())
            .collect();
        assert_eq!(
            sources,
            BTreeSet::from([EXTERNAL_MEMBERSHIP_SOURCE, MANUAL_MEMBERSHIP_SOURCE])
        );
    });
}

#[rstest::rstest]
#[case::live_record(false)]
#[case::deleted_record_in_history(true)]
fn restored_collection_ids_never_wrap_or_reuse_retained_ids(#[case] deleted: bool) {
    run(async {
        let storage = MemoryStorage::new();
        let event = EventContext::system();
        let create = |name| StorageCollectionCreate::new(name, "", GroupId::new(1).unwrap(), None);
        storage
            .state
            .write()
            .await
            .unwrap()
            .collection_ids
            .observe(i32::MAX - 2);
        let previous = storage
            .create_collection(create("penultimate"), &event)
            .await
            .unwrap()
            .into_value();
        if deleted {
            storage
                .delete_collection(previous.id(), &event)
                .await
                .unwrap()
                .into_value();
        }

        let budget = StorageBackupBudget::new(256 * 1024 * 1024, 1_000_000).unwrap();
        let snapshot = storage
            .capture_backup_replay(deleted, budget)
            .await
            .unwrap()
            .at_restore_boundary(Utc::now())
            .unwrap()
            .materialize()
            .unwrap();
        let storage = restored(snapshot);
        let last = storage
            .create_collection(create("last"), &event)
            .await
            .unwrap()
            .into_value();
        assert_eq!(last.id().id(), i32::MAX);

        let snapshot = storage
            .capture_backup_replay(true, budget)
            .await
            .unwrap()
            .at_restore_boundary(Utc::now())
            .unwrap()
            .materialize()
            .unwrap();
        let storage = restored(snapshot);
        assert!(
            storage
                .create_collection(create("overflow"), &event)
                .await
                .is_err()
        );
        assert_eq!(
            storage.get_collection(last.id()).await.unwrap().name(),
            "last"
        );
    });
}

#[test]
fn exhausted_history_leaves_resource_and_audit_unchanged() {
    run(async {
        let storage = MemoryStorage::new();
        storage
            .state
            .write()
            .await
            .unwrap()
            .history_ids
            .observe(i64::MAX);
        let create =
            StorageCollectionCreate::new("unrecordable", "", GroupId::new(1).unwrap(), None);
        assert!(
            storage
                .create_collection(create, &EventContext::system())
                .await
                .is_err()
        );
        let state = storage.state.read().await.unwrap();
        assert_eq!((state.collections.len(), state.events.len()), (1, 0));
    });
}
