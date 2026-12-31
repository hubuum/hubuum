use super::*;
use crate::backend::deletion_control::read_application_on;
use crate::operations::task_queue::emit_queued_on;
use crate::runtime::TransactionSetup;
use hubuum_domain::{CollectionId, PrincipalId, PrincipalIdentity, TaskId};
use hubuum_events_core::{
    Action, AuditDocument, EntityType, EventContext, EventEntityId, NewEvent,
};
use serde::Serialize;
use serde_json::json;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PendingInvocation {
    target: i32,
    target_identity: Uuid,
    name: String,
    collection: i32,
    collection_identity: Uuid,
    subject_type: String,
    subject: i32,
    context: EventContext,
    #[serde(default)]
    principals: Vec<(PrincipalId, PrincipalIdentity)>,
}

pub(crate) async fn capture_invocation_on(
    connection: &mut PostgresConnection,
    task_id: i32,
    invocation: &StorageTaskRemoteInvocation,
) -> Result<Value, PostgresStorageError> {
    let row = diesel::sql_query("SELECT jsonb_build_object('target',t.id,'target_identity',t.logical_identity #>> '{subject,identity,identity}','name',t.name,'collection',c.id,'collection_identity',c.logical_identity #>> '{subject,identity,identity}','subject_type',$2::text,'subject',$3::integer,'context',$4::jsonb) AS material FROM public.remote_targets t JOIN public.collections c ON c.id=t.collection_id WHERE t.id=$1 FOR SHARE OF t,c")
        .bind::<Integer,_>(invocation.target_id().id())
        .bind::<Text,_>(invocation.subject_type().as_str())
        .bind::<Integer,_>(invocation.subject_id().id())
        .bind::<Jsonb,_>(serde_json::to_value(invocation.event_context().clone().with_task_id(TaskId::new(task_id)?))
            .map_err(|_| PostgresStorageError::internal("Cannot encode original task invocation provenance"))?)
        .get_result::<MaterialRow>(connection).await?;
    let mut pending: PendingInvocation = decode(row.material)?;
    let mut ids = std::collections::BTreeSet::new();
    ids.extend(pending.context.actor_user_id());
    ids.extend(pending.context.initiator_user_id());
    for id in ids {
        let row = diesel::sql_query(
            "SELECT logical_identity AS material FROM public.principals WHERE id=$1 FOR SHARE",
        )
        .bind::<Integer, _>(id.id())
        .get_result::<MaterialRow>(connection)
        .await?;
        let evidence: StorageIdentityEvidence = decode(row.material)?;
        let Some(StorageIdentitySubject::Principal {
            identity: IdentityReference::Known { identity },
        }) = evidence.subject()
        else {
            return Err(PostgresStorageError::conflict(
                "Invocation principal identity is unresolved",
            ));
        };
        pending.principals.push((id, identity));
    }
    let encoded = canonical(&pending)?;
    if encoded.len() > 8192 {
        return Err(PostgresStorageError::invalid_input(
            "Task invocation provenance exceeds its bounded admission envelope",
        ));
    }
    let updated = diesel::sql_query(
        "UPDATE public.tasks SET admission_event=$2::jsonb WHERE id=$1 RETURNING logical_identity AS material",
    )
    .bind::<Integer, _>(task_id)
    .bind::<Text, _>(encoded)
    .get_result::<MaterialRow>(connection)
    .await?;
    Ok(updated.material)
}

async fn lock_principal(
    connection: &mut PostgresConnection,
    id: PrincipalId,
    identity: PrincipalIdentity,
) -> Result<(), PostgresStorageError> {
    diesel::sql_query(
        "SELECT logical_identity AS material FROM public.principals
         WHERE id=$1 AND logical_identity #>> '{subject,identity,identity}'=$2 FOR SHARE",
    )
    .bind::<Integer, _>(id.id())
    .bind::<Text, _>(identity.to_string())
    .get_result::<MaterialRow>(connection)
    .await?;
    Ok(())
}

pub(crate) async fn emit_invocation_on(
    connection: &mut PostgresConnection,
    task_id: i32,
) -> Result<(), PostgresStorageError> {
    let row = diesel::sql_query("SELECT admission_event AS material FROM public.tasks WHERE id=$1")
        .bind::<Integer, _>(task_id)
        .get_result::<OptionalMaterialRow>(connection)
        .await?;
    let Some(material) = row.material else {
        return Ok(());
    };
    let pending: PendingInvocation = decode(material)?;
    for (id, identity) in &pending.principals {
        lock_principal(connection, *id, *identity).await?;
    }
    // Delayed activation must not rebind an old integer reference. Keep original
    // display/provenance; pin only its captured current identity before append.
    diesel::sql_query("SELECT jsonb_build_object('matched',true) AS material FROM public.remote_targets t JOIN public.collections c ON c.id=$3 WHERE t.id=$1 AND t.logical_identity #>> '{subject,identity,identity}'=$2 AND c.logical_identity #>> '{subject,identity,identity}'=$4 FOR SHARE OF t,c")
        .bind::<Integer,_>(pending.target).bind::<Text,_>(pending.target_identity.to_string())
        .bind::<Integer,_>(pending.collection).bind::<Text,_>(pending.collection_identity.to_string())
        .get_result::<MaterialRow>(connection).await?;
    let document = AuditDocument::try_new(
        format!("Remote target '{}' invoked", pending.name),
        None,
        None,
        json!({"task_id":task_id,"subject_type":pending.subject_type,"subject_id":pending.subject}),
    )?;
    let event = NewEvent::from_document(
        EntityType::RemoteTarget,
        Action::Invoked,
        pending.context.actor_kind(),
        document,
    )
    .map_err(|error| PostgresStorageError::internal(error.to_string()))?
    .with_context(&pending.context)
    .with_entity_id(EventEntityId::new(pending.target)?)
    .with_entity_name(pending.name)
    .with_collection_id(CollectionId::new(pending.collection)?);
    crate::operations::event_record::append_event(connection, &event).await?;
    diesel::sql_query("UPDATE public.tasks SET admission_event=NULL WHERE id=$1")
        .bind::<Integer, _>(task_id)
        .execute(connection)
        .await?;
    Ok(())
}

async fn lock_activation_principals(
    connection: &mut PostgresConnection,
    task: &TaskRow,
    identity: Value,
    owner: PrincipalIdentity,
) -> Result<(), PostgresStorageError> {
    let submitter = PrincipalId::new(task.submitted_by.ok_or_else(|| {
        PostgresStorageError::conflict("Original task submitter is unavailable")
    })?)?;
    lock_principal(connection, submitter, owner).await?;
    if let Some(initiator) = task.initiator_user_id {
        let initiator = PrincipalId::new(initiator)?;
        let evidence: StorageIdentityEvidence = decode(identity)?;
        let expected = evidence
            .principal_reference("/initiator_principal_id")
            .ok_or_else(|| {
                PostgresStorageError::conflict("Original task initiator identity is unresolved")
            })?;
        // The first FOR SHARE pins this exact pair through commit. A reused
        // integer alone never authorizes the captured initiator.
        if initiator != submitter || expected != owner {
            lock_principal(connection, initiator, expected).await?;
        }
    }
    Ok(())
}

#[derive(Default)]
struct ActivationTiming {
    setup_us: u64,
    lock_us: u64,
    validate_us: u64,
    activate_us: u64,
    events_us: u64,
}

pub async fn activate_task_submission(
    runtime: &PostgresRuntime,
    request: ProtectedTaskAdmission,
) -> Result<TaskActivationOutcome, PostgresStorageError> {
    let mut clock = AdmissionClock::start();
    let mut timing = ActivationTiming::default();
    let mut setup = clock.started.map(TransactionSetup::new);
    let outcome = runtime
        .with_transaction_setup(setup.as_mut(), async |connection| {
            // Setup includes the API request slot, connection, BEGIN and execution checks.
            timing.setup_us = clock.mark();
            let row = diesel::sql_query("SELECT public.hubuum_task_admission_lock() AS material")
                .get_result::<MaterialRow>(connection)
                .await?;
            timing.lock_us = clock.mark();
            let header: ControlHeader = decode(row.material)?;
            let ticket = request.ticket();
            let receipt = receipt_on(connection, ticket.receipt().submission())
                .await?
                .ok_or_else(|| {
                    PostgresStorageError::conflict("Task admission generation no longer exists")
                })?;
            if receipt.ticket() != ticket
                || header.lineage != request.checkpoint().lineage()
                || header.epoch != request.checkpoint().epoch()
            {
                return Err(PostgresStorageError::conflict(
                    "Task admission generation or lineage changed",
                ));
            }
            let application = read_application_on(connection).await?;
            if application.fence() != request.execution_fence() {
                return Err(PostgresStorageError::conflict(
                    "Task admission application generation changed",
                ));
            }
            // Matching the stable identity excludes a null logical_identity.
            // Only a successful activation may consume an invocation intent.
            let Some((task, legacy, identity, has_invocation)) =
                visible_task(ticket.receipt().task())
                    .select((
                        TaskRow::as_select(),
                        tasks::receipt_legacy,
                        tasks::logical_identity.assume_not_null(),
                        tasks::admission_event.is_not_null(),
                    ))
                    .first::<(TaskRow, bool, Value, bool)>(connection)
                    .await
                    .optional()?
            else {
                timing.validate_us = clock.mark();
                return Ok(TaskActivationOutcome::DetailsExpired(
                    receipt.expired_projection(),
                ));
            };
            // Legacy acknowledgement emits no new creation event and needs no live submitter.
            if !legacy {
                lock_activation_principals(
                    connection,
                    &task,
                    identity,
                    ticket.receipt().submission().principal(),
                )
                .await?;
            }
            timing.validate_us = clock.mark();
            let changed = diesel::sql_query(
                "SELECT public.hubuum_task_receipt_activate($1,$2,$3,$4,$5,$6,$7,$8) AS changed",
            )
            .bind::<Integer, _>(task.id)
            .bind::<SqlUuid, _>(ticket.receipt().generation().value())
            .bind::<SqlUuid, _>(ticket.admitted_incarnation())
            .bind::<BigInt, _>(ticket.created_revision().value())
            .bind::<BigInt, _>(request.checkpoint().task_revision().value())
            .bind::<SqlUuid, _>(header.lineage)
            .bind::<SqlUuid, _>(header.epoch)
            .bind::<Text, _>(request.checkpoint().checkpoint().as_str())
            .get_result::<ChangedRow>(connection)
            .await?
            .changed;
            timing.activate_us = clock.mark();
            if !changed {
                return Ok(TaskActivationOutcome::AlreadyActive(task.into_storage()?));
            }
            if !legacy {
                emit_queued_on(connection, &task).await?;
                if has_invocation {
                    emit_invocation_on(connection, task.id).await?;
                }
                timing.events_us = clock.mark();
            }
            Ok(TaskActivationOutcome::Activated(task.into_storage()?))
        })
        .await?;
    // Only report committed outcomes. Finish includes row conversion and
    // transaction exit, including COMMIT. No log I/O under PostgreSQL locks.
    if let Some(setup) = setup {
        let finish_us = clock.mark();
        let label = match &outcome {
            TaskActivationOutcome::Activated(_) => "activated",
            TaskActivationOutcome::AlreadyActive(_) => "already_active",
            TaskActivationOutcome::DetailsExpired(_) => "details_expired",
        };
        tracing::debug!(
            target: ADMISSION_LOG,
            message = "PostgreSQL task activation completed",
            outcome = label,
            total_us = clock.elapsed_us,
            slot_us = setup.slot_us,
            pool_us = setup.pool_us,
            begin_us = timing.setup_us.saturating_sub(setup.slot_us + setup.pool_us),
            lock_us = timing.lock_us,
            validate_us = timing.validate_us,
            activate_us = timing.activate_us,
            events_us = timing.events_us,
            finish_us,
        );
    }
    Ok(outcome)
}
