use super::*;
use crate::operations::{event_record::append_archive_request_event, task_execution::database_now};
use diesel::OptionalExtension;
use hubuum_storage_core::{
    HistoryArchiveRetrievalAdmission, HistoryArchiveRetrievalRequest, HistoryArchiveRetrievalState,
};

#[derive(QueryableByName)]
struct Reservation {
    #[diesel(sql_type = Nullable<SqlUuid>)]
    attempt_id: Option<Uuid>,
    #[diesel(sql_type = Bool)]
    created: bool,
}

pub(super) async fn withdraw(
    storage: &PostgresStorage,
    capture: Uuid,
    principal: PrincipalIdentity,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<(), StorageError> {
    storage.require_archive_owner(permit)?;
    storage.runtime().with_history_archive_transaction(permit, async |connection| {
        let original = capture_on(connection, capture, principal, false, permit.application())
            .await?.ok_or_else(|| PostgresStorageError::not_found("Archive retrieval capture unavailable"))?;
        original.validate_execution(permit)?;
        let producer = permit.producer();
        let owner = permit.application().owner().expect("validated archive runtime");
        let result = sql_query("SELECT public.hubuum_history_archive_withdraw_retrieval($1,$2,$3,$4,$5,$6,$7,$8) AS allowed")
            .bind::<SqlUuid,_>(capture)
            .bind::<SqlUuid,_>(Uuid::from_bytes(*principal.as_bytes()))
            .bind::<SqlUuid,_>(producer.parent().id())
            .bind::<SqlUuid,_>(producer.parent().ownership_token())
            .bind::<SqlUuid,_>(producer.id())
            .bind::<SqlUuid,_>(producer.ownership_token())
            .bind::<SqlUuid,_>(owner.id())
            .bind::<SqlUuid,_>(owner.ownership_token())
            .get_result::<Allowed>(connection).await?;
        if !result.allowed {
            return Err(PostgresStorageError::conflict("Archive retrieval withdrawal changed"));
        }
        Ok(())
    }).await.map_err(StorageError::from)
}

pub(super) async fn reserve(
    storage: &PostgresStorage,
    request: &HistoryArchiveRetrievalRequest,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<HistoryArchiveRetrievalAdmission, StorageError> {
    storage.require_archive_owner(permit)?;
    storage
        .runtime()
        .with_history_archive_transaction(permit, async |connection| {
            // The native function acquires the owner and capture locks in the same
            // order as other archive operations and rechecks the wall-clock cutoff.
            let capture = capture_on(
                connection,
                request.capture(),
                request.principal(),
                false,
                permit.application(),
            )
            .await?
            .ok_or_else(|| {
                PostgresStorageError::not_found("Archive retrieval capture unavailable")
            })?;
            request.validate_capture(&capture, permit, Utc::now())?;
            reserve_on(connection, request, permit).await
        })
        .await
        .map_err(StorageError::from)
}

pub(super) async fn reserve_on(
    connection: &mut PostgresConnection,
    request: &HistoryArchiveRetrievalRequest,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<HistoryArchiveRetrievalAdmission, PostgresStorageError> {
    let block = request.block();
    let producer = permit.producer();
    let owner = permit
        .application()
        .owner()
        .expect("validated archive runtime");
    let reservation = sql_query("SELECT attempt_id,created FROM public.hubuum_history_archive_reserve_dispatch($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)")
            .bind::<SqlUuid,_>(request.capture())
            .bind::<SqlUuid,_>(Uuid::from_bytes(*request.principal().as_bytes()))
            .bind::<Jsonb,_>(json(block.reference(), 4096)?)
            .bind::<Integer,_>(block.ordinal() as i32)
            .bind::<Binary,_>(block.physical_identity().as_slice())
            .bind::<Integer,_>(block.byte_size() as i32)
            .bind::<Binary,_>(block.ticket())
            .bind::<SqlUuid,_>(producer.parent().id())
            .bind::<SqlUuid,_>(producer.parent().ownership_token())
            .bind::<SqlUuid,_>(producer.id())
            .bind::<SqlUuid,_>(producer.ownership_token())
            .bind::<SqlUuid,_>(owner.id())
            .bind::<SqlUuid,_>(owner.ownership_token())
            .get_result::<Reservation>(connection).await.optional()?
            .ok_or_else(|| PostgresStorageError::conflict("Archive retrieval admission changed"))?;
    let id = reservation.attempt_id.ok_or_else(|| {
        PostgresStorageError::unavailable("Archive retrieval reservation capacity exhausted")
    })?;
    Ok(HistoryArchiveRetrievalAdmission::from_committed(
        id,
        request.block(),
        reservation.created,
    )?)
}

#[derive(QueryableByName)]
struct ClaimedPoll {
    #[diesel(sql_type = SqlUuid)]
    attempt_id: Uuid,
    #[diesel(sql_type = SqlUuid)]
    lease_token: Uuid,
    #[diesel(sql_type = Jsonb)]
    location: Value,
    #[diesel(sql_type = Integer)]
    ordinal: i32,
    #[diesel(sql_type = Binary)]
    physical_identity: Vec<u8>,
    #[diesel(sql_type = Integer)]
    block_bytes: i32,
    #[diesel(sql_type = Binary)]
    ticket: Vec<u8>,
}

impl ClaimedPoll {
    fn into_poll(self) -> Result<HistoryArchiveRetrievalPoll, PostgresStorageError> {
        let reference = serde_json::from_value(self.location).map_err(|error| {
            PostgresStorageError::invalid_persisted_value("archive retrieval reference", error)
        })?;
        let physical = self
            .physical_identity
            .try_into()
            .map_err(|_| PostgresStorageError::unavailable("Invalid retained physical identity"))?;
        Ok(HistoryArchiveRetrievalPoll::from_storage(
            self.attempt_id,
            self.lease_token,
            reference,
            self.ordinal as u32,
            physical,
            self.block_bytes as u32,
            self.ticket,
        )?)
    }
}

macro_rules! archive_execution {
    ($query:expr, $permit:expr) => {{
        let producer = $permit.producer();
        let epoch = producer.parent().epoch();
        let owner = $permit
            .application()
            .owner()
            .expect("validated archive runtime");
        $query
            .bind::<SqlUuid, _>(producer.parent().id())
            .bind::<SqlUuid, _>(producer.parent().ownership_token())
            .bind::<SqlUuid, _>(producer.id())
            .bind::<SqlUuid, _>(producer.ownership_token())
            .bind::<SqlUuid, _>(owner.id())
            .bind::<SqlUuid, _>(owner.ownership_token())
            .bind::<SqlUuid, _>(epoch.history().incarnation())
            .bind::<BigInt, _>(epoch.history().deletion_revision().value() as i64)
            .bind::<BigInt, _>(epoch.history().authority_revision().value() as i64)
            .bind::<BigInt, _>(epoch.generation().value() as i64)
            .bind::<Nullable<Timestamptz>, _>($permit.execution_deadline())
    }};
}

pub(super) async fn reclaim_expired_captures(
    storage: &PostgresStorage,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<(), StorageError> {
    storage.runtime().with_history_archive_transaction(permit, async |connection| {
        archive_execution!(sql_query("SELECT public.hubuum_history_archive_reclaim_expired_captures($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,COALESCE($11,'infinity'::timestamptz))"), permit)
            .execute(connection).await?;
        Ok::<_, PostgresStorageError>(())
    }).await.map_err(StorageError::from)
}

pub(super) async fn claim(
    storage: &PostgresStorage,
    destination: DestinationId,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<Option<HistoryArchiveRetrievalPoll>, StorageError> {
    storage.require_archive_owner(permit)?;
    storage.runtime().with_history_archive_transaction(permit, async |connection| {
        archive_execution!(sql_query("SELECT * FROM public.hubuum_history_archive_reconcile_destination_poll($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,COALESCE($11,'infinity'::timestamptz),$12)"), permit)
            .bind::<SqlUuid,_>(Uuid::from_bytes(*destination.as_bytes()))
            .get_result::<ClaimedPoll>(connection).await.optional()?.map(ClaimedPoll::into_poll).transpose()
    }).await.map_err(StorageError::from)
}

pub(super) async fn confirm(
    storage: &PostgresStorage,
    receipt: &HistoryArchiveDispatchReceipt,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<(), StorageError> {
    storage.require_archive_owner(permit)?;
    let block = receipt.block();
    storage.runtime().with_history_archive_transaction(permit, async |connection| {
        let result = archive_execution!(sql_query("SELECT public.hubuum_history_archive_confirm_dispatch($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,COALESCE($11,'infinity'::timestamptz),$12,$13,$14,$15,$16,$17,$18,$19) AS allowed"), permit)
            .bind::<SqlUuid,_>(receipt.id())
            .bind::<Binary,_>(block.physical_identity().as_slice())
            .bind::<Jsonb,_>(json(block.reference(), 4096)?)
            .bind::<Integer,_>(block.ordinal() as i32)
            .bind::<Integer,_>(block.byte_size() as i32)
            .bind::<Binary,_>(block.ticket())
            .bind::<Text,_>(receipt.observed().as_str())
            .bind::<Nullable<Timestamptz>,_>(receipt.observed().readable_until())
            .get_result::<Allowed>(connection).await?;
        if !result.allowed {
            return Err(PostgresStorageError::conflict("Archive retrieval dispatch changed"));
        }
        Ok(())
    }).await.map_err(StorageError::from)
}

pub(super) async fn record(
    storage: &PostgresStorage,
    poll: &HistoryArchiveRetrievalPoll,
    observation: HistoryArchiveRetrievalObservation,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<(), StorageError> {
    storage.require_archive_owner(permit)?;
    storage.runtime().with_history_archive_transaction(permit, async |connection| {
        let recorded = archive_execution!(sql_query("SELECT public.hubuum_history_archive_record_retrieval_observation($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,COALESCE($11,'infinity'::timestamptz),$12,$13,$14,$15,$16,$17,$18,$19,$20) AS allowed"), permit)
            .bind::<SqlUuid,_>(poll.attempt())
            .bind::<SqlUuid,_>(poll.lease_token())
            .bind::<Binary,_>(poll.physical_identity().as_slice())
            .bind::<Jsonb,_>(json(poll.reference(), 4096)?)
            .bind::<Integer,_>(poll.ordinal() as i32)
            .bind::<Integer,_>(poll.byte_size() as i32)
            .bind::<Binary,_>(poll.ticket())
            .bind::<Text,_>(observation.as_str())
            .bind::<Nullable<Timestamptz>,_>(observation.readable_until())
            .get_result::<Allowed>(connection).await?;
        if !recorded.allowed {
            return Err(PostgresStorageError::conflict("Archive retrieval observation lease changed"));
        }
        Ok(())
    }).await.map_err(StorageError::from)
}

#[derive(QueryableByName)]
struct Resumed {
    #[diesel(sql_type = Jsonb)]
    material: Value,
    #[diesel(sql_type = Jsonb)]
    observations: Value,
    #[diesel(sql_type = Timestamptz)]
    observed_at: DateTime<Utc>,
    #[diesel(sql_type = Bool)]
    budget_limited: bool,
    #[diesel(sql_type = Bool)]
    withdrawn: bool,
    #[diesel(sql_type = Nullable<Integer>)]
    task_collection: Option<i32>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ObservedBlocks {
    kind: Option<String>,
    until: Option<DateTime<Utc>>,
    exhausted: bool,
}

impl ObservedBlocks {
    fn state(
        self,
        now: DateTime<Utc>,
    ) -> Result<HistoryArchiveRetrievalState, PostgresStorageError> {
        use HistoryArchiveRetrievalObservation as Observation;
        let observation = match (self.kind.as_deref(), self.until) {
            (None, None) => None,
            (Some("archived"), None) => Some(Observation::Archived),
            (Some("restoring"), None) => Some(Observation::Restoring),
            (Some("direct"), None) => Some(Observation::Direct),
            (Some("temporary"), Some(until)) => Some(Observation::Temporary { until }),
            (Some("unavailable"), None) => Some(Observation::Unavailable),
            (Some("corrupt"), None) => Some(Observation::Corrupt),
            (Some("missing"), None) => Some(Observation::Missing),
            _ => {
                return Err(PostgresStorageError::unavailable(
                    "Invalid retained retrieval observation",
                ));
            }
        };
        Ok(HistoryArchiveRetrievalState::from_observation(
            observation,
            self.exhausted,
            now,
        ))
    }
}

pub(super) async fn resume(
    storage: &PostgresStorage,
    id: Uuid,
    principal: PrincipalIdentity,
    access: HistoryArchiveRetrievalAccess,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<Option<HistoryArchiveRetrievalSnapshot>, StorageError> {
    storage.require_archive_owner(permit)?;
    storage
        .runtime()
        .with_history_archive_transaction(permit, async |connection| {
            resume_on(connection, id, principal, access, permit).await
        })
        .await
        .map_err(StorageError::from)
}

pub(crate) async fn resume_on(
    connection: &mut PostgresConnection,
    id: Uuid,
    principal: PrincipalIdentity,
    access: HistoryArchiveRetrievalAccess,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<Option<HistoryArchiveRetrievalSnapshot>, PostgresStorageError> {
    // Publication and waiting take the task row before the capture lock.
    let preparation_lease = if access == HistoryArchiveRetrievalAccess::PrepareTask {
        let lease = permit.execution_scope().task_lease().ok_or_else(|| {
            PostgresStorageError::conflict("Archive preparation requires an active worker lease")
        })?;
        require_archive_task_lease(connection, Some(lease)).await?;
        Some(lease)
    } else {
        None
    };
    let row = archive_execution!(sql_query("SELECT * FROM public.hubuum_history_archive_resume_retrieval($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,COALESCE($11,'infinity'::timestamptz),$12,$13,$14)"), permit)
            .bind::<SqlUuid,_>(id).bind::<SqlUuid,_>(Uuid::from_bytes(*principal.as_bytes()))
            .bind::<Text,_>(match access {
                HistoryArchiveRetrievalAccess::Inspect | HistoryArchiveRetrievalAccess::PrepareTask => "inspect",
                HistoryArchiveRetrievalAccess::ReserveRead => "reserve_read",
                HistoryArchiveRetrievalAccess::Withdraw => "withdraw",
            })
            .get_result::<Resumed>(connection).await.optional()?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.budget_limited {
        return Err(PostgresStorageError::from(StorageError::input_too_large(
            "Archive cumulative read work exhausted",
        )));
    }
    let groups: Vec<ObservedBlocks> = serde_json::from_value(row.observations)
        .map_err(|e| PostgresStorageError::invalid_persisted_value("retrieval observations", e))?;
    if (row.withdrawn && !groups.is_empty())
        || (groups.is_empty() && !row.withdrawn && row.task_collection.is_none())
        || groups.len() > 16
    {
        return Err(PostgresStorageError::unavailable(
            "Invalid retrieval observation groups",
        ));
    }
    let state = if row.withdrawn {
        HistoryArchiveRetrievalState::Withdrawn
    } else if groups.is_empty() {
        HistoryArchiveRetrievalState::Preparing
    } else {
        groups.into_iter().try_fold(
            HistoryArchiveRetrievalState::Readable { until: None },
            |state, group| {
                group
                    .state(row.observed_at)
                    .map(|observed| state.combine(observed))
            },
        )?
    };
    let capture = serde_json::from_value(row.material)
        .map_err(|e| PostgresStorageError::invalid_persisted_value("retrieval capture", e))?;
    let snapshot = match row.task_collection {
        Some(collection) => HistoryArchiveRetrievalSnapshot::from_task(
            capture,
            id,
            principal,
            CollectionId::new(collection)?,
            state,
            permit,
            row.observed_at,
        )?,
        None => HistoryArchiveRetrievalSnapshot::from_subscription(
            capture,
            id,
            principal,
            state,
            permit,
            row.observed_at,
        )?,
    };
    if let Some(lease) = preparation_lease {
        let at = database_now(connection).await?.and_utc();
        if let Some(event) = snapshot.preparing_audit_event(lease.task_id(), at)? {
            let token = Uuid::parse_str(lease.token().adapter_value())
                .map_err(|_| PostgresStorageError::invalid_input("Invalid archive worker lease"))?;
            let recorded = |fact: Option<Uuid>| {
                sql_query(
                    "SELECT public.hubuum_archive_preparation_recorded($1,$2,$3,$4) AS allowed",
                )
                .bind::<SqlUuid, _>(id)
                .bind::<SqlUuid, _>(Uuid::from_bytes(*principal.as_bytes()))
                .bind::<SqlUuid, _>(token)
                .bind::<Nullable<SqlUuid>, _>(fact)
            };
            if !recorded(None)
                .get_result::<Allowed>(connection)
                .await?
                .allowed
            {
                let fact = append_archive_request_event(connection, event).await?;
                if !recorded(Some(fact))
                    .get_result::<Allowed>(connection)
                    .await?
                    .allowed
                {
                    return Err(PostgresStorageError::conflict(
                        "Archive preparation acknowledgement changed",
                    ));
                }
            }
        }
        require_archive_task_lease(connection, Some(lease)).await?;
    }
    Ok(Some(snapshot))
}
