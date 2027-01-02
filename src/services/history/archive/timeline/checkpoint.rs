//! Private, immutable results for a later execution of the same principal.
//! Only the service interprets the selector, omission ranges and cursor table.
use super::*;
use hubuum_storage_core::{HistoryArchiveTimelineStage, history_archive_encoded_bytes};
use std::future::ready;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    window: HistoryArchiveCatalogWindow,
    predicate: TimelinePredicate,
    ready_at: DateTime<Utc>,
    cursors: Vec<TimelineCursor>,
    omissions: Vec<TimelineOmission>,
    captured_input_bytes: usize,
    artifact_bytes: usize,
    frame_bytes: usize,
}

/// A request reference alone grants no access. Readiness never renews the
/// earliest deadline of the source pins.
pub struct TimelineReceipt {
    id: Uuid,
    staged_bytes: usize,
    ready_at: DateTime<Utc>,
    available_until: DateTime<Utc>,
}

impl TimelineReceipt {
    pub const fn request_id(&self) -> Uuid {
        self.id
    }
    /// Additional logical bytes charged to the existing capture reservations.
    pub const fn staged_bytes(&self) -> usize {
        self.staged_bytes
    }
    pub const fn ready_at(&self) -> DateTime<Utc> {
        self.ready_at
    }
    pub const fn available_until(&self) -> DateTime<Utc> {
        self.available_until
    }
}

impl PreparedTimeline {
    /// Consume the original producer. A fresh reader can only use this
    /// checkpoint after storage has committed every member together.
    pub async fn checkpoint<S: AuthzSubject + ?Sized>(
        self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
    ) -> Result<TimelineReceipt, ApiError> {
        let access = &self.access;
        let scope = access
            .owner
            .permit()
            .reenter_scope(&access.storage.current_execution_scope())?;
        let staged = access
            .storage
            .run_in_scope(scope, async {
                let Sources::Direct(captures) = &self.sources else {
                    return Err(stale());
                };
                let check = access
                    .check(Evidence::Direct(captures), context, subject, scopes)
                    .await?;
                let metadata = Metadata {
                    window: access.window,
                    predicate: access.predicate.clone(),
                    ready_at: self.ready_at,
                    cursors: self.cursors.clone(),
                    omissions: self.projection.omissions.clone(),
                    captured_input_bytes: access.inputs.used(),
                    artifact_bytes: self.projection.artifact_bytes,
                    frame_bytes: self.projection.frame_bytes,
                };
                let mut selected = self.projection.rows.iter().peekable();
                let rows = captures
                    .pins
                    .iter()
                    .map(|pin| {
                        selected.next_if(|row| {
                            pin.capture
                                .authorization()
                                .is_some_and(|facts| facts.identity() == row.identity())
                        })
                    })
                    .collect();
                if selected.next().is_some() {
                    return Err(stale());
                }
                let stage = HistoryArchiveTimelineStage::new(
                    check,
                    access.id,
                    history_archive_encoded_bytes(&metadata, 256 * 1024)?,
                    rows,
                )?;
                access.check_live()?;
                access
                    .storage
                    .stage_history_archive_timeline(&stage)
                    .await?;
                access.check_live()?;
                let staged_bytes = (0..stage.rows().len())
                    .map(|index| stage.member_bytes(index))
                    .sum();
                Ok(TimelineReceipt {
                    id: access.id,
                    staged_bytes,
                    ready_at: self.ready_at,
                    available_until: access.available_until,
                })
            })
            .await;
        self.finish_in_process().await?;
        staged
    }

    /// Load from protected storage only. No new point capture or provider
    /// read can substitute a newer version, reset a debit or extend expiry.
    pub async fn reopen<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        id: Uuid,
    ) -> Result<Self, ApiError> {
        let storage = storage_handle(context);
        let owner = admit_archive_read(&storage).await?;
        let scope = owner
            .permit()
            .reenter_scope(&storage.current_execution_scope())?;
        storage
            .clone()
            .run_in_scope(scope, async move {
                let loaded = async {
                    let actor = principal(context, subject).await?;
                    let snapshot = storage
                        .load_history_archive_timeline(id, actor, owner.permit())
                        .await?
                        .ok_or_else(archive_unavailable)?;
                    let (sources, metadata, rows) = snapshot.into_parts();
                    let metadata: Metadata =
                        serde_json::from_slice(&metadata).map_err(|_| stale())?;
                    let (inputs, result) = metadata.validate(&sources, &rows)?;
                    Ok::<_, ApiError>((actor, sources, metadata, rows, inputs, result))
                }
                .await;
                let (actor, sources, metadata, rows, inputs, result) = match loaded {
                    Ok(loaded) => loaded,
                    Err(error) => {
                        settle_local(storage, owner).await?;
                        return Err(error);
                    }
                };
                let access = Access {
                    id,
                    principal: actor,
                    collection: sources.collection(),
                    window: metadata.window,
                    predicate: metadata.predicate,
                    available_until: sources.available_until(),
                    owner,
                    storage,
                    inputs,
                    cancel: TimelineCancellation::default(),
                };
                if let Err(error) = access
                    .authorize(Evidence::Saved(&sources), context, subject, scopes)
                    .await
                {
                    settle_local(access.storage, access.owner).await?;
                    return Err(error);
                }
                Ok(Self {
                    access,
                    sources: Sources::Saved(sources),
                    projection: Projection {
                        rows,
                        omissions: metadata.omissions,
                        artifact_bytes: metadata.artifact_bytes,
                        frame_bytes: metadata.frame_bytes,
                        result,
                    },
                    cursors: metadata.cursors,
                    ready_at: metadata.ready_at,
                })
            })
            .await
    }

    /// Finish only after the local consumer has joined. The borrow on a
    /// page prevents settlement while that page is still being consumed.
    /// A transport must provide its own positive release before settlement.
    pub async fn finish_in_process(self) -> Result<(), ApiError> {
        let Self {
            access,
            sources,
            projection,
            cursors,
            ..
        } = self;
        drop((sources, projection, cursors));
        settle_local(access.storage, access.owner).await
    }
}

async fn settle_local(
    storage: StorageHandle,
    owner: HistoryArchiveExecutionOwner,
) -> Result<(), ApiError> {
    // All local reads/writes have returned. There is no outstanding provider
    // work or transport on this path. Drop alone cannot produce this proof.
    let completed = owner.after_drained(ready(Ok(())), ready(Ok(()))).await?;
    storage
        .settle_history_producer(completed.producer())
        .await?;
    storage
        .settle_history_publication(completed.into_publication())
        .await?;
    Ok(())
}

impl Metadata {
    fn validate(
        &self,
        sources: &HistoryArchiveTimelineSources,
        rows: &[HistoryArchiveRow],
    ) -> Result<(ByteBudget, ByteBudget), ApiError> {
        let window = self.window.interval();
        let pins = sources.pins();
        if self.window.resource() != sources.catalog().resource()
            || self.ready_at < window.end
            || self.ready_at >= sources.available_until()
            || self.frame_bytes > HISTORY_ARCHIVE_BATCH_BYTES
            || self.cursors.len() != rows.len().saturating_sub(1)
            || self.cursors.iter().any(|cursor| cursor.0.is_nil())
            || self
                .cursors
                .iter()
                .map(|cursor| cursor.0)
                .collect::<BTreeSet<_>>()
                .len()
                != self.cursors.len()
            || (!self.omissions.is_empty() && !rows.is_empty())
            || self.omissions.iter().any(|omission| {
                omission.interval.is_empty()
                    || omission.interval.start < window.start
                    || omission.interval.end > window.end
                    || matches!(omission.reason, Coverage::Complete | Coverage::Expired)
            })
        {
            return Err(stale());
        }
        if self.omissions.is_empty() {
            // Reconstruct coverage from every pin, including versions hidden by
            // the selector. No missing member can become a complete empty page.
            let mut next = window.start;
            let mut matches = rows.iter();
            for pin in pins {
                if pin.coverage(self.ready_at) != Coverage::Complete {
                    return Err(stale());
                }
                let (start, end) = if let Some(descriptor) = pin.archive() {
                    (descriptor.valid_from(), descriptor.valid_to())
                } else {
                    let hot = pin.hot().ok_or_else(stale)?;
                    (hot.valid_from(), hot.valid_to().unwrap_or(window.end))
                };
                if start.max(window.start) != next || next >= end || next >= window.end {
                    return Err(stale());
                }
                next = end.min(window.end);
                let facts = pin.authorization().ok_or_else(stale)?;
                if self.predicate.matches(facts.name())
                    && matches
                        .next()
                        .is_none_or(|row| row.identity() != facts.identity())
                {
                    return Err(stale());
                }
            }
            if next != window.end || matches.next().is_some() {
                return Err(stale());
            }
        }
        let mut input = ByteLimit::new(HISTORY_ARCHIVE_READ_BYTES as usize).start();
        input
            .consume(self.captured_input_bytes)
            .map_err(|_| stale())?;
        if self.artifact_bytes > input.remaining() {
            return Err(stale());
        }
        let mut result = ByteLimit::new(HISTORY_ARCHIVE_BATCH_BYTES).start();
        result
            .consume(history_archive_encoded_size(
                &rows,
                HISTORY_ARCHIVE_BATCH_BYTES,
            )?)
            .map_err(|_| stale())?;
        Ok((input, result))
    }
}
