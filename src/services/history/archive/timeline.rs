//! In-process collection windows. Only a freshly authorized page can expose
//! a projection. No window or cursor can be submitted as a point task.
mod projection;
use super::*;
use crate::permissions::PrincipalRef;
use crate::services::history::segments::SegmentTimelineBudget;
use hubuum_budget::ByteBudget;
use hubuum_storage_core::{
    HISTORY_ARCHIVE_BATCH_BYTES, HISTORY_ARCHIVE_BATCH_ROWS, HISTORY_ARCHIVE_CAPTURE_BYTES,
    HISTORY_ARCHIVE_CATALOG_BYTES, HISTORY_ARCHIVE_MAX_VERSIONS, HISTORY_ARCHIVE_READ_BYTES,
    HistoryArchiveCatalog, HistoryArchiveCatalogWindow, HistoryArchiveCoverageState as Coverage,
    history_archive_encoded_size,
};
use projection::Projection;
use std::{
    collections::BTreeSet,
    num::NonZeroUsize,
    ops::Range,
    sync::atomic::{AtomicBool, Ordering},
};

/// An exact, case-sensitive comparison against the historical collection name.
pub enum TimelinePredicate {
    All,
    NameEquals(String),
}

/// Stop further reads or disclosure. A cancellation never settles a producer,
/// withdraws another consumer or refunds work already issued to a provider.
#[derive(Clone, Default)]
pub struct TimelineCancellation(Arc<AtomicBool>);

impl TimelineCancellation {
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }
}

struct Pin {
    capture: HistoryArchiveCapture,
    interval: Range<DateTime<Utc>>,
}

pub struct HistoryArchiveTimeline {
    id: Uuid,
    principal: PrincipalIdentity,
    collection: CollectionId,
    window: HistoryArchiveCatalogWindow,
    predicate: TimelinePredicate,
    available_until: DateTime<Utc>,
    owner: HistoryArchiveExecutionOwner,
    storage: StorageHandle,
    readers: HistoryArchiveReaders,
    catalog: HistoryArchiveCatalog,
    pins: Vec<Pin>,
    inputs: ByteBudget,
    cancel: TimelineCancellation,
}

fn stale() -> ApiError {
    ApiError::Conflict("Archive timeline changed. Request a new window".into())
}

fn over_budget() -> ApiError {
    ApiError::PayloadTooLarge(
        "Archive timeline exceeds the capture budget. Narrow the window".into(),
    )
}

impl HistoryArchiveTimeline {
    pub async fn capture<S: AuthzSubject + ?Sized>(
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        collection: CollectionId,
        window: HistoryArchiveCatalogWindow,
        predicate: TimelinePredicate,
        available_until: DateTime<Utc>,
    ) -> Result<Self, ApiError> {
        let now = Utc::now();
        if window.interval().end > now
            || available_until <= now
            || available_until > now + chrono::Duration::hours(48)
        {
            return Err(ApiError::BadRequest(
                "A timeline must end in the past and expire within 48 hours".into(),
            ));
        }
        if let TimelinePredicate::NameEquals(name) = &predicate {
            history_archive_encoded_size(name, 4096)?;
        }
        let storage = storage_handle(context);
        let owner = admit_archive_read(&storage).await?;
        let scope = owner
            .permit()
            .reenter_scope(&storage.current_execution_scope())?;
        storage
            .clone()
            .run_in_scope(scope, async move {
                let resource = window.resource();
                authorize(context, subject, scopes, collection, resource, None).await?;
                let principal = principal(context, subject).await?;
                let catalog = storage
                    .history_archive_catalog(resource, owner.permit())
                    .await?;
                let mut inputs = ByteLimit::new(HISTORY_ARCHIVE_READ_BYTES as usize).start();
                inputs
                    .consume(history_archive_encoded_size(
                        &catalog,
                        HISTORY_ARCHIVE_CATALOG_BYTES,
                    )?)
                    .map_err(|_| over_budget())?;
                let mut query = Self {
                    id: Uuid::new_v4(),
                    principal,
                    collection,
                    window,
                    predicate,
                    available_until,
                    owner,
                    storage,
                    readers: context.history_archive_readers().clone(),
                    catalog,
                    pins: Vec::new(),
                    inputs,
                    cancel: TimelineCancellation::default(),
                };
                query.pin_window().await?;
                query.authorize(context, subject, scopes).await?;
                Ok(query)
            })
            .await
    }

    pub fn cancellation(&self) -> TimelineCancellation {
        self.cancel.clone()
    }

    fn check_live(&self) -> Result<(), ApiError> {
        if self.cancel.0.load(Ordering::Acquire) || Utc::now() >= self.available_until {
            return Err(ApiError::Gone(
                "Archive timeline cancelled or expired".into(),
            ));
        }
        self.owner
            .permit()
            .validate_scope(&self.storage.current_execution_scope())?;
        Ok(())
    }

    // Each as-of capture either advances to a proven boundary or leaves
    // the rest of that gap uncovered. A point with no row cannot establish
    // the absence of history over an interval, even before creation.
    async fn pin_window(&mut self) -> Result<(), ApiError> {
        let plan = self.window.plan(&self.catalog)?;
        let interval = self.window.interval();
        let mut next = interval.start;
        let mut members = plan.members().iter().copied().peekable();
        let mut candidates = 0;
        while next < interval.end {
            self.check_live()?;
            if self.pins.len() == HISTORY_ARCHIVE_BATCH_ROWS
                || self.inputs.remaining() < HISTORY_ARCHIVE_CAPTURE_BYTES
            {
                return Err(over_budget());
            }
            let assigned = members.next_if(|member| member.valid_from() <= next);
            let (point, mut end) = if let Some(member) = assigned {
                candidates += member.dependencies().len();
                (
                    HistoryArchivePoint::Exact {
                        version: member.identity().version(),
                    },
                    member.valid_to().min(interval.end),
                )
            } else {
                (
                    HistoryArchivePoint::AsOf { at: next },
                    members
                        .peek()
                        .map_or(interval.end, |member| member.valid_from()),
                )
            };
            candidates += 1;
            if candidates > HISTORY_ARCHIVE_MAX_VERSIONS {
                return Err(over_budget());
            }
            let selection = HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                self.window.resource(),
                point,
            );
            let request = HistoryArchiveCaptureRequest::new(
                self.principal,
                selection,
                plan.generation(),
                self.available_until,
            )
            .for_retained_read();
            let capture = self
                .storage
                .capture_history_archive(request, self.owner.permit())
                .await?;
            let bytes = history_archive_encoded_size(&capture, HISTORY_ARCHIVE_CAPTURE_BYTES)?;
            self.inputs.consume(bytes).map_err(|_| over_budget())?;
            if capture.coverage(Utc::now()) == Coverage::Complete {
                if capture.archive() != assigned {
                    return Err(stale());
                }
                if assigned.is_none()
                    && let Some(hot) = capture.hot()
                {
                    let from = hot.valid_from().max(interval.start);
                    let until = hot.valid_to().unwrap_or(interval.end).min(interval.end);
                    if from != next || until > end {
                        return Err(stale());
                    }
                    end = until;
                }
            }
            if end <= next {
                return Err(stale());
            }
            self.available_until = self.available_until.min(capture.available_until());
            self.pins.push(Pin {
                capture,
                interval: next..end,
            });
            next = end;
        }
        Ok(())
    }

    // Authorize every observed name, including rows later filtered out.
    // Never hold a storage transaction while calling a policy backend.
    async fn authorize<S: AuthzSubject + ?Sized>(
        &self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
    ) -> Result<(), ApiError> {
        self.check_live()?;
        if !self.storage.same_instance(&storage_handle(context))
            || principal(context, subject).await? != self.principal
        {
            return Err(archive_unavailable());
        }
        let id = subject.validated_principal_id()?;
        let actor = self.storage.get_authorization_principal(id).await?;
        let reader = PrincipalRef::new(id.id(), actor.group_ids().iter().map(|id| id.id()));
        let current =
            live_collection_name(&self.storage, self.collection, self.window.resource()).await?;
        let mut names = BTreeSet::from([current.as_str()]);
        for pin in &self.pins {
            if let Some(facts) = pin.capture.authorization() {
                if facts.collection() != self.collection {
                    return Err(archive_unavailable());
                }
                names.insert(facts.name());
            }
        }
        let resources = names
            .into_iter()
            .map(|name| {
                HistoryAuthorizationSnapshot::collection(self.collection.id(), name.into())
                    .into_resource()
            })
            .collect();
        path::authorize_collections(
            context.permission_snapshot().as_ref(),
            &reader,
            scopes,
            resources,
        )
        .await?;
        if self.storage.get_authorization_principal(id).await? != actor
            || principal(context, subject).await? != self.principal
            || live_collection_name(&self.storage, self.collection, self.window.resource()).await?
                != current
        {
            return Err(archive_unavailable());
        }
        self.check_live()
    }
}

impl HistoryArchiveTimeline {
    /// Check the original captures after policy callbacks, including expiry
    /// observed with the adapter's clock.
    async fn validate_pins(&self) -> Result<(), ApiError> {
        let permit = self.owner.permit();
        for pin in &self.pins {
            self.check_live()?;
            let current = self
                .storage
                .history_archive_capture(pin.capture.id(), self.principal, permit)
                .await?
                .ok_or_else(expired)?;
            if current.coverage(Utc::now()) == Coverage::Expired {
                return Err(expired());
            }
            if current != pin.capture {
                return Err(stale());
            }
        }
        if self
            .storage
            .history_archive_catalog(self.window.resource(), permit)
            .await?
            != self.catalog
        {
            return Err(stale());
        }
        self.check_live()
    }

    pub async fn execute<S: AuthzSubject + ?Sized>(
        self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
    ) -> Result<PreparedTimeline, ApiError> {
        let storage = self.storage.clone();
        let scope = self
            .owner
            .permit()
            .reenter_scope(&storage.current_execution_scope())?;
        let context = context.clone();
        let subject = subject.validated_principal_id()?;
        let scopes = scopes.cloned();
        // The spawned operation retains its original owner through an issued
        // provider await even if the requesting future is dropped.
        let work = async move {
            storage
                .run_in_scope_send(scope, async move {
                    self.authorize(&context, &subject, scopes.as_ref()).await?;
                    self.validate_pins().await?;
                    self.prepare().await
                })
                .await
        }
        .in_current_span()
        .with_current_subscriber();
        let work = crate::storage::SpawnObservationContext::current().run(work);
        tokio::spawn(work).await.map_err(|_| {
            ApiError::ServiceUnavailable("Archive timeline completion unavailable".into())
        })?
    }

    async fn prepare(mut self) -> Result<PreparedTimeline, ApiError> {
        let mut projection = Projection::new(&self.pins);
        if projection.omissions.is_empty() {
            let mut limit = self.inputs.remaining();
            // Debit each independent archive pin before any block is read.
            // One shared scan is capped at the smallest reserved attempt.
            for index in 0..self.pins.len() {
                self.check_live()?;
                let pin = &mut self.pins[index];
                if !pin.capture.can_read_retained(Utc::now()) {
                    continue;
                }
                let bytes = pin.capture.read_attempt_bytes();
                limit = limit.min(bytes);
                let reserved = self
                    .storage
                    .reserve_history_archive_read(
                        pin.capture.id(),
                        self.principal,
                        bytes as u64,
                        self.owner.permit(),
                    )
                    .await?;
                pin.capture.reserve(bytes as u64, Utc::now())?;
                if pin.capture != reserved {
                    return Err(stale());
                }
            }
            self.check_live()?;
            let mut budget = SegmentTimelineBudget::with_read_limit(limit);
            let plan = self.window.plan(&self.catalog)?;
            let verified = self
                .readers
                .read_catalog_window(&plan, &mut budget, |_| {
                    self.check_live().map_err(|_| {
                        ArtifactError::Conflict("Archive timeline is no longer live".into())
                    })?;
                    Ok(true)
                })
                .await;
            self.check_live()?;
            projection.artifact_bytes = budget.reads().used();
            projection.frame_bytes = budget.retained_bytes();
            match verified {
                Ok(frames) => projection.merge(&self, frames.into_rows())?,
                Err(error) => {
                    let reason = match error {
                        ArtifactError::Limit(_) => Coverage::BudgetLimited,
                        ArtifactError::Corrupt(_) => Coverage::Corrupt,
                        _ => Coverage::Unavailable,
                    };
                    projection.omit(self.window.interval(), reason);
                }
            }
        }
        Ok(PreparedTimeline {
            query: self,
            projection,
        })
    }
}

fn expired() -> ApiError {
    ApiError::Gone("Archive timeline expired or unavailable".into())
}

/// Opaque, in-process continuation. The UUID names one immutable principal,
/// predicate, window, catalog generation, deadline and ordered projection.
#[derive(Clone)]
pub struct TimelineCursor {
    request: Uuid,
    next: usize,
}

pub struct PreparedTimeline {
    query: HistoryArchiveTimeline,
    projection: Projection,
}

impl PreparedTimeline {
    pub async fn page<S: AuthzSubject + ?Sized>(
        &self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
        cursor: Option<&TimelineCursor>,
        limit: NonZeroUsize,
    ) -> Result<TimelinePage<'_>, ApiError> {
        let query = &self.query;
        let scope = query
            .owner
            .permit()
            .reenter_scope(&query.storage.current_execution_scope())?;
        query
            .storage
            .run_in_scope(scope, async {
                query.authorize(context, subject, scopes).await?;
                if cursor.is_some_and(|cursor| cursor.request != query.id) {
                    return Err(stale());
                }
                query.validate_pins().await?;
                let start = cursor.map_or(0, |cursor| cursor.next);
                let count = self.projection.rows.len();
                let end = start.saturating_add(limit.get()).min(count);
                Ok(TimelinePage {
                    prepared: self,
                    range: start..end,
                    next: (end < count).then_some(TimelineCursor {
                        request: query.id,
                        next: end,
                    }),
                })
            })
            .await
    }
}

pub struct TimelineOmission {
    interval: Range<DateTime<Utc>>,
    reason: Coverage,
}

impl TimelineOmission {
    pub fn interval(&self) -> Range<DateTime<Utc>> {
        self.interval.clone()
    }

    pub const fn reason(&self) -> Coverage {
        self.reason
    }
}

pub struct TimelinePage<'a> {
    prepared: &'a PreparedTimeline,
    range: Range<usize>,
    next: Option<TimelineCursor>,
}

impl TimelinePage<'_> {
    pub fn rows(&self) -> &[HistoryArchiveRow] {
        &self.prepared.projection.rows[self.range.clone()]
    }

    pub fn coverage(&self) -> Coverage {
        self.omissions()
            .first()
            .map_or(Coverage::Complete, TimelineOmission::reason)
    }

    pub fn omissions(&self) -> &[TimelineOmission] {
        &self.prepared.projection.omissions
    }

    pub const fn next_cursor(&self) -> Option<&TimelineCursor> {
        self.next.as_ref()
    }

    pub const fn window(&self) -> HistoryArchiveCatalogWindow {
        self.prepared.query.window
    }

    pub const fn request_id(&self) -> Uuid {
        self.prepared.query.id
    }

    pub const fn predicate(&self) -> &TimelinePredicate {
        &self.prepared.query.predicate
    }

    pub const fn generation(&self) -> HistoryArchiveCatalogGeneration {
        self.prepared.query.catalog.generation()
    }

    pub const fn available_until(&self) -> DateTime<Utc> {
        self.prepared.query.available_until
    }

    pub const fn artifact_read_bytes(&self) -> usize {
        self.prepared.projection.artifact_bytes
    }

    /// Canonical catalog and pin bytes at capture, before read reservations.
    pub const fn captured_input_bytes(&self) -> usize {
        self.prepared.query.inputs.used()
    }

    pub const fn retained_frame_bytes(&self) -> usize {
        self.prepared.projection.frame_bytes
    }

    /// Encoded row array for the entire result, including JSON punctuation.
    pub const fn result_bytes(&self) -> usize {
        if self.prepared.projection.rows.is_empty() {
            2
        } else {
            self.prepared.projection.result.used()
        }
    }

    pub fn examined(&self) -> usize {
        self.prepared.query.pins.len()
    }
}
