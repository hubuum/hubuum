//! Private collection windows. Only a freshly authorized page can expose
//! a projection. No window or cursor can be submitted as a point task.
mod checkpoint;
mod projection;
use super::*;
use crate::permissions::PrincipalRef;
use crate::services::history::segments::SegmentTimelineBudget;
pub use checkpoint::TimelineReceipt;
use hubuum_budget::ByteBudget;
use hubuum_storage_core::HistoryArchiveTimelineSources;
use hubuum_storage_core::{
    HISTORY_ARCHIVE_BATCH_BYTES, HISTORY_ARCHIVE_BATCH_ROWS, HISTORY_ARCHIVE_CAPTURE_BYTES,
    HISTORY_ARCHIVE_CATALOG_BYTES, HISTORY_ARCHIVE_MAX_VERSIONS, HISTORY_ARCHIVE_READ_BYTES,
    HistoryArchiveCatalog, HistoryArchiveCatalogWindow, HistoryArchiveCoverageState as Coverage,
    HistoryArchiveTimelineCheck, history_archive_encoded_size,
};
use projection::Projection;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    num::NonZeroUsize,
    ops::Range,
    sync::atomic::{AtomicBool, Ordering},
};

/// An exact, case-sensitive comparison against the historical collection name.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum TimelinePredicate {
    All,
    NameEquals(String),
}

impl TimelinePredicate {
    fn matches(&self, name: &str) -> bool {
        match self {
            Self::All => true,
            Self::NameEquals(expected) => name == expected,
        }
    }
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

struct Access {
    id: Uuid,
    principal: PrincipalIdentity,
    collection: CollectionId,
    window: HistoryArchiveCatalogWindow,
    predicate: TimelinePredicate,
    available_until: DateTime<Utc>,
    owner: HistoryArchiveExecutionOwner,
    storage: StorageHandle,
    inputs: ByteBudget,
    cancel: TimelineCancellation,
}

struct Captures {
    catalog: HistoryArchiveCatalog,
    pins: Vec<Pin>,
}

pub struct HistoryArchiveTimeline {
    access: Access,
    readers: HistoryArchiveReaders,
    captures: Captures,
}

enum Sources {
    Direct(Captures),
    Saved(HistoryArchiveTimelineSources),
}

#[derive(Clone, Copy)]
enum Evidence<'a> {
    Direct(&'a Captures),
    Saved(&'a HistoryArchiveTimelineSources),
}

impl Sources {
    fn evidence(&self) -> Evidence<'_> {
        match self {
            Self::Direct(captures) => Evidence::Direct(captures),
            Self::Saved(sources) => Evidence::Saved(sources),
        }
    }
    fn catalog(&self) -> &HistoryArchiveCatalog {
        match self {
            Self::Direct(captures) => &captures.catalog,
            Self::Saved(sources) => sources.catalog(),
        }
    }
    fn len(&self) -> usize {
        match self {
            Self::Direct(captures) => captures.pins.len(),
            Self::Saved(sources) => sources.pins().len(),
        }
    }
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
                    access: Access {
                        id: Uuid::new_v4(),
                        principal,
                        collection,
                        window,
                        predicate,
                        available_until,
                        owner,
                        storage,
                        inputs,
                        cancel: TimelineCancellation::default(),
                    },
                    readers: context.history_archive_readers().clone(),
                    captures: Captures {
                        catalog,
                        pins: Vec::new(),
                    },
                };
                let admission = query.pin_window(context, subject, scopes).await;
                // A size refusal also describes the window. Authorize its
                // already-captured prefix before disclosing that outcome.
                if admission.is_ok()
                    || (!query.captures.pins.is_empty()
                        && matches!(admission, Err(ApiError::PayloadTooLarge(_))))
                {
                    query
                        .access
                        .authorize(Evidence::Direct(&query.captures), context, subject, scopes)
                        .await?;
                }
                admission?;
                Ok(query)
            })
            .await
    }

    pub fn cancellation(&self) -> TimelineCancellation {
        self.access.cancel.clone()
    }

    // Each as-of capture either advances to a proven boundary or leaves
    // the rest of that gap uncovered. A point with no row cannot establish
    // the absence of history over an interval, even before creation.
    async fn pin_window<S: AuthzSubject + ?Sized>(
        &mut self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
    ) -> Result<(), ApiError> {
        let plan = self.access.window.plan(&self.captures.catalog)?;
        let interval = self.access.window.interval();
        let mut next = interval.start;
        let mut members = plan.members().iter().copied().peekable();
        let mut candidates = 0;
        while next < interval.end {
            self.access.check_live()?;
            if self.captures.pins.len() == HISTORY_ARCHIVE_BATCH_ROWS
                || self.access.inputs.remaining() < HISTORY_ARCHIVE_CAPTURE_BYTES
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
                self.access.window.resource(),
                point,
            );
            let request = HistoryArchiveCaptureRequest::new(
                self.access.principal,
                selection,
                plan.generation(),
                self.access.available_until,
            )
            .for_retained_read();
            let capture = capture_read_point(
                context,
                subject,
                scopes,
                self.access.collection,
                request,
                self.access.owner.permit(),
            )
            .await?
            .ok_or_else(over_budget)?;
            let bytes = history_archive_encoded_size(&capture, HISTORY_ARCHIVE_CAPTURE_BYTES)?;
            self.access
                .inputs
                .consume(bytes)
                .map_err(|_| over_budget())?;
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
            self.access.available_until =
                self.access.available_until.min(capture.available_until());
            self.captures.pins.push(Pin {
                capture,
                interval: next..end,
            });
            next = end;
        }
        Ok(())
    }

    pub async fn execute<S: AuthzSubject + ?Sized>(
        self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
    ) -> Result<PreparedTimeline, ApiError> {
        let storage = self.access.storage.clone();
        let scope = self
            .access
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
                    self.access
                        .authorize(
                            Evidence::Direct(&self.captures),
                            &context,
                            &subject,
                            scopes.as_ref(),
                        )
                        .await?;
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
        let mut projection = Projection::new(&self.captures.pins);
        if projection.omissions.is_empty() {
            let mut limit = self.access.inputs.remaining();
            // Debit each independent archive pin before any block is read.
            // One shared scan is capped at the smallest reserved attempt.
            for index in 0..self.captures.pins.len() {
                self.access.check_live()?;
                let pin = &mut self.captures.pins[index];
                if !pin.capture.can_read_retained(Utc::now()) {
                    continue;
                }
                let bytes = pin.capture.read_attempt_bytes();
                limit = limit.min(bytes);
                let reserved = self
                    .access
                    .storage
                    .reserve_history_archive_read(
                        pin.capture.id(),
                        self.access.principal,
                        bytes as u64,
                        self.access.owner.permit(),
                    )
                    .await?;
                pin.capture.reserve(bytes as u64, Utc::now())?;
                if pin.capture != reserved {
                    return Err(stale());
                }
            }
            self.access.check_live()?;
            let mut budget = SegmentTimelineBudget::with_read_limit(limit);
            let plan = self.access.window.plan(&self.captures.catalog)?;
            let verified = self
                .readers
                .read_catalog_window_checked(
                    &plan,
                    &mut budget,
                    || {
                        self.access.check_live().map_err(|_| {
                            ArtifactError::Conflict("Archive timeline is no longer live".into())
                        })
                    },
                    |_| Ok(true),
                )
                .await;
            self.access.check_live()?;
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
                    projection.omit(self.access.window.interval(), reason);
                }
            }
        }
        let cursors = (1..projection.rows.len())
            .map(|_| TimelineCursor(Uuid::new_v4()))
            .collect();
        Ok(PreparedTimeline {
            access: self.access,
            sources: Sources::Direct(self.captures),
            projection,
            cursors,
            ready_at: Utc::now(),
        })
    }
}

impl Access {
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

    // Authorize every observed name, including rows later filtered out.
    // Never hold a storage transaction while calling a policy backend.
    async fn check<'a, S: AuthzSubject + ?Sized>(
        &'a self,
        sources: Evidence<'a>,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
    ) -> Result<HistoryArchiveTimelineCheck<'a>, ApiError> {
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
        let pins: Vec<_> = match sources {
            Evidence::Direct(captures) => captures.pins.iter().map(|pin| &pin.capture).collect(),
            Evidence::Saved(saved) => saved.pins().iter().collect(),
        };
        for pin in &pins {
            if let Some(facts) = pin.authorization() {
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
        let policy = context.permission_snapshot();
        path::authorize_collections(policy.as_ref(), &reader, scopes, resources).await?;
        self.check_live()?;

        // Bind the exact actor, group set and names evaluated above to one
        // snapshot of all pins. No policy I/O may hold that snapshot open.
        let admin = policy.local_admin_membership(id)?;
        Ok(match sources {
            Evidence::Direct(captures) => HistoryArchiveTimelineCheck::new(
                pins,
                &captures.catalog,
                actor,
                admin,
                self.collection,
                current,
                self.owner.permit(),
            )?,
            Evidence::Saved(saved) => saved.check(actor, admin, current, self.owner.permit())?,
        })
    }

    async fn authorize<S: AuthzSubject + ?Sized>(
        &self,
        sources: Evidence<'_>,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
    ) -> Result<(), ApiError> {
        let check = self.check(sources, context, subject, scopes).await?;
        let decision = self.storage.validate_history_archive_timeline(&check).await;
        self.check_live()?;
        decision?;
        check.validate_time(Utc::now())?;
        Ok(())
    }
}

/// Only a server-issued token names a nonterminal boundary of one result.
/// The offset is never taken from untrusted input.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TimelineCursor(Uuid);

pub struct PreparedTimeline {
    access: Access,
    sources: Sources,
    projection: Projection,
    cursors: Vec<TimelineCursor>,
    ready_at: DateTime<Utc>,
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
        let query = &self.access;
        let scope = query
            .owner
            .permit()
            .reenter_scope(&query.storage.current_execution_scope())?;
        query
            .storage
            .run_in_scope(scope, async {
                query
                    .authorize(self.sources.evidence(), context, subject, scopes)
                    .await?;
                let start = match cursor {
                    None => 0,
                    Some(cursor) => self
                        .cursors
                        .iter()
                        .position(|issued| issued == cursor)
                        .map(|index| index + 1)
                        .ok_or_else(stale)?,
                };
                let count = self.projection.rows.len();
                let end = start.saturating_add(limit.get()).min(count);
                Ok(TimelinePage {
                    prepared: self,
                    range: start..end,
                    next: end
                        .checked_sub(1)
                        .and_then(|index| self.cursors.get(index))
                        .cloned(),
                })
            })
            .await
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
        self.prepared.access.window
    }

    pub const fn request_id(&self) -> Uuid {
        self.prepared.access.id
    }

    pub const fn predicate(&self) -> &TimelinePredicate {
        &self.prepared.access.predicate
    }

    pub fn generation(&self) -> HistoryArchiveCatalogGeneration {
        self.prepared.sources.catalog().generation()
    }

    pub const fn available_until(&self) -> DateTime<Utc> {
        self.prepared.access.available_until
    }

    pub const fn artifact_read_bytes(&self) -> usize {
        self.prepared.projection.artifact_bytes
    }

    /// Canonical catalog and pin bytes at capture, before read reservations.
    pub const fn captured_input_bytes(&self) -> usize {
        self.prepared.access.inputs.used()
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
        self.prepared.sources.len()
    }
}
