use super::*;
use hubuum_storage_core::{
    HISTORY_ARCHIVE_BATCH_ROWS, HISTORY_ARCHIVE_CAPTURE_BYTES, HISTORY_ARCHIVE_MAX_VERSIONS,
    HistoryArchiveTimelineBatch,
};

struct PlannedPoint<'a> {
    member: Option<&'a HistoryArchiveDescriptor>,
    interval: Range<DateTime<Utc>>,
}

impl<'a> PlannedPoint<'a> {
    // Only exact members have a known end. Include the first as-of lookup,
    // then wait for it before planning anything later.
    fn batch(
        members: &mut &[&'a HistoryArchiveDescriptor],
        remaining: Range<DateTime<Utc>>,
        capacity: usize,
        candidates: &mut usize,
    ) -> Result<Vec<Self>, ApiError> {
        let mut points = Vec::with_capacity(capacity);
        let mut at = remaining.start;
        while points.len() < capacity && at < remaining.end {
            let first = members.first().copied();
            let member = first.filter(|entry| entry.valid_from() <= at);
            let cost = 1 + member.map_or(0, |entry| entry.dependencies().len());
            if *candidates + cost > HISTORY_ARCHIVE_MAX_VERSIONS {
                break;
            }
            *candidates += cost;
            let end = if let Some(entry) = member {
                *members = &members[1..];
                entry.valid_to().min(remaining.end)
            } else {
                first.map_or(remaining.end, HistoryArchiveDescriptor::valid_from)
            };
            points.push(Self {
                member,
                interval: at..end,
            });
            if member.is_none() {
                break;
            }
            at = end;
        }
        if points.is_empty() {
            return Err(over_budget());
        }
        Ok(points)
    }

    fn request(
        &self,
        access: &Access,
        generation: HistoryArchiveCatalogGeneration,
    ) -> HistoryArchiveCaptureRequest {
        let point = match self.member {
            Some(entry) => HistoryArchivePoint::Exact {
                version: entry.identity().version(),
            },
            None => HistoryArchivePoint::AsOf {
                at: self.interval.start,
            },
        };
        let selection = HistoryArchiveSelection::new(
            StorageBackupHistorySection::CollectionHistory,
            access.window.resource(),
            point,
        );
        HistoryArchiveCaptureRequest::new(
            access.principal,
            selection,
            generation,
            access.available_until,
        )
        .for_retained_read()
    }

    // A missing as-of row leaves the rest of that gap uncovered. It cannot
    // prove the absence of history over an interval, even before creation.
    fn pin(
        mut self,
        capture: HistoryArchiveCapture,
        window: &Range<DateTime<Utc>>,
    ) -> Result<Pin, ApiError> {
        if capture.coverage(Utc::now()) == Coverage::Complete {
            if capture.archive() != self.member {
                return Err(stale());
            }
            if self.member.is_none()
                && let Some(hot) = capture.hot()
            {
                let from = hot.valid_from().max(window.start);
                let until = hot.valid_to().unwrap_or(window.end).min(window.end);
                if from != self.interval.start || until > self.interval.end {
                    return Err(stale());
                }
                self.interval.end = until;
            }
        }
        if self.interval.is_empty() {
            return Err(stale());
        }
        Ok(Pin {
            capture,
            interval: self.interval,
        })
    }
}

impl HistoryArchiveTimeline {
    pub(super) async fn pin_window<S: AuthzSubject + ?Sized>(
        &mut self,
        context: &AppContext,
        subject: &S,
        scopes: Option<&TokenScope>,
    ) -> Result<(), ApiError> {
        let plan = self.access.window.plan(&self.captures.catalog)?;
        let interval = self.access.window.interval();
        let mut next = interval.start;
        let mut members = plan.members();
        let mut candidates = 0;
        while next < interval.end {
            self.access.check_live()?;
            let capacity = HistoryArchiveTimelineBatch::MAX_POINTS
                .min(HISTORY_ARCHIVE_BATCH_ROWS - self.captures.pins.len())
                .min(self.access.inputs.remaining() / HISTORY_ARCHIVE_CAPTURE_BYTES);
            let points =
                PlannedPoint::batch(&mut members, next..interval.end, capacity, &mut candidates)?;
            let requests: Vec<_> = points
                .iter()
                .map(|point| point.request(&self.access, plan.generation()))
                .collect();
            let permit = self.access.owner.permit();
            let batch = HistoryArchiveTimelineBatch::new(&requests, permit)?;
            let (pins, refusal) = self
                .access
                .storage
                .capture_history_archive_timeline_batch(batch)
                .await
                .map_err(capture_error)?
                .into_parts();
            let accepted = pins.len();
            if accepted > points.len() || (refusal.is_none() && accepted != points.len()) {
                return Err(stale());
            }
            for (capture, point) in pins.into_iter().zip(points) {
                self.access.check_live()?;
                let bytes = history_archive_encoded_size(&capture, HISTORY_ARCHIVE_CAPTURE_BYTES)?;
                self.access
                    .inputs
                    .consume(bytes)
                    .map_err(|_| over_budget())?;
                let pin = point.pin(capture, &interval)?;
                next = pin.interval.end;
                self.access.available_until = self
                    .access
                    .available_until
                    .min(pin.capture.available_until());
                self.captures.pins.push(pin);
            }
            if let Some(evidence) = refusal {
                authorize_capture_refusal(
                    context,
                    subject,
                    scopes,
                    self.access.collection,
                    requests.get(accepted).ok_or_else(stale)?,
                    permit,
                    &evidence,
                )
                .await?;
                return Err(over_budget());
            }
        }
        Ok(())
    }
}
