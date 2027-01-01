//! Reconcile the verified chronological frames with primary evidence before
//! testing any historical name. A failed projection never exposes a prefix.
use super::*;
use crate::services::history::segments::SegmentRecord;
use hubuum_storage_core::HISTORY_ARCHIVE_ROW_BYTES;
use std::borrow::Cow;

pub(super) struct Projection {
    pub(super) rows: Vec<HistoryArchiveRow>,
    pub(super) omissions: Vec<TimelineOmission>,
    pub(super) artifact_bytes: usize,
    pub(super) frame_bytes: usize,
    pub(super) result: ByteBudget,
}

impl Projection {
    pub(super) fn new(pins: &[Pin]) -> Self {
        let mut result = ByteLimit::new(HISTORY_ARCHIVE_BATCH_BYTES).start();
        result
            .consume(2)
            .expect("array delimiters fit the result budget");
        let mut projection = Self {
            rows: Vec::new(),
            omissions: Vec::new(),
            artifact_bytes: 0,
            frame_bytes: 0,
            result,
        };
        let now = Utc::now();
        for pin in pins {
            let reason = match pin.capture.coverage(now) {
                Coverage::Complete
                    if pin.capture.hot().is_some() || pin.capture.can_read_retained(now) =>
                {
                    continue;
                }
                Coverage::Complete => Coverage::Unavailable,
                other => other,
            };
            projection.omit(pin.interval.clone(), reason);
        }
        projection
    }

    pub(super) fn omit(&mut self, interval: Range<DateTime<Utc>>, reason: Coverage) {
        self.rows.clear();
        self.omissions.push(TimelineOmission { interval, reason });
    }

    pub(super) fn merge(
        &mut self,
        query: &HistoryArchiveTimeline,
        frames: Vec<SegmentRecord>,
    ) -> Result<(), ApiError> {
        let mut frames = frames.into_iter();
        for pin in &query.pins {
            query.check_live()?;
            let row = if pin.capture.archive().is_some() {
                let frame = frames.next().ok_or_else(stale)?;
                let (interval, dependencies, payload) = frame.into_parts();
                let identity = StorageRecordIdentity::new(interval.resource(), interval.version());
                let resolved = pin.capture.resolve_retained_row(
                    identity,
                    interval.valid_from()..interval.valid_to(),
                    &dependencies,
                    payload,
                );
                let Ok(row) = resolved else {
                    self.omit(pin.interval.clone(), Coverage::Corrupt);
                    return Ok(());
                };
                Cow::Owned(row)
            } else {
                Cow::Borrowed(pin.capture.hot().ok_or_else(stale)?)
            };
            if let TimelinePredicate::NameEquals(name) = &query.predicate
                && row.collection().name() != name
            {
                continue;
            }
            let bytes = history_archive_encoded_size(row.as_ref(), HISTORY_ARCHIVE_ROW_BYTES)?;
            if self
                .result
                .consume(bytes + usize::from(!self.rows.is_empty()))
                .is_err()
            {
                self.omit(query.window.interval(), Coverage::BudgetLimited);
                return Ok(());
            }
            self.rows.push(row.into_owned());
        }
        if frames.next().is_some() {
            return Err(stale());
        }
        Ok(())
    }
}
