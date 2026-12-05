//! Scan closed records of one immutable segment in chronological order.

use super::{
    ArtifactError, ArtifactResult, ArtifactStore, ByteBudget, ByteLimit, RetainedHistorySegment,
    SegmentBlockReader, SegmentRecord,
};
use hubuum_storage_core::{
    HISTORY_ARCHIVE_BATCH_BYTES, HISTORY_ARCHIVE_MAX_VERSIONS, HISTORY_ARCHIVE_READ_BYTES,
    HistoryArchiveCatalogWindow,
};

/// Shared physical read, candidate and retained-frame allowances for an archive
/// window. Pass the same value when opening and visiting each pinned segment.
pub struct SegmentTimelineBudget {
    reads: ByteBudget,
    remaining_candidates: usize,
    retained: ByteBudget,
}

impl Default for SegmentTimelineBudget {
    fn default() -> Self {
        Self {
            reads: ByteLimit::new(HISTORY_ARCHIVE_READ_BYTES as usize).start(),
            remaining_candidates: HISTORY_ARCHIVE_MAX_VERSIONS,
            retained: ByteLimit::new(HISTORY_ARCHIVE_BATCH_BYTES).start(),
        }
    }
}

impl SegmentTimelineBudget {
    pub fn reads(&mut self) -> &mut ByteBudget {
        &mut self.reads
    }

    pub fn examined(&self) -> usize {
        HISTORY_ARCHIVE_MAX_VERSIONS - self.remaining_candidates
    }

    pub fn retained_bytes(&self) -> usize {
        self.retained.used()
    }
}

impl RetainedHistorySegment {
    /// Visit one segment's intersecting records, including only rows accepted by
    /// the predicate. Rows in other resources and adjacent intervals are excluded.
    /// A window's caller must independently bind live membership, authorization
    /// and dependencies before it can publish the result.
    pub async fn read_window<S: ArtifactStore + ?Sized>(
        &self,
        store: &S,
        window: HistoryArchiveCatalogWindow,
        budget: &mut SegmentTimelineBudget,
        mut include: impl FnMut(&SegmentRecord) -> ArtifactResult<bool>,
    ) -> ArtifactResult<Vec<SegmentRecord>> {
        let interval = window.interval();
        let positions = self
            .resources
            .get(&window.resource())
            .map_or(&[][..], Vec::as_slice);
        let first = positions.partition_point(|&i| self.entries[i].to <= interval.start);
        let end = positions.partition_point(|&i| self.entries[i].from < interval.end);
        let candidates = &positions[first..end];
        // All selected intervals are nonempty and disjoint within one resource.
        // Charge every candidate before filtering, including later physical retries.
        budget.remaining_candidates = budget
            .remaining_candidates
            .checked_sub(candidates.len())
            .ok_or_else(|| {
                ArtifactError::Limit("Archive timeline candidate limit exceeded".into())
            })?;
        let mut blocks = SegmentBlockReader::sequential(store, &self.manifest, &mut budget.reads);
        let mut records = Vec::new();
        for &position in candidates {
            let entry = &self.entries[position];
            let bytes = blocks
                .range(u64::from(entry.offset), entry.length as usize)
                .await?;
            let record = self.decode_frame(entry, &bytes)?;
            if include(&record)? {
                budget
                    .retained
                    .consume(entry.length as usize)
                    .map_err(|_| {
                        ArtifactError::Limit(
                            "Archive timeline retained-frame limit exceeded".into(),
                        )
                    })?;
                records.push(record);
            }
        }
        Ok(records)
    }
}

#[cfg(test)]
mod tests {
    use crate::services::history::segments::tests::{at, fixture, record, scope};
    use hubuum_domain::ResourceIdentity;
    use rstest::rstest;

    use super::*;

    #[tokio::test]
    async fn a_segment_timeline_retry_charges_previously_filtered_candidates() {
        let scope = scope();
        let resource = ResourceIdentity::generate();
        let (store, segment) = fixture(vec![record(scope.clone(), resource, 0, 1)], scope)
            .await
            .unwrap();
        let window = HistoryArchiveCatalogWindow::new(resource, at(0), at(1)).unwrap();
        let mut budget = SegmentTimelineBudget {
            remaining_candidates: 1,
            ..Default::default()
        };
        let rows = segment
            .reader
            .read_window(&store, window, &mut budget, |_| Ok(false))
            .await
            .unwrap();
        assert!(rows.is_empty());
        assert_eq!(budget.retained_bytes(), 0);
        let result = segment
            .reader
            .read_window(&store, window, &mut budget, |_| {
                panic!("a candidate over budget must be rejected before filtering")
            })
            .await;
        assert!(matches!(result, Err(ArtifactError::Limit(_))));
    }

    #[rstest]
    #[case::candidates(1, usize::MAX, usize::MAX, false)]
    #[case::physical_bytes(2, 0, usize::MAX, false)]
    #[case::retained_frames(2, usize::MAX, 1, true)]
    #[tokio::test]
    async fn a_segment_timeline_limit_fails_the_whole_read(
        #[case] candidates: usize,
        #[case] reads: usize,
        #[case] retained: usize,
        #[case] match_rows: bool,
    ) {
        let scope = scope();
        let resource = ResourceIdentity::generate();
        let (store, segment) = fixture(
            vec![
                record(scope.clone(), resource, 0, 1),
                record(scope.clone(), resource, 1, 2),
            ],
            scope,
        )
        .await
        .unwrap();
        let mut budget = SegmentTimelineBudget {
            reads: ByteLimit::new(reads).start(),
            remaining_candidates: candidates,
            retained: ByteLimit::new(retained).start(),
        };
        let window = HistoryArchiveCatalogWindow::new(resource, at(0), at(2)).unwrap();
        let result = segment
            .reader
            .read_window(&store, window, &mut budget, |_| Ok(match_rows))
            .await;
        assert!(matches!(result, Err(ArtifactError::Limit(_))));
    }
}
