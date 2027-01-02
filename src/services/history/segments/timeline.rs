//! Read one retained segment or the assigned publications of a collection catalog window.

#[cfg(unix)]
use super::{HistorySegment, IndexPolicy, SegmentFormat};
#[cfg(unix)]
use crate::errors::ApiError;
#[cfg(unix)]
use hubuum_storage_core::HistoryArchiveDescriptor;
#[cfg(unix)]
use std::num::NonZeroUsize;

use super::{
    ArtifactError, ArtifactResult, ArtifactStore, BlockCache, ByteBudget, ByteLimit,
    RetainedHistorySegment, SegmentBlockReader, SegmentRecord, SegmentScope,
    StorageBackupHistorySection,
};
use crate::services::history::archive::HistoryArchiveReaders;
use chrono::{DateTime, Utc};
use hubuum_domain::VersionIdentity;
use hubuum_storage_core::{
    HISTORY_ARCHIVE_BATCH_BYTES, HISTORY_ARCHIVE_MAX_VERSIONS, HISTORY_ARCHIVE_READ_BYTES,
    HistoryArchiveCatalogGeneration, HistoryArchiveCatalogWindow, HistoryArchiveWindowPlan,
};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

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
    pub(in crate::services::history) fn with_read_limit(bytes: usize) -> Self {
        Self {
            reads: ByteLimit::new(bytes.min(HISTORY_ARCHIVE_READ_BYTES as usize)).start(),
            ..Self::default()
        }
    }

    pub fn reads(&mut self) -> &mut ByteBudget {
        &mut self.reads
    }

    pub fn examined(&self) -> usize {
        HISTORY_ARCHIVE_MAX_VERSIONS - self.remaining_candidates
    }

    pub fn retained_bytes(&self) -> usize {
        self.retained.used()
    }

    fn charge_candidates(&mut self, count: usize) -> ArtifactResult<()> {
        self.remaining_candidates =
            self.remaining_candidates
                .checked_sub(count)
                .ok_or_else(|| {
                    ArtifactError::Limit("Archive timeline candidate limit exceeded".into())
                })?;
        Ok(())
    }
}

/// Verified frames belonging to the original catalog assignments. A complete
/// public timeline also needs independent hot-history, authorization and dependency evidence.
pub struct VerifiedCatalogWindow {
    window: HistoryArchiveCatalogWindow,
    generation: HistoryArchiveCatalogGeneration,
    examined_members: usize,
    gaps: Vec<Range<DateTime<Utc>>>,
    dependencies: BTreeSet<VersionIdentity>,
    rows: Vec<SegmentRecord>,
}

impl VerifiedCatalogWindow {
    pub const fn window(&self) -> HistoryArchiveCatalogWindow {
        self.window
    }

    pub const fn generation(&self) -> HistoryArchiveCatalogGeneration {
        self.generation
    }

    pub const fn examined_members(&self) -> usize {
        self.examined_members
    }

    pub fn rows(&self) -> &[SegmentRecord] {
        &self.rows
    }

    pub(in crate::services::history) fn into_rows(self) -> Vec<SegmentRecord> {
        self.rows
    }

    /// Encode the confirmed frames in deterministic chronological order. Reject a
    /// partial or empty projection before staging a replacement artifact.
    #[cfg(unix)]
    pub(in crate::services::history) fn migration_bytes(self) -> ArtifactResult<Vec<u8>> {
        if self.rows.is_empty() || self.rows.len() != self.examined_members {
            return Err(ArtifactError::Conflict(
                "Migration requires every assigned source frame".into(),
            ));
        }
        let scope = SegmentScope::new(
            StorageBackupHistorySection::CollectionHistory,
            self.window.resource(),
        );
        let mut output =
            super::LimitedWriter::new(Vec::new(), ByteLimit::new(HISTORY_ARCHIVE_BATCH_BYTES));
        super::write_segment(
            &mut output,
            &scope,
            self.rows,
            SegmentFormat::CompressedIndex,
            IndexPolicy::Replay,
        )?;
        Ok(output.into_inner())
    }

    pub fn catalog_gaps(&self) -> &[Range<DateTime<Utc>>] {
        &self.gaps
    }

    /// Original dependency identities that still require independent verification,
    /// including dependencies of frames excluded by the predicate.
    pub fn required_dependencies(&self) -> &BTreeSet<VersionIdentity> {
        &self.dependencies
    }
}

impl HistoryArchiveReaders {
    /// Read only the publication named by each descriptor. A displaced frame in
    /// a shared file may still have a valid digest and must not become a second result.
    pub async fn read_catalog_window(
        &self,
        plan: &HistoryArchiveWindowPlan<'_>,
        budget: &mut SegmentTimelineBudget,
        include: impl FnMut(&SegmentRecord) -> ArtifactResult<bool>,
    ) -> ArtifactResult<VerifiedCatalogWindow> {
        self.read_catalog_window_checked(plan, budget, || Ok(()), include)
            .await
    }

    /// Join each issued read before checking liveness for the next provider
    /// call. Check cached frames too, even when no further I/O is needed.
    pub(in crate::services::history) async fn read_catalog_window_checked(
        &self,
        plan: &HistoryArchiveWindowPlan<'_>,
        budget: &mut SegmentTimelineBudget,
        check: impl Fn() -> ArtifactResult<()> + Send + Sync,
        mut include: impl FnMut(&SegmentRecord) -> ArtifactResult<bool>,
    ) -> ArtifactResult<VerifiedCatalogWindow> {
        let members = plan.members();
        budget.charge_candidates(members.len())?;
        let mut locations = BTreeMap::new();
        let mut dependencies = BTreeSet::new();
        for &member in members {
            budget.charge_candidates(member.dependencies().len())?;
            dependencies.extend(member.dependencies());
            locations
                .entry(member.location())
                .or_insert_with(Vec::new)
                .push(member);
        }
        let scope = SegmentScope::new(
            StorageBackupHistorySection::CollectionHistory,
            plan.window().resource(),
        );
        let mut rows = Vec::new();
        for (location, members) in locations {
            let store = self.for_reference(location);
            let opened = RetainedHistorySegment::open_checked(
                store.as_ref(),
                location,
                &mut budget.reads,
                &check,
            )
            .await?;
            let segment = &opened.segment;
            let mut positions = Vec::with_capacity(members.len());
            for member in members {
                segment.require_format_and_scope(member.format_version(), &scope)?;
                let entry = segment
                    .versions
                    .get(&segment.key_width.key(member.identity().version()))
                    .map(|position| &segment.entries[*position])
                    .filter(|entry| {
                        entry.resource == member.identity().resource()
                            && entry.from == member.valid_from()
                            && entry.to == member.valid_to()
                    })
                    .ok_or_else(|| {
                        ArtifactError::Corrupt("Catalogued archive version is missing".into())
                    })?;
                positions.push((entry, member));
            }
            positions.sort_unstable_by_key(|(entry, _)| entry.offset);
            let mut blocks = SegmentBlockReader {
                store: opened.store,
                manifest: &segment.manifest,
                budget: opened.budget,
                cached: opened.boundaries,
                policy: BlockCache::OrderedWindow,
                check: &check,
            };
            for (entry, member) in positions {
                check()?;
                let bytes = blocks
                    .range(u64::from(entry.offset), entry.length as usize)
                    .await?;
                check()?;
                let record = segment.decode_frame(entry, &bytes)?;
                if !member
                    .matches_frame(&record.archive_frame())
                    .unwrap_or(false)
                {
                    return Err(ArtifactError::Corrupt(
                        "Archive frame differs from the catalogued version".into(),
                    ));
                }
                if include(&record)? {
                    charge_retained(&mut budget.retained, entry.length)?;
                    rows.push(record);
                }
            }
        }
        rows.sort_unstable_by_key(|record| record.interval().valid_from());
        Ok(VerifiedCatalogWindow {
            window: plan.window(),
            generation: plan.generation(),
            examined_members: members.len(),
            gaps: plan.gaps(),
            dependencies,
            rows,
        })
    }
}

#[cfg(unix)]
impl HistorySegment {
    /// Authenticate the replacement index and frames against every reviewed member.
    pub(in crate::services::history) async fn migration_replacements<S: ArtifactStore + ?Sized>(
        &self,
        store: &S,
        sources: &HistoryArchiveWindowPlan<'_>,
        budget: &mut ByteBudget,
    ) -> Result<Vec<HistoryArchiveDescriptor>, ApiError> {
        let members = sources.members();
        let count = NonZeroUsize::new(members.len())
            .filter(|count| count.get() == self.record_count())
            .ok_or_else(|| {
                ApiError::Conflict(
                    "Migration replacement membership differs from its source assignments".into(),
                )
            })?;
        let (replacements, _) = self
            .reader
            .verified_relocations(store, members.iter().copied(), None, count, budget)
            .await?;
        if replacements.len() != count.get() {
            return Err(ApiError::PayloadTooLarge(
                "Migration exceeds one catalog publication batch".into(),
            ));
        }
        Ok(replacements)
    }
}

fn charge_retained(retained: &mut ByteBudget, length: u32) -> ArtifactResult<()> {
    retained
        .consume(length as usize)
        .map_err(|_| ArtifactError::Limit("Archive timeline retained-frame limit exceeded".into()))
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
        budget.charge_candidates(candidates.len())?;
        let mut blocks = SegmentBlockReader::sequential(store, &self.manifest, &mut budget.reads);
        let mut records = Vec::new();
        for &position in candidates {
            let entry = &self.entries[position];
            let bytes = blocks
                .range(u64::from(entry.offset), entry.length as usize)
                .await?;
            let record = self.decode_frame(entry, &bytes)?;
            if include(&record)? {
                charge_retained(&mut budget.retained, entry.length)?;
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
