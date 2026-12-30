//! Keep catalog, service and rewrite comparisons on the same two real writers.
use super::*;

#[derive(Clone, Copy, Debug)]
pub(crate) enum ArchiveLayout {
    Default,
    DependencyBatch,
}

impl ArchiveLayout {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::DependencyBatch => "dependency_batch",
        }
    }

    pub(crate) fn block_bytes(self) -> u32 {
        match self {
            Self::Default => BLOCK_BYTES,
            Self::DependencyBatch => DEPENDENCY_BLOCK_BYTES,
        }
    }

    /// Pair the previous default encoder with the same records and write limits.
    pub(crate) async fn stage_original(
        store: &dyn ArtifactStore,
        id: ArtifactIdentity,
        scope: SegmentScope,
        records: Vec<SegmentRecord>,
    ) -> HistorySegment {
        HistorySegment::stage_with_limits(
            store,
            id,
            scope,
            records,
            HistorySegment::write_limits().unwrap(),
            IndexPolicy::Replay,
        )
        .await
        .unwrap()
    }

    pub(crate) async fn stage(
        self,
        store: &dyn ArtifactStore,
        id: ArtifactIdentity,
        scope: SegmentScope,
        records: Vec<SegmentRecord>,
    ) -> HistorySegment {
        let segment = match self {
            Self::Default => HistorySegment::stage(store, id, scope, records).await,
            Self::DependencyBatch => {
                HistorySegment::stage_dependency_batch(store, id, scope, records).await
            }
        }
        .unwrap();
        assert_eq!(segment.proof().manifest().block_bytes(), self.block_bytes());
        segment
    }
}
