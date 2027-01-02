//! Exercise the real segment encoder with the same limits across diagnostics.
use super::*;

const SINGLE_BLOCK_BYTES: u32 = 256 * 1024;

#[derive(Clone, Copy, Debug)]
pub(crate) enum ArchiveLayout {
    Default,
    DependencyBatch,
    SingleBlock,
}

impl ArchiveLayout {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::DependencyBatch => "dependency_batch",
            Self::SingleBlock => "single_block",
        }
    }

    pub(crate) fn block_bytes(self) -> u32 {
        match self {
            Self::Default => BLOCK_BYTES,
            Self::DependencyBatch => DEPENDENCY_BLOCK_BYTES,
            Self::SingleBlock => SINGLE_BLOCK_BYTES,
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
        let segment = self.try_stage(store, id, scope, records).await.unwrap();
        assert_eq!(segment.proof().manifest().block_bytes(), self.block_bytes());
        if matches!(self, Self::SingleBlock) {
            assert_eq!(segment.proof().manifest().block_count(), 1);
        }
        segment
    }

    async fn try_stage(
        self,
        store: &dyn ArtifactStore,
        id: ArtifactIdentity,
        scope: SegmentScope,
        records: Vec<SegmentRecord>,
    ) -> ArtifactResult<HistorySegment> {
        match self {
            Self::Default => HistorySegment::stage(store, id, scope, records).await,
            Self::DependencyBatch => {
                HistorySegment::stage_dependency_batch(store, id, scope, records).await
            }
            Self::SingleBlock => {
                // Keep the default v3 stream, including its index and both
                // markers, inside one block or fail before publication.
                let limits = ArtifactLimits::builder()
                    .block_bytes(self.block_bytes())
                    .artifact_bytes(u64::from(self.block_bytes()))
                    .blocks(1)
                    .build()?;
                HistorySegment::stage_with_limits(
                    store,
                    id,
                    scope,
                    records,
                    limits,
                    IndexPolicy::Fresh,
                )
                .await
            }
        }
    }
}

#[tokio::test]
async fn single_block_refuses_a_frame_that_leaves_no_room_for_the_index() {
    use super::tests::{record, scope};
    use hubuum_artifacts::{Destination, DestinationId};
    use hubuum_storage_memory::MemoryStorage;

    let store = MemoryStorage::new();
    let destination = Destination::new(DestinationId::generate(), "single-block").unwrap();
    store.register_destination(&destination).await.unwrap();
    let id = ArtifactIdentity::new(destination.id());
    let scope = scope();
    let header = segment_header(&scope, SegmentFormat::CompressedIndex).unwrap();
    let mut row = record(scope.clone(), ResourceIdentity::generate(), 1, 2);
    row.payload = Value::String(String::new());
    let overhead = header.len() + 4 + serde_json::to_vec(&row).unwrap().len();
    row.payload = Value::String("x".repeat(SINGLE_BLOCK_BYTES as usize - overhead));
    let staged = ArchiveLayout::SingleBlock
        .try_stage(&store, id.clone(), scope, vec![row])
        .await;
    assert!(matches!(staged, Err(ArtifactError::Limit(_))));
    assert!(store.block(&id, 0).await.is_err());
    assert!(store.cleanup().await.unwrap() > 0);
}
