use super::*;
use crate::artifacts::DestinationId;
use crate::{HistoryArchiveCopyHistory, HistoryArchiveDescriptor, StorageErrorKind};
use chrono::{DateTime, Duration};
use rstest::rstest;
use serde_json::json;

fn source() -> ArtifactReference {
    ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [7; 32])
}

fn member(
    resource: ResourceIdentity,
    location: ArtifactReference,
    deps: Vec<VersionIdentity>,
) -> HistoryArchiveDescriptor {
    let target = StorageRecordIdentity::new(resource, VersionIdentity::generate());
    let from = DateTime::from_timestamp(1700000000, 0).unwrap();
    serde_json::from_value(json!({
        "identity": target, "valid_from": from, "valid_to": from + Duration::seconds(1),
        "payload_digest": vec![19; 32], "dependencies": deps, "format_version": 1,
        "location": location,
    }))
    .unwrap()
}

fn review(
    catalog: &HistoryArchiveCatalog,
    targets: &HistoryArchiveRewriteTargets,
) -> HistoryArchiveRewriteInventory {
    let fence = ApplicationFence::new(Uuid::from_u128(1), 0).unwrap();
    let mut scan = targets.begin_inventory(fence);
    while let Some(target) = scan.next_target() {
        scan.record(HistoryArchiveCopyHistory::from_locations(target, fence, catalog, []).unwrap())
            .unwrap();
    }
    scan.finish().unwrap()
}

fn decide(
    catalog: &HistoryArchiveCatalog,
    targets: &HistoryArchiveRewriteTargets,
) -> ArchiveErasureDecision {
    let snapshot = review(catalog, targets);
    let fingerprint = snapshot.fingerprint();
    let mut frames = BTreeMap::new();
    for descriptor in catalog.versions() {
        *frames
            .entry(descriptor.location().clone())
            .or_insert(0_usize) += 1;
    }
    let frames = frames
        .into_iter()
        .map(|(location, count)| (location, NonZeroUsize::new(count).unwrap()))
        .collect();
    ArchiveErasureDecision::from_inventory(
        targets,
        ApplicationFence::new(Uuid::from_u128(1), 0).unwrap(),
        ArchiveErasureInspection::new(fingerprint, frames).unwrap(),
        snapshot,
    )
    .unwrap()
}

#[rstest]
#[case::missing(false, false)]
#[case::substituted(false, true)]
#[case::extra(true, true)]
#[case::exact(true, false)]
fn a_signed_decision_requires_the_same_physical_sources_as_the_inspection(
    #[case] include_source: bool,
    #[case] include_foreign: bool,
) {
    let location = source();
    let resource = ResourceIdentity::generate();
    let selected = member(resource, location.clone(), vec![]);
    let targets = HistoryArchiveRewriteTargets::try_new([selected.identity()]).unwrap();
    let empty = HistoryArchiveCatalog::empty(resource);
    let catalog = empty.publish(empty.generation(), vec![selected]).unwrap();
    let snapshot = review(&catalog, &targets);
    let mut frames = BTreeMap::new();
    if include_source {
        frames.insert(location, NonZeroUsize::MIN);
    }
    if include_foreign {
        frames.insert(source(), NonZeroUsize::MIN);
    }
    let inspected = ArchiveErasureInspection::new(snapshot.fingerprint(), frames).unwrap();
    let fence = ApplicationFence::new(Uuid::from_u128(1), 0).unwrap();
    assert_eq!(
        ArchiveErasureDecision::from_inventory(&targets, fence, inspected, snapshot).is_ok(),
        include_source && !include_foreign
    );
}

#[rstest]
#[case::intact("intact", true)]
#[case::missing_copy("copy", false)]
#[case::outside_membership("target", false)]
#[case::unverified_removal("removed", false)]
#[case::fewer_physical_frames_than_selected("frames", false)]
#[case::missing_physical_frame_evidence("missing_frames", false)]
#[case::invalid_creation_commitment("owner", false)]
#[case::older_format("format", false)]
fn restored_archive_authority_requires_exact_pending_physical_obligations(
    #[case] mutation: &str,
    #[case] valid: bool,
) {
    let resource = ResourceIdentity::generate();
    let reference = source();
    let first = member(resource, reference.clone(), vec![]);
    let second = member(resource, reference, vec![]);
    let targets =
        HistoryArchiveRewriteTargets::try_new([first.identity(), second.identity()]).unwrap();
    let empty = HistoryArchiveCatalog::empty(resource);
    let catalog = empty
        .publish(empty.generation(), vec![first, second])
        .unwrap();
    let decision = decide(&catalog, &targets);
    let copy = *decision.copies().keys().next().unwrap();
    assert_eq!(decision.copies().len(), 1);
    let state = DeletionControlState::empty(Uuid::new_v4(), Uuid::new_v4()).unwrap();
    let intent = Uuid::new_v4();
    let change = state.record_archive_erasure(intent, decision).unwrap();
    assert!(
        change
            .next()
            .record_copy(intent, copy, DeletionCopyState::Removed)
            .is_err()
    );
    let mut image = serde_json::to_value(change.next()).unwrap();
    let row = &mut image["intents"][intent.to_string()];
    match mutation {
        "intact" => (),
        "copy" => row["subject"]["decision"]["copies"] = json!({}),
        "target" => {
            row["subject"]["decision"]["copies"][copy.to_string()]["versions"] =
                json!([VersionIdentity::generate()])
        }
        "removed" => row["copies"][copy.to_string()] = json!("removed"),
        "frames" => {
            row["subject"]["decision"]["copies"][copy.to_string()]["physical_frames"] = json!(1)
        }
        "missing_frames" => {
            row["subject"]["decision"]["copies"][copy.to_string()]
                .as_object_mut()
                .unwrap()
                .remove("physical_frames");
        }
        "owner" => {
            row["subject"]["decision"]["copies"][copy.to_string()]["creation_intent_digest"] =
                json!(vec![0_u8; 32])
        }
        "format" => image["format"] = json!(3),
        _ => unreachable!(),
    }
    let decoded = DeletionControlState::decode(&serde_json::to_vec(&image).unwrap());
    assert_eq!(decoded.is_ok(), valid);
    if let Ok(state) = decoded {
        assert!(state.covers(change.next()));
    }
}

#[rstest]
#[case::independent(false, false)]
#[case::new_location(true, false)]
#[case::survivor_dependency(false, true)]
fn protected_catalog_withdrawal_checks_current_members_and_surviving_dependencies(
    #[case] relocated: bool,
    #[case] dependency: bool,
) {
    let resource = ResourceIdentity::generate();
    let reference = source();
    let selected = member(resource, reference.clone(), vec![]);
    let version = selected.identity().version();
    let survivor = member(
        resource,
        reference,
        if dependency { vec![version] } else { vec![] },
    );
    let targets = HistoryArchiveRewriteTargets::try_new([selected.identity()]).unwrap();
    let empty = HistoryArchiveCatalog::empty(resource);
    let original = empty
        .publish(empty.generation(), vec![selected.clone(), survivor.clone()])
        .unwrap();
    let decision = decide(&original, &targets);
    let current = if relocated {
        let mut raw = serde_json::to_value(selected).unwrap();
        raw["location"] = serde_json::to_value(source()).unwrap();
        original
            .publish(
                original.generation(),
                vec![serde_json::from_value(raw).unwrap()],
            )
            .unwrap()
    } else {
        original
    };
    let result = decision.withdraw_from(&current);
    if relocated || dependency {
        assert!(matches!(result, Err(error) if error.kind() == StorageErrorKind::Conflict));
    } else {
        let change = result.unwrap().unwrap();
        assert_eq!(change.catalog().versions(), std::slice::from_ref(&survivor));
        assert_eq!(change.displaced().len(), 1);
        assert!(decision.withdraw_from(change.catalog()).unwrap().is_none());
    }
}

#[test]
fn reapplying_a_restored_catalog_preserves_the_original_withdrawal_receipt() {
    let resource = ResourceIdentity::generate();
    let selected = member(resource, source(), vec![]);
    let targets = HistoryArchiveRewriteTargets::try_new([selected.identity()]).unwrap();
    let catalog = HistoryArchiveCatalog::empty(resource);
    let catalog = catalog
        .publish(catalog.generation(), vec![selected])
        .unwrap();
    let state = DeletionControlState::empty(Uuid::new_v4(), Uuid::new_v4()).unwrap();
    let id = Uuid::new_v4();
    let prepared = state
        .record_archive_erasure(id, decide(&catalog, &targets))
        .unwrap();
    let apply = |state: &DeletionControlState, mark: char, time| {
        let fence = ApplicationFence::new(Uuid::new_v4(), state.revision()).unwrap();
        ArchiveCatalogWithdrawal::new(
            state.clone(),
            id,
            DeletionCheckpointIdentity::new(mark.to_string().repeat(64)).unwrap(),
            fence,
        )
        .unwrap()
        .record_outcome(1, DateTime::from_timestamp(time, 0).unwrap())
        .unwrap()
    };
    let first = apply(prepared.next(), 'a', 1700000000);
    let restored = DeletionControlState::decode(&first.state().encode().unwrap()).unwrap();
    let replay = apply(&restored, 'b', 1700000050);
    assert_eq!(replay.withdrawn_this_attempt(), 1);
    assert_eq!(replay.state(), first.state());
    let mut older = serde_json::to_value(&restored).unwrap();
    older["intents"][id.to_string()]
        .as_object_mut()
        .unwrap()
        .remove("catalog_withdrawal");
    let missing: DeletionControlState = serde_json::from_value(older).unwrap();
    assert!(!missing.covers(&restored));
}
