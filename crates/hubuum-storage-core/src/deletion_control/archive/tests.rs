mod handoff;
mod prior_removal;
use super::*;
use crate::artifacts::DestinationId;
use crate::{HistoryArchiveCopyHistory, HistoryArchiveDescriptor, StorageErrorKind};
use chrono::{DateTime, Duration};
use rstest::rstest;
use serde_json::json;

fn source() -> ArtifactReference {
    ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [7; 32])
}

#[rstest]
#[case::available("available")]
#[case::catalog_reappeared("catalog")]
#[case::reader_reappeared("reader")]
#[case::source_capture("capture")]
#[case::inventory_lost("missing")]
fn physical_retirement_requires_current_copy_evidence_and_the_original_issuer(
    #[case] condition: &str,
) {
    use sha2::{Digest, Sha256};
    let resource = ResourceIdentity::generate();
    let location = source();
    let descriptor = member(resource, location.clone(), vec![]);
    let target = descriptor.identity();
    let targets = HistoryArchiveRewriteTargets::try_new([target]).unwrap();
    let empty = HistoryArchiveCatalog::empty(resource);
    let catalog = empty.publish(empty.generation(), vec![descriptor]).unwrap();
    let mut decision = decide(&catalog, &targets);
    let (&copy, source) = decision.copies.iter_mut().next().unwrap();
    source.creation_intent_digest = Some([9; 32]);
    let intent = Uuid::new_v4();
    let image = Uuid::new_v4();
    let state = DeletionControlState::empty(Uuid::new_v4(), Uuid::new_v4())
        .unwrap()
        .record_archive_erasure(intent, decision)
        .unwrap()
        .next()
        .clone();
    let checkpoint = DeletionCheckpointIdentity::new("a".repeat(64)).unwrap();
    let withdrawal = |state: &DeletionControlState| {
        ArchiveCatalogWithdrawal::new(
            state.clone(),
            intent,
            checkpoint.clone(),
            ApplicationFence::new(image, state.revision()).unwrap(),
        )
        .unwrap()
    };
    let withdrawn = withdrawal(&state)
        .record_outcome(1, chrono::Utc::now())
        .unwrap();
    let request = withdrawal(withdrawn.state());
    let fence = request.fence();
    let response = [11; 32];
    let request =
        ArchiveSegmentRetirementRequest::new(request, copy, Sha256::digest(response).into())
            .unwrap();
    let current = if condition == "catalog" {
        &catalog
    } else {
        &empty
    };
    let retained = (condition != "missing").then(|| location.clone());
    let mut observed =
        HistoryArchiveCopyHistory::from_locations(target, fence, current, retained).unwrap();
    if condition == "reader" {
        observed = observed
            .with_segment_readers([(Uuid::new_v4(), location.identity().clone())])
            .unwrap();
    } else if condition == "capture" {
        observed = observed.with_source_captures([Uuid::new_v4()]).unwrap();
    }
    let mut scan = targets.begin_inventory(fence);
    scan.record(observed).unwrap();
    let approved = request.plan(scan.finish().unwrap());
    if condition == "capture" {
        assert!(
            matches!(approved, Ok(ArchiveSegmentRetirementPlan::ReclaimExpiredInputs(ids)) if ids.len() == 1)
        );
        assert!(ArchiveSegmentRetirementOutcome::after_input_reclamation(0).is_err());
        return;
    }
    if condition != "available" {
        assert!(approved.is_err());
        return;
    }
    let ArchiveSegmentRetirementPlan::Authorize(approved) = approved.unwrap() else {
        panic!("An unused segment must be authorized");
    };
    assert!(
        approved
            .record_archive_segment_removal(
                intent,
                copy,
                [3; 32],
                checkpoint.clone(),
                chrono::Utc::now()
            )
            .is_err()
    );
    let removal = approved
        .record_archive_segment_removal(
            intent,
            copy,
            response,
            checkpoint.clone(),
            chrono::Utc::now(),
        )
        .unwrap();
    assert_eq!(
        removal.next().intents()[&intent].copies()[&copy],
        DeletionCopyState::Removed
    );
    let recovered = DeletionControlState::decode(&removal.next().encode().unwrap()).unwrap();
    assert!(recovered.covers(&approved));
    assert_eq!(
        &recovered,
        recovered
            .record_archive_segment_removal(intent, copy, response, checkpoint, chrono::Utc::now())
            .unwrap()
            .next()
    );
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
#[case::original("original", true)]
#[case::another_window_with_same_members("window", false)]
#[case::another_application("fence", false)]
#[case::another_catalog_generation("generation", false)]
#[case::different_fingerprint("fingerprint", false)]
fn recovered_window_decision_authenticates_its_original_selector(
    #[case] field: &str,
    #[case] valid: bool,
) {
    use crate::HistoryArchiveCatalogWindow;
    let resource = ResourceIdentity::generate();
    let location = source();
    let descriptor = member(resource, location.clone(), vec![]);
    let targets = HistoryArchiveRewriteTargets::try_new([descriptor.identity()]).unwrap();
    let window =
        HistoryArchiveCatalogWindow::new(resource, descriptor.valid_from(), descriptor.valid_to())
            .unwrap();
    let empty = HistoryArchiveCatalog::empty(resource);
    let catalog = empty.publish(empty.generation(), vec![descriptor]).unwrap();
    let fence = ApplicationFence::new(Uuid::from_u128(1), 0).unwrap();
    let snapshot = review(&catalog, &targets);
    let inspected = ArchiveErasureInspection::new(
        snapshot.fingerprint(),
        BTreeMap::from([(location, NonZeroUsize::MIN)]),
    )
    .unwrap()
    .with_window(&window.review(&catalog, fence).unwrap());
    let decision =
        ArchiveErasureDecision::from_inventory(&targets, fence, inspected, snapshot).unwrap();
    let mut saved = serde_json::to_value(decision).unwrap();
    match field {
        "original" => (),
        "window" => saved["window"]["window"]["from"] = json!("2020-01-01T00:00:00Z"),
        "fence" => saved["window"]["fence"]["incarnation"] = json!(Uuid::new_v4()),
        "generation" => saved["window"]["generation"] = json!(99),
        "fingerprint" => {
            saved["window"]["fingerprint"] = json!("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
        }
        _ => unreachable!(),
    }
    assert_eq!(
        serde_json::from_value::<ArchiveErasureDecision>(saved).is_ok(),
        valid
    );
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
#[case::original("original", true)]
#[case::omitted_from_scope("scope", false)]
#[case::omitted_from_ledger("ledger", false)]
#[case::claimed_removed("removed", false)]
#[case::aliases_segment("alias", false)]
fn restored_declared_copy_requires_its_original_unresolved_obligation(
    #[case] mutation: &str,
    #[case] valid: bool,
) {
    use crate::{DeclaredArchiveCopy, DeclaredArchiveCopyKind};
    let resource = ResourceIdentity::generate();
    let empty = HistoryArchiveCatalog::empty(resource);
    let descriptor = member(resource, source(), vec![]);
    let targets = HistoryArchiveRewriteTargets::try_new([descriptor.identity()]).unwrap();
    let catalog = empty.publish(empty.generation(), vec![descriptor]).unwrap();
    let mut decision = decide(&catalog, &targets);
    let segment = *decision.copies().keys().next().unwrap();
    let backup = Uuid::new_v4();
    decision.declared_copies = DeclaredArchiveCopies::try_from(vec![
        DeclaredArchiveCopy::new(backup, DeclaredArchiveCopyKind::Backup).unwrap(),
    ])
    .unwrap();
    let intent = Uuid::new_v4();
    let state = DeletionControlState::empty(Uuid::new_v4(), Uuid::new_v4())
        .unwrap()
        .record_archive_erasure(intent, decision)
        .unwrap()
        .next()
        .clone();
    let mut image = serde_json::to_value(&state).unwrap();
    let row = &mut image["intents"][intent.to_string()];
    match mutation {
        "original" => (),
        "scope" => {
            row["subject"]["decision"]
                .as_object_mut()
                .unwrap()
                .remove("declared_copies");
        }
        "ledger" => {
            row["copies"]
                .as_object_mut()
                .unwrap()
                .remove(&backup.to_string());
        }
        "removed" => row["copies"][backup.to_string()] = json!("removed"),
        "alias" => row["subject"]["decision"]["declared_copies"][0]["id"] = json!(segment),
        _ => unreachable!(),
    }
    let decoded = DeletionControlState::decode(&serde_json::to_vec(&image).unwrap());
    assert_eq!(decoded.is_ok(), valid);
    if let Ok(recovered) = decoded {
        assert!(recovered.covers(&state));
        assert_eq!(
            recovered.intents()[&intent].effective_copy_state(backup),
            Some(DeletionCopyState::Blocked)
        );
        assert!(
            recovered
                .record_copy(intent, backup, DeletionCopyState::Removed)
                .is_err()
        );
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

#[rstest]
#[case::same_decision("original", true)]
#[case::new_provider("destination", false)]
#[case::original_object("alias", false)]
#[case::different_selection("commitment", false)]
#[case::whole_source("whole", false)]
#[case::missing_survivor("versions", false)]
#[case::target_as_survivor("target", false)]
#[case::missing_producer("empty", false)]
fn protected_survivor_attempt_requires_the_original_mixed_source(
    #[case] change: &str,
    #[case] valid: bool,
) {
    let location = source();
    let resource = ResourceIdentity::generate();
    let first = member(resource, location.clone(), vec![]);
    let second = member(resource, location.clone(), vec![]);
    let targets = HistoryArchiveRewriteTargets::try_new([first.identity()]).unwrap();
    let survivor = second.identity().version();
    let empty = HistoryArchiveCatalog::empty(resource);
    let catalog = empty
        .publish(empty.generation(), vec![first, second])
        .unwrap();
    let decision = decide(&catalog, &targets);
    let (&id, copy) = decision.copies.iter().next().unwrap();
    let replacement = ArtifactIdentity::new(location.identity().destination());
    let commitment = targets.source_rewrite_commitment(location.manifest_digest(), copy.versions());
    let attempt =
        ArchiveSurvivorAttempt::new(replacement, commitment, vec![1, 2, 3], [survivor].into())
            .unwrap();
    let mut encoded = serde_json::to_value(&decision).unwrap();
    let copy = &mut encoded["copies"][id.to_string()];
    copy["survivor_attempt"] = json!(attempt);
    match change {
        "original" => (),
        "versions" => copy["survivor_attempt"]["versions"] = json!([]),
        "target" => {
            copy["survivor_attempt"]["versions"] =
                json!(targets.versions().keys().collect::<Vec<_>>())
        }
        "destination" => copy["survivor_attempt"]["replacement"] = json!(source().identity()),
        "alias" => copy["survivor_attempt"]["replacement"] = json!(location.identity()),
        "commitment" => copy["survivor_attempt"]["commitment"] = json!(vec![1u8; 32]),
        "whole" => copy["physical_frames"] = json!(1),
        "empty" => copy["survivor_attempt"]["encoded"] = json!([]),
        _ => unreachable!(),
    }
    assert_eq!(
        serde_json::from_value::<ArchiveErasureDecision>(encoded).is_ok(),
        valid
    );
}

#[rstest]
#[case::unrelated("unrelated", true)]
#[case::another_version_erasure("version", false)]
#[case::another_resource_erasure("resource", false)]
#[case::dependency_under_erasure("dependency", false)]
#[case::another_archive_erasure("archive", false)]
fn publishing_survivors_honors_independent_erasures(#[case] scope: &str, #[case] permitted: bool) {
    let resource = ResourceIdentity::generate();
    let selected = member(resource, source(), vec![]);
    let survivor = member(resource, source(), vec![]);
    let dependency = VersionIdentity::generate();
    let targets = HistoryArchiveRewriteTargets::try_new([selected.identity()]).unwrap();
    let empty = HistoryArchiveCatalog::empty(resource);
    let first = empty.publish(empty.generation(), vec![selected]).unwrap();
    let intent = Uuid::new_v4();
    let state = DeletionControlState::empty(Uuid::new_v4(), Uuid::new_v4())
        .unwrap()
        .record_archive_erasure(intent, decide(&first, &targets))
        .unwrap()
        .next()
        .clone();
    let change = if scope == "archive" {
        let other = empty
            .publish(empty.generation(), vec![survivor.clone()])
            .unwrap();
        state.record_archive_erasure(
            Uuid::new_v4(),
            decide(
                &other,
                &HistoryArchiveRewriteTargets::try_new([survivor.identity()]).unwrap(),
            ),
        )
    } else {
        let subject = match scope {
            "version" => DeletionSubject::Version {
                identity: survivor.identity().version(),
            },
            "resource" => DeletionSubject::Resource {
                family: crate::StorageIdentityResourceKind::Collection,
                identity: resource,
            },
            "dependency" => DeletionSubject::Version {
                identity: dependency,
            },
            "unrelated" => DeletionSubject::Version {
                identity: VersionIdentity::generate(),
            },
            _ => unreachable!(),
        };
        state.record_intent(Uuid::new_v4(), subject, vec![Uuid::new_v4()])
    }
    .unwrap();
    let restrictions = change.next().archive_survivor_restrictions(intent).unwrap();
    assert_eq!(
        restrictions.permits(survivor.identity(), &[dependency]),
        permitted
    );
}
