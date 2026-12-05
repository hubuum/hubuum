use super::*;
use crate::artifacts::ArtifactRetirementReceipt;
use sha2::{Digest, Sha256};

struct PriorFixture {
    control: DeletionControlState,
    descriptor: HistoryArchiveDescriptor,
    copy: Uuid,
    intent: Uuid,
}

impl PriorFixture {
    const OWNER: [u8; 32] = [9; 32];
    const RESPONSE: [u8; 32] = [11; 32];

    fn new() -> Self {
        let location = source();
        let resource = ResourceIdentity::generate();
        let descriptor = member(resource, location.clone(), vec![]);
        let target = descriptor.identity();
        let targets = HistoryArchiveRewriteTargets::try_new([target]).unwrap();
        let empty = HistoryArchiveCatalog::empty(resource);
        let catalog = empty
            .publish(empty.generation(), vec![descriptor.clone()])
            .unwrap();
        let mut decision = decide(&catalog, &targets);
        let (&copy, source) = decision.copies.iter_mut().next().unwrap();
        source.creation_intent_digest = Some(Self::OWNER);
        let intent = Uuid::new_v4();
        let image = Uuid::new_v4();
        let checkpoint = DeletionCheckpointIdentity::new("a".repeat(64)).unwrap();
        let withdraw = |state: &DeletionControlState| {
            ArchiveCatalogWithdrawal::new(
                state.clone(),
                intent,
                checkpoint.clone(),
                ApplicationFence::new(image, state.revision()).unwrap(),
            )
            .unwrap()
        };
        let state = DeletionControlState::empty(Uuid::new_v4(), Uuid::new_v4()).unwrap();
        let original = state.record_archive_erasure(intent, decision).unwrap();
        // This decision predates the physical removal, so its saved copy has no
        // prior receipt even when decoded after the original operation completes.
        let overlapping = original
            .next()
            .record_archive_erasure(Uuid::new_v4(), decide(&catalog, &targets))
            .unwrap();
        let withdrawn = withdraw(overlapping.next())
            .record_outcome(1, chrono::Utc::now())
            .unwrap();
        let withdrawal = withdraw(withdrawn.state());
        let fence = withdrawal.fence();
        let mut scan = targets.begin_inventory(fence);
        scan.record(
            HistoryArchiveCopyHistory::from_locations(target, fence, &empty, [location]).unwrap(),
        )
        .unwrap();
        let request = ArchiveSegmentRetirementRequest::new(
            withdrawal,
            copy,
            Sha256::digest(Self::RESPONSE).into(),
        )
        .unwrap();
        let ArchiveSegmentRetirementPlan::Authorize(approved) =
            request.plan(scan.finish().unwrap()).unwrap()
        else {
            panic!("unused original")
        };
        let control = approved
            .record_archive_segment_removal(
                intent,
                copy,
                Self::RESPONSE,
                checkpoint,
                chrono::Utc::now(),
            )
            .unwrap()
            .next()
            .clone();
        Self {
            control,
            descriptor,
            copy,
            intent,
        }
    }

    fn receipt(&self) -> ArtifactRetirementReceipt {
        ArtifactRetirementReceipt::from_provider(
            self.descriptor.location().clone(),
            Self::OWNER,
            *self.copy.as_bytes(),
            Self::RESPONSE,
        )
    }

    fn conflicting_manifest(&self) -> ArtifactReference {
        ArtifactReference::from_catalog(self.descriptor.location().identity().clone(), [14; 32])
    }

    fn subsequent_catalog(
        &self,
        reference: ArtifactReference,
    ) -> (HistoryArchiveCatalog, HistoryArchiveRewriteTargets) {
        let resource = self.descriptor.identity().resource();
        let row = member(resource, reference, vec![]);
        let targets = HistoryArchiveRewriteTargets::try_new([row.identity()]).unwrap();
        let empty = HistoryArchiveCatalog::empty(resource);
        (
            empty.publish(empty.generation(), vec![row]).unwrap(),
            targets,
        )
    }
}

#[test]
fn review_rejects_a_changed_manifest_for_a_retired_archive_identity() {
    let fixture = PriorFixture::new();
    let (catalog, targets) = fixture.subsequent_catalog(fixture.conflicting_manifest());
    assert!(
        review(&catalog, &targets)
            .confirm_manifests(&fixture.control)
            .is_err()
    );
}

#[test]
fn withdrawal_rejects_a_changed_manifest_for_a_retired_archive_identity() {
    let fixture = PriorFixture::new();
    let (catalog, targets) = fixture.subsequent_catalog(fixture.conflicting_manifest());
    let decision = decide(&catalog, &targets);
    assert!(
        fixture
            .control
            .record_archive_erasure(Uuid::new_v4(), decision)
            .is_err()
    );
}

#[test]
fn restore_rejects_a_changed_manifest_for_a_retired_archive_identity() {
    let fixture = PriorFixture::new();
    let (catalog, targets) = fixture.subsequent_catalog(source());
    let decision = decide(&catalog, &targets);
    let copy = *decision.copies().keys().next().unwrap();
    let intent = Uuid::new_v4();
    let change = fixture
        .control
        .record_archive_erasure(intent, decision)
        .unwrap();
    let mut wire = serde_json::to_value(change.next()).unwrap();
    wire["intents"][intent.to_string()]["subject"]["decision"]["copies"][copy.to_string()]["location"] =
        json!(fixture.conflicting_manifest());
    assert!(serde_json::from_value::<DeletionControlState>(wire).is_err());
}

#[rstest]
#[case::valid("valid", true)]
#[case::wrong_manifest("manifest", false)]
#[case::wrong_resource("resource", false)]
#[case::wrong_version("version", false)]
#[case::wrong_owner("owner", false)]
#[case::wrong_operation("operation", false)]
#[case::wrong_issuer("response", false)]
fn earlier_removal_authenticates_exact_membership_and_issuer(
    #[case] change: &str,
    #[case] allowed: bool,
) {
    let fixture = PriorFixture::new();
    let index = fixture.control.completed_archive_removals();
    let original = &index[fixture.descriptor.location()];
    let target = fixture.descriptor.identity();
    let mut reference = fixture.descriptor.location().clone();
    let mut member = target;
    let mut owner = PriorFixture::OWNER;
    let mut operation = *fixture.copy.as_bytes();
    let mut response = PriorFixture::RESPONSE;
    match change {
        "manifest" => {
            reference = ArtifactReference::from_catalog(reference.identity().clone(), [14; 32])
        }
        "resource" => {
            member = StorageRecordIdentity::new(ResourceIdentity::generate(), target.version())
        }
        "version" => {
            member = StorageRecordIdentity::new(target.resource(), VersionIdentity::generate())
        }
        "owner" => owner = [4; 32],
        "operation" => operation = *Uuid::new_v4().as_bytes(),
        "response" => response = [8; 32],
        "valid" => (),
        _ => unreachable!(),
    }
    let readback = ArtifactRetirementReceipt::from_provider(reference, owner, operation, response);
    assert_eq!(original.verify(&readback, &[member]).is_ok(), allowed);
}

#[rstest]
#[case::valid("valid", true)]
#[case::omitted_original("omitted", false)]
#[case::missing_original("intent", false)]
#[case::missing_copy("copy", false)]
#[case::cycle("cycle", false)]
#[case::changed_source("source", false)]
#[case::different_owner("owner", false)]
#[case::changed_membership("frames", false)]
fn decoding_requires_the_original_completed_physical_removal(
    #[case] change: &str,
    #[case] allowed: bool,
) {
    let fixture = PriorFixture::new();
    let target = fixture.descriptor.identity();
    let targets = HistoryArchiveRewriteTargets::try_new([target]).unwrap();
    let fence = ApplicationFence::new(Uuid::new_v4(), fixture.control.revision()).unwrap();
    let empty = HistoryArchiveCatalog::empty(target.resource());
    let mut scan = targets.begin_inventory(fence);
    scan.record(
        HistoryArchiveCopyHistory::from_locations(
            target,
            fence,
            &empty,
            [fixture.descriptor.location().clone()],
        )
        .unwrap(),
    )
    .unwrap();
    let inventory = scan.finish().unwrap();
    let original = fixture.control.completed_archive_removals();
    let verified = original[fixture.descriptor.location()]
        .verify(&fixture.receipt(), &[target])
        .unwrap();
    let inspection =
        ArchiveErasureInspection::new(inventory.fingerprint().clone(), BTreeMap::new())
            .unwrap()
            .with_prior_removal(verified)
            .unwrap();
    let decision =
        ArchiveErasureDecision::from_inventory(&targets, fence, inspection, inventory).unwrap();
    let next_copy = *decision.copies().keys().next().unwrap();
    let id = Uuid::new_v4();
    let next = fixture
        .control
        .record_archive_erasure(id, decision)
        .unwrap();
    let mut wire = serde_json::to_value(next.next()).unwrap();
    let copy = &mut wire["intents"][id.to_string()]["subject"]["decision"]["copies"]
        [next_copy.to_string()];
    match change {
        "omitted" => {
            copy.as_object_mut().unwrap().remove("prior_removal");
        }
        "intent" => copy["prior_removal"]["intent"] = json!(Uuid::new_v4()),
        "copy" => copy["prior_removal"]["copy"] = json!(Uuid::new_v4()),
        "cycle" => copy["prior_removal"] = json!({"intent":id, "copy":next_copy}),
        "owner" => copy["creation_intent_digest"] = json!(vec![44; 32]),
        "frames" => copy["physical_frames"] = json!(2),
        "source" => copy["location"] = json!(source()),
        "valid" => assert_eq!(copy["prior_removal"]["intent"], json!(fixture.intent)),
        _ => unreachable!(),
    }
    assert_eq!(
        serde_json::from_value::<DeletionControlState>(wire).is_ok(),
        allowed
    );
}
