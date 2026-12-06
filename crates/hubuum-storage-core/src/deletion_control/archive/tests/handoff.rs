//! A verified replacement can only displace current, immutable survivor descriptors.
use super::*;
use crate::HISTORY_ARCHIVE_BATCH_ROWS;
use crate::artifacts::{ArtifactLimits, ArtifactPublicationReceipt, ManifestBuilder};
use sha2::{Digest, Sha256};

struct HandoffFixture {
    handoff: ArchiveSurvivorHandoff,
    catalog: HistoryArchiveCatalog,
    reference: ArtifactReference,
    receipt: ArtifactPublicationReceipt,
    copy: Uuid,
}

impl HandoffFixture {
    fn new(survivors: usize) -> Self {
        let original = source();
        let resource = ResourceIdentity::generate();
        let selected = member(resource, original.clone(), vec![]);
        let targets = HistoryArchiveRewriteTargets::try_new([selected.identity()]).unwrap();
        let members: Vec<_> = (0..survivors)
            .map(|_| member(resource, original.clone(), vec![]))
            .collect();
        let mut reviewed = HistoryArchiveCatalog::empty(resource);
        reviewed = reviewed
            .publish(reviewed.generation(), vec![selected])
            .unwrap();
        for batch in members.chunks(HISTORY_ARCHIVE_BATCH_ROWS) {
            reviewed = reviewed
                .publish(reviewed.generation(), batch.to_vec())
                .unwrap();
        }
        let mut decision = decide(&reviewed, &targets);
        let (&copy, obligation) = decision.copies.iter_mut().next().unwrap();
        obligation.creation_intent_digest = Some([9u8; 32]);
        let replacement = ArtifactIdentity::new(original.identity().destination());
        let response = [7u8; 32];
        let issuer: [u8; 32] = Sha256::digest(response).into();
        let encoded = serde_json::to_vec(&json!({"protocol":2, "identity":replacement,
            "filesystem":{"cleanup_commitment":issuer}}))
        .unwrap();
        obligation.survivor_attempt = Some(
            ArchiveSurvivorAttempt::new(
                replacement.clone(),
                targets
                    .source_rewrite_commitment(original.manifest_digest(), obligation.versions()),
                encoded.clone(),
                members.iter().map(|m| m.identity().version()).collect(),
            )
            .unwrap(),
        );
        let mut builder = ManifestBuilder::new(replacement, ArtifactLimits::default());
        builder.push(b"retained").unwrap();
        let mut verifier = builder.finish().unwrap().verifier();
        verifier.push(b"retained").unwrap();
        let receipt = ArtifactPublicationReceipt::from_provider(
            encoded,
            response,
            verifier.finish().unwrap(),
        )
        .unwrap();
        let catalog = decision
            .withdraw_from(&reviewed)
            .unwrap()
            .unwrap()
            .into_catalog();
        let intent = Uuid::new_v4();
        let before = DeletionControlState::empty(Uuid::new_v4(), Uuid::new_v4())
            .unwrap()
            .record_archive_erasure(intent, decision)
            .unwrap()
            .next()
            .clone();
        let image = Uuid::new_v4();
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
        let withdrawn = withdrawal(&before)
            .record_outcome(1, chrono::Utc::now())
            .unwrap();
        let published = withdrawn
            .state()
            .record_archive_survivor_publication(intent, copy, &receipt, checkpoint.clone())
            .unwrap();
        Self {
            handoff: ArchiveSurvivorHandoff::new(withdrawal(published.next()), copy, &receipt)
                .unwrap(),
            catalog,
            reference: receipt.reference().clone(),
            receipt,
            copy,
        }
    }

    fn replacement(&self, member: &HistoryArchiveDescriptor) -> serde_json::Value {
        let mut value = serde_json::to_value(member).unwrap();
        value["location"] = json!(self.reference);
        value
    }
}

#[test]
fn offline_handoff_resumes_from_the_remaining_bounded_prefix() {
    let fixture = HandoffFixture::new(HISTORY_ARCHIVE_BATCH_ROWS + 1);
    let first = fixture.handoff.observe(&fixture.catalog).unwrap();
    assert_eq!(first.remaining(), HISTORY_ARCHIVE_BATCH_ROWS + 1);
    assert_eq!(first.members().len(), HISTORY_ARCHIVE_BATCH_ROWS);
    let replacements = first
        .members()
        .iter()
        .map(|m| serde_json::from_value(fixture.replacement(m)).unwrap())
        .collect();
    let moved = fixture
        .handoff
        .update(&fixture.catalog, first.generation(), replacements)
        .unwrap();
    assert_eq!(moved.displaced().len(), HISTORY_ARCHIVE_BATCH_ROWS);
    let last = fixture.handoff.observe(moved.catalog()).unwrap();
    assert_eq!(last.remaining(), 1);
    let final_member = serde_json::from_value(fixture.replacement(&last.members()[0])).unwrap();
    let complete = fixture
        .handoff
        .update(moved.catalog(), last.generation(), vec![final_member])
        .unwrap();
    assert_eq!(complete.displaced().len(), 1);
    assert_eq!(
        fixture
            .handoff
            .observe(complete.catalog())
            .unwrap()
            .remaining(),
        0
    );
}

#[rstest]
#[case::foreign_location("location")]
#[case::lost_primary_commitment("primary_commitment_v1")]
#[case::changed_content("payload_digest")]
#[case::new_version("identity")]
#[case::duplicated("duplicate")]
#[case::superseded("stale")]
fn offline_handoff_rejects_catalog_changes_outside_the_protected_move(#[case] change: &str) {
    let fixture = HandoffFixture::new(1);
    let first = fixture.handoff.observe(&fixture.catalog).unwrap();
    let mut value = fixture.replacement(&first.members()[0]);
    match change {
        "location" => value["location"] = json!(source()),
        "primary_commitment_v1" | "payload_digest" => value[change] = json!(vec![37u8; 32]),
        "identity" => {
            value["identity"] = json!(StorageRecordIdentity::new(
                fixture.catalog.resource(),
                VersionIdentity::generate()
            ))
        }
        "duplicate" | "stale" => (),
        _ => unreachable!(),
    }
    let descriptor: HistoryArchiveDescriptor = serde_json::from_value(value).unwrap();
    let replacements = if change == "duplicate" {
        vec![descriptor.clone(), descriptor.clone()]
    } else {
        vec![descriptor.clone()]
    };
    let catalog = if change == "stale" {
        fixture
            .handoff
            .update(&fixture.catalog, first.generation(), vec![descriptor])
            .unwrap()
            .into_catalog()
    } else {
        fixture.catalog
    };
    assert!(
        fixture
            .handoff
            .update(&catalog, first.generation(), replacements)
            .is_err()
    );
}

#[test]
fn another_erasure_accounts_for_a_published_survivor_before_catalog_handoff() {
    let fixture = HandoffFixture::new(1);
    let targets =
        HistoryArchiveRewriteTargets::try_new([fixture.catalog.versions()[0].identity()]).unwrap();
    let incomplete = decide(&fixture.catalog, &targets);
    let result = fixture
        .handoff
        .withdrawal()
        .expected()
        .record_archive_erasure(Uuid::new_v4(), incomplete);
    assert!(result.is_err_and(|error| error.to_string().contains("prior survivor replacement")));
}

#[rstest]
#[case::ordinary_request("whole", false)]
#[case::published_elsewhere("foreign", false)]
#[case::original_issuer("verified", true)]
fn mixed_retirement_requires_the_verified_survivor_publication(
    #[case] proof: &str,
    #[case] allowed: bool,
) {
    let fixture = HandoffFixture::new(1);
    let source = fixture.handoff.into_withdrawal();
    let challenge = [42u8; 32];
    let result = match proof {
        "whole" => ArchiveSegmentRetirementRequest::new(source, fixture.copy, challenge),
        "foreign" => ArchiveSegmentRetirementRequest::with_survivors(
            source,
            fixture.copy,
            challenge,
            &HandoffFixture::new(1).receipt,
        ),
        "verified" => ArchiveSegmentRetirementRequest::with_survivors(
            source,
            fixture.copy,
            challenge,
            &fixture.receipt,
        ),
        _ => unreachable!(),
    };
    assert_eq!(result.is_ok(), allowed);
}
