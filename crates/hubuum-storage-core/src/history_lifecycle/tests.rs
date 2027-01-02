use super::*;
use crate::StorageRecordIdentity;
use hubuum_domain::VersionIdentity;
use rstest::rstest;
use uuid::Uuid;

#[rstest]
#[case(r#"{}"#, r#"{}"#)]
#[case(
    r#"{"items":[1,2],"nested":{"ok":true}}"#,
    r#"{"items": [1, 2], "nested": {"ok": true}}"#
)]
#[case(
    r#"{"name":"é, : \" \\ \n","empty":[]}"#,
    r#"{"name": "é, : \" \\ \n", "empty": []}"#
)]
fn retained_budgets_include_only_structural_json_spacing(
    #[case] compact: &str,
    #[case] retained: &str,
) {
    assert_eq!(retained_json_len(compact.as_bytes()), retained.len());
}

fn at(seconds: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(seconds, 0).unwrap()
}
fn resource() -> ResourceIdentity {
    ResourceIdentity::generate()
}
fn age(seconds: u64) -> HistoryPolicyBinding {
    HistoryPolicyBinding::Expire {
        trigger: HistoryExpiryTrigger::Age {
            age_seconds: HistoryRetentionSeconds::new(seconds).unwrap(),
            deleted_age_seconds: None,
        },
        minimum_age_seconds: HistoryRetentionSeconds::new(0).unwrap(),
    }
}
fn apply(
    catalog: &HistoryPolicyCatalog,
    scope: HistoryPolicyScope,
    binding: HistoryPolicyBinding,
    application: HistoryPolicyApplication,
    now: i64,
) -> HistoryPolicyCatalog {
    let key = HistoryPolicyKey::new(StorageIdentityHistoryKind::Object, scope).unwrap();
    let proposal =
        HistoryPolicyChange::new(key, catalog.current_revision(key), binding, application).unwrap();
    catalog
        .append(proposal, PrincipalIdentity::generate(), at(now))
        .unwrap()
}
fn candidate(
    attribution: Vec<HistoryScopeAttribution>,
    anchor: Option<HistoryRetentionAnchor>,
) -> HistoryExpiryCandidate {
    HistoryExpiryCandidate::new(
        StorageIdentityHistoryKind::Object,
        StorageRecordIdentity::new(resource(), VersionIdentity::generate()),
        anchor,
        attribution,
        false,
    )
    .unwrap()
}

mod warm;

#[rstest]
#[case::contiguous("1", "2", true)]
#[case::missing_first("2", "3", false)]
#[case::missing_middle("1", "3", false)]
fn recovered_policy_catalog_accounts_for_every_revision(
    #[case] first: &str,
    #[case] second: &str,
    #[case] valid: bool,
) {
    let first_catalog = apply(
        &HistoryPolicyCatalog::default(),
        HistoryPolicyScope::Deployment,
        age(0),
        HistoryPolicyApplication::Prospective,
        1,
    );
    let catalog = apply(
        &first_catalog,
        HistoryPolicyScope::Collection {
            identity: resource(),
        },
        age(0),
        HistoryPolicyApplication::Prospective,
        2,
    );
    let mut policies = serde_json::to_value(catalog).unwrap();
    policies[0]["revision"] = first.into();
    policies[1]["revision"] = second.into();
    assert_eq!(
        serde_json::from_value::<HistoryPolicyCatalog>(policies).is_ok(),
        valid
    );
}

#[rstest]
#[case::eligible_sample_counted(true, 1, true)]
#[case::eligible_sample_omitted(true, 0, false)]
#[case::blocked_sample_counted(false, 2, false)]
#[case::unsampled_row_eligible(false, 1, true)]
fn preview_totals_agree_with_the_sample(
    #[case] eligible: bool,
    #[case] reported: u32,
    #[case] valid: bool,
) {
    let catalog = apply(
        &HistoryPolicyCatalog::default(),
        HistoryPolicyScope::Deployment,
        age(0),
        HistoryPolicyApplication::Prospective,
        1,
    );
    let row = candidate(
        vec![HistoryScopeAttribution::new(resource(), None)],
        Some(HistoryRetentionAnchor::Closed(at(2))),
    );
    let sample = row.inspect(&catalog, at(3), !eligible, &[]).unwrap();
    let impact =
        HistoryPreviewImpact::new(HistoryPreviewCoverage::Bounded, 2, reported, vec![sample]);
    assert_eq!(impact.is_ok(), valid);
}

#[rstest]
#[case::last_complete(HistoryPreviewCoverage::Complete, 999, true)]
#[case::budget_exhausted(HistoryPreviewCoverage::Bounded, 1000, true)]
#[case::false_complete(HistoryPreviewCoverage::Complete, 1000, false)]
fn preview_coverage_preserves_the_native_scan_limit(
    #[case] coverage: HistoryPreviewCoverage,
    #[case] scanned: u32,
    #[case] valid: bool,
) {
    assert_eq!(
        HistoryPreviewImpact::new(coverage, scanned, 0, vec![]).is_ok(),
        valid
    );
}

#[test]
fn preview_cannot_count_the_same_version_twice() {
    let row = candidate(Vec::new(), None);
    let sample = row
        .inspect(&HistoryPolicyCatalog::default(), at(1), false, &[])
        .unwrap();
    assert!(
        HistoryPreviewImpact::new(
            HistoryPreviewCoverage::Bounded,
            2,
            0,
            vec![sample.clone(), sample]
        )
        .is_err()
    );
}

#[rstest]
#[case::original("original", true)]
#[case::open_version("open_version", false)]
#[case::missing_endpoint("missing_endpoint", false)]
#[case::wrong_family("wrong_family", false)]
#[case::schema_event_on_object("wrong_anchor", false)]
#[case::invalid_size_thresholds("wrong_thresholds", false)]
#[case::wrong_deadline("wrong_deadline", false)]
#[case::ignored_endpoint_blocker("ignored_endpoint_blocker", false)]
#[case::held("held", true)]
fn saved_preview_samples_match_the_issued_decision(#[case] change: &str, #[case] valid: bool) {
    let (preview, principal, fence) = preview_fixture();
    let catalog = HistoryPolicyCatalog::default()
        .append(preview.proposal().clone(), principal, preview.issued_at())
        .unwrap();
    let row = candidate(
        vec![HistoryScopeAttribution::new(resource(), None)],
        Some(HistoryRetentionAnchor::Closed(at(45))),
    );
    let decision = row
        .inspect(&catalog, preview.issued_at(), change == "held", &[])
        .unwrap();
    let impact = HistoryPreviewImpact::new(
        HistoryPreviewCoverage::Complete,
        1,
        u32::from(decision.eligible()),
        vec![decision],
    )
    .unwrap();
    let preview = HistoryPolicyPreview::issue(
        principal,
        preview.proposal().clone(),
        fence,
        preview.issued_at(),
        impact,
    )
    .unwrap();
    let mut data = serde_json::to_value(preview).unwrap();
    let sample = &mut data["impact"]["samples"][0];
    match change {
        "original" | "held" => (),
        "open_version" => sample["anchor"] = serde_json::Value::Null,
        "missing_endpoint" => sample["endpoints"] = serde_json::json!([]),
        "wrong_family" => {
            sample["endpoints"][0]["policy"]["source"]["key"]["family"] = "class".into()
        }
        "wrong_anchor" => sample["anchor"]["kind"] = "schema_event".into(),
        "wrong_thresholds" => {
            let endpoint = &mut sample["endpoints"][0];
            endpoint["policy"]["binding"]["trigger"] = serde_json::json!({
                "kind": "logical_size", "upper_logical_bytes": "10", "lower_logical_bytes": "10"
            });
            endpoint["deadline"] = serde_json::Value::Null;
            endpoint["blocker"] = "trigger_not_reached".into();
            sample["blocker"] = "trigger_not_reached".into();
            data["impact"]["eligible_observed"] = "0".into();
        }
        "wrong_deadline" => {
            sample["endpoints"][0]["deadline"] = serde_json::to_value(at(46)).unwrap()
        }
        "ignored_endpoint_blocker" => {
            // The new anchor makes this endpoint's ten-second deadline fall after issuance.
            sample["anchor"] =
                serde_json::to_value(HistoryRetentionAnchor::Closed(at(95))).unwrap();
            sample["endpoints"][0]["minimum_until"] = serde_json::to_value(at(95)).unwrap();
            sample["endpoints"][0]["deadline"] = serde_json::to_value(at(105)).unwrap();
            sample["endpoints"][0]["blocker"] = "trigger_not_reached".into();
        }
        _ => unreachable!(),
    }
    assert_eq!(
        serde_json::from_value::<HistoryPolicyPreview>(data).is_ok(),
        valid
    );
}

#[rstest]
#[case(50, 100, false)]
#[case(100, 100, false)]
#[case(101, 100, true)]
fn prospective_rules_apply_only_to_later_anchors(
    #[case] closure: i64,
    #[case] applied: i64,
    #[case] eligible: bool,
) {
    let policies = apply(
        &HistoryPolicyCatalog::default(),
        HistoryPolicyScope::Deployment,
        age(0),
        HistoryPolicyApplication::Prospective,
        applied,
    );
    let row = candidate(
        vec![HistoryScopeAttribution::new(resource(), None)],
        Some(HistoryRetentionAnchor::Closed(at(closure))),
    );
    assert_eq!(
        row.inspect(&policies, at(200), false, &[])
            .unwrap()
            .eligible(),
        eligible
    );
}
#[test]
fn retrospective_policy_covers_a_late_committing_old_closure() {
    let policies = apply(
        &HistoryPolicyCatalog::default(),
        HistoryPolicyScope::Deployment,
        age(10),
        HistoryPolicyApplication::Retrospective {
            closed_through: at(80),
        },
        100,
    );
    let row = candidate(
        vec![HistoryScopeAttribution::new(resource(), None)],
        Some(HistoryRetentionAnchor::Closed(at(50))),
    );
    assert_eq!(
        row.inspect(&policies, at(500), false, &[])
            .unwrap()
            .endpoints()[0]
            .deadline(),
        Some(at(60))
    );
}
#[test]
fn prospective_inherit_preserves_existing_override() {
    let collection = resource();
    let attribution = HistoryScopeAttribution::new(collection, None);
    let policies = apply(
        &HistoryPolicyCatalog::default(),
        HistoryPolicyScope::Deployment,
        age(0),
        HistoryPolicyApplication::Retrospective {
            closed_through: at(1),
        },
        1,
    );
    let policies = apply(
        &policies,
        HistoryPolicyScope::Collection {
            identity: collection,
        },
        HistoryPolicyBinding::Indefinite,
        HistoryPolicyApplication::Prospective,
        2,
    );
    let policies = apply(
        &policies,
        HistoryPolicyScope::Collection {
            identity: collection,
        },
        HistoryPolicyBinding::Inherit,
        HistoryPolicyApplication::Prospective,
        100,
    );
    let row = candidate(
        vec![attribution],
        Some(HistoryRetentionAnchor::Closed(at(50))),
    );
    assert_eq!(
        row.inspect(&policies, at(200), false, &[])
            .unwrap()
            .blocker(),
        Some(HistoryExpiryBlocker::IndefiniteRetention)
    );
}
#[test]
fn retrospective_cutoff_leaves_unreviewed_gap_unchanged() {
    let policies = apply(
        &HistoryPolicyCatalog::default(),
        HistoryPolicyScope::Deployment,
        age(0),
        HistoryPolicyApplication::Retrospective {
            closed_through: at(50),
        },
        100,
    );
    let row = candidate(
        vec![HistoryScopeAttribution::new(resource(), None)],
        Some(HistoryRetentionAnchor::Closed(at(75))),
    );
    assert_eq!(
        row.inspect(&policies, at(200), false, &[])
            .unwrap()
            .blocker(),
        Some(HistoryExpiryBlocker::ExpiryDisabled)
    );
}
#[test]
fn both_relation_endpoints_must_permit_expiry() {
    let allowed = resource();
    let protected = resource();
    let key = HistoryPolicyKey::new(
        StorageIdentityHistoryKind::ObjectRelation,
        HistoryPolicyScope::Deployment,
    )
    .unwrap();
    let proposal = HistoryPolicyChange::new(
        key,
        HistoryPolicyRevision::new(0).unwrap(),
        age(0),
        HistoryPolicyApplication::Prospective,
    )
    .unwrap();
    let policies = HistoryPolicyCatalog::default()
        .append(proposal, PrincipalIdentity::generate(), at(1))
        .unwrap();
    let key = HistoryPolicyKey::new(
        StorageIdentityHistoryKind::ObjectRelation,
        HistoryPolicyScope::Collection {
            identity: protected,
        },
    )
    .unwrap();
    let proposal = HistoryPolicyChange::new(
        key,
        HistoryPolicyRevision::new(0).unwrap(),
        HistoryPolicyBinding::Indefinite,
        HistoryPolicyApplication::Prospective,
    )
    .unwrap();
    let policies = policies
        .append(proposal, PrincipalIdentity::generate(), at(2))
        .unwrap();
    let row = HistoryExpiryCandidate::new(
        StorageIdentityHistoryKind::ObjectRelation,
        StorageRecordIdentity::new(resource(), VersionIdentity::generate()),
        Some(HistoryRetentionAnchor::Closed(at(10))),
        vec![
            HistoryScopeAttribution::new(allowed, None),
            HistoryScopeAttribution::new(protected, None),
        ],
        false,
    )
    .unwrap();
    assert_eq!(
        row.inspect(&policies, at(100), false, &[])
            .unwrap()
            .blocker(),
        Some(HistoryExpiryBlocker::IndefiniteRetention)
    );
}
#[rstest]
#[case(None, false, HistoryExpiryBlocker::OpenVersion)]
#[case(
    Some(HistoryRetentionAnchor::Closed(at(10))),
    true,
    HistoryExpiryBlocker::Hold
)]
fn protection_blocks_otherwise_due_history(
    #[case] anchor: Option<HistoryRetentionAnchor>,
    #[case] held: bool,
    #[case] blocker: HistoryExpiryBlocker,
) {
    let policies = apply(
        &HistoryPolicyCatalog::default(),
        HistoryPolicyScope::Deployment,
        age(0),
        HistoryPolicyApplication::Prospective,
        1,
    );
    let row = candidate(vec![HistoryScopeAttribution::new(resource(), None)], anchor);
    assert_eq!(
        row.inspect(&policies, at(100), held, &[])
            .unwrap()
            .blocker(),
        Some(blocker)
    );
}
#[test]
fn size_hysteresis_continues_until_lower_target() {
    let binding = HistoryPolicyBinding::Expire {
        trigger: HistoryExpiryTrigger::LogicalSize {
            upper_logical_bytes: HistoryLogicalBytes::new(100).unwrap(),
            lower_logical_bytes: HistoryLogicalBytes::new(50).unwrap(),
        },
        minimum_age_seconds: HistoryRetentionSeconds::new(0).unwrap(),
    };
    let policies = apply(
        &HistoryPolicyCatalog::default(),
        HistoryPolicyScope::Deployment,
        binding,
        HistoryPolicyApplication::Prospective,
        1,
    );
    let policy = policies.resolve(
        StorageIdentityHistoryKind::Object,
        HistoryScopeAttribution::new(resource(), None),
        HistoryRetentionAnchor::Closed(at(10)),
    );
    let first = HistorySizePressure::measure(&policy, HistoryLogicalBytes::new(101).unwrap(), None)
        .unwrap();
    let second =
        HistorySizePressure::measure(&policy, HistoryLogicalBytes::new(75).unwrap(), Some(&first))
            .unwrap();
    let stopped = HistorySizePressure::measure(
        &policy,
        HistoryLogicalBytes::new(50).unwrap(),
        Some(&second),
    )
    .unwrap();
    assert!(!stopped.reclaiming());
}
#[rstest]
#[case("01")]
#[case("-1")]
#[case("18446744073709551615")]
fn revision_rejects_noncanonical_or_out_of_range_strings(#[case] value: &str) {
    assert!(HistoryPolicyRevision::try_from(value.to_owned()).is_err());
}
#[test]
fn size_threshold_semantics_are_validated_on_decode() {
    let value = serde_json::json!({"action":"replace_policy","family":"object","scope":{"kind":"deployment"},"expected_policy_revision":"0","binding":{"kind":"expire","trigger":{"kind":"logical_size","upper_logical_bytes":"5","lower_logical_bytes":"5"},"minimum_age_seconds":"0"},"application":{"kind":"prospective"}});
    assert!(serde_json::from_value::<HistoryPolicyChange>(value).is_err());
}
#[test]
fn future_retrospective_cutoff_is_rejected() {
    let proposal = HistoryPolicyChange::new(
        HistoryPolicyKey::new(
            StorageIdentityHistoryKind::Object,
            HistoryPolicyScope::Deployment,
        )
        .unwrap(),
        HistoryPolicyRevision::new(0).unwrap(),
        age(0),
        HistoryPolicyApplication::Retrospective {
            closed_through: at(101),
        },
    )
    .unwrap();
    assert!(
        HistoryPolicyCatalog::default()
            .append(proposal, PrincipalIdentity::generate(), at(100))
            .is_err()
    );
}

fn preview_fixture() -> (HistoryPolicyPreview, PrincipalIdentity, HistoryReviewFence) {
    let principal = PrincipalIdentity::generate();
    let fence = HistoryReviewFence::new(
        uuid::Uuid::new_v4(),
        HistoryAuthorityRevision::new(0).unwrap(),
        HistoryDeletionRevision::new(0).unwrap(),
    )
    .unwrap();
    let proposal = HistoryPolicyChange::new(
        HistoryPolicyKey::new(
            StorageIdentityHistoryKind::Object,
            HistoryPolicyScope::Deployment,
        )
        .unwrap(),
        HistoryPolicyRevision::new(0).unwrap(),
        age(10),
        HistoryPolicyApplication::Retrospective {
            closed_through: at(50),
        },
    )
    .unwrap();
    let impact =
        HistoryPreviewImpact::new(HistoryPreviewCoverage::Bounded, 0, 0, Vec::new()).unwrap();
    (
        HistoryPolicyPreview::issue(principal, proposal, fence, at(100), impact).unwrap(),
        principal,
        fence,
    )
}
#[rstest]
#[case::original("original", true)]
#[case::missing_review("missing_review", false)]
#[case::cutoff_after_review("cutoff_after_review", false)]
#[case::future_review_revision("future_review_revision", false)]
#[case::hold_creation_revision("hold_creation_revision", false)]
#[case::hold_release_revision("hold_release_revision", false)]
#[case::hold_expired_at_application("hold_expired_at_application", false)]
fn recovery_requires_the_original_retrospective_review(
    #[case] evidence: &str,
    #[case] valid: bool,
) {
    let (original, principal, initial_fence) = preview_fixture();
    let hold = HistoryRetentionHold::new(
        uuid::Uuid::new_v4(),
        original.proposal().key(),
        at(1),
        Some(at(150)),
        principal,
    )
    .unwrap();
    let identity = hold.identity();
    let held = HistoryLifecycleControl::empty()
        .create_hold(hold, initial_fence)
        .unwrap();
    let fence = HistoryReviewFence::new(
        initial_fence.incarnation(),
        held.next().authority().revision(),
        initial_fence.deletion_revision(),
    )
    .unwrap();
    let preview = HistoryPolicyPreview::issue(
        principal,
        original.proposal().clone(),
        fence,
        original.issued_at(),
        original.impact().clone(),
    )
    .unwrap();
    let issued = held.next().issue_preview(preview.clone(), fence).unwrap();
    let applied = issued
        .next()
        .apply(
            HistoryPolicyApplyRequest::new(
                preview.proposal().clone(),
                Some(preview.reference().clone()),
            ),
            principal,
            fence,
            at(101),
        )
        .unwrap();
    let authority = applied
        .next()
        .authority()
        .release_hold(identity, principal, at(120))
        .unwrap();
    let mut encoded = serde_json::to_value(authority).unwrap();
    let review = &mut encoded["policies"][0]["review"];
    match evidence {
        "original" => {}
        "missing_review" => *review = serde_json::Value::Null,
        "cutoff_after_review" => {
            review["issued_at"] = serde_json::json!(at(49));
            review["expires_at"] = serde_json::json!(at(349));
        }
        "future_review_revision" => review["fence"]["authority_revision"] = serde_json::json!("3"),
        "hold_creation_revision" => review["fence"]["authority_revision"] = serde_json::json!("0"),
        "hold_release_revision" => review["fence"]["authority_revision"] = serde_json::json!("2"),
        "hold_expired_at_application" => {
            encoded["policies"][0]["applied_at"] = serde_json::json!(at(150))
        }
        _ => unreachable!(),
    }
    assert_eq!(
        serde_json::from_value::<HistoryLifecycleAuthority>(encoded).is_ok(),
        valid
    );
}

#[rstest]
#[case::before_issuance(99, Err(HistoryPolicyReviewConflict::StalePreview))]
#[case::valid(399, Ok(()))]
#[case::expired(400, Err(HistoryPolicyReviewConflict::PreviewExpired))]
fn issuing_a_preview_rechecks_its_lifetime_at_commit(
    #[case] now: i64,
    #[case] expected: Result<(), HistoryPolicyReviewConflict>,
) {
    let (preview, _, fence) = preview_fixture();
    let issuance = HistoryLifecycleControl::empty()
        .issue_preview(preview, fence)
        .unwrap();
    assert_eq!(issuance.validate_commit_at(at(now)), expected);
}

#[rstest]
#[case::current("current", true)]
#[case::future_authority("authority_revision", false)]
#[case::future_deletion("deletion_revision", false)]
fn a_pending_review_cannot_anticipate_a_future_fence(#[case] field: &str, #[case] valid: bool) {
    let (preview, _, fence) = preview_fixture();
    let issued = HistoryLifecycleControl::empty()
        .issue_preview(preview, fence)
        .unwrap();
    let mut encoded = serde_json::to_value(issued.next()).unwrap();
    if field != "current" {
        encoded["previews"][0]["fence"][field] = serde_json::json!("1");
    }
    let snapshot = HistoryLifecycleControl::decode(&serde_json::to_vec(&encoded).unwrap())
        .and_then(|control| {
            HistoryLifecycleSnapshot::new(
                control,
                fence.incarnation(),
                fence.deletion_revision(),
                at(101),
            )
        });
    assert_eq!(snapshot.is_ok(), valid);
}

#[test]
fn pruning_an_expired_review_cannot_renew_its_identity() {
    let (preview, _, fence) = preview_fixture();
    let issued = HistoryLifecycleControl::empty()
        .issue_preview(preview.clone(), fence)
        .unwrap();
    let mut encoded = serde_json::to_value(&preview).unwrap();
    encoded["issued_at"] = serde_json::json!(at(400));
    encoded["expires_at"] = serde_json::json!(at(700));
    let renewed = serde_json::from_value(encoded).unwrap();
    assert!(issued.next().issue_preview(renewed, fence).is_err());
}

#[rstest]
#[case::same_review(false, true)]
#[case::policy_operation(true, false)]
fn issued_preview_keeps_one_operation_identity(#[case] collide: bool, #[case] valid: bool) {
    let (preview, principal, fence) = preview_fixture();
    let issued = HistoryLifecycleControl::empty()
        .issue_preview(preview.clone(), fence)
        .unwrap();
    let applied = issued
        .next()
        .apply(
            HistoryPolicyApplyRequest::new(
                preview.proposal().clone(),
                Some(preview.reference().clone()),
            ),
            principal,
            fence,
            at(100),
        )
        .unwrap();
    let mut encoded = serde_json::to_value(applied.next()).unwrap();
    if collide {
        encoded["previews"][0]["reference"]["preview_id"] =
            serde_json::json!(applied.next().authority().policies().records()[0].operation());
    }
    assert_eq!(
        serde_json::from_value::<HistoryLifecycleControl>(encoded).is_ok(),
        valid
    );
}

#[rstest]
#[case(399, true)]
#[case(400, false)]
#[case(401, false)]
fn preview_lifetime_is_fixed_on_issue(#[case] now: i64, #[case] accepted: bool) {
    let (preview, principal, fence) = preview_fixture();
    assert_eq!(
        preview
            .validate_apply(
                principal,
                preview.proposal(),
                preview.reference(),
                fence,
                at(now)
            )
            .is_ok(),
        accepted
    );
}
#[test]
fn changed_hold_authority_invalidates_review() {
    let (preview, principal, old_fence) = preview_fixture();
    let fence = HistoryReviewFence::new(
        old_fence.incarnation(),
        HistoryAuthorityRevision::new(1).unwrap(),
        HistoryDeletionRevision::new(0).unwrap(),
    )
    .unwrap();
    assert_eq!(
        preview.validate_apply(
            principal,
            preview.proposal(),
            preview.reference(),
            fence,
            at(101)
        ),
        Err(HistoryPolicyReviewConflict::StalePreview)
    );
}
#[test]
fn restore_incarnation_invalidates_review() {
    let (preview, principal, _) = preview_fixture();
    let fence = HistoryReviewFence::new(
        uuid::Uuid::new_v4(),
        HistoryAuthorityRevision::new(0).unwrap(),
        HistoryDeletionRevision::new(0).unwrap(),
    )
    .unwrap();
    assert_eq!(
        preview.validate_apply(
            principal,
            preview.proposal(),
            preview.reference(),
            fence,
            at(101)
        ),
        Err(HistoryPolicyReviewConflict::StalePreview)
    );
}
#[test]
fn another_principal_cannot_apply_review() {
    let (preview, _, fence) = preview_fixture();
    assert_eq!(
        preview.validate_apply(
            PrincipalIdentity::generate(),
            preview.proposal(),
            preview.reference(),
            fence,
            at(101)
        ),
        Err(HistoryPolicyReviewConflict::InaccessiblePreview)
    );
}
#[test]
fn changed_proposal_cannot_reuse_issued_review() {
    let (preview, principal, fence) = preview_fixture();
    let proposal = HistoryPolicyChange::new(
        preview.proposal().key(),
        preview.proposal().expected_policy_revision(),
        age(0),
        preview.proposal().application().clone(),
    )
    .unwrap();
    assert_eq!(
        preview.validate_apply(principal, &proposal, preview.reference(), fence, at(101)),
        Err(HistoryPolicyReviewConflict::PreviewMismatch)
    );
}

#[rstest]
#[case::original(101, None, HistoryPolicyReviewConflict::StalePreview)]
#[case::expired(400, None, HistoryPolicyReviewConflict::PreviewExpired)]
#[case::other_principal(
    101,
    Some(PrincipalIdentity::generate()),
    HistoryPolicyReviewConflict::InaccessiblePreview
)]
#[case::other_after_expiry(
    400,
    Some(PrincipalIdentity::generate()),
    HistoryPolicyReviewConflict::InaccessiblePreview
)]
fn superseded_policy_keeps_the_review_bound_to_its_owner_and_deadline(
    #[case] now: i64,
    #[case] other: Option<PrincipalIdentity>,
    #[case] expected: HistoryPolicyReviewConflict,
) {
    let (preview, owner, fence) = preview_fixture();
    let request = HistoryPolicyApplyRequest::new(
        preview.proposal().clone(),
        Some(preview.reference().clone()),
    );
    let applied = HistoryLifecycleControl::empty()
        .issue_preview(preview, fence)
        .unwrap()
        .next()
        .apply(request.clone(), owner, fence, at(100))
        .unwrap();
    let snapshot = HistoryLifecycleSnapshot::new(
        applied.next().clone(),
        fence.incarnation(),
        fence.deletion_revision(),
        at(now),
    )
    .unwrap();
    let error = snapshot
        .control()
        .apply(
            request,
            other.unwrap_or(owner),
            snapshot.fence(),
            snapshot.observed_at(),
        )
        .unwrap_err();
    assert!(matches!(error, HistoryPolicyApplyError::Conflict(reason) if reason == expected));
}

#[test]
fn persisted_review_does_not_accept_renewed_expiry() {
    let (preview, _, _) = preview_fixture();
    let mut value = serde_json::to_value(preview).unwrap();
    value["expires_at"] = serde_json::json!(at(500));
    assert!(serde_json::from_value::<HistoryPolicyPreview>(value).is_err());
}
#[rstest]
#[case::deployment(
    StorageIdentityHistoryKind::Object,
    HistoryPolicyScope::Deployment,
    false,
    150,
    false
)]
#[case::missing_class(StorageIdentityHistoryKind::Object, HistoryPolicyScope::Class { identity: resource() }, false, 150, false)]
#[case::different_collection(StorageIdentityHistoryKind::Object, HistoryPolicyScope::Collection { identity: resource() }, true, 150, true)]
#[case::missing_collection(StorageIdentityHistoryKind::Object, HistoryPolicyScope::Collection { identity: resource() }, false, 150, false)]
#[case::another_family(
    StorageIdentityHistoryKind::Class,
    HistoryPolicyScope::Deployment,
    false,
    150,
    true
)]
#[case::at_expiry(
    StorageIdentityHistoryKind::Object,
    HistoryPolicyScope::Deployment,
    false,
    200,
    true
)]
fn object_erasure_checks_only_active_holds_on_the_relevant_scope(
    #[case] family: StorageIdentityHistoryKind,
    #[case] scope: HistoryPolicyScope,
    #[case] known_collection: bool,
    #[case] now: i64,
    #[case] allowed: bool,
) {
    use crate::{StorageCapturedIdentity, StorageIdentityEvidence, StorageIdentityResourceKind};
    use hubuum_domain::IdentityReference;
    use std::collections::BTreeMap;
    let mut references = BTreeMap::new();
    if known_collection {
        references.insert(
            "/collection_id".into(),
            StorageCapturedIdentity::Resource {
                family: StorageIdentityResourceKind::Collection,
                reference: IdentityReference::Known {
                    identity: resource(),
                },
            },
        );
    }
    let evidence = StorageIdentityEvidence::try_new(None, references).unwrap();
    let hold = HistoryRetentionHold::new(
        Uuid::new_v4(),
        HistoryPolicyKey::new(family, scope).unwrap(),
        at(100),
        Some(at(200)),
        PrincipalIdentity::generate(),
    )
    .unwrap();
    let authority = HistoryLifecycleAuthority::empty()
        .create_hold(hold)
        .unwrap();
    assert_eq!(
        authority
            .check_object_erasure_holds(&evidence, at(now))
            .is_ok(),
        allowed
    );
}

#[test]
fn persisted_authority_roundtrip_preserves_original_hold_clocks() {
    let hold = HistoryRetentionHold::new(
        uuid::Uuid::new_v4(),
        HistoryPolicyKey::new(
            StorageIdentityHistoryKind::Object,
            HistoryPolicyScope::Deployment,
        )
        .unwrap(),
        at(100),
        Some(at(200)),
        PrincipalIdentity::generate(),
    )
    .unwrap();
    let authority = HistoryLifecycleAuthority::empty()
        .create_hold(hold.clone())
        .unwrap()
        .release_hold(hold.identity(), PrincipalIdentity::generate(), at(150))
        .unwrap();
    let recovered: HistoryLifecycleAuthority =
        serde_json::from_slice(&serde_json::to_vec(&authority).unwrap()).unwrap();
    assert_eq!(recovered, authority);
}
#[test]
fn retried_hold_creation_cannot_undo_release() {
    let hold = HistoryRetentionHold::new(
        uuid::Uuid::new_v4(),
        HistoryPolicyKey::new(
            StorageIdentityHistoryKind::Object,
            HistoryPolicyScope::Deployment,
        )
        .unwrap(),
        at(100),
        Some(at(200)),
        PrincipalIdentity::generate(),
    )
    .unwrap();
    let authority = HistoryLifecycleAuthority::empty()
        .create_hold(hold.clone())
        .unwrap()
        .release_hold(hold.identity(), PrincipalIdentity::generate(), at(150))
        .unwrap();
    let retried = authority.create_hold(hold).unwrap();
    assert!(retried.current_holds().all(|hold| !hold.is_active(at(175))));
}
#[test]
fn hold_on_either_relation_endpoint_protects_whole_copy() {
    let left = resource();
    let right = resource();
    let hold = HistoryRetentionHold::new(
        uuid::Uuid::new_v4(),
        HistoryPolicyKey::new(
            StorageIdentityHistoryKind::ObjectRelation,
            HistoryPolicyScope::Collection { identity: right },
        )
        .unwrap(),
        at(1),
        None,
        PrincipalIdentity::generate(),
    )
    .unwrap();
    let row = HistoryExpiryCandidate::new(
        StorageIdentityHistoryKind::ObjectRelation,
        StorageRecordIdentity::new(resource(), VersionIdentity::generate()),
        Some(HistoryRetentionAnchor::Closed(at(2))),
        vec![
            HistoryScopeAttribution::new(left, None),
            HistoryScopeAttribution::new(right, None),
        ],
        false,
    )
    .unwrap();
    assert!(
        HistoryLifecycleAuthority::empty()
            .create_hold(hold)
            .unwrap()
            .holds(&row, at(10))
    );
}

#[rstest]
#[case::at_preparation(false)]
#[case::at_commit(true)]
fn expiring_hold_invalidates_review_without_a_concurrent_write(#[case] prepared: bool) {
    let principal = PrincipalIdentity::generate();
    let key = HistoryPolicyKey::new(
        StorageIdentityHistoryKind::Object,
        HistoryPolicyScope::Deployment,
    )
    .unwrap();
    let hold =
        HistoryRetentionHold::new(uuid::Uuid::new_v4(), key, at(1), Some(at(150)), principal)
            .unwrap();
    let initial = HistoryLifecycleControl::empty();
    let fence = HistoryReviewFence::new(
        uuid::Uuid::new_v4(),
        initial.authority().revision(),
        HistoryDeletionRevision::new(0).unwrap(),
    )
    .unwrap();
    let control = initial.create_hold(hold, fence).unwrap().next().clone();
    let fence = HistoryReviewFence::new(
        fence.incarnation(),
        control.authority().revision(),
        HistoryDeletionRevision::new(0).unwrap(),
    )
    .unwrap();
    let proposal = HistoryPolicyChange::new(
        key,
        HistoryPolicyRevision::new(0).unwrap(),
        age(0),
        HistoryPolicyApplication::Retrospective {
            closed_through: at(100),
        },
    )
    .unwrap();
    let preview = HistoryPolicyPreview::issue(
        principal,
        proposal.clone(),
        fence,
        at(101),
        HistoryPreviewImpact::new(HistoryPreviewCoverage::Bounded, 0, 0, Vec::new()).unwrap(),
    )
    .unwrap();
    let issued = control
        .issue_preview(preview.clone(), fence)
        .unwrap()
        .next()
        .clone();
    let change = issued.apply(
        HistoryPolicyApplyRequest::new(proposal, Some(preview.reference().clone())),
        principal,
        fence,
        at(if prepared { 101 } else { 151 }),
    );
    let result = if prepared {
        change.unwrap().validate_commit_at(at(151))
    } else {
        change.map(|_| ()).map_err(|error| match error {
            HistoryPolicyApplyError::Conflict(reason) => reason,
            HistoryPolicyApplyError::Invalid(error) => panic!("invalid proposal: {error}"),
        })
    };
    assert_eq!(result, Err(HistoryPolicyReviewConflict::StalePreview));
}

#[rstest]
#[case::before_expiry(399, Ok(()))]
#[case::at_expiry(400, Err(HistoryPolicyReviewConflict::PreviewExpired))]
#[case::after_expiry(401, Err(HistoryPolicyReviewConflict::PreviewExpired))]
fn prepared_policy_rechecks_review_lifetime_at_commit(
    #[case] now: i64,
    #[case] expected: Result<(), HistoryPolicyReviewConflict>,
) {
    let (preview, principal, fence) = preview_fixture();
    let control = HistoryLifecycleControl::empty()
        .issue_preview(preview.clone(), fence)
        .unwrap()
        .next()
        .clone();
    let change = control
        .apply(
            HistoryPolicyApplyRequest::new(
                preview.proposal().clone(),
                Some(preview.reference().clone()),
            ),
            principal,
            fence,
            at(101),
        )
        .unwrap();
    assert_eq!(change.validate_commit_at(at(now)), expected);
}
#[rstest]
#[case(serde_json::json!(null))]
#[case(serde_json::json!(10))]
fn explicit_deleted_age_must_be_a_decimal_string(#[case] value: serde_json::Value) {
    let proposal = serde_json::json!({"action":"replace_policy","family":"object","scope":{"kind":"deployment"},"expected_policy_revision":"0","binding":{"kind":"expire","trigger":{"kind":"age","age_seconds":"20","deleted_age_seconds":value},"minimum_age_seconds":"0"},"application":{"kind":"prospective"}});
    assert!(serde_json::from_value::<HistoryPolicyChange>(proposal).is_err());
}
#[rstest]
#[case("2026-11-03T10:00:00+01:00")]
#[case("2026-02-30T10:00:00Z")]
fn retrospective_cutoff_requires_a_real_utc_timestamp(#[case] value: &str) {
    assert!(
        serde_json::from_value::<HistoryPolicyApplication>(
            serde_json::json!({"kind":"retrospective","closed_through":value})
        )
        .is_err()
    );
}
#[test]
fn policy_audit_replay_retains_identity_and_original_occurrence() {
    let policies = apply(
        &HistoryPolicyCatalog::default(),
        HistoryPolicyScope::Deployment,
        age(10),
        HistoryPolicyApplication::Prospective,
        100,
    );
    let authority = HistoryLifecycleAuthority::empty()
        .apply(
            policies.records()[0].proposal().clone(),
            policies.records()[0].principal(),
            at(100),
        )
        .unwrap();
    let recovered: HistoryLifecycleAuthority =
        serde_json::from_slice(&serde_json::to_vec(&authority).unwrap()).unwrap();
    let original = authority
        .audit_events_since(&HistoryLifecycleAuthority::empty())
        .unwrap();
    let replay = recovered
        .audit_events_since(&HistoryLifecycleAuthority::empty())
        .unwrap();
    assert_eq!(original[0].event_id(), replay[0].event_id());
    assert_eq!(replay[0].occurred_at(), Some(at(100)));
}
#[test]
fn unchanged_hold_creation_has_no_additional_audit_fact() {
    let hold = HistoryRetentionHold::new(
        uuid::Uuid::new_v4(),
        HistoryPolicyKey::new(
            StorageIdentityHistoryKind::Object,
            HistoryPolicyScope::Deployment,
        )
        .unwrap(),
        at(1),
        None,
        PrincipalIdentity::generate(),
    )
    .unwrap();
    let authority = HistoryLifecycleAuthority::empty()
        .create_hold(hold.clone())
        .unwrap();
    assert!(
        authority
            .create_hold(hold)
            .unwrap()
            .audit_events_since(&authority)
            .unwrap()
            .is_empty()
    );
}
#[rstest]
#[case(false, 100, 101, true)]
#[case(false, 100, 50, false)]
#[case(true, 20, 101, true)]
#[case(true, 20, 50, false)]
#[case(true, 100, 101, false)]
fn size_combinations_follow_explicit_boolean_rule(
    #[case] and: bool,
    #[case] age_seconds: u64,
    #[case] measured: u64,
    #[case] eligible: bool,
) {
    let age_rule = HistoryAgeRule::new(HistoryRetentionSeconds::new(age_seconds).unwrap(), None);
    let size = HistorySizeRule::new(
        HistoryLogicalBytes::new(100).unwrap(),
        HistoryLogicalBytes::new(40).unwrap(),
    )
    .unwrap();
    let trigger = if and {
        HistoryExpiryTrigger::AgeAndSize {
            age: age_rule,
            size,
        }
    } else {
        HistoryExpiryTrigger::AgeOrSize {
            age: age_rule,
            size,
        }
    };
    let policies = apply(
        &HistoryPolicyCatalog::default(),
        HistoryPolicyScope::Deployment,
        HistoryPolicyBinding::Expire {
            trigger,
            minimum_age_seconds: HistoryRetentionSeconds::new(0).unwrap(),
        },
        HistoryPolicyApplication::Prospective,
        1,
    );
    let row = candidate(
        vec![HistoryScopeAttribution::new(resource(), None)],
        Some(HistoryRetentionAnchor::Closed(at(10))),
    );
    let policy = policies.resolve(row.family(), row.attributions()[0], row.anchor().unwrap());
    let pressure =
        HistorySizePressure::measure(&policy, HistoryLogicalBytes::new(measured).unwrap(), None)
            .unwrap();
    assert_eq!(
        row.inspect(&policies, at(50), false, &[pressure])
            .unwrap()
            .eligible(),
        eligible
    );
}

#[test]
fn hold_expiry_settlement_records_original_deadline_once() {
    let hold = HistoryRetentionHold::new(
        uuid::Uuid::new_v4(),
        HistoryPolicyKey::new(
            StorageIdentityHistoryKind::Object,
            HistoryPolicyScope::Deployment,
        )
        .unwrap(),
        at(1),
        Some(at(100)),
        PrincipalIdentity::generate(),
    )
    .unwrap();
    let created = HistoryLifecycleAuthority::empty()
        .create_hold(hold.clone())
        .unwrap();
    let expired = created
        .settle_expired_hold(hold.identity(), at(300))
        .unwrap();
    let events = expired.audit_events_since(&created).unwrap();
    assert_eq!(events[0].occurred_at(), Some(at(100)));
    assert!(
        expired
            .settle_expired_hold(hold.identity(), at(400))
            .unwrap()
            .audit_events_since(&expired)
            .unwrap()
            .is_empty()
    );
}

#[rstest]
#[case(false, 20, true)]
#[case(true, 100, false)]
fn conclusive_age_conditions_do_not_require_size_accounting(
    #[case] and: bool,
    #[case] seconds: u64,
    #[case] eligible: bool,
) {
    let age = HistoryAgeRule::new(HistoryRetentionSeconds::new(seconds).unwrap(), None);
    let size = HistorySizeRule::new(
        HistoryLogicalBytes::new(100).unwrap(),
        HistoryLogicalBytes::new(40).unwrap(),
    )
    .unwrap();
    let trigger = if and {
        HistoryExpiryTrigger::AgeAndSize { age, size }
    } else {
        HistoryExpiryTrigger::AgeOrSize { age, size }
    };
    let policies = apply(
        &HistoryPolicyCatalog::default(),
        HistoryPolicyScope::Deployment,
        HistoryPolicyBinding::Expire {
            trigger,
            minimum_age_seconds: HistoryRetentionSeconds::new(0).unwrap(),
        },
        HistoryPolicyApplication::Prospective,
        1,
    );
    let row = candidate(
        vec![HistoryScopeAttribution::new(resource(), None)],
        Some(HistoryRetentionAnchor::Closed(at(10))),
    );
    assert_eq!(
        row.inspect(&policies, at(50), false, &[])
            .unwrap()
            .eligible(),
        eligible
    );
}

#[test]
fn applied_review_audit_is_rebuilt_after_transient_preview_retirement() {
    let (preview, principal, fence) = preview_fixture();
    let initial = HistoryLifecycleControl::empty();
    let issued = initial
        .issue_preview(preview.clone(), fence)
        .unwrap()
        .next()
        .clone();
    let applied = issued
        .apply(
            HistoryPolicyApplyRequest::new(
                preview.proposal().clone(),
                Some(preview.reference().clone()),
            ),
            principal,
            fence,
            at(101),
        )
        .unwrap()
        .next()
        .clone();
    let original = issued.audit_events_since(&initial).unwrap();
    let replay = applied
        .authority()
        .audit_events_since(&HistoryLifecycleAuthority::empty())
        .unwrap();
    let review = replay
        .iter()
        .find(|event| event.event_id() == original[0].event_id())
        .unwrap();
    assert_eq!(review.metadata(), original[0].metadata());
    assert_eq!(review.occurred_at(), original[0].occurred_at());
}

#[test]
fn decoded_authority_reserves_a_terminal_revision_for_every_created_hold() {
    let hold = HistoryRetentionHold::new(
        Uuid::new_v4(),
        HistoryPolicyKey::new(
            StorageIdentityHistoryKind::Object,
            HistoryPolicyScope::Deployment,
        )
        .unwrap(),
        at(100),
        None,
        PrincipalIdentity::generate(),
    )
    .unwrap();
    let authority = HistoryLifecycleAuthority::empty()
        .create_hold(hold)
        .unwrap();
    let mut encoded = serde_json::to_value(authority).unwrap();
    let source = encoded["holds"][0].clone();
    let count = HistoryLifecycleAuthority::MAX_HOLD_REVISIONS / 2 + 1;
    encoded["holds"] = serde_json::Value::Array(
        (0..count)
            .map(|index| {
                let mut entry = source.clone();
                entry["operation"] = serde_json::json!(Uuid::new_v4());
                entry["revision"] = serde_json::json!((index + 1).to_string());
                entry["hold"]["identity"] = serde_json::json!(Uuid::new_v4());
                entry
            })
            .collect(),
    );
    encoded["revision"] = serde_json::json!(count.to_string());
    assert!(serde_json::from_value::<HistoryLifecycleAuthority>(encoded).is_err());
}

#[rstest]
#[case::exact(HistoryRecoveryExposureBudget::MAX_BYTES-2,true)]
#[case::oversized(HistoryRecoveryExposureBudget::MAX_BYTES-1,false)]
fn recovery_identity_encoding_is_bounded_without_partial_budget_advance(
    #[case] characters: usize,
    #[case] accepted: bool,
) {
    let mut budget = HistoryRecoveryExposureBudget::default();
    let json = serde_json::Value::String("x".repeat(characters));
    let result = budget.observe_json(&json);
    assert_eq!(result.is_ok(), accepted);
    if !accepted {
        assert_eq!(
            budget.remaining_bytes(),
            HistoryRecoveryExposureBudget::MAX_BYTES
        );
        assert_eq!(
            budget.remaining_rows(),
            HistoryRecoveryExposureBudget::MAX_ROWS
        );
    }
}

#[test]
fn recovery_row_exhaustion_is_not_complete_coverage() {
    let mut budget = HistoryRecoveryExposureBudget::default();
    for _ in 0..HistoryRecoveryExposureBudget::MAX_ROWS {
        budget.observe(0).unwrap();
    }
    assert!(budget.observe(0).is_err());
}

#[rstest]
#[case::same_fence(0, true)]
#[case::other_incarnation(1, false)]
#[case::other_revision(2, false)]
fn exposure_history_binding_requires_the_same_application_fence(
    #[case] mode: u8,
    #[case] accepted: bool,
) {
    use crate::{
        ApplicationExposureProof, ApplicationFence, ApplicationReapplication,
        DeletionCheckpointIdentity,
    };
    let fence = ApplicationFence::new(Uuid::new_v4(), 1).unwrap();
    let bound = match mode {
        1 => ApplicationFence::new(Uuid::new_v4(), 1).unwrap(),
        2 => ApplicationFence::new(fence.incarnation(), 2).unwrap(),
        _ => fence,
    };
    let history = HistoryExposureProtection::new(
        HistoryLifecycleAuthority::empty(),
        bound,
        DeletionCheckpointIdentity::new("a".repeat(64)).unwrap(),
    );
    let result = ApplicationExposureProof::new(ApplicationReapplication::new(fence), None)
        .unwrap()
        .with_history_protection(history);
    assert_eq!(result.is_ok(), accepted);
}

#[test]
fn exposure_protection_compares_exact_history_facts_not_revision_alone() {
    use crate::{ApplicationFence, DeletionCheckpointIdentity};
    let key = HistoryPolicyKey::new(
        StorageIdentityHistoryKind::Object,
        HistoryPolicyScope::Deployment,
    )
    .unwrap();
    let principal = PrincipalIdentity::generate();
    let hold = || HistoryRetentionHold::new(Uuid::new_v4(), key, at(100), None, principal).unwrap();
    let original = HistoryLifecycleAuthority::empty()
        .create_hold(hold())
        .unwrap();
    let divergent = HistoryLifecycleAuthority::empty()
        .create_hold(hold())
        .unwrap();
    assert_eq!(original.revision(), divergent.revision());
    let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
    let checkpoint = DeletionCheckpointIdentity::new("a".repeat(64)).unwrap();
    let proof = HistoryExposureProtection::new(original.clone(), fence, checkpoint.clone());
    assert!(proof.matches(&original, fence, &checkpoint));
    assert!(!proof.matches(&divergent, fence, &checkpoint));
    assert!(!proof.matches(
        &original,
        fence,
        &DeletionCheckpointIdentity::new("b".repeat(64)).unwrap()
    ));
}
