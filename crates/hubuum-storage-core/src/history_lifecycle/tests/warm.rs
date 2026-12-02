use super::*;

#[rstest]
#[case::omitted(None, true)]
#[case::inherit(Some(HistoryWarmArchiveBinding::Inherit {}), true)]
#[case::keep_hot(Some(HistoryWarmArchiveBinding::KeepHot {}), false)]
fn collection_warm_policy_resolves_separately_from_expiry(
    #[case] scoped: Option<HistoryWarmArchiveBinding>,
    #[case] uses_deployment: bool,
) {
    use crate::artifacts::DestinationId;
    let collection = resource();
    let catalog = HistoryPolicyCatalog::default();
    let key = |scope| HistoryPolicyKey::new(StorageIdentityHistoryKind::Collection, scope).unwrap();
    let proposal = |key, revision, binding| {
        HistoryPolicyChange::new(
            key,
            HistoryPolicyRevision::new(revision).unwrap(),
            binding,
            HistoryPolicyApplication::Prospective,
        )
        .unwrap()
    };
    let deployment = HistoryPolicyScope::Deployment;
    let locality = HistoryPolicyScope::Collection {
        identity: collection,
    };
    let binding = HistoryWarmArchiveBinding::Archive {
        destination: DestinationId::generate(),
        trigger: HistoryExpiryTrigger::Age {
            age_seconds: HistoryRetentionSeconds::new(300).unwrap(),
            deleted_age_seconds: None,
        },
    };
    let principal = PrincipalIdentity::generate();
    let change = proposal(key(deployment), 0, HistoryPolicyBinding::Indefinite)
        .with_warm_archive(binding.clone())
        .unwrap();
    let catalog = catalog.append(change, principal, at(1)).unwrap();
    let change = proposal(key(locality), 0, age(1000));
    let change = match scoped {
        Some(rule) => change.with_warm_archive(rule).unwrap(),
        None => change,
    };
    let catalog = catalog.append(change, principal, at(2)).unwrap();
    // Existing policy clients can still submit an expiry-only replacement.
    let catalog = catalog
        .append(proposal(key(locality), 2, age(900)), principal, at(3))
        .unwrap();
    let restored: HistoryPolicyCatalog =
        serde_json::from_value(serde_json::to_value(catalog).unwrap()).unwrap();
    let anchor = HistoryRetentionAnchor::Closed(at(4));
    let (record, effective) = restored.warm_archive_at(collection, anchor).unwrap();
    assert_eq!(
        effective,
        if uses_deployment {
            &binding
        } else {
            &HistoryWarmArchiveBinding::KeepHot {}
        }
    );
    assert_eq!(
        record.revision().value(),
        if uses_deployment { 1 } else { 2 }
    );
    let expiry = restored.resolve(
        StorageIdentityHistoryKind::Collection,
        HistoryScopeAttribution::new(collection, None),
        anchor,
    );
    assert_eq!(expiry.binding(), &age(900));
}

#[rstest]
#[case::age_due("closed", "age", true, 1, 0, 0)]
#[case::age_not_due("closed", "later", true, 0, 0, 0)]
#[case::and_needs_size("closed", "and", true, 0, 1, 0)]
#[case::or_already_due("closed", "or", true, 1, 0, 0)]
#[case::accounting_unavailable("closed", "size", true, 0, 1, 0)]
#[case::original_expiry_needs_size("expiry_size", "age", true, 0, 1, 0)]
#[case::destination_unavailable("closed", "age", false, 0, 0, 1)]
#[case::already_expired("expired", "age", true, 0, 0, 0)]
#[case::open("open", "age", true, 0, 0, 0)]
#[case::deletion_marker("deleted", "age", true, 0, 0, 0)]
#[case::retained_dependency("dependency", "age", true, 0, 0, 0)]
#[case::unknown_attribution("unattributed", "age", true, 0, 0, 0)]
#[case::hold("held", "age", true, 0, 0, 0)]
fn warm_archive_review_observes_only_retained_closed_collections(
    #[case] source: &str,
    #[case] rule: &str,
    #[case] configured: bool,
    #[case] eligible: u32,
    #[case] missing_size: u32,
    #[case] missing_destination: u32,
) {
    use crate::artifacts::DestinationId;
    let target = StorageRecordIdentity::new(resource(), VersionIdentity::generate());
    let collection = target.resource();
    let destination = DestinationId::generate();
    let principal = PrincipalIdentity::generate();
    let key = HistoryPolicyKey::new(
        StorageIdentityHistoryKind::Collection,
        HistoryPolicyScope::Collection {
            identity: collection,
        },
    )
    .unwrap();
    let seconds = HistoryRetentionSeconds::new(if rule == "later" { 5 } else { 2 }).unwrap();
    let age_rule = HistoryAgeRule::new(seconds, None);
    let upper = HistoryLogicalBytes::new(100).unwrap();
    let lower = HistoryLogicalBytes::new(50).unwrap();
    let size = HistorySizeRule::new(upper, lower).unwrap();
    let by_size = HistoryExpiryTrigger::LogicalSize {
        upper_logical_bytes: upper,
        lower_logical_bytes: lower,
    };
    let trigger = match rule {
        "and" => HistoryExpiryTrigger::AgeAndSize {
            age: age_rule,
            size,
        },
        "or" => HistoryExpiryTrigger::AgeOrSize {
            age: age_rule,
            size,
        },
        "size" => by_size.clone(),
        _ => HistoryExpiryTrigger::Age {
            age_seconds: seconds,
            deleted_age_seconds: None,
        },
    };
    let expiry = match source {
        "expired" => age(1),
        "expiry_size" => HistoryPolicyBinding::Expire {
            trigger: by_size,
            minimum_age_seconds: HistoryRetentionSeconds::new(0).unwrap(),
        },
        _ => HistoryPolicyBinding::Indefinite,
    };
    let proposal = HistoryPolicyChange::new(
        key,
        HistoryPolicyRevision::new(0).unwrap(),
        expiry,
        HistoryPolicyApplication::Retrospective {
            closed_through: at(5),
        },
    )
    .unwrap()
    .with_warm_archive(HistoryWarmArchiveBinding::Archive {
        destination,
        trigger: trigger.clone(),
    })
    .unwrap();
    let mut authority = HistoryLifecycleAuthority::default();
    if source == "held" {
        let hold = HistoryRetentionHold::new(Uuid::new_v4(), key, at(1), None, principal).unwrap();
        authority = authority.create_hold(hold).unwrap();
    }
    let policies = authority
        .policies()
        .append(proposal.clone(), principal, at(7))
        .unwrap();
    let anchor = match source {
        "open" => None,
        "deleted" => Some(HistoryRetentionAnchor::Deleted(at(5))),
        _ => Some(HistoryRetentionAnchor::Closed(at(5))),
    };
    let attribution = if source == "unattributed" {
        vec![]
    } else {
        vec![HistoryScopeAttribution::new(collection, None)]
    };
    let candidate = HistoryExpiryCandidate::new(
        key.family(),
        target,
        anchor,
        attribution,
        source == "dependency",
    )
    .unwrap();
    let scanned = HistoryLifecycleScanResult::new(vec![candidate], 1, true, 0).unwrap();
    let impact = scanned
        .review(
            key,
            &policies,
            &authority,
            at(7),
            configured.then_some(destination),
        )
        .unwrap();
    let fence = HistoryReviewFence::new(
        Uuid::new_v4(),
        authority.revision(),
        HistoryDeletionRevision::new(0).unwrap(),
    )
    .unwrap();
    let preview = HistoryPolicyPreview::issue(principal, proposal, fence, at(7), impact).unwrap();
    let mut wire = serde_json::to_value(&preview).unwrap();
    let warm = preview.impact().warm_archive().unwrap();
    assert_eq!(
        (
            warm.eligible_observed(),
            warm.accounting_unavailable(),
            warm.destination_unavailable()
        ),
        (eligible, missing_size, missing_destination)
    );
    assert_eq!(
        serde_json::from_value::<HistoryPolicyPreview>(wire.clone()).unwrap(),
        preview
    );
    if eligible == 1 {
        let sample = &warm.samples()[0];
        assert_eq!(sample.target(), target);
        assert_eq!(sample.destination(), destination);
        assert_eq!(sample.closed_at(), at(5));
        assert_eq!(sample.policy().key(), key);
        assert_eq!(sample.trigger(), &trigger);
        wire["impact"]["warm_archive"]["samples"][0]["closed_at"] = serde_json::json!(at(6));
        assert!(serde_json::from_value::<HistoryPolicyPreview>(wire).is_err());
    }
}

#[rstest]
#[case::unapplied(false, None, 7, false, None)]
#[case::before_expiry(true, None, 7, true, Some(15))]
#[case::due_for_expiry(true, None, 15, false, None)]
#[case::hold_approaching(true, Some(8), 7, true, Some(8))]
#[case::hold_in_force(true, Some(8), 8, false, None)]
fn worker_selection_uses_installed_policy_and_original_deadlines(
    #[case] install: bool,
    #[case] hold_at: Option<i64>,
    #[case] now: i64,
    #[case] eligible: bool,
    #[case] recheck_at: Option<i64>,
) {
    use crate::artifacts::DestinationId;
    let destination = DestinationId::generate();
    let principal = PrincipalIdentity::generate();
    let collection = resource();
    let key = HistoryPolicyKey::new(
        StorageIdentityHistoryKind::Collection,
        HistoryPolicyScope::Collection {
            identity: collection,
        },
    )
    .unwrap();
    let proposal = HistoryPolicyChange::new(
        key,
        HistoryPolicyRevision::new(0).unwrap(),
        age(10),
        HistoryPolicyApplication::Prospective,
    )
    .unwrap()
    .with_warm_archive(HistoryWarmArchiveBinding::Archive {
        destination,
        trigger: HistoryExpiryTrigger::Age {
            age_seconds: HistoryRetentionSeconds::new(0).unwrap(),
            deleted_age_seconds: None,
        },
    })
    .unwrap();
    let image = Uuid::new_v4();
    let snapshot = |control, now| {
        HistoryLifecycleSnapshot::new(
            control,
            image,
            HistoryDeletionRevision::new(0).unwrap(),
            at(now),
        )
        .unwrap()
    };
    let mut current = snapshot(HistoryLifecycleControl::empty(), 1);
    if install {
        let change = current
            .control()
            .apply(
                HistoryPolicyApplyRequest::new(proposal, None),
                principal,
                current.fence(),
                at(1),
            )
            .unwrap();
        current = snapshot(change.next().clone(), now);
    }
    if let Some(hold_at) = hold_at {
        let hold =
            HistoryRetentionHold::new(Uuid::new_v4(), key, at(hold_at), None, principal).unwrap();
        let change = current
            .control()
            .create_hold(hold, current.fence())
            .unwrap();
        current = snapshot(change.next().clone(), now);
    }
    let current = snapshot(current.control().clone(), now);
    let candidate = HistoryExpiryCandidate::new(
        key.family(),
        StorageRecordIdentity::new(collection, VersionIdentity::generate()),
        Some(HistoryRetentionAnchor::Closed(at(5))),
        vec![HistoryScopeAttribution::new(collection, None)],
        false,
    )
    .unwrap();
    let selected = current
        .select_warm_archive(&candidate, destination)
        .unwrap();
    assert_eq!(selected.is_some(), eligible);
    assert_eq!(
        selected.and_then(|selection| selection.recheck_at()),
        recheck_at.map(at)
    );
}

#[rstest]
#[case::null(serde_json::Value::Null)]
#[case::unknown_keep_hot_field(serde_json::json!({"kind":"keep_hot","unexpected":true}))]
#[case::unknown_inherit_field(serde_json::json!({"kind":"inherit","destination":"dangling"}))]
#[case::inverted_thresholds(serde_json::json!({"kind":"archive","destination":Uuid::new_v4(),"trigger":{"kind":"logical_size","upper_logical_bytes":"1","lower_logical_bytes":"2"}}))]
fn warm_archive_proposal_rejects_malformed_bindings(#[case] value: serde_json::Value) {
    let mut proposal = serde_json::json!({
        "family":"collection","scope":{"kind":"deployment"},"action":"replace_policy",
        "expected_policy_revision":"0","application":{"kind":"prospective"},"binding":{"kind":"indefinite"}
    });
    let legacy: HistoryPolicyChange = serde_json::from_value(proposal.clone()).unwrap();
    assert_eq!(serde_json::to_value(legacy).unwrap(), proposal);
    proposal["warm_archive"] = value;
    assert!(serde_json::from_value::<HistoryPolicyChange>(proposal).is_err());
}
