use super::*;
use crate::artifacts::{ArtifactIdentity, DestinationId};
use crate::{RuntimeRegistration, StorageIdentitySubject};
use hubuum_domain::IdentityReference;
use rstest::rstest;
use serde_json::json;

mod migration;

fn at(value: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(value, 0).unwrap()
}

#[rstest]
#[case::identical(1, [1; 32], true)]
#[case::different_manifest(1, [2; 32], false)]
#[case::different_format(2, [1; 32], false)]
fn one_publication_has_one_descriptor_per_version(
    #[case] format: u16,
    #[case] manifest: [u8; 32],
    #[case] accepted: bool,
) {
    let mut row = row();
    row.valid_to = Some(at(20));
    let object = ArtifactIdentity::new(DestinationId::generate());
    let descriptor = |format, manifest| {
        let location = ArtifactReference::from_catalog(object.clone(), manifest);
        HistoryArchiveDescriptor::new(&row, vec![], format, location).unwrap()
    };
    let first = descriptor(1, [1; 32]);
    let second = descriptor(format, manifest);
    let catalog = HistoryArchiveCatalog::empty(row.identity().resource());
    let result = catalog.publish(catalog.generation(), vec![first.clone(), second]);
    if accepted {
        assert_eq!(result.unwrap().versions(), &[first]);
    } else {
        assert_eq!(
            result.unwrap_err().kind(),
            crate::StorageErrorKind::InvalidInput
        );
    }
}

pub(super) fn row() -> HistoryArchiveRow {
    row_in(ResourceIdentity::generate())
}

fn row_in(resource: ResourceIdentity) -> HistoryArchiveRow {
    let identity = StorageRecordIdentity::new(resource, VersionIdentity::generate());
    let evidence = StorageIdentityEvidence::try_new(
        Some(StorageIdentitySubject::Resource {
            identity: IdentityReference::Known {
                identity: identity.resource(),
            },
            version: identity.version(),
        }),
        Default::default(),
    )
    .unwrap();
    HistoryArchiveRow::new(
        identity,
        at(10),
        None,
        json!({"id":1,"name":"collection","description":"","created_at":at(0),"updated_at":at(1),"revision":1,"logical_identity":evidence}),
    )
    .unwrap()
}
fn segment_member(
    resource: ResourceIdentity,
    source: &ArtifactReference,
) -> HistoryArchiveDescriptor {
    let mut row = row_in(resource);
    row.valid_to = Some(at(20));
    HistoryArchiveDescriptor::new(&row, vec![], 1, source.clone()).unwrap()
}

#[rstest]
#[case::ends_at_version_start(0, 10, false)]
#[case::overlaps_start(9, 11, true)]
#[case::exact_interval(10, 20, true)]
#[case::overlaps_end(19, 21, true)]
#[case::starts_at_version_end(20, 30, false)]
fn catalog_window_returns_overlapping_versions(
    #[case] from: i64,
    #[case] until: i64,
    #[case] member: bool,
) {
    let empty = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let source =
        ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [1; 32]);
    let descriptor = segment_member(empty.resource(), &source);
    let target = descriptor.identity();
    let catalog = empty.publish(empty.generation(), vec![descriptor]).unwrap();
    let observed = HistoryArchiveCatalogWindow::new(catalog.resource(), at(from), at(until))
        .unwrap()
        .review(&catalog, ApplicationFence::new(Uuid::new_v4(), 0).unwrap())
        .unwrap();
    assert_eq!(
        observed.targets(),
        if member {
            std::slice::from_ref(&target)
        } else {
            &[]
        }
    );
}

#[rstest]
#[case::adjacent(20, true)]
#[case::gap(21, true)]
#[case::overlap(19, false)]
fn catalog_timeline_plan_validates_the_intervals_before_filtering(
    #[case] second_start: i64,
    #[case] valid: bool,
) {
    let empty = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let source =
        ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [1; 32]);
    let first = segment_member(empty.resource(), &source);
    let mut second = row_in(empty.resource());
    second.valid_from = at(second_start);
    second.valid_to = Some(at(30));
    let second = HistoryArchiveDescriptor::new(&second, vec![], 1, source).unwrap();
    let catalog = empty
        .publish(empty.generation(), vec![second, first])
        .unwrap();
    let window = HistoryArchiveCatalogWindow::new(empty.resource(), at(9), at(31)).unwrap();
    match window.plan(&catalog) {
        Ok(plan) => {
            assert!(valid);
            assert_eq!(
                plan.members()
                    .iter()
                    .map(|m| m.valid_from())
                    .collect::<Vec<_>>(),
                [at(10), at(second_start)]
            );
        }
        Err(error) => {
            assert!(!valid);
            assert_eq!(error.kind(), crate::StorageErrorKind::Conflict);
            let review = window
                .review(&catalog, ApplicationFence::new(Uuid::new_v4(), 0).unwrap())
                .unwrap();
            assert_eq!(
                serde_json::to_value(review).unwrap()["catalog_intervals"],
                json!({"state":"overlapping"})
            );
        }
    }
}

#[rstest]
#[case::inside_one_member(11, 19, &[])]
#[case::internal_gap(10, 40, &[(20, 30)])]
#[case::both_edges(8, 42, &[(8, 10), (20, 30), (40, 42)])]
#[case::entire_window(20, 30, &[(20, 30)])]
fn catalog_timeline_keeps_uncovered_intervals(
    #[case] from: i64,
    #[case] until: i64,
    #[case] gaps: &[(i64, i64)],
) {
    let empty = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let source =
        ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [1; 32]);
    let first = segment_member(empty.resource(), &source);
    let mut second = row_in(empty.resource());
    second.valid_from = at(30);
    second.valid_to = Some(at(40));
    let catalog = empty
        .publish(
            empty.generation(),
            vec![
                first,
                HistoryArchiveDescriptor::new(&second, vec![], 1, source).unwrap(),
            ],
        )
        .unwrap();
    let plan = HistoryArchiveCatalogWindow::new(empty.resource(), at(from), at(until))
        .unwrap()
        .plan(&catalog)
        .unwrap();
    let expected: Vec<_> = gaps
        .iter()
        .map(|&(from, until)| at(from)..at(until))
        .collect();
    assert_eq!(plan.gaps(), expected);
}

#[rstest]
#[case::draining_source("source")]
#[case::already_replaced("replacement")]
#[case::other_destination("other")]
fn warm_migration_preview_classifies_the_current_location(#[case] location: &str) {
    let catalog = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let source = DestinationId::generate();
    let replacement = DestinationId::generate();
    let destination = match location {
        "source" => source,
        "replacement" => replacement,
        _ => DestinationId::generate(),
    };
    let reference = ArtifactReference::from_catalog(ArtifactIdentity::new(destination), [7; 32]);
    let descriptor = segment_member(catalog.resource(), &reference);
    let target = descriptor.identity();
    let window = HistoryArchiveCatalogWindow::new(
        catalog.resource(),
        descriptor.valid_from(),
        descriptor.valid_to(),
    )
    .unwrap();
    let catalog = catalog
        .publish(catalog.generation(), vec![descriptor])
        .unwrap();
    let selection: HistoryArchiveMigrationSelection = serde_json::from_value(
        json!({ "window":window,"source":source,"replacement":replacement }),
    )
    .unwrap();
    let review = serde_json::to_value(
        selection
            .preview(&catalog, ApplicationFence::new(Uuid::new_v4(), 0).unwrap())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        review["members"],
        json!([{
            "identity": target, "valid_from":window.interval().start, "valid_to":window.interval().end, "location":location,
        }])
    );
}

#[rstest]
#[case::new_source(true)]
#[case::new_replacement(false)]
fn warm_migration_preview_binds_both_destinations_even_for_an_empty_catalog(
    #[case] change_source: bool,
) {
    let catalog = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let window = HistoryArchiveCatalogWindow::new(catalog.resource(), at(1), at(5)).unwrap();
    let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
    let preview = |source: DestinationId, replacement: DestinationId| {
        let selection: HistoryArchiveMigrationSelection = serde_json::from_value(
            json!({ "window":window,"source":source,"replacement":replacement }),
        )
        .unwrap();
        serde_json::to_value(selection.preview(&catalog, fence).unwrap()).unwrap()["fingerprint"]
            .clone()
    };
    let source = DestinationId::generate();
    let replacement = DestinationId::generate();
    let changed = DestinationId::generate();
    let (next_source, next_replacement) = if change_source {
        (changed, replacement)
    } else {
        (source, changed)
    };
    assert_ne!(
        preview(source, replacement),
        preview(next_source, next_replacement)
    );
}

#[rstest]
#[case::same_fence(0, false, true)]
#[case::changed_deletion_revision(1, false, false)]
#[case::restored_application(0, true, false)]
fn warm_migration_confirmation_requires_the_reviewed_application(
    #[case] revision: i64,
    #[case] restored: bool,
    #[case] permitted: bool,
) {
    let catalog = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
    let selection: HistoryArchiveMigrationSelection = serde_json::from_value(json!({
        "window": HistoryArchiveCatalogWindow::new(catalog.resource(), at(1), at(5)).unwrap(),
        "source": DestinationId::generate(), "replacement": DestinationId::generate(),
    }))
    .unwrap();
    let review = selection.preview(&catalog, fence).unwrap();
    let incarnation = if restored {
        Uuid::new_v4()
    } else {
        fence.incarnation()
    };
    let current = ApplicationFence::new(incarnation, revision).unwrap();
    assert_eq!(
        selection
            .confirm(&catalog, current, review.fingerprint())
            .is_ok(),
        permitted
    );
}

#[rstest]
#[case::adjacent(20, true)]
#[case::overlapping(19, false)]
fn warm_migration_confirmation_checks_other_destinations_before_filtering(
    #[case] second_start: i64,
    #[case] permitted: bool,
) {
    let empty = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let location = |id| ArtifactReference::from_catalog(ArtifactIdentity::new(id), [1; 32]);
    let source = DestinationId::generate();
    let first = segment_member(empty.resource(), &location(source));
    let expected = first.identity();
    let mut second = row_in(empty.resource());
    second.valid_from = at(second_start);
    second.valid_to = Some(at(30));
    let second =
        HistoryArchiveDescriptor::new(&second, vec![], 1, location(DestinationId::generate()))
            .unwrap();
    let catalog = empty
        .publish(empty.generation(), vec![first, second])
        .unwrap();
    let selection: HistoryArchiveMigrationSelection = serde_json::from_value(json!({
        "window": HistoryArchiveCatalogWindow::new(catalog.resource(), at(9), at(31)).unwrap(),
        "source": source, "replacement": DestinationId::generate()
    }))
    .unwrap();
    let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
    let review = selection.preview(&catalog, fence).unwrap();
    match selection.confirm(&catalog, fence, review.fingerprint()) {
        Ok(plan) => {
            assert!(permitted);
            assert_eq!(
                plan.sources()
                    .members()
                    .iter()
                    .map(|member| member.identity())
                    .collect::<Vec<_>>(),
                [expected]
            );
        }
        Err(error) => {
            assert!(!permitted);
            assert_eq!(error.kind(), crate::StorageErrorKind::Conflict);
        }
    }
}

#[test]
fn catalog_window_rejects_unreviewable_size_without_truncating() {
    let empty = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let source =
        ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [1; 32]);
    let mut catalog = empty;
    for count in [crate::HistoryExpiryManifest::MAX_MEMBERS, 1] {
        let members = (0..count)
            .map(|_| segment_member(catalog.resource(), &source))
            .collect();
        catalog = catalog.publish(catalog.generation(), members).unwrap();
    }
    let result = HistoryArchiveCatalogWindow::new(catalog.resource(), at(10), at(20))
        .unwrap()
        .review(&catalog, ApplicationFence::new(Uuid::new_v4(), 0).unwrap());
    assert_eq!(
        result.unwrap_err().kind(),
        crate::StorageErrorKind::InputTooLarge
    );
}

#[rstest]
#[case::same_scope(true, false, false, false)]
#[case::different_interval(false, true, false, false)]
#[case::restored_image(false, false, true, false)]
#[case::later_deletion(false, false, false, true)]
fn even_an_empty_catalog_window_binds_the_original_review(
    #[case] matches: bool,
    #[case] later_start: bool,
    #[case] restored: bool,
    #[case] later_revision: bool,
) {
    let catalog = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let image = Uuid::new_v4();
    let observe = |start, incarnation, revision| {
        HistoryArchiveCatalogWindow::new(catalog.resource(), at(start), at(25))
            .unwrap()
            .review(
                &catalog,
                ApplicationFence::new(incarnation, revision).unwrap(),
            )
            .unwrap()
    };
    let original = serde_json::to_value(observe(10, image, 3)).unwrap();
    let expected = original["selection_fingerprint"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let observed = observe(
        if later_start { 11 } else { 10 },
        if restored { Uuid::new_v4() } else { image },
        if later_revision { 4 } else { 3 },
    );
    assert_eq!(observed.require_match(&expected).is_ok(), matches);
}

#[rstest]
#[case::original(10, true, true)]
#[case::another_interval_with_same_members(11, true, false)]
#[case::different_confirmation(10, false, false)]
fn resuming_withdrawal_requires_the_approved_window_and_fingerprint(
    #[case] from: i64,
    #[case] original_fingerprint: bool,
    #[case] accepted: bool,
) {
    let catalog = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
    let window =
        |from| HistoryArchiveCatalogWindow::new(catalog.resource(), at(from), at(20)).unwrap();
    let original = window(10).review(&catalog, fence).unwrap().confirmation();
    let confirmed = if original_fingerprint {
        original.fingerprint().parse().unwrap()
    } else {
        window(12)
            .review(&catalog, fence)
            .unwrap()
            .confirmation()
            .fingerprint()
            .parse()
            .unwrap()
    };
    assert_eq!(
        original.require_request(window(from), &confirmed).is_ok(),
        accepted
    );
}

#[test]
fn admission_rechecks_every_window_member_even_at_the_same_generation() {
    let empty = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let source =
        ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [1; 32]);
    let reviewed = segment_member(empty.resource(), &source);
    let later = segment_member(empty.resource(), &source);
    let original = empty
        .publish(empty.generation(), vec![reviewed.clone()])
        .unwrap();
    let changed = empty
        .publish(empty.generation(), vec![reviewed, later])
        .unwrap();
    let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
    let window = HistoryArchiveCatalogWindow::new(empty.resource(), at(10), at(20)).unwrap();
    let confirmed = window.review(&original, fence).unwrap().confirmation();
    assert_eq!(original.generation(), changed.generation());
    assert_eq!(
        confirmed.check_catalog(&changed, fence).unwrap_err().kind(),
        crate::StorageErrorKind::Conflict
    );
}

#[rstest]
#[case::current(false)]
#[case::displaced(true)]
fn reviewing_shared_archive_members_binds_the_other_versions(#[case] displaced: bool) {
    let empty = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let fence = ApplicationFence::new(Uuid::new_v4(), 0).unwrap();
    let shared =
        ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [1; 32]);
    let elsewhere =
        ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [2; 32]);
    let selected = segment_member(
        empty.resource(),
        if displaced { &elsewhere } else { &shared },
    );
    let first = segment_member(empty.resource(), &shared);
    let second = segment_member(empty.resource(), &shared);
    let observe = |entries| {
        let catalog = empty.publish(empty.generation(), entries).unwrap();
        HistoryArchiveCopyHistory::from_sources(
            selected.identity(),
            fence,
            &catalog,
            [],
            [shared.clone()],
            [],
        )
        .unwrap()
    };
    let before = observe(vec![selected.clone(), first.clone()]);
    assert_eq!(before.other_catalogued_versions(), 1);
    let reordered = observe(vec![first, selected.clone()]);
    assert_eq!(
        before.inventory_fingerprint(),
        reordered.inventory_fingerprint()
    );
    let replaced = observe(vec![selected.clone(), second]);
    assert_eq!(
        before.other_catalogued_versions(),
        replaced.other_catalogued_versions()
    );
    assert_ne!(
        before.inventory_fingerprint(),
        replaced.inventory_fingerprint()
    );
}

#[rstest]
#[case::current(false)]
#[case::displaced(true)]
fn review_rejects_conflicting_manifests_for_one_physical_segment(#[case] displaced: bool) {
    let empty = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let source = ArtifactIdentity::new(DestinationId::generate());
    let first = ArtifactReference::from_catalog(source.clone(), [1; 32]);
    let second = ArtifactReference::from_catalog(source, [2; 32]);
    let selected = segment_member(empty.resource(), &first);
    let other = segment_member(empty.resource(), &second);
    let mut members = vec![other];
    if !displaced {
        members.push(selected.clone());
    }
    let catalog = empty.publish(empty.generation(), members).unwrap();
    let inventory = HistoryArchiveCopyHistory::from_sources(
        selected.identity(),
        ApplicationFence::new(Uuid::new_v4(), 0).unwrap(),
        &catalog,
        [],
        [first],
        [],
    );
    assert_eq!(
        inventory.unwrap_err().kind(),
        crate::StorageErrorKind::Conflict
    );
}

#[test]
fn review_of_an_independent_segment_is_available_when_other_manifests_conflict() {
    let empty = HistoryArchiveCatalog::empty(ResourceIdentity::generate());
    let source = ArtifactIdentity::new(DestinationId::generate());
    let members = [[1; 32], [2; 32]].map(|manifest| {
        segment_member(
            empty.resource(),
            &ArtifactReference::from_catalog(source.clone(), manifest),
        )
    });
    let selected = segment_member(
        empty.resource(),
        &ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [3; 32]),
    );
    let mut entries = Vec::from(members);
    entries.push(selected.clone());
    let catalog = empty.publish(empty.generation(), entries).unwrap();
    let review = HistoryArchiveCopyHistory::from_locations(
        selected.identity(),
        ApplicationFence::new(Uuid::new_v4(), 0).unwrap(),
        &catalog,
        [],
    )
    .unwrap();
    assert_eq!(review.other_catalogued_versions(), 0);
}

#[test]
fn a_shared_segment_with_more_than_one_thousand_survivors_needs_another_publication() {
    let mut budget = HistoryArchivePublicationBudget::default();
    let mut samples = Vec::new();
    let resource = ResourceIdentity::generate();
    let source =
        ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [1; 32]);
    for _ in 0..=HISTORY_ARCHIVE_BATCH_ROWS {
        let mut row = row_in(resource);
        row.valid_to = Some(at(20));
        let descriptor = HistoryArchiveDescriptor::new(&row, vec![], 1, source.clone()).unwrap();
        samples.push((descriptor, row));
    }
    let (last, first_batch) = samples.split_last().unwrap();
    for (descriptor, row) in first_batch {
        assert!(budget.try_include(descriptor, row).unwrap());
    }
    assert!(!budget.try_include(&last.0, &last.1).unwrap());
    assert!(
        HistoryArchivePublicationBudget::default()
            .try_include(&last.0, &last.1)
            .unwrap()
    );
}

fn permit() -> StorageExecutionPermit {
    StorageExecutionPermit::new(
        Some(RuntimeRegistration::generate().owner()),
        ApplicationFence::new(Uuid::new_v4(), 0).unwrap(),
    )
}

fn capture() -> (HistoryArchiveCapture, StorageExecutionPermit) {
    let row = row();
    let permit = permit();
    let request = HistoryArchiveCaptureRequest::new(
        PrincipalIdentity::generate(),
        HistoryArchiveSelection::new(
            StorageBackupHistorySection::CollectionHistory,
            row.identity().resource(),
            HistoryArchivePoint::Exact {
                version: row.identity().version(),
            },
        ),
        HistoryArchiveCatalogGeneration::default(),
        at(100),
    );
    (
        HistoryArchiveCapture::capture(
            request,
            &HistoryArchiveCatalog::empty(row.identity().resource()),
            &permit,
            HistoryArchiveInput::Available(row),
            at(50),
        )
        .unwrap(),
        permit,
    )
}

#[rstest]
#[case::nil_id("id",json!(Uuid::nil()))]
#[case::nil_owner("runtime",json!(Uuid::nil()))]
#[case::negative_generation("generation",json!(-1))]
#[case::work_overflow("reserved_read_bytes",json!(HISTORY_ARCHIVE_READ_BYTES+1))]
#[case::null_group("read_budget_root",json!(null))]
#[case::nil_group("read_budget_root",json!(Uuid::nil()))]
#[case::unregistered_group("read_budget_root",json!(Uuid::new_v4()))]
#[case::renewed_lifetime("available_until",json!(at(50)+Duration::hours(49)))]
#[test]
fn persisted_capture_rejects_malformed_invariants(#[case] key: &str, #[case] value: Value) {
    let (capture, _) = capture();
    let mut encoded = serde_json::to_value(capture).unwrap();
    encoded[key] = value;
    assert!(serde_json::from_value::<HistoryArchiveCapture>(encoded).is_err());
}
#[test]
fn restored_application_cannot_reuse_capture_even_with_same_logical_identity() {
    let (capture, permit) = capture();
    let restored = StorageExecutionPermit::new(
        permit.owner().cloned(),
        ApplicationFence::new(Uuid::new_v4(), 0).unwrap(),
    );
    assert!(
        capture
            .validate_access(capture.principal(), &restored)
            .is_err()
    );
}
#[test]
fn later_deletion_revision_cannot_refresh_capture() {
    let (capture, permit) = capture();
    let later = StorageExecutionPermit::new(
        permit.owner().cloned(),
        ApplicationFence::new(permit.fence().incarnation(), 1).unwrap(),
    );
    assert!(
        capture
            .validate_access(capture.principal(), &later)
            .is_err()
    );
}
#[rstest]
#[case::ready(99, HistoryArchiveCoverageState::Complete)]
#[case::deadline(100, HistoryArchiveCoverageState::Expired)]
#[case::later(101, HistoryArchiveCoverageState::Expired)]
#[test]
fn original_lifetime_is_not_renewed_by_read_work(
    #[case] now: i64,
    #[case] expected: HistoryArchiveCoverageState,
) {
    let (mut capture, _) = capture();
    capture.reserve(1024, at(60)).unwrap();
    assert_eq!(capture.coverage(at(now)), expected);
}
#[test]
fn encoded_row_limit_counts_json_escaping() {
    let row = row();
    let mut payload = row.payload().clone();
    payload["description"] = json!("\n".repeat(HISTORY_ARCHIVE_ROW_BYTES / 2));
    assert_eq!(
        HistoryArchiveRow::new(row.identity(), row.valid_from(), None, payload)
            .unwrap_err()
            .kind(),
        crate::StorageErrorKind::InputTooLarge
    );
}
#[test]
fn cumulative_work_is_persisted_and_cannot_wrap() {
    let (mut capture, permit) = capture();
    capture.reserve(HISTORY_ARCHIVE_READ_BYTES, at(60)).unwrap();
    let mut restored: HistoryArchiveCapture = serde_json::from_slice(
        &history_archive_encoded_bytes(&capture, HISTORY_ARCHIVE_CAPTURE_BYTES).unwrap(),
    )
    .unwrap();
    restored
        .validate_access(restored.principal(), &permit)
        .unwrap();
    assert!(restored.reserve(u64::MAX, at(60)).is_err());
}

#[test]
fn default_archive_lifetime_uses_the_storage_capture_clock_once() {
    let (original, permit) = capture();
    let request = HistoryArchiveCaptureRequest::with_default_lifetime(
        original.principal(),
        original.selection().clone(),
        original.generation(),
    );
    let catalog = HistoryArchiveCatalog::empty(original.selection().resource());
    let now = at(50);
    let capture = HistoryArchiveCapture::capture(
        request.clone(),
        &catalog,
        &permit,
        HistoryArchiveInput::Available(original.hot().unwrap().clone()),
        now,
    )
    .unwrap();
    let deadline = now + Duration::hours(48);
    assert_eq!(capture.available_until(), deadline);
    let error = capture.staging_budget_error();
    let evidence = error.history_archive_budget_evidence().unwrap();
    evidence
        .validate_request(&request, &permit, deadline - Duration::seconds(1))
        .unwrap();
    assert!(
        evidence
            .validate_request(&request, &permit, deadline)
            .is_err()
    );
}

#[test]
fn staging_budget_evidence_is_bounded_and_redacted() {
    let (capture, permit) = capture();
    let request = HistoryArchiveCaptureRequest::new(
        capture.principal(),
        capture.selection().clone(),
        capture.generation(),
        capture.available_until(),
    );
    let error = capture.staging_budget_error();
    assert_eq!(error.kind(), crate::StorageErrorKind::InputTooLarge);
    let evidence = error.history_archive_budget_evidence().unwrap();
    evidence
        .validate_request(&request, &permit, at(60))
        .unwrap();
    let text = format!("{error:?} {error}");
    assert!(!text.contains(capture.authorization().unwrap().name()));
    assert!(!text.contains(&capture.runtime.to_string()));
    assert!(!text.contains(&capture.principal().to_string()));
    assert!(std::mem::size_of::<HistoryArchiveBudgetEvidence>() + 4096 <= 8192);
}

#[rstest]
#[case::principal("principal")]
#[case::selection("selection")]
#[case::generation("generation")]
#[case::deadline("deadline")]
#[case::owner("owner")]
#[case::fence("fence")]
#[case::expired("expired")]
#[case::clock_regression("clock")]
#[case::read_group("group")]
#[test]
fn staging_budget_evidence_rejects_changed_bindings(#[case] changed: &str) {
    let (capture, mut permit) = capture();
    let error = capture.staging_budget_error();
    let mut request = HistoryArchiveCaptureRequest::new(
        capture.principal(),
        capture.selection().clone(),
        capture.generation(),
        capture.available_until(),
    );
    let mut now = at(60);
    match changed {
        "principal" => request.principal = PrincipalIdentity::generate(),
        "selection" => request.selection.resource = ResourceIdentity::generate(),
        "generation" => request.generation = HistoryArchiveCatalogGeneration(1),
        "deadline" => request.available_until = Some(at(101)),
        "owner" => {
            permit = StorageExecutionPermit::new(
                Some(RuntimeRegistration::generate().owner()),
                permit.fence(),
            )
        }
        "fence" => {
            permit = StorageExecutionPermit::new(
                permit.owner().cloned(),
                ApplicationFence::new(Uuid::new_v4(), 0).unwrap(),
            )
        }
        "expired" => now = at(100),
        "clock" => now = at(49),
        "group" => request = request.with_read_group(HistoryArchiveReadGroup::start()),
        _ => unreachable!(),
    }
    assert!(
        error
            .history_archive_budget_evidence()
            .unwrap()
            .validate_request(&request, &permit, now)
            .is_err()
    );
}

pub(super) fn retained_fixture() -> (
    HistoryArchiveRow,
    HistoryArchiveCatalog,
    HistoryArchiveCaptureRequest,
) {
    use crate::artifacts::{ArtifactIdentity, DestinationId};

    let original = row();
    let mut payload = original.payload().clone();
    payload["description"] = json!("x".repeat(64 * 1024));
    let row = HistoryArchiveRow::new(original.identity(), at(10), Some(at(20)), payload).unwrap();
    let empty = HistoryArchiveCatalog::empty(row.identity().resource());
    let descriptor = HistoryArchiveDescriptor::new(
        &row,
        Vec::new(),
        3,
        ArtifactReference::from_catalog(ArtifactIdentity::new(DestinationId::generate()), [42; 32]),
    )
    .unwrap();
    let catalog = empty.publish(empty.generation(), vec![descriptor]).unwrap();
    let request = HistoryArchiveCaptureRequest::new(
        PrincipalIdentity::generate(),
        HistoryArchiveSelection::new(
            StorageBackupHistorySection::CollectionHistory,
            row.identity().resource(),
            HistoryArchivePoint::AsOf { at: at(15) },
        ),
        catalog.generation(),
        at(100),
    );
    (row, catalog, request)
}

fn retained_capture(compact: bool) -> (HistoryArchiveCapture, HistoryArchiveRow) {
    let (row, catalog, request) = retained_fixture();
    let request = if compact {
        request.for_retained_read()
    } else {
        request
    };
    let capture = HistoryArchiveCapture::capture(
        request,
        &catalog,
        &permit(),
        HistoryArchiveInput::Available(row.clone()),
        at(50),
    )
    .unwrap();
    (capture, row)
}

#[rstest]
#[case::missing(false, HistoryArchiveCoverageState::Unavailable)]
#[case::substituted(true, HistoryArchiveCoverageState::Corrupt)]
fn retained_read_requires_the_original_primary_at_capture(
    #[case] substituted: bool,
    #[case] expected: HistoryArchiveCoverageState,
) {
    let (row, catalog, request) = retained_fixture();
    let input = if substituted {
        let mut payload = row.payload().clone();
        payload["description"] = json!("different source content");
        HistoryArchiveInput::Available(
            HistoryArchiveRow::new(row.identity(), row.valid_from(), row.valid_to(), payload)
                .unwrap(),
        )
    } else {
        HistoryArchiveInput::Unavailable
    };
    let capture = HistoryArchiveCapture::capture(
        request.for_retained_read(),
        &catalog,
        &permit(),
        input,
        at(50),
    )
    .unwrap();
    assert_eq!(capture.coverage(at(50)), expected);
    assert!(
        capture
            .resolve_retained_row(row.identity(), at(10)..at(20), &[], row.payload().clone())
            .is_err()
    );
}

#[rstest]
#[case::original_full_capture(false)]
#[case::verified_primary(true)]
#[test]
fn persisted_primary_reconstructs_the_original_row(#[case] compact: bool) {
    let (capture, row) = retained_capture(compact);
    let encoded = serde_json::to_vec(&capture).unwrap();
    let document: Value = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(
        document.pointer("/hot/verified_primary_v1").is_some(),
        compact
    );
    assert_eq!(document.pointer("/hot/payload").is_some(), !compact);
    assert_eq!(encoded.len() < 8192, compact);
    let restored: HistoryArchiveCapture = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(restored.hot().is_none(), compact);
    assert_eq!(
        restored
            .resolve_retained_row(row.identity(), at(10)..at(20), &[], row.payload().clone())
            .unwrap(),
        row
    );
}

#[rstest]
#[case::missing_pin("archive", Value::Null)]
#[case::authorization_name("authorization.name", json!("other"))]
#[case::observed_name("hot.verified_primary_v1.authorization.name", json!("other"))]
#[case::observed_interval("hot.verified_primary_v1.valid_to", json!(at(16)))]
#[case::changed_selection("selection.point.at", json!(at(23)))]
#[case::unsupported_format("archive.format_version", json!(99))]
#[case::dependencies("archive.dependencies", json!([VersionIdentity::generate()]))]
#[case::content_commitment("hot.verified_primary_v1.payload_digest", json!(vec![0u8; 32]))]
#[test]
fn persisted_read_proof_rejects_a_substituted_binding(#[case] path: &str, #[case] value: Value) {
    let (capture, _) = retained_capture(true);
    let mut document = serde_json::to_value(capture).unwrap();
    let pointer = format!("/{}", path.replace('.', "/"));
    *document.pointer_mut(&pointer).expect("existing binding") = value;
    assert!(serde_json::from_value::<HistoryArchiveCapture>(document).is_err());
}

#[test]
fn full_and_verified_primary_encodings_cannot_be_combined() {
    let (capture, row) = retained_capture(true);
    let mut document = serde_json::to_value(capture).unwrap();
    let full = serde_json::to_value(row).unwrap();
    document["hot"]
        .as_object_mut()
        .unwrap()
        .extend(full.as_object().unwrap().clone());
    assert!(serde_json::from_value::<HistoryArchiveCapture>(document).is_err());
}

#[rstest]
#[case::identity("identity")]
#[case::interval("interval")]
#[case::dependencies("dependencies")]
#[case::content("content")]
#[case::timestamp_spelling("timestamp")]
#[test]
fn retained_row_requires_the_original_verified_frame(#[case] changed: &str) {
    let (capture, row) = retained_capture(true);
    let mut identity = row.identity();
    let mut interval = at(10)..at(20);
    let mut dependencies = Vec::new();
    let mut payload = row.payload().clone();
    match changed {
        "identity" => {
            identity = StorageRecordIdentity::new(identity.resource(), VersionIdentity::generate())
        }
        "interval" => interval.end = at(19),
        "dependencies" => dependencies.push(VersionIdentity::generate()),
        "content" => payload["description"] = json!("substituted"),
        "timestamp" => payload["created_at"] = json!("1970-01-01T00:00:00+00:00"),
        _ => unreachable!(),
    }
    assert!(
        capture
            .resolve_retained_row(identity, interval, &dependencies, payload)
            .is_err()
    );
}

#[test]
fn legacy_failed_archive_request_without_an_original_scope_has_no_collection_audit_fact() {
    let evidence = StorageIdentityEvidence::try_new(None, Default::default()).unwrap();
    assert!(
        evidence
            .archive_request_failed_event(Utc::now())
            .unwrap()
            .is_none()
    );
}
