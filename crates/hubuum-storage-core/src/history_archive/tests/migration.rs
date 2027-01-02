use super::*;
use crate::{
    HistoryDeletionRevision, HistoryExpiryCandidate, HistoryExpiryTrigger, HistoryLifecycleControl,
    HistoryLifecycleSnapshot, HistoryPolicyApplication, HistoryPolicyApplyRequest,
    HistoryPolicyBinding, HistoryPolicyChange, HistoryPolicyKey, HistoryPolicyRevision,
    HistoryPolicyScope, HistoryRetentionAnchor, HistoryRetentionHold, HistoryRetentionSeconds,
    HistoryScopeAttribution, HistoryWarmArchiveBinding, StorageIdentityHistoryKind,
};

struct AssignmentFixture {
    catalog: HistoryArchiveCatalog,
    selection: HistoryArchiveMigrationSelection,
    principal: PrincipalIdentity,
    fence: ApplicationFence,
    key: HistoryPolicyKey,
    candidate: HistoryExpiryCandidate,
}
impl AssignmentFixture {
    fn new(dependent: bool) -> Self {
        let resource = ResourceIdentity::generate();
        let catalog = HistoryArchiveCatalog::empty(resource);
        let source = DestinationId::generate();
        let reference = ArtifactReference::from_catalog(ArtifactIdentity::new(source), [1; 32]);
        let descriptor = segment_member(resource, &reference);
        let candidate = HistoryExpiryCandidate::new(
            StorageIdentityHistoryKind::Collection,
            descriptor.identity(),
            Some(HistoryRetentionAnchor::Closed(descriptor.valid_to())),
            vec![HistoryScopeAttribution::new(resource, None)],
            dependent,
        )
        .unwrap();
        let key = HistoryPolicyKey::new(
            StorageIdentityHistoryKind::Collection,
            HistoryPolicyScope::Collection { identity: resource },
        )
        .unwrap();
        let selection = serde_json::from_value(json!({
            "window":HistoryArchiveCatalogWindow::new(resource, at(10), at(20)).unwrap(),
            "source":source, "replacement":DestinationId::generate(),
        }))
        .unwrap();
        Self {
            catalog: catalog
                .publish(catalog.generation(), vec![descriptor])
                .unwrap(),
            selection,
            principal: PrincipalIdentity::generate(),
            fence: ApplicationFence::new(Uuid::new_v4(), 0).unwrap(),
            key,
            candidate,
        }
    }
    fn output(&self) -> HistoryWarmMigrationOutput {
        HistoryWarmMigrationOutput::from_registered_store(
            ArtifactIdentity::new(self.selection.replacement()),
            self.fence.incarnation(),
            [5; 32],
        )
        .unwrap()
    }
    fn plan(&self) -> HistoryArchiveMigrationPlan<'_> {
        let review = self.selection.preview(&self.catalog, self.fence).unwrap();
        self.selection
            .confirm(&self.catalog, self.fence, review.fingerprint())
            .unwrap()
    }
    fn snapshot(
        &self,
        now: i64,
        destination: DestinationId,
        hold: Option<i64>,
    ) -> HistoryLifecycleSnapshot {
        let observe = |control, time| {
            HistoryLifecycleSnapshot::new(
                control,
                self.fence.incarnation(),
                HistoryDeletionRevision::new(0).unwrap(),
                at(time),
            )
            .unwrap()
        };
        let trigger = |age| HistoryExpiryTrigger::Age {
            age_seconds: HistoryRetentionSeconds::new(age).unwrap(),
            deleted_age_seconds: None,
        };
        let policy = HistoryPolicyChange::new(
            self.key,
            HistoryPolicyRevision::new(0).unwrap(),
            HistoryPolicyBinding::Expire {
                trigger: trigger(10),
                minimum_age_seconds: HistoryRetentionSeconds::new(0).unwrap(),
            },
            HistoryPolicyApplication::Prospective,
        )
        .unwrap()
        .with_warm_archive(HistoryWarmArchiveBinding::Archive {
            destination,
            trigger: trigger(0),
        })
        .unwrap();
        let initial = observe(HistoryLifecycleControl::empty(), 1);
        let applied = initial
            .control()
            .apply(
                HistoryPolicyApplyRequest::new(policy, None),
                self.principal,
                initial.fence(),
                at(1),
            )
            .unwrap();
        let current = observe(applied.next().clone(), now);
        match hold {
            None => current,
            Some(when) => {
                let hold = HistoryRetentionHold::new(
                    Uuid::new_v4(),
                    self.key,
                    at(when),
                    None,
                    self.principal,
                )
                .unwrap();
                let protected = current
                    .control()
                    .create_hold(hold, current.fence())
                    .unwrap();
                observe(protected.next().clone(), now)
            }
        }
    }
}

#[rstest]
#[case::original(false, false, None, 22, true)]
#[case::policy_names_other_destination(true, false, None, 22, false)]
#[case::active_hold(false, false, Some(21), 22, false)]
#[case::native_dependency(false, true, None, 22, false)]
#[case::expiry_due(false, false, None, 30, false)]
fn warm_migration_admission_uses_current_source_protection(
    #[case] other_destination: bool,
    #[case] dependent: bool,
    #[case] hold: Option<i64>,
    #[case] now: i64,
    #[case] allowed: bool,
) {
    let fixture = AssignmentFixture::new(dependent);
    let destination = if other_destination {
        DestinationId::generate()
    } else {
        fixture.selection.replacement()
    };
    let current = fixture.snapshot(now, destination, hold);
    let assigned = HistoryWarmMigrationTask::new(
        fixture.principal,
        fixture.output(),
        &fixture.plan(),
        &current,
        std::slice::from_ref(&fixture.candidate),
    );
    assert_eq!(assigned.is_ok(), allowed);
}

#[rstest]
#[case::still_current(23, false, true)]
#[case::original_hold_cutoff(25, false, false)]
#[case::catalog_changed(23, true, false)]
fn warm_migration_retry_keeps_original_destination_and_time_window(
    #[case] now: i64,
    #[case] changed: bool,
    #[case] allowed: bool,
) {
    let fixture = AssignmentFixture::new(false);
    let initial = fixture.snapshot(22, fixture.selection.replacement(), Some(25));
    let candidates = std::slice::from_ref(&fixture.candidate);
    let plan = fixture.plan();
    let task = HistoryWarmMigrationTask::new(
        fixture.principal,
        fixture.output(),
        &plan,
        &initial,
        candidates,
    )
    .unwrap();
    let bytes = serde_json::to_vec(&task).unwrap();
    let restored: HistoryWarmMigrationTask = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(task.location(), restored.location());
    assert_eq!(
        task.copy_commitment().unwrap(),
        restored.copy_commitment().unwrap()
    );
    let current = HistoryLifecycleSnapshot::new(
        initial.control().clone(),
        fixture.fence.incarnation(),
        HistoryDeletionRevision::new(0).unwrap(),
        at(now),
    )
    .unwrap();
    let first = plan.sources().members()[0];
    let catalog = if changed {
        let mut row = row_in(fixture.catalog.resource());
        row.valid_from = at(40);
        row.valid_to = Some(at(50));
        let extra = HistoryArchiveDescriptor::new(
            &row,
            vec![],
            first.format_version(),
            first.location().clone(),
        )
        .unwrap();
        fixture
            .catalog
            .publish(fixture.catalog.generation(), vec![extra])
            .unwrap()
    } else {
        fixture.catalog.clone()
    };
    let updated_review = fixture.selection.preview(&catalog, fixture.fence).unwrap();
    let updated = fixture
        .selection
        .confirm(&catalog, fixture.fence, updated_review.fingerprint())
        .unwrap();
    let checked = restored.check_current(&updated, &current, candidates);
    assert_eq!(checked.is_ok(), allowed);
    if let Ok(checked) = checked {
        assert!(checked.permits_at(at(24)));
        assert!(!checked.permits_at(at(25)));
    }
}
