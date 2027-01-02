//! Affine archive work ownership, distinct from a cloneable read context.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt;
use std::future::Future;
use uuid::Uuid;

use crate::{
    HistoryProducerContext, HistoryProducerOwner, HistoryProducerSettlement,
    HistoryPublicationKind, HistoryPublicationOwner, HistoryPublicationSettlement, StorageError,
    StorageExecutionPermit, StorageExecutionScope,
};

/// Protected capture metadata, never an ownership capability. The commitment
/// binds private nonces without putting them into persisted/serialized captures.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct HistoryArchiveExecutionBinding {
    pub(super) parent: Uuid,
    pub(super) child: Uuid,
    pub(super) history: crate::HistoryReviewFence,
    pub(super) generation: crate::HistoryPublicationGeneration,
    commitment: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) deadline: Option<chrono::DateTime<chrono::Utc>>,
}
impl HistoryArchiveExecutionBinding {
    pub(super) fn is_well_formed(&self) -> bool {
        !self.parent.is_nil() && !self.child.is_nil() && self.commitment != [0; 32]
    }
    pub(super) fn valid_for(&self, fence: crate::ApplicationFence) -> bool {
        self.is_well_formed()
            && self.history.incarnation() == fence.incarnation()
            && self.history.deletion_revision().value() == fence.revision() as u64
    }
}

/// Only a correlated admitted parent/child pair creates this non-wire permit.
/// Context copies neither settle work nor prove physical completion.
#[derive(Clone)]
pub struct HistoryArchiveExecutionPermit {
    producer: HistoryProducerContext,
    scope: StorageExecutionScope,
    deadline: Option<chrono::DateTime<chrono::Utc>>,
}
impl fmt::Debug for HistoryArchiveExecutionPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HistoryArchiveExecutionPermit")
            .field("parent", &self.producer.parent().id())
            .field("child", &self.producer.id())
            .finish_non_exhaustive()
    }
}
impl PartialEq for HistoryArchiveExecutionPermit {
    fn eq(&self, other: &Self) -> bool {
        // The admitted parent and single-assignment child identify one captured scope.
        self.producer == other.producer
            && self.deadline == other.deadline
            && self.scope.task_lease() == other.scope.task_lease()
    }
}
impl HistoryArchiveExecutionPermit {
    pub fn producer(&self) -> &HistoryProducerContext {
        &self.producer
    }
    pub fn application(&self) -> &StorageExecutionPermit {
        self.producer.parent().epoch().application()
    }
    pub fn execution_scope(&self) -> &StorageExecutionScope {
        &self.scope
    }
    /// Captured once from the original execution context. It narrows UTC work
    /// admission; it never replaces or renews the original monotonic stop scope.
    pub const fn execution_deadline(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.deadline
    }
    pub(super) fn binding(&self) -> HistoryArchiveExecutionBinding {
        let parent = self.producer.parent();
        let mut hash = Sha256::new();
        hash.update(b"hubuum-history-archive-execution-v2");
        hash.update(parent.id().as_bytes());
        hash.update(parent.ownership_token().as_bytes());
        hash.update(self.producer.id().as_bytes());
        hash.update(self.producer.ownership_token().as_bytes());
        let runtime = parent
            .epoch()
            .application()
            .owner()
            .expect("validated registered epoch");
        hash.update(runtime.id().as_bytes());
        hash.update(runtime.ownership_token().as_bytes());
        if let Some(deadline) = self.deadline {
            hash.update([1]);
            hash.update(deadline.timestamp().to_be_bytes());
            hash.update(deadline.timestamp_subsec_nanos().to_be_bytes());
        } else {
            hash.update([0]);
        }
        if let Some(lease) = self.scope.task_lease() {
            hash.update(b"archive-task-lease-v1");
            hash.update(lease.task_id().id().to_be_bytes());
            hash.update(lease.token().adapter_value().as_bytes());
        }
        HistoryArchiveExecutionBinding {
            parent: parent.id(),
            child: self.producer.id(),
            history: parent.epoch().history(),
            generation: parent.epoch().generation(),
            commitment: hash.finalize().into(),
            deadline: self.deadline,
        }
    }
    /// Re-enter the SAME captured authority, filling only absent ambient facts.
    /// Present conflicting API/task/application facts cannot be overwritten.
    pub fn reenter_scope(
        &self,
        current: &StorageExecutionScope,
    ) -> Result<StorageExecutionScope, StorageError> {
        if current.storage_callback_active()
            || current
                .history_read_override()
                .is_some_and(|parent| parent != self.producer.parent())
        {
            return Err(StorageError::unavailable(
                "Archive cannot replace an active execution context",
            ));
        }
        self.producer
            .parent()
            .epoch()
            .validate_scope(&current.resume_history_binding(&self.scope))?;
        Ok(self.scope.clone())
    }
    /// Every direct adapter entry requires the already installed original scope.
    /// A supplied application permit alone is not archive publication authority.
    pub fn validate_scope(&self, current: &StorageExecutionScope) -> Result<(), StorageError> {
        if current.storage_callback_active() {
            return Err(StorageError::unavailable(
                "Archive cannot enter inside a storage callback",
            ));
        }
        if current.history_read_override() != Some(self.producer.parent()) {
            return Err(StorageError::unavailable(
                "Archive requires its original parent context",
            ));
        }
        if let Some(Some(execution)) = current.task_execution_override() {
            execution.check().map_err(StorageError::task_stopped)?;
        }
        self.producer.parent().epoch().validate_scope(current)
    }
}

/// Returned only after BOTH parent and child admission commit. Drop retains
/// their native obligations; neither this owner nor completion has a wire form.
pub struct HistoryArchiveExecutionOwner {
    publication: HistoryPublicationOwner,
    producer: HistoryProducerOwner,
    permit: HistoryArchiveExecutionPermit,
}
impl fmt::Debug for HistoryArchiveExecutionOwner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("HistoryArchiveExecutionOwner")
            .field(&self.permit)
            .finish()
    }
}
impl HistoryArchiveExecutionOwner {
    /// Trusted complete-adapter boundary: keep the value private until the
    /// atomic admission transaction commits. Never return it from a callback.
    pub fn from_admitted(
        publication: HistoryPublicationOwner,
        producer: HistoryProducerOwner,
        scope: StorageExecutionScope,
    ) -> Result<Self, StorageError> {
        let parent = publication.context();
        if scope.storage_callback_active()
            || parent.kind() != HistoryPublicationKind::ArchiveRead
            || producer.context().parent() != &parent
            || scope.history_read_override().is_some()
        {
            return Err(StorageError::unavailable(
                "Archive admission owners are not correlated",
            ));
        }
        parent.epoch().validate_scope(&scope)?;
        if let Some(lease) = scope.task_lease()
            && (scope.task_execution_override().is_none_or(Option::is_none)
                || lease.execution_fence() != Some(parent.epoch().application().fence()))
        {
            return Err(StorageError::unavailable(
                "Archive task requires its original execution and application generation",
            ));
        }
        let deadline = scope
            .task_execution_override()
            .and_then(Option::as_ref)
            .map(|execution| {
                // Sample the wall clock BEFORE remaining monotonic duration:
                // sampling overhead can narrow this cutoff, never renew it.
                let wall = chrono::Utc::now();
                chrono::Duration::from_std(execution.remaining())
                    .ok()
                    .and_then(|remaining| wall.checked_add_signed(remaining))
                    // An unrepresentable bound must not create a longer scope.
                    .unwrap_or(wall)
            });
        let permit = HistoryArchiveExecutionPermit {
            producer: producer.context().clone(),
            scope: scope.with_history_read(parent),
            deadline,
        };
        Ok(Self {
            publication,
            producer,
            permit,
        })
    }
    pub fn permit(&self) -> &HistoryArchiveExecutionPermit {
        &self.permit
    }
    /// Successful future completion must mean positive driver release AND the
    /// separate issued producer drain. Timeout/drop/error never creates proof.
    pub async fn after_drained<D, P>(
        self,
        driver: D,
        producer: P,
    ) -> Result<HistoryArchiveExecutionSettlement, StorageError>
    where
        D: Future<Output = Result<(), StorageError>>,
        P: Future<Output = Result<(), StorageError>>,
    {
        let (settlement, ()) = self.after_drained_with_evidence(driver, producer).await?;
        Ok(settlement)
    }

    /// Carry a driver's terminal receipt to settlement only after the issued producer also joins.
    pub async fn after_drained_with_evidence<D, P, Evidence>(
        self,
        driver: D,
        producer: P,
    ) -> Result<(HistoryArchiveExecutionSettlement, Evidence), StorageError>
    where
        D: Future<Output = Result<Evidence, StorageError>>,
        P: Future<Output = Result<(), StorageError>>,
    {
        let (driver, evidence) = self.publication.archive_driver_released(driver).await?;
        let child = self.producer.after_completed(producer).await?;
        let parent = self.publication.after_archive_drained(driver, &child)?;
        Ok((
            HistoryArchiveExecutionSettlement { child, parent },
            evidence,
        ))
    }
}

/// Settle child first, then parent, outside all productive transactions. Its
/// construction records completed obligations; it does not reacquire authority.
pub struct HistoryArchiveExecutionSettlement {
    child: HistoryProducerSettlement,
    parent: HistoryPublicationSettlement,
}
impl HistoryArchiveExecutionSettlement {
    pub fn producer(&self) -> &HistoryProducerSettlement {
        &self.child
    }
    pub fn into_publication(self) -> HistoryPublicationSettlement {
        self.parent
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ApiRequestPolicy, ApplicationFence, HistoryArchiveCapture, HistoryArchiveCoverageState,
        HistoryArchiveInput, HistoryArchivePathCheck, HistoryArchivePathPin,
        HistoryArchiveReadGroup, HistoryArchiveReadWindow, HistoryArchiveRetrievalSnapshot,
        HistoryArchiveRetrievalState, HistoryArchiveRow, HistoryDeletionRevision,
        HistoryLifecycleControl, HistoryLifecycleSnapshot, HistoryPublicationGeneration,
        HistoryPublicationRegistry, HistoryReadEpoch, RuntimeRegistration, StorageApiRequestPermit,
        StorageCallSite, StorageQueryBudget, TaskPolicyRevision,
    };
    use hubuum_domain::VersionIdentity;
    use std::task::{Context, Poll, Waker};
    use uuid::Uuid;

    fn request() -> StorageApiRequestPermit {
        StorageApiRequestPermit::try_new(
            Uuid::new_v4(),
            TaskPolicyRevision::new(1).unwrap(),
            ApiRequestPolicy::default(),
        )
        .unwrap()
    }
    fn parts() -> (
        HistoryPublicationRegistry,
        HistoryPublicationOwner,
        HistoryProducerOwner,
        StorageExecutionScope,
    ) {
        parts_with_execution(None, HistoryLifecycleControl::empty())
    }
    fn parts_with_execution(
        execution: Option<hubuum_task_core::TaskExecutionContext>,
        control: HistoryLifecycleControl,
    ) -> (
        HistoryPublicationRegistry,
        HistoryPublicationOwner,
        HistoryProducerOwner,
        StorageExecutionScope,
    ) {
        // Pure model fixture only; native actual-admission proof is separate.
        let runtime = RuntimeRegistration::generate();
        let incarnation = Uuid::new_v4();
        let application = StorageExecutionPermit::new(
            Some(runtime.owner()),
            ApplicationFence::new(incarnation, 0).unwrap(),
        );
        let mut scope = StorageExecutionScope::default()
            .with_application_access(application.clone())
            .with_api_request(request())
            .with_query_budget(StorageQueryBudget::from_millis(100));
        if let Some(execution) = execution {
            scope = scope.with_task_execution(Some(execution));
        }
        let snapshot = HistoryLifecycleSnapshot::new(
            control,
            incarnation,
            HistoryDeletionRevision::new(0).unwrap(),
            chrono::Utc::now(),
        )
        .unwrap();
        let epoch = HistoryReadEpoch::for_publication(
            HistoryPublicationKind::ArchiveRead,
            application,
            &snapshot,
            HistoryPublicationGeneration::new(0).unwrap(),
        )
        .unwrap()
        .bind_scope(&scope)
        .unwrap();
        let mut registry = HistoryPublicationRegistry::default();
        let parent = registry
            .admit(HistoryPublicationKind::ArchiveRead, epoch.clone())
            .unwrap();
        let producer = registry.admit_producer(&parent.context(), &epoch).unwrap();
        (registry, parent, producer, scope)
    }
    fn fixture() -> (HistoryPublicationRegistry, HistoryArchiveExecutionOwner) {
        let (registry, parent, producer, scope) = parts();
        (
            registry,
            HistoryArchiveExecutionOwner::from_admitted(parent, producer, scope).unwrap(),
        )
    }

    fn grouped_captures(
        permit: &HistoryArchiveExecutionPermit,
    ) -> impl Fn(HistoryArchiveReadGroup) -> HistoryArchiveCapture + '_ {
        let (row, catalog, request) = super::super::tests::retained_fixture();
        move |group| {
            let captured = HistoryArchiveCapture::capture_for_execution(
                request.clone().with_read_group(group),
                &catalog,
                permit,
                HistoryArchiveInput::Available(row.clone()),
                chrono::DateTime::from_timestamp(50, 0).unwrap(),
                None,
            )
            .unwrap();
            serde_json::from_value(serde_json::to_value(captured).unwrap()).unwrap()
        }
    }

    fn dependent_capture(
        permit: &HistoryArchiveExecutionPermit,
        grouped: bool,
    ) -> (HistoryArchiveCapture, HistoryArchiveRow) {
        let (row, mut catalog, request) = super::super::tests::retained_fixture();
        catalog.versions[0]
            .dependencies
            .push(VersionIdentity::generate());
        let request = if grouped {
            request.with_read_group(HistoryArchiveReadGroup::start())
        } else {
            request.for_retained_read()
        };
        let capture = HistoryArchiveCapture::capture_for_execution(
            request,
            &catalog,
            permit,
            HistoryArchiveInput::Available(row.clone()),
            chrono::DateTime::from_timestamp(50, 0).unwrap(),
            None,
        )
        .unwrap();
        (capture, row)
    }

    #[rstest::rstest]
    #[case::matching_group(true, false, true)]
    #[case::independent(false, false, false)]
    #[case::omitted_dependency(true, true, false)]
    fn retained_dependency_frame_requires_exact_grouped_evidence(
        #[case] grouped: bool,
        #[case] omit: bool,
        #[case] allowed: bool,
    ) {
        let (_registry, owner) = fixture();
        let (capture, row) = dependent_capture(owner.permit(), grouped);
        let saved: HistoryArchiveCapture =
            serde_json::from_value(serde_json::to_value(capture).unwrap()).unwrap();
        assert_eq!(
            saved.coverage(saved.captured_at()),
            HistoryArchiveCoverageState::DependencyIncomplete
        );
        assert_eq!(saved.can_read_retained(saved.captured_at()), grouped);
        let dependencies: &[VersionIdentity] = if omit {
            &[]
        } else {
            saved.archive().unwrap().dependencies()
        };
        let resolved = saved.resolve_retained_row(
            row.identity(),
            row.valid_from()..row.valid_to().unwrap(),
            dependencies,
            row.payload().clone(),
        );
        assert_eq!(resolved.is_ok(), allowed);
    }

    #[rstest::rstest]
    #[case::false_complete("/coverage", serde_json::json!("complete"))]
    #[case::empty("/archive/dependencies", serde_json::json!([]))]
    #[case::unsupported("/archive/format_version", serde_json::json!(99))]
    #[case::missing_proof("/hot", serde_json::json!(null))]
    #[case::missing_owner("/execution", serde_json::json!(null))]
    fn grouped_dependencies_reject_inconsistent_material(
        #[case] key: &str,
        #[case] value: serde_json::Value,
    ) {
        let (_registry, owner) = fixture();
        let (capture, _) = dependent_capture(owner.permit(), true);
        let mut saved = serde_json::to_value(capture).unwrap();
        *saved.pointer_mut(key).unwrap() = value;
        assert!(serde_json::from_value::<HistoryArchiveCapture>(saved).is_err());
    }

    #[rstest::rstest]
    #[case::matching("matching", true)]
    #[case::expires_first("shorter", true)]
    #[case::longer_lived_member("extension", false)]
    #[case::independent("independent", false)]
    #[case::nested("nested", false)]
    #[case::replacement("other", false)]
    #[case::other_principal("principal", false)]
    #[case::other_epoch("epoch", false)]
    #[case::expired("expired", false)]
    #[case::authority_observed_expiry("observed", false)]
    #[case::missing_root_charge("unaccounted", false)]
    fn only_the_original_live_root_can_own_a_read(#[case] scenario: &str, #[case] expected: bool) {
        use chrono::DateTime;

        let (_registry, owner) = fixture();
        let capture = grouped_captures(owner.permit());
        let instant = |second| DateTime::from_timestamp(second, 0).unwrap();
        let mut root = capture(HistoryArchiveReadGroup::start());
        let mut member = capture(HistoryArchiveReadGroup::join(root.id()).unwrap());
        let mut now = instant(60);
        match scenario {
            "matching" => {}
            "shorter" => member.available_until = instant(99),
            "extension" => member.available_until = instant(101),
            "independent" => root.read_budget_root = None,
            "nested" => root.read_budget_root = Some(Uuid::new_v4()),
            "other" => root = capture(HistoryArchiveReadGroup::start()),
            "principal" => member.principal = hubuum_domain::PrincipalIdentity::generate(),
            "epoch" => {
                member.execution.as_mut().unwrap().generation =
                    HistoryPublicationGeneration::new(1).unwrap()
            }
            "expired" => now = instant(100),
            "observed" => {
                member = member.observe_expiry(instant(100));
                member.validate_execution(owner.permit()).unwrap();
            }
            "unaccounted" => member.reserve(1, now).unwrap(),
            _ => unreachable!(),
        }
        assert_eq!(member.validate_read_root(&root, now).is_ok(), expected);
    }

    #[rstest::rstest]
    #[case::full("unchanged", true)]
    #[case::empty("empty", false)]
    #[case::over_width("count", false)]
    #[case::unresolved_gap("gap", false)]
    #[case::ordinary_read("ordinary", false)]
    #[case::grouped_read("group", false)]
    #[case::different_principal("principal", false)]
    #[case::different_resource("resource", false)]
    #[case::different_catalog("generation", false)]
    #[case::different_deadline("deadline", false)]
    #[case::implicit_deadline("implicit", false)]
    fn timeline_batch_requires_compatible_retained_points(
        #[case] change: &str,
        #[case] valid: bool,
    ) {
        use crate::{HistoryArchivePoint, HistoryArchiveTimelineBatch};
        use hubuum_domain::{PrincipalIdentity, ResourceIdentity};

        let (_registry, owner) = fixture();
        let (_, _, request) = super::super::tests::retained_fixture();
        let mut exact = request.clone().for_retained_read();
        exact.selection.point = HistoryArchivePoint::Exact {
            version: VersionIdentity::generate(),
        };
        let mut points = vec![exact; HistoryArchiveTimelineBatch::MAX_POINTS - 1];
        points.push(request.clone().for_retained_read());
        match change {
            "unchanged" => {}
            "empty" => points.clear(),
            "count" => points.insert(0, points[0].clone()),
            "gap" => points.reverse(),
            "ordinary" => *points.last_mut().unwrap() = request,
            "group" => {
                *points.last_mut().unwrap() =
                    request.with_read_group(HistoryArchiveReadGroup::start())
            }
            "principal" => points[0].principal = PrincipalIdentity::generate(),
            "resource" => points[0].selection.resource = ResourceIdentity::generate(),
            "generation" => points[0].generation = Default::default(),
            "deadline" => points[0].available_until = chrono::DateTime::from_timestamp(99, 0),
            "implicit" => points
                .iter_mut()
                .for_each(|point| point.available_until = None),
            _ => unreachable!(),
        }
        assert_eq!(
            HistoryArchiveTimelineBatch::new(&points, owner.permit()).is_ok(),
            valid
        );
    }

    #[rstest::rstest]
    #[case::complete("complete", true)]
    #[case::partial("short", false)]
    #[case::reordered("reordered", false)]
    #[case::correct_refusal("refused", true)]
    #[case::wrong_refusal("wrong", false)]
    #[case::extra_refusal("extra", false)]
    #[case::bare_limit("bare", false)]
    fn timeline_batch_preserves_the_ordered_prefix_and_next_refusal(
        #[case] change: &str,
        #[case] valid: bool,
    ) {
        use crate::{HistoryArchivePoint, HistoryArchiveTimelineBatch};

        let (_registry, owner) = fixture();
        let permit = owner.permit();
        let (row, catalog, request) = super::super::tests::retained_fixture();
        let mut exact = request.clone().for_retained_read();
        exact.selection.point = HistoryArchivePoint::Exact {
            version: row.identity().version(),
        };
        let points = [exact, request.for_retained_read()];
        let [first, last] = points.clone().map(|request| {
            HistoryArchiveCapture::capture_for_execution(
                request,
                &catalog,
                permit,
                HistoryArchiveInput::Available(row.clone()),
                chrono::DateTime::from_timestamp(50, 0).unwrap(),
                None,
            )
            .unwrap()
        });
        let batch = HistoryArchiveTimelineBatch::new(&points, permit).unwrap();
        let result = match change {
            "complete" => batch.complete(vec![first, last]),
            "short" => batch.complete(vec![first]),
            "reordered" => batch.complete(vec![last, first]),
            "refused" => batch.refused(vec![first], last.staging_budget_error()),
            "wrong" => batch.refused(Vec::new(), last.staging_budget_error()),
            "extra" => batch.refused(vec![first, last.clone()], last.staging_budget_error()),
            "bare" => batch.refused(vec![first], StorageError::input_too_large("no evidence")),
            _ => unreachable!(),
        };
        assert_eq!(result.is_ok(), valid);
    }

    #[rstest::rstest]
    #[case::before_shortest_cutoff("unchanged", 89, true)]
    #[case::at_shortest_cutoff("unchanged", 90, false)]
    #[case::duplicate_pin("duplicate", 60, false)]
    #[case::mixed_subject("principal", 60, false)]
    #[case::changed_catalog("catalog", 60, false)]
    #[case::different_execution("execution", 60, false)]
    #[case::grouped_capture("group", 60, false)]
    #[case::oversized_set("count", 60, false)]
    #[case::empty_set("empty", 60, false)]
    fn archive_timeline_requires_one_live_set_of_direct_pins(
        #[case] change: &str,
        #[case] second: i64,
        #[case] valid: bool,
    ) {
        use crate::{
            HISTORY_ARCHIVE_BATCH_ROWS, HistoryArchiveCatalog, HistoryArchiveTimelineCheck,
            StorageAuthorizationPrincipal,
        };
        use hubuum_domain::{CollectionId, PrincipalId, PrincipalIdentity};

        let (_registry, owner) = fixture();
        let permit = owner.permit();
        let (row, mut catalog, request) = super::super::tests::retained_fixture();
        let instant = |seconds| chrono::DateTime::from_timestamp(seconds, 0).unwrap();
        let capture = |request| {
            HistoryArchiveCapture::capture_for_execution(
                request,
                &catalog,
                permit,
                HistoryArchiveInput::Available(row.clone()),
                instant(50),
                None,
            )
            .unwrap()
        };
        let first = capture(request.clone().for_retained_read());
        let mut last = capture(if change == "group" {
            request.with_read_group(HistoryArchiveReadGroup::start())
        } else {
            request.for_retained_read()
        });
        last.available_until = instant(90);
        match change {
            "duplicate" => last.id = first.id,
            "principal" => last.principal = PrincipalIdentity::generate(),
            "catalog" => catalog = HistoryArchiveCatalog::empty(catalog.resource()),
            "execution" => last.execution = Some(fixture().1.permit().binding()),
            _ => {}
        }
        let pins = match change {
            "empty" => Vec::new(),
            "count" => vec![&first; HISTORY_ARCHIVE_BATCH_ROWS + 1],
            _ => vec![&first, &last],
        };
        let result = HistoryArchiveTimelineCheck::new(
            pins,
            &catalog,
            StorageAuthorizationPrincipal::new(PrincipalId::new(1).unwrap(), []),
            None,
            CollectionId::new(1).unwrap(),
            "collection".into(),
            permit,
        )
        .and_then(|check| check.validate_time(instant(second)));
        if change == "count" {
            assert_eq!(
                result.unwrap_err().kind(),
                crate::StorageErrorKind::InputTooLarge
            );
        } else {
            assert_eq!(result.is_ok(), valid);
        }
    }

    #[derive(Clone, Copy)]
    enum CheckpointChange {
        None,
        Expired,
        Reorder,
        Truncate,
        ChangedCharge,
        WrongActor,
        WrongRequest,
        OtherCatalog,
        ChangedHeader,
        MissingRow,
        ChangedRow,
    }

    #[rstest::rstest]
    #[case::next_day(CheckpointChange::None)]
    #[case::at_earliest_deadline(CheckpointChange::Expired)]
    #[case::transposed_pins(CheckpointChange::Reorder)]
    #[case::missing_last_pin(CheckpointChange::Truncate)]
    #[case::later_debit(CheckpointChange::ChangedCharge)]
    #[case::wrong_actor(CheckpointChange::WrongActor)]
    #[case::wrong_request(CheckpointChange::WrongRequest)]
    #[case::changed_catalog(CheckpointChange::OtherCatalog)]
    #[case::altered_header(CheckpointChange::ChangedHeader)]
    #[case::omitted_archived_row(CheckpointChange::MissingRow)]
    #[case::altered_archived_row(CheckpointChange::ChangedRow)]
    fn timeline_checkpoint_binds_ordered_sources_and_output(#[case] change: CheckpointChange) {
        use crate::{
            HistoryArchiveCatalog, HistoryArchiveTimelineCheck, HistoryArchiveTimelineFragments,
            HistoryArchiveTimelineStage, StorageAuthorizationPrincipal,
        };
        use chrono::{DateTime, Duration};
        use hubuum_domain::{PrincipalId, PrincipalIdentity};

        let (_registry, owner) = fixture();
        let permit = owner.permit();
        let (row, mut catalog, mut request) = super::super::tests::retained_fixture();
        let captured = DateTime::from_timestamp(50, 0).unwrap();
        let until = captured + Duration::hours(47);
        let mut capture = |deadline| {
            request.available_until = Some(deadline);
            let mut pin = HistoryArchiveCapture::capture_for_execution(
                request.clone().for_retained_read(),
                &catalog,
                permit,
                HistoryArchiveInput::Available(row.clone()),
                captured,
                None,
            )
            .unwrap();
            pin.reserve(pin.read_attempt_bytes() as u64, captured)
                .unwrap();
            pin
        };
        let mut pins = vec![capture(captured + Duration::hours(48)), capture(until)];
        let mut principal = pins[0].principal();
        let mut id = Uuid::new_v4();
        let check = HistoryArchiveTimelineCheck::new(
            pins.iter().collect(),
            &catalog,
            StorageAuthorizationPrincipal::new(PrincipalId::new(1).unwrap(), []),
            None,
            row.collection().id(),
            row.collection().name().to_string(),
            permit,
        )
        .unwrap();
        let stage =
            HistoryArchiveTimelineStage::new(check, id, b"saved".to_vec(), vec![None, Some(&row)])
                .unwrap();
        let mut header = stage.header().to_vec();
        let mut rows = stage.rows().to_vec();
        let mut now = captured + Duration::hours(25);
        match change {
            CheckpointChange::None => {}
            CheckpointChange::Expired => now = until,
            CheckpointChange::Reorder => pins.swap(0, 1),
            CheckpointChange::Truncate => {
                pins.pop();
                rows.pop();
            }
            CheckpointChange::ChangedCharge => pins[1].reserve(1, now).unwrap(),
            CheckpointChange::WrongActor => principal = PrincipalIdentity::generate(),
            CheckpointChange::WrongRequest => id = Uuid::new_v4(),
            CheckpointChange::OtherCatalog => {
                catalog = HistoryArchiveCatalog::empty(catalog.resource())
            }
            CheckpointChange::ChangedHeader => {
                let index = header
                    .windows(5)
                    .position(|chunk| chunk == b"saved")
                    .unwrap();
                header[index] = b'p';
            }
            CheckpointChange::MissingRow => rows[1] = None,
            CheckpointChange::ChangedRow => {
                let bytes = rows[1].as_mut().unwrap();
                let index = bytes
                    .windows(5)
                    .position(|chunk| chunk == b"xxxxx")
                    .unwrap();
                bytes[index] = b'y';
            }
        }
        let result = HistoryArchiveTimelineFragments::new(header, rows)
            .unwrap()
            .restore(id, principal, catalog, pins, permit, now);
        if matches!(change, CheckpointChange::None) {
            let (sources, metadata, output) = result.unwrap().into_parts();
            assert_eq!(sources.available_until(), until);
            assert_eq!(metadata, b"saved");
            assert_eq!(output, [row]);
        } else {
            assert!(result.is_err());
        }
    }

    #[rstest::rstest]
    #[case::same_request(false)]
    #[case::foreign_request(true)]
    fn archive_path_requires_common_request_owner(#[case] foreign: bool) {
        use crate::StorageAuthorizationPrincipal;
        use hubuum_domain::{CollectionId, PrincipalId, ResourceIdentity};

        let (mut registry, parent, producer, scope) = parts();
        let sibling = if foreign {
            scope.clone().with_api_request(request())
        } else {
            scope.clone()
        };
        let owner = HistoryArchiveExecutionOwner::from_admitted(parent, producer, scope).unwrap();
        let permit = owner.permit();
        let epoch = permit
            .producer()
            .parent()
            .epoch()
            .clone()
            .bind_scope(&sibling)
            .unwrap();
        let parent = registry
            .admit(HistoryPublicationKind::ArchiveRead, epoch.clone())
            .unwrap();
        let producer = registry.admit_producer(&parent.context(), &epoch).unwrap();
        let other = HistoryArchiveExecutionOwner::from_admitted(parent, producer, sibling).unwrap();
        let capture = grouped_captures(permit);
        let leaf = capture(HistoryArchiveReadGroup::start());
        let member = capture(HistoryArchiveReadGroup::join(leaf.id()).unwrap());
        let pins = vec![
            HistoryArchivePathPin::new(&leaf, "leaf".into(), permit.clone(), None).unwrap(),
            HistoryArchivePathPin::new(
                &member,
                "parent".into(),
                other.permit().clone(),
                Some(HistoryArchiveReadWindow::Retrieved(
                    member.available_until(),
                )),
            )
            .unwrap(),
        ];
        let check = HistoryArchivePathCheck::new(
            pins,
            StorageAuthorizationPrincipal::new(PrincipalId::new(1).unwrap(), []),
            None,
            CollectionId::new(1).unwrap(),
            ResourceIdentity::generate(),
            &StorageExecutionScope::default(),
        );
        assert_eq!(check.is_err(), foreign);
    }

    #[rstest::rstest]
    #[case::direct_before(false, -1, true)]
    #[case::direct_at_cutoff(false, 0, false)]
    #[case::retrieved_before(true, -1, true)]
    #[case::retrieved_at_cutoff(true, 0, false)]
    fn archive_path_honors_earliest_reader_cutoff(
        #[case] retrieved: bool,
        #[case] offset_ns: i64,
        #[case] valid: bool,
    ) {
        use crate::StorageAuthorizationPrincipal;
        use chrono::Duration;
        use hubuum_domain::{CollectionId, PrincipalId, ResourceIdentity};

        let (_registry, owner) = fixture();
        let permit = owner.permit();
        let capture = grouped_captures(permit);
        let leaf = capture(HistoryArchiveReadGroup::start());
        let mut member = capture(HistoryArchiveReadGroup::join(leaf.id()).unwrap());
        let cutoff = leaf.available_until() - Duration::seconds(10);
        let window = if retrieved {
            Some(HistoryArchiveReadWindow::Retrieved(cutoff))
        } else {
            member.available_until = cutoff;
            None
        };
        let pin = |source, window| {
            HistoryArchivePathPin::new(source, "collection".into(), permit.clone(), window).unwrap()
        };
        let check = HistoryArchivePathCheck::new(
            vec![pin(&leaf, None), pin(&member, window)],
            StorageAuthorizationPrincipal::new(PrincipalId::new(1).unwrap(), []),
            None,
            CollectionId::new(1).unwrap(),
            ResourceIdentity::generate(),
            &StorageExecutionScope::default(),
        )
        .unwrap();
        assert_eq!(
            check
                .validate_time(cutoff + Duration::nanoseconds(offset_ns))
                .is_ok(),
            valid
        );
    }

    #[rstest::rstest]
    #[case::unchanged(true, Some(90), true)]
    #[case::missing(true, None, false)]
    #[case::shortened(true, Some(89), false)]
    #[case::new_subscription(false, Some(90), false)]
    fn archive_path_requires_original_subscription(
        #[case] retrieved: bool,
        #[case] observed_until: Option<i64>,
        #[case] valid: bool,
    ) {
        let (_registry, owner) = fixture();
        let permit = owner.permit();
        let capture = grouped_captures(permit)(HistoryArchiveReadGroup::start());
        let instant = |second| chrono::DateTime::from_timestamp(second, 0).unwrap();
        let now = instant(60);
        let window = retrieved.then_some(HistoryArchiveReadWindow::Retrieved(instant(90)));
        let pin = HistoryArchivePathPin::new(&capture, "collection".into(), permit.clone(), window)
            .unwrap();
        let observed = observed_until.map(|until| {
            HistoryArchiveRetrievalSnapshot::from_subscription(
                capture.clone(),
                capture.id(),
                capture.principal(),
                HistoryArchiveRetrievalState::Readable {
                    until: Some(instant(until)),
                },
                permit,
                now,
            )
            .unwrap()
        });
        assert_eq!(
            pin.validate(&capture, observed.as_ref(), now).is_ok(),
            valid
        );
    }

    #[rstest::rstest]
    #[case::additional_spend(false, true)]
    #[case::changed_generation(true, false)]
    fn archive_path_allows_spend_but_pins_immutable_facts(
        #[case] change_generation: bool,
        #[case] valid: bool,
    ) {
        let (_registry, owner) = fixture();
        let permit = owner.permit();
        let mut capture = grouped_captures(permit)(HistoryArchiveReadGroup::start());
        let pin = HistoryArchivePathPin::new(&capture, "collection".into(), permit.clone(), None)
            .unwrap();
        let now = capture.captured_at();
        capture.reserve(1024, now).unwrap();
        if change_generation {
            capture.generation = capture.generation.successor().unwrap();
        }
        capture.validate_execution(permit).unwrap();
        assert_eq!(pin.validate(&capture, None, now).is_ok(), valid);
    }

    fn immediate<T>(future: impl Future<Output = T>) -> T {
        match std::pin::pin!(future)
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("ready fixture unexpectedly pending"),
        }
    }

    #[test]
    fn retirement_worker_can_verify_publication_without_the_recovery_isolation_identity() {
        let fixture = retirement_fixture();
        let mut stored = serde_json::to_value(&fixture.handoff).unwrap();
        stored.as_object_mut().unwrap().remove("isolation").unwrap();
        assert!(
            serde_json::from_value::<crate::HistoryArchiveHandoffRecord>(stored.clone()).is_err()
        );
        let publication: crate::HistoryArchiveSettledPublication =
            serde_json::from_value(stored.clone()).unwrap();
        assert_eq!(serde_json::to_value(&publication).unwrap(), stored);
        let row = fixture.capture.hot().unwrap();
        let projected = crate::HistoryArchiveRetiredSource::from_publication(
            row,
            &publication,
            &fixture.readback,
            &fixture.catalog,
            &fixture.selection,
        )
        .unwrap();
        let original = crate::HistoryArchiveRetiredSource::from_primary(
            row,
            &fixture.handoff,
            &fixture.readback,
            &fixture.catalog,
            &fixture.selection,
        )
        .unwrap();
        assert!(projected == original);
    }

    #[rstest::rstest]
    #[case::original(0, true)]
    #[case::missing_parent(1, false)]
    #[case::changed_api(2, false)]
    #[case::cleared_api(3, false)]
    #[case::changed_budget(4, false)]
    #[case::changed_application(5, false)]
    #[case::changed_parent(6, false)]
    #[case::diagnostic_only(7, true)]
    #[case::cleared_budget(8, false)]
    #[case::prior_callback(9, false)]
    #[case::unrelated_worker_claim(10, false)]
    fn archive_permit_rejects_scope_refresh(#[case] change: u8, #[case] allowed: bool) {
        let (_, owner) = fixture();
        let permit = owner.permit();
        let original = permit.execution_scope().clone();
        let current = match change {
            0 => original,
            1 => StorageExecutionScope::default(),
            2 => original.with_api_request(request()),
            3 => StorageExecutionScope::default()
                .with_application_access(permit.application().clone())
                .with_query_budget(StorageQueryBudget::from_millis(100))
                .with_history_read(permit.producer().parent().clone()),
            4 => original.with_query_budget(StorageQueryBudget::from_millis(200)),
            5 => original.with_application_access(StorageExecutionPermit::new(
                Some(RuntimeRegistration::generate().owner()),
                permit.application().fence(),
            )),
            6 => original.with_history_read(
                HistoryPublicationOwner::generate(
                    HistoryPublicationKind::ArchiveRead,
                    permit.producer().parent().epoch().clone(),
                )
                .context(),
            ),
            7 => original.with_call_site(StorageCallSite::TaskWorker),
            8 => original.with_query_budget(None),
            9 => original.with_storage_callback(),
            10 => original.with_task_lease(crate::StorageTaskLease::new(
                hubuum_domain::TaskId::new(1).unwrap(),
                crate::StorageTaskClaimToken::new(Uuid::new_v4().to_string()),
            )),
            _ => unreachable!(),
        };
        assert_eq!(permit.validate_scope(&current).is_ok(), allowed);
    }

    #[rstest::rstest]
    #[case::absent(0, true)]
    #[case::same(1, true)]
    #[case::explicit_budget_clear(2, false)]
    #[case::changed_api(3, false)]
    #[case::callback(4, false)]
    fn archive_reentry_never_overwrites_present_authority(
        #[case] change: u8,
        #[case] allowed: bool,
    ) {
        let (_, owner) = fixture();
        let permit = owner.permit();
        let current = match change {
            0 => StorageExecutionScope::default(),
            1 => permit.execution_scope().clone(),
            2 => StorageExecutionScope::default().with_query_budget(None),
            3 => StorageExecutionScope::default().with_api_request(request()),
            4 => StorageExecutionScope::default().with_storage_callback(),
            _ => unreachable!(),
        };
        let result = permit.reenter_scope(&current);
        assert_eq!(result.is_ok(), allowed);
        if let Ok(scope) = result {
            assert_eq!(&scope, permit.execution_scope());
        }
    }

    #[rstest::rstest]
    #[case::original(0, true)]
    #[case::different_parent(1, false)]
    #[case::old_unbound_capture(2, false)]
    #[case::different_commitment(3, false)]
    fn archive_persisted_binding_is_not_a_reusable_permit(
        #[case] change: u8,
        #[case] allowed: bool,
    ) {
        use crate::{
            HistoryArchiveCapture, HistoryArchiveCaptureRequest, HistoryArchiveCatalog,
            HistoryArchiveInput, HistoryArchivePoint, HistoryArchiveSelection,
            StorageBackupHistorySection,
        };
        use hubuum_domain::{PrincipalIdentity, ResourceIdentity};
        let (mut registry, parent, child, scope) = parts();
        let epoch = parent.context().epoch().clone();
        let owner =
            HistoryArchiveExecutionOwner::from_admitted(parent, child, scope.clone()).unwrap();
        let parent = registry
            .admit(HistoryPublicationKind::ArchiveRead, epoch.clone())
            .unwrap();
        let child = registry.admit_producer(&parent.context(), &epoch).unwrap();
        let other = HistoryArchiveExecutionOwner::from_admitted(parent, child, scope).unwrap();
        assert_eq!(owner.permit().application(), other.permit().application());
        let now = chrono::Utc::now();
        let resource = ResourceIdentity::generate();
        let request = HistoryArchiveCaptureRequest::new(
            PrincipalIdentity::generate(),
            HistoryArchiveSelection::new(
                StorageBackupHistorySection::CollectionHistory,
                resource,
                HistoryArchivePoint::AsOf { at: now },
            ),
            crate::HistoryArchiveCatalogGeneration::default(),
            now + chrono::Duration::hours(1),
        );
        let capture = HistoryArchiveCapture::capture(
            request.clone(),
            &HistoryArchiveCatalog::empty(resource),
            owner.permit().application(),
            HistoryArchiveInput::Unavailable,
            now,
        )
        .unwrap()
        .bind_execution(owner.permit())
        .unwrap();
        let mut wire = serde_json::to_value(&capture).unwrap();
        let text = wire.to_string();
        assert!(!text.contains(&owner.permit().producer().ownership_token().to_string()));
        assert!(
            !text.contains(
                &owner
                    .permit()
                    .producer()
                    .parent()
                    .ownership_token()
                    .to_string()
            )
        );
        match change {
            2 => {
                wire.as_object_mut().unwrap().remove("execution");
            }
            3 => {
                let byte = wire["execution"]["commitment"][0].as_u64().unwrap();
                wire["execution"]["commitment"][0] = serde_json::json!(byte ^ 1);
            }
            _ => {}
        }
        let decoded: HistoryArchiveCapture = serde_json::from_value(wire).unwrap();
        let permit = if change == 1 {
            other.permit()
        } else {
            owner.permit()
        };
        assert_eq!(decoded.validate_execution(permit).is_ok(), allowed);
        let error = decoded.staging_budget_error();
        let facts = error.history_archive_budget_evidence().unwrap();
        facts
            .validate_request(&request, permit.application(), now)
            .unwrap();
        assert_eq!(facts.validate_execution(permit).is_ok(), allowed);
    }

    #[test]
    fn archive_owner_requires_exact_parent_child_pair() {
        let (_, parent, _, scope) = parts();
        let (_, _, unrelated_child, _) = parts();
        assert!(
            HistoryArchiveExecutionOwner::from_admitted(parent, unrelated_child, scope).is_err()
        );
    }

    #[rstest::rstest]
    #[case::driver_unknown(false, true, false)]
    #[case::producer_unknown(true, false, false)]
    #[case::both_joined(true, true, true)]
    fn archive_settlement_requires_both_joined_obligations(
        #[case] driver: bool,
        #[case] producer: bool,
        #[case] settled: bool,
    ) {
        let (mut registry, owner) = fixture();
        let result = |proved| {
            if proved {
                Ok(())
            } else {
                Err(StorageError::unavailable("unknown physical completion"))
            }
        };
        if let Ok(completion) = immediate(owner.after_drained(
            std::future::ready(result(driver)),
            std::future::ready(result(producer)),
        )) {
            registry.settle_producer(completion.producer()).unwrap();
            registry.settle(completion.into_publication()).unwrap();
        }
        assert_eq!(registry.active(), usize::from(!settled));
        assert_eq!(registry.active_producers(), usize::from(!settled));
    }

    #[test]
    fn archive_permit_debug_redacts_ownership_and_api_material() {
        let (_, owner) = fixture();
        let permit = owner.permit();
        let debug = format!("{permit:?}");
        assert!(!debug.contains(&permit.producer().ownership_token().to_string()));
        assert!(!debug.contains(&permit.producer().parent().ownership_token().to_string()));
        assert!(
            !debug.contains(
                &permit
                    .execution_scope()
                    .api_request_override()
                    .unwrap()
                    .owner()
                    .to_string()
            )
        );
    }
    fn publication_capture(
        owner: &HistoryArchiveExecutionOwner,
        closed: bool,
        as_of: bool,
    ) -> crate::HistoryArchiveCapture {
        use crate::{
            HistoryArchiveCapture, HistoryArchiveCaptureRequest, HistoryArchiveCatalog,
            HistoryArchiveCatalogGeneration, HistoryArchiveInput, HistoryArchivePoint,
            HistoryArchiveRow, HistoryArchiveSelection, StorageBackupHistorySection,
        };
        let row = super::super::tests::row();
        let end = row.valid_from() + chrono::Duration::seconds(10);
        let mut payload = row.payload().clone();
        payload["name"] = serde_json::json!("confidential original publication collection");
        let row = HistoryArchiveRow::new(
            row.identity(),
            row.valid_from(),
            closed.then_some(end),
            payload,
        )
        .unwrap();
        let selection = HistoryArchiveSelection::new(
            StorageBackupHistorySection::CollectionHistory,
            row.identity().resource(),
            if as_of {
                HistoryArchivePoint::AsOf {
                    at: row.valid_from(),
                }
            } else {
                HistoryArchivePoint::Exact {
                    version: row.identity().version(),
                }
            },
        );
        let now = chrono::Utc::now();
        HistoryArchiveCapture::capture(
            HistoryArchiveCaptureRequest::new(
                hubuum_domain::PrincipalIdentity::generate(),
                selection,
                HistoryArchiveCatalogGeneration::default(),
                now + chrono::Duration::minutes(5),
            ),
            &HistoryArchiveCatalog::empty(row.identity().resource()),
            owner.permit().application(),
            HistoryArchiveInput::Available(row),
            now,
        )
        .unwrap()
        .bind_execution(owner.permit())
        .unwrap()
    }

    fn owner_with_deadline() -> HistoryArchiveExecutionOwner {
        let (execution, _) =
            hubuum_task_core::TaskExecutionContext::new(std::time::Duration::from_secs(60))
                .unwrap();
        let (_, parent, child, scope) =
            parts_with_execution(Some(execution), HistoryLifecycleControl::empty());
        HistoryArchiveExecutionOwner::from_admitted(parent, child, scope).unwrap()
    }

    struct RetirementFixture {
        owner: HistoryArchiveExecutionOwner,
        capture: crate::HistoryArchiveCapture,
        handoff: crate::HistoryArchiveHandoffRecord,
        catalog: crate::HistoryArchiveCatalog,
        readback: crate::artifacts::ArtifactPublicationReceipt,
        selection: crate::HistoryWarmArchiveSelection,
    }

    impl RetirementFixture {
        fn worker_handoff(&self) -> serde_json::Value {
            use crate::{HistoryExpiryOrigin, HistoryWarmArchiveTask};
            use serde_json::json;

            let captured = self.capture.captured_at();
            let cutoff = captured + chrono::Duration::minutes(1);
            let task = HistoryWarmArchiveTask::new(
                &self.selection,
                HistoryExpiryOrigin::Manual {
                    principal: self.capture.principal(),
                },
            )
            .unwrap();
            let mut assignment = task.queue_payload().unwrap();
            assignment["selected_at"] = json!(captured - chrono::Duration::seconds(2));
            assignment["location"] = json!(self.handoff.manifest().location());
            let mut record = json!(self.handoff);
            let manifest = &mut record["manifest"];
            manifest["execution"]["deadline"] = json!(cutoff);
            manifest["available_until"] = json!(cutoff);
            manifest["movement"] = json!({
                "task": 1, "run": Uuid::new_v4(), "assignment": assignment,
                "task_deadline": cutoff + chrono::Duration::minutes(1)
            });
            record
        }
    }

    fn retirement_fixture() -> RetirementFixture {
        retirement_fixture_at(chrono::Duration::zero())
    }

    fn retirement_fixture_at(review_delay: chrono::Duration) -> RetirementFixture {
        use crate::artifacts::{
            ArtifactIdentity, ArtifactLimits, ArtifactPublicationReceipt, DestinationId,
            ManifestBuilder,
        };
        use crate::{
            HistoryArchiveCatalog, HistoryArchiveDescriptor, HistoryArchiveHandoffRecord,
            HistoryArchivePublicationManifest, RuntimeIsolationDomain,
        };
        use crate::{
            HistoryExpiryCandidate, HistoryExpiryTrigger, HistoryPolicyApplication,
            HistoryPolicyApplyRequest, HistoryPolicyBinding, HistoryPolicyChange, HistoryPolicyKey,
            HistoryPolicyRevision, HistoryPolicyScope, HistoryRetentionAnchor,
            HistoryRetentionSeconds, HistoryWarmArchiveBinding, StorageIdentityHistoryKind,
        };
        use serde_json::json;
        let location = ArtifactIdentity::new(DestinationId::generate());
        let start = chrono::DateTime::UNIX_EPOCH;
        let base = HistoryLifecycleSnapshot::new(
            HistoryLifecycleControl::empty(),
            Uuid::new_v4(),
            HistoryDeletionRevision::new(0).unwrap(),
            start,
        )
        .unwrap();
        let policy = HistoryPolicyChange::new(
            HistoryPolicyKey::new(
                StorageIdentityHistoryKind::Collection,
                HistoryPolicyScope::Deployment,
            )
            .unwrap(),
            HistoryPolicyRevision::new(0).unwrap(),
            HistoryPolicyBinding::Indefinite,
            HistoryPolicyApplication::Prospective,
        )
        .unwrap()
        .with_warm_archive(HistoryWarmArchiveBinding::Archive {
            destination: location.destination(),
            trigger: HistoryExpiryTrigger::Age {
                age_seconds: HistoryRetentionSeconds::new(0).unwrap(),
                deleted_age_seconds: None,
            },
        })
        .unwrap();
        let applied = base
            .control()
            .apply(
                HistoryPolicyApplyRequest::new(policy, None),
                hubuum_domain::PrincipalIdentity::generate(),
                base.fence(),
                start,
            )
            .unwrap();
        let (_, parent, child, scope) = parts_with_execution(None, applied.next().clone());
        let owner = HistoryArchiveExecutionOwner::from_admitted(parent, child, scope).unwrap();
        let capture = publication_capture(&owner, true, false);
        let row = capture.hot().unwrap();
        let permit = owner.permit();
        let current = HistoryLifecycleSnapshot::new(
            applied.next().clone(),
            permit.application().fence().incarnation(),
            base.fence().deletion_revision(),
            capture.captured_at() + review_delay,
        )
        .unwrap();
        let candidate = HistoryExpiryCandidate::from_evidence(
            StorageIdentityHistoryKind::Collection,
            &serde_json::from_value(row.payload()["logical_identity"].clone()).unwrap(),
            row.valid_to().map(HistoryRetentionAnchor::Closed),
            false,
        )
        .unwrap()
        .unwrap();
        let selection = current
            .select_warm_archive(&candidate, location.destination())
            .unwrap()
            .unwrap();
        let manifest = HistoryArchivePublicationManifest::from_capture(
            &capture,
            permit,
            location.clone(),
            capture.captured_at(),
        )
        .unwrap();
        let publication_response = [23_u8; 32];
        let manifest = manifest
            .with_live_publication_commitment(Sha256::digest(publication_response).into())
            .unwrap();
        let response = [8_u8; 32];
        let commitment: [u8; 32] = Sha256::digest(response).into();
        let intent = serde_json::to_vec(&json!({"protocol":2, "identity":location,
            "filesystem":{"cleanup_commitment":commitment}}))
        .unwrap();
        let intent_digest: [u8; 32] = Sha256::digest(&intent).into();
        let bytes = b"original archive";
        let mut builder = ManifestBuilder::new(location, ArtifactLimits::default());
        builder.push(bytes).unwrap();
        let mut stream = builder.finish().unwrap().verifier();
        stream.push(bytes).unwrap();
        let readback = ArtifactPublicationReceipt::from_provider_with_completion(
            intent,
            response,
            stream.finish().unwrap(),
            publication_response,
        )
        .unwrap();
        let descriptor =
            HistoryArchiveDescriptor::new(row, vec![], 1, readback.reference().clone()).unwrap();
        let catalog = HistoryArchiveCatalog::empty(row.identity().resource());
        let catalog = catalog
            .publish(catalog.generation(), vec![descriptor])
            .unwrap();
        let handoff: HistoryArchiveHandoffRecord = serde_json::from_value(json!({
            "manifest":manifest, "generation":catalog.generation(), "verified_digest":readback.reference().manifest_digest(),
            "intent_digest":intent_digest,"live_producer":manifest.producer_id(),
            "isolation":RuntimeIsolationDomain::new(Uuid::new_v4(),1,1).unwrap(), "reconciled_at":capture.captured_at()
        })).unwrap();
        RetirementFixture {
            owner,
            capture,
            handoff,
            catalog,
            readback,
            selection,
        }
    }

    #[rstest::rstest]
    #[case::intent("intent_digest")]
    #[case::verified_stream("verified_digest")]
    fn retirement_rejects_readback_from_a_different_handoff(#[case] field: &str) {
        use crate::{HistoryArchiveHandoffRecord, HistoryArchiveRetiredSource};
        let fixture = retirement_fixture();
        let mut wire = serde_json::to_value(&fixture.handoff).unwrap();
        wire[field] = serde_json::json!(vec![27; 32]);
        let changed: HistoryArchiveHandoffRecord = serde_json::from_value(wire).unwrap();
        let result = HistoryArchiveRetiredSource::from_primary(
            fixture.capture.hot().unwrap(),
            &changed,
            &fixture.readback,
            &fixture.catalog,
            &fixture.selection,
        );
        assert!(matches!(result, Err(error) if error.kind() == crate::StorageErrorKind::Conflict));
    }

    #[rstest::rstest]
    #[case::before_cutoff(1, true)]
    #[case::at_cutoff(0, false)]
    #[case::past_cutoff(-1, false)]
    fn retirement_keeps_the_original_assignments_policy_cutoff(
        #[case] seconds: i64,
        #[case] eligible: bool,
    ) {
        use crate::{HistoryExpiryOrigin, HistoryWarmArchiveTask};
        let fixture = retirement_fixture();
        let selection = &fixture.selection;
        let task = HistoryWarmArchiveTask::new(
            selection,
            HistoryExpiryOrigin::Manual {
                principal: fixture.capture.principal(),
            },
        )
        .unwrap();
        let cutoff = selection.observed_at() + chrono::Duration::seconds(seconds);
        let mut wire = serde_json::to_value(task).unwrap();
        wire["selected_at"] =
            serde_json::json!(selection.observed_at() - chrono::Duration::seconds(2));
        wire["recheck_at"] = serde_json::json!(cutoff);
        let stored: HistoryWarmArchiveTask = serde_json::from_value(wire).unwrap();
        let effective = stored.retirement_cutoff(selection);
        if eligible {
            assert_eq!(effective.unwrap(), Some(cutoff));
        } else {
            assert_eq!(
                effective.unwrap_err().kind(),
                crate::StorageErrorKind::Conflict
            );
        }
    }

    #[rstest::rstest]
    #[case::before_cutoff(0, true, true)]
    #[case::before_settlement(-1, true, false)]
    #[case::at_cutoff(60, true, false)]
    #[case::after_cutoff(61, true, false)]
    #[case::legacy_without_task_deadline(0, false, false)]
    fn retirement_cannot_outlive_the_original_worker_capture(
        #[case] review_seconds: i64,
        #[case] has_task_deadline: bool,
        #[case] eligible: bool,
    ) {
        use crate::{HistoryArchiveHandoffRecord, HistoryArchiveRetiredSource};
        use serde_json::json;
        let fixture = retirement_fixture_at(chrono::Duration::seconds(review_seconds));
        let captured = fixture.capture.captured_at();
        let cutoff = captured + chrono::Duration::minutes(1);
        let mut record = fixture.worker_handoff();
        if !has_task_deadline {
            record["manifest"]["movement"]
                .as_object_mut()
                .unwrap()
                .remove("task_deadline");
        }
        let handoff: HistoryArchiveHandoffRecord = serde_json::from_value(record).unwrap();
        let result = HistoryArchiveRetiredSource::from_primary(
            fixture.capture.hot().unwrap(),
            &handoff,
            &fixture.readback,
            &fixture.catalog,
            &fixture.selection,
        );
        if eligible {
            assert_eq!(json!(result.unwrap())["recheck_at"], json!(cutoff));
        } else {
            assert_eq!(
                result.err().expect("expired handoff").kind(),
                crate::StorageErrorKind::Conflict
            );
        }
    }

    #[rstest::rstest]
    #[case::missing_commitment(None)]
    #[case::different_provider(Some([77; 32]))]
    fn worker_retirement_requires_the_original_publication_response(
        #[case] commitment: Option<[u8; 32]>,
    ) {
        use crate::{HistoryArchiveHandoffRecord, HistoryArchiveRetiredSource};
        let fixture = retirement_fixture();
        let mut record = fixture.worker_handoff();
        record["manifest"]["live_publication_commitment"] = serde_json::json!(commitment);
        let handoff: HistoryArchiveHandoffRecord = serde_json::from_value(record).unwrap();
        let result = HistoryArchiveRetiredSource::from_primary(
            fixture.capture.hot().unwrap(),
            &handoff,
            &fixture.readback,
            &fixture.catalog,
            &fixture.selection,
        );
        assert!(matches!(result, Err(error) if error.kind() == crate::StorageErrorKind::Conflict));
    }

    #[rstest::rstest]
    #[case::original(None, true)]
    #[case::historical_name(Some("/primary/authorization/name"), false)]
    #[case::historical_id(Some("/primary/authorization/collection"), false)]
    #[case::payload(Some("/primary/payload_digest"), false)]
    #[case::closure(Some("/primary/valid_to"), false)]
    #[case::restored_image(Some("/image"), false)]
    #[case::other_publication(Some("/publication"), false)]
    fn retired_source_rechecks_its_original_handoff(
        #[case] change: Option<&str>,
        #[case] readable: bool,
    ) {
        use crate::HistoryArchiveRetiredSource;
        use serde_json::json;
        let RetirementFixture {
            owner,
            capture,
            handoff,
            catalog,
            readback,
            selection,
        } = retirement_fixture();
        let permit = owner.permit();
        let row = capture.hot().unwrap();
        let source = HistoryArchiveRetiredSource::from_primary(
            row, &handoff, &readback, &catalog, &selection,
        )
        .unwrap();
        let mut persisted = json!(source);
        if let Some(path) = change {
            let value = match path {
                "/primary/authorization/name" => json!("a different collection name"),
                "/primary/authorization/collection" => json!(91234),
                "/primary/payload_digest" => json!(vec![9; 32]),
                "/primary/valid_to" => {
                    json!(row.valid_to().unwrap() + chrono::Duration::seconds(1))
                }
                _ => json!(Uuid::new_v4()),
            };
            *persisted.pointer_mut(path).unwrap() = value;
        }
        let saved: HistoryArchiveRetiredSource = serde_json::from_value(persisted).unwrap();
        assert_eq!(
            saved
                .observe(
                    &handoff.source_receipt().unwrap(),
                    &catalog,
                    capture.selection(),
                    permit.application()
                )
                .is_ok(),
            readable
        );
    }

    #[test]
    fn publication_execution_cutoff_is_fixed_across_reconstruction_and_expiry() {
        use crate::HistoryArchivePublicationManifest;
        use crate::artifacts::{ArtifactIdentity, DestinationId};
        let owner = owner_with_deadline();
        let capture = publication_capture(&owner, true, false);
        let location = ArtifactIdentity::new(DestinationId::generate());
        let plan = HistoryArchivePublicationManifest::from_capture(
            &capture,
            owner.permit(),
            location.clone(),
            capture.captured_at(),
        )
        .unwrap();
        let cutoff = owner.permit().execution_deadline().unwrap();
        assert_eq!(plan.execution_deadline(), cutoff);
        assert!(cutoff < capture.available_until());
        let later = capture.captured_at() + chrono::Duration::seconds(1);
        let repeated = HistoryArchivePublicationManifest::from_capture(
            &capture,
            &owner.permit().clone(),
            location.clone(),
            later,
        )
        .unwrap();
        assert_eq!(repeated, plan);
        plan.validate_capture(&capture, owner.permit(), later)
            .unwrap();
        assert_eq!(
            capture.coverage(cutoff),
            crate::HistoryArchiveCoverageState::Complete
        );
        assert!(
            plan.validate_capture(&capture, owner.permit(), cutoff)
                .is_err()
        );
        assert!(
            HistoryArchivePublicationManifest::from_capture(
                &capture,
                owner.permit(),
                location,
                cutoff,
            )
            .is_err()
        );
    }

    #[rstest::rstest]
    #[case::extends(true)]
    #[case::erases(false)]
    fn publication_rejects_changed_original_execution_cutoff(#[case] extends: bool) {
        use crate::HistoryArchivePublicationManifest;
        use crate::artifacts::{ArtifactIdentity, DestinationId};
        let owner = owner_with_deadline();
        let capture = publication_capture(&owner, true, false);
        let plan = HistoryArchivePublicationManifest::from_capture(
            &capture,
            owner.permit(),
            ArtifactIdentity::new(DestinationId::generate()),
            capture.captured_at(),
        )
        .unwrap();
        let mut wire = serde_json::to_value(&plan).unwrap();
        wire["execution"]["deadline"] = if extends {
            serde_json::json!(plan.execution_deadline() + chrono::Duration::seconds(10))
        } else {
            serde_json::Value::Null
        };
        // Well-formed metadata remains non-authoritative until compared with
        // the SAME admitted permit and original retained capture.
        let changed: HistoryArchivePublicationManifest = serde_json::from_value(wire).unwrap();
        assert!(
            changed
                .validate_capture(&capture, owner.permit(), capture.captured_at())
                .is_err()
        );
    }

    #[test]
    fn publication_cutoff_cannot_precede_its_original_capture() {
        use crate::HistoryArchivePublicationManifest;
        use crate::artifacts::{ArtifactIdentity, DestinationId};
        let owner = owner_with_deadline();
        let capture = publication_capture(&owner, true, false);
        let plan = HistoryArchivePublicationManifest::from_capture(
            &capture,
            owner.permit(),
            ArtifactIdentity::new(DestinationId::generate()),
            capture.captured_at(),
        )
        .unwrap();
        let mut wire = serde_json::to_value(plan).unwrap();
        wire["execution"]["deadline"] =
            serde_json::json!(capture.captured_at() - chrono::Duration::seconds(1));
        assert!(serde_json::from_value::<HistoryArchivePublicationManifest>(wire).is_err());
    }

    #[rstest::rstest]
    #[case::exact(false)]
    #[case::as_of(true)]
    fn archive_publication_manifest_retains_one_original_closed_version(#[case] as_of: bool) {
        use crate::artifacts::{ArtifactIdentity, DestinationId};
        use crate::{HISTORY_ARCHIVE_PUBLICATION_BYTES, HistoryArchivePublicationManifest};
        let (_, owner) = fixture();
        let mut capture = publication_capture(&owner, true, as_of);
        let location = ArtifactIdentity::new(DestinationId::generate());
        let plan = HistoryArchivePublicationManifest::from_capture(
            &capture,
            owner.permit(),
            location.clone(),
            capture.captured_at(),
        )
        .unwrap();
        let wire = serde_json::to_vec(&plan).unwrap();
        let decoded: HistoryArchivePublicationManifest = serde_json::from_slice(&wire).unwrap();
        assert_eq!(decoded, plan);
        assert_eq!(plan.capture(), capture.id());
        assert_eq!(plan.location(), &location);
        assert_eq!(plan.identity(), capture.hot().unwrap().identity());
        assert_eq!(plan.generation(), capture.generation());
        assert_eq!(plan.available_until(), capture.available_until());
        assert_eq!(
            plan.source_bytes(),
            serde_json::to_vec(capture.hot().unwrap()).unwrap().len() as u64
        );
        assert_eq!(
            plan.reserved_artifact_bytes(),
            HISTORY_ARCHIVE_PUBLICATION_BYTES
        );
        assert!(wire.len() < 256 * 1024);
        // Cumulative read work is charged separately; it cannot renew or
        // invalidate the immutable producer input commitment.
        capture.reserve(1024, capture.captured_at()).unwrap();
        decoded
            .validate_capture(&capture, owner.permit(), capture.captured_at())
            .unwrap();
        let wire = String::from_utf8(wire).unwrap();
        assert!(!wire.contains(&owner.permit().producer().ownership_token().to_string()));
        assert!(
            !wire.contains(
                &owner
                    .permit()
                    .producer()
                    .parent()
                    .ownership_token()
                    .to_string()
            )
        );
        let debug = format!("{plan:?}");
        assert!(!debug.contains(capture.authorization().unwrap().name()));
        assert!(!wire.contains(capture.authorization().unwrap().name()));
    }

    #[rstest::rstest]
    #[case::open(0)]
    #[case::deadline(1)]
    #[case::before_capture(2)]
    #[case::different_original_owner(3)]
    #[case::different_capture(4)]
    #[case::tampered_payload(5)]
    #[case::renewed_deadline(6)]
    fn archive_publication_manifest_rejects_refreshed_or_changed_input(#[case] change: u8) {
        use crate::HistoryArchivePublicationManifest;
        use crate::artifacts::{ArtifactIdentity, DestinationId};
        let (_, owner) = fixture();
        let capture = publication_capture(&owner, true, false);
        let location = ArtifactIdentity::new(DestinationId::generate());
        let now = capture.captured_at();
        let plan = HistoryArchivePublicationManifest::from_capture(
            &capture,
            owner.permit(),
            location.clone(),
            now,
        )
        .unwrap();
        match change {
            0 => {
                let open = publication_capture(&owner, false, false);
                assert!(
                    HistoryArchivePublicationManifest::from_capture(
                        &open,
                        owner.permit(),
                        location,
                        open.captured_at()
                    )
                    .is_err()
                );
            }
            1 => assert!(
                plan.validate_capture(&capture, owner.permit(), capture.available_until())
                    .is_err()
            ),
            2 => assert!(
                plan.validate_capture(
                    &capture,
                    owner.permit(),
                    now - chrono::Duration::nanoseconds(1)
                )
                .is_err()
            ),
            3 => {
                let (_, other) = fixture();
                assert!(
                    plan.validate_capture(&capture, other.permit(), now)
                        .is_err()
                );
            }
            4 => {
                let other = publication_capture(&owner, true, false);
                assert!(
                    plan.validate_capture(&other, owner.permit(), other.captured_at())
                        .is_err()
                );
            }
            5 | 6 => {
                let mut wire = serde_json::to_value(&capture).unwrap();
                if change == 5 {
                    wire["hot"]["payload"]["description"] =
                        serde_json::json!("changed immutable content");
                } else {
                    wire["available_until"] = serde_json::to_value(
                        capture.available_until() + chrono::Duration::seconds(1),
                    )
                    .unwrap();
                }
                let changed = serde_json::from_value(wire).unwrap();
                assert!(
                    plan.validate_capture(&changed, owner.permit(), now)
                        .is_err()
                );
            }
            _ => unreachable!(),
        }
    }

    #[rstest::rstest]
    #[case::zero_input("source_bytes", serde_json::json!(0))]
    #[case::oversize_input("source_bytes", serde_json::json!(crate::HISTORY_ARCHIVE_ROW_BYTES + 1))]
    #[case::nil_capture("capture", serde_json::json!(Uuid::nil()))]
    #[case::empty_commitment("source_digest", serde_json::json!(vec![0; 32]))]
    #[case::invalid_interval("valid_to", serde_json::json!("1970-01-01T00:00:10Z"))]
    fn archive_publication_manifest_decode_preserves_bounds(
        #[case] key: &str,
        #[case] value: serde_json::Value,
    ) {
        use crate::HistoryArchivePublicationManifest;
        use crate::artifacts::{ArtifactIdentity, DestinationId};
        let (_, owner) = fixture();
        let capture = publication_capture(&owner, true, false);
        let plan = HistoryArchivePublicationManifest::from_capture(
            &capture,
            owner.permit(),
            ArtifactIdentity::new(DestinationId::generate()),
            capture.captured_at(),
        )
        .unwrap();
        let mut wire = serde_json::to_value(plan).unwrap();
        wire[key] = value;
        assert!(serde_json::from_value::<HistoryArchivePublicationManifest>(wire).is_err());
    }
    #[test]
    fn publication_request_retains_exact_opaque_intent_without_minting_ownership() {
        use crate::artifacts::{ArtifactIdentity, ArtifactLimits, DestinationId};
        use crate::{
            HistoryArchiveEncodedArtifactIntent, HistoryArchivePublicationManifest,
            HistoryArchivePublicationRequest,
        };
        let (_, owner) = fixture();
        let capture = publication_capture(&owner, true, false);
        let manifest = HistoryArchivePublicationManifest::from_capture(
            &capture,
            owner.permit(),
            ArtifactIdentity::new(DestinationId::generate()),
            capture.captured_at(),
        )
        .unwrap();
        let encoded = b"opaque private producer encoding, not interpreted by core".to_vec();
        let limits = ArtifactLimits::builder()
            .artifact_bytes(crate::HISTORY_ARCHIVE_PUBLICATION_BYTES)
            .build()
            .unwrap();
        let intent = HistoryArchiveEncodedArtifactIntent::try_new(
            manifest.location().clone(),
            limits,
            encoded.clone(),
            manifest.request_commitment().unwrap(),
        )
        .unwrap();
        let request = HistoryArchivePublicationRequest::try_new(manifest.clone(), intent).unwrap();
        assert_eq!(request.intent().encoded(), encoded);
        assert_eq!(request.intent().identity(), manifest.location());
        assert_eq!(request.intent().limits(), limits);
        assert_eq!(
            request.intent().digest(),
            &<[u8; 32]>::from(Sha256::digest(&encoded))
        );
        assert_eq!(
            request.retained_manifest_bytes().unwrap(),
            manifest.retained_manifest_bytes().unwrap() + encoded.len()
        );
        request
            .validate_capture(&capture, owner.permit(), capture.captured_at())
            .unwrap();
        assert!(!format!("{request:?}").contains("opaque private producer"));
    }

    #[rstest::rstest]
    #[case::foreign_identity(0)]
    #[case::different_request(1)]
    #[case::input_exceeds_ceiling(2)]
    fn publication_request_rejects_uncorrelated_provider_metadata(#[case] change: u8) {
        use crate::artifacts::{ArtifactIdentity, ArtifactLimits, DestinationId};
        use crate::{
            HistoryArchiveEncodedArtifactIntent, HistoryArchivePublicationManifest,
            HistoryArchivePublicationRequest,
        };
        let (_, owner) = fixture();
        let capture = publication_capture(&owner, true, false);
        let manifest = HistoryArchivePublicationManifest::from_capture(
            &capture,
            owner.permit(),
            ArtifactIdentity::new(DestinationId::generate()),
            capture.captured_at(),
        )
        .unwrap();
        let identity = if change == 0 {
            ArtifactIdentity::new(DestinationId::generate())
        } else {
            manifest.location().clone()
        };
        let mut commitment = manifest.request_commitment().unwrap();
        if change == 1 {
            commitment[0] ^= 1;
        }
        let ceiling = if change == 2 {
            1
        } else {
            crate::HISTORY_ARCHIVE_PUBLICATION_BYTES
        };
        let limits = ArtifactLimits::builder()
            .artifact_bytes(ceiling)
            .build()
            .unwrap();
        let intent =
            HistoryArchiveEncodedArtifactIntent::try_new(identity, limits, vec![1], commitment)
                .unwrap();
        assert!(HistoryArchivePublicationRequest::try_new(manifest, intent).is_err());
    }

    #[rstest::rstest]
    #[case::exact_boundary(0, true)]
    #[case::one_over_aggregate(1, false)]
    fn publication_request_accounts_manifest_and_intent_as_one_budget(
        #[case] extra: usize,
        #[case] allowed: bool,
    ) {
        use crate::artifacts::{ArtifactIdentity, ArtifactLimits, DestinationId};
        use crate::{
            HistoryArchiveEncodedArtifactIntent, HistoryArchivePublicationManifest,
            HistoryArchivePublicationRequest,
        };
        let (_, owner) = fixture();
        let capture = publication_capture(&owner, true, false);
        let manifest = HistoryArchivePublicationManifest::from_capture(
            &capture,
            owner.permit(),
            ArtifactIdentity::new(DestinationId::generate()),
            capture.captured_at(),
        )
        .unwrap();
        let manifest_bytes = crate::history_archive_encoded_bytes(
            &manifest,
            crate::HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES,
        )
        .unwrap()
        .len();
        let encoded =
            vec![0x20; crate::HISTORY_ARCHIVE_PUBLICATION_MANIFEST_BYTES - manifest_bytes + extra];
        let limits = ArtifactLimits::builder()
            .artifact_bytes(crate::HISTORY_ARCHIVE_PUBLICATION_BYTES)
            .build()
            .unwrap();
        let intent = HistoryArchiveEncodedArtifactIntent::try_new(
            manifest.location().clone(),
            limits,
            encoded,
            manifest.request_commitment().unwrap(),
        )
        .unwrap();
        let result = HistoryArchivePublicationRequest::try_new(manifest, intent);
        assert_eq!(result.is_ok(), allowed);
        if let Err(error) = result {
            assert_eq!(error.kind(), crate::StorageErrorKind::InputTooLarge);
        }
    }
}
