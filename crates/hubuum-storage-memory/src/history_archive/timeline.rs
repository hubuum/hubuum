//! A staged window lives on its original pins. Reclaiming a pin releases
//! both its capture and its share of the result from the same reservation.
#[cfg(test)]
mod tests;
use super::*;
use hubuum_storage_core::HistoryArchiveTimelineFragments;

#[derive(Clone)]
pub(super) struct Member {
    timeline: Uuid,
    ordinal: usize,
    header: Option<Arc<[u8]>>,
    row: Option<Arc<[u8]>>,
}

fn changed() -> StorageError {
    StorageError::conflict("Archive timeline changed. Request a new window")
}

impl MemoryHistoryArchive {
    fn direct_pin(
        &self,
        id: Uuid,
        principal: PrincipalIdentity,
        now: DateTime<Utc>,
    ) -> Option<&HistoryArchiveCapture> {
        self.captures.get(&id).filter(|capture| {
            capture.principal() == principal
                && capture.coverage(now) != HistoryArchiveCoverageState::Expired
                && self.retrievals.is_direct(id)
        })
    }
}

pub(super) fn validate(
    state: &MemoryState,
    check: &HistoryArchiveTimelineCheck<'_>,
) -> Result<(), StorageError> {
    entry(state, check.permit())?;
    state.check_archive_access(
        check.principal(),
        check.actor(),
        check.local_admin(),
        [(check.collection(), check.resource(), check.current_name())],
    )?;
    let archive = &state.history_archive;
    let missing = || StorageError::not_found("History request unavailable");
    if expiry_pending(state, check.resource()) {
        return Err(missing());
    }
    let now = Utc::now();
    for (ordinal, &pin) in check.pins().iter().enumerate() {
        let current = archive
            .direct_pin(pin.id(), check.actor(), now)
            .ok_or_else(missing)?;
        if current != pin
            || check.checkpoint().is_some_and(|id| {
                archive
                    .timeline_members
                    .get(&pin.id())
                    .is_none_or(|member| member.timeline != id || member.ordinal != ordinal)
            })
        {
            return Err(changed());
        }
    }
    let empty = HistoryArchiveCatalog::empty(check.resource());
    if archive
        .protected_catalog(check.resource())
        .unwrap_or(&empty)
        != check.catalog()
    {
        return Err(changed());
    }
    check.validate_time(Utc::now())
}

pub(super) async fn stage(
    storage: &MemoryStorage,
    stage: &HistoryArchiveTimelineStage<'_>,
) -> Result<(), StorageError> {
    let check = stage.check();
    let mut state = storage.state.write_history_archive(check.permit()).await?;
    validate(&state, check)?;
    let archive = &state.history_archive;
    if archive
        .timeline_members
        .values()
        .any(|m| m.timeline == stage.id())
    {
        return Err(changed());
    }

    // A conflict or capacity refusal at the last pin must leave earlier
    // reservations intact. Prepare the bounded additions before applying any.
    let mut total = archive.staging_bytes;
    let mut additions = Vec::with_capacity(check.pins().len());
    for (ordinal, pin) in check.pins().iter().enumerate() {
        let id = pin.id();
        if archive.timeline_members.contains_key(&id) {
            return Err(changed());
        }
        let extra = stage.member_bytes(ordinal);
        let bytes = archive.capture_reservations.get(&id).ok_or_else(changed)? + extra;
        total += extra;
        if bytes > HISTORY_ARCHIVE_CAPTURE_BYTES || total > HISTORY_ARCHIVE_STAGING_BYTES {
            return Err(StorageError::input_too_large(
                "Archive timeline staging budget exceeded",
            ));
        }
        let member = Member {
            timeline: stage.id(),
            ordinal,
            header: (ordinal == 0).then(|| Arc::from(stage.header())),
            row: stage.rows()[ordinal].as_deref().map(Arc::from),
        };
        additions.push((id, bytes, member));
    }
    state.require_archive_task_lease(check.permit().execution_scope().task_lease())?;
    check.validate_time(Utc::now())?;
    let archive = &mut state.history_archive;
    for (id, bytes, member) in additions {
        archive.capture_reservations.insert(id, bytes);
        archive.timeline_members.insert(id, member);
    }
    archive.staging_bytes = total;
    Ok(())
}

pub(super) fn load(
    state: &MemoryState,
    id: Uuid,
    principal: PrincipalIdentity,
    permit: &HistoryArchiveExecutionPermit,
) -> Result<Option<HistoryArchiveTimelineSnapshot>, StorageError> {
    entry(state, permit)?;
    let archive = &state.history_archive;
    // At most one member per capture, bounded by the archive staging limit.
    let mut members: Vec<_> = archive
        .timeline_members
        .iter()
        .filter(|(_, member)| member.timeline == id)
        .collect();
    members.sort_unstable_by_key(|(_, member)| member.ordinal);
    let Some(&(_, first)) = members.first() else {
        return Ok(None);
    };
    let now = Utc::now();
    let mut pins = Vec::with_capacity(members.len());
    let mut rows = Vec::with_capacity(members.len());
    for (ordinal, (&capture, member)) in members.into_iter().enumerate() {
        let Some(pin) = archive.direct_pin(capture, principal, now) else {
            return Ok(None);
        };
        if member.ordinal != ordinal || member.header.is_some() != (ordinal == 0) {
            return Err(changed());
        }
        pins.push(pin.clone());
        rows.push(member.row.as_deref().map(<[u8]>::to_vec));
    }
    let resource = pins[0].selection().resource();
    if expiry_pending(state, resource) {
        return Ok(None);
    }
    let catalog = archive
        .protected_catalog(resource)
        .cloned()
        .unwrap_or_else(|| HistoryArchiveCatalog::empty(resource));
    HistoryArchiveTimelineFragments::new(
        first.header.as_deref().ok_or_else(changed)?.to_vec(),
        rows,
    )?
    .restore(id, principal, catalog, pins, permit, Utc::now())
    .map(Some)
}
