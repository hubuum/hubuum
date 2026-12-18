use super::StorageAuditEvent;
use crate::{ApiRequestRejection, StorageError};
use hubuum_budget::{ByteBudget, ByteLimit};
use serde::Serialize;

/// Cumulative logical source bytes for one authorized audit page.
pub struct StorageAuditPageBudget(ByteBudget);

impl Default for StorageAuditPageBudget {
    fn default() -> Self {
        Self(ByteLimit::new(Self::MAX_BYTES).start())
    }
}

impl StorageAuditPageBudget {
    pub const MAX_BYTES: usize = 64 * 1024 * 1024;

    /// Charge a backend measurement before fetching or copying its contents.
    pub fn charge(&mut self, bytes: usize) -> Result<(), StorageError> {
        self.0
            .consume(bytes)
            .map_err(|_| StorageError::api_request(ApiRequestRejection::SourceBytes))
    }

    /// Measure resident fields by reference. A related reader never touches
    /// the source collection's before and after documents.
    pub fn charge_recorded(
        &mut self,
        row: &StorageAuditEvent,
        snapshots: bool,
    ) -> Result<(), StorageError> {
        let (event, _, _) = row.as_parts();
        self.charge(256)?;
        for text in [
            Some(event.entity_type().as_str()),
            Some(event.action().as_str()),
            Some(event.actor_kind().as_str()),
            Some(event.summary()),
            event.entity_name(),
            event.correlation_id().map(|id| id.as_str()),
            event.trace_link().map(|link| link.trace_id()),
            event.trace_link().map(|link| link.span_id()),
            event
                .provenance()
                .actor
                .principal
                .as_ref()
                .and_then(|actor| actor.name.as_deref()),
            event
                .provenance()
                .initiator
                .as_ref()
                .and_then(|actor| actor.name.as_deref()),
        ]
        .into_iter()
        .flatten()
        {
            self.charge(text.len())?;
        }
        self.charge_json(event.metadata())?;
        if let Some(identity) = row.logical_identity() {
            self.charge_json(identity)?;
        }
        if snapshots {
            for document in [event.before(), event.after()].into_iter().flatten() {
                self.charge_json(document)?;
            }
        }
        Ok(())
    }

    fn charge_json(&mut self, field: &impl Serialize) -> Result<(), StorageError> {
        let limit = self.0.limit();
        let mut writer = self.0.writer(std::io::sink(), limit);
        serde_json::to_writer(&mut writer, field).map_err(|error| {
            if writer.budget().exceeded() {
                StorageError::api_request(ApiRequestRejection::SourceBytes)
            } else {
                StorageError::internal(format!("Could not measure audit source: {error}"))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use hubuum_events_core::{Action, ActorKind, EntityType, EventEnvelope, EventSequence};
    use rstest::rstest;
    use serde_json::json;
    use uuid::Uuid;

    #[rstest]
    #[case::direct(true, Some(ApiRequestRejection::SourceBytes))]
    #[case::related(false, None)]
    fn only_visible_snapshots_consume_the_remaining_page_budget(
        #[case] direct: bool,
        #[case] expected: Option<ApiRequestRejection>,
    ) {
        let envelope = EventEnvelope::builder()
            .id(EventSequence::new(1).unwrap())
            .event_id(Uuid::new_v4())
            .occurred_at(Utc::now())
            .entity_type(EntityType::Collection)
            .action(Action::Created)
            .actor_kind(ActorKind::System)
            .summary("audit".to_string())
            .before(Some(json!({"field": "x".repeat(256)})))
            .try_build()
            .unwrap();
        let event = StorageAuditEvent::new(envelope, None, None);
        let mut budget = StorageAuditPageBudget(ByteLimit::new(600).start());
        budget.charge_recorded(&event, false).unwrap();
        let result = budget.charge_recorded(&event, direct);
        assert_eq!(
            result.err().and_then(|e| e.api_request_rejection()),
            expected
        );
    }
}
