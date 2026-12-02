//! Minimal source authorization evidence retained after the task details or input pin expire.
use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hubuum_domain::TaskIdentity;
use serde::{Deserializer, Serializer};

/// The receipt retains the selected version and a commitment to its original authority.
/// A later session must reproduce that authority and pass live policy checks to use it.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryArchiveReceiptScope {
    collection: CollectionId,
    point: ReceiptPoint,
    #[serde(with = "commitment")]
    commitment: [u8; 32],
}

// UUIDs and RFC 3339 timestamps have disjoint encodings. Their compact form
// keeps a maximal receipt inside the existing 1-KiB control recovery reservation.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(untagged)]
enum ReceiptPoint {
    Version(VersionIdentity),
    AsOf(DateTime<Utc>),
}

mod commitment {
    use super::*;

    pub(super) fn serialize<S: Serializer>(
        bytes: &[u8; 32],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&URL_SAFE_NO_PAD.encode(bytes))
    }
    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<[u8; 32], D::Error> {
        let value = String::deserialize(deserializer)?;
        let mut bytes = [0; 32];
        if value.len() != 43 || URL_SAFE_NO_PAD.decode_slice(value.as_bytes(), &mut bytes) != Ok(32)
        {
            return Err(serde::de::Error::custom(
                "Invalid archive receipt commitment",
            ));
        }
        Ok(bytes)
    }
}

impl HistoryArchiveReceiptScope {
    pub const fn collection(&self) -> CollectionId {
        self.collection
    }
    pub const fn point(self) -> HistoryArchivePoint {
        match self.point {
            ReceiptPoint::Version(version) => HistoryArchivePoint::Exact { version },
            ReceiptPoint::AsOf(at) => HistoryArchivePoint::AsOf { at },
        }
    }

    /// Mint only from the reviewed task's atomic, execution-bound capture. The task identity,
    /// resource incarnation, original historical attributes and deletion fences are immutable.
    pub(super) fn from_capture(
        capture: &HistoryArchiveCapture,
        collection: CollectionId,
    ) -> Result<Self, StorageError> {
        let Some(execution) = capture.execution.as_ref() else {
            return Err(invalid("Archive receipt requires its original execution"));
        };
        if capture.task_id().is_none()
            || capture
                .authorization()
                .is_some_and(|facts| facts.collection() != collection)
        {
            return Err(invalid(
                "Archive receipt requires its original task and collection",
            ));
        }
        let task = TaskIdentity::from_bytes(*capture.id().as_bytes())
            .map_err(|_| invalid("Invalid original archive task identity"))?;
        Ok(Self::observe(
            task,
            capture.principal,
            collection,
            capture.selection(),
            capture.authorization(),
            execution.history,
            execution.generation,
        ))
    }

    pub(super) fn observe(
        task: TaskIdentity,
        principal: PrincipalIdentity,
        collection: CollectionId,
        selection: &HistoryArchiveSelection,
        facts: Option<&HistoryArchiveAuthorization>,
        history: crate::HistoryReviewFence,
        generation: crate::HistoryPublicationGeneration,
    ) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"hubuum-archive-task-receipt-scope-v1");
        hash.update(task.as_bytes());
        hash.update(principal.as_bytes());
        hash.update(collection.id().to_be_bytes());
        hash.update(selection.resource().as_bytes());
        hash.update(history.incarnation().as_bytes());
        hash.update(history.deletion_revision().value().to_be_bytes());
        hash.update(history.authority_revision().value().to_be_bytes());
        hash.update(generation.value().to_be_bytes());
        let point = match (facts, selection.point()) {
            (Some(facts), _) => ReceiptPoint::Version(facts.identity().version()),
            (None, HistoryArchivePoint::Exact { version }) => ReceiptPoint::Version(*version),
            (None, HistoryArchivePoint::AsOf { at }) => ReceiptPoint::AsOf(*at),
        };
        if let Some(facts) = facts {
            hash.update([1]);
            hash.update(facts.collection().id().to_be_bytes());
            hash.update(facts.identity().resource().as_bytes());
            hash.update(facts.identity().version().as_bytes());
            hash.update(facts.name().as_bytes());
        } else {
            hash.update([0]);
            match point {
                ReceiptPoint::Version(version) => hash.update(version.as_bytes()),
                ReceiptPoint::AsOf(at) => {
                    hash.update(at.timestamp().to_be_bytes());
                    hash.update(at.timestamp_subsec_nanos().to_be_bytes());
                }
            }
        }
        Self {
            collection,
            point,
            commitment: hash.finalize().into(),
        }
    }
}
