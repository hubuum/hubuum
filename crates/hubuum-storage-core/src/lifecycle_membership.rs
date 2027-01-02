//! The v1 digest covers the complete, scoped UUID manifest independently of JSON.
use std::fmt::Write;

use hubuum_domain::ResourceIdentity;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{ProtectedErasureMembership, StorageRecordIdentity};

/// Exact members of one immutable, collection-scoped lifecycle audit manifest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LifecycleAuditMembership {
    operation: Uuid,
    membership: Uuid,
    collection: ResourceIdentity,
    targets: Vec<StorageRecordIdentity>,
}

impl LifecycleAuditMembership {
    /// Callers supply unique members from a validated, bounded expiry manifest
    /// or the original single-copy deletion binding.
    pub(crate) fn retained(
        operation: Uuid,
        membership: Uuid,
        collection: ResourceIdentity,
        mut targets: Vec<StorageRecordIdentity>,
    ) -> Self {
        targets.sort_unstable_by_key(|target| {
            (*target.resource().as_bytes(), *target.version().as_bytes())
        });
        Self {
            operation,
            membership,
            collection,
            targets,
        }
    }

    pub const fn operation(&self) -> Uuid {
        self.operation
    }
    pub const fn membership(&self) -> Uuid {
        self.membership
    }
    pub const fn collection(&self) -> ResourceIdentity {
        self.collection
    }
    pub fn targets(&self) -> &[StorageRecordIdentity] {
        &self.targets
    }
}

impl From<ProtectedErasureMembership> for LifecycleAuditMembership {
    fn from(evidence: ProtectedErasureMembership) -> Self {
        Self::retained(
            evidence.operation(),
            evidence.membership(),
            evidence.collection(),
            vec![evidence.target()],
        )
    }
}

/// The owning expiry manifest already guarantees distinct, bounded pairs.
/// Protected single-copy deletion supplies its one validated binding.
pub(crate) fn canonical_membership(
    membership: Uuid,
    collection: ResourceIdentity,
    operation: Uuid,
    members: Vec<StorageRecordIdentity>,
) -> Value {
    LifecycleAuditMembership::retained(operation, membership, collection, members)
        .canonical_evidence()
}

impl LifecycleAuditMembership {
    pub(crate) fn canonical_evidence(&self) -> Value {
        let Self {
            membership,
            collection,
            operation,
            targets,
        } = self;
        let mut encoded =
            format!("hubuum-lifecycle-membership-v1\n{membership}\n{collection}\n{operation}\n");
        for target in targets {
            writeln!(encoded, "{}\t{}", target.resource(), target.version())
                .expect("writing to a String");
        }
        protected_evidence(*membership, targets.len(), encoded.as_bytes())
    }
}

pub(crate) fn protected_evidence(membership: Uuid, count: usize, bytes: &[u8]) -> Value {
    let sha256 = Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    json!({
        "membership_id": membership, "format_version": 1, "sha256": sha256,
        "count": count, "encoded_bytes": bytes.len(), "expires_at": null, "retention": "control_lineage"
    })
}
