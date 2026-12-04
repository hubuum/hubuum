//! The v1 digest covers the complete, scoped UUID manifest independently of JSON.
use std::fmt::Write;

use hubuum_domain::ResourceIdentity;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::StorageRecordIdentity;

/// The owning expiry manifest already guarantees distinct, bounded pairs.
/// Protected single-copy deletion supplies its one validated binding.
pub(crate) fn canonical_membership(
    membership: Uuid,
    collection: ResourceIdentity,
    operation: Uuid,
    mut members: Vec<StorageRecordIdentity>,
) -> Value {
    members.sort_unstable_by_key(|target| {
        (*target.resource().as_bytes(), *target.version().as_bytes())
    });
    let mut encoded =
        format!("hubuum-lifecycle-membership-v1\n{membership}\n{collection}\n{operation}\n");
    for target in &members {
        writeln!(encoded, "{}\t{}", target.resource(), target.version())
            .expect("writing to a String");
    }
    protected_evidence(membership, members.len(), encoded.as_bytes())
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
