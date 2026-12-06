//! Bounded operator declarations for copies managed by another backup or replica system.
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{ArchiveInventoryFingerprint, ArchiveRewriteFingerprint};
use crate::{DELETION_CONTROL_MAX_COPIES, StorageError, StorageValidationError};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum DeclaredArchiveCopyKind {
    Backup,
    Replica,
}

/// A stable, opaque copy identifier supplied by the operator. Physical storage
/// paths, endpoint names and credentials are excluded from the declaration.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "DeclaredCopyInput")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DeclaredArchiveCopy {
    id: Uuid,
    kind: DeclaredArchiveCopyKind,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeclaredCopyInput {
    id: Uuid,
    kind: DeclaredArchiveCopyKind,
}

impl TryFrom<DeclaredCopyInput> for DeclaredArchiveCopy {
    type Error = StorageValidationError;

    fn try_from(input: DeclaredCopyInput) -> Result<Self, Self::Error> {
        Self::new(input.id, input.kind)
    }
}

impl DeclaredArchiveCopy {
    pub fn new(id: Uuid, kind: DeclaredArchiveCopyKind) -> Result<Self, StorageValidationError> {
        if id.is_nil() {
            return Err(StorageValidationError::invalid(
                "A declared archive copy requires a non-nil UUID",
            ));
        }
        Ok(Self { id, kind })
    }

    pub const fn id(self) -> Uuid {
        self.id
    }
}

impl FromStr for DeclaredArchiveCopy {
    type Err = StorageValidationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (kind, id) = value.split_once(':').ok_or_else(|| {
            StorageValidationError::invalid("Expected backup:UUID or replica:UUID")
        })?;
        let kind = match kind {
            "backup" => DeclaredArchiveCopyKind::Backup,
            "replica" => DeclaredArchiveCopyKind::Replica,
            _ => {
                return Err(StorageValidationError::invalid(
                    "Expected backup:UUID or replica:UUID",
                ));
            }
        };
        Self::new(
            id.parse()
                .map_err(|_| StorageValidationError::invalid("Invalid declared copy UUID"))?,
            kind,
        )
    }
}

/// Every entry covers the reviewed target set until its owning system supplies
/// independent evidence. Discovered archive segments use their own issuer receipts.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "Vec<DeclaredArchiveCopy>")]
pub struct DeclaredArchiveCopies(Vec<DeclaredArchiveCopy>);

impl TryFrom<Vec<DeclaredArchiveCopy>> for DeclaredArchiveCopies {
    type Error = StorageValidationError;

    fn try_from(mut copies: Vec<DeclaredArchiveCopy>) -> Result<Self, Self::Error> {
        if copies.len() > DELETION_CONTROL_MAX_COPIES {
            return Err(StorageValidationError::invalid(
                "Too many declared backup and replica copies",
            ));
        }
        copies.sort_unstable_by_key(|copy| copy.id);
        if copies.windows(2).any(|pair| pair[0].id == pair[1].id) {
            return Err(StorageValidationError::invalid(
                "Declared copies require distinct UUIDs",
            ));
        }
        Ok(Self(copies))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct DeclaredArchiveCopyFingerprint(ArchiveInventoryFingerprint);

impl FromStr for DeclaredArchiveCopyFingerprint {
    type Err = StorageValidationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value.parse().map(Self)
    }
}

impl DeclaredArchiveCopies {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn entries(&self) -> &[DeclaredArchiveCopy] {
        &self.0
    }

    pub fn contains(&self, id: Uuid) -> bool {
        self.0.binary_search_by_key(&id, |copy| copy.id).is_ok()
    }

    pub fn fingerprint(
        &self,
        rewrite: &ArchiveRewriteFingerprint,
    ) -> Option<DeclaredArchiveCopyFingerprint> {
        if self.is_empty() {
            return None;
        }
        let mut digest = Sha256::new();
        digest.update(b"hubuum/archive-declared-copies/v1\0");
        digest.update(rewrite.as_str().as_bytes());
        for copy in &self.0 {
            digest.update(copy.id.as_bytes());
            digest.update([match copy.kind {
                DeclaredArchiveCopyKind::Backup => 1,
                DeclaredArchiveCopyKind::Replica => 2,
            }]);
        }
        Some(DeclaredArchiveCopyFingerprint(
            ArchiveInventoryFingerprint::from_digest(digest.finalize().into()),
        ))
    }

    pub fn require_review(
        &self,
        rewrite: &ArchiveRewriteFingerprint,
        expected: Option<&DeclaredArchiveCopyFingerprint>,
    ) -> Result<(), StorageError> {
        if self.fingerprint(rewrite).as_ref() != expected {
            return Err(StorageError::conflict(
                "Review the declared backup and replica copies for this archive selection",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;
    use serde_json::json;

    fn rewrite(byte: u8) -> ArchiveRewriteFingerprint {
        ArchiveInventoryFingerprint::from_digest([byte; 32])
            .as_str()
            .parse()
            .unwrap()
    }

    #[rstest]
    #[case::order_only("order", true)]
    #[case::changed_owner_kind("kind", false)]
    #[case::changed_copy_id("id", false)]
    #[case::different_rewrite("rewrite", false)]
    #[case::omitted("omitted", false)]
    fn declared_copy_confirmation_binds_the_reviewed_set(
        #[case] change: &str,
        #[case] matches: bool,
    ) {
        use DeclaredArchiveCopyKind::{Backup, Replica};
        let copy = |id, kind| DeclaredArchiveCopy::new(Uuid::from_u128(id), kind).unwrap();
        let confirmed = DeclaredArchiveCopies::try_from(vec![copy(1, Backup), copy(2, Replica)])
            .unwrap()
            .fingerprint(&rewrite(1))
            .unwrap();
        let proposed = match change {
            "order" | "rewrite" => vec![copy(2, Replica), copy(1, Backup)],
            "kind" => vec![copy(1, Replica), copy(2, Replica)],
            "id" => vec![copy(3, Backup), copy(2, Replica)],
            "omitted" => vec![],
            _ => unreachable!(),
        };
        let selection = rewrite(if change == "rewrite" { 2 } else { 1 });
        assert_eq!(
            DeclaredArchiveCopies::try_from(proposed)
                .unwrap()
                .require_review(&selection, Some(&confirmed))
                .is_ok(),
            matches
        );
    }

    #[rstest]
    #[case::nil("nil")]
    #[case::duplicate("duplicate")]
    #[case::private_location("location")]
    #[case::too_many("overflow")]
    fn invalid_declared_copies_are_rejected_at_decode(#[case] invalid: &str) {
        let copy = |i| json!({"id": Uuid::from_u128(i), "kind": "backup"});
        let input = match invalid {
            "nil" => vec![copy(0)],
            "duplicate" => vec![
                copy(1),
                json!({"id": Uuid::from_u128(1), "kind": "replica"}),
            ],
            "location" => {
                vec![json!({"id": Uuid::from_u128(1), "kind": "backup", "path": "/private"})]
            }
            "overflow" => (1..=DELETION_CONTROL_MAX_COPIES + 1)
                .map(|i| copy(i as u128))
                .collect(),
            _ => unreachable!(),
        };
        assert!(serde_json::from_value::<DeclaredArchiveCopies>(json!(input)).is_err());
    }
}
