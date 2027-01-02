use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use hubuum_domain::{PrincipalId, TokenId};
use hubuum_storage_core::{LifecycleAuditMembership, StorageRecordIdentity};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::errors::ApiError;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MembershipPageQuery {
    limit: Option<u16>,
    cursor: Option<String>,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum MembershipPageKind {
    LifecycleMembership,
}
#[derive(Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum MembershipCoverage {
    Complete,
}
#[derive(Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum MembershipRetention {
    ControlLineage,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct LifecycleAuditMember {
    resource_uuid: Uuid,
    version_uuid: Uuid,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct LifecycleMembershipPage {
    kind: MembershipPageKind,
    membership_id: Uuid,
    operation_id: Uuid,
    collection_uuid: Uuid,
    coverage: MembershipCoverage,
    #[schema(required = true)]
    expires_at: Option<DateTime<Utc>>,
    retention: MembershipRetention,
    #[schema(max_items = 250)]
    members: Vec<LifecycleAuditMember>,
    #[schema(required = true)]
    next_cursor: Option<String>,
}

impl MembershipPageQuery {
    pub(crate) fn page(
        self,
        evidence: &LifecycleAuditMembership,
        event: Uuid,
        principal: PrincipalId,
        token: TokenId,
    ) -> Result<LifecycleMembershipPage, ApiError> {
        let limit = self.limit.unwrap_or(100);
        if !(1..=250).contains(&limit) {
            return Err(ApiError::BadRequest(
                "Membership page limit must be between 1 and 250".into(),
            ));
        }
        let targets = evidence.targets();
        // The digest binds a position to an actual retained member and the
        // authorized read. Every page still goes through current authorization.
        let cursor_for = |offset: u16, target: StorageRecordIdentity| {
            let bytes = offset.to_be_bytes();
            let digest = Sha256::new()
                .chain_update(b"hubuum.lifecycle.members.cursor.v1\0")
                .chain_update(event.as_bytes())
                .chain_update(evidence.membership().as_bytes())
                .chain_update(evidence.operation().as_bytes())
                .chain_update(evidence.collection().as_bytes())
                .chain_update(principal.id().to_be_bytes())
                .chain_update(token.id().to_be_bytes())
                .chain_update(bytes)
                .chain_update(target.resource().as_bytes())
                .chain_update(target.version().as_bytes())
                .finalize();
            let mut encoded = [0; 34];
            encoded[..2].copy_from_slice(&bytes);
            encoded[2..].copy_from_slice(&digest);
            URL_SAFE_NO_PAD.encode(encoded)
        };
        let mut start = 0;
        if let Some(cursor) = self.cursor {
            let invalid = || ApiError::BadRequest("Invalid membership continuation cursor".into());
            let mut decoded = [0; 34];
            if cursor.len() != 46
                || URL_SAFE_NO_PAD.decode_slice(&cursor, &mut decoded) != Ok(decoded.len())
            {
                return Err(invalid());
            }
            let offset = u16::from_be_bytes([decoded[0], decoded[1]]);
            start = usize::from(offset);
            if start == 0
                || start >= targets.len()
                || cursor_for(offset, targets[start - 1]) != cursor
            {
                return Err(invalid());
            }
        }
        let end = (start + usize::from(limit)).min(targets.len());
        let next_cursor = (end < targets.len()).then(|| {
            cursor_for(
                u16::try_from(end).expect("validated membership has at most 1000 entries"),
                targets[end - 1],
            )
        });
        Ok(LifecycleMembershipPage {
            kind: MembershipPageKind::LifecycleMembership,
            membership_id: evidence.membership(),
            operation_id: evidence.operation(),
            collection_uuid: Uuid::from_bytes(*evidence.collection().as_bytes()),
            coverage: MembershipCoverage::Complete,
            expires_at: None,
            retention: MembershipRetention::ControlLineage,
            members: targets[start..end]
                .iter()
                .map(|target| LifecycleAuditMember {
                    resource_uuid: Uuid::from_bytes(*target.resource().as_bytes()),
                    version_uuid: Uuid::from_bytes(*target.version().as_bytes()),
                })
                .collect(),
            next_cursor,
        })
    }
}
