use chrono::{DateTime, Utc};
use hubuum_storage_core::ProtectedErasureMembership;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::errors::ApiError;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MembershipPageQuery {
    limit: Option<u16>,
    cursor: Option<String>,
}

impl MembershipPageQuery {
    pub(crate) fn validate_single_page(&self) -> Result<(), ApiError> {
        if self.limit.is_some_and(|limit| !(1..=250).contains(&limit)) {
            return Err(ApiError::BadRequest(
                "Membership page limit must be between 1 and 250".into(),
            ));
        }
        if self.cursor.is_some() {
            return Err(ApiError::BadRequest(
                "This single-member manifest has no continuation cursor".into(),
            ));
        }
        Ok(())
    }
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

impl From<ProtectedErasureMembership> for LifecycleMembershipPage {
    fn from(evidence: ProtectedErasureMembership) -> Self {
        let target = evidence.target();
        Self {
            kind: MembershipPageKind::LifecycleMembership,
            membership_id: evidence.membership(),
            operation_id: evidence.operation(),
            collection_uuid: Uuid::from_bytes(*evidence.collection().as_bytes()),
            coverage: MembershipCoverage::Complete,
            expires_at: None,
            retention: MembershipRetention::ControlLineage,
            members: vec![LifecycleAuditMember {
                resource_uuid: Uuid::from_bytes(*target.resource().as_bytes()),
                version_uuid: Uuid::from_bytes(*target.version().as_bytes()),
            }],
            next_cursor: None,
        }
    }
}
