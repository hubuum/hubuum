use super::*;
use crate::artifacts::DestinationId;

#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryAgeRule {
    age_seconds: HistoryRetentionSeconds,
    #[serde(
        default,
        deserialize_with = "super::deserialize_present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    deleted_age_seconds: Option<HistoryRetentionSeconds>,
}
impl HistoryAgeRule {
    pub const fn new(
        age_seconds: HistoryRetentionSeconds,
        deleted_age_seconds: Option<HistoryRetentionSeconds>,
    ) -> Self {
        Self {
            age_seconds,
            deleted_age_seconds,
        }
    }
    pub fn deadline(
        &self,
        anchor: HistoryRetentionAnchor,
    ) -> Result<DateTime<Utc>, StorageValidationError> {
        let age = match anchor {
            HistoryRetentionAnchor::Deleted(_) => {
                self.deleted_age_seconds.unwrap_or(self.age_seconds)
            }
            _ => self.age_seconds,
        };
        deadline(anchor.at(), age)
    }
}

#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "SizeInput")]
pub struct HistorySizeRule {
    upper_logical_bytes: HistoryLogicalBytes,
    lower_logical_bytes: HistoryLogicalBytes,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SizeInput {
    upper_logical_bytes: HistoryLogicalBytes,
    lower_logical_bytes: HistoryLogicalBytes,
}
impl HistorySizeRule {
    pub fn new(
        upper: HistoryLogicalBytes,
        lower: HistoryLogicalBytes,
    ) -> Result<Self, StorageValidationError> {
        if lower >= upper {
            return Err(invalid(
                "Logical size lower target must be strictly below its upper threshold",
            ));
        }
        Ok(Self {
            upper_logical_bytes: upper,
            lower_logical_bytes: lower,
        })
    }
    pub const fn upper(&self) -> HistoryLogicalBytes {
        self.upper_logical_bytes
    }
    pub const fn lower(&self) -> HistoryLogicalBytes {
        self.lower_logical_bytes
    }
}
impl TryFrom<SizeInput> for HistorySizeRule {
    type Error = StorageValidationError;
    fn try_from(value: SizeInput) -> Result<Self, Self::Error> {
        Self::new(value.upper_logical_bytes, value.lower_logical_bytes)
    }
}

#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum HistoryExpiryTrigger {
    Age {
        age_seconds: HistoryRetentionSeconds,
        #[serde(
            default,
            deserialize_with = "super::deserialize_present",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(feature = "openapi", schema(nullable = false))]
        deleted_age_seconds: Option<HistoryRetentionSeconds>,
    },
    LogicalSize {
        upper_logical_bytes: HistoryLogicalBytes,
        lower_logical_bytes: HistoryLogicalBytes,
    },
    AgeOrSize {
        age: HistoryAgeRule,
        size: HistorySizeRule,
    },
    AgeAndSize {
        age: HistoryAgeRule,
        size: HistorySizeRule,
    },
}
impl HistoryExpiryTrigger {
    pub fn validate(&self) -> Result<(), StorageValidationError> {
        if let Self::LogicalSize {
            upper_logical_bytes,
            lower_logical_bytes,
        } = self
        {
            HistorySizeRule::new(*upper_logical_bytes, *lower_logical_bytes)?;
        }
        Ok(())
    }
    pub fn age(&self) -> Option<HistoryAgeRule> {
        match self {
            Self::Age {
                age_seconds,
                deleted_age_seconds,
            } => Some(HistoryAgeRule::new(*age_seconds, *deleted_age_seconds)),
            Self::LogicalSize { .. } => None,
            Self::AgeOrSize { age, .. } | Self::AgeAndSize { age, .. } => Some(age.clone()),
        }
    }
    /// A complete size measurement is needed only when age alone cannot decide.
    pub(super) fn due(&self, age_due: bool, size_due: Option<bool>) -> Option<bool> {
        match self {
            Self::Age { .. } => Some(age_due),
            Self::AgeOrSize { .. } if age_due => Some(true),
            Self::AgeAndSize { .. } if !age_due => Some(false),
            _ => size_due,
        }
    }

    pub fn size(&self) -> Option<HistorySizeRule> {
        match self {
            Self::Age { .. } => None,
            Self::LogicalSize {
                upper_logical_bytes,
                lower_logical_bytes,
            } => HistorySizeRule::new(*upper_logical_bytes, *lower_logical_bytes).ok(),
            Self::AgeOrSize { size, .. } | Self::AgeAndSize { size, .. } => Some(size.clone()),
        }
    }
}

#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum HistoryPolicyBinding {
    Inherit,
    DisabledExpiry,
    Indefinite,
    Expire {
        trigger: HistoryExpiryTrigger,
        minimum_age_seconds: HistoryRetentionSeconds,
    },
}
impl HistoryPolicyBinding {
    pub fn validate(&self) -> Result<(), StorageValidationError> {
        if let Self::Expire { trigger, .. } = self {
            trigger.validate()?;
        }
        Ok(())
    }
}

/// Movement out of hot storage is configured independently from final expiry.
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum HistoryWarmArchiveBinding {
    // All fields of each tagged variant are required, including the tag.
    #[cfg_attr(feature = "openapi", schema(max_properties = 1))]
    Inherit {},
    #[cfg_attr(feature = "openapi", schema(max_properties = 1))]
    KeepHot {},
    #[cfg_attr(feature = "openapi", schema(max_properties = 3))]
    Archive {
        #[cfg_attr(feature = "openapi", schema(value_type = String, format = "uuid"))]
        destination: DestinationId,
        trigger: HistoryExpiryTrigger,
    },
}

#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum HistoryPolicyApplication {
    Prospective,
    Retrospective {
        #[serde(deserialize_with = "super::deserialize_utc")]
        #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
        closed_through: DateTime<Utc>,
    },
}

impl HistoryPolicyApplication {
    pub(super) fn governs_at(&self, applied_at: DateTime<Utc>, at: DateTime<Utc>) -> bool {
        at > applied_at
            || matches!(self, Self::Retrospective { closed_through } if at <= *closed_through)
    }
}

#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryPolicyAction {
    ReplacePolicy,
}

/// Strict wire proposal. Deserialization performs semantic validation as well as
/// rejecting unknown nested write fields. Stateful cutoffs are checked at issue/apply.
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "ChangeInput")]
pub struct HistoryPolicyChange {
    action: HistoryPolicyAction,
    family: StorageIdentityHistoryKind,
    scope: HistoryPolicyScope,
    expected_policy_revision: HistoryPolicyRevision,
    binding: HistoryPolicyBinding,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    warm_archive: Option<HistoryWarmArchiveBinding>,
    application: HistoryPolicyApplication,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChangeInput {
    action: HistoryPolicyAction,
    family: StorageIdentityHistoryKind,
    scope: HistoryPolicyScope,
    expected_policy_revision: HistoryPolicyRevision,
    binding: HistoryPolicyBinding,
    #[serde(default, deserialize_with = "super::deserialize_present")]
    warm_archive: Option<HistoryWarmArchiveBinding>,
    application: HistoryPolicyApplication,
}
impl HistoryPolicyChange {
    pub fn new(
        key: HistoryPolicyKey,
        expected: HistoryPolicyRevision,
        binding: HistoryPolicyBinding,
        application: HistoryPolicyApplication,
    ) -> Result<Self, StorageValidationError> {
        binding.validate()?;
        Ok(Self {
            action: HistoryPolicyAction::ReplacePolicy,
            family: key.family(),
            scope: key.scope(),
            expected_policy_revision: expected,
            binding,
            warm_archive: None,
            application,
        })
    }
    /// Omitted movement rules preserve the previous explicit rule at this scope.
    pub fn with_warm_archive(
        mut self,
        binding: HistoryWarmArchiveBinding,
    ) -> Result<Self, StorageValidationError> {
        if self.family != StorageIdentityHistoryKind::Collection {
            return Err(invalid(
                "Warm archival currently supports only collection history",
            ));
        }
        if let HistoryWarmArchiveBinding::Archive { trigger, .. } = &binding {
            trigger.validate()?;
        }
        self.warm_archive = Some(binding);
        Ok(self)
    }
    pub const fn warm_archive(&self) -> Option<&HistoryWarmArchiveBinding> {
        self.warm_archive.as_ref()
    }
    pub fn key(&self) -> HistoryPolicyKey {
        HistoryPolicyKey {
            family: self.family,
            scope: self.scope,
        }
    }
    pub const fn expected_policy_revision(&self) -> HistoryPolicyRevision {
        self.expected_policy_revision
    }
    pub const fn binding(&self) -> &HistoryPolicyBinding {
        &self.binding
    }
    pub const fn application(&self) -> &HistoryPolicyApplication {
        &self.application
    }
    pub(super) fn validate_review_presence(
        &self,
        review: Option<&HistoryPolicyReviewEvidence>,
    ) -> Result<(), StorageValidationError> {
        if matches!(
            self.application(),
            HistoryPolicyApplication::Retrospective { .. }
        ) && review.is_none()
        {
            return Err(invalid(
                "Retrospective application requires an issued review",
            ));
        }
        Ok(())
    }
    pub fn validate_at(&self, now: DateTime<Utc>) -> Result<(), StorageValidationError> {
        if let HistoryPolicyApplication::Retrospective { closed_through } = &self.application
            && *closed_through > now
        {
            return Err(invalid(
                "Retrospective cutoff cannot exceed authoritative review time",
            ));
        }
        Ok(())
    }
}
impl TryFrom<ChangeInput> for HistoryPolicyChange {
    type Error = StorageValidationError;
    fn try_from(value: ChangeInput) -> Result<Self, Self::Error> {
        let HistoryPolicyAction::ReplacePolicy = value.action;
        let change = Self::new(
            HistoryPolicyKey::new(value.family, value.scope)?,
            value.expected_policy_revision,
            value.binding,
            value.application,
        )?;
        match value.warm_archive {
            Some(binding) => change.with_warm_archive(binding),
            None => Ok(change),
        }
    }
}

pub(super) fn deadline(
    anchor: DateTime<Utc>,
    age: HistoryRetentionSeconds,
) -> Result<DateTime<Utc>, StorageValidationError> {
    anchor
        .checked_add_signed(chrono::Duration::seconds(age.value() as i64))
        .ok_or_else(|| invalid("Retention deadline is outside the supported timestamp range"))
}
