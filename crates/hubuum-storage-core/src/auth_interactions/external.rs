use super::*;
use crate::{StorageExternalGroup, StorageExternalUserSync, StorageSyncedHuman};
use hubuum_domain::{
    ExternalIdentity, FreshExternalAuthentication, OidcProfile, PrincipalKind,
    VerifiedExternalAuthentication,
};

/// Browser evidence remains a proof until the locked interaction and stable
/// identity have been checked. This value cannot be deserialized from a client.
#[derive(Clone, Debug)]
pub enum StorageExternalInteractionAuthentication {
    Login(VerifiedExternalAuthentication),
    LoginWithCredential {
        authentication: VerifiedExternalAuthentication,
        credential: crate::StorageEncryptedUpstreamCredential,
    },
    Approval(FreshExternalAuthentication),
    ApprovalWithCredential {
        approval: Box<crate::StorageUpstreamApproval>,
        credential: crate::StorageEncryptedUpstreamCredential,
    },
}

impl StorageExternalInteractionAuthentication {
    pub fn authentication(&self) -> &VerifiedExternalAuthentication {
        match self {
            Self::Login(proof)
            | Self::LoginWithCredential {
                authentication: proof,
                ..
            } => proof,
            Self::Approval(proof) => proof.authentication(),
            Self::ApprovalWithCredential { approval, .. } => approval.proof().authentication(),
        }
    }

    /// Use the server observation as the upper bound when a validated signed
    /// authentication time is slightly ahead within the permitted clock skew.
    /// This never extends an approval's lifetime using a future timestamp.
    pub fn authenticated_at(&self) -> DateTime<Utc> {
        match self {
            Self::Login(proof)
            | Self::LoginWithCredential {
                authentication: proof,
                ..
            } => proof.verified_at(),
            Self::Approval(proof) => proof
                .authenticated_at()
                .min(proof.authentication().verified_at()),
            Self::ApprovalWithCredential { approval, .. } => approval
                .proof()
                .authenticated_at()
                .min(approval.proof().authentication().verified_at()),
        }
    }

    /// Preflight before any writes, under the interaction lock. The adapter must
    /// also hold the current authentication revision and actor credential fences.
    pub fn prepare(
        &self,
        record: &StorageInteractionRecord,
        claim: &InteractionAuthenticationClaim,
        approval: Option<InteractionBrowserBinding>,
        now: DateTime<Utc>,
    ) -> Result<VerifiedInteractionSubject, StorageValidationError> {
        let authentication = self.authentication();
        let identity = authentication.identity();
        let provider = record.provider().ok_or_else(invalid)?;
        let binding = record.lifecycle().binding();
        if authentication.binding() != binding
            || identity.provider().external_id() != Some(provider.id())
            || identity.scope().as_str() != provider.name()
            || identity.provider_kind() != provider.kind().as_str()
            || identity.namespace() != provider.namespace()
            || authentication.verified_at() < record.lifecycle().created_at()
            || authentication.verified_at() > now
            || self.authenticated_at() > now
            || match self {
                Self::Login(_) | Self::LoginWithCredential { .. } => {
                    binding.authority().purpose() != InteractionPurpose::Login
                }
                Self::Approval(fresh) => {
                    fresh.started_at() != record.lifecycle().created_at()
                        || binding.authority().purpose() != InteractionPurpose::CredentialApproval
                        || now - self.authenticated_at()
                            > Duration::seconds(crate::CREDENTIAL_APPROVAL_LIFETIME_SECONDS)
                }
                Self::ApprovalWithCredential { approval, .. } => {
                    let fresh = approval.proof();
                    fresh.started_at() != record.lifecycle().created_at()
                        || binding.authority().purpose() != InteractionPurpose::CredentialApproval
                        || now - self.authenticated_at()
                            > Duration::seconds(crate::CREDENTIAL_APPROVAL_LIFETIME_SECONDS)
                }
            }
        {
            return Err(invalid());
        }
        let proof = VerifiedInteractionSubject::new(binding.clone(), identity.subject().as_str())
            .map_err(|_| invalid())?;
        record
            .lifecycle()
            .clone()
            .finish_authentication(claim, proof.clone(), approval, now)
            .map_err(|_| invalid())?;
        Ok(proof)
    }

    /// The adapter supplies only a stable scope/subject lookup under its identity
    /// lock. An existing username or email must never be supplied as this fact.
    pub fn admit(
        &self,
        existing: Option<PrincipalId>,
    ) -> Result<StorageAdmittedExternalIdentity, StorageValidationError> {
        match self {
            Self::Login(authentication) | Self::LoginWithCredential { authentication, .. } => {
                authentication
                    .clone()
                    .admit(existing.map(|_| authentication.identity()))
                    .map_err(|_| invalid())?;
            }
            Self::Approval(proof) => {
                if existing
                    != proof
                        .authentication()
                        .binding()
                        .authority()
                        .actor()
                        .map(|actor| actor.principal_id())
                    || existing.is_none()
                {
                    return Err(invalid());
                }
            }
            Self::ApprovalWithCredential { approval, .. } => {
                if existing
                    != approval
                        .proof()
                        .authentication()
                        .binding()
                        .authority()
                        .actor()
                        .map(|actor| actor.principal_id())
                    || existing.is_none()
                {
                    return Err(invalid());
                }
            }
        }
        Ok(StorageAdmittedExternalIdentity {
            proof: self.clone(),
            existing,
        })
    }
}

/// Admission and the resolved principal remain attached to the verified facts
/// while an adapter reconciles the user and only this provider's memberships.
pub struct StorageAdmittedExternalIdentity {
    proof: StorageExternalInteractionAuthentication,
    existing: Option<PrincipalId>,
}
impl StorageAdmittedExternalIdentity {
    pub fn authentication(&self) -> &VerifiedExternalAuthentication {
        self.proof.authentication()
    }
    pub fn identity(&self) -> &ExternalIdentity {
        self.authentication().identity()
    }
    pub fn synchronization(&self) -> StorageExternalUserSync {
        self.synchronization_with_previous_profile(None, None)
    }

    /// Only an already admitted Apple subject has a first-authorization profile.
    /// Read it under the same identity lock as the synchronization.
    pub fn previous_apple_principal(&self) -> Option<PrincipalId> {
        self.existing.filter(|_| {
            self.identity().provider_kind() == "oidc"
                && self.identity().namespace() == OidcProfile::APPLE_ISSUER
        })
    }

    pub fn synchronization_with_previous_profile(
        &self,
        previous_name: Option<String>,
        previous_email: Option<String>,
    ) -> StorageExternalUserSync {
        let profile = self.authentication().profile();
        let (name, email) = if self.previous_apple_principal().is_some() {
            (
                previous_name.or_else(|| profile.name().map(ToOwned::to_owned)),
                profile.email().map(ToOwned::to_owned).or(previous_email),
            )
        } else {
            (
                profile.name().map(ToOwned::to_owned),
                profile.email().map(ToOwned::to_owned),
            )
        };
        StorageExternalUserSync::builder(
            self.identity().scope().as_str(),
            self.identity().provider_kind(),
            self.identity().subject().as_str(),
            self.name(),
        )
        .proper_name(name)
        .email(email)
        .groups(
            self.authentication()
                .memberships()
                .provider_groups()
                .unwrap_or_default()
                .iter()
                .map(|group| StorageExternalGroup::new(group.key(), group.key(), None))
                .collect(),
        )
        .build()
    }
    fn name(&self) -> &str {
        // Display names need not be unique, and Apple only supplies them once.
        if self.identity().provider_kind() == "oidc"
            && OidcProfile::for_issuer(self.identity().namespace()) != OidcProfile::Standard
        {
            return self.identity().subject().as_str();
        }
        self.authentication()
            .profile()
            .name()
            .unwrap_or(self.identity().subject().as_str())
    }
    pub fn interaction_authentication(
        &self,
        proof: VerifiedInteractionSubject,
        user: StorageSyncedHuman,
    ) -> Result<StorageInteractionAuthentication, StorageValidationError> {
        proof
            .require_binding(self.authentication().binding())
            .map_err(|_| invalid())?;
        if proof.subject() != self.identity().subject().as_str() {
            return Err(invalid());
        }
        let principal = PrincipalId::new(user.id().id()).map_err(|_| invalid())?;
        if self.existing.is_some_and(|existing| existing != principal) {
            return Err(invalid());
        }
        let subject = EventSubject::try_new(
            principal,
            self.name().to_owned(),
            PrincipalKind::Human,
            self.identity().scope().as_str().to_owned(),
            self.identity().provider_kind().to_owned(),
            false,
        )
        .map_err(|_| invalid())?;
        let user = StorageUser::try_new(
            user.id(),
            None,
            user.proper_name().map(ToOwned::to_owned),
            user.email().map(ToOwned::to_owned),
            user.created_at(),
            user.updated_at(),
            user.anonymized_at(),
        )?;
        let login =
            StorageLogin::external(subject, user, self.authentication().binding().revision())?;
        StorageInteractionAuthentication::from_login(proof, &login, self.proof.authenticated_at())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hubuum_domain::{
        ExternalAuthenticationContext, ExternalIdentityProfile, ExternalSubject, IdentityScopeName,
        InteractionAuthority, InteractionProviderId, MembershipClaimSource, MembershipClaims,
    };
    use rstest::rstest;

    #[rstest]
    #[case(None, None, "A. Person", "first@privaterelay.appleid.com")]
    #[case(Some("Other"), Some("new@example.org"), "A. Person", "new@example.org")]
    fn repeat_apple_login_preserves_first_name_and_uses_signed_email(
        #[case] name: Option<&str>,
        #[case] email: Option<&str>,
        #[case] expected_name: &str,
        #[case] expected_email: &str,
    ) {
        let binding = InteractionBinding::try_new(
            InteractionId::new(Uuid::new_v4()).unwrap(),
            InteractionProviderId::external(Uuid::new_v4()).unwrap(),
            InteractionClientId::new("cli").unwrap(),
            ResourceRevision::new(1).unwrap(),
            InteractionAuthority::login(),
        )
        .unwrap();
        let definition=serde_json::from_value(json!({
            "issuer":OidcProfile::APPLE_ISSUER,"client_id":"app","client_authentication":"client_secret_post",
            "scopes":["openid","email","name"],"signing_algorithms":["RS256"],
            "membership":{"mode":"local_only","refresh_interval_seconds":300,"max_stale_seconds":900},
            "admission":{"mode":"existing_only"}
        })).unwrap();
        let context = ExternalAuthenticationContext::oidc(
            binding,
            IdentityScopeName::new("apple").unwrap(),
            &definition,
        )
        .unwrap();
        let proof = context
            .verified_oidc(
                OidcProfile::APPLE_ISSUER,
                ExternalIdentityProfile::new(
                    ExternalSubject::new("stable").unwrap(),
                    name.map(str::to_owned),
                    email.map(str::to_owned),
                )
                .unwrap(),
                MembershipClaims::Complete {
                    source: MembershipClaimSource::IdToken,
                    document: &json!({}),
                },
                Utc::now(),
            )
            .unwrap();
        let admitted = StorageExternalInteractionAuthentication::Login(proof)
            .admit(Some(PrincipalId::new(3).unwrap()))
            .unwrap();
        let sync = admitted.synchronization_with_previous_profile(
            Some("A. Person".into()),
            Some("first@privaterelay.appleid.com".into()),
        );
        assert_eq!(
            (sync.name(), sync.proper_name(), sync.email()),
            ("stable", Some(expected_name), Some(expected_email))
        );
    }
}
