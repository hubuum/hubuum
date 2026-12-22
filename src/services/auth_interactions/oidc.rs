//! Shared server-owned OIDC/OAuth redirects and single-use, cookie-bound callbacks.
use chrono::{DateTime, Utc};
use hubuum_auth_core::ExternalAuthenticationContext;
use hubuum_auth_oidc::{OidcAdapter, OidcError};

mod adapters;
mod revocation;
use adapters::{BrowserAdapter, PendingLogin, RetainedCredentials};
use hubuum_domain::{
    IdentityScopeName, InteractionBinding, InteractionDigest, InteractionId, InteractionPurpose,
};
use hubuum_domain::{OidcProfile, PrincipalId, ResourceRevision};
use hubuum_secrets::SecretValue;
use hubuum_storage_core::ExternalIdentityStorage;
use hubuum_storage_core::StorageEncryptedUpstreamCredential;
use hubuum_storage_core::StorageRuntimeSettingsValue;
use hubuum_storage_core::{
    StorageAuthenticationProvider, StorageBrowserProviderDefinition,
    StorageExternalInteractionAuthentication, StorageInteractionAction,
    StorageInteractionAuthorization, StorageInteractionOutcome,
    StorageProtectedAuthenticationState,
};
use hubuum_storage_core::{StorageExecutionScope, StorageQueryBudget, StorageUpstreamFailure};
use hubuum_task_core::TaskExecutionContext;
pub(crate) use revocation::{revoke_best_effort, revoke_provider_best_effort};
use sha2::{Digest, Sha256};
use std::{
    future::Future,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use crate::{
    errors::{ApiError, InteractionError},
    models::auth_interaction::browser::BrowserSession,
    permissions::AppContext,
    restores::MaintenanceActivityGuard,
    storage::{storage_handle, with_storage_execution_scope_send},
    tasks::control,
};

pub(crate) fn error(error: OidcError) -> ApiError {
    match error {
        OidcError::Unavailable => InteractionError::ProviderUnavailable.into(),
        OidcError::Configuration => InteractionError::Unsupported.into(),
        _ => InteractionError::Invalid.into(),
    }
}

pub(crate) async fn adapter(
    context: &AppContext,
    provider: &StorageAuthenticationProvider,
) -> Result<BrowserAdapter, ApiError> {
    super::browser::settings(context)?;
    configured_adapter(provider).await
}

async fn configured_adapter(
    provider: &StorageAuthenticationProvider,
) -> Result<BrowserAdapter, ApiError> {
    let secret = crate::services::security_candidates::providers::browser_secret(provider)
        .await?
        .ok_or(InteractionError::ProviderUnavailable)?;
    let config = crate::config::get_config()?;
    let callback = config
        .auth_browser
        .callback(provider.id().ok_or(InteractionError::Invalid)?)?;
    let private = config.auth_runtime_allow_private_targets;
    match provider.browser_definition() {
        Some(StorageBrowserProviderDefinition::Oidc(definition)) => {
            OidcAdapter::new(definition.clone(), secret, &callback, private)
                .map(BrowserAdapter::Oidc)
        }
        Some(StorageBrowserProviderDefinition::Oauth(definition)) => {
            hubuum_auth_oauth::OAuthAdapter::new(definition.clone(), secret, &callback, private)
                .map(BrowserAdapter::OAuth)
        }
        None => return Err(InteractionError::Unsupported.into()),
    }
    .map_err(error)
}

async fn provider(
    context: &AppContext,
    binding: &InteractionBinding,
) -> Result<StorageAuthenticationProvider, ApiError> {
    if binding.authority().purpose() == InteractionPurpose::ProviderVerification {
        let actor = crate::services::credential_approvals::CredentialActor::from_interaction(
            context,
            binding
                .authority()
                .actor()
                .ok_or(InteractionError::Invalid)?,
        )
        .await?;
        let (candidate, _) = crate::services::security_candidates::interaction_candidate(
            context,
            &actor,
            binding
                .authority()
                .candidate_id()
                .ok_or(InteractionError::Invalid)?,
            binding
                .provider()
                .external_id()
                .ok_or(InteractionError::Invalid)?,
        )
        .await?;
        if StorageInteractionAuthentication::candidate_digest(&candidate)
            != *binding
                .authority()
                .candidate_digest()
                .ok_or(InteractionError::Invalid)?
        {
            return Err(InteractionError::ConfigurationChanged.into());
        }
        let Some(StorageRuntimeSettingsValue::Authentication(providers)) =
            candidate.verification_assignment().value()
        else {
            return Err(InteractionError::Invalid.into());
        };
        return providers
            .providers()
            .iter()
            .find(|provider| {
                provider.id() == binding.provider().external_id() && provider.enabled()
            })
            .cloned()
            .ok_or_else(|| InteractionError::ConfigurationChanged.into());
    }
    super::external::provider_configuration(context, binding).await
}

fn state_digest(state: &str) -> InteractionDigest {
    let mut hash = Sha256::new();
    hash.update(b"hubuum:interaction:oidc-state:v1:");
    hash.update(state.as_bytes());
    InteractionDigest::new(crate::models::security_candidate::hex(&hash.finalize()))
        .expect("SHA-256")
}

fn associated_data(binding: &InteractionBinding) -> String {
    format!(
        "oidc:{}:{}:{}",
        binding.provider().external_id().unwrap_or_default(),
        binding.id().value(),
        binding.revision().get()
    )
}

async fn protect(
    binding: &InteractionBinding,
    purpose: &str,
    secret: SecretValue,
) -> Result<String, ApiError> {
    let reference = crate::config::get_config()?
        .runtime_settings_encryption_key_ref
        .clone()
        .ok_or(InteractionError::ProviderUnavailable)?;
    let key = crate::secrets::resolve_runtime_settings_key(&reference, None)
        .await
        .map_err(|_| InteractionError::ProviderUnavailable)?;
    let encrypted = crate::runtime_settings_secrets::encrypt(
        reference,
        crate::runtime_settings_secrets::ALIAS_KEY_VERSION.into(),
        &key,
        &format!("{}:{purpose}", associated_data(binding)),
        &secret,
    )
    .map_err(|_| InteractionError::ProviderUnavailable)?;
    serde_json::to_string(&encrypted).map_err(Into::into)
}

async fn unprotect(
    binding: &InteractionBinding,
    purpose: &str,
    ciphertext: &str,
) -> Result<SecretValue, ApiError> {
    let envelope: crate::runtime_settings_secrets::EncryptedSecret =
        serde_json::from_str(ciphertext).map_err(|_| InteractionError::Invalid)?;
    let key = crate::secrets::resolve_runtime_settings_key(envelope.key_ref(), None)
        .await
        .map_err(|_| InteractionError::ProviderUnavailable)?;
    crate::runtime_settings_secrets::decrypt(
        &envelope,
        &key,
        &format!("{}:{purpose}", associated_data(binding)),
    )
    .map_err(|_| InteractionError::Invalid.into())
}

pub async fn available(
    context: &AppContext,
    binding: &InteractionBinding,
) -> Result<bool, ApiError> {
    if binding.provider().external_id().is_none() {
        return Ok(false);
    }
    let provider = provider(context, binding).await?;
    Ok(matches!(
        provider.browser_definition(),
        Some(
            StorageBrowserProviderDefinition::Oidc(_) | StorageBrowserProviderDefinition::Oauth(_)
        )
    ))
}

pub enum ProviderRedirect {
    Query(String),
    AppleForm(String),
}

fn uses_apple_form(provider: &StorageAuthenticationProvider) -> bool {
    matches!(provider.browser_definition(), Some(StorageBrowserProviderDefinition::Oidc(definition))
        if definition.profile() == OidcProfile::Apple)
}

pub async fn start(
    context: &AppContext,
    id: InteractionId,
    session: &BrowserSession,
) -> Result<ProviderRedirect, ApiError> {
    let view = super::browser::inspect(context, id, session).await?;
    let provider = provider(context, view.binding()).await?;
    let redirect = if uses_apple_form(&provider) {
        ProviderRedirect::AppleForm
    } else {
        ProviderRedirect::Query
    };
    if let Some(saved) = view.encrypted_redirect() {
        return recover_redirect(view.binding(), saved).await.map(redirect);
    }
    let (url, pending) = adapter(context, &provider)
        .await?
        .begin(
            id,
            view.binding().authority().purpose() == InteractionPurpose::CredentialApproval,
        )
        .await
        .map_err(error)?;
    let encrypted_redirect = protect(
        view.binding(),
        "redirect",
        SecretValue::new(url.into_bytes()).map_err(|_| InteractionError::Invalid)?,
    )
    .await?;
    let protocol = StorageProtectedAuthenticationState::new(
        state_digest(pending.state()),
        protect(
            view.binding(),
            "callback",
            pending.protectable().map_err(error)?,
        )
        .await?,
    )
    .and_then(|state| state.with_encrypted_redirect(encrypted_redirect))
    .map_err(|_| InteractionError::Invalid)?;
    let prepared = super::view(
        super::advance(
            context,
            StorageInteractionAuthorization::Browser {
                id,
                binding: session.binding(),
            },
            StorageInteractionAction::PrepareProtocol(protocol),
        )
        .await?,
    )?;
    recover_redirect(
        prepared.binding(),
        prepared
            .encrypted_redirect()
            .ok_or(InteractionError::Invalid)?,
    )
    .await
    .map(redirect)
}

async fn recover_redirect(
    binding: &InteractionBinding,
    ciphertext: &str,
) -> Result<String, ApiError> {
    unprotect(binding, "redirect", ciphertext)
        .await?
        .expose_utf8()
        .map(str::to_owned)
        .map_err(|_| InteractionError::Invalid.into())
}

pub fn callback_id(state: &str) -> Result<InteractionId, ApiError> {
    if state.len() > 256 {
        return Err(InteractionError::Invalid.into());
    }
    let (id, _) = state.split_once('.').ok_or(InteractionError::Invalid)?;
    InteractionId::new(Uuid::parse_str(id).map_err(|_| InteractionError::Invalid)?)
        .map_err(|_| InteractionError::Invalid.into())
}

pub enum CallbackMode<'a> {
    Query,
    AppleForm { user: Option<&'a str> },
}

pub struct Callback<'a> {
    pub mode: CallbackMode<'a>,
    pub provider: Uuid,
    pub state: &'a str,
    pub issuer: Option<&'a str>,
    pub code: Option<&'a str>,
    pub error: Option<&'a str>,
}

pub async fn callback(
    context: &AppContext,
    input: Callback<'_>,
    session: &BrowserSession,
) -> Result<(InteractionId, BrowserSession), ApiError> {
    let id = callback_id(input.state)?;
    let view = super::browser::inspect(context, id, session).await?;
    if view.binding().provider().external_id() != Some(input.provider) {
        return Err(InteractionError::Invalid.into());
    }
    let selected = provider(context, view.binding()).await?;
    if uses_apple_form(&selected) != matches!(input.mode, CallbackMode::AppleForm { .. }) {
        return Err(InteractionError::Invalid.into());
    }
    let outcome = super::advance(
        context,
        StorageInteractionAuthorization::Browser {
            id,
            binding: session.binding(),
        },
        StorageInteractionAction::ClaimProtocol {
            attempt: Uuid::new_v4(),
            state: state_digest(input.state),
        },
    )
    .await?;
    let StorageInteractionOutcome::ProtocolClaim(claim) = outcome else {
        return Err(InteractionError::Invalid.into());
    };
    let rotated = session.rotate();
    let mut failure_action = StorageInteractionAction::Fail;
    let result = async {
        let pending = PendingLogin::restore(
            &unprotect(
                claim.claim().binding(),
                "callback",
                claim.protocol().ciphertext(),
            )
            .await?,
        )
        .map_err(error)?;
        let adapter = adapter(context, &selected).await?;
        let accepted = adapter.accept(pending, &input).map_err(error)?;
        let scope =
            IdentityScopeName::new(selected.name()).map_err(|_| InteractionError::Invalid)?;
        let provider_context = match selected.browser_definition() {
            Some(StorageBrowserProviderDefinition::Oidc(definition)) => {
                ExternalAuthenticationContext::oidc(
                    claim.claim().binding().clone(),
                    scope,
                    definition,
                )
            }
            Some(StorageBrowserProviderDefinition::Oauth(definition)) => {
                ExternalAuthenticationContext::oauth(
                    claim.claim().binding().clone(),
                    scope,
                    definition,
                )
            }
            None => return Err(InteractionError::Unsupported.into()),
        }
        .map_err(|_| InteractionError::Invalid)?;
        let authentication = match adapter.exchange(accepted, &provider_context).await {
            Err(OidcError::MembershipRejected(rejection))
                if view.binding().authority().purpose()
                    != InteractionPurpose::ProviderVerification =>
            {
                failure_action = StorageInteractionAction::RejectMembership(rejection);
                return Err(InteractionError::Invalid.into());
            }
            outcome => outcome.map_err(error)?,
        };
        if view.binding().authority().purpose() == InteractionPurpose::ProviderVerification {
            let (proof, credentials) = authentication.into_parts();
            if retain_credentials(&selected) && credentials.is_none() {
                return Err(InteractionError::Unsupported.into());
            }
            let verified =
                crate::services::security_candidates::verify_browser_interaction(context, &proof)
                    .await?;
            super::advance(
                context,
                StorageInteractionAuthorization::Claim(claim.claim().clone()),
                StorageInteractionAction::Authenticate {
                    authentication: Box::new(verified),
                    approval: Some(rotated.binding()),
                },
            )
            .await?;
        } else {
            let authentication = if view.binding().authority().purpose()
                == InteractionPurpose::CredentialApproval
            {
                let fresh =
                    super::external::fresh_approval_request(context, claim.lifecycle(), 1).await?;
                let (proof, credentials) = authentication.fresh(fresh).map_err(error)?;
                if retain_credentials(&selected) {
                    let credentials = credentials.ok_or(InteractionError::Unsupported)?;
                    if let Some(approval) = storage_handle(context)
                        .upstream_approval_session(proof.clone())
                        .await?
                    {
                        let ciphertext = protect(
                            approval.binding(),
                            &format!(
                                "upstream:{}",
                                proof.authentication().identity().subject().as_str()
                            ),
                            credentials.protectable().map_err(error)?,
                        )
                        .await?;
                        StorageExternalInteractionAuthentication::ApprovalWithCredential {
                            approval: Box::new(approval),
                            credential: StorageEncryptedUpstreamCredential::new(ciphertext)
                                .map_err(|_| InteractionError::Invalid)?,
                        }
                    } else {
                        StorageExternalInteractionAuthentication::Approval(proof)
                    }
                } else {
                    StorageExternalInteractionAuthentication::Approval(proof)
                }
            } else {
                let (proof, credentials) = authentication.into_parts();
                if retain_credentials(&selected) {
                    let credentials = credentials.ok_or(InteractionError::Unsupported)?;
                    let ciphertext = protect(
                        proof.binding(),
                        &format!("upstream:{}", proof.identity().subject().as_str()),
                        credentials.protectable().map_err(error)?,
                    )
                    .await?;
                    StorageExternalInteractionAuthentication::LoginWithCredential {
                        authentication: proof,
                        credential: StorageEncryptedUpstreamCredential::new(ciphertext)
                            .map_err(|_| InteractionError::Invalid)?,
                    }
                } else {
                    StorageExternalInteractionAuthentication::Login(proof)
                }
            };
            super::external::authenticate(
                context,
                claim.claim().clone(),
                authentication,
                Some(rotated.binding()),
            )
            .await?;
        }
        Ok::<_, ApiError>(())
    }
    .await;
    if let Err(error) = result {
        super::advance(
            context,
            StorageInteractionAuthorization::Claim(claim.claim().clone()),
            failure_action,
        )
        .await?;
        return Err(error);
    }
    Ok((id, rotated))
}

use hubuum_storage_core::StorageInteractionAuthentication;

pub(crate) async fn renew(
    storage: &crate::storage::StorageHandle,
    principal: PrincipalId,
    revision: ResourceRevision,
    observed_verification: Option<DateTime<Utc>>,
    provider: &StorageAuthenticationProvider,
) -> Result<bool, ApiError> {
    if !retain_credentials(provider) {
        return Ok(false);
    }
    // Keep the claim transaction and its cleanup alive if the HTTP client
    // disconnects, including while storage is acknowledging the claim.
    let storage = storage.clone();
    let provider = provider.clone();
    let oauth_deadline = matches!(
        provider.browser_definition(),
        Some(StorageBrowserProviderDefinition::Oauth(_))
    )
    .then(|| Instant::now() + RENEWAL_TIMEOUT);
    let limits = RenewalLimits {
        oauth_deadline,
        task: control::execution_context(),
    };
    let worker = MaintenanceActivityGuard::begin().spawn(storage.clone(), async move {
        let attempt = || {
            claim_and_renew(
                &storage,
                principal,
                revision,
                observed_verification,
                &provider,
                &limits,
            )
        };
        if let Some(deadline) = oauth_deadline {
            return renew_oauth_grants(deadline, attempt).await;
        }
        Ok(matches!(attempt().await?, RenewalAttempt::Refreshed))
    });
    // The caller can time out while the worker is acknowledging a known
    // rejection. The worker keeps its drain guard through that final write.
    let joined = match oauth_deadline {
        Some(deadline) => timeout_at(deadline, worker)
            .await
            .map_err(|_| oauth_budget_exhausted())?,
        None => worker.await,
    };
    joined.map_err(|_| {
        ApiError::ServiceUnavailable("External identity refresh was interrupted".into())
    })?
}

const RENEWAL_TIMEOUT: Duration = Duration::from_secs(25);
const MAX_OAUTH_GRANTS_PER_REQUEST: usize = 8;

async fn renew_oauth_grants<F>(
    deadline: Instant,
    mut attempt: impl FnMut() -> F,
) -> Result<bool, ApiError>
where
    F: Future<Output = Result<RenewalAttempt, ApiError>>,
{
    for _ in 0..MAX_OAUTH_GRANTS_PER_REQUEST {
        if Instant::now() >= deadline {
            break;
        }
        match attempt().await? {
            RenewalAttempt::Refreshed => return Ok(true),
            RenewalAttempt::Unavailable => return Ok(false),
            RenewalAttempt::ExpiredCredential => continue,
        }
    }
    Err(oauth_budget_exhausted())
}

fn oauth_budget_exhausted() -> ApiError {
    ApiError::ServiceUnavailable(
        "OAuth credential checks exceeded the request budget; retry".into(),
    )
}

#[derive(Clone)]
struct RenewalLimits {
    oauth_deadline: Option<Instant>,
    task: Option<TaskExecutionContext>,
}

impl RenewalLimits {
    fn check(&self) -> Result<(), ApiError> {
        if let Some(task) = &self.task {
            task.check()?;
        }
        if self.oauth_deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(oauth_budget_exhausted());
        }
        Ok(())
    }

    fn claim_scope(&self) -> StorageExecutionScope {
        let scope = StorageExecutionScope::default().with_task_execution(self.task.clone());
        match self.oauth_deadline {
            Some(end) => {
                // Round up so the database gets the remaining request budget.
                let millis = end
                    .saturating_duration_since(Instant::now())
                    .as_nanos()
                    .div_ceil(1_000_000)
                    .max(1);
                scope.with_query_budget(StorageQueryBudget::from_millis(millis as u64))
            }
            None => scope,
        }
    }

    fn for_claim(&self, started_at: chrono::DateTime<chrono::Utc>) -> RenewalDispatch {
        // The lease is already running while the database acknowledges the claim.
        let age = (chrono::Utc::now() - started_at)
            .to_std()
            .unwrap_or_default();
        let end = Instant::now() + RENEWAL_TIMEOUT.saturating_sub(age);
        RenewalDispatch {
            limits: self.clone(),
            deadline: self.oauth_deadline.map_or(end, |budget| budget.min(end)),
            decision: OnceLock::new(),
        }
    }
}

struct RenewalDispatch {
    limits: RenewalLimits,
    deadline: Instant,
    decision: OnceLock<Result<(), ApiError>>,
}

impl RenewalDispatch {
    fn deadline_error(&self) -> ApiError {
        if self
            .limits
            .oauth_deadline
            .is_some_and(|end| end <= self.deadline)
        {
            oauth_budget_exhausted()
        } else {
            ApiError::ServiceUnavailable("External identity refresh claim timed out; retry".into())
        }
    }

    fn check(&self) -> Result<(), ApiError> {
        self.limits.check()?;
        if Instant::now() >= self.deadline {
            return Err(self.deadline_error());
        }
        Ok(())
    }

    fn admit(&self) -> bool {
        self.decision.get_or_init(|| self.check()).is_ok()
    }

    fn submitted(&self) -> bool {
        matches!(self.decision.get(), Some(Ok(())))
    }

    async fn run_claimed<T>(
        &self,
        work: impl Future<Output = Result<T, RenewalFailure>>,
    ) -> Result<T, RenewalFailure> {
        self.check().map_err(RenewalFailure::Interrupted)?;
        let attempt = timeout_at(self.deadline, work);
        tokio::pin!(attempt);
        let result = if let Some(task) = &self.limits.task {
            tokio::select! {
                biased;
                result = &mut attempt => result,
                reason = control::wait_for_stop(task) => {
                    if !self.submitted() {
                        return Err(RenewalFailure::Interrupted(reason.into()));
                    }
                    // A submitted grant can rotate or yield a definitive rejection.
                    attempt.await
                }
            }
        } else {
            attempt.await
        };
        if let Some(Err(reason)) = self.decision.get() {
            return Err(RenewalFailure::Interrupted(reason.clone()));
        }
        result.unwrap_or_else(|_| {
            Err(
                if self.limits.oauth_deadline.is_some() || !self.submitted() {
                    RenewalFailure::Interrupted(self.deadline_error())
                } else {
                    InteractionError::ProviderUnavailable.into()
                },
            )
        })
    }
}

async fn claim_and_renew(
    storage: &crate::storage::StorageHandle,
    principal: PrincipalId,
    revision: ResourceRevision,
    observed_verification: Option<DateTime<Utc>>,
    provider: &StorageAuthenticationProvider,
    limits: &RenewalLimits,
) -> Result<RenewalAttempt, ApiError> {
    use hubuum_storage_core::StorageUpstreamClaimOutcome;
    limits.check()?;
    // Await ownership even if the caller leaves while the commit is being acknowledged.
    // Only acquisition inherits task cancellation. An owned claim must be finalized.
    let outcome = with_storage_execution_scope_send(
        storage,
        limits.claim_scope(),
        storage.claim_upstream_credential(revision, principal, observed_verification),
    )
    .await?;
    let claim = match outcome {
        StorageUpstreamClaimOutcome::Unavailable
            if matches!(
                provider.browser_definition(),
                Some(StorageBrowserProviderDefinition::Oauth(_))
            ) =>
        {
            return Err(ApiError::Unauthorized(
                "External identity requires a new upstream sign-in".into(),
            ));
        }
        StorageUpstreamClaimOutcome::VerificationChanged
        | StorageUpstreamClaimOutcome::Unavailable
        | StorageUpstreamClaimOutcome::RetryLater => {
            return Ok(RenewalAttempt::Unavailable);
        }
        StorageUpstreamClaimOutcome::Busy => {
            return Err(ApiError::ServiceUnavailable(
                "External identity refresh is in progress".into(),
            ));
        }
        StorageUpstreamClaimOutcome::Claim(claim) => *claim,
    };
    attempt_renewal(storage, claim, provider, limits).await
}

enum RenewalAttempt {
    Refreshed,
    Unavailable,
    ExpiredCredential,
}

// Only a validation failure from the dispatched provider operation can invalidate
// the principal. Local envelope, configuration and persistence errors cannot.
enum RenewalFailure {
    Interrupted(ApiError),
    Local(ApiError),
    Provider(OidcError),
}
impl From<ApiError> for RenewalFailure {
    fn from(error: ApiError) -> Self {
        Self::Local(error)
    }
}
impl From<InteractionError> for RenewalFailure {
    fn from(error: InteractionError) -> Self {
        Self::Local(error.into())
    }
}
impl RenewalFailure {
    fn disposition(
        self,
        submitted: bool,
    ) -> (StorageUpstreamFailure, Result<RenewalAttempt, ApiError>) {
        let rejected = matches!(
            &self,
            Self::Provider(
                OidcError::Denied | OidcError::MembershipRejected(_) | OidcError::InvalidResponse
            )
        );
        let failure = match self {
            Self::Interrupted(reason) => return (StorageUpstreamFailure::Interrupted, Err(reason)),
            Self::Local(failure) => failure,
            Self::Provider(failure) => error(failure),
        };
        let storage = if !submitted {
            StorageUpstreamFailure::UnavailableBeforeSubmission
        } else if rejected {
            StorageUpstreamFailure::Rejected
        } else {
            StorageUpstreamFailure::Unavailable
        };
        let result = if storage == StorageUpstreamFailure::Rejected {
            Err(ApiError::Unauthorized(
                "External identity is no longer valid; sign in again".into(),
            ))
        } else if matches!(
            failure,
            ApiError::AuthenticationInteraction(
                InteractionError::ProviderUnavailable | InteractionError::Unsupported
            ) | ApiError::ServiceUnavailable(_)
        ) {
            Ok(RenewalAttempt::Unavailable)
        } else {
            Err(ApiError::ServiceUnavailable(
                "Retained authentication could not be used".into(),
            ))
        };
        (storage, result)
    }
}

async fn attempt_renewal(
    storage: &crate::storage::StorageHandle,
    claim: hubuum_storage_core::StorageUpstreamClaim,
    provider: &StorageAuthenticationProvider,
    limits: &RenewalLimits,
) -> Result<RenewalAttempt, ApiError> {
    use hubuum_storage_core::StorageUpstreamRenewal;
    let dispatch = Arc::new(limits.for_claim(claim.started_at()));
    let admission = dispatch.clone();
    let work = async {
        let original = claim.session();
        let purpose = format!("upstream:{}", original.subject());
        let scope =
            IdentityScopeName::new(original.scope()).map_err(|_| InteractionError::Invalid)?;
        let provider_context = match provider.browser_definition() {
            Some(StorageBrowserProviderDefinition::Oidc(definition)) => {
                ExternalAuthenticationContext::oidc(original.binding().clone(), scope, definition)
            }
            Some(StorageBrowserProviderDefinition::Oauth(definition)) => {
                ExternalAuthenticationContext::oauth(original.binding().clone(), scope, definition)
            }
            None => return Err(InteractionError::Unsupported.into()),
        }
        .map_err(|_| InteractionError::Invalid)?;
        let credentials = RetainedCredentials::restore(
            &unprotect(
                original.binding(),
                &purpose,
                claim.credential().ciphertext(),
            )
            .await?,
        )
        .map_err(error)?;
        let adapter = configured_adapter(provider).await?;
        dispatch.check().map_err(RenewalFailure::Interrupted)?;
        let authentication = match adapter
            .refresh(credentials, &provider_context, move || admission.admit())
            .await
        {
            Ok(authentication) => authentication,
            Err(OidcError::CredentialExpired) => return Ok(None),
            Err(failure) => return Err(RenewalFailure::Provider(failure)),
        };
        let (proof, credentials) = authentication.into_parts();
        let credentials = match credentials {
            Some(credentials) => Some(
                StorageEncryptedUpstreamCredential::new(
                    protect(
                        original.binding(),
                        &purpose,
                        credentials
                            .protectable()
                            .map_err(|_| InteractionError::ProviderUnavailable)?,
                    )
                    .await?,
                )
                .map_err(|_| InteractionError::ProviderUnavailable)?,
            ),
            None => None,
        };
        StorageUpstreamRenewal::new(claim.clone(), proof, credentials)
            .map(Some)
            .map_err(|_| RenewalFailure::from(InteractionError::Invalid))
    };
    match dispatch.run_claimed(work).await {
        Ok(None) => {
            storage
                .fail_upstream_renewal(claim, StorageUpstreamFailure::CredentialExpired)
                .await?;
            Ok(RenewalAttempt::ExpiredCredential)
        }
        Ok(Some(renewal)) => {
            storage.finish_upstream_renewal(renewal).await?;
            Ok(RenewalAttempt::Refreshed)
        }
        Err(failure) => {
            let (disposition, result) = failure.disposition(dispatch.submitted());
            // OIDC revocation may invalidate a whole client session shared with
            // other scopes or a newer login. Renewal only finalizes local state.
            storage.fail_upstream_renewal(claim, disposition).await?;
            result
        }
    }
}

fn retain_credentials(provider: &StorageAuthenticationProvider) -> bool {
    match provider.browser_definition() {
        Some(StorageBrowserProviderDefinition::Oidc(definition)) => {
            definition.retain_refresh_tokens()
        }
        Some(StorageBrowserProviderDefinition::Oauth(_)) => true,
        None => false,
    }
}

#[cfg(test)]
mod renewal_tests {
    use super::{ApiError, InteractionError, OidcError, RenewalFailure, StorageUpstreamFailure};

    use super::{Duration, Instant, RenewalLimits, TaskExecutionContext};
    use chrono::Utc;
    use hubuum_task_core::TaskStopReason;

    #[rstest::rstest]
    #[case::preparing(false)]
    #[case::profile_read(true)]
    #[tokio::test]
    async fn oauth_budget_interrupts_an_owned_claim_without_a_sync_failure(
        #[case] dispatched: bool,
    ) {
        let limits = RenewalLimits {
            oauth_deadline: Some(Instant::now() + Duration::from_millis(20)),
            task: None,
        };
        let claim = limits.for_claim(Utc::now());
        if dispatched {
            assert!(claim.admit());
        }
        let error = claim
            .run_claimed::<()>(std::future::pending())
            .await
            .unwrap_err();
        let (disposition, result) = error.disposition(dispatched);
        assert_eq!(disposition, StorageUpstreamFailure::Interrupted);
        assert!(matches!(result, Err(ApiError::ServiceUnavailable(_))));
    }

    #[rstest::rstest]
    #[case::preparing(false)]
    #[case::submitted(true)]
    #[tokio::test]
    async fn task_stop_releases_an_unsubmitted_claim_and_drains_submitted_work(
        #[case] submitted: bool,
    ) {
        let (task, stop) = TaskExecutionContext::new(Duration::from_secs(60)).unwrap();
        let limits = RenewalLimits {
            oauth_deadline: None,
            task: Some(task),
        };
        let claim = limits.for_claim(Utc::now());
        if submitted {
            assert!(claim.admit());
        }
        let outcome = claim
            .run_claimed(async {
                stop.request_stop(TaskStopReason::Cancelled);
                if submitted {
                    tokio::task::yield_now().await;
                    Err(RenewalFailure::Provider(OidcError::Denied))
                } else {
                    std::future::pending::<Result<(), RenewalFailure>>().await
                }
            })
            .await;
        let (disposition, result) = outcome.unwrap_err().disposition(submitted);
        if submitted {
            assert_eq!(disposition, StorageUpstreamFailure::Rejected);
        } else {
            assert_eq!(disposition, StorageUpstreamFailure::Interrupted);
            assert!(matches!(
                result,
                Err(ApiError::TaskStopped(TaskStopReason::Cancelled))
            ));
        }
        assert!(matches!(
            limits.check(),
            Err(ApiError::TaskStopped(TaskStopReason::Cancelled))
        ));
    }

    #[tokio::test]
    async fn stop_during_preparation_vetoes_dispatch_and_releases_the_claim() {
        let (task, stop) = TaskExecutionContext::new(Duration::from_secs(60)).unwrap();
        let claim = RenewalLimits {
            oauth_deadline: None,
            task: Some(task),
        }
        .for_claim(Utc::now());
        let failure = claim
            .run_claimed::<()>(async {
                stop.request_stop(TaskStopReason::Cancelled);
                assert!(!claim.admit());
                Err(RenewalFailure::Provider(OidcError::Unavailable))
            })
            .await
            .unwrap_err();
        let (disposition, result) = failure.disposition(claim.submitted());
        assert_eq!(disposition, StorageUpstreamFailure::Interrupted);
        assert!(matches!(
            result,
            Err(ApiError::TaskStopped(TaskStopReason::Cancelled))
        ));
    }

    #[tokio::test]
    async fn delayed_claim_acknowledgement_cannot_start_expired_work() {
        let started = Utc::now() - chrono::Duration::seconds(26);
        let claim = RenewalLimits {
            oauth_deadline: None,
            task: None,
        }
        .for_claim(started);
        let failure = claim
            .run_claimed::<()>(async { panic!("expired work was polled") })
            .await
            .unwrap_err();
        assert!(matches!(
            failure,
            RenewalFailure::Interrupted(ApiError::ServiceUnavailable(_))
        ));
    }

    #[tokio::test]
    async fn oauth_scan_stops_claiming_after_its_attempt_budget() {
        let mut calls = 0;
        let result =
            super::renew_oauth_grants(super::Instant::now() + super::RENEWAL_TIMEOUT, || {
                calls += 1;
                std::future::ready(Ok(super::RenewalAttempt::ExpiredCredential))
            })
            .await;
        assert!(matches!(result, Err(ApiError::ServiceUnavailable(_))));
        assert_eq!(calls, super::MAX_OAUTH_GRANTS_PER_REQUEST);
    }

    #[tokio::test]
    async fn oauth_scan_finishes_an_admitted_result_and_skips_the_next_claim_after_deadline() {
        let mut calls = 0;
        let deadline = super::Instant::now() + super::Duration::from_secs(1);
        let result = super::renew_oauth_grants(deadline, || {
            calls += 1;
            async move {
                tokio::time::sleep_until(deadline).await;
                Ok(super::RenewalAttempt::ExpiredCredential)
            }
        })
        .await;
        assert!(matches!(result, Err(ApiError::ServiceUnavailable(_))));
        assert_eq!(calls, 1);
    }

    #[rstest::rstest]
    #[case::unreadable_retained_grant(RenewalFailure::Local(InteractionError::Invalid.into()), false, StorageUpstreamFailure::UnavailableBeforeSubmission)]
    #[case::local_error_after_dispatch(RenewalFailure::Local(InteractionError::Invalid.into()), true, StorageUpstreamFailure::Unavailable)]
    #[case::mismatched_stored_protocol(
        RenewalFailure::Provider(OidcError::Denied),
        false,
        StorageUpstreamFailure::UnavailableBeforeSubmission
    )]
    #[case::malformed_id_token(
        RenewalFailure::Provider(OidcError::InvalidResponse),
        true,
        StorageUpstreamFailure::Rejected
    )]
    #[case::upstream_rejection(
        RenewalFailure::Provider(OidcError::Denied),
        true,
        StorageUpstreamFailure::Rejected
    )]
    fn failed_renewal_preserves_authority_until_provider_rejection(
        #[case] failure: RenewalFailure,
        #[case] submitted: bool,
        #[case] expected: StorageUpstreamFailure,
    ) {
        let (disposition, result) = failure.disposition(submitted);
        assert_eq!(disposition, expected);
        assert!(matches!(
            (disposition, result),
            (
                StorageUpstreamFailure::Rejected,
                Err(ApiError::Unauthorized(_))
            ) | (_, Err(ApiError::ServiceUnavailable(_)))
        ));
    }
}
