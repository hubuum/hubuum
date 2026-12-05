//! Shared protocol persistence rules exercised independently of a backend.
use chrono::{Duration, Utc};
use hubuum_domain::{
    InteractionAuthority, InteractionBinding, InteractionBrowserBinding, InteractionClientId,
    InteractionDigest, InteractionId, InteractionLifecycle, InteractionMode, InteractionProviderId,
    InteractionState, PrincipalId, PrincipalKind, ResourceRevision, UserId,
    VerifiedInteractionSubject,
};
use hubuum_events_core::EventSubject;
use hubuum_storage_core::*;
use rstest::rstest;
use uuid::Uuid;

fn digest(value: char) -> InteractionDigest {
    InteractionDigest::new(value.to_string().repeat(64)).unwrap()
}
fn fixture() -> (StorageInteractionRecord, StorageInteractionAuthorization) {
    let provider = StorageProviderIdentityBinding::try_new(
        "company".into(),
        Uuid::new_v4(),
        StorageAuthenticationProviderKind::Oidc,
        "https://id.example/realm".into(),
    )
    .unwrap();
    let id = InteractionId::new(Uuid::new_v4()).unwrap();
    let binding = InteractionBinding::try_new(
        id,
        InteractionProviderId::external(provider.id()).unwrap(),
        InteractionClientId::new("fixture").unwrap(),
        ResourceRevision::INITIAL,
        InteractionAuthority::login(),
    )
    .unwrap();
    let now = Utc::now();
    let lifecycle = InteractionLifecycle::try_new(
        binding,
        InteractionMode::Browser,
        now,
        now + Duration::minutes(5),
    )
    .unwrap();
    let mut record = StorageInteractionCreate::builder(lifecycle, digest('a'))
        .user_code(digest('b'))
        .provider(provider)
        .try_build()
        .unwrap()
        .into_record();
    let browser = InteractionBrowserBinding::try_new(digest('c'), digest('d')).unwrap();
    record.bind_browser(browser.clone(), now).unwrap();
    let authorization = StorageInteractionAuthorization::Browser {
        id,
        binding: browser,
    };
    let protocol =
        StorageProtectedAuthenticationState::new(digest('e'), "encrypted-callback-secrets".into())
            .unwrap()
            .with_encrypted_redirect("original-redirect".into())
            .unwrap();
    assert!(matches!(
        record.apply(
            StorageInteractionCommand::new(
                authorization.clone(),
                StorageInteractionAction::PrepareProtocol(protocol)
            ),
            now
        ),
        StorageInteractionOutcome::View(_)
    ));
    (record, authorization)
}
fn claim(
    authorization: StorageInteractionAuthorization,
    state: InteractionDigest,
) -> StorageInteractionCommand {
    StorageInteractionCommand::new(
        authorization,
        StorageInteractionAction::ClaimProtocol {
            attempt: Uuid::new_v4(),
            state,
        },
    )
}

#[rstest]
#[case::reload(false)]
#[case::concurrent_start(true)]
fn bound_browser_recovers_the_saved_redirect(#[case] prepare_again: bool) {
    let (record, authorization) = fixture();
    let mut record =
        StorageInteractionRecord::from_document(record.to_document().unwrap()).unwrap();
    let action = if prepare_again {
        StorageInteractionAction::PrepareProtocol(
            StorageProtectedAuthenticationState::new(digest('f'), "another-callback".into())
                .unwrap()
                .with_encrypted_redirect("another-redirect".into())
                .unwrap(),
        )
    } else {
        StorageInteractionAction::Inspect
    };
    let StorageInteractionOutcome::View(view) = record.apply(
        StorageInteractionCommand::new(authorization.clone(), action),
        Utc::now(),
    ) else {
        panic!("pending browser view");
    };
    assert_eq!(view.encrypted_redirect(), Some("original-redirect"));
    assert!(matches!(
        record.apply(claim(authorization, digest('e')), Utc::now()),
        StorageInteractionOutcome::ProtocolClaim(_)
    ));
}

#[test]
fn retry_replaces_legacy_protocol_without_a_saved_redirect() {
    let (record, authorization) = fixture();
    let mut document = record.to_document().unwrap();
    document["protocol"]
        .as_object_mut()
        .unwrap()
        .remove("encrypted_redirect");
    let mut record = StorageInteractionRecord::from_document(document).unwrap();
    let protocol = StorageProtectedAuthenticationState::new(digest('f'), "new-callback".into())
        .unwrap()
        .with_encrypted_redirect("new-redirect".into())
        .unwrap();
    let StorageInteractionOutcome::View(view) = record.apply(
        StorageInteractionCommand::new(
            authorization.clone(),
            StorageInteractionAction::PrepareProtocol(protocol),
        ),
        Utc::now(),
    ) else {
        panic!("retried browser view");
    };
    assert_eq!(view.encrypted_redirect(), Some("new-redirect"));
    assert!(matches!(
        record.apply(claim(authorization, digest('e')), Utc::now()),
        StorageInteractionOutcome::Rejected(_)
    ));
}

#[test]
fn callback_claim_survives_restart_without_reusable_protocol_state() {
    let (record, authorization) = fixture();
    let mut restarted =
        StorageInteractionRecord::from_document(record.to_document().unwrap()).unwrap();
    assert!(matches!(
        restarted.apply(claim(authorization.clone(), digest('e')), Utc::now()),
        StorageInteractionOutcome::ProtocolClaim(_)
    ));
    let mut restarted =
        StorageInteractionRecord::from_document(restarted.to_document().unwrap()).unwrap();
    assert!(matches!(
        restarted.apply(claim(authorization, digest('e')), Utc::now()),
        StorageInteractionOutcome::Rejected(_)
    ));
}

#[rstest]
#[case::state(false)]
#[case::cookie(true)]
fn unauthenticated_callback_cannot_consume_protocol_state(#[case] wrong_cookie: bool) {
    let (mut record, authorization) = fixture();
    let mut wrong = authorization.clone();
    if wrong_cookie {
        let StorageInteractionAuthorization::Browser { binding, .. } = &mut wrong else {
            unreachable!()
        };
        *binding = InteractionBrowserBinding::try_new(digest('f'), digest('d')).unwrap();
    }
    assert!(matches!(
        record.apply(
            claim(wrong, digest(if wrong_cookie { 'e' } else { 'f' })),
            Utc::now()
        ),
        StorageInteractionOutcome::Rejected(_)
    ));
    assert!(matches!(
        record.apply(claim(authorization, digest('e')), Utc::now()),
        StorageInteractionOutcome::ProtocolClaim(_)
    ));
}

#[test]
fn prepared_browser_protocol_cannot_fall_back_to_password_claim() {
    let (mut record, authorization) = fixture();
    assert!(matches!(
        record.apply(
            StorageInteractionCommand::new(
                authorization,
                StorageInteractionAction::Claim(Uuid::new_v4())
            ),
            Utc::now()
        ),
        StorageInteractionOutcome::Rejected(_)
    ));
}

#[test]
fn expired_interaction_discards_encrypted_callback_material() {
    let (mut record, authorization) = fixture();
    assert!(matches!(
        record.apply(
            claim(authorization, digest('e')),
            Utc::now() + Duration::minutes(6)
        ),
        StorageInteractionOutcome::Rejected(_)
    ));
    assert!(record.to_document().unwrap()["protocol"].is_null());
}

#[test]
fn failed_callback_is_terminal_after_restart() {
    let (mut record, authorization) = fixture();
    let StorageInteractionOutcome::ProtocolClaim(claimed) =
        record.apply(claim(authorization.clone(), digest('e')), Utc::now())
    else {
        panic!("claim")
    };
    record.apply(
        StorageInteractionCommand::new(
            StorageInteractionAuthorization::Claim(claimed.claim().clone()),
            StorageInteractionAction::Fail,
        ),
        Utc::now(),
    );
    let mut record =
        StorageInteractionRecord::from_document(record.to_document().unwrap()).unwrap();
    assert!(matches!(
        record.apply(claim(authorization, digest('e')), Utc::now()),
        StorageInteractionOutcome::Rejected(_)
    ));
}

fn authenticated_directory_document() -> serde_json::Value {
    let now = Utc::now();
    let provider = StorageProviderIdentityBinding::try_new(
        "directory".into(),
        Uuid::new_v4(),
        StorageAuthenticationProviderKind::Ldap,
        "directory".into(),
    )
    .unwrap();
    let binding = InteractionBinding::try_new(
        InteractionId::new(Uuid::new_v4()).unwrap(),
        InteractionProviderId::external(provider.id()).unwrap(),
        InteractionClientId::new("fixture").unwrap(),
        ResourceRevision::INITIAL,
        InteractionAuthority::login(),
    )
    .unwrap();
    let user =
        StorageUser::try_new(UserId::new(1).unwrap(), None, None, None, now, now, None).unwrap();
    let subject = EventSubject::try_new(
        PrincipalId::new(1).unwrap(),
        "test".into(),
        PrincipalKind::Human,
        "directory".into(),
        "ldap".into(),
        false,
    )
    .unwrap();
    let login = StorageLogin::external(subject, user, binding.revision()).unwrap();
    let proof = VerifiedInteractionSubject::new(binding.clone(), "directory-user").unwrap();
    let authentication = StorageInteractionAuthentication::login(proof, &login, now).unwrap();
    let lifecycle = InteractionLifecycle::try_new(
        binding.clone(),
        InteractionMode::Credentials,
        now,
        now + Duration::minutes(5),
    )
    .unwrap();
    let mut record = StorageInteractionCreate::builder(lifecycle, digest('a'))
        .provider(provider)
        .try_build()
        .unwrap()
        .into_record();
    let access = StorageInteractionAccess::new(binding.id(), binding.client().clone(), digest('a'));
    let StorageInteractionOutcome::Claim(claim) = record.apply(
        StorageInteractionCommand::new(
            StorageInteractionAuthorization::Redemption(access),
            StorageInteractionAction::Claim(Uuid::new_v4()),
        ),
        now,
    ) else {
        panic!("expected claim")
    };
    record.apply(
        StorageInteractionCommand::new(
            StorageInteractionAuthorization::Claim(claim),
            StorageInteractionAction::Authenticate {
                authentication: Box::new(authentication),
                approval: None,
            },
        ),
        now,
    );
    record.to_document().unwrap()
}

#[test]
fn restored_directory_login_requires_matching_subject_evidence() {
    let mut document = authenticated_directory_document();
    assert!(StorageInteractionRecord::from_document(document.clone()).is_ok());
    document["authenticated"]["login"]["external_subject"] = "different-user".into();
    assert!(StorageInteractionRecord::from_document(document).is_err());
}

#[test]
fn legacy_external_login_without_subject_evidence_ends_the_pending_attempt() {
    let mut document = authenticated_directory_document();
    document["authenticated"]["login"]
        .as_object_mut()
        .unwrap()
        .remove("external_subject");
    let restored = StorageInteractionRecord::from_document(document).unwrap();
    assert_eq!(
        restored.lifecycle().state(Utc::now()),
        InteractionState::Failed
    );
}
