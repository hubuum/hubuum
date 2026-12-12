use super::*;
use p256::{
    ecdsa::{Signature, SigningKey, signature::Verifier},
    pkcs8::{EncodePrivateKey, LineEnding},
};

const APPLE: &str = OidcProfile::APPLE_ISSUER;
const GOOGLE: &str = OidcProfile::GOOGLE_ISSUER;

fn test_key(seed: u8) -> SigningKey {
    SigningKey::from_slice(&[seed; 32]).unwrap()
}

pub(super) fn credential(seed: u8) -> SecretValue {
    let key = test_key(seed).to_pkcs8_pem(LineEnding::LF).unwrap();
    SecretValue::new(
        json!({
            "team_id":"TEAM000001", "key_id":format!("K{seed:09}"), "private_key":key.as_str(),
        })
        .to_string()
        .into_bytes(),
    )
    .unwrap()
}

fn direct_definition(issuer: &str, retain: bool) -> OidcProviderDefinition {
    serde_json::from_value(json!({
        "issuer":issuer, "client_id":"hubuum",
        "client_authentication":if issuer==APPLE {"client_secret_post"} else {"client_secret_basic"},
        "scopes":["openid","email", if issuer==APPLE {"name"} else {"profile"}],
        "signing_algorithms":["RS256"], "retain_refresh_tokens":retain,
        "membership":{"mode":"local_only","refresh_interval_seconds":300,"max_stale_seconds":900},
        "admission":{"mode":"provision_without_grants"}
    })).unwrap()
}
fn discovery(issuer: &str) -> Value {
    if issuer == APPLE {
        json!({"issuer":APPLE,"authorization_endpoint":"https://appleid.apple.com/auth/authorize",
            "token_endpoint":"https://appleid.apple.com/auth/token","jwks_uri":"https://appleid.apple.com/auth/keys",
            "revocation_endpoint":"https://appleid.apple.com/auth/revoke",
            "response_types_supported":["code"],"subject_types_supported":["pairwise"],
            "id_token_signing_alg_values_supported":["RS256"], "response_modes_supported":["query","form_post"],
            "token_endpoint_auth_methods_supported":["client_secret_post"]})
    } else {
        json!({"issuer":GOOGLE,"authorization_endpoint":"https://accounts.google.com/o/oauth2/v2/auth",
            "token_endpoint":"https://oauth2.googleapis.com/token","jwks_uri":"https://www.googleapis.com/oauth2/v3/certs",
            "revocation_endpoint":"https://oauth2.googleapis.com/revoke",
            "response_types_supported":["code"],"subject_types_supported":["public"],
            "id_token_signing_alg_values_supported":["RS256"],"code_challenge_methods_supported":["S256"],
            "response_modes_supported":["query"], "authorization_response_iss_parameter_supported":true,
            "token_endpoint_auth_methods_supported":["client_secret_basic","client_secret_post"]})
    }
}

fn direct_fixture(
    issuer: &str,
    retain: bool,
) -> (OidcAdapter, Discovered, ExternalAuthenticationContext) {
    let definition = direct_definition(issuer, retain);
    let document = discovery(issuer);
    validate_metadata(&document, &definition).unwrap();
    let (adapter, mut discovered, context) = fixture_with(
        definition,
        json!({"keys":[signing_key("current").as_verification_key()]}),
        document,
    );
    discovered.response_issuer = issuer == GOOGLE;
    (adapter, discovered, context)
}

#[rstest]
#[case(APPLE, "code_challenge_methods_supported", json!(["plain"]))]
#[case(APPLE, "token_endpoint_auth_methods_supported", json!(["client_secret_basic"]))]
#[case(APPLE, "response_modes_supported", json!(["query"]))]
#[case(APPLE, "token_endpoint", json!("https://other.example/token"))]
#[case(APPLE, "revocation_endpoint", json!("https://other.example/revoke"))]
#[case(GOOGLE, "authorization_endpoint", json!("https://other.example/auth"))]
#[case(GOOGLE, "code_challenge_methods_supported", json!(null))]
#[case(GOOGLE, "jwks_uri", json!("https://other.example/keys"))]
fn incompatible_discovery_is_rejected(
    #[case] issuer: &str,
    #[case] name: &str,
    #[case] value: Value,
) {
    let mut doc = discovery(issuer);
    doc[name] = value;
    assert!(validate_metadata(&doc, &direct_definition(issuer, false)).is_err());
}

#[rstest]
#[case(APPLE, false, "form_post", None)]
#[case(GOOGLE, false, "query", None)]
#[case(GOOGLE, true, "query", Some("offline"))]
fn bound_authorization(
    #[case] issuer: &str,
    #[case] retain: bool,
    #[case] mode: &str,
    #[case] offline: Option<&str>,
) {
    let (adapter, discovered, _) = direct_fixture(issuer, retain);
    let (url, pending) = adapter
        .authorize(
            &discovered,
            InteractionId::new(Uuid::new_v4()).unwrap(),
            false,
        )
        .unwrap()
        .into_parts();
    let url = Url::parse(&url).unwrap();
    let fields = url.query_pairs().collect::<HashMap<_, _>>();
    assert_eq!(fields["response_type"], "code");
    assert_eq!(fields["response_mode"], mode);
    assert_eq!(fields["code_challenge_method"], "S256");
    assert_eq!(
        fields["code_challenge"],
        pending.code_state.challenge().as_str()
    );
    assert_eq!(fields["nonce"], pending.nonce);
    assert_eq!(fields["state"], pending.state());
    assert_eq!(fields.get("access_type").map(|s| s.as_ref()), offline);
    assert_eq!(fields.contains_key("prompt"), offline.is_some());
}

#[rstest]
#[case(GOOGLE)]
#[case(APPLE)]
fn privileged_requests_fail_closed(#[case] issuer: &str) {
    let (adapter, discovered, _) = direct_fixture(issuer, false);
    assert!(
        adapter
            .authorize(
                &discovered,
                InteractionId::new(Uuid::new_v4()).unwrap(),
                true
            )
            .is_err()
    );
}

#[rstest]
#[case(7)]
#[case(8)]
fn rotated_assertion_is_bound_to_services_id_and_expires(#[case] seed: u8) {
    let secret = credential(seed);
    let key = apple::AppleKey::parse(secret.expose()).unwrap();
    let assertion = key.assertion("com.example.qa", 1000).unwrap();
    let (input, sig) = assertion.secret().rsplit_once('.').unwrap();
    let (header, claims) = input.split_once('.').unwrap();
    let decode =
        |s: &str| serde_json::from_slice::<Value>(&URL_SAFE_NO_PAD.decode(s).unwrap()).unwrap();
    assert_eq!(
        decode(header),
        json!({"alg":"ES256","kid":format!("K{seed:09}"),"typ":"JWT"})
    );
    assert_eq!(
        decode(claims),
        json!({"iss":"TEAM000001","aud":APPLE,"sub":"com.example.qa","iat":1000,"exp":1300})
    );
    let signature = Signature::from_slice(&URL_SAFE_NO_PAD.decode(sig).unwrap()).unwrap();
    test_key(seed)
        .verifying_key()
        .verify(input.as_bytes(), &signature)
        .unwrap();
    assert!(
        test_key(seed + 1)
            .verifying_key()
            .verify(input.as_bytes(), &signature)
            .is_err()
    );
}

#[rstest]
#[case(APPLE, None, None, None)]
#[case(
    APPLE,
    Some(r#"{"name":{"firstName":"Alex","lastName":"River"},"email":"unsigned@example.com"}"#),
    Some("Alex River"),
    Some("abc@privaterelay.appleid.com")
)]
#[case(GOOGLE, None, None, Some("user@example.com"))]
#[case(GOOGLE, None, None, None)]
#[tokio::test]
async fn signed_subject_survives_optional_profile_changes(
    #[case] issuer: &str,
    #[case] user: Option<&str>,
    #[case] name: Option<&str>,
    #[case] email: Option<&str>,
) {
    let (adapter, discovered, context) = direct_fixture(issuer, false);
    let (_, pending) = adapter
        .authorize(
            &discovered,
            InteractionId::new(Uuid::new_v4()).unwrap(),
            false,
        )
        .unwrap()
        .into_parts();
    let state = pending.state().to_owned();
    let accepted = if issuer == APPLE {
        pending.accept_apple_form(&state, None, Some("code"), None, user)
    } else {
        pending.accept(&state, Some(issuer), Some("code"), None)
    }
    .unwrap();
    let mut claims = claims();
    claims.as_object_mut().unwrap().remove("preferred_username");
    claims["iss"] = json!(issuer);
    claims["nonce"] = json!(accepted.pending.nonce);
    claims["hd"] = json!("example.com");
    if let Some(email) = email {
        claims["email"] = json!(email);
        claims["email_verified"] = if issuer == APPLE {
            json!("true")
        } else {
            json!(true)
        };
    }
    let result = adapter
        .verify_with_name(
            &discovered,
            response(
                claims,
                "current",
                CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha256,
                false,
            ),
            &accepted.pending.nonce,
            &context,
            None,
            accepted.apple_name,
        )
        .await
        .unwrap();
    let proof = result.proof();
    assert_eq!(proof.identity().subject().as_str(), "stable-subject");
    assert_eq!(proof.profile().name(), name);
    assert_eq!(proof.profile().email(), email);
    assert!(proof.memberships().provider_groups().is_none());
}

#[rstest]
#[case(APPLE, false, None, None)]
#[case(GOOGLE, true, None, None)]
#[case(APPLE, true, Some("user_cancelled_authorize"), None)]
#[case(APPLE, true, None, Some(r#"{"name":{},"name":{}}"#))]
#[case(APPLE, true, None, Some(r#"{"name":{"lastName":"bad\nvalue"}}"#))]
fn callback_rejects_wrong_mode_denial_and_invalid_names(
    #[case] issuer: &str,
    #[case] form: bool,
    #[case] error: Option<&str>,
    #[case] user: Option<&str>,
) {
    let (adapter, discovered, _) = direct_fixture(issuer, false);
    let (_, pending) = adapter
        .authorize(
            &discovered,
            InteractionId::new(Uuid::new_v4()).unwrap(),
            false,
        )
        .unwrap()
        .into_parts();
    let state = pending.state().to_owned();
    let result = if form {
        pending.accept_apple_form(&state, Some(issuer), Some("code"), error, user)
    } else {
        pending.accept(&state, Some(issuer), Some("code"), error)
    };
    assert!(result.is_err());
}

#[rstest]
#[case(GOOGLE)]
#[case(APPLE)]
#[tokio::test]
#[ignore = "contacts public issuer discovery and JWKS endpoints without signing in"]
async fn public_discovery_preflight(#[case] issuer: &str) {
    let (adapter, _, _) = direct_fixture(issuer, false);
    let (url, _) = adapter
        .begin(InteractionId::new(Uuid::new_v4()).unwrap(), false)
        .await
        .unwrap()
        .into_parts();
    assert!(
        url.starts_with(
            discovery(issuer)["authorization_endpoint"]
                .as_str()
                .unwrap()
        )
    );
}

#[rstest]
#[case(APPLE)]
#[case(GOOGLE)]
#[tokio::test]
async fn revocation_uses_issuer_specific_authentication(#[case] issuer: &str) {
    let (adapter, _, _) = direct_fixture(issuer, true);
    let sent = adapter
        .revoke_from_metadata(
            &discovery(issuer),
            RefreshToken::new("refresh".into()),
            |request| async move {
                let fields: HashMap<_, _> = url::form_urlencoded::parse(request.body()).collect();
                assert_eq!(fields["token"], "refresh");
                if issuer == APPLE {
                    assert!(!request.headers().contains_key("authorization"));
                    assert_eq!(fields["client_id"], "hubuum");
                    assert_eq!(fields["client_secret"].split('.').count(), 3);
                    assert!(!fields["client_secret"].contains("PRIVATE KEY"));
                } else {
                    assert!(request.headers().contains_key("authorization"));
                    assert!(!fields.contains_key("client_secret"));
                }
                Ok(openidconnect::http::Response::new(Vec::new()))
            },
        )
        .await;
    assert_eq!(sent, Ok(true));
}

#[rstest]
#[case(APPLE)]
#[case(GOOGLE)]
#[tokio::test]
async fn refresh_preserves_the_original_identity_when_the_grant_is_not_rotated(
    #[case] issuer: &str,
) {
    let (adapter, discovered, context) = direct_fixture(issuer, true);
    let mut claims = claims();
    claims["iss"] = json!(issuer);
    for name in ["nonce", "auth_time", "preferred_username"] {
        claims.as_object_mut().unwrap().remove(name);
    }
    let mut grant = response(
        claims,
        "current",
        CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha256,
        false,
    );
    grant.set_refresh_token(None);
    let refreshed = adapter
        .verify_refresh(
            &discovered,
            grant,
            retained_credentials(&adapter, None),
            &context,
        )
        .await
        .unwrap();
    let (proof, credential) = refreshed.into_parts();
    assert_eq!(proof.identity().subject().as_str(), "stable-subject");
    assert_eq!(credential.unwrap().refresh.0.secret(), "original");
}

#[rstest]
#[case(GOOGLE, "email_verified", json!("true"))]
#[case(APPLE, "phone_number_verified", json!("true"))]
#[case(APPLE, "nonce", json!("unrelated"))]
#[case(APPLE, "nonce", Value::Null)]
#[tokio::test]
async fn apple_compatibility_is_limited_to_the_verified_email_flag(
    #[case] issuer: &str,
    #[case] field: &str,
    #[case] value: Value,
) {
    let (adapter, discovered, context) = direct_fixture(issuer, false);
    let mut document = claims();
    document["iss"] = json!(issuer);
    if value.is_null() {
        document.as_object_mut().unwrap().remove(field);
    } else {
        document[field] = value;
    }
    let result = adapter
        .verify(
            &discovered,
            response(
                document,
                "current",
                CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha256,
                false,
            ),
            "nonce",
            &context,
            None,
        )
        .await;
    assert!(result.is_err());
}

#[rstest]
#[case("team_id", "bad")]
#[case("key_id", "too-long-for-a-key-id")]
#[case("private_key", "not a signing key")]
fn invalid_apple_signing_credential_is_rejected(#[case] field: &str, #[case] value: &str) {
    let mut document: Value = serde_json::from_slice(credential(7).expose()).unwrap();
    document[field] = json!(value);
    assert!(apple::AppleKey::parse(document.to_string().as_bytes()).is_err());
}

#[test]
fn apple_key_cannot_be_used_as_a_google_shared_secret() {
    let callback =
        hubuum_domain::BrowserCallbackUrl::new("https://hubuum.example/callback", false).unwrap();
    assert!(
        OidcAdapter::new(
            direct_definition(GOOGLE, false),
            credential(7),
            &callback,
            false
        )
        .is_err()
    );
}
