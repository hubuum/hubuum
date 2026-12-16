use super::*;
use hubuum_domain::OidcSigningAlgorithm;
use jose4rs::{
    jwk::{JsonWebKeyGenerator, MlDsaJsonWebKey, MlDsaParameterSet, OutputControlLevel},
    jws::AlgorithmIdentifier,
};
use openidconnect::JsonWebKey;
use rsa::BoxedUint;

fn issuer_key(algorithm: &str, id: &str, seed: u8) -> MlDsaJsonWebKey {
    let parameters = MlDsaParameterSet::from_jose_name(algorithm).unwrap();
    let mut key = MlDsaJsonWebKey::from_seed(parameters, [seed; 32]).unwrap();
    key.set_key_id(id);
    key
}

fn public(key: &MlDsaJsonWebKey) -> Value {
    serde_json::from_str(&key.to_json(OutputControlLevel::PublicOnly)).unwrap()
}

fn provider(
    allowed: &str,
    keys: Vec<Value>,
) -> (OidcAdapter, Discovered, ExternalAuthenticationContext) {
    let mut config = serde_json::to_value(definition()).unwrap();
    config["signing_algorithms"] = json!([allowed]);
    let definition = serde_json::from_value(config).unwrap();
    let mut document = metadata();
    document["id_token_signing_alg_values_supported"] =
        json!(["RS256", "ML-DSA-44", "ML-DSA-65", "ML-DSA-87"]);
    validate_metadata(&document, &definition).unwrap();
    fixture_with(definition, json!({"keys":keys}), document)
}

fn grant(key: &MlDsaJsonWebKey, claims: &Value) -> ProviderTokenResponse {
    let header = json!({"alg": key.alg().unwrap(), "kid": key.key_id().unwrap()});
    let input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let token = format!(
        "{input}.{}",
        URL_SAFE_NO_PAD.encode(key.sign(input.as_bytes()).unwrap())
    );
    serde_json::from_value(json!({"id_token":token,"access_token":"access","token_type":"Bearer","refresh_token":"replacement"})).unwrap()
}

#[rstest]
#[case("ML-DSA-44")]
#[case("ML-DSA-65")]
#[case("ML-DSA-87")]
#[tokio::test]
async fn accepts_oidc_login(#[case] algorithm: &str) {
    let key = issuer_key(algorithm, "current", 1);
    let (adapter, discovered, context) = provider(algorithm, vec![public(&key)]);
    let mut claims = claims();
    // First 32 bytes of SHAKE256("access", 64), computed independently.
    claims["at_hash"] = json!("oDOmyPbvuzcxsliscHcdCNLqHW3FMGhgOwZr2GeRfBQ");
    adapter
        .verify(&discovered, grant(&key, &claims), "nonce", &context, None)
        .await
        .unwrap();
}

#[tokio::test]
async fn refresh_accepts_rotated_key() {
    let old = issuer_key("ML-DSA-65", "old", 3);
    let new = issuer_key("ML-DSA-65", "next", 4);
    let (adapter, discovered, context) = provider("ML-DSA-65", vec![public(&old)]);
    let claims = claims();
    let credential = adapter
        .verify(&discovered, grant(&old, &claims), "nonce", &context, None)
        .await
        .unwrap()
        .credentials
        .unwrap();
    let (_, rotated, _) = provider("ML-DSA-65", vec![public(&new)]);
    adapter
        .verify_refresh(&rotated, grant(&new, &claims), credential, &context)
        .await
        .unwrap();
}

#[rstest]
#[case::provider_disallows("RS256", "ML-DSA-65", false)]
#[case::parameter_mismatch("ML-DSA-44", "ML-DSA-65", false)]
#[case::wrong_key("ML-DSA-65", "ML-DSA-65", true)]
#[tokio::test]
async fn rejects_untrusted_signature(
    #[case] allowed: &str,
    #[case] signer_alg: &str,
    #[case] different_key: bool,
) {
    let key = issuer_key(signer_alg, "current", 1);
    let advertised = issuer_key(signer_alg, "current", if different_key { 2 } else { 1 });
    let (adapter, discovered, context) = provider(allowed, vec![public(&advertised)]);
    assert!(
        adapter
            .verify(&discovered, grant(&key, &claims()), "nonce", &context, None)
            .await
            .is_err()
    );
}

#[rstest]
#[case("priv", json!("AA"))]
#[case("key_ops", json!(["sign"]))]
#[case("pub", json!("AA"))]
#[case("alg", json!("ES256"))]
fn rejects_invalid_public_key(#[case] field: &str, #[case] invalid: Value) {
    let mut key = public(&issuer_key("ML-DSA-65", "test", 1));
    key[field] = invalid;
    assert!(serde_json::from_value::<signing::VerificationKey>(key).is_err());
}

#[tokio::test]
async fn configured_algorithm_must_also_be_advertised() {
    let key = issuer_key("ML-DSA-65", "new", 3);
    let mut config = serde_json::to_value(definition()).unwrap();
    config["signing_algorithms"] = json!(["RS256", "ML-DSA-65"]);
    let (adapter, discovered, context) = fixture_with(
        serde_json::from_value(config).unwrap(),
        json!({"keys":[public(&key)]}),
        metadata(),
    );
    assert!(
        adapter
            .verify(&discovered, grant(&key, &claims()), "nonce", &context, None)
            .await
            .is_err()
    );
}

#[rstest]
#[case::skipped_key(&["ML-DSA-65"], &["ML-DSA-65"], "key_ops", json!(["sign"]))]
#[case::encryption_only(&["ML-DSA-65"], &["ML-DSA-65"], "use", json!("enc"))]
#[case::outside_policy(&["RS256"], &["RS256", "ML-DSA-65"], "use", json!("sig"))]
#[case::outside_discovery(&["RS256", "ML-DSA-65"], &["RS256"], "use", json!("sig"))]
fn discovery_requires_a_usable_key(
    #[case] allowed: &[&str],
    #[case] advertised: &[&str],
    #[case] field: &str,
    #[case] value: Value,
) {
    let mut key = public(&issuer_key("ML-DSA-65", "next", 1));
    key[field] = value;
    let allowed = serde_json::from_value::<Vec<OidcSigningAlgorithm>>(json!(allowed)).unwrap();
    let advertised = serde_json::from_value::<Vec<SigningAlgorithm>>(json!(advertised)).unwrap();
    assert!(matches!(
        signing::verification_keys(json!({"keys":[key]}), &advertised, &allowed),
        Err(OidcError::Unavailable)
    ));
}

#[test]
fn discovery_accepts_mixed_jwks_during_rollover() {
    let key = public(&issuer_key("ML-DSA-65", "next", 1));
    let wire = json!({"keys":[{"kty":"unknown"}, key]});
    assert!(
        signing::verification_keys(
            wire,
            &[SigningAlgorithm::MlDsa65],
            &[OidcSigningAlgorithm::RS256, OidcSigningAlgorithm::MlDsa65]
        )
        .is_ok()
    );
}

#[rstest]
#[case::distinct_ids(&[Some("old"), Some("new")], true)]
#[case::duplicate_id(&[Some("shared"), Some("shared")], false)]
#[case::one_anonymous(&[None], true)]
#[case::two_anonymous(&[None, None], false)]
#[case::unique_among_duplicates(&[Some("shared"), Some("shared"), Some("new")], true)]
#[case::anonymous_among_duplicates(&[Some("shared"), Some("shared"), None], false)]
#[case::named_among_anonymous(&[None, None, Some("new")], true)]
fn discovery_requires_a_uniquely_selectable_rollover_key(
    #[case] ids: &[Option<&str>],
    #[case] usable: bool,
) {
    let keys: Vec<_> = ids
        .iter()
        .enumerate()
        .map(|(index, id)| {
            let mut key = public(&issuer_key(
                "ML-DSA-65",
                id.unwrap_or("unused"),
                index as u8,
            ));
            if id.is_none() {
                key.as_object_mut().unwrap().remove("kid");
            }
            key
        })
        .collect();
    let result = signing::verification_keys(
        json!({"keys":keys}),
        &[SigningAlgorithm::MlDsa65],
        &[OidcSigningAlgorithm::MlDsa65],
    );
    assert_eq!(
        result.map(|_| ()),
        if usable {
            Ok(())
        } else {
            Err(OidcError::Unavailable)
        }
    );
}

#[test]
fn different_algorithms_can_share_a_key_id() {
    let keys = [
        public(&issuer_key("ML-DSA-65", "shared", 1)),
        public(&issuer_key("ML-DSA-44", "shared", 2)),
    ];
    assert!(
        signing::verification_keys(
            json!({"keys":keys}),
            &[SigningAlgorithm::MlDsa65],
            &[OidcSigningAlgorithm::MlDsa65]
        )
        .is_ok()
    );
}

#[test]
fn discovery_accepts_a_2048_bit_rsa_modulus() {
    let key = serde_json::to_value(signing_key("current").as_verification_key()).unwrap();
    let modulus = URL_SAFE_NO_PAD.decode(key["n"].as_str().unwrap()).unwrap();
    assert_eq!(BoxedUint::from_be_slice_vartime(&modulus).bit_width(), 2048);
    let alg = OidcSigningAlgorithm::RS256;
    assert!(
        signing::verification_keys(
            json!({"keys":[key]}),
            &[SigningAlgorithm::from(&alg)],
            &[alg]
        )
        .is_ok()
    );
}

#[test]
fn discovery_accepts_a_4096_bit_rsa_modulus() {
    let mut key = serde_json::to_value(signing_key("current").as_verification_key()).unwrap();
    key["n"] = json!(URL_SAFE_NO_PAD.encode([0xff; 512]));
    assert!(signing::VerificationKey::try_from(key).is_ok());
}

#[rstest]
#[case::modulus("n")]
#[case::exponent("e")]
fn rs256_verifies_with_zero_padded_public_components(#[case] field: &str) {
    let signer = signing_key("current");
    let mut key = serde_json::to_value(signer.as_verification_key()).unwrap();
    let bytes = URL_SAFE_NO_PAD
        .decode(key[field].as_str().unwrap())
        .unwrap();
    key[field] = json!(URL_SAFE_NO_PAD.encode([vec![0; 16], bytes].concat()));
    let signature = signer
        .sign(&CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha256, b"payload")
        .unwrap();
    let algorithm = SigningAlgorithm::from(&OidcSigningAlgorithm::RS256);
    signing::VerificationKey::try_from(key)
        .unwrap()
        .verify_signature(&algorithm, b"payload", &signature)
        .unwrap();
}

#[rstest]
#[case::rsa(AlgorithmIdentifier::RsaUsingSha256, OidcSigningAlgorithm::RS256)]
#[case::ec(
    AlgorithmIdentifier::EcdsaUsingP256CurveAndSha256,
    OidcSigningAlgorithm::ES256
)]
fn discovery_accepts_classical_public_keys_without_alg(
    #[case] signer: AlgorithmIdentifier,
    #[case] allowed: OidcSigningAlgorithm,
) {
    let public = JsonWebKeyGenerator::for_signature(signer)
        .generate()
        .unwrap()
        .to_json(OutputControlLevel::PublicOnly);
    let mut key: Value = serde_json::from_str(&public).unwrap();
    key.as_object_mut().unwrap().remove("alg");
    assert!(
        signing::verification_keys(
            json!({"keys":[key]}),
            &[SigningAlgorithm::from(&allowed)],
            &[allowed]
        )
        .is_ok()
    );
}

#[rstest]
#[case::missing_material("n", Value::Null)]
#[case::rsa_1024("n", json!(URL_SAFE_NO_PAD.encode([0xff; 128])))]
#[case::padded_short_modulus("n", json!(URL_SAFE_NO_PAD.encode([vec![0; 128], vec![0xff; 128]].concat())))]
#[case::oversized_rsa_modulus("n", json!(URL_SAFE_NO_PAD.encode([0xff; 513])))]
#[case::zero_modulus("n", json!(URL_SAFE_NO_PAD.encode([0; 256])))]
#[case::empty_exponent("e", json!(""))]
#[case::even_exponent("e", json!(URL_SAFE_NO_PAD.encode([2])))]
#[case::oversized_exponent("e", json!(URL_SAFE_NO_PAD.encode([0xff; 5])))]
#[case::key_ops("key_ops", json!(["encrypt"]))]
#[case::declared_algorithm("alg", json!("RS384"))]
fn unusable_classical_jwk_cannot_satisfy_discovery(#[case] field: &str, #[case] invalid: Value) {
    let mut key = serde_json::to_value(signing_key("classical").as_verification_key()).unwrap();
    key[field] = invalid;
    let allowed = OidcSigningAlgorithm::RS256;
    assert!(matches!(
        signing::verification_keys(
            json!({"keys":[key]}),
            &[SigningAlgorithm::from(&allowed)],
            &[allowed]
        ),
        Err(OidcError::Unavailable)
    ));
}
