//! Extend the OIDC library's key and algorithm types so that every signature
//! uses the same issuer, audience, nonce, time and key-selection checks.
use std::collections::HashMap;

use super::OidcError;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hubuum_domain::OidcSigningAlgorithm;
use jose4rs::jwk::{JsonWebKey as JoseKey, MlDsaJsonWebKey};
use openidconnect::{
    EmptyAdditionalClaims, EmptyAdditionalProviderMetadata, EmptyExtraTokenFields,
    EndpointMaybeSet, EndpointNotSet, EndpointSet, IdTokenFields, JsonWebKey, JsonWebKeyAlgorithm,
    JsonWebKeyId, JsonWebKeySet, JsonWebKeyType, JsonWebKeyUse, JweContentEncryptionAlgorithm,
    JwsSigningAlgorithm, SignatureVerificationError, StandardErrorResponse, StandardTokenResponse,
    core::{
        CoreAuthDisplay, CoreAuthPrompt, CoreClaimName, CoreClaimType, CoreClientAuthMethod,
        CoreErrorResponseType, CoreGenderClaim, CoreGrantType, CoreJsonWebKey, CoreJsonWebKeyType,
        CoreJsonWebKeyUse, CoreJweContentEncryptionAlgorithm, CoreJweKeyManagementAlgorithm,
        CoreJwsSigningAlgorithm, CoreResponseMode, CoreResponseType, CoreRevocableToken,
        CoreRevocationErrorResponse, CoreSubjectIdentifierType, CoreTokenIntrospectionResponse,
        CoreTokenType,
    },
};
use rsa::{BoxedUint, PublicKey as RsaPublicKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha3::{
    Shake256,
    digest::{ExtendableOutput, Update},
};

pub(super) type ProviderTokenResponse = StandardTokenResponse<
    IdTokenFields<
        EmptyAdditionalClaims,
        EmptyExtraTokenFields,
        CoreGenderClaim,
        ContentEncryption,
        SigningAlgorithm,
    >,
    CoreTokenType,
>;
pub(super) type Client = openidconnect::Client<
    EmptyAdditionalClaims,
    CoreAuthDisplay,
    CoreGenderClaim,
    ContentEncryption,
    VerificationKey,
    CoreAuthPrompt,
    StandardErrorResponse<CoreErrorResponseType>,
    ProviderTokenResponse,
    CoreTokenIntrospectionResponse,
    CoreRevocableToken,
    CoreRevocationErrorResponse,
    EndpointSet,
    EndpointNotSet,
    EndpointNotSet,
    EndpointNotSet,
    EndpointMaybeSet,
    EndpointMaybeSet,
>;
pub(super) type Metadata = openidconnect::ProviderMetadata<
    EmptyAdditionalProviderMetadata,
    CoreAuthDisplay,
    CoreClientAuthMethod,
    CoreClaimName,
    CoreClaimType,
    CoreGrantType,
    ContentEncryption,
    CoreJweKeyManagementAlgorithm,
    VerificationKey,
    CoreResponseMode,
    CoreResponseType,
    CoreSubjectIdentifierType,
>;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub(super) enum KeyType {
    #[serde(rename = "AKP")]
    AlgorithmKeyPair,
    #[serde(untagged)]
    Core(CoreJsonWebKeyType),
}
impl JsonWebKeyType for KeyType {}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct ContentEncryption(CoreJweContentEncryptionAlgorithm);

impl JweContentEncryptionAlgorithm for ContentEncryption {
    type KeyType = KeyType;
    fn key_type(&self) -> Result<KeyType, String> {
        self.0.key_type().map(KeyType::Core)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub(super) enum SigningAlgorithm {
    #[serde(rename = "ML-DSA-44")]
    MlDsa44,
    #[serde(rename = "ML-DSA-65")]
    MlDsa65,
    #[serde(rename = "ML-DSA-87")]
    MlDsa87,
    #[serde(untagged)]
    Core(CoreJwsSigningAlgorithm),
}

impl From<&OidcSigningAlgorithm> for SigningAlgorithm {
    fn from(algorithm: &OidcSigningAlgorithm) -> Self {
        match algorithm {
            OidcSigningAlgorithm::RS256 => Self::rsa_sha_256(),
            OidcSigningAlgorithm::ES256 => Self::Core(CoreJwsSigningAlgorithm::EcdsaP256Sha256),
            OidcSigningAlgorithm::MlDsa44 => Self::MlDsa44,
            OidcSigningAlgorithm::MlDsa65 => Self::MlDsa65,
            OidcSigningAlgorithm::MlDsa87 => Self::MlDsa87,
        }
    }
}

impl JwsSigningAlgorithm for SigningAlgorithm {
    type KeyType = KeyType;
    fn key_type(&self) -> Option<KeyType> {
        match self {
            Self::Core(algorithm) => algorithm.key_type().map(KeyType::Core),
            _ => Some(KeyType::AlgorithmKeyPair),
        }
    }
    fn uses_shared_secret(&self) -> bool {
        matches!(self, Self::Core(algorithm) if algorithm.uses_shared_secret())
    }
    fn rsa_sha_256() -> Self {
        Self::Core(CoreJwsSigningAlgorithm::rsa_sha_256())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct KeyHeader {
    kty: KeyType,
    kid: Option<JsonWebKeyId>,
    #[serde(rename = "use")]
    usage: Option<CoreJsonWebKeyUse>,
    alg: Option<SigningAlgorithm>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
enum PublicKey {
    Core(CoreJsonWebKey),
    MlDsa {
        #[serde(flatten)]
        public_jwk: Value,
        #[serde(skip)]
        key: MlDsaJsonWebKey,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(try_from = "Value")]
pub(super) struct VerificationKey {
    #[serde(skip)]
    header: KeyHeader,
    #[serde(flatten)]
    key: PublicKey,
}

impl TryFrom<Value> for VerificationKey {
    type Error = String;
    fn try_from(wire: Value) -> Result<Self, String> {
        let header: KeyHeader = serde_json::from_value(wire.clone()).map_err(|e| e.to_string())?;
        if header
            .usage
            .as_ref()
            .is_some_and(|usage| !usage.allows_signature())
            || wire.get("key_ops").is_some_and(|ops| {
                !ops.as_array().is_some_and(|ops| {
                    ops.iter().all(Value::is_string)
                        && ops.iter().any(|op| op.as_str() == Some("verify"))
                })
            })
            || ["priv", "d", "p", "q", "dp", "dq", "qi", "oth", "k"]
                .iter()
                .any(|name| wire.get(name).is_some())
        {
            return Err("Expected a public verification key".into());
        }
        // CoreJsonWebKey can deserialize incomplete keys. Import the public material
        // before it counts toward readiness.
        let key = match &header.kty {
            KeyType::Core(CoreJsonWebKeyType::RSA) => {
                let mut wire = wire;
                let mut component = |name: &str| -> Result<BoxedUint, String> {
                    let encoded = wire
                        .get(name)
                        .and_then(Value::as_str)
                        .ok_or_else(|| format!("Missing RSA parameter {name}"))?;
                    let bytes = URL_SAFE_NO_PAD
                        .decode(encoded)
                        .map_err(|error| error.to_string())?;
                    // BoxedUint retains leading zero limbs. Strip optional padding for
                    // both validation and verification so only the key sets the precision.
                    let start = bytes
                        .iter()
                        .position(|&byte| byte != 0)
                        .ok_or_else(|| format!("Empty or zero RSA parameter {name}"))?;
                    let significant = &bytes[start..];
                    if start != 0 {
                        wire[name] = Value::String(URL_SAFE_NO_PAD.encode(significant));
                    }
                    Ok(BoxedUint::from_be_slice_vartime(significant))
                };
                // rsa 0.10 defaults to 1024–8192 bits. Preserve Hubuum's RS256 limits.
                RsaPublicKey::new_with_size_limits(component("n")?, component("e")?, 2048..=4096)
                    .map_err(|e| e.to_string())?;
                PublicKey::Core(serde_json::from_value(wire).map_err(|e| e.to_string())?)
            }
            KeyType::Core(CoreJsonWebKeyType::EllipticCurve) | KeyType::AlgorithmKeyPair => {
                let bytes = serde_json::to_vec(&wire).map_err(|e| e.to_string())?;
                match JoseKey::from_json(bytes).map_err(|e| e.to_string())? {
                    JoseKey::MlDsa(key) => PublicKey::MlDsa {
                        key,
                        public_jwk: wire,
                    },
                    JoseKey::EllipticCurve(key) if key.curve_name() == "P-256" => {
                        PublicKey::Core(serde_json::from_value(wire).map_err(|e| e.to_string())?)
                    }
                    _ => return Err("Unsupported public verification key".into()),
                }
            }
            _ => return Err("Unsupported public verification key".into()),
        };
        Ok(Self { header, key })
    }
}

pub(super) fn verification_keys(
    wire: Value,
    advertised: &[SigningAlgorithm],
    allowed: &[OidcSigningAlgorithm],
) -> Result<JsonWebKeySet<VerificationKey>, OidcError> {
    if !wire
        .get("keys")
        .and_then(Value::as_array)
        .is_some_and(|keys| (1..=32).contains(&keys.len()))
    {
        return Err(OidcError::InvalidResponse);
    }
    // The OIDC library skips keys it cannot decode in an otherwise valid set.
    let jwks: JsonWebKeySet<VerificationKey> =
        serde_json::from_value(wire).map_err(|_| OidcError::InvalidResponse)?;
    let usable = allowed
        .iter()
        .map(SigningAlgorithm::from)
        .filter(|algorithm| advertised.contains(algorithm))
        .any(|algorithm| {
            let mut counts = HashMap::new();
            for key in jwks.keys() {
                if algorithm.key_type().as_ref() == Some(key.key_type())
                    && key
                        .header
                        .alg
                        .as_ref()
                        .is_none_or(|declared| declared == &algorithm)
                {
                    *counts.entry(key.key_id()).or_insert(0) += 1;
                }
            }
            // Without a token kid the verifier considers every key for this algorithm.
            counts
                .iter()
                .any(|(id, count)| *count == 1 && (id.is_some() || counts.len() == 1))
        });
    if !usable {
        return Err(OidcError::Unavailable);
    }
    Ok(jwks)
}

impl JsonWebKey for VerificationKey {
    type KeyUse = CoreJsonWebKeyUse;
    type SigningAlgorithm = SigningAlgorithm;
    fn key_id(&self) -> Option<&JsonWebKeyId> {
        self.header.kid.as_ref()
    }
    fn key_type(&self) -> &KeyType {
        &self.header.kty
    }
    fn key_use(&self) -> Option<&Self::KeyUse> {
        self.header.usage.as_ref()
    }
    fn signing_alg(&self) -> JsonWebKeyAlgorithm<&SigningAlgorithm> {
        self.header.alg.as_ref().map_or(
            JsonWebKeyAlgorithm::Unspecified,
            JsonWebKeyAlgorithm::Algorithm,
        )
    }

    fn new_symmetric(bytes: Vec<u8>) -> Self {
        let key = CoreJsonWebKey::new_symmetric(bytes);
        Self {
            header: KeyHeader {
                kty: KeyType::Core(CoreJsonWebKeyType::Symmetric),
                kid: None,
                usage: None,
                alg: None,
            },
            key: PublicKey::Core(key),
        }
    }

    fn verify_signature(
        &self,
        alg: &SigningAlgorithm,
        message: &[u8],
        signature: &[u8],
    ) -> Result<(), SignatureVerificationError> {
        match (&self.key, alg) {
            (PublicKey::Core(key), SigningAlgorithm::Core(alg)) => {
                key.verify_signature(alg, message, signature)
            }
            (PublicKey::MlDsa { key, .. }, alg) if self.header.alg.as_ref() == Some(alg) => {
                if key.verify(message, signature) {
                    Ok(())
                } else {
                    Err(SignatureVerificationError::CryptoError(
                        "Invalid ML-DSA signature".into(),
                    ))
                }
            }
            _ => Err(SignatureVerificationError::InvalidKey(
                "Algorithm and key disagree".into(),
            )),
        }
    }

    fn hash_bytes(&self, bytes: &[u8], alg: &SigningAlgorithm) -> Result<Vec<u8>, String> {
        match (&self.key, alg) {
            (PublicKey::Core(key), SigningAlgorithm::Core(alg)) => key.hash_bytes(bytes, alg),
            (PublicKey::MlDsa { .. }, alg) if self.header.alg.as_ref() == Some(alg) => {
                // OIDC Token Hash Algorithm Implementer's Guide, Table 1.
                let mut hash = Shake256::default();
                hash.update(bytes);
                let mut digest = vec![0; 64];
                hash.finalize_xof_into(&mut digest);
                Ok(digest)
            }
            _ => Err("Algorithm and key disagree".into()),
        }
    }
}
