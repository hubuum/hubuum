//! Verification of Keycloak user access tokens presented directly to the API.
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::Utc;
use hubuum_auth_core::ExternalSubject;
use hubuum_auth_core::protocol::{Transport, profile};
use hubuum_domain::{DelegatedBearerPolicy, OidcProviderDefinition};
use openidconnect::{JsonWebKey, JwsSigningAlgorithm};
use serde::Deserialize;
use serde_json::Value;

use crate::OidcError;
use crate::signing::{SigningAlgorithm, VerificationKey};

#[derive(Deserialize)]
struct Header {
    alg: String,
    kid: String,
    #[serde(default)]
    typ: Option<String>,
}
#[derive(Deserialize)]
struct Claims {
    iss: String,
    sub: String,
    typ: String,
    azp: String,
    aud: Audience,
    exp: i64,
    iat: i64,
    nbf: Option<i64>,
}
#[derive(Deserialize)]
#[serde(untagged)]
enum Audience {
    One(String),
    Several(Vec<String>),
}

/// Parsed but untrusted. The issuer is only a selector among enabled local configurations.
pub struct PresentedAccessToken<'a> {
    signed: &'a str,
    signature: Vec<u8>,
    header: Header,
    claims: Claims,
}

impl<'a> PresentedAccessToken<'a> {
    pub fn parse(raw: &'a str) -> Result<Self, OidcError> {
        if raw.len() > 16 * 1024 {
            return Err(OidcError::Denied);
        }
        let (signed, sig) = raw.rsplit_once('.').ok_or(OidcError::Denied)?;
        let (header, claims) = signed.split_once('.').ok_or(OidcError::Denied)?;
        let decode = |s: &str| URL_SAFE_NO_PAD.decode(s).map_err(|_| OidcError::Denied);
        let object = |s: &str| profile::parse(&decode(s)?).map_err(|_| OidcError::Denied);
        let hdr = object(header)?;
        if ["crit", "jku", "jwk", "x5u", "x5c", "b64"]
            .iter()
            .any(|key| hdr.get(key).is_some())
        {
            return Err(OidcError::Denied);
        }
        let header: Header = serde_json::from_value(hdr).map_err(|_| OidcError::Denied)?;
        if header.alg != "RS256"
            || header.kid.is_empty()
            || header.kid.len() > 255
            || header.typ.as_deref().is_some_and(|t| t != "JWT")
        {
            return Err(OidcError::Denied);
        }
        let claims = object(claims)?;
        // This endpoint authenticates bearers and cannot validate a sender's key.
        if claims.get("cnf").is_some() {
            return Err(OidcError::Denied);
        }
        let claims = serde_json::from_value(claims).map_err(|_| OidcError::Denied)?;
        Ok(Self {
            signed,
            signature: decode(sig)?,
            header,
            claims,
        })
    }

    /// Recheck token time after potentially slow local authority renewal.
    pub fn current(&self, now: i64) -> bool {
        let claims = &self.claims;
        claims.iat <= now
            && now < claims.exp
            && claims
                .exp
                .checked_sub(claims.iat)
                .is_some_and(|lifetime| lifetime <= 900)
            && claims.nbf.is_none_or(|time| time <= now)
    }

    pub fn matches(&self, definition: &OidcProviderDefinition) -> bool {
        self.claims.iss == definition.issuer().as_str()
            && definition
                .delegated_bearer()
                .is_some_and(|policy| self.permitted(policy))
    }

    fn permitted(&self, policy: &DelegatedBearerPolicy) -> bool {
        self.claims.typ == "Bearer"
            && policy.allows_client(&self.claims.azp)
            && match &self.claims.aud {
                Audience::One(a) => a == policy.audience(),
                Audience::Several(a) => a.iter().any(|v| v == policy.audience()),
            }
    }

    pub async fn verify(
        &self,
        definition: &OidcProviderDefinition,
        private_targets: bool,
    ) -> Result<ExternalSubject, OidcError> {
        if !self.matches(definition) || !self.current(Utc::now().timestamp()) {
            return Err(OidcError::Denied);
        }
        // This is the selected administrator-configured realm. No token field can supply a URL.
        let url = format!(
            "{}/protocol/openid-connect/certs",
            definition.issuer().as_str().trim_end_matches('/')
        );
        let keys = super::documents::fetch(
            Transport::delegated(private_targets),
            &url,
            super::documents::Purpose::Delegated,
            Some(&self.header.kid),
        )
        .await
        .map_err(|_| OidcError::Unavailable)?;
        self.verify_keys(&keys, Utc::now().timestamp())
    }

    fn verify_keys(&self, jwks: &Value, now: i64) -> Result<ExternalSubject, OidcError> {
        let keys = jwks
            .get("keys")
            .and_then(Value::as_array)
            .filter(|keys| (1..=32).contains(&keys.len()))
            .ok_or(OidcError::Unavailable)?;
        let mut matching = keys
            .iter()
            .filter(|k| k["kid"].as_str() == Some(&self.header.kid));
        let key = matching.next().ok_or(OidcError::Denied)?;
        if matching.next().is_some() || key["alg"] != "RS256" || key["kty"] != "RSA" {
            return Err(OidcError::Denied);
        }
        VerificationKey::try_from(key.clone())
            .map_err(|_| OidcError::Denied)?
            .verify_signature(
                &SigningAlgorithm::rsa_sha_256(),
                self.signed.as_bytes(),
                &self.signature,
            )
            .map_err(|_| OidcError::Denied)?;
        let c = &self.claims;
        if !self.current(now) || !c.sub.is_ascii() {
            return Err(OidcError::Denied);
        }
        ExternalSubject::new(&c.sub).map_err(|_| OidcError::Denied)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openidconnect::{
        JsonWebKeyId, PrivateSigningKey,
        core::{CoreJwsSigningAlgorithm, CoreRsaPrivateSigningKey},
    };
    use rstest::rstest;
    use serde_json::json;

    #[rstest]
    #[case::accepted("typ", json!("Bearer"), true)]
    #[case::id_token("typ", json!("ID"), false)]
    #[case::refresh_token("typ", json!("Refresh"), false)]
    #[case::certificate_bound("cnf", json!({"x5t#S256":"thumbprint"}), false)]
    #[case::key_bound("cnf", json!({"jkt":"thumbprint"}), false)]
    #[case::malformed_confirmation("cnf", Value::Null, false)]
    #[case::another_api("aud", json!(["another-api"]), false)]
    #[case::multiple_audiences("aud", json!(["account", "catalog-api"]), true)]
    #[case::another_client("azp", json!("unregistered"), false)]
    #[case::another_issuer("iss", json!("https://other.example"), false)]
    #[case::fifteen_minutes("exp", json!(980), true)]
    #[case::over_fifteen_minutes("exp", json!(981), false)]
    #[case::overflow("iat", json!(i64::MIN), false)]
    #[case::expired("exp", json!(100), false)]
    #[case::future("nbf", json!(101), false)]
    #[case::future_issue("iat", json!(101), false)]
    #[case::missing_subject("sub", json!(""), false)]
    #[case::invalid_signature("signature", Value::Null, false)]
    fn verify_delegated_profile(#[case] field: &str, #[case] value: Value, #[case] allowed: bool) {
        let definition: OidcProviderDefinition = serde_json::from_value(json!({
            "issuer":"https://id.example/realm", "client_id":"hubuum", "client_authentication":"client_secret_basic",
            "scopes":["openid"], "signing_algorithms":["RS256"], "membership":{"mode":"local_only","refresh_interval_seconds":300,"max_stale_seconds":900},
            "admission":{"mode":"existing_only"}, "delegated_bearer":{"audience":"catalog-api","allowed_client_ids":["webapp"]}
        })).unwrap();
        let mut claims = json!({"iss":definition.issuer().as_str(), "sub":"stable-subject", "typ":"Bearer",
            "aud":"catalog-api","azp":"webapp","exp":150,"iat":80});
        let key = CoreRsaPrivateSigningKey::from_pem(
            include_str!("../tests/fixtures/signing.pem"),
            Some(JsonWebKeyId::new("fixture".into())),
        )
        .unwrap();
        let mut public = serde_json::to_value(key.as_verification_key()).unwrap();
        public["alg"] = json!("RS256");
        if field != "signature" {
            claims[field] = value;
        }
        let signed = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","kid":"fixture","typ":"JWT"}"#),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        let mut sig = key
            .sign(
                &CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha256,
                signed.as_bytes(),
            )
            .unwrap();
        if field == "signature" {
            sig[0] ^= 1;
        }
        let raw = format!("{}.{}", signed, URL_SAFE_NO_PAD.encode(sig));
        assert_eq!(
            PresentedAccessToken::parse(&raw).is_ok_and(|token| {
                token.matches(&definition)
                    && token.verify_keys(&json!({"keys":[public]}), 100).is_ok()
            }),
            allowed
        );
    }
}
