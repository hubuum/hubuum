//! Sign in with Apple uses a Services ID and a short-lived signed assertion.
//! The private key stays in this adapter. Only the assertion crosses the wire.
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use hubuum_domain::OidcProfile;
use openidconnect::ClientSecret;
use p256::{
    ecdsa::{Signature, SigningKey, signature::Signer},
    pkcs8::DecodePrivateKey,
};
use serde::Deserialize;
use serde_json::json;

use super::{OidcError, profile};

pub(super) struct AppleKey {
    team_id: String,
    key_id: String,
    signing_key: SigningKey,
}

impl AppleKey {
    pub(super) fn parse(bytes: &[u8]) -> Result<Self, OidcError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Document {
            team_id: String,
            key_id: String,
            private_key: String,
        }
        let key: Document = serde_json::from_slice(bytes).map_err(|_| OidcError::Configuration)?;
        for id in [&key.team_id, &key.key_id] {
            if id.len() != 10
                || !id
                    .bytes()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
            {
                return Err(OidcError::Configuration);
            }
        }
        let signing_key =
            SigningKey::from_pkcs8_pem(&key.private_key).map_err(|_| OidcError::Configuration)?;
        Ok(Self {
            team_id: key.team_id,
            key_id: key.key_id,
            signing_key,
        })
    }

    pub(super) fn assertion(&self, client_id: &str, now: i64) -> Result<ClientSecret, OidcError> {
        let header = json!({"alg":"ES256", "kid":self.key_id, "typ":"JWT"});
        let payload = json!({
            "iss": self.team_id, "sub":client_id, "aud":OidcProfile::APPLE_ISSUER,
            "iat":now, "exp":now+300
        });
        let input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(payload.to_string())
        );
        let signature: Signature = self
            .signing_key
            .try_sign(input.as_bytes())
            .map_err(|_| OidcError::Configuration)?;
        Ok(ClientSecret::new(format!(
            "{input}.{}",
            URL_SAFE_NO_PAD.encode(signature.to_bytes())
        )))
    }
}

// The first authorization can carry an unsigned display name. Never use this
// document for email, subject, admission, membership or any credential decision.
pub(super) fn display_name(user: &str) -> Result<Option<String>, OidcError> {
    if user.len() > 4096 {
        return Err(OidcError::InvalidResponse);
    }
    let document = profile::parse(user.as_bytes())?;
    let object = document.as_object().ok_or(OidcError::InvalidResponse)?;
    let Some(name) = object.get("name") else {
        return Ok(None);
    };
    let fields = name.as_object().ok_or(OidcError::InvalidResponse)?;
    let mut parts = Vec::new();
    for part in ["firstName", "lastName"] {
        if let Some(value) = fields.get(part) {
            let value = value.as_str().ok_or(OidcError::InvalidResponse)?;
            if value.chars().any(char::is_control) {
                return Err(OidcError::InvalidResponse);
            }
            if !value.trim().is_empty() {
                parts.push(value.trim());
            }
        }
    }
    let display = parts.join(" ");
    if display.len() > 255 {
        return Err(OidcError::InvalidResponse);
    }
    Ok((!display.is_empty()).then_some(display))
}
