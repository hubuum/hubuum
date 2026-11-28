//! Verify a one-attempt provider response against its pre-admission commitment.
use super::{ArtifactError, ArtifactIdentity, ArtifactReference, ArtifactResult, VerifiedArtifact};
use serde::Deserialize;
use sha2::{Digest, Sha256};

/// The provider issues this non-wire receipt after durable removal. Settlement
/// must match the complete encoded intent to the original committed claim.
pub struct ArtifactCleanupReceipt {
    encoded_intent: Vec<u8>,
}
impl ArtifactCleanupReceipt {
    pub fn from_provider(encoded_intent: Vec<u8>, response: [u8; 32]) -> ArtifactResult<Self> {
        verify_issuer(&encoded_intent, response)?;
        Ok(Self { encoded_intent })
    }

    pub fn encoded_intent(&self) -> &[u8] {
        &self.encoded_intent
    }
}

/// Independent evidence that an immutable publication still exists at its original
/// filesystem issuer. It carries no capability to discard that publication.
pub struct ArtifactPublicationReceipt {
    encoded_intent: Vec<u8>,
    reference: ArtifactReference,
}

impl ArtifactPublicationReceipt {
    /// Trusted provider boundary. Check the durable published phase and original
    /// ownership before verifying the complete physical stream. The issuer
    /// response stays private to the adapter and this constructor.
    pub fn from_provider(
        encoded_intent: Vec<u8>,
        response: [u8; 32],
        verified: VerifiedArtifact,
    ) -> ArtifactResult<Self> {
        #[derive(Deserialize)]
        struct Identity {
            identity: ArtifactIdentity,
        }
        verify_issuer(&encoded_intent, response)?;
        let original: Identity = serde_json::from_slice(&encoded_intent)
            .map_err(|_| ArtifactError::Invalid("Invalid publication identity".into()))?;
        if original.identity != *verified.manifest().identity() {
            return Err(ArtifactError::Conflict(
                "Published identity differs from its intent".into(),
            ));
        }
        Ok(Self {
            encoded_intent,
            reference: verified.reference(),
        })
    }

    pub fn encoded_intent(&self) -> &[u8] {
        &self.encoded_intent
    }
    pub fn reference(&self) -> &ArtifactReference {
        &self.reference
    }
}

fn verify_issuer(encoded_intent: &[u8], response: [u8; 32]) -> ArtifactResult<()> {
    #[derive(Deserialize)]
    struct Envelope {
        protocol: u8,
        filesystem: Challenge,
    }
    #[derive(Deserialize)]
    struct Challenge {
        cleanup_commitment: [u8; 32],
    }
    let invalid = || ArtifactError::Invalid("Unverified filesystem issuer response".into());
    if encoded_intent.len() > 256 * 1024 || response == [0; 32] {
        return Err(invalid());
    }
    let envelope: Envelope = serde_json::from_slice(encoded_intent).map_err(|_| invalid())?;
    if envelope.protocol != 2
        || envelope.filesystem.cleanup_commitment != <[u8; 32]>::from(Sha256::digest(response))
    {
        return Err(invalid());
    }
    Ok(())
}
