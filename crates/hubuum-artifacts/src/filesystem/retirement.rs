//! Physical retirement of one previously published, issuer-owned object.
use super::*;

#[derive(Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RetirementKey {
    manifest: [u8; 32],
    pub(super) operation: [u8; 16],
}

impl FilesystemArtifactStore {
    /// Commit to the receipt the original issuing root can return only after
    /// retiring this exact publication for the supplied stable operation.
    pub async fn retained_retirement_commitment(
        &self,
        reference: &ArtifactReference,
        intent_digest: [u8; 32],
        operation: [u8; 16],
    ) -> ArtifactResult<[u8; 32]> {
        let reference = reference.clone();
        self.run(move |store| {
            let (directory, state) = store.state(reference.identity())?;
            if state.phase != Phase::Published {
                return Err(conflict());
            }
            let key =
                store.retained_retirement_key(&state, &reference, intent_digest, operation)?;
            retirement_manifest(&directory, &state, &key)?;
            Ok(Sha256::digest(store.retirement_response(&intent_digest, &key)?).into())
        })
        .await
    }

    fn retained_retirement_key(
        &self,
        state: &State,
        reference: &ArtifactReference,
        intent_digest: [u8; 32],
        operation: [u8; 16],
    ) -> Result<RetirementKey> {
        let intent = state.owner.as_ref().ok_or_else(conflict)?;
        if operation == [0; 16]
            || intent.identity() != reference.identity()
            || intent.filesystem().is_none()
            || <[u8; 32]>::from(Sha256::digest(intent.encode()?)) != intent_digest
            || !self
                .destinations()?
                .iter()
                .any(|(id, _)| *id == state.identity.destination())
        {
            return Err(conflict());
        }
        self.check_binding(intent)?;
        self.check_identities(&state.identity, true)?;
        Ok(RetirementKey {
            manifest: *reference.manifest_digest(),
            operation,
        })
    }

    /// Recheck a completed retirement without advancing cleanup. A restored
    /// publication, partial retirement or missing tombstone requires recovery.
    pub async fn verify_retained_retirement(
        &self,
        reference: &ArtifactReference,
        intent_digest: [u8; 32],
        operation: [u8; 16],
    ) -> ArtifactResult<FilesystemRetirementReceipt> {
        let reference = reference.clone();
        self.run(move |store| {
            let (directory, state) = store.state(reference.identity())?;
            let key =
                store.retained_retirement_key(&state, &reference, intent_digest, operation)?;
            store.retirement_receipt(&directory, &state, reference, intent_digest, key)
        })
        .await
    }

    fn retirement_receipt(
        &self,
        directory: &File,
        state: &State,
        reference: ArtifactReference,
        intent_digest: [u8; 32],
        key: RetirementKey,
    ) -> Result<FilesystemRetirementReceipt> {
        if state.phase != Phase::Retired(key) || state.cleanup_next != state.blocks {
            return Err(conflict());
        }
        self.check_cleanup_directory(directory, state)?;
        self.sync(directory)?;
        Ok(FilesystemRetirementReceipt::from_provider(
            reference,
            intent_digest,
            key.operation,
            self.retirement_response(&intent_digest, &key)?,
        ))
    }

    fn retirement_response(&self, creation: &[u8; 32], key: &RetirementKey) -> Result<[u8; 32]> {
        let secret = self.issuer_secret(false)?;
        let mut mac = Hmac::<Sha256>::new_from_slice(&secret).expect("HMAC accepts a 32 byte key");
        mac.update(b"hubuum-filesystem-retirement-v1");
        mac.update(creation);
        mac.update(&key.manifest);
        mac.update(&key.operation);
        Ok(mac.finalize().into_bytes().into())
    }

    /// Resume from the creation-intent digest recorded at publication. The
    /// issuer retains the original intent through retirement, including after
    /// the producer's process and database claim are gone.
    pub async fn retire_retained_step(
        &self,
        reference: &ArtifactReference,
        intent_digest: [u8; 32],
        operation: [u8; 16],
    ) -> ArtifactResult<Option<FilesystemRetirementReceipt>> {
        let identity = reference.identity().clone();
        let owner = self
            .run(move |store| {
                let (_, state) = store.state(&identity)?;
                let intent = state.owner.ok_or_else(conflict)?;
                if intent.identity() != &identity
                    || <[u8; 32]>::from(Sha256::digest(intent.encode()?)) != intent_digest
                {
                    return Err(conflict());
                }
                Ok(OwnedArtifact::checked(intent, store.scope()?))
            })
            .await?;
        // Recheck the owner, issuer, reservations and operation under the
        // mutation lock even if another caller ran since the lookup.
        self.retire_published_step(&owner, reference, operation)
            .await
    }

    /// Provider boundary for a caller that already holds a durable retirement
    /// decision, has withdrawn catalog access and drained all readers. The
    /// original owner authenticates the bytes. The caller supplies the stable
    /// retirement operation from its decision on every retry.
    ///
    /// An incomplete step unlinks up to 16 verified blocks. A receipt requires
    /// a synced tombstone, both original identity claims and physical absence.
    pub async fn retire_published_step(
        &self,
        owner: &OwnedArtifact,
        reference: &ArtifactReference,
        operation: [u8; 16],
    ) -> ArtifactResult<Option<FilesystemRetirementReceipt>> {
        let owner = owner.clone();
        let reference = reference.clone();
        self.run(move |store| {
            let intent = owner.intent();
            if operation == [0; 16]
                || intent.filesystem().is_none()
                || intent.identity() != reference.identity()
            {
                return Err(conflict());
            }
            let (directory, mut state) = store.state(reference.identity())?;
            store.authorize(&state, Some(&owner))?;
            store.check_identities(&state.identity, true)?;
            if !store
                .destinations()?
                .iter()
                .any(|(id, _)| *id == state.identity.destination())
            {
                return Err(conflict());
            }
            let key = RetirementKey {
                manifest: *reference.manifest_digest(),
                operation,
            };
            match state.phase {
                Phase::Published if state.cleanup_next == 0 => {}
                Phase::Retiring(saved) | Phase::Retired(saved) if saved == key => {
                    // A prior rename may have preceded an unsuccessful directory sync.
                    store.sync(&directory)?;
                }
                _ => return Err(conflict()),
            }
            if state.phase != Phase::Retired(key)
                && !store.retire_payload(&directory, &mut state, key)?
            {
                return Ok(None);
            }
            let intent_digest = Sha256::digest(intent.encode()?).into();
            store
                .retirement_receipt(&directory, &state, reference, intent_digest, key)
                .map(Some)
        })
        .await
    }

    fn retire_payload(
        &self,
        directory: &File,
        state: &mut State,
        key: RetirementKey,
    ) -> Result<bool> {
        let manifest = match retirement_manifest(directory, state, &key) {
            Ok(manifest) => Some(manifest),
            // Removing the manifest follows the final durable block cursor.
            Err(FilesystemError::Io(error))
                if error.kind() == io::ErrorKind::NotFound
                    && state.phase == Phase::Retiring(key)
                    && state.cleanup_next == state.blocks =>
            {
                None
            }
            Err(error) => return Err(error),
        };
        if state.phase == Phase::Published {
            state.phase = Phase::Retiring(key);
            state.format = 3;
            self.save(directory, state)?;
        }
        if let Some(manifest) = manifest {
            if state.cleanup_next < state.blocks {
                let end = state.cleanup_next.saturating_add(16).min(state.blocks);
                for ordinal in state.cleanup_next..end {
                    let name = block_key(ordinal);
                    match read(directory, &name, manifest.block_bytes() as usize) {
                        Ok(bytes) => {
                            manifest.verify_block(ordinal, &bytes)?;
                            remove(directory, &name)?;
                        }
                        // A crash can unlink blocks before the cursor advances.
                        Err(FilesystemError::Io(error))
                            if error.kind() == io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error),
                    }
                }
                self.sync(directory)?;
                state.cleanup_next = end;
                self.save(directory, state)?;
                if end < state.blocks {
                    return Ok(false);
                }
            }
            remove(directory, "manifest")?;
        }
        remove(directory, "pending")?;
        self.check_cleanup_directory(directory, state)?;
        self.sync(directory)?;
        state.phase = Phase::Retired(key);
        self.save(directory, state)?;
        Ok(true)
    }
}

fn retirement_manifest(
    directory: &File,
    state: &State,
    key: &RetirementKey,
) -> Result<ArtifactManifest> {
    let limits = state.limits.validated()?;
    let bytes = read(directory, "manifest", limits.manifest_bytes() as usize)?;
    let manifest = ArtifactManifest::decode(&bytes, &state.identity, limits)?;
    if manifest.manifest_digest() != key.manifest
        || manifest.block_count() != state.blocks
        || manifest.byte_size() != state.bytes
    {
        return Err(conflict());
    }
    Ok(manifest)
}
