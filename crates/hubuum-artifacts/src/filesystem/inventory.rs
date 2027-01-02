//! Bounded physical metadata observation for an operator draining a registered root.
use super::*;

/// Durable entries for one registered destination at the instant of the root lock.
/// Issuer receipts and both identity indexes can outlive all payload bytes.
#[derive(Debug, Default, Serialize)]
pub struct FilesystemDestinationInventory {
    staging: usize,
    sealed: usize,
    published: usize,
    pending_cleanup: usize,
    tombstones: usize,
    attempt_indexes: usize,
    version_indexes: usize,
}

impl FilesystemArtifactStore {
    /// Inspect every managed namespace under one store lock without opening payload blocks.
    pub async fn inspect_destination(
        &self,
        destination: DestinationId,
    ) -> ArtifactResult<FilesystemDestinationInventory> {
        self.run(move |store| {
            if !store
                .destinations()?
                .iter()
                .any(|(id, _)| *id == destination)
            {
                return Err(ArtifactError::NotFound.into());
            }
            let mut inventory = FilesystemDestinationInventory::default();
            let mut remaining = 10_000usize;
            for namespace in DIRECTORIES {
                let directory = open_dir(&store.root, namespace)?;
                private(&directory, true)?;
                for entry in Dir::read_from(&directory)? {
                    let entry = entry?;
                    let name = entry.file_name().to_str().map_err(|_| invalid())?;
                    if matches!(name, "." | "..") {
                        continue;
                    }
                    remaining = remaining.checked_sub(1).ok_or_else(|| {
                        FilesystemError::Protocol(ArtifactError::Limit(
                            "Archive filesystem inventory exceeds 10,000 entries".into(),
                        ))
                    })?;
                    match namespace {
                        "artifacts" => {
                            inventory.observe_artifact(store, &directory, name, destination)?
                        }
                        _ => inventory.observe_index(&directory, name, namespace, destination)?,
                    }
                }
            }
            Ok(inventory)
        })
        .await
    }
}

impl FilesystemDestinationInventory {
    fn observe_artifact(
        &mut self,
        store: &FilesystemArtifactStore,
        parent: &File,
        name: &str,
        destination: DestinationId,
    ) -> Result<()> {
        let directory = open_dir(parent, name)?;
        private(&directory, true)?;
        let state = State::decode(&read(&directory, "state", STATE_LIMIT)?)?;
        if key(state.identity.artifact().as_bytes()) != name {
            return Err(invalid());
        }
        if state.identity.destination() != destination {
            return Ok(());
        }
        match state.phase {
            Phase::Preparing | Phase::Staging => self.staging += 1,
            Phase::Sealed => self.sealed += 1,
            Phase::Published => self.published += 1,
            Phase::Deleting | Phase::Retiring(_) => self.pending_cleanup += 1,
            Phase::Discarded | Phase::Retired(_) => {
                store.check_cleanup_directory(&directory, &state)?;
                self.tombstones += 1;
            }
        }
        Ok(())
    }

    fn observe_index(
        &mut self,
        directory: &File,
        name: &str,
        namespace: &str,
        destination: DestinationId,
    ) -> Result<()> {
        let owner: ArtifactIdentity = decode(&read(directory, name, STATE_LIMIT)?)?;
        let (expected, count) = match namespace {
            "attempts" => (key(owner.attempt().as_bytes()), &mut self.attempt_indexes),
            "versions" => (key(owner.version().as_bytes()), &mut self.version_indexes),
            _ => return Err(invalid()),
        };
        if expected != name {
            return Err(invalid());
        }
        if owner.destination() == destination {
            *count += 1;
        }
        Ok(())
    }
}
