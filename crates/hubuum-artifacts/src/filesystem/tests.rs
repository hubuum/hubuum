use super::*;
use crate::{
    ArtifactReader, ArtifactWriter, AttemptId, ManifestBuilder, stage_producer, verify,
    verify_and_publish,
};
use rstest::rstest;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt, symlink};
use std::sync::atomic::Ordering;
use tempfile::TempDir;

struct Fixture {
    root: TempDir,
    store: FilesystemArtifactStore,
    destination: Destination,
}
impl Fixture {
    async fn new() -> Self {
        let root = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        let store = FilesystemArtifactStore::open(root.path().canonicalize().unwrap())
            .await
            .unwrap();
        let destination = Destination::new(DestinationId::generate(), "local").unwrap();
        store.register_destination(&destination).await.unwrap();
        Self {
            root,
            store,
            destination,
        }
    }
    fn identity(&self) -> ArtifactIdentity {
        ArtifactIdentity::new(self.destination.id())
    }
    async fn reopen(&self) -> FilesystemArtifactStore {
        FilesystemArtifactStore::open(self.root.path().canonicalize().unwrap())
            .await
            .unwrap()
    }
    fn directory(&self, identity: &ArtifactIdentity) -> std::path::PathBuf {
        self.root
            .path()
            .join("artifacts")
            .join(key(identity.artifact().as_bytes()))
    }
    async fn sealed(&self, bytes: &[u8]) -> ArtifactManifest {
        let mut writer = ArtifactWriter::new(&self.store, self.identity(), limits())
            .await
            .unwrap();
        writer.write(bytes).await.unwrap();
        writer.seal().await.unwrap()
    }
}
fn limits() -> ArtifactLimits {
    ArtifactLimits::builder()
        .block_bytes(4)
        .artifact_bytes(12)
        .blocks(3)
        .build()
        .unwrap()
}
async fn drain(store: &impl ArtifactStore, reference: &ArtifactReference) -> Vec<u8> {
    let mut reader = ArtifactReader::open(store, reference).await.unwrap();
    let mut result = Vec::new();
    while let Some(block) = reader.next_block().await.unwrap() {
        result.extend(block);
    }
    result
}

#[rstest]
#[case(b"".as_slice())]
#[case(b"abcd".as_slice())]
#[case(b"abcdefghij".as_slice())]
#[tokio::test]
async fn protocol_roundtrip_survives_reopen(#[case] bytes: &[u8]) {
    let fixture = Fixture::new().await;
    let mut writer = ArtifactWriter::new(&fixture.store, fixture.identity(), limits())
        .await
        .unwrap();
    for fragment in bytes.chunks(3) {
        writer.write(fragment).await.unwrap();
    }
    let reference = writer.finish().await.unwrap();
    assert_eq!(drain(&fixture.reopen().await, &reference).await, bytes);
}

#[rstest]
#[case::sealed("sealed")]
#[case::published("published")]
#[case::retained_tombstone("tombstones")]
#[case::other_destination("other")]
#[tokio::test]
async fn destination_inventory_reports_its_own_physical_entries(#[case] phase: &str) {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"archive").await;
    let mut destination = fixture.destination.id();
    match phase {
        "sealed" => {}
        "published" => {
            let verified = verify(&fixture.store, &manifest).await.unwrap();
            fixture.store.publish(&verified).await.unwrap();
        }
        "tombstones" => {
            fixture.store.abort(manifest.identity()).await.unwrap();
            fixture.store.cleanup().await.unwrap();
        }
        "other" => {
            let other = Destination::new(DestinationId::generate(), "another").unwrap();
            fixture.store.register_destination(&other).await.unwrap();
            destination = other.id();
        }
        _ => unreachable!(),
    }
    let inventory = fixture
        .reopen()
        .await
        .inspect_destination(destination)
        .await
        .unwrap();
    let mut expected = serde_json::json!({"staging":0,"sealed":0,"published":0,"pending_cleanup":0,"tombstones":0,"attempt_indexes":0,"version_indexes":0});
    if phase != "other" {
        expected[phase] = 1.into();
        expected["attempt_indexes"] = 1.into();
        expected["version_indexes"] = 1.into();
    }
    assert_eq!(serde_json::to_value(inventory).unwrap(), expected);
}

#[tokio::test]
async fn destination_inventory_fails_on_an_unattributed_artifact() {
    let fixture = Fixture::new().await;
    let directory = fixture.directory(&fixture.identity());
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&directory)
        .unwrap();
    assert!(
        fixture
            .store
            .inspect_destination(fixture.destination.id())
            .await
            .is_err()
    );
    assert!(directory.is_dir());
}

#[tokio::test]
async fn producer_bridge_uses_the_same_verification_protocol() {
    let fixture = Fixture::new().await;
    let (verified, ()) = stage_producer(&fixture.store, fixture.identity(), limits(), |writer| {
        writer
            .write_all(b"abcdefghij")
            .map_err(|e| ArtifactError::Backend(e.to_string()))
    })
    .await
    .unwrap();
    let reference = fixture.store.publish(&verified).await.unwrap();
    assert_eq!(drain(&fixture.store, &reference).await, b"abcdefghij");
}

#[tokio::test]
async fn sealed_attempt_resumes_on_another_instance() {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"abcdefghij").await;
    let other = fixture.reopen().await;
    let persisted = other.manifest(manifest.identity()).await.unwrap();
    let recovered = ArtifactManifest::decode(&persisted, manifest.identity(), limits()).unwrap();
    let reference = verify_and_publish(&other, &recovered).await.unwrap();
    assert_eq!(drain(&fixture.store, &reference).await, b"abcdefghij");
}

#[derive(Clone, Copy)]
enum MissingPublicationFixture {
    Unregistered,
    UnknownArtifact,
    MissingManifest,
    Published,
}

#[rstest]
#[case::unregistered(MissingPublicationFixture::Unregistered, false)]
#[case::unknown_artifact(MissingPublicationFixture::UnknownArtifact, true)]
#[case::missing_manifest(MissingPublicationFixture::MissingManifest, true)]
#[case::published(MissingPublicationFixture::Published, false)]
#[tokio::test]
async fn missing_publication_evidence_requires_the_registered_filesystem(
    #[case] case: MissingPublicationFixture,
    #[case] expected: bool,
) {
    let fixture = Fixture::new().await;
    let reference = match case {
        MissingPublicationFixture::Unregistered => ArtifactReference::from_catalog(
            ArtifactIdentity::new(DestinationId::generate()),
            [1; 32],
        ),
        MissingPublicationFixture::UnknownArtifact => {
            ArtifactReference::from_catalog(fixture.identity(), [1; 32])
        }
        MissingPublicationFixture::MissingManifest | MissingPublicationFixture::Published => {
            let manifest = fixture.sealed(b"abcd").await;
            let reference = verify_and_publish(&fixture.store, &manifest).await.unwrap();
            if matches!(case, MissingPublicationFixture::MissingManifest) {
                std::fs::remove_file(fixture.directory(reference.identity()).join("manifest"))
                    .unwrap();
            }
            reference
        }
    };
    assert_eq!(
        fixture
            .store
            .confirm_missing_publication(&reference)
            .await
            .unwrap(),
        expected
    );
}

#[tokio::test]
async fn sealed_bytes_are_not_downloadable() {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"abcd").await;
    let reference =
        ArtifactReference::from_catalog(manifest.identity().clone(), manifest.manifest_digest());
    assert!(
        ArtifactReader::open(&fixture.store, &reference)
            .await
            .is_err()
    );
}

#[rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn concurrent_append_retries_cannot_overwrite(#[case] conflicting: bool) {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.stage(&identity, limits()).await.unwrap();
    let other = fixture.reopen().await;
    let (a, b) = tokio::join!(
        fixture.store.append(&identity, 0, b"abcd"),
        other.append(&identity, 0, if conflicting { b"efgh" } else { b"abcd" })
    );
    assert_eq!(
        u8::from(a.is_ok()) + u8::from(b.is_ok()),
        if conflicting { 1 } else { 2 }
    );
}

#[tokio::test]
async fn abort_and_publish_have_one_winner() {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"abcd").await;
    let proof = verify(&fixture.store, &manifest).await.unwrap();
    let other = fixture.reopen().await;
    let (a, b) = tokio::join!(
        fixture.store.publish(&proof),
        other.abort(manifest.identity())
    );
    assert_ne!(a.is_ok(), b.is_ok());
}

#[tokio::test]
async fn old_proof_cannot_bypass_abort() {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"abcd").await;
    let proof = verify(&fixture.store, &manifest).await.unwrap();
    fixture.store.abort(manifest.identity()).await.unwrap();
    assert!(fixture.reopen().await.publish(&proof).await.is_err());
}

#[rstest]
#[case(true)]
#[case(false)]
#[tokio::test]
async fn destinations_cannot_be_rebound(#[case] same_id: bool) {
    let fixture = Fixture::new().await;
    let replacement = Destination::new(
        if same_id {
            fixture.destination.id()
        } else {
            DestinationId::generate()
        },
        if same_id { "different" } else { "local" },
    )
    .unwrap();
    assert!(
        fixture
            .store
            .register_destination(&replacement)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn artifact_identity_cannot_be_rebound() {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.stage(&identity, limits()).await.unwrap();
    let forged = ArtifactIdentity::from_parts(
        identity.artifact(),
        AttemptId::generate(),
        identity.destination(),
        identity.version(),
    );
    assert!(fixture.store.stage(&forged, limits()).await.is_err());
}

#[rstest]
#[case::unknown(0, b"abcd".as_slice())]
#[case::out_of_order(1, b"abcd".as_slice())]
#[case::oversize(0, b"abcde".as_slice())]
#[tokio::test]
async fn invalid_append_is_rejected(#[case] ordinal: u32, #[case] bytes: &[u8]) {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    // The unknown case has no durable stage.
    if ordinal != 0 || bytes.len() != 4 {
        fixture.store.stage(&identity, limits()).await.unwrap();
    }
    assert!(
        fixture
            .store
            .append(&identity, ordinal, bytes)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_short_final_block_cannot_be_extended() {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.stage(&identity, limits()).await.unwrap();
    fixture.store.append(&identity, 0, b"ab").await.unwrap();
    assert!(fixture.store.append(&identity, 1, b"cd").await.is_err());
}

#[tokio::test]
async fn sealing_prevents_even_identical_appends() {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"abcd").await;
    assert!(
        fixture
            .store
            .append(manifest.identity(), 0, b"abcd")
            .await
            .is_err()
    );
}

#[rstest]
#[case::manifest("manifest", false)]
#[case::block("00000000.block", false)]
#[case::missing_block("00000000.block", true)]
#[tokio::test]
async fn corrupt_destination_cannot_finish_download(#[case] name: &str, #[case] missing: bool) {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"abcd").await;
    let reference = verify_and_publish(&fixture.store, &manifest).await.unwrap();
    let path = fixture.directory(manifest.identity()).join(name);
    if missing {
        std::fs::remove_file(path).unwrap();
    } else {
        std::fs::write(path, b"efgh").unwrap();
    }
    let result = async {
        let mut reader = ArtifactReader::open(&fixture.store, &reference).await?;
        while reader.next_block().await?.is_some() {}
        Ok::<_, ArtifactError>(())
    }
    .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn wrong_catalog_digest_cannot_open() {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"abcd").await;
    verify_and_publish(&fixture.store, &manifest).await.unwrap();
    let reference = ArtifactReference::from_catalog(manifest.identity().clone(), [0; 32]);
    assert!(
        ArtifactReader::open(&fixture.store, &reference)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn aborting_unknown_attempt_reports_no_fence() {
    let fixture = Fixture::new().await;
    assert!(matches!(
        fixture.store.abort(&fixture.identity()).await,
        Err(ArtifactError::NotFound)
    ));
}

#[tokio::test]
async fn cleanup_is_bounded_and_tombstones_survive_restart() {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    let limits = ArtifactLimits::builder()
        .block_bytes(1)
        .artifact_bytes(17)
        .blocks(17)
        .build()
        .unwrap();
    fixture.store.stage(&identity, limits).await.unwrap();
    for ordinal in 0..17 {
        fixture
            .store
            .append(&identity, ordinal, b"x")
            .await
            .unwrap();
    }
    fixture.store.abort(&identity).await.unwrap();
    assert_eq!(fixture.reopen().await.cleanup().await.unwrap(), 16);
    assert_eq!(fixture.reopen().await.cleanup().await.unwrap(), 1);
    let reopened = fixture.reopen().await;
    assert_eq!(reopened.cleanup().await.unwrap(), 0);
    assert!(reopened.stage(&identity, limits).await.is_err());
}

#[tokio::test]
async fn cleanup_retains_published_artifacts() {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"abcd").await;
    let reference = verify_and_publish(&fixture.store, &manifest).await.unwrap();
    fixture.store.cleanup().await.unwrap();
    assert_eq!(drain(&fixture.store, &reference).await, b"abcd");
}

#[tokio::test]
async fn expired_staging_cannot_publish_and_is_reclaimed() {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"abcd").await;
    let proof = verify(&fixture.store, &manifest).await.unwrap();
    let identity = manifest.identity().clone();
    fixture
        .store
        .run(move |store| {
            let (directory, mut state) = store.state(&identity)?;
            state.expires = 0;
            store.save(&directory, &state)
        })
        .await
        .unwrap();
    assert!(fixture.store.publish(&proof).await.is_err());
    assert_eq!(fixture.store.cleanup().await.unwrap(), 1);
}

#[rstest]
#[case("state")]
#[case("manifest")]
#[case("00000000.block")]
#[tokio::test]
async fn symlinked_artifact_files_are_not_followed(#[case] name: &str) {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"abcd").await;
    let outside = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(outside.path(), b"sentinel").unwrap();
    let path = fixture.directory(manifest.identity()).join(name);
    std::fs::remove_file(&path).unwrap();
    symlink(outside.path(), path).unwrap();
    assert!(verify_and_publish(&fixture.store, &manifest).await.is_err());
    assert_eq!(std::fs::read(outside.path()).unwrap(), b"sentinel");
}

#[tokio::test]
async fn symlinked_pending_cannot_truncate_an_outside_file() {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.stage(&identity, limits()).await.unwrap();
    let outside = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(outside.path(), b"sentinel").unwrap();
    symlink(outside.path(), fixture.directory(&identity).join("pending")).unwrap();
    assert!(fixture.store.append(&identity, 0, b"abcd").await.is_err());
    assert_eq!(std::fs::read(outside.path()).unwrap(), b"sentinel");
}

#[tokio::test]
async fn hardlinked_pending_cannot_truncate_an_outside_file() {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.stage(&identity, limits()).await.unwrap();
    let outside = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(outside.path(), b"sentinel").unwrap();
    std::fs::hard_link(outside.path(), fixture.directory(&identity).join("pending")).unwrap();
    assert!(fixture.store.append(&identity, 0, b"abcd").await.is_err());
    assert_eq!(std::fs::read(outside.path()).unwrap(), b"sentinel");
}

#[tokio::test]
async fn symlinked_attempt_directory_cannot_escape_root() {
    let fixture = Fixture::new().await;
    let outside = tempfile::tempdir().unwrap();
    let identity = fixture.identity();
    symlink(outside.path(), fixture.directory(&identity)).unwrap();
    assert!(fixture.store.stage(&identity, limits()).await.is_err());
    assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn symlinked_root_component_is_rejected() {
    let parent = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    symlink(outside.path(), parent.path().join("link")).unwrap();
    assert!(
        FilesystemArtifactStore::open(parent.path().canonicalize().unwrap().join("link"))
            .await
            .is_err()
    );
}

#[rstest]
#[case("relative/root")]
#[case("/../tmp")]
#[tokio::test]
async fn unsafe_root_path_is_rejected(#[case] path: &str) {
    assert!(FilesystemArtifactStore::open(path).await.is_err());
}

#[rstest]
#[case(0o755)]
#[case(0o777)]
#[tokio::test]
async fn root_requires_private_permissions(#[case] mode: u32) {
    let root = tempfile::tempdir().unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(mode)).unwrap();
    assert!(
        FilesystemArtifactStore::open(root.path().canonicalize().unwrap())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn permission_failure_is_reported_without_false_publication() {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.stage(&identity, limits()).await.unwrap();
    let directory = fixture.directory(&identity);
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o500)).unwrap();
    assert!(fixture.store.append(&identity, 0, b"abcd").await.is_err());
    std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[rstest]
#[case(0)]
#[case(1)]
#[case(2)]
#[case(3)]
#[tokio::test]
async fn append_sync_failure_is_retryable(#[case] after: isize) {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.stage(&identity, limits()).await.unwrap();
    fixture.store.fail_sync.store(after, Ordering::SeqCst);
    assert!(fixture.store.append(&identity, 0, b"abcd").await.is_err());
    let other = fixture.reopen().await;
    other.append(&identity, 0, b"abcd").await.unwrap();
    let mut builder = ManifestBuilder::new(identity, limits());
    builder.push(b"abcd").unwrap();
    let manifest = builder.finish().unwrap();
    other.seal(&manifest).await.unwrap();
    let reference = verify_and_publish(&other, &manifest).await.unwrap();
    assert_eq!(drain(&other, &reference).await, b"abcd");
}

#[rstest]
#[case(0)]
#[case(1)]
#[case(2)]
#[case(3)]
#[tokio::test]
async fn seal_sync_failure_can_resume(#[case] after: isize) {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.stage(&identity, limits()).await.unwrap();
    fixture.store.append(&identity, 0, b"abcd").await.unwrap();
    let mut builder = ManifestBuilder::new(identity, limits());
    builder.push(b"abcd").unwrap();
    let manifest = builder.finish().unwrap();
    fixture.store.fail_sync.store(after, Ordering::SeqCst);
    assert!(fixture.store.seal(&manifest).await.is_err());
    let other = fixture.reopen().await;
    other.seal(&manifest).await.unwrap();
    assert!(verify_and_publish(&other, &manifest).await.is_ok());
}

#[rstest]
#[case(0)]
#[case(1)]
#[tokio::test]
async fn publication_sync_failure_never_reports_success(#[case] after: isize) {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"abcd").await;
    let proof = verify(&fixture.store, &manifest).await.unwrap();
    fixture.store.fail_sync.store(after, Ordering::SeqCst);
    assert!(fixture.store.publish(&proof).await.is_err());
    let other = fixture.reopen().await;
    let reference = other.publish(&proof).await.unwrap();
    assert_eq!(drain(&other, &reference).await, b"abcd");
}

#[rstest]
#[case(0)]
#[case(1)]
#[case(2)]
#[case(3)]
#[case(4)]
#[case(5)]
#[tokio::test]
async fn interrupted_cleanup_retains_fence(#[case] after: isize) {
    let fixture = Fixture::new().await;
    let manifest = fixture.sealed(b"abcdefghij").await;
    fixture.store.abort(manifest.identity()).await.unwrap();
    fixture.store.fail_sync.store(after, Ordering::SeqCst);
    assert!(fixture.store.cleanup().await.is_err());
    let other = fixture.reopen().await;
    other.cleanup().await.unwrap();
    assert!(other.stage(manifest.identity(), limits()).await.is_err());
    assert_eq!(
        std::fs::read_dir(fixture.directory(manifest.identity()))
            .unwrap()
            .count(),
        1
    );
}

#[test]
fn process_loss_recovers_renamed_block_and_releases_lock() {
    const CHILD_ROOT: &str = "ARTIFACT_FILESYSTEM_TEST_CRASH_ROOT";
    const CHILD_ID: &str = "ARTIFACT_FILESYSTEM_TEST_CRASH_ID";
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    if let Some(path) = std::env::var_os(CHILD_ROOT) {
        runtime.block_on(async {
            let store = FilesystemArtifactStore::open(path).await.unwrap();
            let identity: ArtifactIdentity =
                serde_json::from_str(&std::env::var(CHILD_ID).unwrap()).unwrap();
            store
                .run(move |store| -> Result<()> {
                    let (directory, _) = store.state(&identity)?;
                    store.atomic(&directory, &block_key(0), b"abcd")?;
                    // No destructors: simulate death after block rename, before state save.
                    std::process::exit(0);
                })
                .await
                .unwrap();
        });
        unreachable!();
    }
    let fixture = runtime.block_on(Fixture::new());
    let identity = fixture.identity();
    runtime
        .block_on(fixture.store.stage(&identity, limits()))
        .unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "filesystem::tests::process_loss_recovers_renamed_block_and_releases_lock",
        ])
        .env(CHILD_ROOT, fixture.root.path().canonicalize().unwrap())
        .env(CHILD_ID, serde_json::to_string(&identity).unwrap())
        .status()
        .unwrap();
    assert!(status.success());
    runtime.block_on(async {
        let other = fixture.reopen().await;
        other.append(&identity, 0, b"abcd").await.unwrap();
        let mut builder = ManifestBuilder::new(identity, limits());
        builder.push(b"abcd").unwrap();
        let manifest = builder.finish().unwrap();
        other.seal(&manifest).await.unwrap();
        let reference = verify_and_publish(&other, &manifest).await.unwrap();
        assert_eq!(drain(&other, &reference).await, b"abcd");
    });
}

#[tokio::test]
async fn stage_retry_preserves_the_original_deadline() {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.stage(&identity, limits()).await.unwrap();
    let before = std::fs::read(fixture.directory(&identity).join("state")).unwrap();
    fixture
        .reopen()
        .await
        .stage(&identity, limits())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(fixture.directory(&identity).join("state")).unwrap(),
        before
    );
}

#[tokio::test]
async fn pinned_root_is_not_redirected_by_path_replacement() {
    let fixture = Fixture::new().await;
    let original = fixture.root.path().canonicalize().unwrap();
    let moved = original.with_extension("moved");
    std::fs::rename(&original, &moved).unwrap();
    let outside = tempfile::tempdir().unwrap();
    symlink(outside.path(), &original).unwrap();
    {
        let manifest = fixture.sealed(b"abcd").await;
        let reference = verify_and_publish(&fixture.store, &manifest).await.unwrap();
        assert_eq!(drain(&fixture.store, &reference).await, b"abcd");
    }
    std::fs::remove_file(original).unwrap();
    std::fs::remove_dir_all(moved).unwrap();
    assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn discarded_attempt_id_cannot_be_reused_by_another_artifact_after_reopen() {
    let fixture = Fixture::new().await;
    let original = fixture.identity();
    fixture.store.stage(&original, limits()).await.unwrap();
    fixture.store.abort(&original).await.unwrap();
    fixture.store.cleanup().await.unwrap();
    let replacement = ArtifactIdentity::from_parts(
        crate::ArtifactId::generate(),
        original.attempt(),
        original.destination(),
        crate::ObjectVersion::generate(),
    );
    assert!(
        fixture
            .reopen()
            .await
            .stage(&replacement, limits())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn discarded_object_version_cannot_be_reused_by_another_artifact_after_reopen() {
    let fixture = Fixture::new().await;
    let original = fixture.identity();
    fixture.store.stage(&original, limits()).await.unwrap();
    fixture.store.abort(&original).await.unwrap();
    fixture.store.cleanup().await.unwrap();
    let replacement = ArtifactIdentity::from_parts(
        crate::ArtifactId::generate(),
        crate::AttemptId::generate(),
        original.destination(),
        original.version(),
    );
    assert!(
        fixture
            .reopen()
            .await
            .stage(&replacement, limits())
            .await
            .is_err()
    );
}

#[rstest]
#[case(0)]
#[case(1)]
#[case(2)]
#[case(3)]
#[case(4)]
#[case(5)]
#[case(6)]
#[tokio::test]
async fn interrupted_identity_claims_resume_only_for_the_same_owner(#[case] after: isize) {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.fail_sync.store(after, Ordering::SeqCst);
    assert!(fixture.store.stage(&identity, limits()).await.is_err());
    let other = fixture.reopen().await;
    other.stage(&identity, limits()).await.unwrap();
    let replacement = ArtifactIdentity::from_parts(
        crate::ArtifactId::generate(),
        identity.attempt(),
        identity.destination(),
        crate::ObjectVersion::generate(),
    );
    assert!(other.stage(&replacement, limits()).await.is_err());
}

#[tokio::test]
async fn sealing_does_not_substitute_for_independent_content_verification() {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.stage(&identity, limits()).await.unwrap();
    fixture.store.append(&identity, 0, b"abcd").await.unwrap();
    let mut builder = ManifestBuilder::new(identity.clone(), limits());
    builder.push(b"abcd").unwrap();
    let manifest = builder.finish().unwrap();
    std::fs::write(fixture.directory(&identity).join(block_key(0)), b"efgh").unwrap();
    fixture.store.seal(&manifest).await.unwrap();
    assert!(verify_and_publish(&fixture.store, &manifest).await.is_err());
}

#[derive(Clone, Copy)]
enum InvalidBlockLayout {
    Missing,
    Short,
    Extra,
}

#[rstest]
#[case(InvalidBlockLayout::Missing)]
#[case(InvalidBlockLayout::Short)]
#[case(InvalidBlockLayout::Extra)]
#[tokio::test]
async fn sealing_rejects_inconsistent_persisted_block_lengths(#[case] damage: InvalidBlockLayout) {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.stage(&identity, limits()).await.unwrap();
    fixture.store.append(&identity, 0, b"abcd").await.unwrap();
    let mut builder = ManifestBuilder::new(identity.clone(), limits());
    builder.push(b"abcd").unwrap();
    let manifest = builder.finish().unwrap();
    let directory = fixture.directory(&identity);
    match damage {
        InvalidBlockLayout::Missing => std::fs::remove_file(directory.join(block_key(0))).unwrap(),
        InvalidBlockLayout::Short => std::fs::write(directory.join(block_key(0)), b"ab").unwrap(),
        InvalidBlockLayout::Extra => {
            let path = directory.join(block_key(1));
            std::fs::write(&path, b"efgh").unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
    }
    assert!(fixture.store.seal(&manifest).await.is_err());
}

#[tokio::test]
async fn missing_layout_marker_cannot_reinitialize_a_populated_root() {
    let fixture = Fixture::new().await;
    fixture
        .store
        .stage(&fixture.identity(), limits())
        .await
        .unwrap();
    std::fs::remove_file(fixture.root.path().join("format")).unwrap();
    assert!(
        FilesystemArtifactStore::open(fixture.root.path().canonicalize().unwrap())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn unsupported_root_format_is_rejected() {
    let fixture = Fixture::new().await;
    std::fs::write(fixture.root.path().join("format"), b"HUBF\x02").unwrap();
    assert!(
        FilesystemArtifactStore::open(fixture.root.path().canonicalize().unwrap())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn initializing_a_root_preserves_unrecognized_files() {
    let root = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    std::fs::write(root.path().join("unrelated"), b"sentinel").unwrap();
    assert!(
        FilesystemArtifactStore::open(root.path().canonicalize().unwrap())
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read(root.path().join("unrelated")).unwrap(),
        b"sentinel"
    );
}

#[tokio::test]
async fn stage_retry_rejects_an_unsupported_state_version() {
    let fixture = Fixture::new().await;
    let identity = fixture.identity();
    fixture.store.stage(&identity, limits()).await.unwrap();
    let path = fixture.directory(&identity).join("state");
    let mut value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    value["format"] = serde_json::json!(2);
    std::fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
    assert!(
        fixture
            .reopen()
            .await
            .stage(&identity, limits())
            .await
            .is_err()
    );
}

fn owned_intent(identity: ArtifactIdentity, operation: u8) -> ArtifactCreationIntent {
    ArtifactCreationIntent::new(identity, limits(), [operation; 16], [1; 16], [7; 32]).unwrap()
}
fn owned_receipt(admission: OwnedArtifactAdmission) -> OwnedArtifact {
    match admission {
        OwnedArtifactAdmission::Created(artifact)
        | OwnedArtifactAdmission::ResumedSameOwner { artifact, .. } => artifact,
    }
}
async fn owned_sealed(
    fixture: &Fixture,
) -> (ArtifactCreationIntent, OwnedArtifact, ArtifactManifest) {
    let intent = owned_intent(fixture.identity(), 1);
    let artifact = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
    let session = artifact.session(&fixture.store);
    let mut writer = ArtifactWriter::new(&session, intent.identity().clone(), limits())
        .await
        .unwrap();
    writer.write(b"abcd").await.unwrap();
    let manifest = writer.seal().await.unwrap();
    (intent, artifact, manifest)
}
#[tokio::test]
async fn owned_publication_survives_reopen() {
    let fixture = Fixture::new().await;
    let (intent, artifact, manifest) = owned_sealed(&fixture).await;
    let proof = verify(&fixture.store, &manifest).await.unwrap();
    let reference = fixture
        .store
        .publish_owned(&artifact, &proof)
        .await
        .unwrap();
    let reopened = fixture.reopen().await;
    assert!(
        matches!(reopened.resolve_owned(&intent).await.unwrap(), OwnedArtifactResolution::Established { phase: OwnedArtifactPhase::Published(found), .. } if found == reference)
    );
    assert_eq!(drain(&reopened, &reference).await, b"abcd");
}
#[tokio::test]
async fn owned_staging_resumes_only_the_same_intent() {
    let fixture = Fixture::new().await;
    let intent = owned_intent(fixture.identity(), 1);
    fixture.store.create_owned(&intent).await.unwrap();
    assert!(matches!(
        fixture.reopen().await.create_owned(&intent).await.unwrap(),
        OwnedArtifactAdmission::ResumedSameOwner {
            phase: OwnedArtifactPhase::Staging,
            ..
        }
    ));
}
#[rstest]
#[case("operation")]
#[case("incarnation")]
#[case("request_commitment")]
#[case("limits")]
#[tokio::test]
async fn changed_owned_intent_cannot_take_over(#[case] changed: &str) {
    let fixture = Fixture::new().await;
    let intent = owned_intent(fixture.identity(), 1);
    let artifact = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
    let other = ArtifactCreationIntent::new(
        intent.identity().clone(),
        if changed == "limits" {
            ArtifactLimits::default()
        } else {
            limits()
        },
        if changed == "operation" {
            [2; 16]
        } else {
            [1; 16]
        },
        if changed == "incarnation" {
            [2; 16]
        } else {
            [1; 16]
        },
        if changed == "request_commitment" {
            [8; 32]
        } else {
            [7; 32]
        },
    )
    .unwrap();
    assert!(fixture.reopen().await.create_owned(&other).await.is_err());
    fixture
        .store
        .append_owned(&artifact, 0, b"abcd")
        .await
        .unwrap();
}
#[rstest]
#[case("stage")]
#[case("append")]
#[case("seal")]
#[case("publish")]
#[case("abort")]
#[tokio::test]
async fn all_legacy_mutators_reject_owned_records(#[case] operation: &str) {
    let fixture = Fixture::new().await;
    let intent = owned_intent(fixture.identity(), 1);
    let artifact = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
    let mut builder = ManifestBuilder::new(intent.identity().clone(), limits());
    builder.push(b"abcd").unwrap();
    let manifest = builder.finish().unwrap();
    if operation == "seal" || operation == "publish" {
        fixture
            .store
            .append_owned(&artifact, 0, b"abcd")
            .await
            .unwrap();
    }
    if operation == "publish" {
        fixture
            .store
            .seal_owned(&artifact, &manifest)
            .await
            .unwrap();
    }
    let result = match operation {
        "stage" => fixture.store.stage(intent.identity(), limits()).await,
        "append" => fixture.store.append(intent.identity(), 0, b"abcd").await,
        "seal" => fixture.store.seal(&manifest).await,
        "publish" => fixture
            .store
            .publish(&verify(&fixture.store, &manifest).await.unwrap())
            .await
            .map(|_| ()),
        "abort" => fixture.store.abort(intent.identity()).await,
        _ => unreachable!(),
    };
    assert!(result.is_err());
}
#[tokio::test]
async fn owned_create_cannot_adopt_legacy_staging() {
    let fixture = Fixture::new().await;
    let intent = owned_intent(fixture.identity(), 1);
    fixture
        .store
        .stage(intent.identity(), limits())
        .await
        .unwrap();
    assert!(fixture.store.create_owned(&intent).await.is_err());
    fixture
        .store
        .append(intent.identity(), 0, b"abcd")
        .await
        .unwrap();
}
#[tokio::test]
async fn receipt_from_different_root_cannot_mutate_same_identity() {
    let fixture = Fixture::new().await;
    let other = Fixture::new().await;
    let shared = Destination::new(DestinationId::generate(), "shared-owned-scope").unwrap();
    fixture.store.register_destination(&shared).await.unwrap();
    other.store.register_destination(&shared).await.unwrap();
    let intent = owned_intent(ArtifactIdentity::new(shared.id()), 1);
    let artifact = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
    other.store.create_owned(&intent).await.unwrap();
    assert!(
        other
            .store
            .append_owned(&artifact, 0, b"abcd")
            .await
            .is_err()
    );
}
#[tokio::test]
async fn owned_expiry_is_not_automatic_cleanup_authority() {
    let fixture = Fixture::new().await;
    let intent = owned_intent(fixture.identity(), 1);
    let artifact = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
    fixture
        .store
        .append_owned(&artifact, 0, b"abcd")
        .await
        .unwrap();
    fixture.store.cleanup().await.unwrap();
    assert!(matches!(
        fixture.reopen().await.resolve_owned(&intent).await.unwrap(),
        OwnedArtifactResolution::Established {
            phase: OwnedArtifactPhase::Staging,
            ..
        }
    ));
}
#[tokio::test]
async fn owned_tombstone_blocks_same_and_other_producers_after_cleanup() {
    let fixture = Fixture::new().await;
    let (intent, artifact, _) = owned_sealed(&fixture).await;
    fixture.store.abort_owned(&artifact).await.unwrap();
    fixture.store.cleanup().await.unwrap();
    let reopened = fixture.reopen().await;
    assert!(matches!(
        reopened.create_owned(&intent).await.unwrap(),
        OwnedArtifactAdmission::ResumedSameOwner {
            phase: OwnedArtifactPhase::Fenced,
            ..
        }
    ));
    assert!(
        reopened
            .create_owned(&owned_intent(intent.identity().clone(), 2))
            .await
            .is_err()
    );
    assert!(reopened.append_owned(&artifact, 0, b"abcd").await.is_err());
}
#[tokio::test]
async fn owned_abort_and_publication_have_one_winner() {
    let fixture = Fixture::new().await;
    let (_, artifact, manifest) = owned_sealed(&fixture).await;
    let proof = verify(&fixture.store, &manifest).await.unwrap();
    let other = fixture.reopen().await;
    let (publish, abort) = tokio::join!(
        fixture.store.publish_owned(&artifact, &proof),
        other.abort_owned(&artifact)
    );
    assert_ne!(publish.is_ok(), abort.is_ok());
}
#[rstest]
#[case(0)]
#[case(1)]
#[case(2)]
#[case(3)]
#[case(4)]
#[case(5)]
#[case(6)]
#[case(7)]
#[case(8)]
#[case(9)]
#[tokio::test]
async fn interrupted_owned_creation_reopens_without_adoption(#[case] fail_after: isize) {
    let fixture = Fixture::new().await;
    let intent = owned_intent(fixture.identity(), 1);
    fixture.store.fail_sync.store(fail_after, Ordering::SeqCst);
    let _ambiguous = fixture.store.create_owned(&intent).await;
    fixture.store.fail_sync.store(-1, Ordering::SeqCst);
    let reopened = fixture.reopen().await;
    // Retrying the original intent can establish/finish a persisted Preparing state.
    let artifact = owned_receipt(reopened.create_owned(&intent).await.unwrap());
    assert!(
        reopened
            .create_owned(&owned_intent(intent.identity().clone(), 2))
            .await
            .is_err()
    );
    reopened.append_owned(&artifact, 0, b"abcd").await.unwrap();
}
#[tokio::test]
async fn pending_missing_intent_can_still_be_created_later() {
    let fixture = Fixture::new().await;
    let intent = owned_intent(fixture.identity(), 1);
    assert!(matches!(
        fixture.store.resolve_owned(&intent).await.unwrap(),
        OwnedArtifactResolution::Pending
    ));
    fixture.store.create_owned(&intent).await.unwrap();
}

// Pinned v1 decoding mirrors the LANDED decoder's accepted fields/format. The
// actual old mutation and cleanup paths all decode State before touching blocks.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyFilesystemState {
    format: u8,
    identity: ArtifactIdentity,
    limits: Limits,
    expires: u64,
    phase: LegacyFilesystemPhase,
    blocks: u32,
    bytes: u64,
    cleanup_next: u32,
}
impl LegacyFilesystemState {
    fn decode(bytes: &[u8]) -> Result<ArtifactIdentity> {
        let state: Self = serde_json::from_slice(bytes).map_err(|_| invalid())?;
        state.limits.validated()?;
        if state.format != 1
            || state.blocks > state.limits.blocks
            || state.bytes > state.limits.bytes
            || state.bytes.div_ceil(u64::from(state.limits.block)) != u64::from(state.blocks)
            || state.cleanup_next > state.blocks
        {
            return Err(invalid());
        }
        if matches!(
            state.phase,
            LegacyFilesystemPhase::Staging | LegacyFilesystemPhase::Sealed
        ) && state.expires <= now()?
        {
            return Err(conflict());
        }
        Ok(state.identity)
    }
}
#[derive(Deserialize)]
enum LegacyFilesystemPhase {
    Staging,
    Sealed,
    Published,
    Deleting,
    Discarded,
}
#[tokio::test]
async fn owned_encoding_is_rejected_by_landed_v1_state_decoder() {
    let fixture = Fixture::new().await;
    let intent = owned_intent(fixture.identity(), 1);
    fixture.store.create_owned(&intent).await.unwrap();
    let bytes = std::fs::read(fixture.directory(intent.identity()).join("state")).unwrap();
    assert!(LegacyFilesystemState::decode(&bytes).is_err());
    let mut wire: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    wire.as_object_mut().unwrap().remove("owner");
    wire["format"] = serde_json::json!(1);
    wire["expires"] = serde_json::json!(now().unwrap() + 3600);
    assert!(LegacyFilesystemState::decode(&serde_json::to_vec(&wire).unwrap()).is_ok());
}

#[rstest]
#[case("append", 3)]
#[case("seal", 3)]
#[case("publish", 1)]
#[case("abort", 1)]
#[tokio::test]
async fn owned_mutation_sync_failure_after_rename_is_recoverable(
    #[case] operation: &str,
    #[case] fail_after: isize,
) {
    let fixture = Fixture::new().await;
    let intent = owned_intent(fixture.identity(), 1);
    let artifact = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
    if operation == "append" {
        fixture.store.fail_sync.store(fail_after, Ordering::SeqCst);
        assert!(
            fixture
                .store
                .append_owned(&artifact, 0, b"abcd")
                .await
                .is_err()
        );
        fixture.store.fail_sync.store(-1, Ordering::SeqCst);
    }
    fixture
        .store
        .append_owned(&artifact, 0, b"abcd")
        .await
        .unwrap();
    let mut builder = ManifestBuilder::new(intent.identity().clone(), limits());
    builder.push(b"abcd").unwrap();
    let manifest = builder.finish().unwrap();
    if operation == "seal" {
        fixture.store.fail_sync.store(fail_after, Ordering::SeqCst);
        assert!(
            fixture
                .store
                .seal_owned(&artifact, &manifest)
                .await
                .is_err()
        );
        fixture.store.fail_sync.store(-1, Ordering::SeqCst);
    }
    fixture
        .store
        .seal_owned(&artifact, &manifest)
        .await
        .unwrap();
    let reopened = fixture.reopen().await;
    if operation == "abort" {
        fixture.store.fail_sync.store(fail_after, Ordering::SeqCst);
        assert!(fixture.store.abort_owned(&artifact).await.is_err());
        fixture.store.fail_sync.store(-1, Ordering::SeqCst);
        assert!(matches!(
            reopened.resolve_owned(&intent).await.unwrap(),
            OwnedArtifactResolution::Established {
                phase: OwnedArtifactPhase::Fenced,
                ..
            }
        ));
    } else {
        let proof = verify(&fixture.store, &manifest).await.unwrap();
        if operation == "publish" {
            fixture.store.fail_sync.store(fail_after, Ordering::SeqCst);
            assert!(
                fixture
                    .store
                    .publish_owned(&artifact, &proof)
                    .await
                    .is_err()
            );
            fixture.store.fail_sync.store(-1, Ordering::SeqCst);
        }
        reopened.publish_owned(&artifact, &proof).await.unwrap();
        assert!(matches!(
            reopened.resolve_owned(&intent).await.unwrap(),
            OwnedArtifactResolution::Established {
                phase: OwnedArtifactPhase::Published(_),
                ..
            }
        ));
    }
}

#[rstest]
#[case(true)]
#[case(false)]
#[tokio::test]
async fn owned_cross_artifact_identity_collision_survives_cleanup(#[case] reuse_attempt: bool) {
    let fixture = Fixture::new().await;
    let (intent, artifact, _) = owned_sealed(&fixture).await;
    fixture.store.abort_owned(&artifact).await.unwrap();
    fixture.store.cleanup().await.unwrap();
    let fresh = fixture.identity();
    let collision = ArtifactIdentity::from_parts(
        fresh.artifact(),
        if reuse_attempt {
            intent.identity().attempt()
        } else {
            fresh.attempt()
        },
        fresh.destination(),
        if reuse_attempt {
            fresh.version()
        } else {
            intent.identity().version()
        },
    );
    assert!(
        fixture
            .reopen()
            .await
            .create_owned(&owned_intent(collision, 2))
            .await
            .is_err()
    );
}
#[tokio::test]
async fn owned_receipt_cannot_publish_corrupt_bytes() {
    let fixture = Fixture::new().await;
    let (_, _, manifest) = owned_sealed(&fixture).await;
    std::fs::write(
        fixture.directory(manifest.identity()).join(block_key(0)),
        b"evil",
    )
    .unwrap();
    assert!(verify(&fixture.store, &manifest).await.is_err());
}
#[tokio::test]
async fn owned_view_producer_failure_fences_without_claiming_physical_removal() {
    let fixture = Fixture::new().await;
    let intent = owned_intent(fixture.identity(), 1);
    let artifact = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
    let view = artifact.session(&fixture.store);
    let result = stage_producer(&view, intent.identity().clone(), limits(), |writer| {
        writer.write_all(b"abcd").unwrap();
        Err::<(), _>(ArtifactError::Backend("producer failed".into()))
    })
    .await;
    assert!(result.is_err());
    assert!(matches!(
        fixture.store.resolve_owned(&intent).await.unwrap(),
        OwnedArtifactResolution::Established {
            phase: OwnedArtifactPhase::Fenced,
            ..
        }
    ));
}

#[rstest]
#[case::legacy("legacy")]
#[case::never_created("absent")]
#[case::another_intent("foreign")]
#[case::published("published")]
#[case::unexpected_file("unexpected")]
#[case::aliased_payload("hardlink")]
#[case::missing_attempt_claim("missing_claim")]
#[tokio::test]
async fn unresolved_attempt_cannot_issue_physical_cleanup(#[case] scenario: &str) {
    let fixture = Fixture::new().await;
    let unbound = owned_intent(fixture.identity(), 1);
    let intent = if scenario == "legacy" {
        unbound
    } else {
        fixture.store.bind_intent(unbound).await.unwrap()
    };
    if scenario != "absent" {
        let artifact = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
        fixture
            .store
            .append_owned(&artifact, 0, b"abcd")
            .await
            .unwrap();
        let directory = fixture.directory(intent.identity());
        match scenario {
            "published" => {
                let mut builder = ManifestBuilder::new(intent.identity().clone(), limits());
                builder.push(b"abcd").unwrap();
                let manifest = builder.finish().unwrap();
                fixture
                    .store
                    .seal_owned(&artifact, &manifest)
                    .await
                    .unwrap();
                let verified = verify(&fixture.store, &manifest).await.unwrap();
                fixture
                    .store
                    .publish_owned(&artifact, &verified)
                    .await
                    .unwrap();
            }
            "unexpected" => {
                std::fs::write(directory.join("unexpected"), b"payload").unwrap();
            }
            "missing_claim" => {
                std::fs::remove_file(
                    fixture
                        .root
                        .path()
                        .join("attempts")
                        .join(key(intent.identity().attempt().as_bytes())),
                )
                .unwrap();
            }
            "hardlink" => {
                std::fs::hard_link(
                    directory.join(block_key(0)),
                    fixture.root.path().join("alias"),
                )
                .unwrap();
            }
            _ => {}
        }
    }
    let checked = if scenario == "foreign" {
        fixture
            .store
            .bind_intent(owned_intent(intent.identity().clone(), 2))
            .await
            .unwrap()
    } else {
        intent
    };
    assert!(
        fixture
            .reopen()
            .await
            .discard_owned_step(&checked)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn copied_provider_cannot_attest_original_attempt() {
    let original = Fixture::new().await;
    let other = Fixture::new().await;
    let intent = original
        .store
        .bind_intent(owned_intent(original.identity(), 1))
        .await
        .unwrap();
    let receipt = owned_receipt(original.store.create_owned(&intent).await.unwrap());
    original
        .store
        .append_owned(&receipt, 0, b"abcd")
        .await
        .unwrap();
    let replica = other.directory(intent.identity());
    std::fs::create_dir(&replica).unwrap();
    std::fs::set_permissions(&replica, std::fs::Permissions::from_mode(0o700)).unwrap();
    for name in ["state", &block_key(0)] {
        std::fs::copy(
            original.directory(intent.identity()).join(name),
            replica.join(name),
        )
        .unwrap();
    }
    std::fs::copy(
        original.root.path().join("issuer"),
        other.root.path().join("issuer"),
    )
    .unwrap();
    assert!(other.store.discard_owned_step(&intent).await.is_err());
    assert!(replica.join(block_key(0)).exists());
    assert!(
        original
            .directory(intent.identity())
            .join(block_key(0))
            .exists()
    );
}

#[tokio::test]
async fn cleanup_receipt_requires_synced_empty_attempt_on_every_retry() {
    let fixture = Fixture::new().await;
    let intent = fixture
        .store
        .bind_intent(owned_intent(fixture.identity(), 1))
        .await
        .unwrap();
    let receipt = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
    fixture
        .store
        .append_owned(&receipt, 0, b"abcd")
        .await
        .unwrap();
    fixture.store.abort_owned(&receipt).await.unwrap();
    fixture.store.cleanup().await.unwrap();
    fixture.store.fail_sync.store(1, Ordering::SeqCst);
    assert!(fixture.store.discard_owned_step(&intent).await.is_err());
    let issued = fixture
        .reopen()
        .await
        .discard_owned_step(&intent)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(issued.encoded_intent(), intent.encode().unwrap());
    assert!(ArtifactCleanupReceipt::from_provider(intent.encode().unwrap(), [9; 32]).is_err());
}

// Interrupt the actual create path after writing Preparing, before it can
// return a staging receipt. Reopen the store to drop the injected fault.
async fn interrupted_preparation(fail_after: isize) -> (Fixture, ArtifactCreationIntent) {
    let fixture = Fixture::new().await;
    let intent = fixture
        .store
        .bind_intent(owned_intent(fixture.identity(), 1))
        .await
        .unwrap();
    fixture.store.fail_sync.store(fail_after, Ordering::SeqCst);
    assert!(fixture.store.create_owned(&intent).await.is_err());
    let (_, state) = fixture.store.state(intent.identity()).unwrap();
    assert!(state.phase == Phase::Preparing);
    (fixture, intent)
}

#[rstest]
#[case::before_attempt_index(4, false, false)]
#[case::before_version_index(6, true, false)]
#[case::before_staging_state(8, true, true)]
#[tokio::test]
async fn cleanup_fences_interrupted_preparation(
    #[case] fail_after: isize,
    #[case] attempt_exists: bool,
    #[case] version_exists: bool,
) {
    let (fixture, intent) = interrupted_preparation(fail_after).await;
    let identity = intent.identity();
    for (index, id, exists) in [
        ("attempts", identity.attempt().as_bytes(), attempt_exists),
        ("versions", identity.version().as_bytes(), version_exists),
    ] {
        assert_eq!(
            fixture.root.path().join(index).join(key(id)).exists(),
            exists
        );
    }
    let store = fixture.reopen().await;
    let proof = store.discard_owned_step(&intent).await.unwrap().unwrap();
    assert_eq!(proof.encoded_intent(), intent.encode().unwrap());
    store.check_identities(identity, true).unwrap();
    let restarted = fixture.reopen().await;
    let OwnedArtifactAdmission::ResumedSameOwner {
        artifact,
        phase: OwnedArtifactPhase::Fenced,
    } = restarted.create_owned(&intent).await.unwrap()
    else {
        panic!("a delayed create must find the tombstone");
    };
    assert!(restarted.append_owned(&artifact, 0, b"abcd").await.is_err());
    assert!(
        restarted
            .discard_owned_step(&intent)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn preparing_cleanup_retries_an_interrupted_tombstone_write() {
    let (fixture, intent) = interrupted_preparation(4).await;
    let store = fixture.reopen().await;
    // The two index writes succeed. The pending tombstone write fails its
    // sync before rename, so the durable state still says Preparing.
    store.fail_sync.store(5, Ordering::SeqCst);
    assert!(store.discard_owned_step(&intent).await.is_err());
    assert!(store.state(intent.identity()).unwrap().1.phase == Phase::Preparing);
    let pending = fixture.directory(intent.identity()).join("pending");
    let mut partial = std::fs::read(&pending).unwrap();
    assert!(State::decode(&partial).unwrap().phase == Phase::Discarded);
    partial.pop();
    std::fs::write(&pending, partial).unwrap();
    let proof = fixture
        .reopen()
        .await
        .discard_owned_step(&intent)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(proof.encoded_intent(), intent.encode().unwrap());
}

#[rstest]
#[case::payload_without_admission("00000000.block")]
#[case::manifest_without_admission("manifest")]
#[case::foreign_version_claim("foreign")]
#[case::version_without_attempt_claim("version_only")]
#[tokio::test]
async fn inconsistent_preparation_keeps_original_evidence(#[case] condition: &str) {
    let (fixture, intent) = interrupted_preparation(4).await;
    let identity = intent.identity();
    let (path, bytes) = match condition {
        "foreign" | "version_only" => {
            let bytes = if condition == "foreign" {
                encode(&fixture.identity()).unwrap()
            } else {
                encode(identity).unwrap()
            };
            (
                fixture
                    .root
                    .path()
                    .join("versions")
                    .join(key(identity.version().as_bytes())),
                bytes,
            )
        }
        name => (
            fixture.directory(identity).join(name),
            b"unexpected".to_vec(),
        ),
    };
    std::fs::write(&path, &bytes).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    let store = fixture.reopen().await;
    assert!(store.discard_owned_step(&intent).await.is_err());
    assert_eq!(std::fs::read(path).unwrap(), bytes);
    assert!(store.state(identity).unwrap().1.phase == Phase::Preparing);
    assert!(
        !fixture
            .root
            .path()
            .join("attempts")
            .join(key(identity.attempt().as_bytes()))
            .exists()
    );
}

#[rstest]
#[case::unexpected_pending_contents(false)]
#[case::pending_transition_missing_version_index(true)]
#[tokio::test]
async fn preparing_cleanup_requires_evidence_for_pending_state(#[case] missing_version: bool) {
    let (fixture, intent) = interrupted_preparation(8).await;
    let identity = intent.identity();
    let pending = fixture.directory(identity).join("pending");
    if missing_version {
        let version = fixture
            .root
            .path()
            .join("versions")
            .join(key(identity.version().as_bytes()));
        std::fs::remove_file(version).unwrap();
    } else {
        std::fs::write(&pending, b"unexpected").unwrap();
    }
    let before = std::fs::read(&pending).unwrap();
    let store = fixture.reopen().await;
    assert!(store.discard_owned_step(&intent).await.is_err());
    assert_eq!(std::fs::read(pending).unwrap(), before);
    assert!(store.state(identity).unwrap().1.phase == Phase::Preparing);
}

#[tokio::test]
async fn cleanup_receipt_waits_for_the_last_bounded_batch() {
    let fixture = Fixture::new().await;
    let limits = ArtifactLimits::builder()
        .block_bytes(4)
        .blocks(17)
        .artifact_bytes(68)
        .build()
        .unwrap();
    let intent =
        ArtifactCreationIntent::new(fixture.identity(), limits, [1; 16], [2; 16], [3; 32]).unwrap();
    let intent = fixture.store.bind_intent(intent).await.unwrap();
    let receipt = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
    for ordinal in 0..17 {
        fixture
            .store
            .append_owned(&receipt, ordinal, b"abcd")
            .await
            .unwrap();
    }
    assert!(
        fixture
            .store
            .discard_owned_step(&intent)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        fixture
            .directory(intent.identity())
            .join(block_key(16))
            .is_file()
    );
    let proof = fixture
        .reopen()
        .await
        .discard_owned_step(&intent)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(proof.encoded_intent(), intent.encode().unwrap());
    assert!(
        !fixture
            .directory(intent.identity())
            .join(block_key(16))
            .exists()
    );
}

#[tokio::test]
async fn registered_archive_reader_rejects_an_unknown_destination() {
    let fixture = Fixture::new().await;
    let root = fixture.root.path().canonicalize().unwrap();
    assert!(matches!(
        FilesystemArtifactStore::open_registered_destination(root, DestinationId::generate()).await,
        Err(ArtifactError::NotFound)
    ));
}

#[tokio::test]
async fn registered_archive_reader_does_not_initialize_an_empty_root() {
    let root = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let path = root.path().canonicalize().unwrap();
    assert!(
        FilesystemArtifactStore::open_registered_destination(&path, DestinationId::generate())
            .await
            .is_err()
    );
    assert_eq!(path.read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn registered_archive_reader_does_not_recreate_a_lost_lock() {
    let fixture = Fixture::new().await;
    let path = fixture.root.path().canonicalize().unwrap();
    let store =
        FilesystemArtifactStore::open_registered_destination(&path, fixture.destination.id())
            .await
            .unwrap();
    let lock = path.join("lock");
    std::fs::remove_file(&lock).unwrap();
    assert!(store.manifest(&fixture.identity()).await.is_err());
    assert!(!lock.exists());
}

#[tokio::test]
async fn cancel_unstarted_fences_delayed_create_after_reopen() {
    let fixture = Fixture::new().await;
    let intent = fixture
        .store
        .bind_intent(owned_intent(fixture.identity(), 1))
        .await
        .unwrap();
    assert!(matches!(
        fixture.store.resolve_owned(&intent).await.unwrap(),
        OwnedArtifactResolution::Pending
    ));
    let receipt = fixture
        .store
        .cancel_owned_step(&intent)
        .await
        .unwrap()
        .unwrap();
    let reopened = fixture.reopen().await;
    let OwnedArtifactAdmission::ResumedSameOwner {
        artifact,
        phase: OwnedArtifactPhase::Fenced,
    } = reopened.create_owned(&intent).await.unwrap()
    else {
        panic!("delayed create must encounter the committed fence");
    };
    assert!(reopened.append_owned(&artifact, 0, b"abcd").await.is_err());
    let recovered = reopened.discard_owned_step(&intent).await.unwrap().unwrap();
    assert_eq!(receipt.encoded_intent(), recovered.encoded_intent());
    assert_eq!(recovered.encoded_intent(), intent.encode().unwrap());
}

#[rstest]
#[tokio::test]
async fn cancel_unstarted_resumes_after_each_interrupted_sync(
    #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9)] fail_after: isize,
) {
    let fixture = Fixture::new().await;
    let intent = fixture
        .store
        .bind_intent(owned_intent(fixture.identity(), 1))
        .await
        .unwrap();
    fixture.store.fail_sync.store(fail_after, Ordering::SeqCst);
    assert!(fixture.store.cancel_owned_step(&intent).await.is_err());
    let reopened = fixture.reopen().await;
    let proof = reopened.cancel_owned_step(&intent).await.unwrap().unwrap();
    assert_eq!(proof.encoded_intent(), intent.encode().unwrap());
    assert!(matches!(
        reopened.resolve_owned(&intent).await.unwrap(),
        OwnedArtifactResolution::Established {
            phase: OwnedArtifactPhase::Fenced,
            ..
        }
    ));
}

#[rstest]
#[case::state_write("pending")]
#[case::payload("00000000.block")]
#[case::foreign_cancellation("cancel-foreign")]
#[case::attempt_index("attempts")]
#[case::version_index("versions")]
#[tokio::test]
async fn cancel_unstarted_preserves_unexplained_evidence(#[case] evidence: &str) {
    let fixture = Fixture::new().await;
    let intent = fixture
        .store
        .bind_intent(owned_intent(fixture.identity(), 1))
        .await
        .unwrap();
    let identity = intent.identity();
    let path = if matches!(evidence, "attempts" | "versions") {
        let bytes = if evidence == "attempts" {
            identity.attempt().as_bytes().to_owned()
        } else {
            identity.version().as_bytes().to_owned()
        };
        fixture.root.path().join(evidence).join(key(&bytes))
    } else {
        let directory = fixture.directory(identity);
        std::fs::create_dir(&directory).unwrap();
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        directory.join(evidence)
    };
    let bytes = encode(identity).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(fixture.store.cancel_owned_step(&intent).await.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert!(!fixture.directory(identity).join("state").exists());
}

#[tokio::test]
async fn cancel_unstarted_partial_marker_excludes_create_and_reaping() {
    let fixture = Fixture::new().await;
    let intent = fixture
        .store
        .bind_intent(owned_intent(fixture.identity(), 1))
        .await
        .unwrap();
    fixture.store.fail_sync.store(2, Ordering::SeqCst);
    assert!(fixture.store.cancel_owned_step(&intent).await.is_err());
    let (binding, _) = fixture.store.filesystem_binding(&intent, false).unwrap();
    let scratch = fixture
        .directory(intent.identity())
        .join(format!("cancel-{}", key(&binding.cleanup_commitment)));
    let mut partial = std::fs::read(&scratch).unwrap();
    partial.truncate(partial.len() / 2);
    std::fs::write(&scratch, &partial).unwrap();
    let reopened = fixture.reopen().await;
    assert!(reopened.create_owned(&intent).await.is_err());
    assert!(
        reopened
            .stage(intent.identity(), intent.limits())
            .await
            .is_err()
    );
    reopened.cleanup().await.unwrap();
    assert_eq!(std::fs::read(&scratch).unwrap(), partial);
    assert!(reopened.cancel_owned_step(&intent).await.unwrap().is_some());
}

#[rstest]
#[case::original("original", true)]
#[case::sealed("sealed", false)]
#[case::corrupt("corrupt", false)]
#[case::unexpected_block("extra", false)]
#[case::different_digest("digest", false)]
#[case::other_owner("owner", false)]
#[tokio::test]
async fn published_readback_requires_the_original_complete_stream(
    #[case] scenario: &str,
    #[case] valid: bool,
) {
    let fixture = Fixture::new().await;
    let intent = fixture
        .store
        .bind_intent(owned_intent(fixture.identity(), 1))
        .await
        .unwrap();
    let owner = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
    let mut builder = ManifestBuilder::new(intent.identity().clone(), limits());
    for (ordinal, block) in [b"abcd", b"efgh"].into_iter().enumerate() {
        builder.push(block).unwrap();
        fixture
            .store
            .append_owned(&owner, ordinal as u32, block)
            .await
            .unwrap();
    }
    let manifest = builder.finish().unwrap();
    fixture.store.seal_owned(&owner, &manifest).await.unwrap();
    let verified = verify(&owner.session(&fixture.store), &manifest)
        .await
        .unwrap();
    let mut reference = verified.reference();
    if scenario != "sealed" {
        fixture
            .store
            .publish_owned(&owner, &verified)
            .await
            .unwrap();
    }
    let directory = fixture.directory(intent.identity());
    match scenario {
        "corrupt" => std::fs::write(directory.join(block_key(1)), b"oops").unwrap(),
        "extra" => std::fs::write(directory.join(block_key(9)), b"extra").unwrap(),
        "digest" => reference = ArtifactReference::from_catalog(intent.identity().clone(), [9; 32]),
        _ => {}
    }
    let mut commitment = Sha256::digest(intent.encode().unwrap()).into();
    if scenario == "owner" {
        commitment = [9; 32];
    }
    let proof = fixture
        .reopen()
        .await
        .verify_retained_publication(&reference, commitment)
        .await;
    assert_eq!(proof.is_ok(), valid);
    if let Ok(proof) = proof {
        assert_eq!(proof.reference(), &reference);
        assert_eq!(proof.encoded_intent(), intent.encode().unwrap());
        assert_eq!(drain(&fixture.store, &reference).await, b"abcdefgh");
    }
}

async fn retirement_fixture(
    blocks: u32,
) -> (
    Fixture,
    ArtifactCreationIntent,
    OwnedArtifact,
    VerifiedArtifact,
) {
    let fixture = Fixture::new().await;
    let limits = ArtifactLimits::builder()
        .block_bytes(4)
        .blocks(blocks.max(1))
        .artifact_bytes(u64::from(blocks.max(1)) * 4)
        .build()
        .unwrap();
    let intent =
        ArtifactCreationIntent::new(fixture.identity(), limits, [1; 16], [2; 16], [3; 32]).unwrap();
    let intent = fixture.store.bind_intent(intent).await.unwrap();
    let owner = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
    let session = owner.session(&fixture.store);
    let mut writer = ArtifactWriter::new(&session, intent.identity().clone(), limits)
        .await
        .unwrap();
    for _ in 0..blocks {
        writer.write(b"abcd").await.unwrap();
    }
    let manifest = writer.seal().await.unwrap();
    let verified = verify(&fixture.store, &manifest).await.unwrap();
    fixture
        .store
        .publish_owned(&owner, &verified)
        .await
        .unwrap();
    (fixture, intent, owner, verified)
}

#[tokio::test]
async fn retained_retirement_recovers_the_published_owner_from_the_original_issuer() {
    let (fixture, intent, _, verified) = retirement_fixture(17).await;
    let reference = verified.reference();
    let digest = Sha256::digest(intent.encode().unwrap()).into();
    let operation = [9; 16];
    let reopened = fixture.reopen().await;
    let expected = reopened
        .retained_retirement_commitment(&reference, digest, operation)
        .await
        .unwrap();
    let other = reopened
        .retained_retirement_commitment(&reference, digest, [8; 16])
        .await
        .unwrap();
    assert_ne!(expected, other);
    assert!(
        reopened
            .retire_retained_step(&reference, [1; 32], operation)
            .await
            .is_err()
    );
    assert_eq!(drain(&reopened, &reference).await, b"abcd".repeat(17));
    assert!(
        reopened
            .retire_retained_step(&reference, digest, operation)
            .await
            .unwrap()
            .is_none()
    );
    let restarted = fixture.reopen().await;
    assert!(
        restarted
            .retire_retained_step(&reference, digest, [8; 16])
            .await
            .is_err()
    );
    let receipt = restarted
        .retire_retained_step(&reference, digest, operation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.reference(), &reference);
    assert_eq!(receipt.intent_digest(), &digest);
    assert_eq!(receipt.operation(), &operation);
    assert_eq!(
        <[u8; 32]>::from(Sha256::digest(receipt.issuer_response())),
        expected
    );
}

#[tokio::test]
async fn retirement_readback_requires_the_original_empty_tombstone_and_never_advances_cleanup() {
    let (fixture, intent, owner, published) = retirement_fixture(17).await;
    let reference = published.reference();
    let digest = Sha256::digest(intent.encode().unwrap()).into();
    let operation = [7; 16];
    let store = &fixture.store;
    let verify = || store.verify_retained_retirement(&reference, digest, operation);
    assert!(verify().await.is_err());
    assert!(store.published_manifest(&reference).await.is_ok());

    assert!(
        store
            .retire_published_step(&owner, &reference, operation)
            .await
            .unwrap()
            .is_none()
    );
    let directory = fixture.directory(intent.identity());
    assert!(verify().await.is_err());
    assert!(directory.join(block_key(16)).exists());

    let removed = store
        .retire_published_step(&owner, &reference, operation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        verify().await.unwrap().issuer_response(),
        removed.issuer_response()
    );
    assert!(
        store
            .verify_retained_retirement(&reference, digest, [8; 16])
            .await
            .is_err()
    );
    assert!(
        store
            .verify_retained_retirement(&reference, [3; 32], operation)
            .await
            .is_err()
    );

    std::fs::write(directory.join(block_key(16)), b"restored").unwrap();
    assert!(verify().await.is_err());
    assert_eq!(
        std::fs::read(directory.join(block_key(16))).unwrap(),
        b"restored"
    );
}

#[tokio::test]
async fn published_retirement_resumes_the_original_operation_and_drains_bounded_blocks() {
    let (fixture, intent, owner, verified) = retirement_fixture(17).await;
    let reference = verified.reference();
    let op = [7; 16];
    let sentinel_manifest = fixture.sealed(b"live").await;
    let sentinel = verify_and_publish(&fixture.store, &sentinel_manifest)
        .await
        .unwrap();
    assert!(
        fixture
            .store
            .retire_published_step(&owner, &reference, op)
            .await
            .unwrap()
            .is_none()
    );
    let directory = fixture.directory(intent.identity());
    assert!(!directory.join(block_key(15)).exists());
    assert!(directory.join(block_key(16)).exists());

    let reopened = fixture.reopen().await;
    let OwnedArtifactResolution::Established {
        artifact,
        phase: OwnedArtifactPhase::Fenced,
    } = reopened.resolve_owned(&intent).await.unwrap()
    else {
        panic!("retiring producer must remain fenced");
    };
    assert!(
        reopened
            .retire_published_step(&artifact, &reference, [8; 16])
            .await
            .is_err()
    );
    assert!(directory.join(block_key(16)).exists());
    assert!(reopened.block(intent.identity(), 16).await.is_err());
    assert!(reopened.publish_owned(&artifact, &verified).await.is_err());
    assert!(reopened.abort_owned(&artifact).await.is_err());
    assert!(reopened.discard_owned_step(&intent).await.is_err());
    assert_eq!(reopened.cleanup().await.unwrap(), 0);
    assert!(directory.join(block_key(16)).exists());

    let proof = reopened
        .retire_published_step(&artifact, &reference, op)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(proof.reference(), &reference);
    assert_eq!(proof.operation(), &op);
    assert_eq!(
        proof.intent_digest(),
        &<[u8; 32]>::from(Sha256::digest(intent.encode().unwrap()))
    );
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 1);
    assert!(directory.join("state").is_file());
    let retry = fixture.reopen().await;
    assert!(
        retry
            .retire_published_step(&artifact, &reference, op)
            .await
            .unwrap()
            .is_some()
    );
    assert!(retry.discard_owned_step(&intent).await.is_err());
    assert_eq!(drain(&retry, &sentinel).await, b"live");
}

#[rstest]
#[case::empty(0)]
#[case::single(1)]
#[case::full_batch(16)]
#[tokio::test]
async fn published_retirement_finishes_only_after_removing_the_manifest(#[case] blocks: u32) {
    let (fixture, intent, owner, proof) = retirement_fixture(blocks).await;
    let reference = proof.reference();
    assert!(
        fixture
            .store
            .retire_published_step(&owner, &reference, [8; 16])
            .await
            .unwrap()
            .is_some()
    );
    let directory = fixture.directory(intent.identity());
    assert_eq!(std::fs::read_dir(directory).unwrap().count(), 1);
    assert!(fixture.store.published_manifest(&reference).await.is_err());
}

#[rstest]
#[case::different_manifest(true, false)]
#[case::empty_operation(false, true)]
#[case::other_owner(false, false)]
#[tokio::test]
async fn published_retirement_rejects_mismatches_before_fencing_the_source(
    #[case] wrong_digest: bool,
    #[case] empty_op: bool,
) {
    let (fixture, intent, owner, proof) = retirement_fixture(1).await;
    let other = fixture
        .store
        .bind_intent(owned_intent(fixture.identity(), 2))
        .await
        .unwrap();
    let other_owner = owned_receipt(fixture.store.create_owned(&other).await.unwrap());
    let original = proof.reference();
    let expected = if wrong_digest {
        ArtifactReference::from_catalog(intent.identity().clone(), [0; 32])
    } else {
        original.clone()
    };
    let selected_owner = if wrong_digest || empty_op {
        &owner
    } else {
        &other_owner
    };
    assert!(
        fixture
            .store
            .retire_published_step(
                selected_owner,
                &expected,
                if empty_op { [0; 16] } else { [1; 16] }
            )
            .await
            .is_err()
    );
    assert_eq!(drain(&fixture.reopen().await, &original).await, b"abcd");
}

#[rstest]
#[case::fence_file(1)]
#[case::fence_directory(2)]
#[case::removed_block_directory(3)]
#[case::cursor_file(4)]
#[case::cursor_directory(5)]
#[case::manifest_directory(6)]
#[case::tombstone_file(7)]
#[case::tombstone_directory(8)]
#[case::receipt_directory(9)]
#[tokio::test]
async fn published_retirement_recovers_interrupted_syncs(#[case] sync: isize) {
    let (fixture, _, owner, proof) = retirement_fixture(1).await;
    let reference = proof.reference();
    fixture.store.fail_sync.store(sync, Ordering::SeqCst);
    assert!(
        fixture
            .store
            .retire_published_step(&owner, &reference, [2; 16])
            .await
            .is_err()
    );
    let recovered = fixture.reopen().await;
    let receipt = recovered
        .retire_published_step(&owner, &reference, [2; 16])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.reference(), &reference);
    assert_eq!(
        std::fs::read_dir(fixture.directory(reference.identity()))
            .unwrap()
            .count(),
        1
    );
}

#[rstest]
#[case::foreign_bytes(false)]
#[case::changed_block(true)]
#[tokio::test]
async fn published_retirement_preserves_unrecognized_content_and_withholds_receipt(
    #[case] tamper_block: bool,
) {
    let (fixture, intent, owner, proof) = retirement_fixture(1).await;
    let name = if tamper_block {
        block_key(0)
    } else {
        "unexpected".into()
    };
    let path = fixture.directory(intent.identity()).join(name);
    std::fs::write(&path, b"oops").unwrap();
    assert!(
        fixture
            .store
            .retire_published_step(&owner, &proof.reference(), [1; 16])
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(path).unwrap(), b"oops");
}

#[tokio::test]
async fn published_retirement_rechecks_physical_absence_after_a_receipt() {
    let (fixture, intent, owner, proof) = retirement_fixture(1).await;
    let reference = proof.reference();
    assert!(
        fixture
            .store
            .retire_published_step(&owner, &reference, [1; 16])
            .await
            .unwrap()
            .is_some()
    );
    let path = fixture.directory(intent.identity()).join(block_key(0));
    std::fs::write(&path, b"restored").unwrap();
    assert!(
        fixture
            .reopen()
            .await
            .retire_published_step(&owner, &reference, [1; 16])
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(path).unwrap(), b"restored");
}

#[tokio::test]
async fn concurrent_published_retirements_bind_only_the_first_operation() {
    let (fixture, _, owner, proof) = retirement_fixture(17).await;
    let reference = proof.reference();
    let second = fixture.reopen().await;
    let (left, right) = tokio::join!(
        fixture
            .store
            .retire_published_step(&owner, &reference, [5; 16]),
        second.retire_published_step(&owner, &reference, [6; 16]),
    );
    let op = match (left, right) {
        (Ok(None), Err(ArtifactError::Conflict(_))) => [5; 16],
        (Err(ArtifactError::Conflict(_)), Ok(None)) => [6; 16],
        _ => panic!("one operation must fence the published source"),
    };
    assert!(
        second
            .retire_published_step(&owner, &reference, op)
            .await
            .unwrap()
            .is_some()
    );
}

#[rstest]
#[case::attempt("attempts")]
#[case::object_version("versions")]
#[tokio::test]
async fn published_retirement_requires_both_original_reservations(#[case] kind: &str) {
    let (fixture, intent, owner, verified) = retirement_fixture(1).await;
    let id = intent.identity();
    let name = if kind == "attempts" {
        key(id.attempt().as_bytes())
    } else {
        key(id.version().as_bytes())
    };
    std::fs::remove_file(fixture.root.path().join(kind).join(name)).unwrap();
    assert!(
        fixture
            .store
            .retire_published_step(&owner, &verified.reference(), [1; 16])
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read(fixture.directory(id).join(block_key(0))).unwrap(),
        b"abcd"
    );
}

#[tokio::test]
async fn published_retirement_requires_the_bound_filesystem_issuer() {
    let fixture = Fixture::new().await;
    let (intent, owner, manifest) = owned_sealed(&fixture).await;
    let verified = verify(&fixture.store, &manifest).await.unwrap();
    let reference = fixture
        .store
        .publish_owned(&owner, &verified)
        .await
        .unwrap();
    assert!(
        fixture
            .store
            .retire_published_step(&owner, &reference, [1; 16])
            .await
            .is_err()
    );
    assert_eq!(drain(&fixture.store, &reference).await, b"abcd");
    assert!(
        fixture
            .directory(intent.identity())
            .join("manifest")
            .is_file()
    );
}

#[tokio::test]
async fn published_retirement_preserves_the_uncommitted_source() {
    let fixture = Fixture::new().await;
    let intent = fixture
        .store
        .bind_intent(owned_intent(fixture.identity(), 1))
        .await
        .unwrap();
    let owner = owned_receipt(fixture.store.create_owned(&intent).await.unwrap());
    let session = owner.session(&fixture.store);
    let mut writer = ArtifactWriter::new(&session, intent.identity().clone(), intent.limits())
        .await
        .unwrap();
    writer.write(b"live").await.unwrap();
    let manifest = writer.seal().await.unwrap();
    let proof = verify(&fixture.store, &manifest).await.unwrap();
    assert!(
        fixture
            .store
            .retire_published_step(&owner, &proof.reference(), [2; 16])
            .await
            .is_err()
    );
    let reference = fixture.store.publish_owned(&owner, &proof).await.unwrap();
    assert_eq!(drain(&fixture.store, &reference).await, b"live");
}

#[tokio::test]
async fn original_retirement_can_be_reapplied_after_restoring_an_older_published_image() {
    let (fixture, intent, owner, verified) = retirement_fixture(1).await;
    let directory = fixture.directory(intent.identity());
    let original = ["state".to_owned(), "manifest".to_owned(), block_key(0)]
        .map(|name| (name.clone(), std::fs::read(directory.join(name)).unwrap()));
    let reference = verified.reference();
    let first = fixture
        .store
        .retire_published_step(&owner, &reference, [3; 16])
        .await
        .unwrap()
        .unwrap();
    for (name, bytes) in original {
        let path = directory.join(name);
        std::fs::write(&path, bytes).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let reopened = fixture.reopen().await;
    assert_eq!(drain(&reopened, &reference).await, b"abcd");
    let repeated = reopened
        .retire_published_step(&owner, &reference, [3; 16])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.intent_digest(), repeated.intent_digest());
    assert_eq!(first.reference(), repeated.reference());
    assert_eq!(first.operation(), repeated.operation());
    assert_eq!(std::fs::read_dir(directory).unwrap().count(), 1);
}
