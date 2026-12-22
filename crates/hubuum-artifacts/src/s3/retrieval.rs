use std::time::SystemTime;

use aws_sdk_s3::config::{Builder, retry::RetryConfig};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::operation::head_object::HeadObjectOutput;
use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use aws_sdk_s3::types::{GlacierJobParameters, RestoreRequest, StorageClass, Tier};
use hubuum_storage_core::{
    HistoryArchiveDispatchReceipt, HistoryArchiveRetrievalAttempt, HistoryArchiveRetrievalBlock,
    HistoryArchiveRetrievalObservation, HistoryArchiveRetrievalPlan, HistoryArchiveRetrievalPoll,
    HistoryArchiveRetrievalSource,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{Block, MAX_BLOCKS, S3ArtifactStore, boundary, bounded_version, require_version};
use crate::{ArtifactError, ArtifactReference, ArtifactResult};

/// Metadata observed on one exact object version. Only a verified data read
/// establishes that a consumer can receive the block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum S3BlockAvailability {
    DirectlyReadable,
    Archived,
    Restoring,
    TemporarilyReadable { until: SystemTime },
    ExpiredTemporary { until: SystemTime },
}

impl From<S3BlockAvailability> for HistoryArchiveRetrievalObservation {
    fn from(value: S3BlockAvailability) -> Self {
        match value {
            S3BlockAvailability::Archived => Self::Archived,
            S3BlockAvailability::Restoring => Self::Restoring,
            S3BlockAvailability::DirectlyReadable => Self::Direct,
            S3BlockAvailability::TemporarilyReadable { until }
            | S3BlockAvailability::ExpiredTemporary { until } => Self::Temporary {
                until: until.into(),
            },
        }
    }
}

/// One dispatch grant has been consumed. Only a new exact-version observation
/// can resolve an ambiguous provider outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum S3RestoreOutcome {
    Observed(S3BlockAvailability),
    NeedsObservation,
}

/// One publication lookup can resolve every block in a segment.
pub struct S3PublishedRetrieval<'a> {
    store: &'a S3ArtifactStore,
    source: HistoryArchiveRetrievalSource,
    blocks: Vec<Block>,
}

/// Binds provider operations to the key and exact version recorded at admission.
pub struct S3PublishedBlock<'a> {
    store: &'a S3ArtifactStore,
    source: &'a HistoryArchiveRetrievalSource,
    ordinal: u32,
    block: &'a Block,
}

/// Private storage representation of one exact provider binding. Reopen it
/// against the independently retained catalog reference before provider I/O.
pub struct S3RetrievalTicket(StoredTicket);

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct StoredTicket {
    format: u8,
    reference: ArtifactReference,
    ordinal: u32,
    key: String,
    object_version: String,
}

impl S3RetrievalTicket {
    pub fn encode(&self) -> ArtifactResult<Vec<u8>> {
        serde_json::to_vec(&self.0)
            .map_err(|_| ArtifactError::Invalid("Cannot encode S3 retrieval ticket".into()))
    }

    pub fn decode(bytes: &[u8]) -> ArtifactResult<Self> {
        let invalid = || ArtifactError::Corrupt("Invalid stored S3 retrieval ticket".into());
        // A 1,024-byte opaque provider version can expand sixfold in JSON.
        if bytes.len() > 8192 {
            return Err(invalid());
        }
        let ticket: StoredTicket = serde_json::from_slice(bytes).map_err(|_| invalid())?;
        if ticket.format != 1
            || ticket.ordinal >= MAX_BLOCKS
            || ticket.key.len() > 1024
            || bounded_version(Some(&ticket.object_version)).is_err()
        {
            return Err(invalid());
        }
        Ok(Self(ticket))
    }
}

#[async_trait::async_trait]
impl crate::ArchiveRetrievalProvider for S3ArtifactStore {
    async fn plan(
        &self,
        reference: &ArtifactReference,
    ) -> ArtifactResult<HistoryArchiveRetrievalPlan> {
        self.require_glacier_endpoint()?;
        let published = self.published_retrieval(reference).await?;
        HistoryArchiveRetrievalPlan::from_manifest(&published.source, |ordinal| {
            let block = published
                .blocks
                .get(ordinal as usize)
                .ok_or_else(|| ArtifactError::Corrupt("Published S3 block is missing".into()))?;
            published.bind(ordinal, block).reservation()
        })
    }

    async fn dispatch(
        &self,
        reference: &ArtifactReference,
        attempts: Vec<HistoryArchiveRetrievalAttempt>,
    ) -> ArtifactResult<Vec<HistoryArchiveDispatchReceipt>> {
        self.require_glacier_endpoint()?;
        let publication = self.published_retrieval(reference).await?;
        let mut confirmed = Vec::new();
        for attempt in attempts {
            let outcome = async {
                let ticket = S3RetrievalTicket::decode(attempt.block().ticket())?;
                publication
                    .resume(&ticket)?
                    .observe_or_request(&attempt)
                    .await
            }
            .await;
            if let Ok(S3RestoreOutcome::Observed(observed)) = outcome {
                let receipt = attempt.confirm_dispatch(observed.into()).map_err(|_| {
                    ArtifactError::Corrupt("Invalid archive dispatch receipt".into())
                })?;
                confirmed.push(receipt);
            }
        }
        Ok(confirmed)
    }

    async fn observe(
        &self,
        poll: &HistoryArchiveRetrievalPoll,
    ) -> ArtifactResult<HistoryArchiveRetrievalObservation> {
        self.observe_retrieval_poll(poll).await
    }
}

impl S3ArtifactStore {
    fn require_glacier_endpoint(&self) -> ArtifactResult<()> {
        if self.config.endpoint.is_some() {
            return Err(ArtifactError::Invalid(
                "AWS Glacier retrieval requires the AWS service endpoint".into(),
            ));
        }
        Ok(())
    }

    /// Reconcile an existing intent after restart using read-only operations.
    /// Reopen the publication before asking the provider about the saved version.
    pub async fn observe_retrieval_poll(
        &self,
        poll: &HistoryArchiveRetrievalPoll,
    ) -> ArtifactResult<HistoryArchiveRetrievalObservation> {
        self.require_glacier_endpoint()?;
        let ticket = S3RetrievalTicket::decode(poll.ticket())?;
        let publication = self.published_retrieval(poll.reference()).await?;
        let block = publication.resume(&ticket)?;
        if !poll.matches(&block.reservation()?) {
            return Err(ArtifactError::Conflict(
                "Stored retrieval poll differs from the published block".into(),
            ));
        }
        Ok(block.observe().await?.into())
    }

    pub async fn published_retrieval(
        &self,
        reference: &ArtifactReference,
    ) -> ArtifactResult<S3PublishedRetrieval<'_>> {
        let (state, _) = self.load(reference.identity()).await?;
        let source = state.published_manifest(reference)?;
        let prefix = self.data_prefix(reference.identity());
        if state.blocks.iter().any(|block| {
            !block.key.strip_prefix(&prefix).is_some_and(|suffix| {
                Uuid::parse_str(suffix).is_ok_and(|id| id.hyphenated().to_string() == suffix)
            })
        }) {
            return Err(ArtifactError::Corrupt(
                "S3 block belongs to a different publication".into(),
            ));
        }
        Ok(S3PublishedRetrieval {
            store: self,
            source,
            blocks: state.blocks,
        })
    }
}

impl S3PublishedRetrieval<'_> {
    fn bind<'a>(&'a self, ordinal: u32, block: &'a Block) -> S3PublishedBlock<'a> {
        S3PublishedBlock {
            store: self.store,
            source: &self.source,
            ordinal,
            block,
        }
    }

    pub fn blocks(&self) -> impl ExactSizeIterator<Item = S3PublishedBlock<'_>> {
        self.blocks
            .iter()
            .enumerate()
            .map(|(ordinal, block)| self.bind(ordinal as u32, block))
    }

    pub fn resume(&self, ticket: &S3RetrievalTicket) -> ArtifactResult<S3PublishedBlock<'_>> {
        let ticket = &ticket.0;
        let block = self
            .blocks
            .get(ticket.ordinal as usize)
            .filter(|block| {
                self.source.reference() == &ticket.reference
                    && block.key == ticket.key
                    && block.version == ticket.object_version
            })
            .ok_or_else(|| {
                ArtifactError::Conflict(
                    "Stored S3 retrieval ticket differs from the current publication".into(),
                )
            })?;
        Ok(self.bind(ticket.ordinal, block))
    }
}

impl S3PublishedBlock<'_> {
    /// Persist the exact provider ticket before any asynchronous retrieval is issued.
    pub fn reservation(&self) -> ArtifactResult<HistoryArchiveRetrievalBlock> {
        self.source
            .block(
                self.ordinal,
                self.physical_identity(),
                self.ticket().encode()?,
            )
            .map_err(|_| ArtifactError::Corrupt("Invalid published S3 retrieval binding".into()))
    }

    pub fn ticket(&self) -> S3RetrievalTicket {
        S3RetrievalTicket(StoredTicket {
            format: 1,
            reference: self.source.reference().clone(),
            ordinal: self.ordinal,
            key: self.block.key.clone(),
            object_version: self.block.version.clone(),
        })
    }
    /// Stable across reconnects and credential rotation. Consumers sharing this
    /// physical version can account for it without exposing provider identifiers.
    pub fn physical_identity(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"hubuum-s3-block-v1\0");
        hash.update(self.source.reference().identity().destination().as_bytes());
        for value in [&self.block.key, &self.block.version] {
            hash.update((value.len() as u32).to_be_bytes());
            hash.update(value.as_bytes());
        }
        hash.finalize().into()
    }

    pub fn byte_size(&self) -> u32 {
        self.block.bytes
    }

    pub async fn observe(&self) -> ArtifactResult<S3BlockAvailability> {
        let head = self
            .store
            .client
            .head_object()
            .bucket(&self.store.config.bucket)
            .key(&self.block.key)
            .version_id(&self.block.version)
            .send()
            .await
            .map_err(boundary)?;
        availability(self.block, &head, SystemTime::now())
    }

    pub async fn read_verified(&self) -> ArtifactResult<Vec<u8>> {
        let (bytes, _) = self
            .store
            .get_bytes(
                &self.block.key,
                Some(&self.block.version),
                self.byte_size() as usize,
            )
            .await?;
        self.source.manifest().verify_block(self.ordinal, &bytes)?;
        Ok(bytes)
    }

    /// Exercise the candidate AWS Glacier Flexible Retrieval profile. Production
    /// configuration keeps this profile disabled until live qualification.
    /// Consume the original dispatch grant even when the reply is lost.
    pub async fn request_glacier_restore(
        &self,
        attempt: HistoryArchiveRetrievalAttempt,
    ) -> ArtifactResult<S3RestoreOutcome> {
        self.observe_or_request(&attempt).await
    }

    async fn observe_or_request(
        &self,
        attempt: &HistoryArchiveRetrievalAttempt,
    ) -> ArtifactResult<S3RestoreOutcome> {
        self.store.require_glacier_endpoint()?;
        if !attempt.matches(&self.reservation()?) {
            return Err(ArtifactError::Conflict(
                "S3 block differs from the committed retrieval intent".into(),
            ));
        }
        let observed = self.observe().await?;
        if !matches!(
            observed,
            S3BlockAvailability::Archived | S3BlockAvailability::ExpiredTemporary { .. }
        ) {
            return Ok(S3RestoreOutcome::Observed(observed));
        }
        let standard = GlacierJobParameters::builder()
            .tier(Tier::Standard)
            .build()
            .map_err(|_| ArtifactError::Invalid("Invalid Glacier retrieval tier".into()))?;
        let request = RestoreRequest::builder()
            .days(2)
            .glacier_job_parameters(standard)
            .build();
        let response = self
            .store
            .client
            .restore_object()
            .bucket(&self.store.config.bucket)
            .key(&self.block.key)
            .version_id(&self.block.version)
            .restore_request(request)
            .customize()
            .config_override(Builder::new().retry_config(RetryConfig::disabled()))
            .send()
            .await;
        if let Err(error) = response {
            let status = error
                .raw_response()
                .map(|response| response.status().as_u16());
            if status.is_none_or(|status| status < 400 || status == 408 || status >= 500) {
                return Ok(S3RestoreOutcome::NeedsObservation);
            }
            if status != Some(409)
                || error.as_service_error().and_then(|error| error.code())
                    != Some("RestoreAlreadyInProgress")
            {
                return Err(boundary(error));
            }
        }
        // A new request, an existing restore and an already-readable copy
        // have different meanings. Only HEAD supplies a temporary deadline.
        self.observe().await.map(S3RestoreOutcome::Observed)
    }
}

fn availability(
    block: &Block,
    head: &HeadObjectOutput,
    now: SystemTime,
) -> ArtifactResult<S3BlockAvailability> {
    if head.delete_marker() == Some(true) {
        return Err(ArtifactError::NotFound);
    }
    require_version(&block.version, head.version_id())?;
    if head.content_length() != Some(i64::from(block.bytes)) {
        return Err(ArtifactError::Corrupt(
            "S3 block length differs from the manifest".into(),
        ));
    }
    let invalid = || ArtifactError::Corrupt("Invalid S3 restore observation".into());
    if head.archive_status().is_some() {
        return Err(ArtifactError::Invalid(
            "Unsupported S3 archive storage profile".into(),
        ));
    }
    match (head.storage_class(), head.restore()) {
        (None | Some(StorageClass::Standard), None) => Ok(S3BlockAvailability::DirectlyReadable),
        (Some(StorageClass::Glacier), None) => Ok(S3BlockAvailability::Archived),
        (Some(StorageClass::Glacier), Some("ongoing-request=\"true\"")) => {
            Ok(S3BlockAvailability::Restoring)
        }
        (Some(StorageClass::Glacier), Some(header)) => {
            let (status, expiry) = header.split_once(',').ok_or_else(invalid)?;
            if status.trim() != "ongoing-request=\"false\"" {
                return Err(invalid());
            }
            let date = expiry
                .trim()
                .strip_prefix("expiry-date=\"")
                .and_then(|value| value.strip_suffix('"'))
                .ok_or_else(invalid)?;
            let until = DateTime::from_str(date, DateTimeFormat::HttpDate)
                .ok()
                .and_then(|date| SystemTime::try_from(date).ok())
                .ok_or_else(invalid)?;
            if now < until {
                Ok(S3BlockAvailability::TemporarilyReadable { until })
            } else {
                Ok(S3BlockAvailability::ExpiredTemporary { until })
            }
        }
        (None | Some(StorageClass::Standard), Some(_)) => Err(invalid()),
        _ => Err(ArtifactError::Invalid(
            "Unsupported S3 archive storage profile".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use rstest::rstest;

    use super::*;

    const READY: &str = "ongoing-request=\"false\", expiry-date=\"Sat, 03 Jan 1970 00:00:00 GMT\"";

    fn recorded() -> Block {
        Block {
            key: "private-key".into(),
            version: "recorded".into(),
            bytes: 3,
            sha256: [0; 32],
        }
    }

    #[rstest]
    #[case::direct(None, None, 0, S3BlockAvailability::DirectlyReadable)]
    #[case::explicit_standard(
        Some(StorageClass::Standard),
        None,
        0,
        S3BlockAvailability::DirectlyReadable
    )]
    #[case::archived(Some(StorageClass::Glacier), None, 0, S3BlockAvailability::Archived)]
    #[case::pending(
        Some(StorageClass::Glacier),
        Some("ongoing-request=\"true\""),
        0,
        S3BlockAvailability::Restoring
    )]
    #[case::next_day(Some(StorageClass::Glacier), Some(READY), 86_401, S3BlockAvailability::TemporarilyReadable { until: UNIX_EPOCH + Duration::from_secs(172_800) })]
    #[case::deadline(
        Some(StorageClass::Glacier),
        Some(READY),
        172_800,
        S3BlockAvailability::ExpiredTemporary { until: UNIX_EPOCH + Duration::from_secs(172_800) }
    )]
    fn observes_availability_on_the_provider_clock(
        #[case] class: Option<StorageClass>,
        #[case] header: Option<&str>,
        #[case] seconds: u64,
        #[case] expected: S3BlockAvailability,
    ) {
        let head = HeadObjectOutput::builder()
            .version_id("recorded")
            .content_length(3)
            .set_storage_class(class)
            .set_restore(header.map(str::to_owned))
            .build();
        assert_eq!(
            availability(
                &recorded(),
                &head,
                UNIX_EPOCH + Duration::from_secs(seconds)
            )
            .unwrap(),
            expected
        );
    }

    #[rstest]
    #[case::different_version("newer", 3, StorageClass::Glacier, Some(READY))]
    #[case::wrong_size("recorded", 4, StorageClass::Glacier, Some(READY))]
    #[case::wrong_profile("recorded", 3, StorageClass::DeepArchive, None)]
    #[case::warm_with_restore("recorded", 3, StorageClass::Standard, Some(READY))]
    #[case::missing_deadline(
        "recorded",
        3,
        StorageClass::Glacier,
        Some("ongoing-request=\"false\"")
    )]
    #[case::invalid_deadline(
        "recorded",
        3,
        StorageClass::Glacier,
        Some("ongoing-request=\"false\", expiry-date=\"tomorrow\"")
    )]
    #[case::pending_with_deadline(
        "recorded",
        3,
        StorageClass::Glacier,
        Some("ongoing-request=\"true\", expiry-date=\"Sat, 03 Jan 1970 00:00:00 GMT\"")
    )]
    fn rejects_unbound_or_unqualified_observations(
        #[case] version: &str,
        #[case] length: i64,
        #[case] class: StorageClass,
        #[case] header: Option<&str>,
    ) {
        let head = HeadObjectOutput::builder()
            .version_id(version)
            .content_length(length)
            .storage_class(class)
            .set_restore(header.map(str::to_owned))
            .build();
        assert!(availability(&recorded(), &head, UNIX_EPOCH).is_err());
    }
}
