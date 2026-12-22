use super::*;
use S3RestoreOutcome::Observed;
use hubuum_storage_core::{
    HistoryArchiveRetrievalAdmission, HistoryArchiveRetrievalAttempt, HistoryArchiveRetrievalBlock,
};
use serde_json::{Value, json};
use std::{fs, path::PathBuf};

struct Provider {
    store: S3ArtifactStore,
    reference: ArtifactReference,
    state: String,
    block: Block,
    directory: PathBuf,
}

impl Provider {
    fn transport(config: &S3Config) -> Client {
        S3Config::builder(config.destination.clone())
            .bucket(&config.bucket)
            .region("us-east-1")
            .credentials("hubuum-fixture", "hubuum-fixture-secret", None)
            .endpoint(std::env::var("HUBUUM_TEST_S3_RETRIEVAL_ENDPOINT").unwrap())
            .private_ca_pem(fs::read(std::env::var("HUBUUM_TEST_S3_CA").unwrap()).unwrap())
            .build()
            .unwrap()
            .client()
            .unwrap()
    }

    async fn new() -> Self {
        let mut store = fixture().await;
        let manifest = sealed(&store, b"original").await;
        let reference = verify_and_publish(&store, &manifest).await.unwrap();
        let (state, _) = store.load(reference.identity()).await.unwrap();
        let bucket = &store.config.bucket;
        let directory =
            PathBuf::from(std::env::var("HUBUUM_TEST_S3_CONTROL").unwrap()).join(bucket);
        fs::create_dir(&directory).unwrap();
        // Transport terminates at the local TLS fixture. Keep the service-endpoint
        // selection separate so custom-endpoint rejection is also exercised.
        let service = S3Config::builder(store.destination().clone())
            .bucket(bucket)
            .region("us-east-1")
            .credentials("hubuum-fixture", "hubuum-fixture-secret", None)
            .build()
            .unwrap();
        store.client = Self::transport(&service);
        store.config = Arc::new(service);
        Self {
            store,
            reference,
            directory,
            state: serde_json::to_string(&state).unwrap(),
            block: state.blocks.into_iter().next().unwrap(),
        }
    }

    fn control(&self) -> Value {
        json!({"headers":{"ETag":"\"state\""}, "body":self.state})
    }

    fn head(&self, class: &str, restore: Option<&str>) -> Value {
        let mut headers = json!({"Content-Length": self.block.bytes, "x-amz-version-id": self.block.version, "x-amz-storage-class":class});
        if let Some(header) = restore {
            headers["x-amz-restore"] = json!(header);
        }
        json!({"headers":headers})
    }

    fn script(&self, mut replies: Vec<Value>) {
        replies.insert(0, self.control());
        fs::write(
            self.directory.join("responses.json"),
            serde_json::to_vec(&replies).unwrap(),
        )
        .unwrap();
    }

    fn requests(&self) -> Vec<Value> {
        fs::read_to_string(self.directory.join("requests.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    async fn published(&self) -> S3PublishedRetrieval<'_> {
        self.store
            .published_retrieval(&self.reference)
            .await
            .unwrap()
    }
}

fn grant(block: &HistoryArchiveRetrievalBlock) -> HistoryArchiveRetrievalAttempt {
    let HistoryArchiveRetrievalAdmission::New(grant) =
        HistoryArchiveRetrievalAdmission::from_committed(Uuid::new_v4(), block, true).unwrap()
    else {
        unreachable!()
    };
    grant
}

const PENDING: &str = "ongoing-request=\"true\"";
const TEMPORARY: &str = "ongoing-request=\"false\", expiry-date=\"Mon, 05 Jan 2099 00:00:00 GMT\"";

#[rstest]
#[case::accepted(202, "", PENDING)]
#[case::already_pending(409, "<Error><Code>RestoreAlreadyInProgress</Code></Error>", PENDING)]
#[case::already_ready(200, "", TEMPORARY)]
#[tokio::test]
#[ignore = "requires pinned TLS S3 and scripted retrieval fixtures"]
async fn dispatch_reconciles_the_exact_version(
    #[case] status: u16,
    #[case] response: &str,
    #[case] restore: &str,
) {
    let provider = Provider::new().await;
    provider.script(vec![
        provider.head("GLACIER", None),
        json!({"status":status, "body":response}),
        provider.head("GLACIER", Some(restore)),
    ]);
    let publication = provider.published().await;
    let block = publication.blocks().next().unwrap();
    let observed = block
        .request_glacier_restore(grant(&block.reservation().unwrap()))
        .await
        .unwrap();
    if restore == PENDING {
        assert_eq!(observed, Observed(S3BlockAvailability::Restoring));
    } else {
        assert!(matches!(
            observed,
            Observed(S3BlockAvailability::TemporarilyReadable { .. })
        ));
    }
    let requests = provider.requests();
    let methods: Vec<_> = requests
        .iter()
        .map(|request| request["method"].as_str().unwrap())
        .collect();
    assert_eq!(methods, ["GET", "HEAD", "POST", "HEAD"]);
    for request in &requests[1..] {
        assert_eq!(request["signed"], true);
        assert_eq!(request["key"], provider.block.key);
        assert_eq!(
            request["query"]["versionId"],
            json!([provider.block.version])
        );
    }
    let submitted = &requests[2];
    assert_eq!(submitted["query"]["restore"], json!([""]));
    let body = submitted["body"].as_str().unwrap();
    assert!(body.contains("<Days>2</Days>"));
    assert!(body.contains("<GlacierJobParameters><Tier>Standard</Tier></GlacierJobParameters>"));
}

#[rstest]
#[case::warm("STANDARD", None)]
#[case::restoring("GLACIER", Some(PENDING))]
#[case::temporary("GLACIER", Some(TEMPORARY))]
#[case::unsupported("DEEP_ARCHIVE", None)]
#[tokio::test]
#[ignore = "requires pinned TLS S3 and scripted retrieval fixtures"]
async fn existing_provider_state_avoids_a_restore(
    #[case] class: &str,
    #[case] header: Option<&str>,
) {
    let provider = Provider::new().await;
    provider.script(vec![provider.head(class, header)]);
    let publication = provider.published().await;
    let block = publication.blocks().next().unwrap();
    let result = block
        .request_glacier_restore(grant(&block.reservation().unwrap()))
        .await;
    match (class, header) {
        ("STANDARD", _) => assert_eq!(
            result.unwrap(),
            Observed(S3BlockAvailability::DirectlyReadable)
        ),
        (_, Some(PENDING)) => assert_eq!(result.unwrap(), Observed(S3BlockAvailability::Restoring)),
        (_, Some(TEMPORARY)) => assert!(matches!(
            result.unwrap(),
            Observed(S3BlockAvailability::TemporarilyReadable { .. })
        )),
        _ => assert!(matches!(result, Err(ArtifactError::Invalid(_)))),
    }
    assert_eq!(provider.requests().len(), 2);
}

#[rstest]
#[case::lost_reply(json!({"drop_reply":true}))]
#[case::server_error(json!({"status":503, "body":"<Error><Code>SlowDown</Code></Error>"}))]
#[tokio::test]
#[ignore = "requires pinned TLS S3 and scripted retrieval fixtures"]
async fn ambiguous_dispatch_reopens_the_ticket_without_replay(#[case] ambiguous: Value) {
    let mut provider = Provider::new().await;
    provider.script(vec![
        provider.head("GLACIER", None), ambiguous, provider.control(),
        provider.head("GLACIER", Some(PENDING)), provider.head("GLACIER", Some(TEMPORARY)),
        json!({"headers":{"ETag":"\"original\"","x-amz-version-id":provider.block.version}, "body":"original"}),
    ]);
    let saved = {
        let published = provider.published().await;
        let block = published.blocks().next().unwrap();
        let ticket = block.ticket().encode().unwrap();
        let result = block
            .request_glacier_restore(grant(&block.reservation().unwrap()))
            .await;
        assert_eq!(result.unwrap(), S3RestoreOutcome::NeedsObservation);
        ticket
    };
    provider.store.client = Provider::transport(&provider.store.config);
    let reopened = provider.published().await;
    let resumed = reopened
        .resume(&S3RetrievalTicket::decode(&saved).unwrap())
        .unwrap();
    assert_eq!(
        resumed.observe().await.unwrap(),
        S3BlockAvailability::Restoring
    );
    assert!(matches!(
        resumed.observe().await.unwrap(),
        S3BlockAvailability::TemporarilyReadable { .. }
    ));
    assert_eq!(resumed.read_verified().await.unwrap(), b"original");
    let requests = provider.requests();
    let methods: Vec<_> = requests
        .iter()
        .map(|r| r["method"].as_str().unwrap())
        .collect();
    assert_eq!(
        methods,
        ["GET", "HEAD", "POST", "GET", "HEAD", "HEAD", "GET"]
    );
    assert_eq!(
        requests.last().unwrap()["query"]["versionId"],
        json!([provider.block.version])
    );
}

#[rstest]
#[case::custom_endpoint(true)]
#[case::altered_ticket(false)]
#[tokio::test]
#[ignore = "requires pinned TLS S3 and scripted retrieval fixtures"]
async fn unqualified_dispatch_stops_before_provider_observation(#[case] custom_endpoint: bool) {
    let mut provider = Provider::new().await;
    if custom_endpoint {
        provider.store.config = Arc::new(fixture_config(
            provider.store.destination().clone(),
            &provider.store.config.bucket,
            true,
        ));
    }
    provider.script(vec![]);
    let published = provider.published().await;
    let block = published.blocks().next().unwrap();
    let admitted = if custom_endpoint {
        block.reservation().unwrap()
    } else {
        let state = State::decode(provider.state.as_bytes()).unwrap();
        state
            .published_manifest(&provider.reference)
            .unwrap()
            .block(0, block.physical_identity(), b"other-ticket".to_vec())
            .unwrap()
    };
    let result = block.request_glacier_restore(grant(&admitted)).await;
    assert!(matches!(
        (custom_endpoint, result),
        (true, Err(ArtifactError::Invalid(_))) | (false, Err(ArtifactError::Conflict(_)))
    ));
    assert_eq!(provider.requests().len(), 1);
}

#[rstest]
#[case::access_denied(403, "AccessDenied")]
#[case::unrelated_conflict(409, "OperationAborted")]
#[tokio::test]
#[ignore = "requires pinned TLS S3 and scripted retrieval fixtures"]
async fn provider_rejection_does_not_report_pending(#[case] status: u16, #[case] code: &str) {
    let provider = Provider::new().await;
    provider.script(vec![
        provider.head("GLACIER", None),
        json!({"status":status,"body":format!("<Error><Code>{code}</Code></Error>")}),
    ]);
    let published = provider.published().await;
    let block = published.blocks().next().unwrap();
    assert!(
        block
            .request_glacier_restore(grant(&block.reservation().unwrap()))
            .await
            .is_err()
    );
    assert_eq!(provider.requests().len(), 3);
}

#[rstest]
#[case::rebound("original", true)]
#[case::corrupt("replaced", false)]
#[tokio::test]
#[ignore = "requires pinned TLS S3 and scripted retrieval fixtures"]
async fn temporary_availability_still_requires_verified_bytes(
    #[case] body: &str,
    #[case] rebound: bool,
) {
    let provider = Provider::new().await;
    let version = if rebound {
        "different-version"
    } else {
        &provider.block.version
    };
    provider.script(vec![
        provider.head("GLACIER", Some(TEMPORARY)),
        json!({"headers":{"ETag":"\"available\"","x-amz-version-id":version}, "body":body}),
    ]);
    let published = provider.published().await;
    let block = published.blocks().next().unwrap();
    let state = block
        .request_glacier_restore(grant(&block.reservation().unwrap()))
        .await
        .unwrap();
    assert!(matches!(
        state,
        Observed(S3BlockAvailability::TemporarilyReadable { .. })
    ));
    assert!(matches!(
        block.read_verified().await,
        Err(ArtifactError::Corrupt(_))
    ));
    assert_eq!(provider.requests().len(), 3);
}

#[rstest]
#[case::pending(false, Some(PENDING))]
#[case::ready(false, Some(TEMPORARY))]
#[case::changed_ticket(true, None)]
#[tokio::test]
#[ignore = "requires pinned TLS S3 and scripted retrieval fixtures"]
async fn resumed_observation_compares_the_binding_before_reading_provider_metadata(
    #[case] wrong_charge: bool,
    #[case] header: Option<&str>,
) {
    use hubuum_storage_core::{HistoryArchiveRetrievalObservation, HistoryArchiveRetrievalPoll};
    let provider = Provider::new().await;
    provider.script(vec![provider.control(), provider.head("GLACIER", header)]);
    let publication = provider.published().await;
    let block = publication.blocks().next().unwrap().reservation().unwrap();
    let poll = HistoryArchiveRetrievalPoll::from_storage(
        Uuid::new_v4(),
        Uuid::new_v4(),
        block.reference().clone(),
        block.ordinal(),
        *block.physical_identity(),
        block.byte_size() + u32::from(wrong_charge),
        block.ticket().to_vec(),
    )
    .unwrap();
    let result = provider.store.observe_retrieval_poll(&poll).await;
    let requests = provider.requests();
    if wrong_charge {
        assert!(matches!(result, Err(ArtifactError::Conflict(_))));
        assert_eq!(requests.len(), 2);
    } else {
        let outcome = result.unwrap();
        if header == Some(PENDING) {
            assert_eq!(outcome, HistoryArchiveRetrievalObservation::Restoring);
        } else {
            assert!(matches!(
                outcome,
                HistoryArchiveRetrievalObservation::Temporary { .. }
            ));
        }
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[2]["method"], "HEAD");
        assert_eq!(
            requests[2]["query"]["versionId"],
            json!([provider.block.version])
        );
    }
}

#[tokio::test]
#[ignore = "requires pinned TLS S3 and scripted retrieval fixtures"]
async fn reopened_poll_rejects_a_custom_endpoint_before_any_metadata_request() {
    use hubuum_storage_core::HistoryArchiveRetrievalPoll;
    let mut provider = Provider::new().await;
    provider.script(vec![]);
    let publication = provider.published().await;
    let block = publication.blocks().next().unwrap().reservation().unwrap();
    let poll = HistoryArchiveRetrievalPoll::from_storage(
        Uuid::new_v4(),
        Uuid::new_v4(),
        block.reference().clone(),
        block.ordinal(),
        *block.physical_identity(),
        block.byte_size(),
        block.ticket().to_vec(),
    )
    .unwrap();
    provider.store.config = Arc::new(fixture_config(
        provider.store.destination().clone(),
        &provider.store.config.bucket,
        true,
    ));
    assert!(matches!(
        provider.store.observe_retrieval_poll(&poll).await,
        Err(ArtifactError::Invalid(_))
    ));
    assert_eq!(provider.requests().len(), 1);
}
