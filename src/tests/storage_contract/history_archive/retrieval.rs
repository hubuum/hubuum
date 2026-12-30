use super::*;
use hubuum_artifacts::ArtifactManifest;
use sha2::{Digest, Sha256};

pub(super) fn block(
    source: &HistoryArchiveRetrievalSource,
    ticket: &[u8],
) -> HistoryArchiveRetrievalBlock {
    let physical = Sha256::digest(source.reference().identity().artifact().as_bytes()).into();
    source.block(0, physical, ticket.to_vec()).unwrap()
}

#[rstest]
#[case::unrelated("unrelated")]
#[case::catalog_assignment("catalog")]
#[case::pinned_displacement("displaced")]
#[case::detached_retrieval("retrieval")]
#[actix_web::test]
async fn archive_destination_review_reports_retained_references(#[case] phase: &str) {
    with_overflow_backend(async |ctx| {
        let row = ctx.closed().await;
        let descriptor = ctx.descriptor(&row, false, vec![]).await;
        let location = descriptor.location().clone();
        let destination = location.identity().destination();
        ctx.publish(descriptor).await;
        let point = HistoryArchivePoint::Exact {
            version: row.identity().version(),
        };
        let selected = if phase == "unrelated" {
            DestinationId::generate()
        } else {
            destination
        };
        if phase == "displaced" {
            ctx.capture(point.clone()).await;
            ctx.publish(ctx.descriptor(&row, false, vec![]).await).await;
        }
        if phase == "retrieval" {
            let store = ctx.storage.artifact_store();
            let bytes = ctx
                .with_archive(store.published_manifest(&location))
                .await
                .unwrap();
            let source = HistoryArchiveRetrievalSource::new(
                ArtifactManifest::decode(
                    &bytes,
                    location.identity(),
                    ArtifactLimits::format_ceiling(),
                )
                .unwrap(),
            );
            let read = ctx.query(point).await;
            read.reserve_retrieval(
                &ctx.context,
                &ctx.subject,
                None,
                block(&source, b"private-ticket"),
            )
            .await
            .unwrap();
            read.withdraw_retrieval(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
        }
        let review = pin_operator(ctx)
            .review_history_archive_destination(selected, ctx.permit.fence())
            .await
            .unwrap();
        let references = match phase {
            "unrelated" => json!([]),
            "catalog" => json!(["current_catalog"]),
            "displaced" => json!(["captured_reader", "historical_location"]),
            "retrieval" => json!(["current_catalog", "captured_reader", "provider_retrieval"]),
            _ => unreachable!(),
        };
        assert_eq!(
            serde_json::to_value(review).unwrap(),
            json!({
                "destination": selected,
                "recorded_references": references
            })
        );
    })
    .await;
}

#[actix_web::test]
async fn erasure_review_tracks_the_physical_attempt_after_its_last_consumer_leaves() {
    with_overflow_backend(async |ctx| {
        let (source, HistoryArchivePoint::Exact { version }) = published(ctx).await else {
            panic!("expected an archived version");
        };
        let target = StorageRecordIdentity::new(ctx.resource, version);
        let other = ctx.closed().await.identity();
        let targets = HistoryArchiveRewriteTargets::try_new([target, other]).unwrap();
        let operator = pin_operator(ctx);
        let fence = ctx.permit.fence();
        let before = operator
            .history_archive_copy_history(target, fence)
            .await
            .unwrap();
        assert!(before.retrieval_attempts().is_empty());
        let read = ctx.query(HistoryArchivePoint::Exact { version }).await;
        let attempt = read
            .reserve_retrieval(
                &ctx.context,
                &ctx.subject,
                None,
                block(&source, b"private-provider-ticket"),
            )
            .await
            .unwrap();
        read.withdraw_retrieval(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();

        let after = operator
            .history_archive_copy_history(target, fence)
            .await
            .unwrap();
        assert_eq!(after.retrieval_attempts(), &[attempt.id()]);
        assert_ne!(
            after.inventory_fingerprint(),
            before.inventory_fingerprint()
        );
        let snapshot = || operator.history_archive_rewrite_inventory(&targets, fence);
        let observations = snapshot()
            .await
            .unwrap()
            .into_review(&targets, fence)
            .unwrap();
        assert_eq!(
            observations.iter().find(|item| item.target() == target),
            Some(&after)
        );
        assert!(
            observations
                .iter()
                .find(|item| item.target() == other)
                .unwrap()
                .retrieval_attempts()
                .is_empty()
        );
        assert_eq!(
            snapshot()
                .await
                .unwrap()
                .into_settled_observations(&targets, fence)
                .unwrap_err()
                .kind(),
            StorageErrorKind::Conflict
        );
    })
    .await;
}

#[actix_web::test]
async fn withdrawing_the_last_consumer_preserves_the_physical_attempt() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let first = ctx.query(point.clone()).await;
        let binding = block(&source, b"pending-version");
        let attempt = first
            .reserve_retrieval(&ctx.context, &ctx.subject, None, binding.clone())
            .await
            .unwrap();
        first
            .withdraw_retrieval(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        first
            .withdraw_retrieval(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        let next = ctx.query(point).await;
        assert_eq!(
            next.reserve_retrieval(&ctx.context, &ctx.subject, None, binding)
                .await
                .unwrap(),
            HistoryArchiveRetrievalAdmission::Joined(attempt.id())
        );
    })
    .await;
}

#[actix_web::test]
async fn withdrawal_fences_racing_attachments_only_for_the_original_capture() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let survivor = ctx.query(point.clone()).await;
        let departed = ctx.capture(point).await;
        let binding = block(&source, b"shared-ticket");
        let original = survivor
            .reserve_retrieval(&ctx.context, &ctx.subject, None, binding.clone())
            .await
            .unwrap();
        let request =
            HistoryArchiveRetrievalRequest::for_capture(&departed, binding.clone()).unwrap();
        let (withdraw, attach) = tokio::join!(
            ctx.with_archive(ctx.storage.withdraw_history_archive_retrieval(
                departed.id(),
                ctx.principal,
                &ctx.archive_permit
            )),
            ctx.with_archive(
                ctx.storage
                    .reserve_history_archive_retrieval(&request, &ctx.archive_permit)
            ),
        );
        withdraw.unwrap();
        match attach {
            Ok(joined) => assert_eq!(
                joined,
                HistoryArchiveRetrievalAdmission::Joined(original.id())
            ),
            Err(error) => assert_eq!(error.kind(), StorageErrorKind::Conflict),
        }
        assert_eq!(
            ctx.with_archive(
                ctx.storage
                    .reserve_history_archive_retrieval(&request, &ctx.archive_permit)
            )
            .await
            .unwrap_err()
            .kind(),
            StorageErrorKind::Conflict
        );
        assert_eq!(
            survivor
                .reserve_retrieval(&ctx.context, &ctx.subject, None, binding)
                .await
                .unwrap(),
            HistoryArchiveRetrievalAdmission::Joined(original.id())
        );
    })
    .await;
}

#[actix_web::test]
async fn withdrawal_before_admission_refuses_the_first_provider_request() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        query
            .withdraw_retrieval(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        assert!(matches!(
            query
                .reserve_retrieval(
                    &ctx.context,
                    &ctx.subject,
                    None,
                    block(&source, b"unissued")
                )
                .await,
            Err(ApiError::Conflict(_))
        ));
    })
    .await;
}

pub(super) async fn published(
    ctx: &TestContext,
) -> (HistoryArchiveRetrievalSource, HistoryArchivePoint) {
    let row = ctx.closed().await;
    let descriptor = ctx.descriptor(&row, false, vec![]).await;
    let reference = descriptor.location().clone();
    ctx.publish(descriptor).await;
    let store = ctx.storage.artifact_store();
    let bytes = ctx
        .with_archive(store.published_manifest(&reference))
        .await
        .unwrap();
    let manifest = ArtifactManifest::decode(
        &bytes,
        reference.identity(),
        ArtifactLimits::format_ceiling(),
    )
    .unwrap();
    (
        HistoryArchiveRetrievalSource::new(manifest),
        HistoryArchivePoint::Exact {
            version: row.identity().version(),
        },
    )
}

#[actix_web::test]
async fn concurrent_consumers_share_one_physical_retrieval_attempt() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let first = ctx.query(point.clone()).await;
        let other = owner_user(&ctx.storage, &ctx.fixture).await;
        let subject = ctx
            .storage
            .get_authentication_identity(other.principal_id)
            .await
            .unwrap()
            .into_parts()
            .0;
        let HistoryArchiveAdmission::Captured(second) = HistoryArchiveQuery::capture(
            &ctx.context,
            &subject,
            None,
            HistoryArchiveRequest::collection(
                ctx.fixture.collection.id(),
                point,
                Utc::now() + TimeDelta::hours(1),
            ),
        )
        .await
        .unwrap() else {
            panic!("expected a captured version")
        };
        let input = block(&source, b"immutable-ticket");
        let (a, b) = tokio::join!(
            first.reserve_retrieval(&ctx.context, &ctx.subject, None, input.clone()),
            second.reserve_retrieval(&ctx.context, &subject, None, input.clone()),
        );
        let a = a.unwrap();
        let b = b.unwrap();
        assert_eq!(a.id(), b.id());
        assert!(matches!(
            (a, b),
            (
                HistoryArchiveRetrievalAdmission::Joined(_),
                HistoryArchiveRetrievalAdmission::New(_)
            ) | (
                HistoryArchiveRetrievalAdmission::New(_),
                HistoryArchiveRetrievalAdmission::Joined(_)
            )
        ));
        let repeated = second
            .reserve_retrieval(&ctx.context, &subject, None, input)
            .await
            .unwrap();
        assert!(matches!(
            repeated,
            HistoryArchiveRetrievalAdmission::Joined(_)
        ));
        delete_backend_user(&ctx.storage, other).await;
    })
    .await;
}

#[actix_web::test]
async fn shared_retrieval_rejects_a_different_ticket_for_the_same_binding() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let capture = ctx.capture(point).await;
        let original =
            HistoryArchiveRetrievalRequest::for_capture(&capture, block(&source, b"original"))
                .unwrap();
        let changed =
            HistoryArchiveRetrievalRequest::for_capture(&capture, block(&source, b"replacement"))
                .unwrap();
        let admitted = ctx
            .with_archive(
                ctx.storage
                    .reserve_history_archive_retrieval(&original, &ctx.archive_permit),
            )
            .await
            .unwrap();
        let error = ctx
            .with_archive(
                ctx.storage
                    .reserve_history_archive_retrieval(&changed, &ctx.archive_permit),
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), StorageErrorKind::Conflict);
        let retained = ctx
            .with_archive(
                ctx.storage
                    .reserve_history_archive_retrieval(&original, &ctx.archive_permit),
            )
            .await
            .unwrap();
        assert_eq!(
            retained,
            HistoryArchiveRetrievalAdmission::Joined(admitted.id())
        );
    })
    .await;
}

#[actix_web::test]
async fn another_authorized_principal_cannot_use_a_consumers_capture() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        let other = owner_user(&ctx.storage, &ctx.fixture).await;
        let subject = ctx
            .storage
            .get_authentication_identity(other.principal_id)
            .await
            .unwrap()
            .into_parts()
            .0;
        assert!(matches!(
            query
                .reserve_retrieval(&ctx.context, &subject, None, block(&source, b"private"))
                .await,
            Err(ApiError::NotFound(_))
        ));
        delete_backend_user(&ctx.storage, other).await;
    })
    .await;
}

#[actix_web::test]
async fn another_principal_cannot_withdraw_the_owners_retrieval() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        let other = owner_user(&ctx.storage, &ctx.fixture).await;
        let subject = ctx
            .storage
            .get_authentication_identity(other.principal_id)
            .await
            .unwrap()
            .into_parts()
            .0;
        assert!(matches!(
            query.withdraw_retrieval(&ctx.context, &subject, None).await,
            Err(ApiError::NotFound(_))
        ));
        let attempt = query
            .reserve_retrieval(
                &ctx.context,
                &ctx.subject,
                None,
                block(&source, b"retained"),
            )
            .await
            .unwrap();
        assert!(matches!(attempt, HistoryArchiveRetrievalAdmission::New(_)));
        delete_backend_user(&ctx.storage, other).await;
    })
    .await;
}

#[actix_web::test]
async fn replacement_worker_observes_an_orphan_once_without_the_original_capture() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        let binding = block(&source, b"version-on-provider");
        let admission = query
            .reserve_retrieval(&ctx.context, &ctx.subject, None, binding.clone())
            .await
            .unwrap();
        query
            .withdraw_retrieval(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        drop(query);

        assert!(
            ctx.with_archive(ctx.storage.claim_history_archive_retrieval_poll(
                DestinationId::generate(),
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .is_none()
        );
        let claim = || {
            ctx.with_archive(ctx.storage.claim_history_archive_retrieval_poll(
                source.reference().identity().destination(),
                &ctx.archive_permit,
            ))
        };
        let (first, second) = tokio::join!(claim(), claim());
        let claims = [first.unwrap(), second.unwrap()];
        let mut claims = claims.into_iter().flatten();
        let poll = claims.next().unwrap();
        assert!(claims.next().is_none());
        assert_eq!(poll.attempt(), admission.id());
        assert!(poll.matches(&binding));

        ctx.with_archive(ctx.storage.record_history_archive_retrieval_observation(
            &poll,
            HistoryArchiveRetrievalObservation::Restoring,
            &ctx.archive_permit,
        ))
        .await
        .unwrap();
        assert!(claim().await.unwrap().is_none());
        let stale = ctx
            .with_archive(ctx.storage.record_history_archive_retrieval_observation(
                &poll,
                HistoryArchiveRetrievalObservation::Direct,
                &ctx.archive_permit,
            ))
            .await
            .unwrap_err();
        assert_eq!(stale.kind(), StorageErrorKind::Conflict);
    })
    .await;
}

#[rstest]
#[case::direct_after_confirmation(
    Some(HistoryArchiveRetrievalObservation::Direct),
    HistoryArchiveRetrievalObservation::Direct,
    true
)]
#[case::lost_dispatch(None, HistoryArchiveRetrievalObservation::Direct, false)]
#[case::confirmed_without_materialization(
    Some(HistoryArchiveRetrievalObservation::Restoring),
    HistoryArchiveRetrievalObservation::Archived,
    false
)]
#[case::expired_and_rearchived(Some(HistoryArchiveRetrievalObservation::Temporary { until: Utc::now() - TimeDelta::minutes(1) }), HistoryArchiveRetrievalObservation::Archived, true)]
#[case::before_copy_deadline(Some(HistoryArchiveRetrievalObservation::Temporary { until: Utc::now() + TimeDelta::days(1) }), HistoryArchiveRetrievalObservation::Archived, false)]
#[case::expired_header_still_present(
    Some(HistoryArchiveRetrievalObservation::Restoring),
    HistoryArchiveRetrievalObservation::Temporary { until: Utc::now() - TimeDelta::minutes(1) }, false)]
#[case::missing_publication(
    Some(HistoryArchiveRetrievalObservation::Restoring),
    HistoryArchiveRetrievalObservation::Missing,
    false
)]
#[actix_web::test]
async fn physical_retrieval_settlement_requires_a_closed_dispatch_and_no_consumers(
    #[case] confirmed: Option<HistoryArchiveRetrievalObservation>,
    #[case] observed: HistoryArchiveRetrievalObservation,
    #[case] release: bool,
) {
    with_overflow_backend(async |ctx| {
        let (source, HistoryArchivePoint::Exact { version }) = published(ctx).await else {
            panic!("expected an archived version");
        };
        let target = StorageRecordIdentity::new(ctx.resource, version);
        let point = HistoryArchivePoint::Exact { version };
        let first = ctx.capture(point.clone()).await;
        let second = ctx.capture(point).await;
        let binding = block(&source, b"confirmed-physical-binding");
        let permit = &ctx.archive_permit;
        let reserve = async |capture: &HistoryArchiveCapture| {
            let request =
                HistoryArchiveRetrievalRequest::for_capture(capture, binding.clone()).unwrap();
            ctx.with_archive(
                ctx.storage
                    .reserve_history_archive_retrieval(&request, permit),
            )
            .await
            .unwrap()
        };
        let HistoryArchiveRetrievalAdmission::New(grant) = reserve(&first).await else {
            panic!("the first consumer must own the physical grant");
        };
        let id = grant.id();
        assert_eq!(
            reserve(&second).await,
            HistoryArchiveRetrievalAdmission::Joined(id)
        );
        let claim = || {
            ctx.with_archive(ctx.storage.claim_history_archive_retrieval_poll(
                source.reference().identity().destination(),
                permit,
            ))
        };
        let mut poll = claim().await.unwrap().unwrap();
        if let Some(confirmed) = confirmed {
            let receipt = grant.confirm_dispatch(confirmed).unwrap();
            ctx.with_archive(
                ctx.storage
                    .confirm_history_archive_dispatch(&receipt, permit),
            )
            .await
            .unwrap();
            let stale = ctx
                .with_archive(ctx.storage.record_history_archive_retrieval_observation(
                    &poll,
                    HistoryArchiveRetrievalObservation::Direct,
                    permit,
                ))
                .await
                .unwrap_err();
            assert_eq!(stale.kind(), StorageErrorKind::Conflict);
            poll = claim().await.unwrap().unwrap();
            // Repeating confirmation cannot invalidate the replacement lease.
            ctx.with_archive(
                ctx.storage
                    .confirm_history_archive_dispatch(&receipt, permit),
            )
            .await
            .unwrap();
        }
        ctx.with_archive(
            ctx.storage
                .record_history_archive_retrieval_observation(&poll, observed, permit),
        )
        .await
        .unwrap();
        let withdraw = async |capture: &HistoryArchiveCapture| {
            ctx.with_archive(ctx.storage.withdraw_history_archive_retrieval(
                capture.id(),
                ctx.principal,
                permit,
            ))
            .await
            .unwrap();
        };
        let operator = pin_operator(ctx);
        let inventory = || operator.history_archive_copy_history(target, ctx.permit.fence());
        withdraw(&first).await;
        assert!(claim().await.unwrap().is_none());
        assert_eq!(inventory().await.unwrap().retrieval_attempts(), &[id]);
        withdraw(&second).await;
        assert!(claim().await.unwrap().is_none());
        assert!(claim().await.unwrap().is_none());
        assert_eq!(
            inventory()
                .await
                .unwrap()
                .retrieval_attempts()
                .contains(&id),
            !release
        );
    })
    .await;
}

#[actix_web::test]
async fn a_settled_retrieval_cannot_release_a_new_attempt_for_the_same_block() {
    with_overflow_backend(async |ctx| {
        let (source, HistoryArchivePoint::Exact { version }) = published(ctx).await else {
            panic!("expected an archived version");
        };
        let binding = block(&source, b"same-version");
        let permit = &ctx.archive_permit;
        let operator = pin_operator(ctx);
        let inventory = || {
            operator.history_archive_copy_history(
                StorageRecordIdentity::new(ctx.resource, version),
                ctx.permit.fence(),
            )
        };
        let claim = || {
            ctx.with_archive(ctx.storage.claim_history_archive_retrieval_poll(
                source.reference().identity().destination(),
                permit,
            ))
        };
        let confirm = async |receipt: &HistoryArchiveDispatchReceipt| {
            ctx.with_archive(
                ctx.storage
                    .confirm_history_archive_dispatch(receipt, permit),
            )
            .await
        };
        let observe = async |poll: &HistoryArchiveRetrievalPoll| {
            ctx.with_archive(ctx.storage.record_history_archive_retrieval_observation(
                poll,
                HistoryArchiveRetrievalObservation::Direct,
                permit,
            ))
            .await
        };

        let mut settled: Option<(HistoryArchiveDispatchReceipt, HistoryArchiveRetrievalPoll)> =
            None;
        for _ in 0..2 {
            let capture = ctx.capture(HistoryArchivePoint::Exact { version }).await;
            let request =
                HistoryArchiveRetrievalRequest::for_capture(&capture, binding.clone()).unwrap();
            let reserve = || {
                ctx.with_archive(
                    ctx.storage
                        .reserve_history_archive_retrieval(&request, permit),
                )
            };
            let HistoryArchiveRetrievalAdmission::New(grant) = reserve().await.unwrap() else {
                panic!("each settled attempt must free the binding for a new dispatch");
            };
            let id = grant.id();
            assert_eq!(
                reserve().await.unwrap(),
                HistoryArchiveRetrievalAdmission::Joined(id)
            );
            ctx.with_archive(ctx.storage.withdraw_history_archive_retrieval(
                capture.id(),
                ctx.principal,
                permit,
            ))
            .await
            .unwrap();

            if let Some((receipt, poll)) = &settled {
                // The producer, version, ticket and physical bytes all match. Only
                // the attempt changed. Old evidence cannot confirm the new dispatch.
                assert_ne!(id, receipt.id());
                assert_eq!(
                    confirm(receipt).await.unwrap_err().kind(),
                    StorageErrorKind::Conflict
                );
                let pending = claim().await.unwrap().unwrap();
                assert_eq!(
                    observe(poll).await.unwrap_err().kind(),
                    StorageErrorKind::Conflict
                );
                observe(&pending).await.unwrap();
                assert!(claim().await.unwrap().is_none());
                assert_eq!(inventory().await.unwrap().retrieval_attempts(), &[id]);
            }

            let receipt = grant
                .confirm_dispatch(HistoryArchiveRetrievalObservation::Direct)
                .unwrap();
            confirm(&receipt).await.unwrap();
            let poll = claim().await.unwrap().unwrap();
            assert_eq!(poll.attempt(), id);
            observe(&poll).await.unwrap();
            assert!(claim().await.unwrap().is_none());
            assert!(inventory().await.unwrap().retrieval_attempts().is_empty());
            settled = Some((receipt, poll));
        }
    })
    .await;
}

#[actix_web::test]
async fn a_poll_cannot_rebind_a_temporary_deadline_to_different_bytes() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        let binding = block(&source, b"provider-ticket");
        query
            .reserve_retrieval(&ctx.context, &ctx.subject, None, binding)
            .await
            .unwrap();
        let poll = ctx
            .with_archive(ctx.storage.claim_history_archive_retrieval_poll(
                source.reference().identity().destination(),
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .unwrap();
        let rebound = HistoryArchiveRetrievalPoll::from_storage(
            poll.attempt(),
            poll.lease_token(),
            poll.reference().clone(),
            poll.ordinal(),
            *poll.physical_identity(),
            poll.byte_size(),
            b"other-ticket".to_vec(),
        )
        .unwrap();
        let outcome = HistoryArchiveRetrievalObservation::Temporary {
            until: Utc::now() + TimeDelta::hours(48),
        };
        let record = |p| {
            ctx.with_archive(ctx.storage.record_history_archive_retrieval_observation(
                p,
                outcome,
                &ctx.archive_permit,
            ))
        };
        assert_eq!(
            record(&rebound).await.unwrap_err().kind(),
            StorageErrorKind::Conflict
        );
        record(&poll).await.unwrap();
        assert!(
            ctx.with_archive(ctx.storage.claim_history_archive_retrieval_poll(
                source.reference().identity().destination(),
                &ctx.archive_permit
            ))
            .await
            .unwrap()
            .is_none()
        );
    })
    .await;
}

#[rstest]
#[case::transport(false, HistoryArchiveRetrievalObservation::Unavailable)]
#[case::missing(true, HistoryArchiveRetrievalObservation::Missing)]
#[actix_web::test]
async fn worker_persists_the_provider_outcome_after_the_submitting_user_leaves(
    #[case] missing: bool,
    #[case] expected: HistoryArchiveRetrievalObservation,
) {
    use crate::services::archive::reconcile_archive_retrieval;
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        let binding = block(&source, b"durable-version");
        query
            .reserve_retrieval(&ctx.context, &ctx.subject, None, binding.clone())
            .await
            .unwrap();
        query
            .withdraw_retrieval(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        drop(query);
        let result = reconcile_archive_retrieval(
            &ctx.storage,
            source.reference().identity().destination(),
            &ctx.archive_permit,
            async |poll| {
                assert!(poll.matches(&binding));
                if missing {
                    Err(ArtifactError::NotFound)
                } else {
                    Err(ArtifactError::Backend("provider offline".into()))
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(result, Some(expected));
        let next = reconcile_archive_retrieval(
            &ctx.storage,
            source.reference().identity().destination(),
            &ctx.archive_permit,
            async |_| {
                panic!("settlement must commit before another worker can contact the provider");
            },
        )
        .await
        .unwrap();
        assert_eq!(next, None);
    })
    .await;
}

pub(super) async fn record_for_consumer(
    ctx: &TestContext,
    source: &HistoryArchiveRetrievalSource,
    outcome: HistoryArchiveRetrievalObservation,
) {
    let claim = ctx
        .with_archive(ctx.storage.claim_history_archive_retrieval_poll(
            source.reference().identity().destination(),
            &ctx.archive_permit,
        ))
        .await
        .unwrap()
        .unwrap();
    ctx.with_archive(ctx.storage.record_history_archive_retrieval_observation(
        &claim,
        outcome,
        &ctx.archive_permit,
    ))
    .await
    .unwrap();
}

pub(super) async fn replacement_reader(
    ctx: &TestContext,
) -> (
    AppContext,
    RuntimeRegistration,
    HistoryArchiveExecutionOwner,
) {
    let runtime = ctx.storage.register_runtime().await.unwrap();
    let application = ctx
        .storage
        .capture_application_execution(Some(runtime.owner()))
        .await
        .unwrap();
    let owner = ctx
        .storage
        .run_in_scope(
            StorageExecutionScope::default().with_application_access(application),
            ctx.storage.admit_history_archive_execution(),
        )
        .await
        .unwrap();
    let context = task_reader_context(ctx, ctx.storage.clone().with_runtime_owner(runtime.owner()));
    (context, runtime, owner)
}

pub(super) fn task_reader_context(ctx: &TestContext, storage: StorageHandle) -> AppContext {
    archive_reader_context(
        storage,
        ctx.fixture.owned_group.as_ref().unwrap().id().id(),
        ctx.fixture.collection.id().id(),
    )
    .with_task_receipts(ctx.context.task_receipts().clone())
}

pub(super) fn archive_reader_context(
    storage: StorageHandle,
    group: i32,
    collection: i32,
) -> AppContext {
    let policy = Arc::new(MockTreetopBackend::new());
    policy.add_task_read_rule(group, None);
    policy.add_rule(MockAllowRule {
        group_id: group,
        action: crate::models::Permissions::ReadCollection,
        resource_kind: ResourceKind::Collection,
        resource_id: None,
        attrs: ResourceFields {
            collection_id: Some(collection),
            ..Default::default()
        },
    });
    AppContext::new(storage, policy)
}

#[actix_web::test]
async fn a_new_runtime_reads_the_original_consumers_verified_row() {
    use crate::services::archive::HistoryArchiveResumption;
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point.clone()).await;
        let id = query.id();
        query
            .reserve_retrieval(
                &ctx.context,
                &ctx.subject,
                None,
                block(&source, b"durable-version"),
            )
            .await
            .unwrap();
        drop(query);
        let until = chrono::DateTime::from_timestamp(Utc::now().timestamp() + 1800, 0).unwrap();
        record_for_consumer(
            ctx,
            &source,
            HistoryArchiveRetrievalObservation::Temporary { until },
        )
        .await;
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let user = ctx
            .storage
            .get_authentication_identity(ctx.user.principal_id)
            .await
            .unwrap()
            .into_parts()
            .0;
        let HistoryArchiveResumption::Read(result) =
            HistoryArchiveQuery::resume_retrieval(&context, &user, None, id, owner)
                .await
                .unwrap()
        else {
            panic!("expected an integrity-checked read");
        };
        let view = result.access(&context, &user, None).await.unwrap();
        assert_eq!(view.capture_id(), id);
        assert_eq!(view.scope().point(), &point);
        assert_eq!(view.available_until(), until);
        assert_eq!(
            view.row().unwrap().collection().id(),
            ctx.fixture.collection.id()
        );
        assert!(view.charged_read_bytes() > 0);
        drop(view);
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[rstest]
#[case::pending(None, HistoryArchiveRetrievalState::Waiting)]
#[case::missing(
    Some(HistoryArchiveRetrievalObservation::Missing),
    HistoryArchiveRetrievalState::Missing
)]
#[case::corrupt(
    Some(HistoryArchiveRetrievalObservation::Corrupt),
    HistoryArchiveRetrievalState::Corrupt
)]
#[case::provider_temporarily_unreachable(
    Some(HistoryArchiveRetrievalObservation::Unavailable),
    HistoryArchiveRetrievalState::Waiting
)]
#[case::provider_copy_expired(Some(HistoryArchiveRetrievalObservation::Temporary{until:chrono::DateTime::UNIX_EPOCH}), HistoryArchiveRetrievalState::TemporaryCopyExpired)]
#[actix_web::test]
async fn resumed_consumer_observes_pending_or_unreadable_blocks_without_issuing_a_read(
    #[case] observed: Option<HistoryArchiveRetrievalObservation>,
    #[case] expected: HistoryArchiveRetrievalState,
) {
    use crate::services::archive::HistoryArchiveResumption;
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        let id = query.id();
        query
            .reserve_retrieval(&ctx.context, &ctx.subject, None, block(&source, b"delayed"))
            .await
            .unwrap();
        if let Some(observed) = observed {
            record_for_consumer(ctx, &source, observed).await;
        }
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let HistoryArchiveResumption::Observed { status, .. } =
            HistoryArchiveQuery::resume_retrieval(&context, &ctx.subject, None, id, owner)
                .await
                .unwrap()
        else {
            panic!("issued a provider read")
        };
        assert_eq!(status.state(), expected);
        let saved = ctx
            .with_archive(ctx.storage.resume_history_archive_retrieval(
                id,
                ctx.principal,
                HistoryArchiveRetrievalAccess::Inspect,
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.capture().reserved_read_bytes(), 0);
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn withdrawn_consumer_observes_cancellation_without_reading_shared_bytes() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        query
            .reserve_retrieval(&ctx.context, &ctx.subject, None, block(&source, b"shared"))
            .await
            .unwrap();
        query
            .withdraw_retrieval(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        let (context, runtime, owner) = replacement_reader(ctx).await;
        assert!(matches!(
            HistoryArchiveQuery::resume_retrieval(&context, &ctx.subject, None, query.id(), owner)
                .await,
            Ok(crate::services::archive::HistoryArchiveResumption::Observed { status, .. })
                if status.state() == HistoryArchiveRetrievalState::Withdrawn
        ));
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn revoking_current_authorization_blocks_pending_request_discovery() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        query
            .reserve_retrieval(&ctx.context, &ctx.subject, None, block(&source, b"pending"))
            .await
            .unwrap();
        let (context, runtime, owner) = replacement_reader(ctx).await;
        context.replace_permission_backend(Arc::new(MockTreetopBackend::new()));
        assert!(matches!(
            HistoryArchiveQuery::resume_retrieval(&context, &ctx.subject, None, query.id(), owner)
                .await,
            Err(ApiError::Forbidden(_))
        ));
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn reader_replacement_preserves_the_original_cumulative_budget() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let capture = ctx.capture(point).await;
        let intent =
            HistoryArchiveRetrievalRequest::for_capture(&capture, block(&source, b"charged"))
                .unwrap();
        ctx.with_archive(
            ctx.storage
                .reserve_history_archive_retrieval(&intent, &ctx.archive_permit),
        )
        .await
        .unwrap();
        ctx.with_archive(ctx.storage.reserve_history_archive_read(
            capture.id(),
            ctx.principal,
            HISTORY_ARCHIVE_READ_BYTES,
            &ctx.archive_permit,
        ))
        .await
        .unwrap();
        record_for_consumer(ctx, &source, HistoryArchiveRetrievalObservation::Direct).await;
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let storage = storage_handle(&context);
        let permit = owner.permit();
        let scope = permit
            .reenter_scope(&storage.current_execution_scope())
            .unwrap();
        let result = storage
            .run_in_scope(
                scope,
                storage.resume_history_archive_retrieval(
                    capture.id(),
                    ctx.principal,
                    HistoryArchiveRetrievalAccess::ReserveRead,
                    permit,
                ),
            )
            .await;
        assert_eq!(
            result.err().unwrap().kind(),
            StorageErrorKind::InputTooLarge
        );
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn another_authorized_user_cannot_discover_an_attached_request() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        query
            .reserve_retrieval(&ctx.context, &ctx.subject, None, block(&source, b"private"))
            .await
            .unwrap();
        let other = owner_user(&ctx.storage, &ctx.fixture).await;
        let subject = ctx
            .storage
            .get_authentication_identity(other.principal_id)
            .await
            .unwrap()
            .into_parts()
            .0;
        let (context, runtime, owner) = replacement_reader(ctx).await;
        assert!(matches!(
            HistoryArchiveQuery::resume_retrieval(&context, &subject, None, query.id(), owner)
                .await,
            Err(ApiError::NotFound(_))
        ));
        delete_backend_user(&ctx.storage, other).await;
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[rstest]
#[case::withdrawn(true)]
#[case::revoked(false)]
#[actix_web::test]
async fn prepared_resumed_bytes_require_live_access_before_release(#[case] withdraw: bool) {
    use crate::services::archive::HistoryArchiveResumption;
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        query
            .reserve_retrieval(&ctx.context, &ctx.subject, None, block(&source, b"ready"))
            .await
            .unwrap();
        record_for_consumer(ctx, &source, HistoryArchiveRetrievalObservation::Direct).await;
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let HistoryArchiveResumption::Read(result) =
            HistoryArchiveQuery::resume_retrieval(&context, &ctx.subject, None, query.id(), owner)
                .await
                .unwrap()
        else {
            panic!("expected a prepared read");
        };
        if withdraw {
            query
                .withdraw_retrieval(&ctx.context, &ctx.subject, None)
                .await
                .unwrap();
        } else {
            context.replace_permission_backend(Arc::new(MockTreetopBackend::new()));
        }
        let access = result.access(&context, &ctx.subject, None).await;
        assert!(matches!(
            (withdraw, access),
            (true, Err(ApiError::NotFound(_))) | (false, Err(ApiError::Forbidden(_)))
        ));
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn a_new_login_can_repeat_cancellation_without_disturbing_a_shared_consumer() {
    use crate::services::archive::HistoryArchiveResumption;
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let first = ctx.query(point.clone()).await;
        let other = owner_user(&ctx.storage, &ctx.fixture).await;
        let other_subject = ctx
            .storage
            .get_authentication_identity(other.principal_id)
            .await
            .unwrap()
            .into_parts()
            .0;
        let HistoryArchiveAdmission::Captured(second) = HistoryArchiveQuery::capture(
            &ctx.context,
            &other_subject,
            None,
            HistoryArchiveRequest::collection(
                ctx.fixture.collection.id(),
                point,
                Utc::now() + TimeDelta::days(1),
            ),
        )
        .await
        .unwrap() else {
            panic!("expected a second consumer");
        };
        let binding = block(&source, b"shared-cancel");
        let attempt = first
            .reserve_retrieval(&ctx.context, &ctx.subject, None, binding.clone())
            .await
            .unwrap();
        assert_eq!(
            second
                .reserve_retrieval(&ctx.context, &other_subject, None, binding)
                .await
                .unwrap(),
            HistoryArchiveRetrievalAdmission::Joined(attempt.id())
        );
        let first_id = first.id();
        let second_id = second.id();
        drop((first, second));
        ctx.storage
            .unregister_runtime(ctx.registration.take().unwrap())
            .await
            .unwrap();
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let user = ctx
            .storage
            .get_authentication_identity(ctx.user.principal_id)
            .await
            .unwrap()
            .into_parts()
            .0;
        let cancel =
            || HistoryArchiveQuery::cancel_retrieval(&context, &user, None, first_id, &owner);
        let (first_reply, retry) = tokio::join!(cancel(), cancel());
        first_reply.unwrap();
        retry.unwrap();
        let storage = storage_handle(&context);
        let permit = owner.permit();
        let cancelled = storage
            .run_in_scope(
                permit
                    .reenter_scope(&storage.current_execution_scope())
                    .unwrap(),
                storage.resume_history_archive_retrieval(
                    first_id,
                    ctx.principal,
                    HistoryArchiveRetrievalAccess::Inspect,
                    permit,
                ),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cancelled.state(), HistoryArchiveRetrievalState::Withdrawn);
        assert_eq!(cancelled.capture().reserved_read_bytes(), 0);
        let observed = crate::services::archive::reconcile_archive_retrieval(
            &storage,
            source.reference().identity().destination(),
            permit,
            async |poll| {
                assert_eq!(poll.attempt(), attempt.id());
                Ok(HistoryArchiveRetrievalObservation::Direct)
            },
        )
        .await
        .unwrap();
        assert_eq!(observed, Some(HistoryArchiveRetrievalObservation::Direct));
        let HistoryArchiveResumption::Read(read) =
            HistoryArchiveQuery::resume_retrieval(&context, &other_subject, None, second_id, owner)
                .await
                .unwrap()
        else {
            panic!("surviving consumer lost its retrieval");
        };
        assert_eq!(
            read.access(&context, &other_subject, None)
                .await
                .unwrap()
                .row()
                .unwrap()
                .collection()
                .id(),
            ctx.fixture.collection.id()
        );
        ctx.storage.unregister_runtime(runtime).await.unwrap();
        delete_backend_user(&ctx.storage, other).await;
    })
    .await;
}

#[rstest]
#[case::different_owner(false)]
#[case::permission_revoked(true)]
#[actix_web::test]
async fn an_unauthorized_new_login_cannot_detach_a_pending_retrieval(#[case] revoked: bool) {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        query
            .reserve_retrieval(
                &ctx.context,
                &ctx.subject,
                None,
                block(&source, b"unchanged"),
            )
            .await
            .unwrap();
        let other = owner_user(&ctx.storage, &ctx.fixture).await;
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let actor = if revoked {
            context.replace_permission_backend(Arc::new(MockTreetopBackend::new()));
            ctx.user.principal_id
        } else {
            other.principal_id
        };
        let subject = ctx
            .storage
            .get_authentication_identity(actor)
            .await
            .unwrap()
            .into_parts()
            .0;
        let result =
            HistoryArchiveQuery::cancel_retrieval(&context, &subject, None, query.id(), &owner)
                .await;
        assert!(matches!(
            (revoked, result),
            (true, Err(ApiError::Forbidden(_))) | (false, Err(ApiError::NotFound(_)))
        ));
        let original = ctx
            .with_archive(ctx.storage.resume_history_archive_retrieval(
                query.id(),
                ctx.principal,
                HistoryArchiveRetrievalAccess::Inspect,
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(original.state(), HistoryArchiveRetrievalState::Waiting);
        ctx.storage.unregister_runtime(runtime).await.unwrap();
        delete_backend_user(&ctx.storage, other).await;
    })
    .await;
}

#[actix_web::test]
async fn cancelling_from_a_new_login_fences_a_prepared_original_read() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        let id = query.id();
        query
            .reserve_retrieval(
                &ctx.context,
                &ctx.subject,
                None,
                block(&source, b"prepared"),
            )
            .await
            .unwrap();
        record_for_consumer(ctx, &source, HistoryArchiveRetrievalObservation::Direct).await;
        let read = query
            .execute(&ctx.context, &ctx.subject, None)
            .await
            .unwrap();
        let (context, runtime, owner) = replacement_reader(ctx).await;
        HistoryArchiveQuery::cancel_retrieval(&context, &ctx.subject, None, id, &owner)
            .await
            .unwrap();
        assert!(matches!(
            read.access(&ctx.context, &ctx.subject, None).await,
            Err(ApiError::NotFound(_))
        ));
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}

#[actix_web::test]
async fn the_original_handle_waits_for_its_pending_provider_without_reserving_a_read() {
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        let id = query.id();
        query
            .reserve_retrieval(&ctx.context, &ctx.subject, None, block(&source, b"pending"))
            .await
            .unwrap();
        assert!(matches!(
            query.execute(&ctx.context, &ctx.subject, None).await,
            Err(ApiError::ServiceUnavailable(_))
        ));
        let pending = ctx
            .with_archive(ctx.storage.resume_history_archive_retrieval(
                id,
                ctx.principal,
                HistoryArchiveRetrievalAccess::Inspect,
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending.capture().reserved_read_bytes(), 0);
    })
    .await;
}

#[rstest]
#[case::shorter_provider_window(15)]
#[case::shorter_request_window(120)]
#[actix_web::test]
async fn repeated_ready_status_checks_preserve_the_budget_for_a_later_verified_read(
    #[case] minutes: i64,
) {
    use crate::services::archive::HistoryArchiveResumption;
    with_overflow_backend(async |ctx| {
        let (source, point) = published(ctx).await;
        let query = ctx.query(point).await;
        query
            .reserve_retrieval(&ctx.context, &ctx.subject, None, block(&source, b"inspect"))
            .await
            .unwrap();
        let id = query.id();
        drop(query);
        let (context, runtime, owner) = replacement_reader(ctx).await;
        let inspect =
            || HistoryArchiveQuery::retrieval_status(&context, &ctx.subject, None, id, &owner);
        let pending = inspect().await.unwrap();
        assert_eq!(pending.state(), HistoryArchiveRetrievalState::Waiting);
        assert_eq!(pending.source_readable_until(), None);
        let provider_until = chrono::DateTime::from_timestamp(
            (Utc::now() + TimeDelta::minutes(minutes)).timestamp(),
            0,
        )
        .unwrap();
        record_for_consumer(
            ctx,
            &source,
            HistoryArchiveRetrievalObservation::Temporary {
                until: provider_until,
            },
        )
        .await;
        let expected = pending.request_expires_at().min(provider_until);
        // Four reads exhaust the capture. A client may check progress more often.
        for _ in 0..5 {
            let status = inspect().await.unwrap();
            assert_eq!(status.capture_id(), id);
            assert_eq!(status.captured_at(), pending.captured_at());
            assert_eq!(status.request_expires_at(), pending.request_expires_at());
            assert_eq!(status.source_readable_until(), Some(expected));
        }
        let original = ctx
            .with_archive(ctx.storage.resume_history_archive_retrieval(
                id,
                ctx.principal,
                HistoryArchiveRetrievalAccess::Inspect,
                &ctx.archive_permit,
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(original.capture().reserved_read_bytes(), 0);
        let HistoryArchiveResumption::Read(read) =
            HistoryArchiveQuery::resume_retrieval(&context, &ctx.subject, None, id, owner)
                .await
                .unwrap()
        else {
            panic!("expected a verified row after polling")
        };
        let result = read.access(&context, &ctx.subject, None).await.unwrap();
        assert_eq!(
            result.row().unwrap().collection().id(),
            ctx.fixture.collection.id()
        );
        assert_eq!(result.available_until(), expected);
        ctx.storage.unregister_runtime(runtime).await.unwrap();
    })
    .await;
}
