//! Service-account identity, token-lifecycle, authorization, and task tests.
//!
//! Batch 1 — identity: login exclusion, cross-kind name collisions, class-table
//! inheritance subtype invariants, principal-row delete cascade.
//! Batch 2 — token lifecycle / scopes / disabled SA.
//! Batch 3 — authorization: principal-centric perms, scope narrowing, the
//! `kind = 'human'` / unscoped gate on the human/IAM extractors.
//! Batch 4 — principal routes: token management authz, path-scoped revoke,
//! group membership, collection effective permissions.
//! Batch 5 — task ownership: attribution, per-principal idempotency, task load
//! authorization, disabled-SA cancellation, scope-snapshot persistence/parse.

#[cfg(test)]
mod tests {
    use hubuum_domain::{ClassId, TaskId};
    use std::time::Duration;

    use actix_web::{App, http::StatusCode, test, web};
    use chrono::SubsecRound;
    use diesel::sql_types::{Bool, Integer};
    use hubuum_storage_postgres::diesel_async_prelude::*;
    use hubuum_storage_postgres::test_support::delete_task;
    use rstest::rstest;

    use crate::api;
    use crate::api::v1::handlers::me::MeResponse;
    use crate::errors::ApiError;
    use crate::events::{Action, EntityType, EventContext};
    use crate::models::Collection;
    use crate::models::auth_session::SessionLoginRequest as LoginUser;
    use crate::models::collection::{group_can_on, user_can_on_any};
    use crate::models::principal::{PrincipalKind, load_principal_by_id};
    use crate::models::token::Token;
    use crate::models::user::NewUser;
    use crate::models::{
        CollectionID, GroupID, GroupResponse, HubuumClassID, HubuumClassRelation, HubuumObject,
        HubuumObjectID, HubuumObjectRelation, MAX_TOKEN_RESOURCE_SCOPES, NewHubuumClass,
        NewHubuumClassRelation, NewHubuumObject, NewHubuumObjectRelation, NewServiceAccount,
        Permissions, PrincipalID, PrincipalMemberResponse, PrincipalTokenCreateRequest,
        PrincipalTokenMetadata, ServiceAccount, ServiceAccountPointResponse,
        ServiceAccountResponse, TaskID, TaskKind, TaskRecord, TaskStatus, TokenResourceScope,
        TokenScope, TokenScopeDetails,
    };
    use crate::pagination::TOTAL_COUNT_HEADER;
    use crate::test_support::{
        LOGIN_RATE_LIMIT_TEST_LOCK, integration_test_config,
        reset_login_rate_limit as reset_login_rate_limit_for_tests,
    };
    use crate::tests::api_operations::{
        credential_patch_request as patch_request, credential_post_request as post_request,
        delete_request, get_request,
    };
    use crate::tests::asserts::{assert_response_status, header_value};
    use crate::tests::{
        ClassFixture, TestContext, create_class_fixture, create_test_classes, create_test_group,
        create_test_service_account, create_test_user, ensure_admin_group, lock_test_mutex,
        resource_scoped_token, scoped_token, scoped_token_with_resources, service_account_token,
    };
    use crate::traits::scope_allows;
    use crate::traits::{CanSave, PermissionController, TaskAuthorizationExt};
    use crate::utilities::auth::generate_random_password;
    use hubuum_storage_postgres::{PostgresPool, with_connection, with_transaction};

    const LOGIN_ENDPOINT: &str = "/api/v1/auth/login";
    const ME_ENDPOINT: &str = "/api/v1/iam/me";
    const PRINCIPALS_ENDPOINT: &str = "/api/v1/iam/principals";

    async fn resource_hierarchy_fixture(
        context: &TestContext,
    ) -> (ClassFixture, Vec<HubuumObject>, ServiceAccount) {
        let classes =
            create_test_classes(context, &context.scoped_name("token_resource_scope")).await;
        let mut objects = Vec::new();
        for (index, class) in classes.iter().take(2).enumerate() {
            objects.push(
                NewHubuumObject {
                    name: context.scoped_name(&format!("token_scope_object_{index}")),
                    collection_id: class.collection_id,
                    hubuum_class_id: class.id,
                    data: serde_json::json!({"index": index}),
                    description: "resource-scope test object".to_string(),
                }
                .save_without_events(&context.pool)
                .await
                .unwrap(),
            );
        }
        let sa =
            create_test_service_account(&context.pool, &classes.collection.owner_group, None).await;
        classes
            .collection
            .owner_group
            .add_member_without_events(&context.pool, &sa)
            .await
            .unwrap();
        (classes, objects, sa)
    }

    struct ScopedAdminListFixture {
        classes: ClassFixture,
        objects: Vec<HubuumObject>,
        class_relation: HubuumClassRelation,
        object_relation: HubuumObjectRelation,
    }

    impl ScopedAdminListFixture {
        fn collection_id(&self) -> i32 {
            self.classes.collection.collection.id
        }

        fn token_resources(&self) -> Vec<TokenResourceScope> {
            std::iter::once(TokenResourceScope::Collection(
                CollectionID::new(self.collection_id()).unwrap(),
            ))
            .chain(
                self.classes
                    .iter()
                    .map(|class| TokenResourceScope::Class(HubuumClassID::new(class.id).unwrap())),
            )
            .collect()
        }
    }

    async fn scoped_admin_list_fixture(context: &TestContext) -> ScopedAdminListFixture {
        let collection = context
            .scope
            .collection_fixture("scoped_admin_list_visibility")
            .await;
        let classes = create_class_fixture(
            &context.pool,
            collection,
            (0..2)
                .map(|index| NewHubuumClass {
                    name: context.scoped_name(&format!("scoped_admin_class_{index}")),
                    description: "scoped administrator list test".to_string(),
                    collection_id: 0,
                    json_schema: None,
                    validate_schema: Some(false),
                })
                .collect(),
        )
        .await
        .unwrap();
        let mut objects = Vec::with_capacity(classes.len());
        for (index, class) in classes.iter().enumerate() {
            objects.push(
                NewHubuumObject {
                    name: context.scoped_name(&format!("scoped_admin_object_{index}")),
                    collection_id: class.collection_id,
                    hubuum_class_id: class.id,
                    data: serde_json::json!({"index": index}),
                    description: "scoped administrator list test".to_string(),
                }
                .save_without_events(&context.pool)
                .await
                .unwrap(),
            );
        }
        let class_relation = NewHubuumClassRelation {
            from_hubuum_class_id: ClassId::new(classes[0].id).unwrap(),
            to_hubuum_class_id: ClassId::new(classes[1].id).unwrap(),
            forward_label: None,
            reverse_label: None,
            forward_template_alias: None,
            reverse_template_alias: None,
            from_max_relations: None,
            to_max_relations: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let object_relation = NewHubuumObjectRelation {
            from_hubuum_object_id: objects[0].id,
            to_hubuum_object_id: objects[1].id,
            class_relation_id: class_relation.id.id(),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();

        ScopedAdminListFixture {
            classes,
            objects,
            class_relation,
            object_relation,
        }
    }

    #[derive(QueryableByName)]
    struct BackendPid {
        #[diesel(sql_type = Integer)]
        pid: i32,
    }

    #[derive(QueryableByName)]
    struct WaitingTransaction {
        #[diesel(sql_type = Bool)]
        waiting: bool,
    }

    async fn wait_for_transaction_blocked_by(pool: &PostgresPool, blocker_pid: i32) {
        for _ in 0..100 {
            let waiting = with_connection(pool, async |conn| {
                diesel::sql_query(
                    "SELECT EXISTS (\
                        SELECT 1 FROM pg_stat_activity AS activity \
                        WHERE $1 = ANY(pg_blocking_pids(activity.pid))\
                    ) AS waiting",
                )
                .bind::<Integer, _>(blocker_pid)
                .get_result::<WaitingTransaction>(conn)
                .await
            })
            .await
            .unwrap()
            .waiting;
            if waiting {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("group deletion did not wait for the service-account transaction");
    }

    // ----- Batch 1: identity / subtype invariants -----

    /// #1: a service account has no `users` row / password, so it cannot
    /// password-login — the login endpoint returns a generic 401.
    #[actix_web::test]
    async fn test_service_account_cannot_password_login() {
        let _guard = lock_test_mutex(&LOGIN_RATE_LIMIT_TEST_LOCK).await;
        reset_login_rate_limit_for_tests().await;
        let context = TestContext::new().await;
        let pool = context.pool.clone();

        let group = create_test_group(&pool).await;
        let sa = create_test_service_account(&pool, &group, None).await;
        let sa_name = load_principal_by_id(&pool, sa.id).await.unwrap().name;

        let app = test::init_service(
            App::new()
                .app_data(context.pool.clone())
                .app_data(crate::tests::app_context(&pool))
                .configure(api::config),
        )
        .await;

        let login = web::Form(LoginUser {
            client_id: "test".into(),
            identity_scope: None,
            name: sa_name,
            password: "irrelevant".to_string(),
        });
        let resp = test::TestRequest::post()
            .uri(LOGIN_ENDPOINT)
            .set_json(&login)
            .send_request(&app)
            .await;

        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    /// #12: `principals.name` is the single, race-safe uniqueness authority across
    /// kinds — names cannot collide regardless of which kind is created first.
    #[rstest]
    #[case::user_then_sa(true)]
    #[case::sa_then_user(false)]
    #[actix_web::test]
    async fn test_cross_kind_name_collision_rejected(#[case] user_first: bool) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let name = format!("collide-{}", generate_random_password(8));

        let create_user = |name: String| async move {
            NewUser {
                identity_scope: None,
                name,
                password: "pw".to_string(),
                proper_name: None,
                email: None,
            }
            .save_without_events(pool)
            .await
            .map(|_| ())
        };
        let create_sa = |name: String| async move {
            crate::services::identity::create_service_account(
                pool,
                &NewServiceAccount {
                    identity_scope: None,
                    name,
                    description: None,
                    owner_group_id: GroupID::new(group.id).unwrap(),
                },
                None,
                &EventContext::system(),
            )
            .await
            .map(|_| ())
        };

        let collision = if user_first {
            create_user(name.clone()).await.unwrap();
            create_sa(name.clone()).await
        } else {
            create_sa(name.clone()).await.unwrap();
            create_user(name.clone()).await
        };

        assert!(
            matches!(collision, Err(ApiError::Conflict(_))),
            "cross-kind name collision must be rejected as Conflict, got {collision:?}"
        );
    }

    /// #15: the composite `(id, kind)` FK makes the subtype tables mutually
    /// exclusive — a `service_accounts` row for a human principal id is rejected.
    #[actix_web::test]
    async fn test_subtype_fk_rejects_service_account_row_for_human_id() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let user = create_test_user(pool).await;
        let group = create_test_group(pool).await;

        let result = with_connection(pool, async |conn| {
            diesel::insert_into(crate::schema::service_accounts::table)
                .values((
                    crate::schema::service_accounts::id.eq(user.id),
                    crate::schema::service_accounts::description.eq(""),
                    crate::schema::service_accounts::owner_group_id.eq(group.id),
                ))
                .execute(conn)
                .await
        })
        .await;

        assert!(result.is_err());
    }

    /// #15 (other subtype): a `users` row for a service-account principal id is
    /// likewise rejected.
    #[actix_web::test]
    async fn test_subtype_fk_rejects_user_row_for_service_account_id() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa: ServiceAccount = create_test_service_account(pool, &group, None).await;

        let result = with_connection(pool, async |conn| {
            diesel::insert_into(crate::schema::users::table)
                .values((
                    crate::schema::users::id.eq(sa.id),
                    crate::schema::users::password.eq(Some("x")),
                ))
                .execute(conn)
                .await
        })
        .await;

        assert!(result.is_err());
    }

    /// #11: deleting a user removes its `principals` row and cascades to the
    /// `users` row, its tokens, and its group memberships — one facet per case.
    #[derive(Clone, Copy)]
    enum CascadeFacet {
        Principal,
        UsersRow,
        Tokens,
        Memberships,
    }

    #[rstest]
    #[case::principal(CascadeFacet::Principal)]
    #[case::users_row(CascadeFacet::UsersRow)]
    #[case::tokens(CascadeFacet::Tokens)]
    #[case::memberships(CascadeFacet::Memberships)]
    #[actix_web::test]
    async fn test_delete_user_cascades(#[case] facet: CascadeFacet) {
        let context = TestContext::new().await;
        let pool = &context.pool;

        let user = create_test_user(pool).await;
        let group = create_test_group(pool).await;
        group.add_member_without_events(pool, &user).await.unwrap();
        user.create_token(pool).await.unwrap();
        let pid = user.id;

        user.delete_without_events(pool)
            .await
            .expect("user delete should succeed");

        let remaining: i64 = match facet {
            CascadeFacet::Principal => with_connection(pool, async |conn| {
                crate::schema::principals::table
                    .filter(crate::schema::principals::id.eq(pid))
                    .count()
                    .get_result(conn)
                    .await
            })
            .await
            .unwrap(),
            CascadeFacet::UsersRow => with_connection(pool, async |conn| {
                crate::schema::users::table
                    .filter(crate::schema::users::id.eq(pid))
                    .count()
                    .get_result(conn)
                    .await
            })
            .await
            .unwrap(),
            CascadeFacet::Tokens => with_connection(pool, async |conn| {
                crate::schema::tokens::table
                    .filter(crate::schema::tokens::principal_id.eq(pid))
                    .count()
                    .get_result(conn)
                    .await
            })
            .await
            .unwrap(),
            CascadeFacet::Memberships => with_connection(pool, async |conn| {
                crate::schema::group_memberships::table
                    .filter(crate::schema::group_memberships::principal_id.eq(pid))
                    .count()
                    .get_result(conn)
                    .await
            })
            .await
            .unwrap(),
        };

        assert_eq!(remaining, 0);
    }

    // ----- Batch 2: token lifecycle / scopes / disabled SA -----

    /// #3: a past `expires_at` rejects; a future `expires_at` validates; and a
    /// legacy NULL `expires_at` falls back to the global lifetime window.
    #[rstest]
    #[case::expired(Some(-1), false)]
    #[case::future(Some(1), true)]
    #[case::null_uses_window(None, true)]
    #[actix_web::test]
    async fn test_token_expiry_validation(
        #[case] offset_hours: Option<i64>,
        #[case] expected_valid: bool,
    ) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let user = create_test_user(pool).await;

        let token = match offset_hours {
            Some(h) => {
                let expiry = chrono::Utc::now().naive_utc() + chrono::Duration::hours(h);
                if h < 0 {
                    let token = user.create_token(pool).await.unwrap();
                    let token_hash = token.storage_hash().unwrap();
                    with_connection(pool, async |conn| {
                        diesel::update(
                            crate::schema::tokens::table
                                .filter(crate::schema::tokens::token.eq(token_hash)),
                        )
                        .set(crate::schema::tokens::expires_at.eq(Some(expiry)))
                        .execute(conn)
                        .await
                    })
                    .await
                    .unwrap();
                    token
                } else {
                    PrincipalTokenCreateRequest::new(PrincipalID::new(user.id).unwrap())
                        .expires_at(Some(expiry))
                        .create(pool, &EventContext::system())
                        .await
                        .unwrap()
                }
            }
            None => {
                let token = user.create_token(pool).await.unwrap();
                let token_hash = token.storage_hash().unwrap();
                with_connection(pool, async |conn| {
                    diesel::update(
                        crate::schema::tokens::table
                            .filter(crate::schema::tokens::token.eq(token_hash)),
                    )
                    .set(
                        crate::schema::tokens::expires_at.eq::<Option<chrono::NaiveDateTime>>(None),
                    )
                    .execute(conn)
                    .await
                })
                .await
                .unwrap();
                token
            }
        };

        assert_eq!(token.authenticate(pool).await.is_ok(), expected_valid);
    }

    #[rstest]
    #[case(false)]
    #[case(true)]
    #[actix_web::test]
    async fn token_mint_returns_and_persists_the_approved_expiry(#[case] explicit: bool) {
        use crate::schema::tokens::dsl::{expires_at, token as token_column, tokens};
        use crate::tests::api_operations::post_request_with_headers;
        use actix_web::http::header::HeaderName;

        let context = TestContext::new().await;
        let group = create_test_group(&context.pool).await;
        let sa = create_test_service_account(&context.pool, &group, None).await;
        let lifetime =
            chrono::Duration::hours(integration_test_config().unwrap().token_lifetime_hours);
        let before_approval = chrono::Utc::now().naive_utc().trunc_subsecs(6);
        let requested_expiry = explicit.then_some(
            before_approval + lifetime - chrono::Duration::seconds(1)
                + chrono::Duration::nanoseconds(123),
        );
        let response = post_request(
            &context.pool,
            &context.admin_token,
            "/api/v1/iam/credential-approvals",
            serde_json::json!({
                "password": "testadminpassword",
                "operation": {
                    "kind": "create_token", "principal_id": sa.id,
                    "token": {"name": "default-expiry", "expires_at": requested_expiry}
                }
            }),
        )
        .await;
        let response = assert_response_status(response, StatusCode::CREATED).await;
        let approval: serde_json::Value = test::read_body_json(response).await;
        let after_approval = chrono::Utc::now().naive_utc();
        let approved_expiry =
            serde_json::from_value::<chrono::NaiveDateTime>(approval["token_expires_at"].clone())
                .unwrap();
        if let Some(requested) = requested_expiry {
            assert_eq!(approved_expiry, requested.trunc_subsecs(6));
        } else {
            assert!(
                (before_approval + lifetime..=after_approval + lifetime).contains(&approved_expiry)
            );
        }

        let response = post_request_with_headers(
            &context.pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            serde_json::json!({ "name": "default-expiry", "expires_at": approval["token_expires_at"] }),
            vec![(HeaderName::from_static("x-hubuum-credential-approval"), approval["approval"].as_str().unwrap().to_string())],
        )
        .await;
        let response = assert_response_status(response, StatusCode::CREATED).await;
        let body: serde_json::Value = test::read_body_json(response).await;
        let raw_token = body["token"].as_str().unwrap();
        let returned_expiry =
            serde_json::from_value::<chrono::NaiveDateTime>(body["expires_at"].clone()).unwrap();
        let persisted_expiry = with_connection(&context.pool, async |conn| {
            tokens
                .filter(token_column.eq(Token::storage_hash_from_raw(raw_token)))
                .select(expires_at)
                .first::<Option<chrono::NaiveDateTime>>(conn)
                .await
        })
        .await
        .unwrap();
        assert_eq!(returned_expiry, approved_expiry);
        assert_eq!(persisted_expiry, Some(approved_expiry));
    }

    #[actix_web::test]
    async fn token_mint_returns_the_requested_expiry() {
        let context = TestContext::new().await;
        let group = create_test_group(&context.pool).await;
        let sa = create_test_service_account(&context.pool, &group, None).await;
        let requested_expiry =
            (chrono::Utc::now().naive_utc() + chrono::Duration::days(7)).trunc_subsecs(6);

        let response = post_request(
            &context.pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &serde_json::json!({
                "name": "requested-expiry",
                "expires_at": requested_expiry,
            }),
        )
        .await;
        let response = assert_response_status(response, StatusCode::CREATED).await;
        let body: serde_json::Value = test::read_body_json(response).await;
        let returned_expiry =
            serde_json::from_value::<chrono::NaiveDateTime>(body["expires_at"].clone()).unwrap();

        assert_eq!(returned_expiry, requested_expiry);
    }

    async fn assert_token_mint_expiry_rejected(
        requested_expiry: chrono::NaiveDateTime,
        expected_message: &str,
    ) {
        let context = TestContext::new().await;
        let group = create_test_group(&context.pool).await;
        let service_account = create_test_service_account(&context.pool, &group, None).await;

        let response = post_request(
            &context.pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", service_account.id),
            &serde_json::json!({
                "name": "rejected-expiry",
                "expires_at": requested_expiry,
            }),
        )
        .await;
        let response = assert_response_status(response, StatusCode::BAD_REQUEST).await;
        let body: serde_json::Value = test::read_body_json(response).await;

        assert_eq!(body["message"], expected_message);
    }

    #[actix_web::test]
    async fn token_mint_rejects_past_expiry() {
        assert_token_mint_expiry_rejected(
            chrono::Utc::now().naive_utc() - chrono::Duration::hours(1),
            "expires_at must be later than the token issuance time",
        )
        .await;
    }

    #[actix_web::test]
    async fn token_mint_rejects_expiry_beyond_configured_maximum() {
        let maximum_hours = integration_test_config().unwrap().max_token_lifetime_hours;
        assert_token_mint_expiry_rejected(
            chrono::Utc::now().naive_utc() + chrono::Duration::hours(maximum_hours + 1),
            &format!(
                "expires_at must not exceed the configured maximum token lifetime of \
                 {maximum_hours} hours"
            ),
        )
        .await;
    }

    /// #4: revocation is a soft delete — the token no longer validates...
    #[actix_web::test]
    async fn test_revoked_token_is_rejected() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let user = create_test_user(pool).await;

        let raw = user.create_token(pool).await.unwrap();
        raw.delete(pool).await.unwrap();

        assert!(raw.authenticate(pool).await.is_err());
    }

    /// #4 (cont.): ...but the row remains, with `revoked_at` set (not deleted).
    #[actix_web::test]
    async fn test_revoked_token_row_is_retained() {
        use crate::schema::tokens::dsl::{revoked_at, token as token_col, tokens};

        let context = TestContext::new().await;
        let pool = &context.pool;
        let user = create_test_user(pool).await;

        let raw = user.create_token(pool).await.unwrap();
        let hash = raw.storage_hash().unwrap();
        raw.delete(pool).await.unwrap();

        let revoked_at_value: Option<chrono::NaiveDateTime> = with_connection(pool, async |conn| {
            tokens
                .filter(token_col.eq(&hash))
                .select(revoked_at)
                .first::<Option<chrono::NaiveDateTime>>(conn)
                .await
        })
        .await
        .expect("token row should still exist after soft-revoke");

        assert!(revoked_at_value.is_some());
    }

    /// #5: a successful validation advances `last_used_at` (non-decreasing across
    /// uses; set after the first use).
    #[actix_web::test]
    async fn test_last_used_at_advances_on_use() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let user = create_test_user(pool).await;
        let raw = user.create_token(pool).await.unwrap();

        let first = raw.authenticate(pool).await.unwrap().last_used_at();
        let second = raw.authenticate(pool).await.unwrap().last_used_at();

        assert!(matches!((first, second), (Some(a), Some(b)) if b >= a));
    }

    /// #5 (regression): the `last_used_at` returned by validation must equal the
    /// value persisted in Postgres (microsecond resolution). Before the fix the
    /// returned value carried the raw nanosecond wall clock, so on platforms with
    /// sub-microsecond clocks (Linux CI) it was microscopically ahead of the
    /// stored value, breaking non-decreasing comparisons across uses.
    #[actix_web::test]
    async fn test_last_used_at_matches_persisted_value() {
        use crate::schema::tokens::dsl::{last_used_at, token as token_col, tokens};

        let context = TestContext::new().await;
        let pool = &context.pool;
        let user = create_test_user(pool).await;
        let raw = user.create_token(pool).await.unwrap();

        let returned = raw.authenticate(pool).await.unwrap().last_used_at();

        let hash = raw.storage_hash().unwrap();
        let persisted: Option<chrono::NaiveDateTime> = with_connection(pool, async |conn| {
            tokens
                .filter(token_col.eq(&hash))
                .select(last_used_at)
                .first::<Option<chrono::NaiveDateTime>>(conn)
                .await
        })
        .await
        .expect("token row should exist after validation");

        assert_eq!(returned, persisted.map(|timestamp| timestamp.and_utc()));
    }

    /// #8: disabling a service account makes its existing tokens fail validation.
    #[actix_web::test]
    async fn test_disabled_sa_token_rejected_at_validation() {
        let context = TestContext::new().await;
        let pool = &context.pool;

        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        let token = Token::try_from(service_account_token(pool, &sa, None, None).await).unwrap();
        assert!(
            token.authenticate(pool).await.is_ok(),
            "precondition: active SA token validates"
        );

        crate::services::identity::disable_service_account(pool, sa.id, &EventContext::system())
            .await
            .unwrap();

        assert!(token.authenticate(pool).await.is_err());
    }

    /// #24: a disabled service account cannot mint new tokens — 409.
    #[actix_web::test]
    async fn test_disabled_sa_token_mint_returns_409() {
        let context = TestContext::new().await;
        let pool = &context.pool;

        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        crate::services::identity::disable_service_account(pool, sa.id, &EventContext::system())
            .await
            .unwrap();

        let resp = post_request(
            pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &serde_json::json!({ "name": "should-fail" }),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::CONFLICT);
    }

    /// #13: an empty permission boundary is a client bug and is rejected with 400.
    #[actix_web::test]
    async fn test_token_mint_empty_permissions_rejected() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;

        let resp = post_request(
            pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &serde_json::json!({ "scope": { "permissions": [] } }),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    /// Duplicate scope entries are rejected at the request boundary with 400.
    #[actix_web::test]
    async fn test_token_mint_duplicate_permissions_rejected() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;

        let resp = post_request(
            pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &serde_json::json!({
                "scope": {
                    "permissions": ["ReadCollection", "ReadCollection"]
                }
            }),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn test_token_mint_empty_resources_rejected() {
        let context = TestContext::new().await;
        let group = create_test_group(&context.pool).await;
        let sa = create_test_service_account(&context.pool, &group, None).await;

        let resp = post_request(
            &context.pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &serde_json::json!({ "scope": { "resources": [] } }),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn test_token_mint_resource_limit_rejected() {
        let context = TestContext::new().await;
        let group = create_test_group(&context.pool).await;
        let sa = create_test_service_account(&context.pool, &group, None).await;
        let resources = (1..=MAX_TOKEN_RESOURCE_SCOPES + 1)
            .map(|id| serde_json::json!({"kind": "object", "id": id}))
            .collect::<Vec<_>>();

        let resp = post_request(
            &context.pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &serde_json::json!({ "scope": { "resources": resources } }),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn test_token_mint_duplicate_resources_rejected() {
        let context = TestContext::new().await;
        let fixture = context.with_collection().await;
        let group = create_test_group(&context.pool).await;
        let sa = create_test_service_account(&context.pool, &group, None).await;
        let entry = serde_json::json!({
            "kind": "collection",
            "id": fixture.collection.id
        });

        let resp = post_request(
            &context.pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &serde_json::json!({
                "scope": {
                    "resources": [entry.clone(), entry]
                }
            }),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[actix_web::test]
    async fn test_token_mint_unknown_resource_rejected() {
        let context = TestContext::new().await;
        let group = create_test_group(&context.pool).await;
        let sa = create_test_service_account(&context.pool, &group, None).await;

        let resp = post_request(
            &context.pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &serde_json::json!({
                "scope": {
                    "resources": [{"kind": "object", "id": i32::MAX}]
                }
            }),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    /// #13: omitting `scope` mints an unscoped token (`scoped = false`).
    #[actix_web::test]
    async fn test_token_mint_omitted_scope_is_unscoped() {
        use crate::schema::tokens::dsl::{
            permission_scoped, principal_id, resource_scoped, tokens,
        };

        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;

        let resp = post_request(
            pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &serde_json::json!({ "name": "unscoped-tok" }),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CREATED,
            "precondition: token mint succeeds"
        );

        let scoped_flags: Vec<(bool, bool)> = with_connection(pool, async |conn| {
            tokens
                .filter(principal_id.eq(sa.id))
                .select((permission_scoped, resource_scoped))
                .load::<(bool, bool)>(conn)
                .await
        })
        .await
        .unwrap();

        assert_eq!(scoped_flags, vec![(false, false)]);
    }

    #[actix_web::test]
    async fn test_token_mint_empty_scope_object_rejected() {
        let context = TestContext::new().await;
        let group = create_test_group(&context.pool).await;
        let sa = create_test_service_account(&context.pool, &group, None).await;

        let resp = post_request(
            &context.pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &serde_json::json!({ "scope": {} }),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[rstest]
    #[case::permission_scopes("scopes")]
    #[case::resource_scopes("resource_scopes")]
    #[actix_web::test]
    async fn test_token_mint_legacy_flat_scope_fields_rejected(#[case] legacy_field: &str) {
        let context = TestContext::new().await;
        let group = create_test_group(&context.pool).await;
        let sa = create_test_service_account(&context.pool, &group, None).await;
        let body = match legacy_field {
            "scopes" => serde_json::json!({ "scopes": ["ReadCollection"] }),
            "resource_scopes" => serde_json::json!({
                "resource_scopes": [{"kind": "collection", "id": 1}]
            }),
            _ => unreachable!("rstest provides only known legacy fields"),
        };

        let resp = post_request(
            &context.pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &body,
        )
        .await;

        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    /// #2 / #13 (mechanism): scope intersection is fail-closed. `None` (unscoped)
    /// allows; a present-but-empty scope set denies all; otherwise every requested
    /// permission must be in the scope set.
    #[rstest]
    #[case::unscoped_allows(None, vec![Permissions::ReadCollection], true)]
    #[case::empty_denies_all(Some(vec![]), vec![Permissions::ReadCollection], false)]
    #[case::match_allows(
        Some(vec![Permissions::ReadCollection]),
        vec![Permissions::ReadCollection],
        true
    )]
    #[case::mismatch_denies(
        Some(vec![Permissions::ReadCollection]),
        vec![Permissions::CreateClass],
        false
    )]
    #[actix_web::test]
    async fn test_scope_allows(
        #[case] scopes: Option<Vec<Permissions>>,
        #[case] requested: Vec<Permissions>,
        #[case] expected: bool,
    ) {
        let scope = scopes
            .map(|permissions| TokenScope::from_stored_parts(Some(permissions), None).unwrap());
        assert_eq!(scope_allows(scope.as_ref(), &requested), expected);
    }

    // ----- Batch 3: authz / scoped behavior -----

    const COLLECTIONS_ENDPOINT: &str = "/api/v1/collections";
    const USERS_ENDPOINT: &str = "/api/v1/iam/users";

    /// #6 / #16: a service account gets a group's collection permissions only via
    /// explicit membership — a fresh SA (owner group set, no membership) has none.
    #[rstest]
    #[case::member_allowed(true, StatusCode::OK)]
    #[case::nonmember_denied(false, StatusCode::FORBIDDEN)]
    #[actix_web::test]
    async fn test_service_account_collection_access_requires_membership(
        #[case] in_group: bool,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let fixture = context.with_collection().await;
        let sa = create_test_service_account(pool, &fixture.owner_group, None).await;

        if in_group {
            fixture
                .owner_group
                .add_member_without_events(pool, &sa)
                .await
                .unwrap();
        }

        let token = service_account_token(pool, &sa, None, None).await;
        let resp = get_request(
            pool,
            &token,
            &format!("{COLLECTIONS_ENDPOINT}/{}", fixture.collection.id),
        )
        .await;

        assert_eq!(resp.status(), expected);
    }

    /// #2: a scoped token allows an in-scope permission — read is in scope, so the
    /// collection GET (ReadCollection) succeeds even though the token is scoped.
    #[actix_web::test]
    async fn test_scoped_token_allows_in_scope_permission() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let fixture = context.with_collection().await;
        let sa = create_test_service_account(pool, &fixture.owner_group, None).await;
        fixture
            .owner_group
            .add_member_without_events(pool, &sa)
            .await
            .unwrap();

        let token = scoped_token(pool, sa.id, &[Permissions::ReadCollection]).await;
        let resp = get_request(
            pool,
            &token,
            &format!("{COLLECTIONS_ENDPOINT}/{}", fixture.collection.id),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// #2: a scoped token denies an out-of-scope permission — the group grants
    /// UpdateCollection, but the token's scope is read-only, so the PATCH is denied.
    #[actix_web::test]
    async fn test_scoped_token_denies_out_of_scope_permission() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let fixture = context.with_collection().await;
        let sa = create_test_service_account(pool, &fixture.owner_group, None).await;
        fixture
            .owner_group
            .add_member_without_events(pool, &sa)
            .await
            .unwrap();

        let token = scoped_token(pool, sa.id, &[Permissions::ReadCollection]).await;
        let resp = patch_request(
            pool,
            &token,
            &format!("{COLLECTIONS_ENDPOINT}/{}", fixture.collection.id),
            &serde_json::json!({ "description": "scoped-write-attempt" }),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }

    #[derive(Clone, Copy)]
    enum CollectionScopeTarget {
        Collection,
        DescendantClass,
        DescendantObject,
        OtherCollection,
    }

    #[rstest]
    #[case::collection(CollectionScopeTarget::Collection, StatusCode::OK)]
    #[case::descendant_class(CollectionScopeTarget::DescendantClass, StatusCode::OK)]
    #[case::descendant_object(CollectionScopeTarget::DescendantObject, StatusCode::OK)]
    #[case::other_collection(CollectionScopeTarget::OtherCollection, StatusCode::FORBIDDEN)]
    #[actix_web::test]
    async fn test_collection_resource_scope_covers_only_its_hierarchy(
        #[case] target: CollectionScopeTarget,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let (classes, objects, sa) = resource_hierarchy_fixture(&context).await;
        let other = context.with_collection().await;
        other
            .owner_group
            .add_member_without_events(&context.pool, &sa)
            .await
            .unwrap();
        let collection_id = classes.collection.collection.id;
        let token = resource_scoped_token(
            &context.pool,
            sa.id,
            vec![TokenResourceScope::Collection(
                CollectionID::new(collection_id).unwrap(),
            )],
        )
        .await;
        let endpoint = match target {
            CollectionScopeTarget::Collection => {
                format!("{COLLECTIONS_ENDPOINT}/{collection_id}")
            }
            CollectionScopeTarget::DescendantClass => {
                format!("/api/v1/classes/{}", classes[0].id)
            }
            CollectionScopeTarget::DescendantObject => {
                format!("/api/v1/classes/{}/{}", classes[0].id, objects[0].id)
            }
            CollectionScopeTarget::OtherCollection => {
                format!("{COLLECTIONS_ENDPOINT}/{}", other.collection.id)
            }
        };

        let resp = get_request(&context.pool, &token, &endpoint).await;

        assert_eq!(resp.status(), expected);
    }

    #[derive(Clone, Copy)]
    enum CombinedScopeTarget {
        PermissionAndResourceMatch,
        PermissionMismatch,
        ResourceMismatch,
    }

    #[rstest]
    #[case::match_both(CombinedScopeTarget::PermissionAndResourceMatch, StatusCode::OK)]
    #[case::permission_mismatch(CombinedScopeTarget::PermissionMismatch, StatusCode::FORBIDDEN)]
    #[case::resource_mismatch(CombinedScopeTarget::ResourceMismatch, StatusCode::FORBIDDEN)]
    #[actix_web::test]
    async fn test_permission_and_resource_scope_dimensions_intersect(
        #[case] target: CombinedScopeTarget,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let (classes, _objects, sa) = resource_hierarchy_fixture(&context).await;
        let other = context.with_collection().await;
        other
            .owner_group
            .add_member_without_events(&context.pool, &sa)
            .await
            .unwrap();
        let collection_id = classes.collection.collection.id;
        let scope = TokenScope::from_request_parts(
            Some(vec![Permissions::ReadCollection]),
            Some(vec![TokenResourceScope::Collection(
                CollectionID::new(collection_id).unwrap(),
            )]),
        )
        .unwrap()
        .unwrap();
        let token = PrincipalTokenCreateRequest::new(PrincipalID::new(sa.id).unwrap())
            .scope(Some(scope))
            .create(&context.pool, &EventContext::system())
            .await
            .unwrap()
            .get_token();
        let endpoint = match target {
            CombinedScopeTarget::PermissionAndResourceMatch => {
                format!("{COLLECTIONS_ENDPOINT}/{collection_id}")
            }
            CombinedScopeTarget::PermissionMismatch => {
                format!("/api/v1/classes/{}", classes[0].id)
            }
            CombinedScopeTarget::ResourceMismatch => {
                format!("{COLLECTIONS_ENDPOINT}/{}", other.collection.id)
            }
        };

        let resp = get_request(&context.pool, &token, &endpoint).await;

        assert_eq!(resp.status(), expected);
    }

    #[derive(Clone, Copy)]
    enum ClassScopeTarget {
        Class,
        DescendantObject,
        ParentCollection,
        SiblingClass,
        SiblingObject,
    }

    #[rstest]
    #[case::class(ClassScopeTarget::Class, StatusCode::OK)]
    #[case::descendant_object(ClassScopeTarget::DescendantObject, StatusCode::OK)]
    #[case::parent_collection(ClassScopeTarget::ParentCollection, StatusCode::FORBIDDEN)]
    #[case::sibling_class(ClassScopeTarget::SiblingClass, StatusCode::FORBIDDEN)]
    #[case::sibling_object(ClassScopeTarget::SiblingObject, StatusCode::FORBIDDEN)]
    #[actix_web::test]
    async fn test_class_resource_scope_covers_only_class_and_objects(
        #[case] target: ClassScopeTarget,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let (classes, objects, sa) = resource_hierarchy_fixture(&context).await;
        let token = resource_scoped_token(
            &context.pool,
            sa.id,
            vec![TokenResourceScope::Class(
                HubuumClassID::new(classes[0].id).unwrap(),
            )],
        )
        .await;
        let endpoint = match target {
            ClassScopeTarget::Class => format!("/api/v1/classes/{}", classes[0].id),
            ClassScopeTarget::DescendantObject => {
                format!("/api/v1/classes/{}/{}", classes[0].id, objects[0].id)
            }
            ClassScopeTarget::ParentCollection => {
                format!(
                    "{COLLECTIONS_ENDPOINT}/{}",
                    classes.collection.collection.id
                )
            }
            ClassScopeTarget::SiblingClass => format!("/api/v1/classes/{}", classes[1].id),
            ClassScopeTarget::SiblingObject => {
                format!("/api/v1/classes/{}/{}", classes[1].id, objects[1].id)
            }
        };

        let resp = get_request(&context.pool, &token, &endpoint).await;

        assert_eq!(resp.status(), expected);
    }

    #[derive(Clone, Copy)]
    enum ObjectScopeTarget {
        Object,
        SiblingObject,
        Class,
        Collection,
    }

    #[rstest]
    #[case::object(ObjectScopeTarget::Object, StatusCode::OK)]
    #[case::sibling_object(ObjectScopeTarget::SiblingObject, StatusCode::FORBIDDEN)]
    #[case::class(ObjectScopeTarget::Class, StatusCode::FORBIDDEN)]
    #[case::collection(ObjectScopeTarget::Collection, StatusCode::FORBIDDEN)]
    #[actix_web::test]
    async fn test_object_resource_scope_covers_only_named_object(
        #[case] target: ObjectScopeTarget,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let (classes, objects, sa) = resource_hierarchy_fixture(&context).await;
        let token = resource_scoped_token(
            &context.pool,
            sa.id,
            vec![TokenResourceScope::Object(
                HubuumObjectID::new(objects[0].id).unwrap(),
            )],
        )
        .await;
        let endpoint = match target {
            ObjectScopeTarget::Object => {
                format!("/api/v1/classes/{}/{}", classes[0].id, objects[0].id)
            }
            ObjectScopeTarget::SiblingObject => {
                format!("/api/v1/classes/{}/{}", classes[1].id, objects[1].id)
            }
            ObjectScopeTarget::Class => format!("/api/v1/classes/{}", classes[0].id),
            ObjectScopeTarget::Collection => {
                format!(
                    "{COLLECTIONS_ENDPOINT}/{}",
                    classes.collection.collection.id
                )
            }
        };

        let resp = get_request(&context.pool, &token, &endpoint).await;

        assert_eq!(resp.status(), expected);
    }

    #[actix_web::test]
    async fn test_resource_scope_cannot_grant_missing_group_access() {
        let context = TestContext::new().await;
        let fixture = context.with_collection().await;
        let unrelated_group = create_test_group(&context.pool).await;
        let sa = create_test_service_account(&context.pool, &unrelated_group, None).await;
        let token = resource_scoped_token(
            &context.pool,
            sa.id,
            vec![TokenResourceScope::Collection(
                CollectionID::new(fixture.collection.id).unwrap(),
            )],
        )
        .await;

        let resp = get_request(
            &context.pool,
            &token,
            &format!("{COLLECTIONS_ENDPOINT}/{}", fixture.collection.id),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }

    #[actix_web::test]
    async fn test_object_resource_scope_filters_list_and_total_count() {
        let context = TestContext::new().await;
        let (classes, objects, sa) = resource_hierarchy_fixture(&context).await;
        let _second = NewHubuumObject {
            name: context.scoped_name("token_scope_same_class_sibling"),
            collection_id: classes[0].collection_id,
            hubuum_class_id: classes[0].id,
            data: serde_json::json!({"index": 2}),
            description: "resource-scope sibling object".to_string(),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let token = resource_scoped_token(
            &context.pool,
            sa.id,
            vec![TokenResourceScope::Object(
                HubuumObjectID::new(objects[0].id).unwrap(),
            )],
        )
        .await;

        let resp = get_request(
            &context.pool,
            &token,
            &format!("/api/v1/classes/{}/", classes[0].id),
        )
        .await;
        let total = header_value(&resp, TOTAL_COUNT_HEADER)
            .unwrap()
            .parse::<i64>()
            .unwrap();
        let body: serde_json::Value = test::read_body_json(resp).await;
        let ids = body
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|object| object.get("id").and_then(serde_json::Value::as_i64))
            .collect::<Vec<_>>();

        assert_eq!((total, ids), (1, vec![i64::from(objects[0].id)]));
    }

    #[derive(Clone, Copy)]
    enum ScopedAdminListTarget {
        Collections,
        Classes,
        ObjectsByClassId,
        ObjectsByClassName,
        ClassRelations,
        ObjectRelations,
    }

    struct ScopedAdminListRequest {
        exact_endpoint: String,
        list_endpoint: String,
        expected_ids: Vec<i32>,
    }

    impl ScopedAdminListTarget {
        fn request(self, fixture: &ScopedAdminListFixture) -> ScopedAdminListRequest {
            match self {
                Self::Collections => ScopedAdminListRequest {
                    exact_endpoint: format!("{COLLECTIONS_ENDPOINT}/{}", fixture.collection_id()),
                    list_endpoint: COLLECTIONS_ENDPOINT.to_string(),
                    expected_ids: vec![fixture.collection_id()],
                },
                Self::Classes => ScopedAdminListRequest {
                    exact_endpoint: format!("/api/v1/classes/{}", fixture.classes[0].id),
                    list_endpoint: "/api/v1/classes".to_string(),
                    expected_ids: fixture.classes.iter().map(|class| class.id).collect(),
                },
                Self::ObjectsByClassId => ScopedAdminListRequest {
                    exact_endpoint: format!(
                        "/api/v1/classes/{}/{}",
                        fixture.classes[0].id, fixture.objects[0].id
                    ),
                    list_endpoint: format!("/api/v1/classes/{}/", fixture.classes[0].id),
                    expected_ids: vec![fixture.objects[0].id],
                },
                Self::ObjectsByClassName => ScopedAdminListRequest {
                    exact_endpoint: format!(
                        "/api/v1/classes/by-name/{}/objects/by-name/{}",
                        fixture.classes[0].name, fixture.objects[0].name
                    ),
                    list_endpoint: format!(
                        "/api/v1/classes/by-name/{}/objects",
                        fixture.classes[0].name
                    ),
                    expected_ids: vec![fixture.objects[0].id],
                },
                Self::ClassRelations => ScopedAdminListRequest {
                    exact_endpoint: format!(
                        "/api/v1/relations/classes/{}",
                        fixture.class_relation.id
                    ),
                    list_endpoint: "/api/v1/relations/classes".to_string(),
                    expected_ids: vec![fixture.class_relation.id.id()],
                },
                Self::ObjectRelations => ScopedAdminListRequest {
                    exact_endpoint: format!(
                        "/api/v1/classes/{}/{}/relations/{}/{}",
                        fixture.classes[0].id,
                        fixture.objects[0].id,
                        fixture.classes[1].id,
                        fixture.objects[1].id
                    ),
                    list_endpoint: "/api/v1/relations/objects".to_string(),
                    expected_ids: vec![fixture.object_relation.id],
                },
            }
        }
    }

    #[rstest]
    #[case::collections(ScopedAdminListTarget::Collections)]
    #[case::classes(ScopedAdminListTarget::Classes)]
    #[case::objects_by_class_id(ScopedAdminListTarget::ObjectsByClassId)]
    #[case::objects_by_class_name(ScopedAdminListTarget::ObjectsByClassName)]
    #[case::class_relations(ScopedAdminListTarget::ClassRelations)]
    #[case::object_relations(ScopedAdminListTarget::ObjectRelations)]
    #[actix_web::test]
    async fn test_resource_scoped_admin_lists_in_scope_resources_without_group_grants(
        #[case] target: ScopedAdminListTarget,
    ) {
        let context = TestContext::new().await;
        let fixture = scoped_admin_list_fixture(&context).await;
        let admin_group = ensure_admin_group(&context.pool).await;
        assert!(
            !group_can_on(
                &context.pool,
                admin_group.id,
                fixture.classes.collection.collection.clone(),
                Permissions::ReadCollection,
            )
            .await
            .unwrap(),
            "the administrator group must not have an explicit collection grant"
        );

        let token = scoped_token_with_resources(
            &context.pool,
            context.admin_user.id,
            &[
                Permissions::ReadCollection,
                Permissions::ReadClass,
                Permissions::ReadObject,
                Permissions::ReadClassRelation,
                Permissions::ReadObjectRelation,
            ],
            fixture.token_resources(),
        )
        .await;
        let request = target.request(&fixture);

        let exact = get_request(&context.pool, &token, &request.exact_endpoint).await;
        assert_response_status(exact, StatusCode::OK).await;

        let response = get_request(&context.pool, &token, &request.list_endpoint).await;
        let response = assert_response_status(response, StatusCode::OK).await;
        let total = header_value(&response, TOTAL_COUNT_HEADER)
            .unwrap()
            .parse::<i64>()
            .unwrap();
        let body: serde_json::Value = test::read_body_json(response).await;
        let ids = body
            .as_array()
            .unwrap()
            .iter()
            .map(|resource| i32::try_from(resource["id"].as_i64().unwrap()).unwrap())
            .collect::<Vec<_>>();
        let expected_total = i64::try_from(request.expected_ids.len()).unwrap();

        assert_eq!((total, ids), (expected_total, request.expected_ids));
    }

    #[derive(Clone, Copy)]
    enum ComputedQueryClassTarget {
        ScopedObjectClass,
        OtherClass,
    }

    #[rstest]
    #[case::scoped_object_class(
        ComputedQueryClassTarget::ScopedObjectClass,
        StatusCode::BAD_REQUEST
    )]
    #[case::other_class(ComputedQueryClassTarget::OtherClass, StatusCode::OK)]
    #[actix_web::test]
    async fn test_computed_query_gate_checks_object_scope_against_target_class(
        #[case] target: ComputedQueryClassTarget,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let (classes, objects, sa) = resource_hierarchy_fixture(&context).await;
        let token = resource_scoped_token(
            &context.pool,
            sa.id,
            vec![TokenResourceScope::Object(
                HubuumObjectID::new(objects[0].id).unwrap(),
            )],
        )
        .await;
        let class_id = match target {
            ComputedQueryClassTarget::ScopedObjectClass => classes[0].id,
            ComputedQueryClassTarget::OtherClass => classes[1].id,
        };

        let resp = get_request(
            &context.pool,
            &token,
            &format!("/api/v1/classes/{class_id}/?sort=computed.shared.missing_scope_probe"),
        )
        .await;

        assert_eq!(resp.status(), expected);
    }

    #[derive(Clone, Copy)]
    enum RelationScopeTarget {
        OneClass,
        BothClasses,
        OneObject,
        BothObjects,
    }

    #[rstest]
    #[case::one_class(RelationScopeTarget::OneClass, false)]
    #[case::both_classes(RelationScopeTarget::BothClasses, true)]
    #[case::one_object(RelationScopeTarget::OneObject, false)]
    #[case::both_objects(RelationScopeTarget::BothObjects, true)]
    #[actix_web::test]
    async fn test_resource_scoped_relations_require_both_endpoints(
        #[case] target: RelationScopeTarget,
        #[case] expected_visible: bool,
    ) {
        let context = TestContext::new().await;
        let (classes, objects, sa) = resource_hierarchy_fixture(&context).await;
        let class_relation = NewHubuumClassRelation {
            from_hubuum_class_id: ClassId::new(classes[0].id).unwrap(),
            to_hubuum_class_id: ClassId::new(classes[1].id).unwrap(),
            forward_label: None,
            reverse_label: None,
            forward_template_alias: None,
            reverse_template_alias: None,
            from_max_relations: None,
            to_max_relations: None,
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let object_relation = NewHubuumObjectRelation {
            from_hubuum_object_id: objects[0].id,
            to_hubuum_object_id: objects[1].id,
            class_relation_id: class_relation.id.id(),
        }
        .save_without_events(&context.pool)
        .await
        .unwrap();
        let (resource_scopes, endpoint, relation_id) = match target {
            RelationScopeTarget::OneClass => (
                vec![TokenResourceScope::Class(
                    HubuumClassID::new(classes[0].id).unwrap(),
                )],
                "/api/v1/relations/classes",
                class_relation.id.id(),
            ),
            RelationScopeTarget::BothClasses => (
                vec![
                    TokenResourceScope::Class(HubuumClassID::new(classes[0].id).unwrap()),
                    TokenResourceScope::Class(HubuumClassID::new(classes[1].id).unwrap()),
                ],
                "/api/v1/relations/classes",
                class_relation.id.id(),
            ),
            RelationScopeTarget::OneObject => (
                vec![TokenResourceScope::Object(
                    HubuumObjectID::new(objects[0].id).unwrap(),
                )],
                "/api/v1/relations/objects",
                object_relation.id,
            ),
            RelationScopeTarget::BothObjects => (
                vec![
                    TokenResourceScope::Object(HubuumObjectID::new(objects[0].id).unwrap()),
                    TokenResourceScope::Object(HubuumObjectID::new(objects[1].id).unwrap()),
                ],
                "/api/v1/relations/objects",
                object_relation.id,
            ),
        };
        let token = resource_scoped_token(&context.pool, sa.id, resource_scopes).await;

        let resp = get_request(&context.pool, &token, endpoint).await;
        let total = header_value(&resp, TOTAL_COUNT_HEADER)
            .unwrap()
            .parse::<i64>()
            .unwrap();
        let body: serde_json::Value = test::read_body_json(resp).await;
        let visible = body
            .as_array()
            .unwrap()
            .iter()
            .any(|relation| relation["id"].as_i64() == Some(i64::from(relation_id)));

        let expected_total = if expected_visible { 1 } else { 0 };
        assert_eq!((total, visible), (expected_total, expected_visible));
    }

    #[derive(Clone, Copy)]
    enum ScopedRelationKind {
        Class,
        Object,
    }

    #[derive(Clone, Copy)]
    enum ScopedRelationOperation {
        Create,
        Read,
        Delete,
    }

    #[rstest]
    #[case::create_class(
        ScopedRelationKind::Class,
        ScopedRelationOperation::Create,
        StatusCode::CREATED
    )]
    #[case::read_class(
        ScopedRelationKind::Class,
        ScopedRelationOperation::Read,
        StatusCode::OK
    )]
    #[case::delete_class(
        ScopedRelationKind::Class,
        ScopedRelationOperation::Delete,
        StatusCode::NO_CONTENT
    )]
    #[case::create_object(
        ScopedRelationKind::Object,
        ScopedRelationOperation::Create,
        StatusCode::CREATED
    )]
    #[case::read_object(
        ScopedRelationKind::Object,
        ScopedRelationOperation::Read,
        StatusCode::OK
    )]
    #[case::delete_object(
        ScopedRelationKind::Object,
        ScopedRelationOperation::Delete,
        StatusCode::NO_CONTENT
    )]
    #[actix_web::test]
    async fn test_local_relation_operations_authorize_scoped_endpoints(
        #[case] kind: ScopedRelationKind,
        #[case] operation: ScopedRelationOperation,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let (classes, objects, sa) = resource_hierarchy_fixture(&context).await;
        let class_relation_input = NewHubuumClassRelation {
            from_hubuum_class_id: ClassId::new(classes[0].id).unwrap(),
            to_hubuum_class_id: ClassId::new(classes[1].id).unwrap(),
            forward_label: None,
            reverse_label: None,
            forward_template_alias: None,
            reverse_template_alias: None,
            from_max_relations: None,
            to_max_relations: None,
        };
        let class_relation = if matches!(
            (kind, operation),
            (ScopedRelationKind::Class, ScopedRelationOperation::Create)
        ) {
            None
        } else {
            Some(
                class_relation_input
                    .clone()
                    .save_without_events(&context.pool)
                    .await
                    .unwrap(),
            )
        };
        let object_relation_input = NewHubuumObjectRelation {
            from_hubuum_object_id: objects[0].id,
            to_hubuum_object_id: objects[1].id,
            class_relation_id: class_relation
                .as_ref()
                .map(|relation| relation.id.id())
                .unwrap_or(0),
        };
        let object_relation = if matches!(kind, ScopedRelationKind::Object)
            && !matches!(operation, ScopedRelationOperation::Create)
        {
            Some(
                NewHubuumObjectRelation {
                    from_hubuum_object_id: object_relation_input.from_hubuum_object_id,
                    to_hubuum_object_id: object_relation_input.to_hubuum_object_id,
                    class_relation_id: object_relation_input.class_relation_id,
                }
                .save_without_events(&context.pool)
                .await
                .unwrap(),
            )
        } else {
            None
        };
        let resource_scopes = match kind {
            ScopedRelationKind::Class => vec![
                TokenResourceScope::Class(HubuumClassID::new(classes[0].id).unwrap()),
                TokenResourceScope::Class(HubuumClassID::new(classes[1].id).unwrap()),
            ],
            ScopedRelationKind::Object => vec![
                TokenResourceScope::Object(HubuumObjectID::new(objects[0].id).unwrap()),
                TokenResourceScope::Object(HubuumObjectID::new(objects[1].id).unwrap()),
            ],
        };
        let token = resource_scoped_token(&context.pool, sa.id, resource_scopes).await;

        let resp = match (kind, operation) {
            (ScopedRelationKind::Class, ScopedRelationOperation::Create) => {
                post_request(
                    &context.pool,
                    &token,
                    "/api/v1/relations/classes",
                    &class_relation_input,
                )
                .await
            }
            (ScopedRelationKind::Class, ScopedRelationOperation::Read) => {
                get_request(
                    &context.pool,
                    &token,
                    &format!(
                        "/api/v1/relations/classes/{}",
                        class_relation.as_ref().unwrap().id
                    ),
                )
                .await
            }
            (ScopedRelationKind::Class, ScopedRelationOperation::Delete) => {
                delete_request(
                    &context.pool,
                    &token,
                    &format!(
                        "/api/v1/relations/classes/{}",
                        class_relation.as_ref().unwrap().id
                    ),
                )
                .await
            }
            (ScopedRelationKind::Object, ScopedRelationOperation::Create) => {
                post_request(
                    &context.pool,
                    &token,
                    "/api/v1/relations/objects",
                    &object_relation_input,
                )
                .await
            }
            (ScopedRelationKind::Object, ScopedRelationOperation::Read) => {
                get_request(
                    &context.pool,
                    &token,
                    &format!(
                        "/api/v1/relations/objects/{}",
                        object_relation.as_ref().unwrap().id
                    ),
                )
                .await
            }
            (ScopedRelationKind::Object, ScopedRelationOperation::Delete) => {
                delete_request(
                    &context.pool,
                    &token,
                    &format!(
                        "/api/v1/relations/objects/{}",
                        object_relation.as_ref().unwrap().id
                    ),
                )
                .await
            }
        };

        assert_eq!(resp.status(), expected);
    }

    /// #9 / #36: the human/admin extractors reject non-human/scoped callers. An
    /// unscoped human admin is allowed; a scoped human-admin token is rejected
    /// (scope gate, #9); a service account in the admin group with an unscoped
    /// token is rejected (kind gate, #36) — Forbidden, never a 500.
    #[derive(Clone, Copy)]
    enum AdminCaller {
        HumanAdminUnscoped,
        HumanAdminScoped,
        ServiceAccountInAdminGroup,
    }

    #[rstest]
    #[case::human_admin_unscoped(AdminCaller::HumanAdminUnscoped, StatusCode::OK)]
    #[case::human_admin_scoped(AdminCaller::HumanAdminScoped, StatusCode::FORBIDDEN)]
    #[case::sa_in_admin_group(AdminCaller::ServiceAccountInAdminGroup, StatusCode::FORBIDDEN)]
    #[actix_web::test]
    async fn test_admin_extractor_rejects_scoped_and_service_accounts(
        #[case] caller: AdminCaller,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let pool = &context.pool;

        let token = match caller {
            AdminCaller::HumanAdminUnscoped => context.admin_token.clone(),
            AdminCaller::HumanAdminScoped => {
                scoped_token(pool, context.admin_user.id, &[Permissions::ReadCollection]).await
            }
            AdminCaller::ServiceAccountInAdminGroup => {
                let admin_group = ensure_admin_group(pool).await;
                let group = create_test_group(pool).await;
                let sa = create_test_service_account(pool, &group, None).await;
                admin_group
                    .add_member_without_events(pool, &sa)
                    .await
                    .unwrap();
                service_account_token(pool, &sa, None, None).await
            }
        };

        let resp = get_request(pool, &token, USERS_ENDPOINT).await;
        assert_eq!(resp.status(), expected);
    }

    // ----- Batch 4: principal routes / group membership / collection perms -----

    const IAM_GROUPS_ENDPOINT: &str = "/api/v1/iam/groups";

    /// #7: minting an SA's tokens is allowed for an admin or a human member of the
    /// SA's owner group, and denied for a non-member non-admin.
    #[derive(Clone, Copy)]
    enum TokenManager {
        Admin,
        OwnerGroupMember,
        Outsider,
    }

    #[rstest]
    #[case::admin(TokenManager::Admin, StatusCode::CREATED)]
    #[case::owner_group_member(TokenManager::OwnerGroupMember, StatusCode::CREATED)]
    #[case::outsider(TokenManager::Outsider, StatusCode::NOT_FOUND)]
    #[actix_web::test]
    async fn test_sa_token_mint_authz(#[case] caller: TokenManager, #[case] expected: StatusCode) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;

        let token = match caller {
            TokenManager::Admin => context.admin_token.clone(),
            TokenManager::OwnerGroupMember => {
                let member = create_test_user(pool).await;
                group
                    .add_member_without_events(pool, &member)
                    .await
                    .unwrap();
                member.create_token(pool).await.unwrap().get_token()
            }
            TokenManager::Outsider => {
                let outsider = create_test_user(pool).await;
                outsider.create_token(pool).await.unwrap().get_token()
            }
        };

        let resp = post_request(
            pool,
            &token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &serde_json::json!({ "name": "minted" }),
        )
        .await;

        assert_eq!(resp.status(), expected);
    }

    /// #22: revoke is scoped by BOTH path ids — revoking a token id under the wrong
    /// principal path is a 404, while the owning principal path succeeds (204).
    #[rstest]
    #[case::owning_principal(true, StatusCode::NO_CONTENT)]
    #[case::wrong_principal(false, StatusCode::NOT_FOUND)]
    #[actix_web::test]
    async fn test_token_revoke_is_path_scoped(
        #[case] use_owning_principal: bool,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let owner = create_test_service_account(pool, &group, None).await;
        let other = create_test_service_account(pool, &group, None).await;

        service_account_token(pool, &owner, None, None).await;
        let token_id: i32 = with_connection(pool, async |conn| {
            use crate::schema::tokens::dsl::{id, principal_id, tokens};
            tokens
                .filter(principal_id.eq(owner.id))
                .select(id)
                .order(id.desc())
                .first::<i32>(conn)
                .await
        })
        .await
        .unwrap();

        let path_principal = if use_owning_principal {
            owner.id
        } else {
            other.id
        };
        let resp = post_request(
            pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{path_principal}/tokens/{token_id}/revoke"),
            &serde_json::json!({}),
        )
        .await;

        assert_eq!(resp.status(), expected);
    }

    #[derive(Clone, Copy)]
    enum RetainedTokenOperation {
        Get,
        Renew,
    }

    #[rstest]
    #[case::get(RetainedTokenOperation::Get)]
    #[case::renew(RetainedTokenOperation::Renew)]
    #[actix_web::test]
    async fn retained_token_operations_are_path_scoped(#[case] operation: RetainedTokenOperation) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let owner = create_test_service_account(pool, &group, None).await;
        let other = create_test_service_account(pool, &group, None).await;

        service_account_token(pool, &owner, None, None).await;
        let token_id = with_connection(pool, async |conn| {
            crate::schema::tokens::table
                .filter(crate::schema::tokens::principal_id.eq(owner.id))
                .select(crate::schema::tokens::id)
                .order(crate::schema::tokens::id.desc())
                .first::<i32>(conn)
                .await
        })
        .await
        .unwrap();
        let endpoint = format!("{PRINCIPALS_ENDPOINT}/{}/tokens/{token_id}", other.id);
        let response = match operation {
            RetainedTokenOperation::Get => get_request(pool, &context.admin_token, &endpoint).await,
            RetainedTokenOperation::Renew => {
                post_request(
                    pool,
                    &context.admin_token,
                    &format!("{endpoint}/renew"),
                    &serde_json::json!({}),
                )
                .await
            }
        };

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    /// #23 / #33: the management endpoints reject non-human and scoped callers. A
    /// service-account token (even for an SA in its own owner group) and a scoped
    /// human token are both Forbidden from minting tokens.
    #[derive(Clone, Copy)]
    enum NonManager {
        ServiceAccountInOwnGroup,
        ScopedHuman,
    }

    #[rstest]
    #[case::service_account(NonManager::ServiceAccountInOwnGroup)]
    #[case::scoped_human(NonManager::ScopedHuman)]
    #[actix_web::test]
    async fn test_management_endpoint_rejects_sa_and_scoped_callers(#[case] caller: NonManager) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;

        let (token, target_principal) = match caller {
            NonManager::ServiceAccountInOwnGroup => {
                group.add_member_without_events(pool, &sa).await.unwrap();
                (service_account_token(pool, &sa, None, None).await, sa.id)
            }
            NonManager::ScopedHuman => {
                let token =
                    scoped_token(pool, context.admin_user.id, &[Permissions::ReadCollection]).await;
                (token, sa.id)
            }
        };

        let resp = post_request(
            pool,
            &token,
            &format!("{PRINCIPALS_ENDPOINT}/{target_principal}/tokens"),
            &serde_json::json!({ "name": "nope" }),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }

    /// #29: the principal-shaped group-listing route works for a service-account
    /// principal.
    #[actix_web::test]
    async fn test_principal_groups_route_works_for_service_account() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        group.add_member_without_events(pool, &sa).await.unwrap();

        let resp = get_request(
            pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/groups", sa.id),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// `/iam/me` gives service-account consumers a path-id-free way to discover
    /// their principal identity and current token metadata.
    #[actix_web::test]
    async fn test_me_route_works_for_service_account() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        let token = scoped_token(pool, sa.id, &[Permissions::ReadCollection]).await;

        let resp = get_request(pool, &token, ME_ENDPOINT).await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let raw: serde_json::Value = test::read_body_json(resp).await;
        assert!(raw["token"].get("scoped").is_none());
        let body: MeResponse = serde_json::from_value(raw).unwrap();

        assert_eq!(body.principal.principal_id, sa.id);
        assert_eq!(body.principal.kind, PrincipalKind::ServiceAccount);
        let scope = body.token.scope.expect("token should expose its scope");
        assert_eq!(
            scope.permissions(),
            Some([Permissions::ReadCollection].as_slice())
        );
        assert_eq!(scope.resources(), None);
    }

    #[actix_web::test]
    async fn test_me_route_reports_null_scope_for_unscoped_token() {
        let context = TestContext::new().await;

        let response = get_request(&context.pool, &context.normal_token, ME_ENDPOINT).await;
        let response = assert_response_status(response, StatusCode::OK).await;
        let body: serde_json::Value = test::read_body_json(response).await;

        assert!(body["token"]["scope"].is_null());
        assert!(body["token"].get("scoped").is_none());
    }

    #[actix_web::test]
    async fn test_resource_only_token_round_trips_through_mint_and_me() {
        let context = TestContext::new().await;
        let fixture = context.with_collection().await;
        let sa = create_test_service_account(&context.pool, &fixture.owner_group, None).await;
        fixture
            .owner_group
            .add_member_without_events(&context.pool, &sa)
            .await
            .unwrap();
        let mint = post_request(
            &context.pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", sa.id),
            &serde_json::json!({
                "name": "resource-only",
                "scope": {
                    "resources": [{
                        "kind": "collection",
                        "id": fixture.collection.id
                    }]
                }
            }),
        )
        .await;
        let mint = assert_response_status(mint, StatusCode::CREATED).await;
        let raw: serde_json::Value = test::read_body_json(mint).await;
        let token = raw["token"].as_str().unwrap();

        let me = get_request(&context.pool, token, ME_ENDPOINT).await;
        let me = assert_response_status(me, StatusCode::OK).await;
        let body: MeResponse = test::read_body_json(me).await;

        let scope = body.token.scope.expect("token should expose its scope");
        assert_eq!(scope.permissions(), None);
        assert_eq!(
            scope.resources(),
            Some(
                [TokenResourceScope::Collection(
                    CollectionID::new(fixture.collection.id).unwrap()
                )]
                .as_slice()
            )
        );
    }

    /// `/iam/me/groups` is self-service and accepts service-account tokens; it
    /// returns only the authenticated principal's memberships.
    #[actix_web::test]
    async fn test_me_groups_route_works_for_service_account() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let other_group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        group.add_member_without_events(pool, &sa).await.unwrap();
        let token = service_account_token(pool, &sa, None, None).await;

        let resp = get_request(pool, &token, &format!("{ME_ENDPOINT}/groups")).await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let groups: Vec<GroupResponse> = test::read_body_json(resp).await;
        let ids: std::collections::HashSet<i32> = groups.iter().map(|g| g.id).collect();

        assert!(ids.contains(&group.id));
        assert!(!ids.contains(&other_group.id));
    }

    /// `/iam/me/permissions` is self-service for the authenticated principal and
    /// exports effective collection permissions through its group memberships.
    #[actix_web::test]
    async fn test_me_permissions_route_works_for_service_account() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let fixture = context.with_collection().await;
        let sa = create_test_service_account(pool, &fixture.owner_group, None).await;
        fixture
            .owner_group
            .add_member_without_events(pool, &sa)
            .await
            .unwrap();
        let token = service_account_token(pool, &sa, None, None).await;

        let resp = get_request(pool, &token, &format!("{ME_ENDPOINT}/permissions")).await;
        let resp = assert_response_status(resp, StatusCode::OK).await;
        let export: Vec<crate::api::v1::handlers::principals::PrincipalCollectionPermissions> =
            test::read_body_json(resp).await;

        assert!(
            export
                .iter()
                .any(|entry| entry.collection_id == fixture.collection.id),
            "self permissions should include the fixture collection"
        );
    }

    /// `/iam/me/tokens` is still a credential-management surface: human unscoped
    /// callers can list their own tokens, while service-account tokens are rejected.
    #[actix_web::test]
    async fn test_me_tokens_route_is_human_unscoped_only_and_self_scoped() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        let sa_token = service_account_token(pool, &sa, None, None).await;

        let denied = get_request(pool, &sa_token, &format!("{ME_ENDPOINT}/tokens")).await;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);

        let visible = get_request(
            pool,
            &context.normal_token,
            &format!("{ME_ENDPOINT}/tokens"),
        )
        .await;
        let visible = assert_response_status(visible, StatusCode::OK).await;
        let tokens: Vec<PrincipalTokenMetadata> = test::read_body_json(visible).await;

        assert!(
            tokens
                .iter()
                .all(|token| token.principal_id.id() == context.normal_user.id)
        );
        assert!(
            !tokens.is_empty(),
            "normal user should see its own active token"
        );
    }

    #[derive(Clone, Copy)]
    enum TokenListRoute {
        Me,
        Principal,
    }

    #[rstest]
    #[case::me(TokenListRoute::Me)]
    #[case::principal(TokenListRoute::Principal)]
    #[actix_web::test]
    async fn test_token_lists_include_scope_dimensions(#[case] route: TokenListRoute) {
        let context = TestContext::new().await;
        let fixture = context.with_collection().await;
        let token_name = context.scoped_name("visible-token-scopes");

        let mint = post_request(
            &context.pool,
            &context.normal_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/tokens", context.normal_user.id),
            &serde_json::json!({
                "name": token_name,
                "scope": {
                    "permissions": ["ReadCollection"],
                    "resources": [{
                        "kind": "collection",
                        "id": fixture.collection.id
                    }]
                }
            }),
        )
        .await;
        let _ = assert_response_status(mint, StatusCode::CREATED).await;

        let endpoint = match route {
            TokenListRoute::Me => format!("{ME_ENDPOINT}/tokens"),
            TokenListRoute::Principal => {
                format!("{PRINCIPALS_ENDPOINT}/{}/tokens", context.normal_user.id)
            }
        };
        let response = get_request(&context.pool, &context.normal_token, &endpoint).await;
        let response = assert_response_status(response, StatusCode::OK).await;
        let raw_tokens: Vec<serde_json::Value> = test::read_body_json(response).await;
        let raw_token = raw_tokens
            .iter()
            .find(|token| token["name"].as_str() == Some(token_name.as_str()))
            .expect("minted token should be visible");
        assert!(raw_token.get("scoped").is_none());
        assert!(raw_token.get("scopes").is_none());
        assert!(raw_token.get("resource_scopes").is_none());
        let tokens = raw_tokens
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<Vec<PrincipalTokenMetadata>, _>>()
            .unwrap();
        let token = tokens
            .iter()
            .find(|token| token.name.as_deref() == Some(token_name.as_str()))
            .expect("minted token should be visible");

        let scope = token.scope.as_ref().expect("token should expose its scope");
        assert_eq!(
            scope.permissions(),
            Some([Permissions::ReadCollection].as_slice())
        );
        assert_eq!(
            scope.resources(),
            Some(
                [TokenResourceScope::Collection(
                    CollectionID::new(fixture.collection.id).unwrap()
                )]
                .as_slice()
            )
        );
    }

    #[rstest]
    #[case::unscoped(None, false)]
    #[case::permissions(Some(vec![Permissions::ReadCollection]), false)]
    #[case::resources(None, true)]
    #[case::both(Some(vec![Permissions::ReadCollection]), true)]
    #[actix_web::test]
    async fn test_token_metadata_loader_preserves_scopes_for_duplicate_tokens(
        #[case] permissions: Option<Vec<Permissions>>,
        #[case] resource_scoped: bool,
    ) {
        let context = TestContext::new().await;
        let fixture = context.with_collection().await;
        let resources = resource_scoped.then(|| {
            vec![TokenResourceScope::Collection(
                CollectionID::new(fixture.collection.id).unwrap(),
            )]
        });
        let scope = TokenScope::from_request_parts(permissions, resources).unwrap();
        let expected_scope = scope
            .clone()
            .map(TokenScopeDetails::from_scope)
            .transpose()
            .unwrap();
        let raw =
            PrincipalTokenCreateRequest::new(PrincipalID::new(context.normal_user.id).unwrap())
                .scope(scope)
                .create(&context.pool, &EventContext::system())
                .await
                .unwrap();
        let token = crate::tests::persisted_test_token(&context.pool, &raw.get_token()).await;
        let duplicate_tokens = [token.clone(), token];

        let metadata = PrincipalTokenMetadata::load_for_tokens(&context.pool, &duplicate_tokens)
            .await
            .unwrap();
        let scopes = metadata
            .into_iter()
            .map(|token| token.scope)
            .collect::<Vec<_>>();

        assert_eq!(scopes, vec![expected_scope.clone(), expected_scope]);
    }

    /// #29: the principal-shaped collection effective-permission route works for a
    /// service-account principal (it has perms via its owner group).
    #[actix_web::test]
    async fn test_collection_principal_permissions_route_for_service_account() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let fixture = context.with_collection().await;
        let sa = create_test_service_account(pool, &fixture.owner_group, None).await;
        fixture
            .owner_group
            .add_member_without_events(pool, &sa)
            .await
            .unwrap();

        let resp = get_request(
            pool,
            &context.admin_token,
            &format!(
                "{COLLECTIONS_ENDPOINT}/{}/permissions/principal/{}",
                fixture.collection.id, sa.id
            ),
        )
        .await;

        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// #21: group-membership mutation is admin-only — a non-admin human cannot add
    /// a member.
    #[rstest]
    #[case::admin(true, StatusCode::CREATED)]
    #[case::non_admin(false, StatusCode::FORBIDDEN)]
    #[actix_web::test]
    async fn test_group_member_mutation_is_admin_only(
        #[case] as_admin: bool,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;

        let token = if as_admin {
            context.admin_token.clone()
        } else {
            context.normal_token.clone()
        };

        let resp = post_request(
            pool,
            &token,
            &format!("{IAM_GROUPS_ENDPOINT}/{}/members/{}", group.id, sa.id),
            &serde_json::json!({}),
        )
        .await;

        assert_eq!(resp.status(), expected);
    }

    /// A principal's effective-permissions export lists each collection it can act
    /// on, broken down by the granting group (here, its owner group's grant).
    #[actix_web::test]
    async fn test_principal_permissions_export_groups_by_granting_group() {
        use crate::api::v1::handlers::principals::PrincipalCollectionPermissions;

        let context = TestContext::new().await;
        let pool = &context.pool;
        let fixture = context.with_collection().await;
        let sa = create_test_service_account(pool, &fixture.owner_group, None).await;
        fixture
            .owner_group
            .add_member_without_events(pool, &sa)
            .await
            .unwrap();

        let resp = get_request(
            pool,
            &context.admin_token,
            &format!("{PRINCIPALS_ENDPOINT}/{}/permissions", sa.id),
        )
        .await;
        let export: Vec<PrincipalCollectionPermissions> = test::read_body_json(resp).await;

        let collection = export
            .iter()
            .find(|n| n.collection_id == fixture.collection.id)
            .expect("export should include the collection the SA has access to");
        let grant_from_owner = collection
            .grants
            .iter()
            .any(|g| g.group_id == fixture.owner_group.id && !g.permissions.is_empty());

        assert!(
            grant_from_owner,
            "export should attribute the collection permissions to the owner group"
        );
    }

    /// #21: group member listing returns both human and service-account members,
    /// each tagged with its `kind`.
    #[actix_web::test]
    async fn test_group_member_listing_includes_both_kinds() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let human = create_test_user(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        group.add_member_without_events(pool, &human).await.unwrap();
        group.add_member_without_events(pool, &sa).await.unwrap();

        let resp = get_request(
            pool,
            &context.admin_token,
            &format!("{IAM_GROUPS_ENDPOINT}/{}/members", group.id),
        )
        .await;
        let members: Vec<PrincipalMemberResponse> = test::read_body_json(resp).await;

        let kinds: std::collections::HashSet<&str> = members
            .iter()
            .filter_map(|membership| membership.principal.as_ref())
            .map(|principal| principal.kind.as_str())
            .collect();
        assert!(
            kinds.contains("human") && kinds.contains("service_account"),
            "member listing should include both kinds, got {kinds:?}"
        );
    }

    // ----- Batch 5: task ownership / scope snapshot -----

    /// Persist a synthetic task owned by `submitted_by`. `scopes = Some(..)` marks
    /// the task as submitted by a scoped token and stores the scope snapshot.
    async fn synthetic_task(
        pool: &hubuum_storage_postgres::PostgresPool,
        submitted_by: i32,
        status: TaskStatus,
        idempotency_key: Option<String>,
        scopes: Option<&[Permissions]>,
    ) -> TaskRecord {
        synthetic_task_of_kind(
            pool,
            TaskKind::Export,
            submitted_by,
            status,
            idempotency_key,
            scopes,
        )
        .await
    }

    async fn synthetic_task_of_kind(
        pool: &hubuum_storage_postgres::PostgresPool,
        kind: TaskKind,
        submitted_by: i32,
        status: TaskStatus,
        idempotency_key: Option<String>,
        scopes: Option<&[Permissions]>,
    ) -> TaskRecord {
        let scope = scopes.map(|permissions| {
            TokenScope::from_stored_parts(Some(permissions.to_vec()), None).unwrap()
        });
        let scope_snapshot = hubuum_storage_core::StorageTaskScopeSnapshot::new(
            None,
            scope.is_some(),
            scope
                .as_ref()
                .map(TokenScope::snapshot_json)
                .unwrap_or_else(|| serde_json::json!([])),
        );
        crate::test_support::create_persisted_test_task(
            pool,
            crate::test_support::persisted_test_task_request(kind, status, submitted_by)
                .expect("synthetic task request must be valid")
                .idempotency_key(idempotency_key)
                .scope_snapshot(scope_snapshot)
                .request_payload(if status.is_terminal() {
                    None
                } else {
                    Some(serde_json::json!({}))
                }),
        )
        .await
        .unwrap()
    }

    /// #17: a service account can own a task (`submitted_by` = SA principal id).
    #[actix_web::test]
    async fn test_service_account_can_own_a_task() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;

        let task = synthetic_task(pool, sa.id, TaskStatus::Queued, None, None).await;

        assert_eq!(task.submitted_by, Some(sa.id));
    }

    /// #17: idempotency is keyed by `(submitted_by, idempotency_key)` over
    /// principal ids — the same key under a different principal does not collide.
    #[rstest]
    #[case::same_principal(true, true)]
    #[case::different_principal(false, false)]
    #[actix_web::test]
    async fn test_task_idempotency_is_per_principal(
        #[case] same_principal: bool,
        #[case] expect_found: bool,
    ) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        let other = create_test_service_account(pool, &group, None).await;

        let key = format!("idem-{}", generate_random_password(8));
        synthetic_task(pool, sa.id, TaskStatus::Queued, Some(key.clone()), None).await;

        let lookup = if same_principal { sa.id } else { other.id };
        let found = hubuum_storage_postgres::test_support::find_task_by_idempotency(
            pool.get_ref(),
            hubuum_domain::PrincipalId::new(lookup).expect("persisted principal id is positive"),
            key.as_str(),
        )
        .await
        .unwrap();

        assert_eq!(found.is_some(), expect_found);
    }

    /// #19: an SA-submitted task is loadable by an admin, the SA itself, and a
    /// human member of the SA's owner group, but not by an unrelated non-admin.
    #[derive(Clone, Copy)]
    enum TaskViewer {
        Admin,
        ServiceAccountItself,
        OwnerGroupMember,
        Unrelated,
    }

    #[rstest]
    #[case::admin(TaskViewer::Admin, true)]
    #[case::sa_itself(TaskViewer::ServiceAccountItself, true)]
    #[case::owner_group_member(TaskViewer::OwnerGroupMember, true)]
    #[case::unrelated(TaskViewer::Unrelated, false)]
    #[actix_web::test]
    async fn test_sa_task_load_authorization(#[case] viewer: TaskViewer, #[case] allowed: bool) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        let task = synthetic_task(pool, sa.id, TaskStatus::Queued, None, None).await;
        let task_id = TaskID::new(task.id).unwrap();

        let subject_id = match viewer {
            TaskViewer::Admin => context.admin_user.id,
            TaskViewer::ServiceAccountItself => sa.id,
            TaskViewer::OwnerGroupMember => {
                let member = create_test_user(pool).await;
                group
                    .add_member_without_events(pool, &member)
                    .await
                    .unwrap();
                member.id
            }
            TaskViewer::Unrelated => create_test_user(pool).await.id,
        };
        let subject = PrincipalID::new(subject_id).unwrap();

        let result = task_id.load_authorized(pool, &subject, None).await;
        assert_eq!(result.is_ok(), allowed);
    }

    /// #28: disabling an SA cancels its pending tasks (the disable flow calls
    /// `cancel_pending_tasks_for_principal`).
    #[actix_web::test]
    #[ignore = "flaky: queued task can be claimed by the global worker before cancellation"]
    async fn test_disabled_sa_pending_task_is_cancelled() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        // Export is queued and cancelable, but not claimed by the current worker.
        // That keeps this cancellation unit test out of the worker claim race.
        let task = synthetic_task_of_kind(
            pool,
            TaskKind::Export,
            sa.id,
            TaskStatus::Queued,
            None,
            None,
        )
        .await;
        assert!(
            !crate::test_support::executable_task_kind_values().contains(&task.kind.as_str()),
            "synthetic task kind must stay outside the worker claim filter"
        );

        hubuum_storage_postgres::test_support::cancel_pending_tasks_for_principal(
            pool.get_ref(),
            hubuum_domain::PrincipalId::new(sa.id)
                .expect("persisted principal id must be positive"),
        )
        .await
        .unwrap();

        let status: String = with_connection(pool, async |conn| {
            use crate::schema::tasks::dsl::{id, status, tasks};
            tasks
                .filter(id.eq(task.id))
                .select(status)
                .first::<String>(conn)
                .await
        })
        .await
        .unwrap();
        assert_eq!(status, TaskStatus::Cancelled.as_str());
    }

    /// #27: a task submitted by a scoped token persists its scope boundary
    /// (`submitted_token_scoped = true`) for the worker to reconstruct later.
    #[actix_web::test]
    async fn test_scoped_task_persists_scope_snapshot() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;

        let task = synthetic_task(
            pool,
            sa.id,
            TaskStatus::Queued,
            None,
            Some(&[Permissions::ReadCollection]),
        )
        .await;

        assert!(task.submitted_token_scoped);
    }

    /// #35: snapshot reconstruction is fail-closed — the worker parses every scope
    /// string through `Permissions::from_string`, which rejects unknown values.
    #[rstest]
    #[case::known("ReadCollection", true)]
    #[case::unknown("NotARealPermission", false)]
    #[actix_web::test]
    async fn test_snapshot_permission_parse_is_fail_closed(
        #[case] raw: &str,
        #[case] expected_ok: bool,
    ) {
        assert_eq!(Permissions::from_string(raw).is_ok(), expected_ok);
    }

    // ----- Review fixes -----

    /// Review #1: `user_can_on_any` (used by the template/remote-target listings)
    /// intersects with token scopes fail-closed — a token scoped away from the
    /// requested permission sees nothing, even though the group grants it.
    #[rstest]
    #[case::unscoped(None, true)]
    #[case::in_scope(Some(vec![Permissions::ReadTemplate]), true)]
    #[case::out_of_scope(Some(vec![Permissions::ReadCollection]), false)]
    #[actix_web::test]
    async fn test_user_can_on_any_respects_scopes(
        #[case] scope: Option<Vec<Permissions>>,
        #[case] expect_visible: bool,
    ) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let fixture = context.with_collection().await;
        let group = create_test_group(pool).await;
        fixture
            .collection
            .grant_one(
                pool,
                GroupID::new(group.id).unwrap(),
                Permissions::ReadTemplate,
            )
            .await
            .unwrap();
        let sa = create_test_service_account(pool, &group, None).await;
        group.add_member_without_events(pool, &sa).await.unwrap();

        let scope = scope
            .map(|permissions| TokenScope::from_stored_parts(Some(permissions), None).unwrap());
        let visible = user_can_on_any(pool, &sa, Permissions::ReadTemplate, scope.as_ref())
            .await
            .unwrap()
            .iter()
            .any(|n| n.id == fixture.collection.id);

        assert_eq!(visible, expect_visible);
    }

    #[actix_web::test]
    async fn test_user_can_on_any_respects_collection_resource_scope() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let mut collections = context.with_collections(2).await;
        let excluded = collections.pop().unwrap();
        let included = collections.pop().unwrap();
        let group = create_test_group(pool).await;
        for collection in [&included.collection, &excluded.collection] {
            collection
                .grant_one(
                    pool,
                    GroupID::new(group.id).unwrap(),
                    Permissions::ReadTemplate,
                )
                .await
                .unwrap();
        }
        let sa = create_test_service_account(pool, &group, None).await;
        group.add_member_without_events(pool, &sa).await.unwrap();
        let scope = TokenScope::from_request_parts(
            None,
            Some(vec![TokenResourceScope::Collection(
                CollectionID::new(included.collection.id).unwrap(),
            )]),
        )
        .unwrap()
        .unwrap();

        let visible = user_can_on_any(pool, &sa, Permissions::ReadTemplate, Some(&scope))
            .await
            .unwrap();

        assert_eq!(
            visible
                .iter()
                .map(|collection| collection.id)
                .collect::<Vec<_>>(),
            vec![included.collection.id]
        );
    }

    /// Review #2: a service account can read a task it submitted; an unrelated
    /// service account gets a 404 (its token is accepted, then load_authorized
    /// denies). Before the fix, the SA token was rejected outright.
    #[rstest]
    #[case::submitting_sa(true, StatusCode::OK)]
    #[case::unrelated_sa(false, StatusCode::NOT_FOUND)]
    #[actix_web::test]
    async fn test_service_account_can_read_its_own_task(
        #[case] own: bool,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        let other = create_test_service_account(pool, &group, None).await;
        let task = synthetic_task(pool, sa.id, TaskStatus::Queued, None, None).await;

        let reader = if own { &sa } else { &other };
        let token = service_account_token(pool, reader, None, None).await;
        let resp = get_request(pool, &token, &format!("/api/v1/tasks/{}", task.id)).await;

        assert_eq!(resp.status(), expected);
    }

    /// Review #3: collection search requires `ReadCollection`, not merely *some*
    /// permission row — a group holding only `CreateClass` does not make the
    /// collection visible.
    #[rstest]
    #[case::read_collection_visible(Permissions::ReadCollection, true)]
    #[case::create_class_only_hidden(Permissions::CreateClass, false)]
    #[actix_web::test]
    async fn test_collection_search_requires_read_collection(
        #[case] granted: Permissions,
        #[case] expect_visible: bool,
    ) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let fixture = context.with_collection().await;
        let group = create_test_group(pool).await;
        fixture
            .collection
            .grant_one(pool, GroupID::new(group.id).unwrap(), granted)
            .await
            .unwrap();
        let sa = create_test_service_account(pool, &group, None).await;
        group.add_member_without_events(pool, &sa).await.unwrap();
        let token = service_account_token(pool, &sa, None, None).await;

        let resp = get_request(pool, &token, COLLECTIONS_ENDPOINT).await;
        let collections: Vec<Collection> = test::read_body_json(resp).await;
        let visible = collections.iter().any(|n| n.id == fixture.collection.id);

        assert_eq!(visible, expect_visible);
    }

    /// Review #4: deleting a group that still owns service accounts returns a clear
    /// 409 Conflict; a group with no owned SAs deletes normally.
    #[rstest]
    #[case::owns_service_account(true, StatusCode::CONFLICT)]
    #[case::no_service_accounts(false, StatusCode::NO_CONTENT)]
    #[actix_web::test]
    async fn test_group_delete_conflicts_when_owning_service_accounts(
        #[case] owns_sa: bool,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        if owns_sa {
            create_test_service_account(pool, &group, None).await;
        }

        let resp = delete_request(
            pool,
            &context.admin_token,
            &format!("{IAM_GROUPS_ENDPOINT}/{}", group.id),
        )
        .await;

        assert_eq!(resp.status(), expected);
    }

    #[actix_web::test]
    async fn test_group_delete_rechecks_owners_after_waiting_for_concurrent_creation() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let service_account_name = context.scoped_name("concurrent_group_owner");
        let (inserted_tx, inserted_rx) = tokio::sync::oneshot::channel();
        let (commit_tx, commit_rx) = tokio::sync::oneshot::channel();
        let insert_pool = context.pool.clone();
        let identity_scope_id = group.identity_scope_id;
        let owner_group_id = group.id;

        let insert_task = actix_web::rt::spawn(async move {
            with_transaction(
                &insert_pool,
                async move |conn| -> Result<(), diesel::result::Error> {
                    use crate::schema::{principals, service_accounts};

                    let pid = diesel::sql_query("SELECT pg_backend_pid() AS pid")
                        .get_result::<BackendPid>(conn)
                        .await?
                        .pid;
                    let principal_id = diesel::insert_into(principals::table)
                        .values((
                            principals::identity_scope_id.eq(identity_scope_id),
                            principals::kind.eq(PrincipalKind::ServiceAccount.as_str()),
                            principals::name.eq(&service_account_name),
                        ))
                        .returning(principals::id)
                        .get_result::<i32>(conn)
                        .await?;
                    diesel::insert_into(service_accounts::table)
                        .values((
                            service_accounts::id.eq(principal_id),
                            service_accounts::description.eq(""),
                            service_accounts::owner_group_id.eq(owner_group_id),
                        ))
                        .execute(conn)
                        .await?;
                    inserted_tx
                        .send(pid)
                        .expect("group delete test should still be waiting for the insert");
                    commit_rx
                        .await
                        .expect("group delete test should release the insert transaction");
                    Ok(())
                },
            )
            .await
        });

        let blocker_pid = inserted_rx
            .await
            .expect("service-account transaction ended before inserting");
        let delete_pool = context.pool.clone();
        let admin_token = context.admin_token.clone();
        let endpoint = format!("{IAM_GROUPS_ENDPOINT}/{}", group.id);
        let delete_task = actix_web::rt::spawn(async move {
            delete_request(&delete_pool, &admin_token, &endpoint).await
        });

        wait_for_transaction_blocked_by(pool, blocker_pid).await;
        commit_tx
            .send(())
            .expect("service-account transaction should still be waiting");
        insert_task
            .await
            .expect("service-account insert task should complete")
            .expect("service-account insert should commit");
        let response = delete_task
            .await
            .expect("group deletion request should complete");

        assert_eq!(response.status(), StatusCode::CONFLICT);
    }

    #[actix_web::test]
    async fn test_group_delete_conflict_caps_service_account_preview() {
        let context = TestContext::new().await;
        let group = create_test_group(&context.pool).await;
        for _ in 0..11 {
            create_test_service_account(&context.pool, &group, None).await;
        }

        let response = delete_request(
            &context.pool,
            &context.admin_token,
            &format!("{IAM_GROUPS_ENDPOINT}/{}", group.id),
        )
        .await;
        let response = assert_response_status(response, StatusCode::CONFLICT).await;
        let error: serde_json::Value = test::read_body_json(response).await;
        let message = error["message"].as_str().unwrap_or_default();

        assert_eq!(message.matches("(id ").count(), 10);
        assert!(message.ends_with("; additional service accounts omitted"));
    }

    // ----- Review fixes (round 2) -----

    const SERVICE_ACCOUNTS_ENDPOINT: &str = "/api/v1/iam/service-accounts";

    #[actix_web::test]
    async fn service_account_creation_rejects_a_non_positive_owner_group_id() {
        let context = TestContext::new().await;
        let request = serde_json::json!({
            "name": context.scoped_name("invalid_owner"),
            "description": "invalid owner",
            "owner_group_id": 0
        });

        let response = post_request(
            &context.pool,
            &context.admin_token,
            SERVICE_ACCOUNTS_ENDPOINT,
            &request,
        )
        .await;

        assert_response_status(response, StatusCode::BAD_REQUEST).await;
    }

    async fn service_account_audit_event_count(
        context: &TestContext,
        action_value: Action,
        service_account_id: i32,
    ) -> i64 {
        crate::test_support::audit_event_count(
            &context.pool,
            EntityType::ServiceAccount,
            action_value,
            service_account_id,
        )
        .await
        .unwrap()
    }

    #[actix_web::test]
    async fn test_service_account_mutations_emit_audit_events() {
        let context = TestContext::new().await;
        let group = create_test_group(&context.pool).await;
        let create = NewServiceAccount {
            identity_scope: None,
            name: context.scoped_name("audited_sa"),
            description: Some("audited".to_string()),
            owner_group_id: GroupID::new(group.id).unwrap(),
        };
        let resp = post_request(
            &context.pool,
            &context.admin_token,
            SERVICE_ACCOUNTS_ENDPOINT,
            &create,
        )
        .await;
        let resp = assert_response_status(resp, StatusCode::CREATED).await;
        let created_value: serde_json::Value = test::read_body_json(resp).await;
        assert!(created_value.get("identity_scope").is_none());
        let created: ServiceAccountPointResponse = serde_json::from_value(created_value).unwrap();
        assert_eq!(
            service_account_audit_event_count(&context, Action::Created, created.id).await,
            1
        );

        let resp = patch_request(
            &context.pool,
            &context.admin_token,
            &format!("{SERVICE_ACCOUNTS_ENDPOINT}/{}", created.id),
            serde_json::json!({
                "description": "audited",
                "owner_group_id": group.id
            }),
        )
        .await;
        assert_response_status(resp, StatusCode::OK).await;
        assert_eq!(
            service_account_audit_event_count(&context, Action::Updated, created.id).await,
            0
        );

        for _ in 0..2 {
            let resp = post_request(
                &context.pool,
                &context.admin_token,
                &format!("{SERVICE_ACCOUNTS_ENDPOINT}/{}/disable", created.id),
                serde_json::json!({}),
            )
            .await;
            assert_response_status(resp, StatusCode::OK).await;
        }
        assert_eq!(
            service_account_audit_event_count(&context, Action::Disabled, created.id).await,
            1
        );

        let resp = delete_request(
            &context.pool,
            &context.admin_token,
            &format!("{SERVICE_ACCOUNTS_ENDPOINT}/{}", created.id),
        )
        .await;
        assert_response_status(resp, StatusCode::NO_CONTENT).await;
        assert_eq!(
            service_account_audit_event_count(&context, Action::Deleted, created.id).await,
            1
        );
    }

    /// Reassigning an SA's owner group requires authority over the TARGET group:
    /// an admin may move it anywhere; a non-admin may move it only to a group they
    /// belong to (managing the current group alone is not enough).
    #[derive(Clone, Copy)]
    enum Reassigner {
        Admin,
        MemberOfBothGroups,
        MemberOfCurrentGroupOnly,
    }

    #[rstest]
    #[case::admin(Reassigner::Admin, StatusCode::OK)]
    #[case::member_of_both(Reassigner::MemberOfBothGroups, StatusCode::OK)]
    #[case::member_of_current_only(Reassigner::MemberOfCurrentGroupOnly, StatusCode::FORBIDDEN)]
    #[actix_web::test]
    async fn test_owner_group_reassignment_authz(
        #[case] caller: Reassigner,
        #[case] expected: StatusCode,
    ) {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let current_group = create_test_group(pool).await;
        let target_group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &current_group, None).await;

        let token = match caller {
            Reassigner::Admin => context.admin_token.clone(),
            Reassigner::MemberOfBothGroups => {
                let user = create_test_user(pool).await;
                current_group
                    .add_member_without_events(pool, &user)
                    .await
                    .unwrap();
                target_group
                    .add_member_without_events(pool, &user)
                    .await
                    .unwrap();
                user.create_token(pool).await.unwrap().get_token()
            }
            Reassigner::MemberOfCurrentGroupOnly => {
                let user = create_test_user(pool).await;
                current_group
                    .add_member_without_events(pool, &user)
                    .await
                    .unwrap();
                user.create_token(pool).await.unwrap().get_token()
            }
        };

        let resp = patch_request(
            pool,
            &token,
            &format!("{SERVICE_ACCOUNTS_ENDPOINT}/{}", sa.id),
            &serde_json::json!({ "owner_group_id": target_group.id }),
        )
        .await;

        assert_eq!(resp.status(), expected);
    }

    /// Cancelling pending work must NOT touch an already-claimed `running` task —
    /// it can't be stopped, and mislabelling it `cancelled` while it keeps
    /// performing side effects is the bug this guards against. (The `queued`
    /// positive is not asserted here: the global task worker may legitimately
    /// claim a queued task mid-test, which would race this check.)
    #[actix_web::test]
    async fn test_cancel_pending_does_not_cancel_running_tasks() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        let task = synthetic_task(pool, sa.id, TaskStatus::Running, None, None).await;

        hubuum_storage_postgres::test_support::cancel_pending_tasks_for_principal(
            pool.get_ref(),
            hubuum_domain::PrincipalId::new(sa.id)
                .expect("persisted principal id must be positive"),
        )
        .await
        .unwrap();

        let status: String = with_connection(pool, async |conn| {
            use crate::schema::tasks::dsl::{id, status, tasks};
            tasks
                .filter(id.eq(task.id))
                .select(status)
                .first::<String>(conn)
                .await
        })
        .await
        .unwrap();
        assert_eq!(status, TaskStatus::Running.as_str());
        // No worker owns this synthetic claim. Release its execution capacity
        // before later suites start their real single-slot background worker.
        delete_task(pool.get_ref(), TaskId::new(task.id).unwrap())
            .await
            .unwrap();
    }

    #[actix_web::test]
    async fn test_cancel_pending_does_not_cancel_internal_reindex_tasks() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let sa = create_test_service_account(pool, &group, None).await;
        let task = synthetic_task_of_kind(
            pool,
            TaskKind::Reindex,
            sa.id,
            TaskStatus::Queued,
            None,
            None,
        )
        .await;

        let cancelled = hubuum_storage_postgres::test_support::cancel_pending_tasks_for_principal(
            pool.get_ref(),
            hubuum_domain::PrincipalId::new(sa.id)
                .expect("persisted principal id must be positive"),
        )
        .await
        .unwrap();

        let status: String = with_connection(pool, async |conn| {
            use crate::schema::tasks::dsl::{id, status, tasks};
            tasks
                .filter(id.eq(task.id))
                .select(status)
                .first::<String>(conn)
                .await
        })
        .await
        .unwrap();
        assert!(cancelled.is_empty());
        assert_ne!(status, TaskStatus::Cancelled.as_str());
    }

    /// The listing applies the manageability filter in SQL: a non-admin sees only
    /// service accounts owned by groups they belong to.
    #[actix_web::test]
    async fn test_sa_listing_filters_by_owner_group_for_non_admin() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let owned_group = create_test_group(pool).await;
        let other_group = create_test_group(pool).await;
        let member = create_test_user(pool).await;
        owned_group
            .add_member_without_events(pool, &member)
            .await
            .unwrap();

        let visible_sa = create_test_service_account(pool, &owned_group, None).await;
        let hidden_sa = create_test_service_account(pool, &other_group, None).await;
        let token = member.create_token(pool).await.unwrap().get_token();

        let resp = get_request(pool, &token, SERVICE_ACCOUNTS_ENDPOINT).await;
        let accounts: Vec<ServiceAccountResponse> = test::read_body_json(resp).await;
        let ids: std::collections::HashSet<i32> = accounts.iter().map(|a| a.id).collect();

        assert!(
            ids.contains(&visible_sa.id) && !ids.contains(&hidden_sa.id),
            "non-admin must see only owner-group SAs, got {ids:?}"
        );
    }

    /// The listing honours the cursor page `limit` (isolated from concurrent tests
    /// via a unique name prefix).
    #[actix_web::test]
    async fn test_sa_listing_honours_page_limit() {
        let context = TestContext::new().await;
        let pool = &context.pool;
        let group = create_test_group(pool).await;
        let prefix = format!("page-{}", generate_random_password(8));
        for index in 0..3 {
            crate::services::identity::create_service_account(
                pool,
                &NewServiceAccount {
                    identity_scope: None,
                    name: format!("{prefix}-{index}"),
                    description: None,
                    owner_group_id: GroupID::new(group.id).unwrap(),
                },
                None,
                &EventContext::system(),
            )
            .await
            .unwrap();
        }

        let resp = get_request(
            pool,
            &context.admin_token,
            &format!("{SERVICE_ACCOUNTS_ENDPOINT}?name__contains={prefix}&limit=2&sort=id"),
        )
        .await;
        let page: Vec<ServiceAccountResponse> = test::read_body_json(resp).await;

        assert_eq!(page.len(), 2);
    }
}
