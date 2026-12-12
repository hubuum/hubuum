//! PostgreSQL implementation of external-identity synchronization contracts.

use crate::schema::ldap_refresh_claims;
use hubuum_domain::ResourceRevision;
use hubuum_storage_core::{LdapRefreshClaim, StorageExternalSyncFailure};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

use chrono::{DateTime, NaiveDateTime, Utc};
use diesel::dsl::not;
use diesel::prelude::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel::sql_query;
use diesel::sql_types::Text;
use diesel::upsert::excluded;
use diesel::{Insertable, JoinOnDsl, Queryable, QueryableByName, Selectable, SelectableHelper};
use diesel_async::RunQueryDsl;
use hubuum_domain::{EXTERNAL_MEMBERSHIP_SOURCE, LOCAL_PROVIDER_KIND, PrincipalId, UserId};
use hubuum_events_core::{Action, AuditDocument, EntityType, EventContext, NewEvent};
use hubuum_storage_core::{
    StorageAdmittedExternalIdentity, StorageExternalInteractionAuthentication,
    StorageExternalPrincipalState, StorageExternalUserSync, StorageMutationOutcome,
    StorageSyncedHuman,
};
use serde_json::json;

use crate::operations::event_record::append_event;
use crate::schema::{authentication_provider_bindings, identity_scopes, principals, users};
use crate::{PostgresConnection, PostgresRuntime, PostgresStorageError};

const HUMAN_PRINCIPAL_KIND: &str = "human";

pub async fn find_external_identity(
    runtime: &PostgresRuntime,
    identity: hubuum_domain::ExternalIdentity,
) -> Result<Option<PrincipalId>, PostgresStorageError> {
    runtime
        .with_read_connection(async move |connection| {
            identity_principal(connection, &identity, false).await
        })
        .await
}
pub(super) async fn identity_principal(
    connection: &mut PostgresConnection,
    identity: &hubuum_domain::ExternalIdentity,
    lock: bool,
) -> Result<Option<PrincipalId>, PostgresStorageError> {
    let query = principals::table
        .inner_join(identity_scopes::table)
        .inner_join(
            authentication_provider_bindings::table
                .on(authentication_provider_bindings::name.eq(identity_scopes::name)),
        )
        .filter(
            authentication_provider_bindings::provider_id.eq(identity
                .provider()
                .external_id()
                .expect("external identity provider")),
        )
        .filter(authentication_provider_bindings::kind.eq(identity.provider_kind()))
        .filter(authentication_provider_bindings::namespace.eq(identity.namespace()))
        .filter(identity_scopes::name.eq(identity.scope().as_str()))
        .filter(identity_scopes::provider_kind.eq(identity.provider_kind()))
        .filter(principals::kind.eq(HUMAN_PRINCIPAL_KIND))
        .filter(principals::provider_managed.eq(true))
        .filter(principals::external_subject.eq(identity.subject().as_str()))
        .select(principals::id);
    let id = if lock {
        query.for_update().first::<i32>(connection).await
    } else {
        query.first::<i32>(connection).await
    }
    .optional()?;
    id.map(|id| PrincipalId::new(id).map_err(Into::into))
        .transpose()
}
const REJECTED_EXTERNAL_PASSWORD: &str = "!external-identity-rejected-no-login";
const DATABASE_UTC_NOW_QUERY: &str = "SELECT clock_timestamp() AT TIME ZONE 'UTC' AS now";

#[derive(Queryable)]
struct ExternalPrincipalRow {
    id: i32,
    kind: String,
    name: String,
    provider_managed: bool,
    external_subject: Option<String>,
}

#[derive(Queryable, Selectable)]
#[diesel(table_name = crate::schema::users)]
struct ExternalUserRow {
    id: i32,
    #[diesel(column_name = kind)]
    _kind: String,
    #[diesel(column_name = password)]
    _password: Option<String>,
    proper_name: Option<String>,
    email: Option<String>,
    created_at: NaiveDateTime,
    updated_at: NaiveDateTime,
    anonymized_at: Option<NaiveDateTime>,
}

impl ExternalUserRow {
    fn into_storage(self) -> Result<StorageSyncedHuman, PostgresStorageError> {
        crate::validate_persisted(
            "synchronized human",
            StorageSyncedHuman::try_new(
                UserId::new(self.id)?,
                self.proper_name,
                self.email,
                self.created_at.and_utc(),
                self.updated_at.and_utc(),
                self.anonymized_at.map(|timestamp| timestamp.and_utc()),
            ),
        )
    }
}

#[derive(Insertable)]
#[diesel(table_name = crate::schema::groups)]
struct ExternalGroupRow {
    identity_scope_id: i32,
    groupname: String,
    description: String,
    managed_by: String,
    external_key: Option<String>,
    last_sync_attempted_at: Option<NaiveDateTime>,
    last_sync_success_at: Option<NaiveDateTime>,
}

#[derive(Insertable)]
#[diesel(table_name = crate::schema::group_memberships)]
struct ExternalMembershipRow {
    principal_id: i32,
    group_id: i32,
}

#[derive(Insertable)]
#[diesel(table_name = crate::schema::group_membership_sources)]
struct ExternalMembershipSourceRow {
    principal_id: i32,
    group_id: i32,
    source: &'static str,
    source_scope_id: i32,
    source_key: String,
}

#[derive(QueryableByName)]
struct DatabaseTimeRow {
    #[diesel(sql_type = diesel::sql_types::Timestamp)]
    now: NaiveDateTime,
}

pub async fn get_external_principal_state(
    runtime: &PostgresRuntime,
    principal_id: i32,
) -> Result<Option<StorageExternalPrincipalState>, PostgresStorageError> {
    validate_positive_id(principal_id, "principal id")?;
    let row = runtime
        .with_read_connection(async move |connection| {
            crate::schema::users::table
                .inner_join(
                    crate::schema::principals::table
                        .on(crate::schema::users::id.eq(crate::schema::principals::id)),
                )
                .inner_join(
                    crate::schema::identity_scopes::table
                        .on(crate::schema::principals::identity_scope_id
                            .eq(crate::schema::identity_scopes::id)),
                )
                .filter(crate::schema::users::id.eq(principal_id))
                .select((
                    crate::schema::identity_scopes::provider_kind,
                    crate::schema::principals::provider_managed,
                    crate::schema::principals::external_subject,
                    crate::schema::principals::last_sync_attempted_at,
                    crate::schema::principals::last_sync_success_at,
                    crate::schema::identity_scopes::name,
                    crate::schema::principals::name,
                ))
                .first::<(
                    String,
                    bool,
                    Option<String>,
                    Option<NaiveDateTime>,
                    Option<NaiveDateTime>,
                    String,
                    String,
                )>(connection)
                .await
                .optional()
        })
        .await?;

    let Some((
        provider,
        provider_managed,
        external_subject,
        last_sync_attempted_at,
        last_sync_success_at,
        identity_scope,
        username,
    )) = row
    else {
        return Ok(None);
    };
    if provider == LOCAL_PROVIDER_KIND || !provider_managed {
        return Ok(None);
    }
    let external_subject = external_subject.ok_or_else(|| {
        PostgresStorageError::unavailable("External user is missing provider subject")
    })?;
    crate::validate_persisted(
        "external principal synchronization state",
        StorageExternalPrincipalState::try_new(
            identity_scope,
            username,
            external_subject,
            last_sync_attempted_at.map(|timestamp| timestamp.and_utc()),
            last_sync_success_at.map(|timestamp| timestamp.and_utc()),
        ),
    )
    .map(Some)
}

// Reconciliation locks scope before principal. Fence every completion under the same
// order, including browser/password logins that may supersede the directory result.
async fn lock_ldap_observation(
    connection: &mut PostgresConnection,
    principal: PrincipalId,
    observed: &StorageExternalPrincipalState,
) -> Result<bool, PostgresStorageError> {
    let scope = identity_scopes::table
        .filter(identity_scopes::name.eq(observed.identity_scope()))
        .filter(identity_scopes::provider_kind.eq("ldap"))
        .select(identity_scopes::id)
        .for_update()
        .first::<i32>(connection)
        .await
        .optional()?;
    let Some(scope) = scope else {
        return Ok(false);
    };
    let row = principals::table
        .find(principal.id())
        .filter(principals::identity_scope_id.eq(scope))
        .filter(principals::kind.eq(HUMAN_PRINCIPAL_KIND))
        .filter(principals::name.eq(observed.username()))
        .filter(principals::external_subject.eq(observed.external_subject()))
        .filter(principals::provider_managed.eq(true))
        .select((
            principals::last_sync_attempted_at,
            principals::last_sync_success_at,
        ))
        .for_update()
        .first::<(Option<NaiveDateTime>, Option<NaiveDateTime>)>(connection)
        .await
        .optional()?;
    Ok(row.is_some_and(|(attempt, success)| {
        attempt.map(|t| t.and_utc()) == observed.last_sync_attempted_at()
            && success.map(|t| t.and_utc()) == observed.last_sync_success_at()
    }))
}

pub async fn claim_ldap_refresh(
    runtime: &PostgresRuntime,
    revision: ResourceRevision,
    principal: PrincipalId,
    observed: StorageExternalPrincipalState,
) -> Result<Option<LdapRefreshClaim>, PostgresStorageError> {
    runtime
        .with_transaction(async move |connection| {
            super::security_candidates::fence_authentication_revision(connection, revision).await?;
            if !lock_ldap_observation(connection, principal, &observed).await? {
                return Ok::<_, PostgresStorageError>(None);
            }
            let now = database_now(connection).await?.and_utc();
            let existing = ldap_refresh_claims::table
                .find(principal.id())
                .select(ldap_refresh_claims::expires_at)
                .first::<DateTime<Utc>>(connection)
                .await
                .optional()?;
            if existing.is_some_and(|until| until > now) {
                return Ok(None);
            }
            let owner = Uuid::new_v4();
            let values = (
                ldap_refresh_claims::owner.eq(owner),
                ldap_refresh_claims::expires_at.eq(now + LdapRefreshClaim::LEASE),
            );
            diesel::insert_into(ldap_refresh_claims::table)
                .values((ldap_refresh_claims::principal_id.eq(principal.id()), values))
                .on_conflict(ldap_refresh_claims::principal_id)
                .do_update()
                .set(values)
                .execute(connection)
                .await?;
            Ok(Some(LdapRefreshClaim::new(
                principal, revision, observed, owner,
            )))
        })
        .await
}

pub async fn finish_ldap_refresh(
    runtime: &PostgresRuntime,
    claim: LdapRefreshClaim,
    result: Result<StorageExternalUserSync, StorageExternalSyncFailure>,
) -> Result<bool, PostgresStorageError> {
    runtime
        .with_transaction(async move |connection| {
            super::security_candidates::fence_authentication_revision(connection, claim.revision())
                .await?;
            let current =
                lock_ldap_observation(connection, claim.principal(), claim.observed()).await?;
            let now = database_now(connection).await?.and_utc();
            let owned = diesel::delete(
                ldap_refresh_claims::table
                    .find(claim.principal().id())
                    .filter(ldap_refresh_claims::owner.eq(claim.owner()))
                    .filter(ldap_refresh_claims::expires_at.gt(now)),
            )
            .execute(connection)
            .await?;
            if owned == 0 || !current {
                return Ok(false);
            }
            match result {
                Ok(sync) if claim.matches_identity(&sync) => {
                    let _committed = sync_on_connection(connection, sync, false, None).await?;
                }
                Ok(_) => {
                    return Err(PostgresStorageError::invalid_input(
                        "LDAP refresh identity mismatch",
                    ));
                }
                Err(failure) => {
                    failure_on_connection(connection, claim.principal().id(), failure).await?
                }
            }
            Ok(true)
        })
        .await
}

pub async fn record_external_sync_failure(
    runtime: &PostgresRuntime,
    revision: ResourceRevision,
    principal_id: i32,
    failure: StorageExternalSyncFailure,
) -> Result<(), PostgresStorageError> {
    validate_positive_id(principal_id, "principal id")?;
    runtime
        .with_transaction(async move |connection| {
            super::security_candidates::fence_authentication_revision(connection, revision).await?;
            failure_on_connection(connection, principal_id, failure).await
        })
        .await
}

pub(super) async fn sync_success_on_connection(
    connection: &mut PostgresConnection,
    principal: PrincipalId,
) -> Result<Option<DateTime<Utc>>, PostgresStorageError> {
    Ok(principals::table
        .find(principal.id())
        .select(principals::last_sync_success_at)
        .first::<Option<NaiveDateTime>>(connection)
        .await?
        .map(|at| at.and_utc()))
}

pub(super) async fn failure_on_connection(
    connection: &mut PostgresConnection,
    principal_id: i32,
    failure: StorageExternalSyncFailure,
) -> Result<(), PostgresStorageError> {
    // Lock before invalidating login evidence or revoking tokens, in the same
    // order as token issuance and successful external synchronization.
    let (managed, scope_id) = crate::schema::principals::table
        .find(principal_id)
        .for_update()
        .select((principals::provider_managed, principals::identity_scope_id))
        .first::<(bool, i32)>(connection)
        .await?;
    if !managed {
        return Ok(());
    }
    let provider_kind = identity_scopes::table
        .find(scope_id)
        .select(identity_scopes::provider_kind)
        .first::<String>(connection)
        .await?;
    // Browser observations use the application clock. Sample after the
    // principal lock: PostgreSQL's transaction-start clock can predate
    // callbacks verified while this rejection was waiting for the lock.
    let attempted_at = if matches!(provider_kind.as_str(), "oidc" | "oauth") {
        Utc::now().naive_utc()
    } else {
        database_now(connection).await?
    };
    diesel::update(crate::schema::principals::table.find(principal_id))
        .set(crate::schema::principals::last_sync_attempted_at.eq(attempted_at))
        .execute(connection)
        .await?;
    if failure == StorageExternalSyncFailure::Rejected {
        // A timestamp-only user update is suppressed by the revision trigger.
        // This non-authenticating marker advances the credential snapshot;
        // successful synchronization clears it without reviving older logins.
        diesel::update(crate::schema::users::table.find(principal_id))
            .set(crate::schema::users::password.eq(Some(REJECTED_EXTERNAL_PASSWORD)))
            .execute(connection)
            .await?;
        diesel::update(crate::schema::principals::table.find(principal_id))
            .set(crate::schema::principals::last_sync_success_at.eq(None::<NaiveDateTime>))
            .execute(connection)
            .await?;
        super::token::revoke_all_principal_tokens_on_connection(connection, principal_id).await?;
    }
    Ok(())
}

pub async fn sync_external_user(
    runtime: &PostgresRuntime,
    revision: ResourceRevision,
    request: StorageExternalUserSync,
) -> Result<StorageMutationOutcome<StorageSyncedHuman>, PostgresStorageError> {
    runtime
        .with_transaction(async move |connection| {
            super::security_candidates::fence_authentication_revision(connection, revision).await?;
            sync_on_connection(connection, request, false, None).await
        })
        .await
}

async fn sync_on_connection(
    connection: &mut PostgresConnection,
    request: StorageExternalUserSync,
    preserve_memberships: bool,
    observed_at: Option<DateTime<Utc>>,
) -> Result<StorageMutationOutcome<StorageSyncedHuman>, PostgresStorageError> {
    let (scope_name, provider_kind, subject, name, proper_name, email, groups) =
        request.into_parts();
    validate_required(&scope_name, "identity scope")?;
    validate_required(&provider_kind, "provider kind")?;
    validate_required(&subject, "external subject")?;
    validate_required(&name, "principal name")?;
    let mut seen_group_keys = HashSet::with_capacity(groups.len());
    for group in &groups {
        validate_required(group.key(), "external group key")?;
        validate_required(group.name(), "external group name")?;
        if !seen_group_keys.insert(group.key().to_string()) {
            return Err(PostgresStorageError::invalid_input(format!(
                "duplicate external group key '{}'",
                group.key()
            )));
        }
    }
    let synced_group_count = groups.len();

    let scope = crate::operations::identity_scope::ensure_identity_scope_on_connection(
        connection,
        &scope_name,
        &provider_kind,
    )
    .await?;
    let sync_time = match observed_at {
        Some(at) => at.naive_utc(),
        None => database_now(connection).await?,
    };
    let scope_id = scope.id().id();
    let principal = reconcile_principal(connection, scope_id, &subject, &name, sync_time).await?;
    if principal.kind != HUMAN_PRINCIPAL_KIND {
        return Err(PostgresStorageError::conflict(
            "external identity subject belongs to a non-human principal",
        ));
    }

    let user = reconcile_user(connection, principal.id, proper_name, email).await?;
    diesel::update(
        crate::schema::principals::table.filter(crate::schema::principals::id.eq(principal.id)),
    )
    .set((
        crate::schema::principals::provider_managed.eq(true),
        crate::schema::principals::external_subject.eq(&subject),
        crate::schema::principals::last_sync_attempted_at.eq(sync_time),
        crate::schema::principals::last_sync_success_at.eq(sync_time),
    ))
    .execute(connection)
    .await?;

    if !preserve_memberships {
        let synced_group_ids = reconcile_groups(
            connection,
            scope_id,
            principal.id,
            &provider_kind,
            groups,
            sync_time,
        )
        .await?;
        remove_stale_memberships(connection, scope_id, principal.id, &synced_group_ids).await?;
    }

    let context = EventContext::system();
    let document = AuditDocument::try_new(
        format!("External identity '{name}' synced in scope '{scope_name}'"),
        None,
        None,
        json!({
            "principal_id": principal.id,
            "identity_scope": scope_name,
            "provider_kind": provider_kind,
            "external_subject": subject,
            "synced_group_count": synced_group_count,
        }),
    )?;
    let event = NewEvent::from_document(
        EntityType::ExternalIdentitySync,
        Action::Succeeded,
        context.actor_kind(),
        document,
    )
    .map_err(|error| PostgresStorageError::database(error.to_string()))?
    .with_context(&context)
    .with_entity_id(hubuum_events_core::EventEntityId::new(principal.id)?)
    .with_entity_name(name);
    let audit = append_event(connection, &event).await?.into_audit_receipt();
    Ok::<_, PostgresStorageError>(StorageMutationOutcome::committed(
        user.into_storage()?,
        audit,
    ))
}

pub(super) async fn lock_interaction_identity(
    connection: &mut PostgresConnection,
    identity: &hubuum_domain::ExternalIdentity,
    binding: &hubuum_domain::InteractionBinding,
) -> Result<(), PostgresStorageError> {
    // Serialize absent-row provisioning by immutable scope and subject across
    // replicas. Hash collisions only cause extra serialization, never linking.
    sql_query("SELECT pg_advisory_xact_lock(hashtextextended($1,576))")
        .bind::<Text, _>(
            json!([identity.scope().as_str(), identity.subject().as_str()]).to_string(),
        )
        .execute(connection)
        .await?;
    // Scope writes precede principal locks in reconciliation, including a
    // conflicting first login whose display name belongs to another subject.
    // Lock an existing scope before taking the approval actor's principal lock.
    // An absent login scope is created later; this preflight has no side effects.
    let scope = identity_scopes::table
        .filter(identity_scopes::name.eq(identity.scope().as_str()))
        .filter(identity_scopes::provider_kind.eq(identity.provider_kind()))
        .select(identity_scopes::id)
        .for_update()
        .first::<i32>(connection)
        .await
        .optional()?;
    if let Some(actor) = binding.authority().actor() {
        let scope = scope.ok_or_else(|| {
            PostgresStorageError::authentication_required("External approval identity mismatch")
        })?;
        let matched = principals::table
            .filter(principals::id.eq(actor.principal_id().id()))
            .filter(principals::identity_scope_id.eq(scope))
            .filter(principals::external_subject.eq(identity.subject().as_str()))
            .filter(principals::kind.eq(HUMAN_PRINCIPAL_KIND))
            .filter(principals::provider_managed.eq(true))
            .select(principals::id)
            .for_update()
            .first::<i32>(connection)
            .await
            .optional()?;
        if matched.is_none() {
            return Err(PostgresStorageError::authentication_required(
                "External approval identity mismatch",
            ));
        }
    }
    Ok(())
}

pub(super) async fn synchronize_interaction(
    connection: &mut PostgresConnection,
    authentication: &StorageExternalInteractionAuthentication,
) -> Result<(StorageAdmittedExternalIdentity, StorageSyncedHuman), PostgresStorageError> {
    let fact = authentication.authentication();
    let identity = fact.identity();
    let scope = crate::operations::identity_scope::ensure_identity_scope_on_connection(
        connection,
        identity.scope().as_str(),
        identity.provider_kind(),
    )
    .await?;
    let existing = crate::schema::principals::table
        .filter(crate::schema::principals::identity_scope_id.eq(scope.id().id()))
        .filter(crate::schema::principals::external_subject.eq(identity.subject().as_str()))
        .for_update()
        .select((
            crate::schema::principals::id,
            crate::schema::principals::kind,
            crate::schema::principals::provider_managed,
            crate::schema::principals::last_sync_success_at,
            crate::schema::principals::last_sync_attempted_at,
        ))
        .first::<(
            i32,
            String,
            bool,
            Option<NaiveDateTime>,
            Option<NaiveDateTime>,
        )>(connection)
        .await
        .optional()?;
    if existing
        .as_ref()
        .is_some_and(|(_, kind, managed, verified, attempted)| {
            kind != HUMAN_PRINCIPAL_KIND
                || !managed
                || verified.is_some_and(|at| at > fact.verified_at().naive_utc())
                || verified.is_none()
                    && attempted.is_some_and(|at| at > fact.verified_at().naive_utc())
        })
    {
        return Err(PostgresStorageError::authentication_required(
            "Invalid external identity",
        ));
    }
    let admitted = authentication
        .admit(
            existing
                .map(|(id, _, _, _, _)| PrincipalId::new(id))
                .transpose()?,
        )
        .map_err(|_| PostgresStorageError::authentication_required("External admission denied"))?;
    let synchronization = if let Some(principal) = admitted.previous_apple_principal() {
        let (name, email) = users::table
            .find(principal.id())
            .select((users::proper_name, users::email))
            .for_update()
            .first::<(Option<String>, Option<String>)>(connection)
            .await?;
        admitted.synchronization_with_previous_profile(name, email)
    } else {
        admitted.synchronization()
    };
    let user = sync_on_connection(
        connection,
        synchronization,
        fact.memberships().provider_groups().is_none(),
        Some(fact.verified_at()),
    )
    .await?
    .into_value();
    Ok((admitted, user))
}

async fn reconcile_principal(
    connection: &mut PostgresConnection,
    scope_id: i32,
    subject: &str,
    name: &str,
    sync_time: NaiveDateTime,
) -> Result<ExternalPrincipalRow, PostgresStorageError> {
    let selection = (
        crate::schema::principals::id,
        crate::schema::principals::kind,
        crate::schema::principals::name,
        crate::schema::principals::provider_managed,
        crate::schema::principals::external_subject,
    );
    let existing = crate::schema::principals::table
        .filter(crate::schema::principals::identity_scope_id.eq(scope_id))
        .filter(crate::schema::principals::external_subject.eq(subject))
        .for_update()
        .select(selection)
        .first::<ExternalPrincipalRow>(connection)
        .await
        .optional()?;
    if let Some(existing) = existing {
        if !existing.provider_managed || existing.kind != HUMAN_PRINCIPAL_KIND {
            return Err(PostgresStorageError::conflict(
                "external subject belongs to a different principal",
            ));
        }
        if existing.name == name {
            return Ok(existing);
        }
        return diesel::update(
            crate::schema::principals::table.filter(crate::schema::principals::id.eq(existing.id)),
        )
        .set((
            crate::schema::principals::name.eq(name),
            crate::schema::principals::provider_managed.eq(true),
            crate::schema::principals::last_sync_attempted_at.eq(sync_time),
            crate::schema::principals::last_sync_success_at.eq(sync_time),
        ))
        .returning(selection)
        .get_result::<ExternalPrincipalRow>(connection)
        .await
        .map_err(PostgresStorageError::from);
    }

    let inserted = diesel::insert_into(crate::schema::principals::table)
        .values((
            crate::schema::principals::identity_scope_id.eq(scope_id),
            crate::schema::principals::kind.eq(HUMAN_PRINCIPAL_KIND),
            crate::schema::principals::name.eq(name),
            crate::schema::principals::provider_managed.eq(true),
            crate::schema::principals::external_subject.eq(subject),
            crate::schema::principals::last_sync_attempted_at.eq(sync_time),
            crate::schema::principals::last_sync_success_at.eq(sync_time),
        ))
        .on_conflict_do_nothing()
        .returning(selection)
        .get_result::<ExternalPrincipalRow>(connection)
        .await
        .optional()?;
    if let Some(inserted) = inserted {
        return Ok(inserted);
    }

    let principal = crate::schema::principals::table
        .filter(crate::schema::principals::identity_scope_id.eq(scope_id))
        .filter(crate::schema::principals::name.eq(name))
        .for_update()
        .select(selection)
        .first::<ExternalPrincipalRow>(connection)
        .await?;
    if principal.provider_managed
        && principal.kind == HUMAN_PRINCIPAL_KIND
        && principal.external_subject.as_deref() == Some(subject)
    {
        Ok(principal)
    } else {
        Err(PostgresStorageError::conflict(
            "identity scope already contains a different principal with this name",
        ))
    }
}

async fn reconcile_user(
    connection: &mut PostgresConnection,
    principal_id: i32,
    proper_name: Option<String>,
    email: Option<String>,
) -> Result<ExternalUserRow, PostgresStorageError> {
    let written = diesel::insert_into(crate::schema::users::table)
        .values((
            crate::schema::users::id.eq(principal_id),
            crate::schema::users::password.eq::<Option<String>>(None),
            crate::schema::users::proper_name.eq(proper_name),
            crate::schema::users::email.eq(email),
        ))
        .on_conflict(crate::schema::users::id)
        .do_update()
        .set((
            crate::schema::users::password.eq(excluded(crate::schema::users::password)),
            crate::schema::users::proper_name.eq(excluded(crate::schema::users::proper_name)),
            crate::schema::users::email.eq(excluded(crate::schema::users::email)),
        ))
        .returning(ExternalUserRow::as_returning())
        .get_result::<ExternalUserRow>(connection)
        .await
        .optional()?;
    match written {
        Some(user) => Ok(user),
        None => crate::schema::users::table
            .find(principal_id)
            .select(ExternalUserRow::as_select())
            .first::<ExternalUserRow>(connection)
            .await
            .map_err(PostgresStorageError::from),
    }
}

async fn reconcile_groups(
    connection: &mut PostgresConnection,
    scope_id: i32,
    principal_id: i32,
    provider_kind: &str,
    groups: Vec<hubuum_storage_core::StorageExternalGroup>,
    sync_time: NaiveDateTime,
) -> Result<Vec<i32>, PostgresStorageError> {
    if groups.is_empty() {
        return Ok(Vec::new());
    }
    let rows = groups
        .into_iter()
        .map(|group| {
            let (key, name, description) = group.into_parts();
            ExternalGroupRow {
                identity_scope_id: scope_id,
                groupname: name,
                description: description.unwrap_or_default(),
                managed_by: provider_kind.to_string(),
                external_key: Some(key),
                last_sync_attempted_at: Some(sync_time),
                last_sync_success_at: Some(sync_time),
            }
        })
        .collect::<Vec<_>>();
    diesel::insert_into(crate::schema::groups::table)
        .values(&rows)
        .on_conflict((
            crate::schema::groups::identity_scope_id,
            crate::schema::groups::external_key,
        ))
        .do_update()
        .set((
            crate::schema::groups::groupname.eq(excluded(crate::schema::groups::groupname)),
            crate::schema::groups::description.eq(excluded(crate::schema::groups::description)),
            crate::schema::groups::managed_by.eq(excluded(crate::schema::groups::managed_by)),
            crate::schema::groups::last_sync_attempted_at
                .eq(excluded(crate::schema::groups::last_sync_attempted_at)),
            crate::schema::groups::last_sync_success_at
                .eq(excluded(crate::schema::groups::last_sync_success_at)),
        ))
        .execute(connection)
        .await?;
    // No-op revision triggers may suppress rows from `RETURNING`; resolve the
    // complete requested set explicitly after the batched upsert.
    let external_keys = rows
        .iter()
        .filter_map(|row| row.external_key.clone())
        .collect::<Vec<_>>();
    let saved = crate::schema::groups::table
        .filter(crate::schema::groups::identity_scope_id.eq(scope_id))
        .filter(crate::schema::groups::external_key.eq_any(&external_keys))
        .select((
            crate::schema::groups::id,
            crate::schema::groups::external_key,
        ))
        .load::<(i32, Option<String>)>(connection)
        .await?;
    let ids_by_key = saved
        .into_iter()
        .map(|(id, key)| {
            key.map(|key| (key, id)).ok_or_else(|| {
                PostgresStorageError::database(
                    "external group upsert returned a row without an external key",
                )
            })
        })
        .collect::<Result<HashMap<_, _>, _>>()?;
    let group_ids = rows
        .iter()
        .map(|row| {
            row.external_key
                .as_ref()
                .and_then(|key| ids_by_key.get(key))
                .copied()
                .ok_or_else(|| {
                    PostgresStorageError::database(
                        "external group upsert did not return every requested group",
                    )
                })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let memberships = group_ids
        .iter()
        .map(|group_id| ExternalMembershipRow {
            principal_id,
            group_id: *group_id,
        })
        .collect::<Vec<_>>();
    diesel::insert_into(crate::schema::group_memberships::table)
        .values(&memberships)
        .on_conflict_do_nothing()
        .execute(connection)
        .await?;
    let sources = rows
        .iter()
        .zip(&group_ids)
        .map(|(group, group_id)| ExternalMembershipSourceRow {
            principal_id,
            group_id: *group_id,
            source: EXTERNAL_MEMBERSHIP_SOURCE,
            source_scope_id: scope_id,
            source_key: group.external_key.clone().unwrap_or_default(),
        })
        .collect::<Vec<_>>();
    diesel::insert_into(crate::schema::group_membership_sources::table)
        .values(&sources)
        .on_conflict_do_nothing()
        .execute(connection)
        .await?;
    Ok(group_ids)
}

async fn remove_stale_memberships(
    connection: &mut PostgresConnection,
    scope_id: i32,
    principal_id: i32,
    synced_group_ids: &[i32],
) -> Result<(), PostgresStorageError> {
    diesel::delete(
        crate::schema::group_membership_sources::table
            .filter(crate::schema::group_membership_sources::principal_id.eq(principal_id))
            .filter(crate::schema::group_membership_sources::source.eq(EXTERNAL_MEMBERSHIP_SOURCE))
            .filter(crate::schema::group_membership_sources::source_scope_id.eq(scope_id))
            .filter(not(
                crate::schema::group_membership_sources::group_id.eq_any(synced_group_ids)
            )),
    )
    .execute(connection)
    .await?;
    let retained_group_ids = crate::schema::group_membership_sources::table
        .filter(crate::schema::group_membership_sources::principal_id.eq(principal_id))
        .select(crate::schema::group_membership_sources::group_id)
        .load::<i32>(connection)
        .await?;
    diesel::delete(
        crate::schema::group_memberships::table
            .filter(crate::schema::group_memberships::principal_id.eq(principal_id))
            .filter(not(
                crate::schema::group_memberships::group_id.eq_any(retained_group_ids)
            )),
    )
    .execute(connection)
    .await?;
    Ok(())
}

async fn database_now(
    connection: &mut PostgresConnection,
) -> Result<NaiveDateTime, PostgresStorageError> {
    diesel::sql_query(DATABASE_UTC_NOW_QUERY)
        .get_result::<DatabaseTimeRow>(connection)
        .await
        .map(|row| row.now)
        .map_err(PostgresStorageError::from)
}

fn validate_required(value: &str, field: &str) -> Result<(), PostgresStorageError> {
    if value.trim().is_empty() {
        Err(PostgresStorageError::invalid_input(format!(
            "{field} must not be empty"
        )))
    } else {
        Ok(())
    }
}

fn validate_positive_id(id: i32, field: &str) -> Result<(), PostgresStorageError> {
    if id > 0 {
        Ok(())
    } else {
        Err(PostgresStorageError::invalid_input(format!(
            "{field} must be greater than zero"
        )))
    }
}
