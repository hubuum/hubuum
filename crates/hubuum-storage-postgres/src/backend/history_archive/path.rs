//! Recheck every storage fact at one repeatable-read snapshot. No external
//! policy decision or artifact access is made while this transaction is open.
use super::*;
use crate::operations::{authorization, database_now};
use crate::schema::{collections, principals};
use diesel::{ExpressionMethods, QueryDsl};

fn absent() -> PostgresStorageError {
    PostgresStorageError::not_found("History request unavailable")
}

fn evidence(
    value: Option<Value>,
    target: StorageIdentityTarget,
) -> Result<StorageIdentitySubject, PostgresStorageError> {
    let evidence: StorageIdentityEvidence = serde_json::from_value(value.ok_or_else(absent)?)
        .map_err(|e| PostgresStorageError::invalid_persisted_value("archive path identity", e))?;
    crate::validate_persisted("archive path identity", evidence.for_target(target))?
        .subject()
        .ok_or_else(absent)
}

/// Recheck the live facts presented to policy for a path or one collection
/// timeline. Only a path additionally requires a root with no parent.
pub(super) async fn check_access(
    connection: &mut PostgresConnection,
    principal: &StorageAuthorizationPrincipal,
    actor: PrincipalIdentity,
    local_admin: Option<&StorageAuthorizationGroupMembershipQuery>,
    readers: &[(CollectionId, ResourceIdentity, &str)],
    boundary: Option<(CollectionId, ResourceIdentity)>,
) -> Result<(), PostgresStorageError> {
    let expected = readers
        .iter()
        .map(|&(id, resource, name)| (id, resource, Some(name)))
        .chain(boundary.map(|(id, resource)| (id, resource, None)));
    let ids = expected.clone().map(|(id, _, _)| id.id());
    let rows = collections::table
        .filter(collections::id.eq_any(ids))
        .select((
            collections::id,
            collections::name,
            collections::logical_identity,
            collections::parent_collection_id,
        ))
        .load::<(i32, String, Option<Value>, Option<i32>)>(connection)
        .await?;
    for (id, resource, name) in expected {
        let (_, current, value, parent) = rows
            .iter()
            .find(|row| row.0 == id.id())
            .ok_or_else(absent)?;
        let identity = evidence(
            value.clone(),
            StorageIdentityTarget::Resource {
                kind: StorageIdentityResourceKind::Collection,
                id: id.into(),
            },
        )?;
        if identity
            .record_identity()
            .is_none_or(|record| record.resource() != resource)
            || name.map_or(parent.is_some(), |authorized| authorized != current)
        {
            return Err(absent());
        }
    }
    let id = principal.principal_id();
    let value = principals::table
        .find(id.id())
        .select(principals::logical_identity)
        .first::<Option<Value>>(connection)
        .await
        .optional()?
        .flatten();
    let subject = evidence(value, StorageIdentityTarget::Principal(id))?;
    if !matches!(subject, StorageIdentitySubject::Principal { identity } if identity.known_identity() == Some(actor))
        || authorization::principal_on(connection, id.id()).await? != *principal
    {
        return Err(absent());
    }
    if let Some(admin) = local_admin
        && !authorization::group_member_on(connection, admin).await?
    {
        let requests = readers
            .iter()
            .map(|&(collection, _, _)| {
                StorageAuthorizationCollectionAccessQuery::new(
                    id,
                    collection,
                    [StorageAuthorizationPermission::ReadCollection],
                )
            })
            .collect::<Vec<_>>();
        let allowed = authorization::collection_batch_on(connection, &requests).await?;
        if allowed.len() != requests.len() || !allowed.into_iter().all(|decision| decision) {
            return Err(PostgresStorageError::permission_denied("Permission denied"));
        }
    }
    Ok(())
}

pub(super) async fn validated_capture_on(
    connection: &mut PostgresConnection,
    pin: &HistoryArchivePathPin,
    actor: PrincipalIdentity,
) -> Result<HistoryArchiveCapture, PostgresStorageError> {
    let permit = pin.permit();
    if let Some(snapshot) = retrieval::inspect_path_on(connection, pin.id(), actor, permit).await? {
        pin.validate(snapshot.capture(), Some(&snapshot), Utc::now())?;
        return Ok(snapshot.into_capture());
    }
    // inspect_path returns no row only for an unenrolled direct pin.
    // A missing or withdrawn capture cannot enter this branch.
    let capture = capture_on(connection, pin.id(), actor, false, permit.application())
        .await?
        .ok_or_else(absent)?;
    pin.validate(&capture, None, Utc::now())?;
    Ok(capture)
}

pub(super) async fn validate_on(
    connection: &mut PostgresConnection,
    check: &HistoryArchivePathCheck,
) -> Result<(), PostgresStorageError> {
    let readers = check
        .pins()
        .iter()
        .map(|pin| (pin.collection(), pin.resource(), pin.current_name()))
        .collect::<Vec<_>>();
    check_access(
        connection,
        check.principal(),
        check.actor(),
        check.local_admin(),
        &readers,
        Some((check.boundary(), check.boundary_resource())),
    )
    .await?;
    // The leaf owns the group's allowance. Keep only that capture while
    // checking each ancestor's immutable evidence and current charge.
    let (leaf, ancestors) = check.pins().split_first().ok_or_else(absent)?;
    let root = validated_capture_on(connection, leaf, check.actor()).await?;
    for pin in ancestors {
        let capture = validated_capture_on(connection, pin, check.actor()).await?;
        capture.validate_read_root(&root, Utc::now())?;
    }
    check.validate_time(database_now(connection).await?.and_utc())?;
    Ok(())
}
