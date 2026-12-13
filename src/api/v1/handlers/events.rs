use crate::api::response::{ApiErrorResponse, ApiResponse};
use actix_web::{HttpRequest, Responder, get, http::StatusCode, web};

use crate::errors::ApiError;
use crate::events::{EntityType, EventId, EventResponse};
use crate::extractors::Authenticated;
use crate::models::collection::user_can_on_any;
use crate::models::event_membership::{LifecycleMembershipPage, MembershipPageQuery};
use crate::models::search::{QueryOptions, parse_query_parameter_with_passthrough};
use crate::models::traits::check_if_object_in_class;
use crate::models::{
    CollectionID, ExportTemplateID, GroupID, HubuumClassID, HubuumObjectID, Permissions,
    RemoteTargetID, UserID,
};
use crate::pagination::prepare_db_pagination;
use crate::permissions::{
    AppContext, CompleteCollectionCandidateLimit, MAX_COMPLETE_COLLECTION_CANDIDATES, PrincipalRef,
};
use crate::services::event_administration::{
    list_audit_events, parse_audit_event_filters, protected_lifecycle_membership,
    scoped_movement_membership,
};
use crate::storage::StorageAuditEventFilters;
use crate::traits::AuthzSubject;
use crate::traits::scope_allows;
use uuid::Uuid;

#[utoipa::path(
    get,
    path = "/api/v1/events",
    tag = "events",
    security(("bearer_auth" = [])),
    params(
        ("lifecycle_name" = Option<String>, Query, description = "Exact transition name from the lifecycle audit catalog"),
        ("operation_id" = Option<Uuid>, Query, description = "Stable operation UUID from a lifecycle audit event"),
        ("resource_uuid" = Option<Uuid>, Query, description = "Historical resource UUID in a committed lifecycle membership manifest"),
        ("version_uuid" = Option<Uuid>, Query, description = "Historical version UUID in the same manifest member as resource_uuid, if supplied"),
        ("entity_type" = Option<String>, Query, description = "Optional event entity type filter"),
        ("entity_id" = Option<i32>, Query, description = "Optional event entity id filter"),
        ("include_relations" = Option<bool>, Query, description = "Include direct relation events for a class or object entity_type and entity_id; defaults to false"),
        ("action" = Option<String>, Query, description = "Optional action filter"),
        ("actor_kind" = Option<String>, Query, description = "Optional actor kind filter"),
        ("actor_user_id" = Option<i32>, Query, description = "Optional actor principal id filter"),
        ("initiator_user_id" = Option<i32>, Query, description = "Optional root task initiator principal id filter"),
        ("collection_id" = Option<i32>, Query, description = "Optional collection id filter"),
        ("occurred_after" = Option<String>, Query, description = "Optional lower occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("occurred_before" = Option<String>, Query, description = "Optional upper occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("limit" = Option<usize>, Query, description = "Cursor page size"),
        ("sort" = Option<String>, Query, description = "Comma-separated sort fields. Supported fields: id, occurred_at"),
        ("cursor" = Option<String>, Query, description = "Cursor token from X-Next-Cursor")
    ),
    responses(
        (status = 200, description = "Visible audit events", body = [EventResponse]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse)
    )
)]
#[get("")]
pub async fn get_events(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    list_visible_events(context, requestor, req, None).await
}

#[utoipa::path(
    get, path = "/api/v1/events/{event_uuid}", tag = "events",
    security(("bearer_auth" = [])),
    params(("event_uuid" = Uuid, Path, description = "Canonical audit event UUID")),
    responses(
        (status = 200, description = "Retained audit event with the current caller's visibility and redaction", body = EventResponse),
        (status = 401, description = "Authentication required", body = ApiErrorResponse),
        (status = 404, description = "No visible retained event with this UUID", body = ApiErrorResponse)
    )
)]
#[get("/{event_uuid}")]
pub async fn get_event(
    context: AppContext,
    requestor: Authenticated,
    event_uuid: web::Path<Uuid>,
) -> Result<impl Responder, ApiError> {
    let event = EventId::from(event_uuid.into_inner());
    let (collections, include_system) =
        visible_event_scope(&context, &requestor.principal, requestor.scopes()).await?;
    let mut options = QueryOptions::empty();
    options.set_include_total(false);
    options.set_limit(Some(1))?;
    let (rows, _) = list_audit_events(
        &context,
        collections,
        include_system,
        StorageAuditEventFilters::new().event_id(event),
        options,
    )
    .await?;
    let row = rows
        .into_iter()
        .find(|row| row.event_id == event.as_uuid())
        .ok_or_else(|| ApiError::NotFound("Audit event was not found".into()))?;
    Ok(ApiResponse::new_no_store(row, StatusCode::OK))
}

async fn list_visible_events(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
    entity_filter: Option<(EntityType, i32)>,
) -> Result<impl Responder, ApiError> {
    let mut filter_keys = vec![
        "entity_type",
        "entity_id",
        "include_relations",
        "action",
        "actor_kind",
        "actor_user_id",
        "initiator_user_id",
        "collection_id",
        "occurred_after",
        "occurred_before",
    ];

    if entity_filter.is_none() {
        filter_keys.extend([
            "lifecycle_name",
            "operation_id",
            "resource_uuid",
            "version_uuid",
        ]);
    }

    let (params, mut passthrough) =
        parse_query_parameter_with_passthrough(req.query_string(), &filter_keys)?;
    let filters = parse_audit_event_filters(&mut passthrough, entity_filter)?;
    let search_params = prepare_db_pagination::<EventResponse>(&params)?;
    let (accessible_collection_ids, include_collection_less) =
        visible_event_scope(&context, &requestor.principal, requestor.scopes()).await?;
    let (events, total_count) = list_audit_events(
        &context,
        accessible_collection_ids,
        include_collection_less,
        filters,
        search_params,
    )
    .await?;
    ApiResponse::paginated(events, total_count, &params)
}

pub(crate) async fn visible_event_scope<S>(
    context: &AppContext,
    principal: &S,
    scopes: Option<&crate::models::TokenScope>,
) -> Result<(Vec<i32>, bool), ApiError>
where
    S: AuthzSubject + ?Sized,
{
    let (visible_collections, include_collection_less) = if context
        .permission_backend()
        .supports_storage_visibility_filtering()
    {
        let collections =
            user_can_on_any(context, principal, Permissions::ReadAudit, scopes).await?;
        let include_collection_less = scopes.is_none() && principal.is_admin(context).await?;
        (collections, include_collection_less)
    } else if scope_allows(scopes, &[Permissions::ReadAudit]) {
        let policy_principal = PrincipalRef::load(context, principal).await?;
        let collections = context
            .permission_backend()
            .collections_user_can(
                &policy_principal,
                &[Permissions::ReadAudit],
                CompleteCollectionCandidateLimit::try_new(MAX_COMPLETE_COLLECTION_CANDIDATES)?,
            )
            .await?;
        let include_collection_less = scopes.is_none()
            && context
                .permission_backend()
                .is_admin(&policy_principal)
                .await?;
        (collections, include_collection_less)
    } else {
        (Vec::new(), false)
    };
    let mut accessible_collection_ids = visible_collections
        .iter()
        .map(|collection| collection.id)
        .collect::<Vec<_>>();
    if let Some(scope) = scopes {
        scope.retain_allowed_collection_ids(&mut accessible_collection_ids);
    }
    Ok((accessible_collection_ids, include_collection_less))
}

#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}/events",
    tag = "events",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection id"),
        ("action" = Option<String>, Query, description = "Optional action filter"),
        ("actor_kind" = Option<String>, Query, description = "Optional actor kind filter"),
        ("actor_user_id" = Option<i32>, Query, description = "Optional actor principal id filter"),
        ("initiator_user_id" = Option<i32>, Query, description = "Optional root task initiator principal id filter"),
        ("occurred_after" = Option<String>, Query, description = "Optional lower occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("occurred_before" = Option<String>, Query, description = "Optional upper occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("limit" = Option<usize>, Query, description = "Cursor page size"),
        ("sort" = Option<String>, Query, description = "Comma-separated sort fields. Supported fields: id, occurred_at"),
        ("cursor" = Option<String>, Query, description = "Cursor token from X-Next-Cursor")
    ),
    responses(
        (status = 200, description = "Visible collection audit events", body = [EventResponse]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}/events")]
pub async fn get_collection_events(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
    collection_id: web::Path<CollectionID>,
) -> Result<impl Responder, ApiError> {
    list_visible_events(
        context,
        requestor,
        req,
        Some((EntityType::Collection, collection_id.into_inner().id())),
    )
    .await
}

#[utoipa::path(
    get,
    path = "/api/v1/classes/{class_id}/events",
    tag = "events",
    security(("bearer_auth" = [])),
    params(
        ("class_id" = i32, Path, description = "Class id"),
        ("include_relations" = Option<bool>, Query, description = "Include class relation events touching this class; defaults to false"),
        ("action" = Option<String>, Query, description = "Optional action filter"),
        ("actor_kind" = Option<String>, Query, description = "Optional actor kind filter"),
        ("actor_user_id" = Option<i32>, Query, description = "Optional actor principal id filter"),
        ("initiator_user_id" = Option<i32>, Query, description = "Optional root task initiator principal id filter"),
        ("collection_id" = Option<i32>, Query, description = "Optional collection id filter"),
        ("occurred_after" = Option<String>, Query, description = "Optional lower occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("occurred_before" = Option<String>, Query, description = "Optional upper occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("limit" = Option<usize>, Query, description = "Cursor page size"),
        ("sort" = Option<String>, Query, description = "Comma-separated sort fields. Supported fields: id, occurred_at"),
        ("cursor" = Option<String>, Query, description = "Cursor token from X-Next-Cursor")
    ),
    responses(
        (status = 200, description = "Visible class audit events", body = [EventResponse]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse)
    )
)]
#[get("/{class_id}/events")]
pub async fn get_class_events(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
    class_id: web::Path<HubuumClassID>,
) -> Result<impl Responder, ApiError> {
    list_visible_events(
        context,
        requestor,
        req,
        Some((EntityType::Class, class_id.into_inner().id())),
    )
    .await
}

#[utoipa::path(
    get,
    path = "/api/v1/classes/{class_id}/{object_id}/events",
    tag = "events",
    security(("bearer_auth" = [])),
    params(
        ("class_id" = i32, Path, description = "Class id"),
        ("object_id" = i32, Path, description = "Object id"),
        ("include_relations" = Option<bool>, Query, description = "Include object relation events touching this object; defaults to false"),
        ("action" = Option<String>, Query, description = "Optional action filter"),
        ("actor_kind" = Option<String>, Query, description = "Optional actor kind filter"),
        ("actor_user_id" = Option<i32>, Query, description = "Optional actor principal id filter"),
        ("initiator_user_id" = Option<i32>, Query, description = "Optional root task initiator principal id filter"),
        ("collection_id" = Option<i32>, Query, description = "Optional collection id filter"),
        ("occurred_after" = Option<String>, Query, description = "Optional lower occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("occurred_before" = Option<String>, Query, description = "Optional upper occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("limit" = Option<usize>, Query, description = "Cursor page size"),
        ("sort" = Option<String>, Query, description = "Comma-separated sort fields. Supported fields: id, occurred_at"),
        ("cursor" = Option<String>, Query, description = "Cursor token from X-Next-Cursor")
    ),
    responses(
        (status = 200, description = "Visible object audit events", body = [EventResponse]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Object not found in the requested class", body = ApiErrorResponse)
    )
)]
#[get("/{class_id}/{object_id}/events")]
pub async fn get_object_events(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
    path: web::Path<(HubuumClassID, HubuumObjectID)>,
) -> Result<impl Responder, ApiError> {
    let (class_id, object_id) = path.into_inner();
    check_if_object_in_class(&context, &class_id, &object_id).await?;
    list_visible_events(
        context,
        requestor,
        req,
        Some((EntityType::Object, object_id.id())),
    )
    .await
}

#[utoipa::path(
    get,
    path = "/api/v1/iam/users/{user_id}/events",
    tag = "events",
    security(("bearer_auth" = [])),
    params(
        ("user_id" = i32, Path, description = "User principal id"),
        ("action" = Option<String>, Query, description = "Optional action filter"),
        ("actor_kind" = Option<String>, Query, description = "Optional actor kind filter"),
        ("actor_user_id" = Option<i32>, Query, description = "Optional actor principal id filter"),
        ("initiator_user_id" = Option<i32>, Query, description = "Optional root task initiator principal id filter"),
        ("collection_id" = Option<i32>, Query, description = "Optional collection id filter"),
        ("occurred_after" = Option<String>, Query, description = "Optional lower occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("occurred_before" = Option<String>, Query, description = "Optional upper occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("limit" = Option<usize>, Query, description = "Cursor page size"),
        ("sort" = Option<String>, Query, description = "Comma-separated sort fields. Supported fields: id, occurred_at"),
        ("cursor" = Option<String>, Query, description = "Cursor token from X-Next-Cursor")
    ),
    responses(
        (status = 200, description = "Visible user audit events", body = [EventResponse]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse)
    )
)]
#[get("/{user_id}/events")]
pub async fn get_user_events(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
    user_id: web::Path<UserID>,
) -> Result<impl Responder, ApiError> {
    list_visible_events(
        context,
        requestor,
        req,
        Some((EntityType::User, user_id.into_inner().id())),
    )
    .await
}

#[utoipa::path(
    get,
    path = "/api/v1/iam/groups/{group_id}/events",
    tag = "events",
    security(("bearer_auth" = [])),
    params(
        ("group_id" = i32, Path, description = "Group principal id"),
        ("action" = Option<String>, Query, description = "Optional action filter"),
        ("actor_kind" = Option<String>, Query, description = "Optional actor kind filter"),
        ("actor_user_id" = Option<i32>, Query, description = "Optional actor principal id filter"),
        ("initiator_user_id" = Option<i32>, Query, description = "Optional root task initiator principal id filter"),
        ("collection_id" = Option<i32>, Query, description = "Optional collection id filter"),
        ("occurred_after" = Option<String>, Query, description = "Optional lower occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("occurred_before" = Option<String>, Query, description = "Optional upper occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("limit" = Option<usize>, Query, description = "Cursor page size"),
        ("sort" = Option<String>, Query, description = "Comma-separated sort fields. Supported fields: id, occurred_at"),
        ("cursor" = Option<String>, Query, description = "Cursor token from X-Next-Cursor")
    ),
    responses(
        (status = 200, description = "Visible group audit events", body = [EventResponse]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse)
    )
)]
#[get("/{group_id}/events")]
pub async fn get_group_events(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
    group_id: web::Path<GroupID>,
) -> Result<impl Responder, ApiError> {
    list_visible_events(
        context,
        requestor,
        req,
        Some((EntityType::Group, group_id.into_inner().id())),
    )
    .await
}

#[utoipa::path(
    get,
    path = "/api/v1/export-templates/{template_id}/events",
    tag = "events",
    security(("bearer_auth" = [])),
    params(
        ("template_id" = i32, Path, description = "Export template id"),
        ("action" = Option<String>, Query, description = "Optional action filter"),
        ("actor_kind" = Option<String>, Query, description = "Optional actor kind filter"),
        ("actor_user_id" = Option<i32>, Query, description = "Optional actor principal id filter"),
        ("initiator_user_id" = Option<i32>, Query, description = "Optional root task initiator principal id filter"),
        ("collection_id" = Option<i32>, Query, description = "Optional collection id filter"),
        ("occurred_after" = Option<String>, Query, description = "Optional lower occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("occurred_before" = Option<String>, Query, description = "Optional upper occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("limit" = Option<usize>, Query, description = "Cursor page size"),
        ("sort" = Option<String>, Query, description = "Comma-separated sort fields. Supported fields: id, occurred_at"),
        ("cursor" = Option<String>, Query, description = "Cursor token from X-Next-Cursor")
    ),
    responses(
        (status = 200, description = "Visible export template audit events", body = [EventResponse]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse)
    )
)]
#[get("/{template_id}/events")]
pub async fn get_export_template_events(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
    template_id: web::Path<ExportTemplateID>,
) -> Result<impl Responder, ApiError> {
    list_visible_events(
        context,
        requestor,
        req,
        Some((EntityType::ExportTemplate, template_id.into_inner().id())),
    )
    .await
}

#[utoipa::path(
    get,
    path = "/api/v1/remote-targets/{target_id}/events",
    tag = "events",
    security(("bearer_auth" = [])),
    params(
        ("target_id" = i32, Path, description = "Remote target id"),
        ("action" = Option<String>, Query, description = "Optional action filter"),
        ("actor_kind" = Option<String>, Query, description = "Optional actor kind filter"),
        ("actor_user_id" = Option<i32>, Query, description = "Optional actor principal id filter"),
        ("initiator_user_id" = Option<i32>, Query, description = "Optional root task initiator principal id filter"),
        ("collection_id" = Option<i32>, Query, description = "Optional collection id filter"),
        ("occurred_after" = Option<String>, Query, description = "Optional lower occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("occurred_before" = Option<String>, Query, description = "Optional upper occurred_at bound, RFC3339 or YYYY-MM-DD"),
        ("limit" = Option<usize>, Query, description = "Cursor page size"),
        ("sort" = Option<String>, Query, description = "Comma-separated sort fields. Supported fields: id, occurred_at"),
        ("cursor" = Option<String>, Query, description = "Cursor token from X-Next-Cursor")
    ),
    responses(
        (status = 200, description = "Visible remote target audit events", body = [EventResponse]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse)
    )
)]
#[get("/{target_id}/events")]
pub async fn get_remote_target_events(
    context: AppContext,
    requestor: Authenticated,
    req: HttpRequest,
    target_id: web::Path<RemoteTargetID>,
) -> Result<impl Responder, ApiError> {
    list_visible_events(
        context,
        requestor,
        req,
        Some((EntityType::RemoteTarget, target_id.into_inner().id())),
    )
    .await
}

#[utoipa::path(
    get, path = "/api/v1/events/{event_uuid}/members", tag = "events",
    description = "Read the protected, collection-scoped version identities for an original audit event. Collection audit readers may read warm movement membership while they can read the original live collection. Other protected membership requires an unscoped administrator. Each page checks the credential again.",
    security(("bearer_auth" = [])),
    params(
        ("event_uuid" = Uuid, Path, description = "Event UUID from protected offline erasure, hot-history expiry, or a warm archive movement"),
        ("limit" = Option<u16>, Query, minimum = 1, maximum = 250, description = "Page limit, default 100."),
        ("cursor" = Option<String>, Query, description = "Continuation returned for this event and credential.")
    ),
    responses(
        (status = 200, description = "Protected membership for an unscoped administrator, or warm movement membership for an authorized collection audit reader", body = LifecycleMembershipPage),
        (status = 400, description = "Invalid page parameters", body = ApiErrorResponse),
        (status = 401, description = "Authentication required", body = ApiErrorResponse),
        (status = 404, description = "No visible protected lifecycle membership", body = ApiErrorResponse),
        (status = 503, description = "Storage temporarily unavailable", body = ApiErrorResponse)
    )
)]
#[get("/{event_uuid}/members")]
pub async fn get_event_members(
    context: AppContext,
    requestor: Authenticated,
    event: web::Path<Uuid>,
    request: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let hidden = || ApiError::NotFound("Event membership was not found".into());
    let event = event.into_inner();
    let membership = if let Some(administrator) = requestor.optional_runtime_admin(&context).await?
    {
        protected_lifecycle_membership(&context, &administrator, event).await?
    } else {
        let (visible, _) =
            visible_event_scope(&context, &requestor.principal, requestor.scopes()).await?;
        scoped_movement_membership(&context, visible, event).await?
    }
    .ok_or_else(hidden)?;
    let page = web::Query::<MembershipPageQuery>::from_query(request.query_string())
        .map_err(|_| ApiError::BadRequest("Invalid membership page parameters".into()))?
        .into_inner()
        .page(
            &membership,
            event,
            requestor.principal.id(),
            requestor.token_meta.id(),
        )?;
    Ok(ApiResponse::new_no_store(page, StatusCode::OK))
}

pub fn config(cfg: &mut web::ServiceConfig) {
    cfg.service(get_events)
        .service(get_event_members)
        .service(get_event);
}
