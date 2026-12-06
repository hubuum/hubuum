use crate::api::etag::{RevisionedResource, revision_precondition, revision_precondition_for_tag};
use crate::api::locations as api_locations;
use crate::api::response::{ApiErrorResponse, ApiResponse};
use crate::api::v1::handlers::history::HistoryResponse;
use crate::can;
use crate::errors::ApiError;
use crate::extractors::{AccessEventContext, AdminAccess, Authenticated, CatalogAccess};
use crate::models::collection as collection_model;
use crate::models::search::parse_query_parameter;
use crate::models::{
    Collection, CollectionHistory, CollectionID, CollectionPermissionSet, EffectiveGroupPermission,
    Group, GroupID, GroupPermission, GroupResponse, HistoryAuthorizationSnapshot,
    NewCollectionWithAssignee, Permissions, PermissionsList, PrincipalID, UpdateCollection,
    UpdateCollectionParent,
};
use crate::pagination::{SKIPPED_TOTAL_COUNT, prepare_db_pagination};
use crate::permissions::visibility::{
    authorize_all_candidates, authorize_cursor_page_from_storage,
};
use crate::permissions::{AppContext, PrincipalRef, ResourceRef};
use crate::services::history::{
    HistoryCollectionFilter, collection_as_of, collection_history_paginated_with_total_count,
};
use crate::services::{authorization as authorization_service, catalog as catalog_service};
use crate::storage::with_revision_precondition;
use crate::traits::{UserPermissions, scope_allows};
use actix_web::{
    Either, HttpRequest, Responder, delete, get, http::StatusCode, patch, post, put, routes, web,
};
use tracing::{debug, info};

use crate::traits::PermissionController;

async fn local_collection_permission_set(
    context: &AppContext,
    collection: &Collection,
) -> Result<CollectionPermissionSet, ApiError> {
    authorization_service::collection_permission_set(context.backend(), collection.id, None).await
}

fn collection_precondition(
    request: &HttpRequest,
    resource: &impl RevisionedResource,
) -> Result<Option<crate::api::etag::RevisionPrecondition>, ApiError> {
    revision_precondition(request, resource)
}

async fn visible_hierarchy_collections(
    context: &AppContext,
    requestor: &CatalogAccess,
    collections: Vec<Collection>,
) -> Result<Vec<Collection>, ApiError> {
    let principal = PrincipalRef::load(context, &requestor.principal).await?;
    authorize_all_candidates(
        context.permission_backend(),
        &principal,
        collections,
        requestor.scopes(),
        vec![Permissions::ReadCollection],
        |collection| ResourceRef::named_collection(collection.id, Some(collection.name.clone())),
    )
    .await
}

#[utoipa::path(
    get,
    path = "/api/v1/collections",
    tag = "collections",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    responses(
        (status = 200, description = "Collections matching optional query filters", body = [Collection]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse)
    )
)]
#[routes]
#[get("")]
#[get("/")]
pub async fn get_collections(
    context: AppContext,
    requestor: CatalogAccess,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let user = &requestor.principal;
    debug!(
        message = "Collection list requested",
        requestor = user.name()
    );

    let query_string = req.query_string();

    let params = match parse_query_parameter(query_string) {
        Ok(params) => params,
        Err(e) => return Err(e),
    };

    let (result, total_count) = if context
        .permission_backend()
        .supports_storage_visibility_filtering()
    {
        let is_admin = crate::traits::AuthzSubject::is_admin(user, &context).await?;
        let search_params = prepare_db_pagination::<Collection>(&params)?;
        let (result, total_count) = catalog_service::list_collections(
            &context,
            user.id().id(),
            is_admin,
            requestor.scopes(),
            search_params,
        )
        .await?;
        let total_count = total_count.unwrap_or(SKIPPED_TOTAL_COUNT);
        (result, total_count)
    } else {
        if !scope_allows(requestor.scopes(), &[Permissions::ReadCollection]) {
            return ApiResponse::paginated(Vec::new(), 0, &params);
        }
        let principal = PrincipalRef::load(&context, user).await?;
        let principal_id = user.id().id();
        let page = authorize_cursor_page_from_storage(
            context.permission_backend(),
            &principal,
            requestor.scopes(),
            vec![Permissions::ReadCollection],
            &params,
            |candidate_options| async {
                let (candidates, _) = catalog_service::list_collections(
                    &context,
                    principal_id,
                    true,
                    None,
                    candidate_options,
                )
                .await?;
                Ok(candidates)
            },
            |collection| ResourceRef::collection(collection.id),
        )
        .await?;
        (page.rows, page.total_count)
    };
    ApiResponse::paginated(result, total_count, &params)
}

#[utoipa::path(
    post,
    path = "/api/v1/collections",
    tag = "collections",
    security(("bearer_auth" = [])),
    request_body = NewCollectionWithAssignee,
    responses(
        (status = 201, description = "Collection created", body = Collection),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 409, description = "Conflict", body = ApiErrorResponse)
    )
)]
#[routes]
#[post("")]
#[post("/")]
pub async fn create_collection(
    context: AppContext,
    new_collection_request: web::Json<NewCollectionWithAssignee>,
    requestor: AdminAccess,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let new_collection_request = new_collection_request.into_inner();
    debug!(
        message = "Collection create requested",
        requestor = requestor.user.id,
        new_collection = new_collection_request.name
    );

    let event_context = requestor.event_context(&req);
    let created_collection = context
        .collection_service()
        .create(new_collection_request, &event_context)
        .await?;

    let location = api_locations::collection(created_collection.id)?;
    ApiResponse::created_revisioned(created_collection, location)
}

#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}",
    tag = "collections",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID")
    ),
    responses(
        (status = 200, description = "Collection", body = Collection),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection not found", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}")]
pub async fn get_collection(
    context: AppContext,
    requestor: CatalogAccess,
    collection_id: web::Path<CollectionID>,
) -> Result<impl Responder, ApiError> {
    debug!(
        message = "Collection get requested",
        requestor = requestor.principal.name(),
        collection_id = collection_id.id()
    );

    let collection = context.collection_service().get(*collection_id).await?;

    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::ReadCollection],
        collection
    );

    ApiResponse::ok_revisioned(collection)
}

#[utoipa::path(
    patch,
    path = "/api/v1/collections/{collection_id}",
    tag = "collections",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID")
    ),
    request_body = UpdateCollection,
    responses(
        (status = 202, description = "Collection updated", body = Collection),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection not found", body = ApiErrorResponse)
    )
)]
#[patch("/{collection_id}")]
pub async fn update_collection(
    context: AppContext,
    requestor: CatalogAccess,
    collection_id: web::Path<CollectionID>,
    update_data: web::Json<UpdateCollection>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let collection_id = collection_id.into_inner();
    debug!(
        message = "Collection update requested",
        requestor = requestor.principal.name(),
        collection_id = collection_id.id()
    );

    let collection = context.collection_service().get(collection_id).await?;

    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::UpdateCollection],
        collection
    );

    let precondition = collection_precondition(&req, &collection)?;
    let event_context = requestor.event_context(&req);
    let updated_collection = with_revision_precondition(
        &context,
        precondition,
        context.collection_service().update(
            collection_id,
            update_data.into_inner(),
            &event_context,
        ),
    )
    .await?;
    ApiResponse::accepted_revisioned(updated_collection)
}

#[utoipa::path(
    delete,
    path = "/api/v1/collections/{collection_id}",
    tag = "collections",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID")
    ),
    responses(
        (status = 204, description = "Collection deleted"),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection not found", body = ApiErrorResponse)
    )
)]
#[delete("/{collection_id}")]
pub async fn delete_collection(
    context: AppContext,
    requestor: CatalogAccess,
    collection_id: web::Path<CollectionID>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    debug!(
        message = "Collection delete requested",
        requestor = requestor.principal.name(),
        collection_id = collection_id.id()
    );

    let collection = context.collection_service().get(*collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::DeleteCollection],
        collection
    );

    let etag = collection.entity_tag()?;
    let precondition = revision_precondition_for_tag(&req, &etag)?;
    let event_context = requestor.event_context(&req);
    with_revision_precondition(
        &context,
        precondition,
        context
            .collection_service()
            .delete(*collection_id, &event_context),
    )
    .await?;
    Ok(ApiResponse::no_content_with_etag(etag))
}

#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}/children",
    tag = "collections",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID")
    ),
    responses(
        (status = 200, description = "Readable direct child collections within token scope", body = [Collection]),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection not found", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}/children")]
pub async fn get_collection_children(
    context: AppContext,
    requestor: CatalogAccess,
    collection_id: web::Path<CollectionID>,
) -> Result<impl Responder, ApiError> {
    let collection = context.collection_service().get(*collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::ReadCollection],
        collection.clone()
    );

    let children = context
        .collection_service()
        .children(*collection_id)
        .await?;
    let children = visible_hierarchy_collections(&context, &requestor, children).await?;
    Ok(ApiResponse::new(children, StatusCode::OK))
}

#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}/ancestors",
    tag = "collections",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID")
    ),
    responses(
        (status = 200, description = "Readable ancestor collections within token scope, nearest parent first", body = [Collection]),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection not found", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}/ancestors")]
pub async fn get_collection_ancestors(
    context: AppContext,
    requestor: CatalogAccess,
    collection_id: web::Path<CollectionID>,
) -> Result<impl Responder, ApiError> {
    let collection = context.collection_service().get(*collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::ReadCollection],
        collection.clone()
    );

    let ancestors = context
        .collection_service()
        .ancestors(*collection_id)
        .await?;
    let ancestors = visible_hierarchy_collections(&context, &requestor, ancestors).await?;
    Ok(ApiResponse::new(ancestors, StatusCode::OK))
}

#[utoipa::path(
    put,
    path = "/api/v1/collections/{collection_id}/parent",
    tag = "collections",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID")
    ),
    request_body = UpdateCollectionParent,
    responses(
        (status = 202, description = "Collection moved", body = Collection),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 403, description = "Forbidden", body = ApiErrorResponse),
        (status = 404, description = "Collection not found", body = ApiErrorResponse),
        (status = 409, description = "Conflict", body = ApiErrorResponse)
    )
)]
#[put("/{collection_id}/parent")]
pub async fn move_collection_parent(
    context: AppContext,
    requestor: CatalogAccess,
    collection_id: web::Path<CollectionID>,
    update_parent: web::Json<UpdateCollectionParent>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let collection = context.collection_service().get(*collection_id).await?;
    let new_parent_id = update_parent.into_inner().parent_collection_id;
    let new_parent = context.collection_service().get(new_parent_id).await?;

    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::UpdateCollection],
        collection.clone()
    );

    if let Some(old_parent_id) = collection.parent_collection_id {
        let old_parent = context
            .collection_service()
            .get(CollectionID::new(old_parent_id)?)
            .await?;
        can!(
            &context,
            &requestor.principal,
            requestor.scopes(),
            [Permissions::DelegateCollection],
            old_parent
        );
    }

    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::DelegateCollection],
        new_parent
    );

    let precondition = collection_precondition(&req, &collection)?;
    let event_context = requestor.event_context(&req);
    let updated = with_revision_precondition(
        &context,
        precondition,
        context
            .collection_service()
            .move_to(*collection_id, new_parent_id, &event_context),
    )
    .await?;

    ApiResponse::accepted_revisioned(updated)
}

/// List all groups who have permissions for a collection
#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}/permissions",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID")
    ),
    responses(
        (status = 200, description = "Revisioned permission set", body = CollectionPermissionSet),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection not found", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}/permissions")]
pub async fn get_collection_permissions(
    context: AppContext,
    requestor: Authenticated,
    collection_id: web::Path<CollectionID>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    info!(
        message = "Collection permissions list requested",
        requestor = requestor.principal.name(),
        collection_id = collection_id.id()
    );

    let params = parse_query_parameter(req.query_string())?;

    let collection = context.collection_service().get(*collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::ReadCollection],
        collection
    );

    if context.permission_backend().uses_local_permission_store() {
        let permission_set = local_collection_permission_set(&context, &collection).await?;
        return Ok(Either::Left(ApiResponse::ok_revisioned(permission_set)?));
    }

    let (permissions, total_count) = context
        .permission_backend()
        .groups_with_permissions_on(*collection_id, &[], &params)
        .await?;
    Ok(Either::Right(ApiResponse::paginated(
        permissions,
        total_count,
        &params,
    )?))
}

/// List all permissions for a given group on a collection
#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}/permissions/group/{group_id}",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID"),
        ("group_id" = i32, Path, description = "Group ID")
    ),
    responses(
        (status = 200, description = "Revisioned permission set", body = CollectionPermissionSet),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection or group not found", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}/permissions/group/{group_id}")]
pub async fn get_collection_group_permissions(
    context: AppContext,
    requestor: Authenticated,
    params: web::Path<(CollectionID, GroupID)>,
) -> Result<impl Responder, ApiError> {
    use crate::models::permissions::Permissions;

    let (collection_id, group_id) = params.into_inner();

    info!(
        message = "Collection group permissions list requested",
        requestor = requestor.principal.name(),
        collection_id = collection_id.id(),
        group_id = group_id.id()
    );

    let collection = context.collection_service().get(collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::ReadCollection],
        collection
    );

    if context.permission_backend().uses_local_permission_store() {
        let permission_set = authorization_service::collection_permission_set(
            context.backend(),
            collection.id,
            Some(group_id.id()),
        )
        .await?;
        if permission_set.permissions.is_empty() {
            return Err(ApiError::NotFound(
                "Permission record not found".to_string(),
            ));
        }
        return Ok(Either::Left(ApiResponse::ok_revisioned(permission_set)?));
    }

    let permission = context
        .permission_backend()
        .group_permission_on(collection_id, group_id)
        .await?
        .ok_or_else(|| ApiError::NotFound("Permission record not found".to_string()))?;
    Ok(Either::Right(ApiResponse::new(permission, StatusCode::OK)))
}

#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}/permissions/effective/group/{group_id}",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID"),
        ("group_id" = i32, Path, description = "Group ID")
    ),
    responses(
        (status = 200, description = "Effective group permissions, including inherited ancestor grants", body = [EffectiveGroupPermission]),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection or group not found", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}/permissions/effective/group/{group_id}")]
pub async fn get_collection_effective_group_permissions(
    context: AppContext,
    requestor: Authenticated,
    params: web::Path<(CollectionID, GroupID)>,
) -> Result<impl Responder, ApiError> {
    if !context
        .permission_backend()
        .supports_permission_provenance()
    {
        return Err(ApiError::NotImplemented(
            "effective permission provenance is unavailable for the treetop backend".to_string(),
        ));
    }
    let (collection_id, group_id) = params.into_inner();
    let collection = context.collection_service().get(collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::ReadCollection],
        collection
    );

    let permissions =
        collection_model::effective_group_on(&context, collection_id.id(), group_id.id()).await?;

    Ok(ApiResponse::new(permissions, StatusCode::OK))
}

/// Post a permission set to a group on a collection
/// This will create a new entry if the group had no permissions,
/// or add to the existing entry if it did.
/// The body should be a JSON array of permissions:
/// ```json
/// [
///   "CreateObject",
///   "ReadCollection"
/// ]
/// ```
#[utoipa::path(
    post,
    path = "/api/v1/collections/{collection_id}/permissions/group/{group_id}",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID"),
        ("group_id" = i32, Path, description = "Group ID")
    ),
    request_body = Vec<Permissions>,
    responses(
        (status = 201, description = "Permissions set", body = CollectionPermissionSet),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection or group not found", body = ApiErrorResponse)
    )
)]
#[post("/{collection_id}/permissions/group/{group_id}")]
pub async fn grant_collection_group_permissions(
    context: AppContext,
    requestor: Authenticated,
    params: web::Path<(CollectionID, GroupID)>,
    permissions: web::Json<Vec<Permissions>>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let (collection_id, group_id) = params.into_inner();
    let permissions = PermissionsList::new(permissions.into_inner());

    info!(
        message = "Collection group permissions grant requested",
        requestor = requestor.principal.id().id(),
        collection_id = collection_id.id(),
        group_id = group_id.id(),
        permissions = ?permissions
    );

    let collection = context.collection_service().get(collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::DelegateCollection],
        collection
    );

    if context.permission_backend().uses_local_permission_store() {
        let current = local_collection_permission_set(&context, &collection).await?;
        let precondition = collection_precondition(&req, &current)?;
        let event_context = requestor.event_context(&req);
        with_revision_precondition(
            &context,
            precondition,
            collection.grant(&context, group_id, permissions, &event_context),
        )
        .await?;
        let updated = local_collection_permission_set(&context, &collection).await?;
        return Ok(Either::Left(ApiResponse::revisioned(
            updated,
            StatusCode::CREATED,
        )?));
    }

    context
        .permission_backend()
        .apply_permissions(collection_id, group_id, permissions, false)
        .await?;
    Ok(Either::Right(ApiResponse::created_empty()))
}

/// Replace all permissions for a group on a collection
/// This removes any existing permissions and applies the new set.
#[utoipa::path(
    put,
    path = "/api/v1/collections/{collection_id}/permissions/group/{group_id}",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID"),
        ("group_id" = i32, Path, description = "Group ID")
    ),
    request_body = Vec<Permissions>,
    responses(
        (status = 200, description = "Permissions replaced", body = CollectionPermissionSet),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection or group not found", body = ApiErrorResponse)
    )
)]
#[put("/{collection_id}/permissions/group/{group_id}")]
pub async fn replace_collection_group_permissions(
    context: AppContext,
    requestor: Authenticated,
    params: web::Path<(CollectionID, GroupID)>,
    permissions: web::Json<Vec<Permissions>>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let (collection_id, group_id) = params.into_inner();
    let permissions = PermissionsList::new(permissions.into_inner());

    info!(
        message = "Collection group permissions replace requested",
        requestor = requestor.principal.id().id(),
        collection_id = collection_id.id(),
        group_id = group_id.id(),
        permissions = ?permissions
    );

    let collection = context.collection_service().get(collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::DelegateCollection],
        collection
    );

    if permissions.is_empty() {
        return Err(ApiError::BadRequest(
            "Permissions list cannot be empty for replace operation, use DELETE endpoint instead"
                .to_string(),
        ));
    }

    if context.permission_backend().uses_local_permission_store() {
        let current = local_collection_permission_set(&context, &collection).await?;
        let precondition = collection_precondition(&req, &current)?;
        let event_context = requestor.event_context(&req);
        with_revision_precondition(
            &context,
            precondition,
            collection.set_permissions(&context, group_id, permissions, &event_context),
        )
        .await?;
        let updated = local_collection_permission_set(&context, &collection).await?;
        return Ok(Either::Left(ApiResponse::ok_revisioned(updated)?));
    }

    context
        .permission_backend()
        .apply_permissions(collection_id, group_id, permissions, true)
        .await?;
    Ok(Either::Right(ApiResponse::ok_empty()))
}

/// Revoke a permission set from a group on a collection
#[utoipa::path(
    delete,
    path = "/api/v1/collections/{collection_id}/permissions/group/{group_id}",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID"),
        ("group_id" = i32, Path, description = "Group ID")
    ),
    responses(
        (status = 200, description = "Permissions revoked", body = CollectionPermissionSet),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection or group not found", body = ApiErrorResponse)
    )
)]
#[delete("/{collection_id}/permissions/group/{group_id}")]
pub async fn revoke_collection_group_permissions(
    context: AppContext,
    requestor: Authenticated,
    params: web::Path<(CollectionID, GroupID)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let (collection_id, group_id) = params.into_inner();

    info!(
        message = "Collection group permissions revoke requested",
        requestor = requestor.principal.name(),
        collection_id = collection_id.id(),
        group_id = group_id.id()
    );

    let collection = context.collection_service().get(collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::DelegateCollection],
        collection
    );

    if context.permission_backend().uses_local_permission_store() {
        let current = local_collection_permission_set(&context, &collection).await?;
        let precondition = collection_precondition(&req, &current)?;
        let event_context = requestor.event_context(&req);
        with_revision_precondition(
            &context,
            precondition,
            collection.revoke_all(&context, group_id, &event_context),
        )
        .await?;
        let updated = local_collection_permission_set(&context, &collection).await?;
        return Ok(Either::Left(ApiResponse::ok_revisioned(updated)?));
    }

    context
        .permission_backend()
        .revoke_all(collection_id, group_id)
        .await?;
    Ok(Either::Right(ApiResponse::no_content()))
}

/// Check a specific permission for a group on a collection
#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}/permissions/group/{group_id}/{permission}",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID"),
        ("group_id" = i32, Path, description = "Group ID"),
        ("permission" = Permissions, Path, description = "Permission value")
    ),
    responses(
        (status = 204, description = "Group has permission"),
        (status = 404, description = "Group missing permission", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}/permissions/group/{group_id}/{permission}")]
pub async fn get_collection_group_permission(
    context: AppContext,
    requestor: Authenticated,
    params: web::Path<(CollectionID, GroupID, Permissions)>,
) -> Result<impl Responder, ApiError> {
    use crate::models::collection::group_can_on;

    let (collection_id, group_id, permission) = params.into_inner();

    info!(
        message = "Collection group permission check requested",
        requestor = requestor.principal.name(),
        collection_id = collection_id.id(),
        group_id = group_id.id(),
        permission = ?permission
    );

    let collection = context.collection_service().get(collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::ReadCollection],
        collection
    );

    let allowed = if context.permission_backend().uses_local_permission_store() {
        group_can_on(&context, group_id.id(), collection, permission).await?
    } else {
        context
            .permission_backend()
            .group_permission_on(collection_id, group_id)
            .await?
            .is_some_and(|row| row.granted().contains(&permission))
    };
    if allowed {
        return Ok(ApiResponse::no_content());
    }
    Ok(ApiResponse::not_found_empty())
}

/// Grant a specific permission to a group on a collection
/// If the group previously had no permissions, a new entry is created
#[utoipa::path(
    post,
    path = "/api/v1/collections/{collection_id}/permissions/group/{group_id}/{permission}",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID"),
        ("group_id" = i32, Path, description = "Group ID"),
        ("permission" = Permissions, Path, description = "Permission value")
    ),
    responses(
        (status = 201, description = "Permission granted", body = CollectionPermissionSet),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection or group not found", body = ApiErrorResponse)
    )
)]
#[post("/{collection_id}/permissions/group/{group_id}/{permission}")]
pub async fn grant_collection_group_permission(
    context: AppContext,
    requestor: Authenticated,
    params: web::Path<(CollectionID, GroupID, Permissions)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let (collection_id, group_id, permission) = params.into_inner();

    info!(
        message = "Collection group permission grant requested",
        requestor = requestor.principal.name(),
        collection_id = collection_id.id(),
        group_id = group_id.id(),
        permission = ?permission
    );

    let collection = context.collection_service().get(collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::DelegateCollection],
        collection
    );

    let permissions = PermissionsList::new([permission]);
    if context.permission_backend().uses_local_permission_store() {
        let current = local_collection_permission_set(&context, &collection).await?;
        let precondition = collection_precondition(&req, &current)?;
        let event_context = requestor.event_context(&req);
        with_revision_precondition(
            &context,
            precondition,
            collection.grant(&context, group_id, permissions, &event_context),
        )
        .await?;
        let updated = local_collection_permission_set(&context, &collection).await?;
        return Ok(Either::Left(ApiResponse::revisioned(
            updated,
            StatusCode::CREATED,
        )?));
    }

    context
        .permission_backend()
        .apply_permissions(collection_id, group_id, permissions, false)
        .await?;
    Ok(Either::Right(ApiResponse::created_empty()))
}

/// Revoke a specific permission from a group on a collection
#[utoipa::path(
    delete,
    path = "/api/v1/collections/{collection_id}/permissions/group/{group_id}/{permission}",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID"),
        ("group_id" = i32, Path, description = "Group ID"),
        ("permission" = Permissions, Path, description = "Permission value")
    ),
    responses(
        (status = 200, description = "Permission revoked", body = CollectionPermissionSet),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection or group not found", body = ApiErrorResponse)
    )
)]
#[delete("/{collection_id}/permissions/group/{group_id}/{permission}")]
pub async fn revoke_collection_group_permission(
    context: AppContext,
    requestor: Authenticated,
    params: web::Path<(CollectionID, GroupID, Permissions)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let (collection_id, group_id, permission) = params.into_inner();

    info!(
        message = "Collection group permission revoke requested",
        requestor = requestor.principal.name(),
        collection_id = collection_id.id(),
        group_id = group_id.id(),
        permission = ?permission
    );

    let collection = context.collection_service().get(collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::DelegateCollection],
        collection
    );

    let permissions = PermissionsList::new([permission]);
    if context.permission_backend().uses_local_permission_store() {
        let current = local_collection_permission_set(&context, &collection).await?;
        let precondition = collection_precondition(&req, &current)?;
        let event_context = requestor.event_context(&req);
        with_revision_precondition(
            &context,
            precondition,
            collection.revoke(&context, group_id, permissions, &event_context),
        )
        .await?;
        let updated = local_collection_permission_set(&context, &collection).await?;
        return Ok(Either::Left(ApiResponse::ok_revisioned(updated)?));
    }

    context
        .permission_backend()
        .revoke_permissions(collection_id, group_id, permissions)
        .await?;
    Ok(Either::Right(ApiResponse::no_content()))
}

/// List all permissions for a principal on a collection
#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}/permissions/principal/{principal_id}",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID"),
        ("principal_id" = i32, Path, description = "Principal ID")
    ),
    responses(
        (status = 200, description = "Principal permissions via group memberships", body = [GroupPermission]),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "No permissions found", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}/permissions/principal/{principal_id}")]
pub async fn get_collection_principal_permissions(
    context: AppContext,
    requestor: Authenticated,
    params: web::Path<(CollectionID, PrincipalID)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    if !context
        .permission_backend()
        .supports_permission_provenance()
    {
        return Err(ApiError::NotImplemented(
            "principal permission provenance is unavailable for the treetop backend".to_string(),
        ));
    }
    let (collection_id, principal_id) = params.into_inner();
    let query_options = parse_query_parameter(req.query_string())?;

    info!(
        message = "Collection principal permissions list requested",
        requestor = requestor.principal.name(),
        collection_id = collection_id.id(),
        principal_id = principal_id.id()
    );

    let collection = context.collection_service().get(collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::ReadCollection],
        collection
    );

    let search_params = prepare_db_pagination::<GroupPermission>(&query_options)?;
    let (permissions, total_count) = collection_model::principal_on_paginated_with_total_count(
        &context,
        principal_id,
        collection.clone(),
        &search_params,
    )
    .await?;

    if permissions.is_empty() && query_options.cursor().is_none() {
        return Err(ApiError::NotFound("No permissions found".to_string()));
    }

    ApiResponse::paginated(permissions, total_count, &query_options)
}

#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}/permissions/effective/principal/{principal_id}",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID"),
        ("principal_id" = i32, Path, description = "Principal ID")
    ),
    responses(
        (status = 200, description = "Effective principal permissions via group memberships, including inherited ancestor grants", body = [EffectiveGroupPermission]),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection not found", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}/permissions/effective/principal/{principal_id}")]
pub async fn get_collection_effective_principal_permissions(
    context: AppContext,
    requestor: Authenticated,
    params: web::Path<(CollectionID, PrincipalID)>,
) -> Result<impl Responder, ApiError> {
    if !context
        .permission_backend()
        .supports_permission_provenance()
    {
        return Err(ApiError::NotImplemented(
            "effective permission provenance is unavailable for the treetop backend".to_string(),
        ));
    }
    let (collection_id, principal_id) = params.into_inner();
    let collection = context.collection_service().get(collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::ReadCollection],
        collection.clone()
    );

    let permissions =
        collection_model::effective_principal_on(&context, principal_id, collection).await?;

    Ok(ApiResponse::new(permissions, StatusCode::OK))
}

/// List all groups that have any permissions on a collection
#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}/has_permissions/{permission}",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID"),
        ("permission" = Permissions, Path, description = "Permission value")
    ),
    responses(
        (status = 200, description = "Groups with permission", body = [GroupResponse]),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Collection not found", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}/has_permissions/{permission}")]
pub async fn get_collection_groups_with_permission(
    context: AppContext,
    requestor: Authenticated,
    params: web::Path<(CollectionID, Permissions)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let (collection_id, permission) = params.into_inner();
    let query_options = parse_query_parameter(req.query_string())?;

    info!(
        message = "Collection groups with permission list requested",
        requestor = requestor.principal.name(),
        collection_id = collection_id.id(),
        permission = ?permission
    );

    let collection = context.collection_service().get(collection_id).await?;
    can!(
        &context,
        &requestor.principal,
        requestor.scopes(),
        [Permissions::ReadCollection],
        collection
    );

    let search_params = prepare_db_pagination::<Group>(&query_options)?;
    let (groups, total_count) = if context.permission_backend().uses_local_permission_store() {
        collection_model::groups_can_on_paginated_with_total_count(
            &context,
            collection.id,
            permission,
            &search_params,
        )
        .await?
    } else {
        let (permissions, total_count) = context
            .permission_backend()
            .groups_with_permissions_on(collection_id, &[permission], &query_options)
            .await?;
        (
            permissions.into_iter().map(|row| row.group).collect(),
            total_count,
        )
    };

    let response = GroupResponse::from_groups(&context, groups).await?;

    ApiResponse::paginated(response, total_count, &query_options)
}

#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}/history",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(("collection_id" = i32, Path, description = "Collection ID")),
    responses(
        (status = 200, description = "Collection history", body = [HistoryResponse<CollectionHistory>]),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 403, description = "Forbidden", body = ApiErrorResponse),
        (status = 404, description = "Collection not found", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}/history")]
pub async fn get_collection_history(
    context: AppContext,
    requestor: Authenticated,
    collection_id: web::Path<CollectionID>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    use crate::api::v1::handlers::history::{
        HistoryResponse, authorize_history_page, can_read_deleted_history,
        readable_history_collection_ids, resolve_history_principal_names,
    };

    let user = &requestor.principal;
    let collection_id = collection_id.into_inner();
    let (entity_id, require_history) = match context.collection_service().get(collection_id).await {
        Ok(instance) => {
            can!(
                &context,
                user,
                requestor.scopes(),
                [Permissions::ReadCollection],
                instance
            );
            (instance.id, false)
        }
        Err(ApiError::NotFound(_))
            if can_read_deleted_history(
                &context,
                &requestor.principal,
                requestor.scopes().is_some(),
            )
            .await? =>
        {
            (collection_id.id(), true)
        }
        Err(err) => return Err(err),
    };

    let params = parse_query_parameter(req.query_string())?;
    let search_params = prepare_db_pagination::<CollectionHistory>(&params)?;
    let (rows, total_count) = if require_history {
        collection_history_paginated_with_total_count(
            entity_id,
            &context,
            &search_params,
            HistoryCollectionFilter::All,
        )
        .await?
    } else if context
        .permission_backend()
        .supports_storage_visibility_filtering()
    {
        let collection_ids = readable_history_collection_ids(
            &context,
            user,
            requestor.scopes(),
            Permissions::ReadCollection,
        )
        .await?;
        collection_history_paginated_with_total_count(
            entity_id,
            &context,
            &search_params,
            HistoryCollectionFilter::Visible(&collection_ids),
        )
        .await?
    } else {
        authorize_history_page(
            &context,
            user,
            requestor.scopes(),
            Permissions::ReadCollection,
            |candidate_params| {
                let context = &context;
                async move {
                    collection_history_paginated_with_total_count(
                        entity_id,
                        &context,
                        &candidate_params,
                        HistoryCollectionFilter::All,
                    )
                    .await
                    .map(|page| page.0)
                }
            },
            &params,
            |row| HistoryAuthorizationSnapshot::from(row),
        )
        .await?
    };
    if require_history && rows.is_empty() && params.cursor().is_none() {
        return Err(ApiError::NotFound(format!(
            "collection {entity_id} not found"
        )));
    }

    let principal_names = resolve_history_principal_names(&context, &rows).await?;

    ApiResponse::mapped_paginated(rows, total_count, &params, move |rows| {
        rows.into_iter()
            .map(|row| HistoryResponse::new(row, &principal_names))
            .collect()
    })
}

#[utoipa::path(
    get,
    path = "/api/v1/collections/{collection_id}/history/as-of",
    tag = "collections",
    security(("bearer_auth" = [])),
    params(
        ("collection_id" = i32, Path, description = "Collection ID"),
        ("at" = String, Query, description = "RFC3339 timestamp")
    ),
    responses(
        (status = 200, description = "Collection version at timestamp", body = HistoryResponse<CollectionHistory>),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 403, description = "Forbidden", body = ApiErrorResponse),
        (status = 404, description = "Collection or version not found", body = ApiErrorResponse)
    )
)]
#[get("/{collection_id}/history/as-of")]
pub async fn get_collection_as_of(
    context: AppContext,
    requestor: Authenticated,
    collection_id: web::Path<CollectionID>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    use crate::api::v1::handlers::history::{
        HistoryResponse, authorize_history_snapshot, can_read_deleted_history, parse_as_of,
        resolve_history_principal_names,
    };

    let user = &requestor.principal;
    let collection_id = collection_id.into_inner();
    let (entity_id, deleted) = match context.collection_service().get(collection_id).await {
        Ok(instance) => {
            can!(
                &context,
                user,
                requestor.scopes(),
                [Permissions::ReadCollection],
                instance
            );
            (instance.id, false)
        }
        Err(ApiError::NotFound(_))
            if can_read_deleted_history(
                &context,
                &requestor.principal,
                requestor.scopes().is_some(),
            )
            .await? =>
        {
            (collection_id.id(), true)
        }
        Err(err) => return Err(err),
    };

    let at = parse_as_of(req.query_string())?;
    let row = collection_as_of(entity_id, at, &context)
        .await?
        .ok_or_else(|| {
            ApiError::NotFound(format!("no version of collection {entity_id} at {at}"))
        })?;

    if !deleted {
        authorize_history_snapshot(
            &context,
            user,
            requestor.scopes(),
            Permissions::ReadCollection,
            HistoryAuthorizationSnapshot::from(&row),
        )
        .await?;
    }

    let principal_names =
        resolve_history_principal_names(&context, std::slice::from_ref(&row)).await?;
    Ok(ApiResponse::new(
        HistoryResponse::new(row, &principal_names),
        StatusCode::OK,
    ))
}
