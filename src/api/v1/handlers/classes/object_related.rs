use super::*;
use crate::services::authorization_resources::object_graph_class_relations;

#[utoipa::path(
    get,
    path = "/api/v1/classes/{class_id}/objects/{object_id}/related/objects",
    tag = "classes",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("class_id" = i32, Path, description = "Class ID"),
        ("object_id" = i32, Path, description = "Object ID"),
        ("ignore_classes" = Option<String>, Query, description = "Comma-separated class IDs to exclude from the returned connected objects"),
        ("ignore_self_class" = Option<bool>, Query, description = "Exclude connected objects in the same class as the root object. Defaults to true")
    ),
    responses(
        (status = 200, description = "Objects connected to the object", body = [HubuumObjectWithPath]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Class or object not found", body = ApiErrorResponse)
    )
)]
#[routes]
#[get("/{class_id}/objects/{object_id}/related/objects")]
#[get("/{class_id}/objects/{object_id}/related/objects/")]
async fn get_related_objects(
    context: AppContext,
    requestor: CatalogAccess,
    paths: web::Path<(HubuumClassID, HubuumObjectID)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let (class_id, object_id) = paths.into_inner();
    let target = context
        .object_service()
        .resolve(ObjectSelector::by_id(class_id, object_id))
        .await?;
    read_related_objects(context, requestor, target, req).await
}

#[utoipa::path(
    get,
    path = "/api/v1/classes/by-name/{class_name}/objects/by-name/{object_name}/related/objects",
    tag = "classes",
    summary = "Get related objects by class and object name",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("class_name" = String, Path, description = "Globally unique class name"),
        ("object_name" = String, Path, description = "Object name, unique within the class"),
        ("ignore_classes" = Option<String>, Query, description = "Comma-separated class IDs to exclude from the returned connected objects"),
        ("ignore_self_class" = Option<bool>, Query, description = "Exclude connected objects in the same class as the root object. Defaults to true")
    ),
    responses(
        (status = 200, description = "Objects connected to the object", body = [HubuumObjectWithPath]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Class/object name pair not found", body = ApiErrorResponse)
    )
)]
#[get("/by-name/{class_name}/objects/by-name/{object_name}/related/objects")]
async fn get_related_objects_by_name(
    context: AppContext,
    requestor: CatalogAccess,
    paths: web::Path<(String, String)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let (class_name, object_name) = paths.into_inner();
    let target = context
        .object_service()
        .resolve(ObjectSelector::by_name(class_name, object_name))
        .await?;
    read_related_objects(context, requestor, target, req).await
}

async fn read_related_objects(
    context: AppContext,
    requestor: CatalogAccess,
    target: ResolvedObjectTarget,
    req: HttpRequest,
) -> Result<ApiResponse<Vec<HubuumObjectWithPath>>, ApiError> {
    let user = &requestor.principal;
    let object = target.object();
    let query_string = req.query_string();

    let (mut params, related_options) = parse_related_objects_query(query_string)?;

    can!(
        &context,
        user,
        requestor.scopes(),
        [Permissions::ReadObject],
        object
    );

    if related_options.ignore_self_class {
        params.filters_mut().add_filter(
            FilterField::ClassId,
            SearchOperator::Equals { is_negated: true },
            &object.hubuum_class_id.to_string(),
        )?;
    }

    if !related_options.ignore_classes.is_empty() {
        params.filters_mut().add_filter(
            FilterField::ClassId,
            SearchOperator::Equals { is_negated: true },
            &related_options
                .ignore_classes
                .iter()
                .map(i32::to_string)
                .collect::<Vec<_>>()
                .join(","),
        )?;
    }

    debug!(
        message = "Getting objects connected to object",
        user_id = user.id().id(),
        class_id = object.hubuum_class_id,
        object_id = object.id(),
        query = query_string,
        ignore_classes = ?related_options.ignore_classes,
        ignore_self_class = related_options.ignore_self_class,
    );

    let search_params = prepare_db_pagination::<RelatedObjectGraphRow>(&params)?;
    let (hits, total_count) = user
        .objects_related_to_page(&context, object.clone(), search_params, requestor.scopes())
        .await?;

    ApiResponse::mapped_paginated(hits, total_count, &params, |page| {
        page.to_descendant_objects_with_path()
    })
}

#[utoipa::path(
    get,
    path = "/api/v1/classes/{class_id}/objects/{object_id}/related/relations",
    tag = "classes",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("class_id" = i32, Path, description = "Class ID"),
        ("object_id" = i32, Path, description = "Object ID")
    ),
    responses(
        (status = 200, description = "Direct relations touching the object", body = [HubuumObjectRelation]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Class or object not found", body = ApiErrorResponse)
    )
)]
#[routes]
#[get("/{class_id}/objects/{object_id}/related/relations")]
#[get("/{class_id}/objects/{object_id}/related/relations/")]
async fn get_related_object_relations(
    context: AppContext,
    requestor: CatalogAccess,
    paths: web::Path<(HubuumClassID, HubuumObjectID)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let (class_id, object_id) = paths.into_inner();
    let target = context
        .object_service()
        .resolve(ObjectSelector::by_id(class_id, object_id))
        .await?;
    read_related_object_relations(context, requestor, target, req).await
}

#[utoipa::path(
    get,
    path = "/api/v1/classes/by-name/{class_name}/objects/by-name/{object_name}/related/relations",
    tag = "classes",
    summary = "Get related object relations by class and object name",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("class_name" = String, Path, description = "Globally unique class name"),
        ("object_name" = String, Path, description = "Object name, unique within the class")
    ),
    responses(
        (status = 200, description = "Direct relations touching the object", body = [HubuumObjectRelation]),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Class/object name pair not found", body = ApiErrorResponse)
    )
)]
#[get("/by-name/{class_name}/objects/by-name/{object_name}/related/relations")]
async fn get_related_object_relations_by_name(
    context: AppContext,
    requestor: CatalogAccess,
    paths: web::Path<(String, String)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let (class_name, object_name) = paths.into_inner();
    let target = context
        .object_service()
        .resolve(ObjectSelector::by_name(class_name, object_name))
        .await?;
    read_related_object_relations(context, requestor, target, req).await
}

async fn read_related_object_relations(
    context: AppContext,
    requestor: CatalogAccess,
    target: ResolvedObjectTarget,
    req: HttpRequest,
) -> Result<ApiResponse<Vec<HubuumObjectRelation>>, ApiError> {
    let user = &requestor.principal;
    let params = parse_query_parameter(req.query_string())?;
    let object = target.object();
    can!(
        &context,
        user,
        requestor.scopes(),
        [Permissions::ReadObject],
        object
    );

    debug!(
        message = "Getting direct relations touching object",
        user_id = user.id().id(),
        class_id = object.hubuum_class_id,
        object_id = object.id(),
        query = req.query_string(),
    );

    let (relations, total_count) = if context
        .permission_backend()
        .supports_storage_visibility_filtering()
    {
        let search_params = prepare_db_pagination::<HubuumObjectRelation>(&params)?;
        user.object_relations_touching_page(
            &context,
            object.clone(),
            search_params,
            requestor.scopes(),
        )
        .await?
    } else {
        let mut required = params.filters().permissions()?;
        required.ensure_contains(&[Permissions::ReadObjectRelation]);
        let required = required.iter().copied().collect::<Vec<_>>();
        if !scope_allows(requestor.scopes(), &required) {
            return ApiResponse::paginated(Vec::new(), 0, &params);
        }
        let principal = PrincipalRef::load(&context, user).await?;
        let page = filter_authorized_cursor_page_from_storage(
            context.permission_backend(),
            &params,
            |candidate_options| async {
                relation_queries::list_object_relations_touching(
                    &context,
                    relation_queries::RelationAccess::new(user.id().id(), true, None),
                    object.id,
                    candidate_options,
                )
                .await
                .map(|page| page.0)
            },
            |candidates| {
                authorize_object_relation_candidates(
                    &context,
                    context.permission_backend(),
                    &principal,
                    requestor.scopes(),
                    required.clone(),
                    candidates,
                )
            },
        )
        .await?;
        (page.rows, page.total_count)
    };

    ApiResponse::paginated(relations, total_count, &params)
}

#[utoipa::path(
    get,
    path = "/api/v1/classes/{class_id}/objects/{object_id}/related/graph",
    tag = "classes",
    description = "Returns the complete bounded neighborhood graph as one response. This endpoint is not paginated: limit is a maximum related-node safety bound, include_total has no effect, and X-Total-Count is not returned.",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("class_id" = i32, Path, description = "Class ID"),
        ("object_id" = i32, Path, description = "Object ID")
    ),
    responses(
        (status = 200, description = "Neighborhood graph for the object", body = RelatedObjectGraph),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Class or object not found", body = ApiErrorResponse)
    )
)]
#[routes]
#[get("/{class_id}/objects/{object_id}/related/graph")]
#[get("/{class_id}/objects/{object_id}/related/graph/")]
async fn get_related_object_graph(
    context: AppContext,
    requestor: CatalogAccess,
    paths: web::Path<(HubuumClassID, HubuumObjectID)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let (class_id, object_id) = paths.into_inner();
    let target = context
        .object_service()
        .resolve(ObjectSelector::by_id(class_id, object_id))
        .await?;
    read_related_object_graph(context, requestor, target, req).await
}

#[utoipa::path(
    get,
    path = "/api/v1/classes/by-name/{class_name}/objects/by-name/{object_name}/related/graph",
    tag = "classes",
    summary = "Get the related-object graph by class and object name",
    description = "Returns the complete bounded neighborhood graph as one response. This endpoint is not paginated: limit is a maximum related-node safety bound, include_total has no effect, and X-Total-Count is not returned.",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("class_name" = String, Path, description = "Globally unique class name"),
        ("object_name" = String, Path, description = "Object name, unique within the class")
    ),
    responses(
        (status = 200, description = "Neighborhood graph for the object", body = RelatedObjectGraph),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Class/object name pair not found", body = ApiErrorResponse)
    )
)]
#[get("/by-name/{class_name}/objects/by-name/{object_name}/related/graph")]
async fn get_related_object_graph_by_name(
    context: AppContext,
    requestor: CatalogAccess,
    paths: web::Path<(String, String)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let (class_name, object_name) = paths.into_inner();
    let target = context
        .object_service()
        .resolve(ObjectSelector::by_name(class_name, object_name))
        .await?;
    read_related_object_graph(context, requestor, target, req).await
}

async fn read_related_object_graph(
    context: AppContext,
    requestor: CatalogAccess,
    target: ResolvedObjectTarget,
    req: HttpRequest,
) -> Result<ApiResponse<RelatedObjectGraph>, ApiError> {
    let user = &requestor.principal;
    let object = target.object();
    let (params, graph_limit) =
        prepare_graph_query_options(parse_query_parameter(req.query_string())?)?;

    can!(
        &context,
        user,
        requestor.scopes(),
        [Permissions::ReadObject],
        object
    );

    debug!(
        message = "Getting related object graph",
        user_id = user.id().id(),
        class_id = object.hubuum_class_id,
        object_id = object.id(),
        query = req.query_string(),
    );

    let root_object = object_with_root_path(object);
    let connected_objects = user
        .search_objects_related_to(&context, object.clone(), params, requestor.scopes())
        .await?;
    ensure_graph_result_within_limit(&connected_objects, graph_limit, "objects")?;
    let mut objects = Vec::with_capacity(connected_objects.len() + 1);
    objects.push(root_object);
    objects.extend(connected_objects.to_descendant_objects_with_path());

    let object_ids = objects.iter().map(|item| item.id).collect::<Vec<_>>();
    let relations = user
        .search_object_relations_between_ids(&context, &object_ids, requestor.scopes())
        .await?;

    let class_relations = if scope_allows(requestor.scopes(), &[Permissions::ReadClassRelation]) {
        let principal = PrincipalRef::load(&context, user).await?;
        object_graph_class_relations(&context, &principal, requestor.scopes(), &relations).await?
    } else {
        Vec::new()
    };
    Ok(ApiResponse::new(
        RelatedObjectGraph {
            objects,
            relations,
            class_relations,
        },
        StatusCode::OK,
    ))
}

#[utoipa::path(
    get,
    path = "/api/v1/classes/{class_id}/{from_object_id}/relations/{to_class_id}/{to_object_id}",
    tag = "classes",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("class_id" = i32, Path, description = "Source class ID"),
        ("from_object_id" = i32, Path, description = "Source object ID"),
        ("to_class_id" = i32, Path, description = "Target class ID"),
        ("to_object_id" = i32, Path, description = "Target object ID")
    ),
    responses(
        (status = 200, description = "Object relation", body = HubuumObjectRelation),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Relation not found", body = ApiErrorResponse)
    )
)]
#[get("/{class_id}/{from_object_id}/relations/{to_class_id}/{to_object_id}")]
async fn get_object_relation_from_class_and_objects(
    context: AppContext,
    requestor: CatalogAccess,
    paths: web::Path<(HubuumClassID, HubuumObjectID, HubuumClassID, HubuumObjectID)>,
) -> Result<impl Responder, ApiError> {
    let user = &requestor.principal;
    let (from_class, from_object, to_class, to_object) = paths.into_inner();

    debug!(
        message = "Getting object relation from class and objects",
        user_id = user.id().id(),
        class_id = from_class.id(),
        from_object_id = from_object.id(),
        to_object_id = to_object.id()
    );

    let target = context
        .object_relation_service()
        .resolve(ObjectRelationSelector::between(
            ObjectRelationEndpoint::new(from_class, from_object),
            ObjectRelationEndpoint::new(to_class, to_object),
        ))
        .await
        .map_err(|_| {
            ApiError::NotFound(format!(
                "Object {} of class {} is not related to object {}",
                from_object.id(),
                from_class.id(),
                to_object.id()
            ))
        })?;
    let resource = target.authorization_resource();
    authorize_resources(
        context.permission_backend(),
        &context,
        user,
        requestor.scopes(),
        vec![Permissions::ReadObjectRelation],
        vec![resource],
    )
    .await?;
    ApiResponse::ok_revisioned(*target.relation())
}

#[utoipa::path(
    delete,
    path = "/api/v1/classes/{class_id}/{from_object_id}/relations/{to_class_id}/{to_object_id}",
    tag = "classes",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("class_id" = i32, Path, description = "Source class ID"),
        ("from_object_id" = i32, Path, description = "Source object ID"),
        ("to_class_id" = i32, Path, description = "Target class ID"),
        ("to_object_id" = i32, Path, description = "Target object ID")
    ),
    responses(
        (status = 204, description = "Object relation deleted"),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Relation not found", body = ApiErrorResponse)
    )
)]
#[delete("/{class_id}/{from_object_id}/relations/{to_class_id}/{to_object_id}")]
async fn delete_object_relation(
    context: AppContext,
    requestor: CatalogAccess,
    paths: web::Path<(HubuumClassID, HubuumObjectID, HubuumClassID, HubuumObjectID)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let user = &requestor.principal;
    let (from_class, from_object, to_class, to_object) = paths.into_inner();

    debug!(
        message = "Deleting object relation",
        user_id = user.id().id(),
        from_class_id = from_class.id(),
        from_object_id = from_object.id(),
        to_class_id = to_class.id(),
        to_object_id = to_object.id()
    );

    let target = context
        .object_relation_service()
        .resolve(ObjectRelationSelector::between(
            ObjectRelationEndpoint::new(from_class, from_object),
            ObjectRelationEndpoint::new(to_class, to_object),
        ))
        .await
        .map_err(|_| {
            ApiError::NotFound(format!(
                "Class {} is not related to class {}",
                from_class.id(),
                to_class.id()
            ))
        })?;
    let relation = target.relation();
    let resource = target.authorization_resource();
    authorize_resources(
        context.permission_backend(),
        &context,
        user,
        requestor.scopes(),
        vec![Permissions::DeleteObjectRelation],
        vec![resource],
    )
    .await?;

    debug!(
        message = "Relation ID found",
        user_id = user.id().id(),
        class_id = from_class.id(),
        object_id = from_object.id(),
        relation_id = relation.id(),
        relation_id_actual = relation.id()
    );

    let etag = relation.entity_tag()?;
    let precondition = revision_precondition_for_tag(&req, &etag)?;
    let event_context = requestor.event_context(&req);
    with_revision_precondition(
        &context,
        precondition,
        context
            .object_relation_service()
            .delete(&target, &event_context),
    )
    .await?;
    Ok(ApiResponse::no_content_with_etag(etag))
}

#[utoipa::path(
    post,
    path = "/api/v1/classes/{class_id}/{from_object_id}/relations/{to_class_id}/{to_object_id}",
    tag = "classes",
    security(("bearer_auth" = []), ("delegated_keycloak" = [])),
    params(
        ("class_id" = i32, Path, description = "Source class ID"),
        ("from_object_id" = i32, Path, description = "Source object ID"),
        ("to_class_id" = i32, Path, description = "Target class ID"),
        ("to_object_id" = i32, Path, description = "Target object ID")
    ),
    responses(
        (status = 201, description = "Object relation created", body = HubuumObjectRelation),
        (status = 400, description = "Bad request", body = ApiErrorResponse),
        (status = 401, description = "Unauthorized", body = ApiErrorResponse),
        (status = 404, description = "Class or object not found", body = ApiErrorResponse),
        (status = 409, description = "Conflict", body = ApiErrorResponse)
    )
)]
#[post("/{class_id}/{from_object_id}/relations/{to_class_id}/{to_object_id}")]
async fn create_object_relation(
    context: AppContext,
    requestor: CatalogAccess,
    paths: web::Path<(HubuumClassID, HubuumObjectID, HubuumClassID, HubuumObjectID)>,
    req: HttpRequest,
) -> Result<impl Responder, ApiError> {
    let user = &requestor.principal;
    let (from_class, from_object, to_class, to_object) = paths.into_inner();

    debug!(
        message = "Creating object relation",
        user_id = user.id().id(),
        from_class = from_class.id(),
        from_object = from_object.id(),
        to_class = to_class.id(),
        to_object = to_object.id()
    );

    let prepared = context
        .object_relation_service()
        .prepare_create(ObjectRelationCreateSelector::between(
            ObjectRelationEndpoint::new(from_class, from_object),
            ObjectRelationEndpoint::new(to_class, to_object),
        ))
        .await?;
    let resource = prepared.authorization_resource();
    authorize_resources(
        context.permission_backend(),
        &context,
        user,
        requestor.scopes(),
        vec![Permissions::CreateObjectRelation],
        vec![resource],
    )
    .await?;

    let event_context = requestor.event_context(&req);
    let target = context
        .object_relation_service()
        .create(&prepared, &event_context)
        .await?;
    let relation = *target.relation();

    let location = api_locations::object_relation(
        from_class.id(),
        from_object.id(),
        to_class.id(),
        to_object.id(),
    )?;
    ApiResponse::created_revisioned(relation, location)
}
