// @generated automatically by Diesel CLI.

diesel::table! {
    artifact_attempts (artifact_id) {
        artifact_id -> Uuid,
        attempt_id -> Uuid,
        destination_id -> Uuid,
        object_version -> Uuid,
        state -> Text,
        block_bytes -> Int4,
        max_bytes -> Int8,
        max_blocks -> Int4,
        max_manifest_bytes -> Int4,
        byte_size -> Int8,
        block_count -> Int4,
        manifest -> Nullable<Bytea>,
        manifest_sha256 -> Nullable<Bytea>,
        expires_at -> Timestamptz,
    }
}

diesel::table! {
    artifact_chunks (artifact_id, ordinal) {
        artifact_id -> Uuid,
        ordinal -> Int4,
        content -> Bytea,
    }
}

diesel::table! {
    artifact_destinations (id) {
        id -> Uuid,
        name -> Text,
    }
}

diesel::table! {
    artifact_task_owners (artifact_id) {
        artifact_id -> Uuid,
        task_identity -> Uuid,
        task_id -> Int4,
        lease_token -> Uuid,
        worker_identity -> Uuid,
        spool_bytes -> Int8,
        cleanup_after -> Nullable<Timestamptz>,
        reserved_bytes -> Int8,
        output_expires_at -> Timestamptz,
        archive_resource -> Nullable<Uuid>,
        archive_version -> Nullable<Uuid>,
        archive_ready_at -> Nullable<Timestamptz>,
        archive_scope -> Nullable<Jsonb>,
    }
}

diesel::table! {
    auth_interaction_capacity (singleton) {
        singleton -> Bool,
        retained -> Int8,
    }
}

diesel::table! {
    auth_interactions (id) {
        id -> Uuid,
        client_id -> Text,
        actor_id -> Nullable<Int4>,
        user_code_digest -> Nullable<Text>,
        created_at -> Timestamptz,
        expires_at -> Timestamptz,
        retain_until -> Timestamptz,
        document -> Jsonb,
        active_until -> Nullable<Timestamptz>,
    }
}

diesel::table! {
    auth_sessions (id) {
        id -> Uuid,
        principal_id -> Int4,
        #[max_length = 128]
        client_id -> Varchar,
        authenticated_at -> Timestamp,
        last_refreshed_at -> Timestamp,
        access_seconds -> Int8,
        idle_seconds -> Int8,
        absolute_expires_at -> Timestamp,
        idle_expires_at -> Timestamp,
        retain_until -> Timestamp,
        revoked_at -> Nullable<Timestamp>,
        revocation_reason -> Nullable<Text>,
    }
}

diesel::table! {
    auth_upstream_credentials (session_id) {
        session_id -> Uuid,
        principal_id -> Int4,
        provider_id -> Uuid,
        revision -> Int8,
        document -> Jsonb,
    }
}

diesel::table! {
    authentication_provider_bindings (name) {
        name -> Text,
        provider_id -> Uuid,
        kind -> Text,
        namespace -> Text,
    }
}

diesel::table! {
    backup_task_outputs (id) {
        id -> Int4,
        task_id -> Int4,
        document -> Bytea,
        byte_size -> Int8,
        #[max_length = 64]
        sha256 -> Varchar,
        output_expires_at -> Timestamp,
        created_at -> Timestamp,
        logical_identity -> Nullable<Jsonb>,
        artifact_reference -> Nullable<Jsonb>,
    }
}

diesel::table! {
    class_computation_state (class_id) {
        class_id -> Int4,
        evaluation_revision -> Int8,
        rebuild_status -> Varchar,
        active_task_id -> Nullable<Int4>,
        last_error -> Nullable<Varchar>,
        created_at -> Timestamp,
        updated_at -> Timestamp,
    }
}

diesel::table! {
    class_schema_history (id) {
        id -> Int8,
        class_id -> Int4,
        revision -> Int8,
        snapshot -> Jsonb,
        operation -> Text,
        occurred_at -> Timestamptz,
        actor_id -> Nullable<Int4>,
        task_id -> Nullable<Int4>,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    class_schema_revisions (class_id, revision) {
        class_id -> Int4,
        revision -> Int8,
        json_schema -> Nullable<Jsonb>,
        validate_schema -> Bool,
        status -> Text,
        created_at -> Timestamptz,
        created_by -> Nullable<Int4>,
        activated_at -> Nullable<Timestamptz>,
        activation_policy -> Nullable<Text>,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    class_schema_state (class_id) {
        class_id -> Int4,
        active_revision -> Int8,
        last_revision -> Int8,
        object_count -> Int8,
        object_epoch -> Int8,
    }
}

diesel::table! {
    collection_authorization_state (collection_id) {
        collection_id -> Int4,
        revision -> Int8,
    }
}

diesel::table! {
    collection_closure (ancestor_collection_id, descendant_collection_id) {
        ancestor_collection_id -> Int4,
        descendant_collection_id -> Int4,
        depth -> Int4,
    }
}

diesel::table! {
    collection_description_digest_history (history_id) {
        history_id -> Int8,
        digest -> Bytea,
        encoded_bytes -> Int4,
    }
}

diesel::table! {
    collections (id) {
        id -> Int4,
        name -> Varchar,
        description -> Varchar,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        parent_collection_id -> Nullable<Int4>,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    collections_history (history_id) {
        id -> Int4,
        name -> Varchar,
        description -> Varchar,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        parent_collection_id -> Nullable<Int4>,
        op -> Varchar,
        valid_from -> Timestamptz,
        valid_to -> Nullable<Timestamptz>,
        actor_id -> Nullable<Int4>,
        history_id -> Int8,
        actor_kind -> Nullable<Text>,
        initiator_user_id -> Nullable<Int4>,
        task_id -> Nullable<Int4>,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    computed_field_definitions (id) {
        id -> Int4,
        class_id -> Int4,
        visibility -> Varchar,
        owner_user_id -> Nullable<Int4>,
        key -> Varchar,
        label -> Varchar,
        description -> Varchar,
        operation -> Jsonb,
        result_type -> Varchar,
        enabled -> Bool,
        revision -> Int8,
        semantics_version -> Int2,
        created_by -> Nullable<Int4>,
        updated_by -> Nullable<Int4>,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    computed_field_history (history_id) {
        history_id -> Int8,
        class_id -> Int4,
        valid_from -> Timestamptz,
        valid_to -> Nullable<Timestamptz>,
        evaluator_version -> Int2,
        definitions -> Jsonb,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    credential_activity (id) {
        id -> Int8,
        token_id -> Nullable<Int4>,
        session_id -> Nullable<Uuid>,
        issuer_id -> Nullable<Int4>,
        issuance_method -> Nullable<Text>,
        issued_at -> Nullable<Timestamp>,
        creation_address -> Nullable<Text>,
        creation_method -> Nullable<Text>,
        overflow_since -> Nullable<Timestamp>,
    }
}

diesel::table! {
    credential_approvals (id) {
        id -> Int4,
        actor_id -> Int4,
        token_id -> Int4,
        operation -> Text,
        restore_job_id -> Nullable<Int8>,
        invalidated_at -> Nullable<Timestamp>,
        target_id -> Nullable<Int4>,
        secret_digest -> Text,
        request_digest -> Text,
        authenticated_at -> Timestamp,
        expires_at -> Timestamp,
        consumed_at -> Nullable<Timestamp>,
        security_candidate_id -> Nullable<Uuid>,
    }
}

diesel::table! {
    credential_sources (id) {
        id -> Int8,
        activity_id -> Int8,
        address -> Text,
        address_method -> Text,
        first_seen -> Timestamp,
        last_seen -> Timestamp,
    }
}

diesel::table! {
    event_deliveries (id) {
        id -> Int8,
        event_id -> Int8,
        subscription_id -> Int4,
        status -> Varchar,
        attempts -> Int4,
        next_attempt_at -> Timestamp,
        last_error -> Nullable<Text>,
        locked_until -> Nullable<Timestamp>,
        claim_token -> Nullable<Uuid>,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        purpose -> Text,
        deferred_reason -> Nullable<Text>,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    event_related_collections (event_id, collection_id) {
        event_id -> Int8,
        collection_id -> Int4,
    }
}

diesel::table! {
    event_retention_batches (claim_id) {
        claim_id -> Uuid,
        event_ids -> Array<Nullable<Int8>>,
        event_documents -> Jsonb,
        delivery_cutoff -> Timestamp,
        delivery_batch_size -> Int8,
        created_at -> Timestamp,
        completed_at -> Nullable<Timestamp>,
        pending_claim_slot -> Nullable<Bool>,
        purged_events -> Nullable<Int8>,
        purged_terminal_deliveries -> Nullable<Int8>,
    }
}

diesel::table! {
    event_sink_collection_grants (sink_id, collection_id) {
        sink_id -> Int4,
        collection_id -> Int4,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    event_sink_delivery_state (sink_id) {
        sink_id -> Int4,
        next_allowed_at -> Timestamp,
        blocked_until -> Timestamp,
    }
}

diesel::table! {
    event_sinks (id) {
        id -> Int4,
        name -> Varchar,
        kind -> Varchar,
        config -> Jsonb,
        secret_ref -> Nullable<Varchar>,
        enabled -> Bool,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        revision -> Int8,
        delivery_policy -> Jsonb,
        collection_id -> Nullable<Int4>,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    event_subscriptions (id) {
        id -> Int4,
        collection_id -> Nullable<Int4>,
        sink_id -> Int4,
        name -> Varchar,
        description -> Varchar,
        entity_types -> Jsonb,
        actions -> Jsonb,
        filter -> Jsonb,
        routing -> Jsonb,
        enabled -> Bool,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    events (id) {
        id -> Int8,
        event_id -> Uuid,
        occurred_at -> Timestamp,
        entity_type -> Text,
        entity_id -> Nullable<Int4>,
        entity_name -> Nullable<Text>,
        collection_id -> Nullable<Int4>,
        action -> Text,
        actor_user_id -> Nullable<Int4>,
        actor_kind -> Text,
        request_id -> Nullable<Uuid>,
        correlation_id -> Nullable<Text>,
        summary -> Text,
        before -> Nullable<Jsonb>,
        after -> Nullable<Jsonb>,
        metadata -> Jsonb,
        schema_version -> Int4,
        dispatched_at -> Nullable<Timestamp>,
        fanout_locked_until -> Nullable<Timestamp>,
        fanout_claim_token -> Nullable<Uuid>,
        initiator_user_id -> Nullable<Int4>,
        task_id -> Nullable<Int4>,
        before_revision -> Nullable<Int8>,
        after_revision -> Nullable<Int8>,
        #[max_length = 32]
        trace_id -> Nullable<Varchar>,
        #[max_length = 16]
        trace_span_id -> Nullable<Varchar>,
        trace_flags -> Nullable<Int2>,
        trace_context_version -> Nullable<Int2>,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    export_task_outputs (id) {
        id -> Int4,
        task_id -> Int4,
        template_name -> Nullable<Varchar>,
        content_type -> Varchar,
        json_output -> Nullable<Jsonb>,
        text_output -> Nullable<Text>,
        meta_json -> Jsonb,
        warnings_json -> Jsonb,
        warning_count -> Int4,
        truncated -> Bool,
        output_expires_at -> Timestamp,
        total_duration_ms -> Int4,
        query_duration_ms -> Int4,
        hydration_duration_ms -> Int4,
        render_duration_ms -> Int4,
        created_at -> Timestamp,
        logical_identity -> Nullable<Jsonb>,
        artifact_reference -> Nullable<Jsonb>,
    }
}

diesel::table! {
    export_templates (id) {
        id -> Int4,
        collection_id -> Int4,
        name -> Varchar,
        description -> Varchar,
        content_type -> Varchar,
        template -> Text,
        kind -> Varchar,
        scope_kind -> Nullable<Varchar>,
        class_id -> Nullable<Int4>,
        default_query -> Nullable<Text>,
        include -> Nullable<Jsonb>,
        relation_context -> Nullable<Jsonb>,
        default_missing_data_policy -> Nullable<Varchar>,
        default_limits -> Nullable<Jsonb>,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    export_templates_history (history_id) {
        id -> Int4,
        collection_id -> Int4,
        name -> Varchar,
        description -> Varchar,
        content_type -> Varchar,
        template -> Text,
        kind -> Varchar,
        scope_kind -> Nullable<Varchar>,
        class_id -> Nullable<Int4>,
        default_query -> Nullable<Text>,
        include -> Nullable<Jsonb>,
        relation_context -> Nullable<Jsonb>,
        default_missing_data_policy -> Nullable<Varchar>,
        default_limits -> Nullable<Jsonb>,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        op -> Varchar,
        valid_from -> Timestamptz,
        valid_to -> Nullable<Timestamptz>,
        actor_id -> Nullable<Int4>,
        history_id -> Int8,
        actor_kind -> Nullable<Text>,
        initiator_user_id -> Nullable<Int4>,
        task_id -> Nullable<Int4>,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    group_membership_sources (principal_id, group_id, source, source_scope_id, source_key) {
        principal_id -> Int4,
        group_id -> Int4,
        source -> Varchar,
        source_scope_id -> Int4,
        source_key -> Varchar,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    group_memberships (principal_id, group_id) {
        principal_id -> Int4,
        group_id -> Int4,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    groups (id) {
        id -> Int4,
        groupname -> Varchar,
        description -> Varchar,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        identity_scope_id -> Int4,
        managed_by -> Varchar,
        external_key -> Nullable<Varchar>,
        last_sync_attempted_at -> Nullable<Timestamp>,
        last_sync_success_at -> Nullable<Timestamp>,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    hubuumclass (id) {
        id -> Int4,
        name -> Varchar,
        collection_id -> Int4,
        json_schema -> Nullable<Jsonb>,
        validate_schema -> Bool,
        description -> Varchar,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    hubuumclass_history (history_id) {
        id -> Int4,
        name -> Varchar,
        collection_id -> Int4,
        json_schema -> Nullable<Jsonb>,
        validate_schema -> Bool,
        description -> Varchar,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        op -> Varchar,
        valid_from -> Timestamptz,
        valid_to -> Nullable<Timestamptz>,
        actor_id -> Nullable<Int4>,
        history_id -> Int8,
        actor_kind -> Nullable<Text>,
        initiator_user_id -> Nullable<Int4>,
        task_id -> Nullable<Int4>,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    hubuumclass_reachability (id) {
        id -> Int8,
        ancestor_class_id -> Int4,
        descendant_class_id -> Int4,
        depth -> Int4,
        path -> Array<Nullable<Int4>>,
    }
}

diesel::table! {
    hubuumclass_relation (id) {
        id -> Int4,
        from_hubuum_class_id -> Int4,
        to_hubuum_class_id -> Int4,
        forward_template_alias -> Nullable<Varchar>,
        reverse_template_alias -> Nullable<Varchar>,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        from_max_relations -> Nullable<Int4>,
        to_max_relations -> Nullable<Int4>,
        revision -> Int8,
        #[max_length = 128]
        forward_label -> Nullable<Varchar>,
        #[max_length = 128]
        reverse_label -> Nullable<Varchar>,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    hubuumclass_relation_history (history_id) {
        id -> Int4,
        from_hubuum_class_id -> Int4,
        to_hubuum_class_id -> Int4,
        forward_template_alias -> Nullable<Varchar>,
        reverse_template_alias -> Nullable<Varchar>,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        op -> Varchar,
        valid_from -> Timestamptz,
        valid_to -> Nullable<Timestamptz>,
        actor_id -> Nullable<Int4>,
        history_id -> Int8,
        actor_kind -> Nullable<Text>,
        initiator_user_id -> Nullable<Int4>,
        task_id -> Nullable<Int4>,
        from_max_relations -> Nullable<Int4>,
        to_max_relations -> Nullable<Int4>,
        revision -> Int8,
        #[max_length = 128]
        forward_label -> Nullable<Varchar>,
        #[max_length = 128]
        reverse_label -> Nullable<Varchar>,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    hubuumobject (id) {
        id -> Int4,
        name -> Varchar,
        collection_id -> Int4,
        hubuum_class_id -> Int4,
        data -> Jsonb,
        description -> Varchar,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    hubuumobject_history (history_id) {
        id -> Int4,
        name -> Varchar,
        collection_id -> Int4,
        hubuum_class_id -> Int4,
        data -> Jsonb,
        description -> Varchar,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        op -> Varchar,
        valid_from -> Timestamptz,
        valid_to -> Nullable<Timestamptz>,
        actor_id -> Nullable<Int4>,
        history_id -> Int8,
        actor_kind -> Nullable<Text>,
        initiator_user_id -> Nullable<Int4>,
        task_id -> Nullable<Int4>,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    hubuumobject_relation (id) {
        id -> Int4,
        from_hubuum_object_id -> Int4,
        to_hubuum_object_id -> Int4,
        class_relation_id -> Int4,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    hubuumobject_relation_history (history_id) {
        id -> Int4,
        from_hubuum_object_id -> Int4,
        to_hubuum_object_id -> Int4,
        class_relation_id -> Int4,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        op -> Varchar,
        valid_from -> Timestamptz,
        valid_to -> Nullable<Timestamptz>,
        actor_id -> Nullable<Int4>,
        history_id -> Int8,
        actor_kind -> Nullable<Text>,
        initiator_user_id -> Nullable<Int4>,
        task_id -> Nullable<Int4>,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    identity_scopes (id) {
        id -> Int4,
        name -> Varchar,
        provider_kind -> Varchar,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    import_task_results (id) {
        id -> Int4,
        task_id -> Int4,
        item_ref -> Nullable<Varchar>,
        entity_kind -> Varchar,
        action -> Varchar,
        identifier -> Nullable<Text>,
        outcome -> Varchar,
        error -> Nullable<Text>,
        details -> Nullable<Jsonb>,
        created_at -> Timestamp,
        execution_index -> Nullable<Int8>,
        execution_claim_token -> Nullable<Uuid>,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    ldap_refresh_claims (principal_id) {
        principal_id -> Int4,
        owner -> Uuid,
        expires_at -> Timestamptz,
    }
}

diesel::table! {
    lifecycle_delivery_reservations (event_uuid, subscription_uuid) {
        event_uuid -> Uuid,
        subscription_uuid -> Uuid,
        visibility_seconds -> Int4,
        purge_after -> Nullable<Timestamptz>,
    }
}

diesel::table! {
    lifecycle_delivery_slots (subscription_uuid) {
        subscription_uuid -> Uuid,
        collection_uuid -> Nullable<Uuid>,
        gap_seconds -> Int4,
        retire_at -> Nullable<Timestamptz>,
        gap_revision -> Int8,
        omitted -> Nullable<Int8>,
        first_observed -> Nullable<Timestamptz>,
        last_observed -> Nullable<Timestamptz>,
        gap_until -> Nullable<Timestamptz>,
        gap_id -> Uuid,
        source_generation -> Uuid,
        acknowledged_revision -> Nullable<Int8>,
        acknowledged_configuration -> Nullable<Int8>,
        acknowledged_generation -> Nullable<Uuid>,
        acknowledged_actor -> Nullable<Uuid>,
    }
}

diesel::table! {
    object_computed_data (object_id) {
        object_id -> Int4,
        class_id -> Int4,
        evaluation_revision -> Int8,
        #[max_length = 64]
        source_data_sha256 -> Varchar,
        values -> Jsonb,
        errors -> Jsonb,
        computed_at -> Timestamp,
    }
}

diesel::table! {
    object_schema_evidence (object_id) {
        object_id -> Int4,
        class_id -> Int4,
        schema_revision -> Int8,
        object_revision -> Int8,
        valid -> Bool,
        validated_at -> Timestamptz,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    permissions (id) {
        id -> Int4,
        collection_id -> Int4,
        group_id -> Int4,
        has_read_collection -> Bool,
        has_update_collection -> Bool,
        has_delete_collection -> Bool,
        has_delegate_collection -> Bool,
        has_create_class -> Bool,
        has_read_class -> Bool,
        has_update_class -> Bool,
        has_delete_class -> Bool,
        has_create_object -> Bool,
        has_read_object -> Bool,
        has_update_object -> Bool,
        has_delete_object -> Bool,
        has_create_class_relation -> Bool,
        has_read_class_relation -> Bool,
        has_update_class_relation -> Bool,
        has_delete_class_relation -> Bool,
        has_create_object_relation -> Bool,
        has_read_object_relation -> Bool,
        has_update_object_relation -> Bool,
        has_delete_object_relation -> Bool,
        has_read_template -> Bool,
        has_create_template -> Bool,
        has_update_template -> Bool,
        has_delete_template -> Bool,
        has_read_remote_target -> Bool,
        has_create_remote_target -> Bool,
        has_update_remote_target -> Bool,
        has_delete_remote_target -> Bool,
        has_execute_remote_target -> Bool,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        has_read_audit -> Bool,
        has_manage_event_subscription -> Bool,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    principals (id) {
        id -> Int4,
        kind -> Varchar,
        name -> Varchar,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        identity_scope_id -> Int4,
        provider_managed -> Bool,
        settings -> Jsonb,
        external_subject -> Nullable<Varchar>,
        last_sync_attempted_at -> Nullable<Timestamp>,
        last_sync_success_at -> Nullable<Timestamp>,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    query_observation_control (singleton) {
        singleton -> Bool,
        enabled -> Nullable<Bool>,
    }
}

diesel::table! {
    query_usage_declarations (id) {
        id -> Int4,
        class_id -> Int4,
        pattern -> Jsonb,
        revision -> Int8,
        created_at -> Timestamptz,
        updated_at -> Timestamptz,
        created_by -> Nullable<Int4>,
        updated_by -> Nullable<Int4>,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    query_usage_executor_cursor (singleton) {
        singleton -> Bool,
        after_declaration_id -> Int4,
    }
}

diesel::table! {
    query_usage_resource_owners (declaration_id) {
        declaration_id -> Int4,
        resource_id -> Int8,
    }
}

diesel::table! {
    query_usage_resources (id) {
        id -> Int8,
        path -> Text,
        identity -> Uuid,
        index_oid -> Nullable<Oid>,
        state -> Text,
        last_error -> Nullable<Text>,
        updated_at -> Timestamptz,
    }
}

diesel::table! {
    refresh_tokens (id) {
        id -> Uuid,
        session_id -> Uuid,
        digest -> Text,
        #[max_length = 32]
        hash_key_id -> Varchar,
        issued_at -> Timestamp,
        expires_at -> Timestamp,
        consumed_at -> Nullable<Timestamp>,
        reuse_detected_at -> Nullable<Timestamp>,
    }
}

diesel::table! {
    remote_call_results (id) {
        id -> Int4,
        task_id -> Int4,
        target_id -> Nullable<Int4>,
        subject_type -> Varchar,
        subject_id -> Int4,
        method -> Varchar,
        rendered_url -> Text,
        response_status -> Nullable<Int4>,
        response_headers -> Nullable<Jsonb>,
        response_body_preview -> Nullable<Text>,
        duration_ms -> Int4,
        success -> Bool,
        error -> Nullable<Text>,
        created_at -> Timestamp,
        #[max_length = 32]
        side_effect_state -> Varchar,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    remote_targets (id) {
        id -> Int4,
        collection_id -> Int4,
        class_id -> Nullable<Int4>,
        name -> Varchar,
        description -> Varchar,
        method -> Varchar,
        url_template -> Text,
        headers_template -> Jsonb,
        body_template -> Nullable<Text>,
        auth_config -> Jsonb,
        allowed_subject_types -> Jsonb,
        timeout_ms -> Int4,
        enabled -> Bool,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    remote_targets_history (history_id) {
        id -> Int4,
        collection_id -> Int4,
        class_id -> Nullable<Int4>,
        name -> Varchar,
        description -> Varchar,
        method -> Varchar,
        url_template -> Text,
        headers_template -> Jsonb,
        body_template -> Nullable<Text>,
        auth_config -> Jsonb,
        allowed_subject_types -> Jsonb,
        timeout_ms -> Int4,
        enabled -> Bool,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        op -> Varchar,
        valid_from -> Timestamptz,
        valid_to -> Nullable<Timestamptz>,
        actor_id -> Nullable<Int4>,
        history_id -> Int8,
        actor_kind -> Nullable<Text>,
        initiator_user_id -> Nullable<Int4>,
        task_id -> Nullable<Int4>,
        revision -> Int8,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    restore_artifact_chunks (restore_job_id, ordinal) {
        restore_job_id -> Int8,
        ordinal -> Int4,
        content -> Bytea,
    }
}

diesel::table! {
    restore_jobs (id) {
        id -> Int8,
        status -> Varchar,
        requested_by -> Nullable<Int4>,
        requested_by_identity_scope -> Varchar,
        requested_by_name -> Varchar,
        document -> Bytea,
        byte_size -> Int8,
        #[max_length = 64]
        sha256 -> Varchar,
        #[max_length = 64]
        capability_hash -> Varchar,
        validation_summary -> Jsonb,
        error -> Nullable<Text>,
        expires_at -> Timestamp,
        confirmed_at -> Nullable<Timestamp>,
        finished_at -> Nullable<Timestamp>,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    restore_success_receipts (id) {
        id -> Int8,
        requested_by -> Nullable<Int4>,
        requested_by_identity_scope -> Varchar,
        requested_by_name -> Varchar,
        byte_size -> Int8,
        #[max_length = 64]
        sha256 -> Varchar,
        #[max_length = 64]
        capability_hash -> Varchar,
        validation_summary -> Jsonb,
        expires_at -> Timestamp,
        confirmed_at -> Timestamp,
        finished_at -> Timestamp,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    runtime_setting_changes (setting_group, revision) {
        setting_group -> Text,
        revision -> Int8,
        previous_value -> Nullable<Jsonb>,
        value -> Nullable<Jsonb>,
        changed_at -> Timestamptz,
        actor_kind -> Text,
        actor_principal_id -> Nullable<Int4>,
        request_id -> Nullable<Uuid>,
        correlation_id -> Nullable<Text>,
    }
}

diesel::table! {
    runtime_settings (setting_group) {
        setting_group -> Text,
        revision -> Int8,
        value -> Nullable<Jsonb>,
        changed_at -> Timestamptz,
        changed_by -> Nullable<Int4>,
    }
}

diesel::table! {
    schema_impact_findings (task_id, object_id) {
        task_id -> Int4,
        object_id -> Int4,
        reason -> Jsonb,
        snapshot -> Nullable<Jsonb>,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    schema_profile_outputs (task_id) {
        task_id -> Int4,
        report -> Jsonb,
        output_expires_at -> Timestamp,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    schema_repair_reports (task_id) {
        task_id -> Int4,
        document -> Jsonb,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    schema_validation_work (task_id) {
        task_id -> Int4,
        class_id -> Int4,
        schema_revision -> Int8,
        kind -> Text,
        active -> Bool,
        checkpoint -> Jsonb,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    security_candidates (id) {
        id -> Uuid,
        actor_id -> Int4,
        token_id -> Int4,
        expires_at -> Timestamptz,
        document -> Jsonb,
    }
}

diesel::table! {
    server_instances (instance_id) {
        instance_id -> Uuid,
        maintenance_generation -> Int8,
        drained -> Bool,
        last_heartbeat_at -> Timestamp,
        started_at -> Timestamp,
    }
}

diesel::table! {
    service_accounts (id) {
        id -> Int4,
        kind -> Varchar,
        description -> Varchar,
        owner_group_id -> Int4,
        created_by -> Nullable<Int4>,
        disabled_at -> Nullable<Timestamp>,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::table! {
    system_maintenance (id) {
        id -> Int2,
        generation -> Int8,
        state -> Varchar,
        restore_job_id -> Nullable<Int8>,
        entered_at -> Nullable<Timestamp>,
        updated_at -> Timestamp,
    }
}

diesel::table! {
    tasks (id) {
        id -> Int4,
        kind -> Varchar,
        status -> Varchar,
        submitted_by -> Nullable<Int4>,
        idempotency_key -> Nullable<Varchar>,
        request_hash -> Nullable<Varchar>,
        request_payload -> Nullable<Jsonb>,
        summary -> Nullable<Text>,
        total_items -> Int4,
        processed_items -> Int4,
        success_items -> Int4,
        failed_items -> Int4,
        submitted_token_id -> Nullable<Int4>,
        submitted_token_scoped -> Bool,
        submitted_token_scopes -> Jsonb,
        request_redacted_at -> Nullable<Timestamp>,
        started_at -> Nullable<Timestamp>,
        finished_at -> Nullable<Timestamp>,
        deleted_at -> Nullable<Timestamp>,
        deleted_by -> Nullable<Int4>,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        lease_token -> Nullable<Uuid>,
        lease_expires_at -> Nullable<Timestamp>,
        attempt_count -> Int4,
        initiator_user_id -> Nullable<Int4>,
        #[max_length = 32]
        trace_id -> Nullable<Varchar>,
        #[max_length = 16]
        trace_span_id -> Nullable<Varchar>,
        trace_flags -> Nullable<Int2>,
        trace_context_version -> Nullable<Int2>,
        cancel_requested_at -> Nullable<Timestamp>,
        cancel_requested_by -> Nullable<Int4>,
        cancel_reason -> Nullable<Text>,
        execution_deadline_at -> Nullable<Timestamp>,
        import_effects_committed_at -> Nullable<Timestamp>,
        remote_dispatched_at -> Nullable<Timestamp>,
        #[max_length = 32]
        terminal_reason -> Nullable<Varchar>,
        discovery_metadata -> Nullable<Jsonb>,
        logical_identity -> Nullable<Jsonb>,
        receipt_generation -> Nullable<Uuid>,
        receipt_incarnation -> Nullable<Uuid>,
        receipt_created_revision -> Nullable<Int8>,
        receipt_protection_deadline -> Nullable<Timestamp>,
        receipt_checkpoint -> Nullable<Text>,
        receipt_legacy -> Bool,
        admission_event -> Nullable<Jsonb>,
        retention_policy_revision -> Nullable<Int8>,
        detail_expires_at -> Nullable<Timestamp>,
        details_purge_pending -> Bool,
        recovery_unavailable -> Bool,
        task_checkpoint -> Nullable<Text>,
        wait_token -> Nullable<Uuid>,
        archive_wait_started_at -> Nullable<Timestamp>,
        acknowledged_at -> Nullable<Timestamp>,
    }
}

diesel::table! {
    token_class_scopes (token_id, class_id) {
        token_id -> Int4,
        class_id -> Int4,
    }
}

diesel::table! {
    token_collection_scopes (token_id, collection_id) {
        token_id -> Int4,
        collection_id -> Int4,
    }
}

diesel::table! {
    token_object_scopes (token_id, object_id) {
        token_id -> Int4,
        object_id -> Int4,
    }
}

diesel::table! {
    token_scopes (token_id, permission) {
        token_id -> Int4,
        permission -> Varchar,
    }
}

diesel::table! {
    tokens (id) {
        id -> Int4,
        token -> Varchar,
        principal_id -> Int4,
        name -> Nullable<Varchar>,
        description -> Nullable<Varchar>,
        issued -> Timestamp,
        expires_at -> Nullable<Timestamp>,
        last_used_at -> Nullable<Timestamp>,
        revoked_at -> Nullable<Timestamp>,
        permission_scoped -> Bool,
        resource_scoped -> Bool,
        revision -> Int8,
        token_format -> Int2,
        token_hash_algorithm -> Int2,
        #[max_length = 32]
        token_hash_key_id -> Nullable<Varchar>,
        auth_session_id -> Nullable<Uuid>,
        credential_kind -> Text,
    }
}

diesel::table! {
    users (id) {
        id -> Int4,
        kind -> Varchar,
        password -> Nullable<Varchar>,
        proper_name -> Nullable<Varchar>,
        email -> Nullable<Varchar>,
        created_at -> Timestamp,
        updated_at -> Timestamp,
        anonymized_at -> Nullable<Timestamp>,
        logical_identity -> Nullable<Jsonb>,
    }
}

diesel::joinable!(artifact_attempts -> artifact_destinations (destination_id));
diesel::joinable!(artifact_chunks -> artifact_attempts (artifact_id));
diesel::joinable!(artifact_task_owners -> artifact_attempts (artifact_id));
diesel::joinable!(auth_sessions -> users (principal_id));
diesel::joinable!(auth_upstream_credentials -> principals (principal_id));
diesel::joinable!(backup_task_outputs -> tasks (task_id));
diesel::joinable!(class_computation_state -> hubuumclass (class_id));
diesel::joinable!(class_computation_state -> tasks (active_task_id));
diesel::joinable!(class_schema_revisions -> hubuumclass (class_id));
diesel::joinable!(class_schema_state -> hubuumclass (class_id));
diesel::joinable!(collection_authorization_state -> collections (collection_id));
diesel::joinable!(collection_description_digest_history -> collections_history (history_id));
diesel::joinable!(computed_field_definitions -> hubuumclass (class_id));
diesel::joinable!(computed_field_definitions -> users (owner_user_id));
diesel::joinable!(credential_activity -> auth_sessions (session_id));
diesel::joinable!(credential_activity -> principals (issuer_id));
diesel::joinable!(credential_activity -> tokens (token_id));
diesel::joinable!(credential_sources -> credential_activity (activity_id));
diesel::joinable!(event_deliveries -> event_subscriptions (subscription_id));
diesel::joinable!(event_deliveries -> events (event_id));
diesel::joinable!(event_related_collections -> events (event_id));
diesel::joinable!(event_sink_collection_grants -> collections (collection_id));
diesel::joinable!(event_sink_collection_grants -> event_sinks (sink_id));
diesel::joinable!(event_sink_delivery_state -> event_sinks (sink_id));
diesel::joinable!(event_sinks -> collections (collection_id));
diesel::joinable!(event_subscriptions -> collections (collection_id));
diesel::joinable!(event_subscriptions -> event_sinks (sink_id));
diesel::joinable!(export_task_outputs -> tasks (task_id));
diesel::joinable!(export_templates -> collections (collection_id));
diesel::joinable!(export_templates -> hubuumclass (class_id));
diesel::joinable!(group_membership_sources -> groups (group_id));
diesel::joinable!(group_membership_sources -> identity_scopes (source_scope_id));
diesel::joinable!(group_membership_sources -> principals (principal_id));
diesel::joinable!(group_memberships -> groups (group_id));
diesel::joinable!(group_memberships -> principals (principal_id));
diesel::joinable!(groups -> identity_scopes (identity_scope_id));
diesel::joinable!(hubuumclass -> collections (collection_id));
diesel::joinable!(hubuumobject -> collections (collection_id));
diesel::joinable!(hubuumobject -> hubuumclass (hubuum_class_id));
diesel::joinable!(hubuumobject_relation -> hubuumclass_relation (class_relation_id));
diesel::joinable!(import_task_results -> tasks (task_id));
diesel::joinable!(ldap_refresh_claims -> principals (principal_id));
diesel::joinable!(lifecycle_delivery_reservations -> lifecycle_delivery_slots (subscription_uuid));
diesel::joinable!(object_computed_data -> hubuumclass (class_id));
diesel::joinable!(object_computed_data -> hubuumobject (object_id));
diesel::joinable!(object_schema_evidence -> hubuumobject (object_id));
diesel::joinable!(permissions -> collections (collection_id));
diesel::joinable!(permissions -> groups (group_id));
diesel::joinable!(principals -> identity_scopes (identity_scope_id));
diesel::joinable!(query_usage_declarations -> hubuumclass (class_id));
diesel::joinable!(query_usage_resource_owners -> query_usage_declarations (declaration_id));
diesel::joinable!(query_usage_resource_owners -> query_usage_resources (resource_id));
diesel::joinable!(refresh_tokens -> auth_sessions (session_id));
diesel::joinable!(remote_call_results -> remote_targets (target_id));
diesel::joinable!(remote_call_results -> tasks (task_id));
diesel::joinable!(remote_targets -> collections (collection_id));
diesel::joinable!(remote_targets -> hubuumclass (class_id));
diesel::joinable!(restore_artifact_chunks -> restore_jobs (restore_job_id));
diesel::joinable!(runtime_setting_changes -> runtime_settings (setting_group));
diesel::joinable!(schema_impact_findings -> schema_validation_work (task_id));
diesel::joinable!(schema_profile_outputs -> tasks (task_id));
diesel::joinable!(schema_repair_reports -> schema_validation_work (task_id));
diesel::joinable!(schema_validation_work -> hubuumclass (class_id));
diesel::joinable!(schema_validation_work -> tasks (task_id));
diesel::joinable!(service_accounts -> groups (owner_group_id));
diesel::joinable!(system_maintenance -> restore_jobs (restore_job_id));
diesel::joinable!(tasks -> tokens (submitted_token_id));
diesel::joinable!(token_class_scopes -> hubuumclass (class_id));
diesel::joinable!(token_class_scopes -> tokens (token_id));
diesel::joinable!(token_collection_scopes -> collections (collection_id));
diesel::joinable!(token_collection_scopes -> tokens (token_id));
diesel::joinable!(token_object_scopes -> hubuumobject (object_id));
diesel::joinable!(token_object_scopes -> tokens (token_id));
diesel::joinable!(token_scopes -> tokens (token_id));
diesel::joinable!(tokens -> principals (principal_id));

diesel::allow_tables_to_appear_in_same_query!(
    artifact_attempts,
    artifact_chunks,
    artifact_destinations,
    artifact_task_owners,
    auth_interaction_capacity,
    auth_interactions,
    auth_sessions,
    auth_upstream_credentials,
    authentication_provider_bindings,
    backup_task_outputs,
    class_computation_state,
    class_schema_history,
    class_schema_revisions,
    class_schema_state,
    collection_authorization_state,
    collection_closure,
    collection_description_digest_history,
    collections,
    collections_history,
    computed_field_definitions,
    computed_field_history,
    credential_activity,
    credential_approvals,
    credential_sources,
    event_deliveries,
    event_related_collections,
    event_retention_batches,
    event_sink_collection_grants,
    event_sink_delivery_state,
    event_sinks,
    event_subscriptions,
    events,
    export_task_outputs,
    export_templates,
    export_templates_history,
    group_membership_sources,
    group_memberships,
    groups,
    hubuumclass,
    hubuumclass_history,
    hubuumclass_reachability,
    hubuumclass_relation,
    hubuumclass_relation_history,
    hubuumobject,
    hubuumobject_history,
    hubuumobject_relation,
    hubuumobject_relation_history,
    identity_scopes,
    import_task_results,
    ldap_refresh_claims,
    lifecycle_delivery_reservations,
    lifecycle_delivery_slots,
    object_computed_data,
    object_schema_evidence,
    permissions,
    principals,
    query_observation_control,
    query_usage_declarations,
    query_usage_executor_cursor,
    query_usage_resource_owners,
    query_usage_resources,
    refresh_tokens,
    remote_call_results,
    remote_targets,
    remote_targets_history,
    restore_artifact_chunks,
    restore_jobs,
    restore_success_receipts,
    runtime_setting_changes,
    runtime_settings,
    schema_impact_findings,
    schema_profile_outputs,
    schema_repair_reports,
    schema_validation_work,
    security_candidates,
    server_instances,
    service_accounts,
    system_maintenance,
    tasks,
    token_class_scopes,
    token_collection_scopes,
    token_object_scopes,
    token_scopes,
    tokens,
    users,
);
