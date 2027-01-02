use crate::permissions::AppContext;
use crate::services::tasks::TaskSubmissionAttempt;

use super::*;

/// The digest identifies the original, unnormalized queue payload, including
/// the selected template ID on template submissions.
pub(crate) struct ExportTaskSubmission {
    payload: StoredExportTaskPayload,
    legacy_digest: String,
}

impl ExportTaskSubmission {
    pub(crate) fn new(
        export: ExportRequest,
        template: Option<ExportTemplateID>,
    ) -> Result<Self, ApiError> {
        let payload = StoredExportTaskPayload {
            export,
            template_id: template,
        };
        let legacy_digest = request_hash(&serde_json::to_value(&payload)?)?;
        Ok(Self {
            payload,
            legacy_digest,
        })
    }

    pub(crate) fn export(&self) -> &ExportRequest {
        &self.payload.export
    }

    pub(crate) fn legacy_digest(&self) -> &str {
        &self.legacy_digest
    }

    pub(crate) async fn submit<S: AuthzSubject>(
        self,
        context: &AppContext,
        subject: &S,
        attempt: TaskSubmissionAttempt,
        token_id: TokenID,
        scopes: Option<&TokenScope>,
    ) -> Result<TaskRecord, ApiError> {
        let runtime = prepare_export_runtime(self.payload.export, self.payload.template_id)?;
        let payload = runtime_to_task_payload(runtime)?;
        attempt
            .submit(
                context,
                subject,
                TaskSubmission::new(
                    TaskKind::Export,
                    PrincipalID::new(subject.principal_id())?,
                    serde_json::to_value(payload)?,
                    1,
                )
                .request_hash(Some(self.legacy_digest))
                .scope_snapshot(task_scope_snapshot(Some(token_id), scopes)),
            )
            .await
    }
}

pub(super) fn prepare_export_runtime<T>(
    export: ExportRequest,
    template: Option<T>,
) -> Result<ExportRuntime<T>, ApiError> {
    let scope = export.scope.validate()?;
    validate_export_include(&export, scope)?;

    Ok(ExportRuntime {
        scope,
        missing_data_policy: export
            .missing_data_policy
            .unwrap_or(ExportMissingDataPolicy::Strict),
        template,
        export,
    })
}

pub(super) async fn resolve_template(
    context: &impl crate::storage::StorageContext,
    template_id: Option<ExportTemplateID>,
) -> Result<Option<ExportTemplate>, ApiError> {
    let Some(template_id) = template_id else {
        return Ok(None);
    };

    template_id.instance(context).await.map(Some)
}

#[derive(Debug)]
pub(super) struct ExportQuery {
    pub(super) options: QueryOptions,
    pub(super) hydration: Option<RelationHydrationPlan>,
}

pub(super) fn validated_export_query_options<T>(
    runtime: &ExportRuntime<T>,
) -> Result<ExportQuery, ApiError> {
    if runtime.export.relation_context.is_some()
        && runtime
            .export
            .include
            .as_ref()
            .and_then(|include| include.related_objects.as_ref())
            .is_some_and(|related_objects| !related_objects.is_empty())
    {
        return Err(ApiError::BadRequest(
            "include.related_objects cannot be combined with relation_context".to_string(),
        ));
    }

    let mut query_options = prepare_query_options(&runtime.export)?;
    let hydration = resolve_relation_hydration_plan(runtime, &mut query_options)?;
    Ok(ExportQuery {
        options: query_options,
        hydration,
    })
}

pub(super) fn runtime_to_task_payload(
    runtime: ExportRuntime<ExportTemplateID>,
) -> Result<StoredExportTaskPayload, ApiError> {
    let max_items = validated_export_query_options(&runtime)?
        .options
        .limit()
        .map(|limit| limit.saturating_sub(1));
    let mut export = runtime.export;
    let max_output_bytes = export
        .limits
        .as_ref()
        .and_then(|limits| limits.max_output_bytes)
        .unwrap_or_else(configured_export_max_output_bytes);
    export.limits = Some(crate::models::ExportLimits {
        max_items,
        max_output_bytes: Some(max_output_bytes),
    });
    export.missing_data_policy = Some(runtime.missing_data_policy);
    Ok(StoredExportTaskPayload {
        export,
        template_id: runtime.template,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::direct(
        None,
        "659da2982990b2b7e6615d0d8d4c6a666b2f8351e3e5b29fa743430e1830658c"
    )]
    #[case::template(
        Some(17),
        "20a1363f5339e969c23c0875b35a0b854e85ab2b1e5281e032321f5fe1726ec1"
    )]
    fn export_reuses_the_legacy_digest_before_defaults_are_resolved(
        #[case] template_id: Option<i32>,
        #[case] expected: &str,
    ) {
        let export: ExportRequest =
            serde_json::from_value(json!({"scope":{"kind":"collections"}})).unwrap();
        let template = template_id.map(ExportTemplateID::new).transpose().unwrap();
        let submitted = ExportTaskSubmission::new(export, template).unwrap();
        assert_eq!(submitted.legacy_digest(), expected);
    }
}
