use super::*;
use crate::backup::bounded_encoded_bytes;
use crate::object_filters::{FilterKind, ValueFilter};
use hubuum_storage_core::{ApiRequestExactTotal, ApiRequestRejection, StorageHistoryPageBudget};

fn project_resource_history<'a, R>(
    entries: impl Iterator<Item = &'a MemoryHistoryEntry>,
    options: &QueryOptions,
    budget: Option<StorageHistoryPageBudget>,
    mut project: impl FnMut(&'a MemoryHistoryEntry) -> Result<R, StorageError>,
) -> Result<StoragePage<R>, StorageError> {
    let filters = options
        .filters()
        .iter()
        .map(|parameter| {
            if *parameter.field() != FilterField::Revision {
                return Err(StorageError::invalid_input(format!(
                    "Field '{}' is not searchable for history",
                    parameter.field()
                )));
            }
            ValueFilter::new(parameter, FilterKind::Revision)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let matches = entries.filter(|entry| {
        filters
            .iter()
            .all(|filter| filter.integer(entry.value.revision().get()))
    });
    project_page(matches, options, |entry| {
        charge_history_entry(budget.as_ref(), entry)?;
        project(entry)
    })
}

fn charge_history_entry(
    budget: Option<&StorageHistoryPageBudget>,
    entry: &MemoryHistoryEntry,
) -> Result<(), StorageError> {
    let Some(budget) = budget else {
        return Ok(());
    };
    let too_large = || StorageError::api_request(ApiRequestRejection::SourceBytes);
    let resource = entry.resource_size.encoded.ok_or_else(too_large)?;
    let metadata = bounded_encoded_bytes(
        &entry.history_metadata(),
        StorageHistoryPageBudget::MAX_BYTES - resource,
    )?
    .ok_or_else(too_large)?;
    budget.charge(1, resource + metadata)
}

#[async_trait]
impl HistoryStorage for MemoryStorage {
    async fn get_computed_field_history(
        &self,
        query: StorageComputedFieldHistoryQuery,
    ) -> Result<Option<StorageHistoricalComputedFields>, StorageError> {
        let state = self.state.read().await?;
        state
            .computed_history
            .iter()
            .rev()
            .find(|record| {
                record.class_id() == query.class_id() && record.is_effective_at(query.at())
            })
            .map(|record| {
                state.require_history_as_of(
                    StorageIdentityHistoryKind::ComputedDefinitions,
                    record.logical_identity(),
                    query.at(),
                    record.valid_from(),
                )?;
                record.clone().select(query).map_err(invalid_contract_value)
            })
            .transpose()
    }

    async fn list_relation_history(
        &self,
        query: StorageRelationHistoryQuery,
    ) -> Result<StoragePage<StorageRelationHistoryEntry>, StorageError> {
        let state = self.state.read().await?;
        crate::backup::list_relation_history(&state, &query)
    }

    async fn list_history_markers(
        &self,
        query: StorageHistoryNavigationQuery,
    ) -> Result<StoragePage<StorageHistoryMarker>, StorageError> {
        let state = self.state.read().await?;
        let options = query.options();
        let boundary = options
            .cursor_values(options.sort())
            .map_err(|error| StorageError::invalid_input(error.to_string()))?
            .map(|values| match values.as_ref() {
                [CursorValue::DateTime(at), CursorValue::Integer(id)] => Ok((*at, *id)),
                _ => Err(StorageError::invalid_input("invalid history cursor values")),
            })
            .transpose()?;
        let descending = options.sort()[0].descending;
        let budget = self.current_execution_scope().history_page_budget();
        let mut limit = options.limit().expect("bounded navigation query");
        if budget.is_some() {
            limit = limit.min(ApiRequestExactTotal::MAX_MATCHES as usize + 1);
        }
        let mut selected = BTreeMap::new();
        let mut total = 0;
        for entry in state.history.iter().filter(|entry| {
            state.history_entry_visible(entry)
                && history_matches_resource(entry, query.resource())
                && history_scope_allows(query.scope(), entry.value.collection_id())
                && query.time_window().contains(entry.valid_from)
                && query
                    .selected()
                    .contains(StorageHistoryPosition::new(entry.valid_from, entry.id))
        }) {
            if options.include_total() {
                total = ApiRequestExactTotal::new(total + 1)?.get();
            }
            let key = (entry.valid_from.naive_utc(), entry.id.id());
            if boundary.is_some_and(|after| {
                if descending {
                    key >= after
                } else {
                    key <= after
                }
            }) {
                continue;
            }
            selected.insert(key, entry);
            if selected.len() > limit {
                if descending {
                    selected.pop_first();
                } else {
                    selected.pop_last();
                }
            }
        }
        let mut entries: Vec<_> = selected
            .into_values()
            .map(|entry| {
                let name = match &entry.value {
                    MemoryHistoryValue::Class(record) => record.name(),
                    MemoryHistoryValue::Object(record) => record.name(),
                    _ => unreachable!("resource matched"),
                };
                (entry, name)
            })
            .collect();
        if let Some(budget) = budget {
            // Measure just the borrowed marker fields before copying any names
            // or identities. Resource snapshots are never part of navigation.
            let mut bytes = 0;
            for (entry, name) in &entries {
                let marker = (
                    entry.value.collection_id(),
                    name,
                    entry.value.revision(),
                    entry.history_metadata(),
                );
                bytes +=
                    bounded_encoded_bytes(&marker, StorageHistoryPageBudget::MAX_BYTES - bytes)?
                        .ok_or_else(|| {
                            StorageError::api_request(ApiRequestRejection::SourceBytes)
                        })?;
            }
            budget.charge(entries.len() as i64, bytes)?;
        }
        if descending {
            entries.reverse();
        }
        let total = options.include_total().then_some(total);
        let rows = entries
            .into_iter()
            .map(|(entry, name)| {
                Ok(StorageHistoryMarker::new(
                    query.resource(),
                    entry.value.collection_id(),
                    name.to_owned(),
                    entry.metadata()?,
                ))
            })
            .collect::<Result<Vec<_>, StorageError>>()?;
        StoragePage::try_new(rows, total).map_err(invalid_contract_value)
    }

    async fn get_history_entry(
        &self,
        query: StorageHistoryEntryQuery,
    ) -> Result<Option<StorageHistoryEntry>, StorageError> {
        let state = self.state.read().await?;
        let Some(entry) = state
            .history
            .iter()
            .filter(|entry| state.history_entry_visible(entry))
            .find(|entry| {
                entry.id == query.history_id() && history_matches_resource(entry, query.resource())
            })
        else {
            return Ok(None);
        };
        charge_history_entry(
            self.current_execution_scope()
                .history_page_budget()
                .as_ref(),
            entry,
        )?;
        match &entry.value {
            MemoryHistoryValue::Class(record) => {
                StorageClassHistoryRecord::try_new(record.clone(), entry.metadata()?)
                    .map(StorageHistoryEntry::Class)
            }
            MemoryHistoryValue::Object(record) => {
                StorageObjectHistoryRecord::try_new(record.clone(), entry.metadata()?)
                    .map(StorageHistoryEntry::Object)
            }
            _ => unreachable!("resource matched"),
        }
        .map(Some)
        .map_err(invalid_contract_value)
    }

    async fn resolve_history_principal_names(
        &self,
        principal_ids: Vec<PrincipalIdentity>,
    ) -> Result<Vec<StorageHistoryPrincipalName>, StorageError> {
        let state = self.state.read().await?;
        let requested = principal_ids.into_iter().collect::<BTreeSet<_>>();
        let mut names = Vec::new();
        for principal in state.principals.values() {
            let evidence = state
                .logical_identities
                .record(StorageIdentityTarget::Principal(principal.id()))?;
            if let Some(StorageIdentitySubject::Principal {
                identity: IdentityReference::Known { identity },
            }) = evidence.subject()
                && requested.contains(&identity)
            {
                names.push(StorageHistoryPrincipalName::new(identity, principal.name()));
            }
        }
        names.sort_by_key(StorageHistoryPrincipalName::identity);
        Ok(names)
    }

    async fn list_collection_history(
        &self,
        query: StorageHistoryListQuery,
    ) -> Result<StoragePage<StorageCollectionHistoryRecord>, StorageError> {
        let (entity_id, options, scope) = query.into_parts();
        let state = self.state.read().await?;
        let entries = state
            .history
            .iter()
            .rev()
            .filter(|entry| state.history_entry_visible(entry))
            .filter(|entry| {
                entry.value.entity_id() == entity_id.id()
                    && matches!(entry.value, MemoryHistoryValue::Collection(_))
                    && history_scope_allows(&scope, entry.value.collection_id())
            });
        project_resource_history(
            entries,
            &options,
            self.current_execution_scope().history_page_budget(),
            |entry| match &entry.value {
                MemoryHistoryValue::Collection(record) => {
                    StorageCollectionHistoryRecord::try_new(record.clone(), entry.metadata()?)
                        .map_err(invalid_contract_value)
                }
                _ => unreachable!("collection history filter guarantees the variant"),
            },
        )
    }

    async fn get_collection_history_as_of(
        &self,
        query: StorageHistoryAsOfQuery,
    ) -> Result<Option<StorageCollectionHistoryRecord>, StorageError> {
        let expected_resource = query.expected_resource();
        let (entity_id, at) = query.into_parts();
        let state = self.state.read().await?;
        let entry = state.history.iter().rev().find(|entry| {
            entry.value.entity_id() == entity_id.id()
                && matches!(entry.value, MemoryHistoryValue::Collection(_))
                && entry.valid_from <= at
                && entry.valid_to.is_none_or(|until| at < until)
        });
        state.require_history_resource_binding(
            StorageIdentityHistoryKind::Collection,
            expected_resource,
            at,
            entry,
        )?;
        let Some(entry) = entry else {
            state.require_proven_empty_history(
                StorageIdentityHistoryKind::Collection,
                entity_id,
                expected_resource,
                at,
            )?;
            return Ok(None);
        };
        state.require_history_as_of(
            entry.family(),
            Some(&entry.logical_identity),
            at,
            entry.valid_from,
        )?;
        if entry.operation == StorageHistoryOperation::Delete {
            return Ok(None);
        }
        charge_history_entry(
            self.current_execution_scope()
                .history_page_budget()
                .as_ref(),
            entry,
        )?;
        match &entry.value {
            MemoryHistoryValue::Collection(record) => {
                StorageCollectionHistoryRecord::try_new(record.clone(), entry.metadata()?)
                    .map(Some)
                    .map_err(invalid_contract_value)
            }
            _ => unreachable!("collection history filter guarantees the variant"),
        }
    }

    async fn list_class_history(
        &self,
        query: StorageHistoryListQuery,
    ) -> Result<StoragePage<StorageClassHistoryRecord>, StorageError> {
        let (entity_id, options, scope) = query.into_parts();
        let state = self.state.read().await?;
        let entries = state
            .history
            .iter()
            .rev()
            .filter(|entry| state.history_entry_visible(entry))
            .filter(|entry| {
                entry.value.entity_id() == entity_id.id()
                    && matches!(entry.value, MemoryHistoryValue::Class(_))
                    && history_scope_allows(&scope, entry.value.collection_id())
            });
        project_resource_history(
            entries,
            &options,
            self.current_execution_scope().history_page_budget(),
            |entry| match &entry.value {
                MemoryHistoryValue::Class(record) => {
                    StorageClassHistoryRecord::try_new(record.clone(), entry.metadata()?)
                        .map_err(invalid_contract_value)
                }
                _ => unreachable!("class history filter guarantees the variant"),
            },
        )
    }

    async fn get_class_history_as_of(
        &self,
        query: StorageHistoryAsOfQuery,
    ) -> Result<Option<StorageClassHistoryRecord>, StorageError> {
        let expected_resource = query.expected_resource();
        let (entity_id, at) = query.into_parts();
        let state = self.state.read().await?;
        let entry = state.history.iter().rev().find(|entry| {
            entry.value.entity_id() == entity_id.id()
                && matches!(entry.value, MemoryHistoryValue::Class(_))
                && entry.valid_from <= at
                && entry.valid_to.is_none_or(|until| at < until)
        });
        state.require_history_resource_binding(
            StorageIdentityHistoryKind::Class,
            expected_resource,
            at,
            entry,
        )?;
        let Some(entry) = entry else {
            state.require_proven_empty_history(
                StorageIdentityHistoryKind::Class,
                entity_id,
                expected_resource,
                at,
            )?;
            return Ok(None);
        };
        state.require_history_as_of(
            entry.family(),
            Some(&entry.logical_identity),
            at,
            entry.valid_from,
        )?;
        if entry.operation == StorageHistoryOperation::Delete {
            return Ok(None);
        }
        charge_history_entry(
            self.current_execution_scope()
                .history_page_budget()
                .as_ref(),
            entry,
        )?;
        match &entry.value {
            MemoryHistoryValue::Class(record) => {
                StorageClassHistoryRecord::try_new(record.clone(), entry.metadata()?)
                    .map(Some)
                    .map_err(invalid_contract_value)
            }
            _ => unreachable!("class history filter guarantees the variant"),
        }
    }

    async fn list_object_history(
        &self,
        query: StorageObjectHistoryListQuery,
    ) -> Result<StoragePage<StorageObjectHistoryRecord>, StorageError> {
        let (object_id, class_id, options, scope) = query.into_parts();
        let state = self.state.read().await?;
        let entries = state
            .history
            .iter()
            .rev()
            .filter(|entry| state.history_entry_visible(entry))
            .filter(|entry| match &entry.value {
                MemoryHistoryValue::Object(record) => {
                    record.id() == object_id
                        && record.class_id() == class_id
                        && history_scope_allows(&scope, record.collection_id())
                }
                _ => false,
            });
        project_resource_history(
            entries,
            &options,
            self.current_execution_scope().history_page_budget(),
            |entry| match &entry.value {
                MemoryHistoryValue::Object(record) => {
                    StorageObjectHistoryRecord::try_new(record.clone(), entry.metadata()?)
                        .map_err(invalid_contract_value)
                }
                _ => unreachable!("object history filter guarantees the variant"),
            },
        )
    }

    async fn list_object_history_by_name(
        &self,
        query: StorageObjectHistoryNameQuery,
    ) -> Result<StoragePage<StorageObjectHistoryRecord>, StorageError> {
        use crate::object_filters::ObjectFilters;
        use std::collections::BinaryHeap;

        let options = query.options();
        let filters = ObjectFilters::new(options.filters())?;
        let sorts = options.sort();
        let boundary = options
            .cursor_values(sorts)
            .map_err(|error| StorageError::invalid_input(error.to_string()))?
            .map(|values| {
                values
                    .iter()
                    .zip(sorts.iter())
                    .map(|(value, sort)| {
                        let CursorValue::Integer(value) = value else {
                            return Err(StorageError::invalid_input(
                                "History cursor requires integer values",
                            ));
                        };
                        Ok(if sort.descending {
                            -i128::from(*value)
                        } else {
                            i128::from(*value)
                        })
                    })
                    .collect::<Result<Vec<_>, StorageError>>()
            })
            .transpose()?;
        let state = self.state.read().await?;
        let budget = self.current_execution_scope().history_page_budget();
        let limit = options.limit().unwrap_or(usize::MAX);
        let limit = budget.as_ref().map_or(limit, |_| {
            limit.min(ApiRequestExactTotal::MAX_MATCHES as usize + 1)
        });
        let mut selected = BinaryHeap::new();
        let mut total = 0;
        for (index, entry) in state.history.iter().enumerate() {
            if !state.history_entry_visible(entry) {
                continue;
            }
            let MemoryHistoryValue::Object(record) = &entry.value else {
                continue;
            };
            if record.name() != query.name()
                || record.class_id() != query.class_id()
                || !filters.matches(record)
            {
                continue;
            }
            let visible = match state.objects.get(&record.id().id()) {
                Some(live) => {
                    history_scope_allows(query.collection_scope(), live.collection_id())
                        && history_scope_allows(query.collection_scope(), record.collection_id())
                }
                None => query.include_deleted(),
            };
            if !visible {
                continue;
            }
            if options.include_total() {
                total = ApiRequestExactTotal::new(total + 1)?.get();
            }
            let key = sorts
                .iter()
                .map(|sort| {
                    let value = if sort.field == FilterField::Revision {
                        record.revision().get()
                    } else {
                        entry.id.id()
                    };
                    if sort.descending {
                        -i128::from(value)
                    } else {
                        i128::from(value)
                    }
                })
                .collect::<Vec<_>>();
            if boundary.as_ref().is_some_and(|boundary| key <= *boundary) {
                continue;
            }
            selected.push((key, index));
            if selected.len() > limit {
                selected.pop();
            }
        }
        let rows = selected
            .into_sorted_vec()
            .into_iter()
            .map(|(_, index)| {
                let entry = &state.history[index];
                charge_history_entry(budget.as_ref(), entry)?;
                let MemoryHistoryValue::Object(record) = &entry.value else {
                    unreachable!()
                };
                StorageObjectHistoryRecord::try_new(record.clone(), entry.metadata()?)
                    .map_err(invalid_contract_value)
            })
            .collect::<Result<Vec<_>, _>>()?;
        StoragePage::try_new(rows, options.include_total().then_some(total))
            .map_err(invalid_contract_value)
    }

    async fn list_class_objects_as_of(
        &self,
        query: StorageClassObjectsAsOfQuery,
    ) -> Result<StoragePage<StorageObjectHistoryRecord>, StorageError> {
        use crate::object_filters::ObjectFilters;
        use std::collections::BinaryHeap;

        let options = query.options();
        let filters = ObjectFilters::new(options.filters())?;
        let sorts = options.sort();
        let boundary = options
            .cursor_values(sorts)
            .map_err(|error| StorageError::invalid_input(error.to_string()))?
            .map(|values| {
                values
                    .iter()
                    .zip(sorts.iter())
                    .map(|(value, sort)| {
                        let CursorValue::Integer(value) = value else {
                            return Err(StorageError::invalid_input(
                                "History cursor requires integer values",
                            ));
                        };
                        Ok(if sort.descending {
                            -i128::from(*value)
                        } else {
                            i128::from(*value)
                        })
                    })
                    .collect::<Result<Vec<_>, StorageError>>()
            })
            .transpose()?;
        let state = self.state.read().await?;
        state.require_population_class_binding(&query)?;
        state.require_population_gap_authorization(&query)?;
        let budget = self.current_execution_scope().history_page_budget();
        let limit = options.limit().unwrap_or(usize::MAX);
        let limit = budget.as_ref().map_or(limit, |_| {
            limit.min(ApiRequestExactTotal::MAX_MATCHES as usize + 1)
        });
        let mut selected = BinaryHeap::new();
        let mut total = 0;
        for (index, entry) in state.history.iter().enumerate() {
            let MemoryHistoryValue::Object(record) = &entry.value else {
                continue;
            };
            if entry.operation == StorageHistoryOperation::Delete
                || entry.valid_from > query.at()
                || entry.valid_to.is_some_and(|end| end <= query.at())
                || record.class_id() != query.class_id()
                || !filters.matches(record)
            {
                continue;
            }
            let visible = match state.objects.get(&record.id().id()) {
                Some(live) => {
                    history_scope_allows(query.collection_scope(), live.collection_id())
                        && history_scope_allows(query.collection_scope(), record.collection_id())
                }
                None => query.include_deleted(),
            };
            if !visible {
                continue;
            }
            state
                .require_history_as_of(
                    entry.family(),
                    Some(&entry.logical_identity),
                    query.at(),
                    entry.valid_from,
                )
                .map_err(|error| {
                    if error.kind() == StorageErrorKind::NotFound
                        && self
                            .current_execution_scope()
                            .history_read_override()
                            .is_some()
                    {
                        StorageError::unavailable(
                            "Expired population lacks original authorization evidence",
                        )
                    } else {
                        error
                    }
                })?;
            total += 1;
            let key = sorts
                .iter()
                .map(|sort| {
                    let value = if sort.field == FilterField::Revision {
                        record.revision().get()
                    } else {
                        entry.id.id()
                    };
                    if sort.descending {
                        -i128::from(value)
                    } else {
                        i128::from(value)
                    }
                })
                .collect::<Vec<_>>();
            if boundary.as_ref().is_some_and(|boundary| key <= *boundary) {
                continue;
            }
            selected.push((key, index));
            if selected.len() > limit {
                selected.pop();
            }
        }
        let total = options
            .include_total()
            .then(|| ApiRequestExactTotal::new(total))
            .transpose()?
            .map(ApiRequestExactTotal::get);
        let rows = selected
            .into_sorted_vec()
            .into_iter()
            .map(|(_, index)| {
                let entry = &state.history[index];
                charge_history_entry(budget.as_ref(), entry)?;
                let MemoryHistoryValue::Object(record) = &entry.value else {
                    unreachable!()
                };
                StorageObjectHistoryRecord::try_new(record.clone(), entry.metadata()?)
                    .map_err(invalid_contract_value)
            })
            .collect::<Result<Vec<_>, _>>()?;
        StoragePage::try_new(rows, total).map_err(invalid_contract_value)
    }

    async fn get_object_history_as_of(
        &self,
        query: StorageObjectHistoryAsOfQuery,
    ) -> Result<Option<StorageObjectHistoryRecord>, StorageError> {
        let expected_resource = query.expected_resource();
        let (object_id, class_id, at) = query.into_parts();
        let state = self.state.read().await?;
        let entry = state.history.iter().rev().find(|entry| match &entry.value {
            MemoryHistoryValue::Object(record) => {
                record.id() == object_id
                    && record.class_id() == class_id
                    && entry.valid_from <= at
                    && entry.valid_to.is_none_or(|until| at < until)
            }
            _ => false,
        });
        state.require_history_resource_binding(
            StorageIdentityHistoryKind::Object,
            expected_resource,
            at,
            entry,
        )?;
        let Some(entry) = entry else {
            state.require_proven_empty_history(
                StorageIdentityHistoryKind::Object,
                ResourceId::new(object_id.id())
                    .map_err(|error| StorageError::backend_failure(error.to_string()))?,
                expected_resource,
                at,
            )?;
            return Ok(None);
        };
        state.require_history_as_of(
            entry.family(),
            Some(&entry.logical_identity),
            at,
            entry.valid_from,
        )?;
        if entry.operation == StorageHistoryOperation::Delete {
            return Ok(None);
        }
        charge_history_entry(
            self.current_execution_scope()
                .history_page_budget()
                .as_ref(),
            entry,
        )?;
        match &entry.value {
            MemoryHistoryValue::Object(record) => {
                StorageObjectHistoryRecord::try_new(record.clone(), entry.metadata()?)
                    .map(Some)
                    .map_err(invalid_contract_value)
            }
            _ => unreachable!("object history filter guarantees the variant"),
        }
    }

    async fn list_export_template_history(
        &self,
        query: StorageHistoryListQuery,
    ) -> Result<StoragePage<StorageExportTemplateHistoryRecord>, StorageError> {
        let (entity_id, options, scope) = query.into_parts();
        let state = self.state.read().await?;
        let entries = state
            .history
            .iter()
            .rev()
            .filter(|entry| state.history_entry_visible(entry))
            .filter(|entry| {
                entry.value.entity_id() == entity_id.id()
                    && matches!(entry.value, MemoryHistoryValue::ExportTemplate(_))
                    && history_scope_allows(&scope, entry.value.collection_id())
            });
        project_resource_history(
            entries,
            &options,
            self.current_execution_scope().history_page_budget(),
            |entry| match &entry.value {
                MemoryHistoryValue::ExportTemplate(record) => {
                    StorageExportTemplateHistoryRecord::try_new(record.clone(), entry.metadata()?)
                        .map_err(invalid_contract_value)
                }
                _ => unreachable!("export-template history filter guarantees the variant"),
            },
        )
    }

    async fn get_export_template_history_as_of(
        &self,
        query: StorageHistoryAsOfQuery,
    ) -> Result<Option<StorageExportTemplateHistoryRecord>, StorageError> {
        let expected_resource = query.expected_resource();
        let (entity_id, at) = query.into_parts();
        let state = self.state.read().await?;
        let entry = state.history.iter().rev().find(|entry| {
            entry.value.entity_id() == entity_id.id()
                && matches!(entry.value, MemoryHistoryValue::ExportTemplate(_))
                && entry.valid_from <= at
                && entry.valid_to.is_none_or(|until| at < until)
        });
        state.require_history_resource_binding(
            StorageIdentityHistoryKind::ExportTemplate,
            expected_resource,
            at,
            entry,
        )?;
        let Some(entry) = entry else {
            state.require_proven_empty_history(
                StorageIdentityHistoryKind::ExportTemplate,
                entity_id,
                expected_resource,
                at,
            )?;
            return Ok(None);
        };
        state.require_history_as_of(
            entry.family(),
            Some(&entry.logical_identity),
            at,
            entry.valid_from,
        )?;
        if entry.operation == StorageHistoryOperation::Delete {
            return Ok(None);
        }
        charge_history_entry(
            self.current_execution_scope()
                .history_page_budget()
                .as_ref(),
            entry,
        )?;
        match &entry.value {
            MemoryHistoryValue::ExportTemplate(record) => {
                StorageExportTemplateHistoryRecord::try_new(record.clone(), entry.metadata()?)
                    .map(Some)
                    .map_err(invalid_contract_value)
            }
            _ => unreachable!("export-template history filter guarantees the variant"),
        }
    }

    async fn list_remote_target_history(
        &self,
        query: StorageHistoryListQuery,
    ) -> Result<StoragePage<StorageRemoteTargetHistoryRecord>, StorageError> {
        let (entity_id, options, scope) = query.into_parts();
        let state = self.state.read().await?;
        let entries = state
            .history
            .iter()
            .rev()
            .filter(|entry| state.history_entry_visible(entry))
            .filter(|entry| {
                entry.value.entity_id() == entity_id.id()
                    && matches!(entry.value, MemoryHistoryValue::RemoteTarget(_))
                    && history_scope_allows(&scope, entry.value.collection_id())
            });
        project_resource_history(
            entries,
            &options,
            self.current_execution_scope().history_page_budget(),
            |entry| match &entry.value {
                MemoryHistoryValue::RemoteTarget(record) => {
                    StorageRemoteTargetHistoryRecord::try_new(record.clone(), entry.metadata()?)
                        .map_err(invalid_contract_value)
                }
                _ => unreachable!("remote-target history filter guarantees the variant"),
            },
        )
    }

    async fn get_remote_target_history_as_of(
        &self,
        query: StorageHistoryAsOfQuery,
    ) -> Result<Option<StorageRemoteTargetHistoryRecord>, StorageError> {
        let expected_resource = query.expected_resource();
        let (entity_id, at) = query.into_parts();
        let state = self.state.read().await?;
        let entry = state.history.iter().rev().find(|entry| {
            entry.value.entity_id() == entity_id.id()
                && matches!(entry.value, MemoryHistoryValue::RemoteTarget(_))
                && entry.valid_from <= at
                && entry.valid_to.is_none_or(|until| at < until)
        });
        state.require_history_resource_binding(
            StorageIdentityHistoryKind::RemoteTarget,
            expected_resource,
            at,
            entry,
        )?;
        let Some(entry) = entry else {
            state.require_proven_empty_history(
                StorageIdentityHistoryKind::RemoteTarget,
                entity_id,
                expected_resource,
                at,
            )?;
            return Ok(None);
        };
        state.require_history_as_of(
            entry.family(),
            Some(&entry.logical_identity),
            at,
            entry.valid_from,
        )?;
        if entry.operation == StorageHistoryOperation::Delete {
            return Ok(None);
        }
        charge_history_entry(
            self.current_execution_scope()
                .history_page_budget()
                .as_ref(),
            entry,
        )?;
        match &entry.value {
            MemoryHistoryValue::RemoteTarget(record) => {
                StorageRemoteTargetHistoryRecord::try_new(record.clone(), entry.metadata()?)
                    .map(Some)
                    .map_err(invalid_contract_value)
            }
            _ => unreachable!("remote-target history filter guarantees the variant"),
        }
    }
}

fn history_matches_resource(entry: &MemoryHistoryEntry, resource: StorageHistoryResource) -> bool {
    match (&entry.value, resource) {
        (MemoryHistoryValue::Class(record), StorageHistoryResource::Class(id)) => record.id() == id,
        (
            MemoryHistoryValue::Object(record),
            StorageHistoryResource::Object {
                class_id,
                object_id,
            },
        ) => record.id() == object_id && record.class_id() == class_id,
        _ => false,
    }
}
