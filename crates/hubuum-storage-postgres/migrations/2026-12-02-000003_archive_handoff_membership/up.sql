CREATE INDEX CONCURRENTLY history_archive_handoff_membership
    ON hubuum_control.history_archive_reconciled_handoffs
    (((record #>> '{manifest,identity,resource}')::uuid), ((record #>> '{manifest,identity,version}')::uuid),
     ((record->>'generation')::bigint) DESC, publication_id DESC);
