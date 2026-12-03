SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- The admission ledger is capped at 1,024 captures. Locate every retained
-- pin on an immutable segment without fetching unrelated captured payloads.
CREATE INDEX history_archive_capture_segment_readers ON hubuum_control.history_archive_captures
    (((material #>> '{archive,location,identity,artifact}')::uuid),
     ((material #>> '{archive,location,identity,attempt}')::uuid),
     ((material #>> '{archive,location,identity,destination}')::uuid),
     ((material #>> '{archive,location,identity,version}')::uuid))
    INCLUDE (id)
    WHERE material #>> '{archive,location,identity,artifact}' IS NOT NULL; -- hubuum-compat: bounded-transactional-index
