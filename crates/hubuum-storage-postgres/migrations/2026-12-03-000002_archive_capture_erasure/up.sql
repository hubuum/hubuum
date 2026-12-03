SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';

-- At most 1,024 captures are retained. A capture can contain a full hot row
-- or a historical authorization projection without naming any archive segment.
CREATE INDEX history_archive_capture_authorization_version ON hubuum_control.history_archive_captures
    (((material #>> '{authorization,identity,resource}')::uuid), ((material #>> '{authorization,identity,version}')::uuid))
    INCLUDE (id)
    WHERE material #>> '{authorization,identity,version}' IS NOT NULL; -- hubuum-compat: bounded-transactional-index

-- Match restored archive references by UUID on the same capped capture table.
DROP INDEX hubuum_control.history_archive_capture_version;
CREATE INDEX history_archive_capture_version ON hubuum_control.history_archive_captures
    (((material #>> '{archive,identity,resource}')::uuid), ((material #>> '{archive,identity,version}')::uuid))
    WHERE material #>> '{archive,identity,version}' IS NOT NULL; -- hubuum-compat: bounded-transactional-index
