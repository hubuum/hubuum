SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '600s';
DROP INDEX hubuum_control.history_archive_capture_authorization_version;

DROP INDEX hubuum_control.history_archive_capture_version;
CREATE INDEX history_archive_capture_version ON hubuum_control.history_archive_captures
    ((material #>> '{archive,identity,resource}'), (material #>> '{archive,identity,version}'))
    WHERE material #>> '{archive,identity,version}' IS NOT NULL; -- hubuum-compat: bounded-transactional-index
