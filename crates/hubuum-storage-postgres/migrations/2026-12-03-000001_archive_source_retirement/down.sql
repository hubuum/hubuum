SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';

DROP TRIGGER guard_archive_retirement_window ON hubuum_control.history_archive_retired_sources;
DROP FUNCTION hubuum_control.guard_archive_retirement_window();
