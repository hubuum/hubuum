SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';

DROP FUNCTION public.hubuum_history_warm_source_retired(integer,uuid);
DROP TRIGGER guard_archive_retirement_window ON hubuum_control.history_archive_retired_sources;
DROP FUNCTION hubuum_control.guard_archive_retirement_window();
DROP TRIGGER stamp_archive_reader_cutoff ON hubuum_control.history_archive_reconciled_handoffs;
DROP FUNCTION hubuum_control.stamp_archive_reader_cutoff();
DROP TRIGGER stamp_history_reader_admission ON hubuum_control.history_publication_owners;
DROP FUNCTION hubuum_control.stamp_history_reader_admission();
ALTER TABLE hubuum_control.history_archive_reconciled_handoffs DROP COLUMN reader_cutoff;
ALTER TABLE hubuum_control.history_publication_owners DROP COLUMN admitted_revision;
