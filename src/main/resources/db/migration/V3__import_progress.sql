-- Counters that let the caller watch an import. This is a new file instead of an edit to V2, because
-- V2 has already run on existing databases.
alter table import_job
    -- Existing rows get 0 straight away, so "not null" is safe here.
    add column rows_read     bigint not null default 0,
    add column rows_rejected bigint not null default 0,
    -- Empty until the import finishes, because we only count the saved rows once, at the end.
    add column rows_imported bigint;
