-- Last `prepare` conversion snapshot of a row as JSON (`recorded_at_ms` plus the
-- message counts once known), so progress writes can be throttled to one per five
-- seconds per row. NULL when no preparation is reporting progress on the row.
ALTER TABLE import_run_row ADD COLUMN converting_json TEXT;
