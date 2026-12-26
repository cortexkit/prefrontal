DROP TABLE campaign_report_manifest;
DROP TABLE campaign_report_retained_index;
DROP TABLE campaign_report_publication;
DROP TABLE room_operator_audit;

-- The columns that these tables and this trigger belonged to stay in `campaign`,
-- unused. Every ALTER TABLE makes SQLite read the whole schema again, which takes
-- about half a second each in a store of this size, and the start waits for it.
DROP TRIGGER campaign_cleanup_required_monotonic;
