DROP TABLE campaign_report_manifest;
DROP TABLE campaign_report_retained_index;
DROP TABLE campaign_report_publication;
DROP TABLE room_operator_audit;

DROP TRIGGER campaign_cleanup_required_monotonic;
ALTER TABLE campaign DROP COLUMN epoch_counter;
ALTER TABLE campaign DROP COLUMN provision_intent_armed;
ALTER TABLE campaign DROP COLUMN cleanup_required;
ALTER TABLE campaign DROP COLUMN provision_ready;
ALTER TABLE campaign DROP COLUMN teardown_settled;
ALTER TABLE campaign DROP COLUMN teardown_proof_json;
ALTER TABLE campaign DROP COLUMN desired_terminal_reason;
ALTER TABLE campaign DROP COLUMN cancel_event_seq;
ALTER TABLE campaign DROP COLUMN last_control_event_seq;
ALTER TABLE campaign DROP COLUMN channel_proven;
