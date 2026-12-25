-- Drop the retired child tables, not their live room and campaign parents.
DROP TRIGGER IF EXISTS room_wake_obligation_delete;
DROP TRIGGER IF EXISTS room_wake_obligation_update;
DROP TABLE IF EXISTS room_post_obligation;
DROP TABLE IF EXISTS campaign_spec_authorization;
DROP TABLE IF EXISTS campaign_publication_intent;

DROP VIEW IF EXISTS role_good_revision_resolved;
DROP TABLE IF EXISTS role_good_revision_legacy;
CREATE VIEW role_good_revision_resolved AS
SELECT r.publication_order, r.role_id, r.resolution_scope, r.source_revision_hash,
       r.tier_hashes_json, r.contract_hash, r.rendered_digest,
       c.source_utf8 AS composed_source_snapshot, r.served_at
FROM role_good_revision r LEFT JOIN persona_source_content c
ON c.digest = r.composed_source_digest;

DROP TABLE IF EXISTS manager_task_first_send_backfill;
DROP TABLE IF EXISTS sidekick_journal_backfill;
DROP TABLE IF EXISTS ask_resolution_backfill;
DROP TABLE IF EXISTS attribution_backfill;
DROP TABLE IF EXISTS attribution_project_repair;
DROP TABLE IF EXISTS attribution_campaign_oneshot_repair;
DROP TABLE IF EXISTS catalog_cutover_adopted;
DROP TABLE IF EXISTS catalog_active_generation;
DROP TABLE IF EXISTS entorhinal_session_rekey;
DROP TABLE IF EXISTS agent_terminal_residence_repair;
DROP INDEX IF EXISTS manager_task_evaluation_pending_scorer;

-- The same table records the live end-queue sweep. Remove only the two retired keys.
DELETE FROM entorhinal_session_sync_pass WHERE name IN ('runner_backfill', 'ephemeral_backfill');

-- Leave attribution_retention.backfill_after and backfill_through in place.
-- No live table needs a row rewrite to retire these conversions.
