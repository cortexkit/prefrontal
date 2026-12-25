-- Skip frozen boards: a pending move pins the rows it will send.
INSERT INTO board_reserved_id(agent, id)
SELECT c.agent, c.assigned_id FROM board_cutover_identity c
WHERE NOT EXISTS (SELECT 1 FROM agent_move_freeze f WHERE f.agent_id = c.agent)
  AND NOT EXISTS (SELECT 1 FROM board_item i WHERE i.agent = c.agent AND i.id = c.assigned_id)
  AND NOT EXISTS (SELECT 1 FROM board_lane l WHERE l.agent = c.agent AND l.id = c.assigned_id)
  AND NOT EXISTS (SELECT 1 FROM board_block b WHERE b.agent = c.agent AND b.block_id = c.assigned_id)
ON CONFLICT(agent, id) DO NOTHING;

-- Release and return no longer need to look up conversion rows by their old keys.
-- Update the counts only if the source has not yet written a package to disk.
UPDATE agent_move_cut SET header_json = json_remove(header_json, '$.counts.board_cutover_identity')
WHERE step = 'none' AND json_type(header_json, '$.counts.board_cutover_identity') IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM agent_move_prepare_checkpoint p WHERE p.cut_id = agent_move_cut.cut_id);
DELETE FROM agent_move_member WHERE table_name = 'board_cutover_identity';
DELETE FROM agent_move_kept WHERE table_name = 'board_cutover_identity';

DROP TRIGGER IF EXISTS board_unresolved_flow_wait_delete;
DROP TRIGGER IF EXISTS board_unresolved_flow_wait_insert;
DROP TRIGGER IF EXISTS board_unresolved_flow_wait_update;
DROP TABLE IF EXISTS board_unresolved_flow_wait;
DROP TABLE IF EXISTS board_history_ledger;
DROP TABLE IF EXISTS board_history_occurrence;
DROP TABLE IF EXISTS board_history_plan;
DROP TABLE IF EXISTS board_history_room;
DROP TABLE IF EXISTS board_room_cleanup;
DROP TABLE IF EXISTS board_cutover_inventory;
DROP TABLE IF EXISTS board_cutover_lost_flow_grant;
DROP TABLE IF EXISTS board_cutover_identity;
DROP TABLE IF EXISTS board_cutover_room;

-- Finalized stores already dropped the old history tables and refresh_json.
-- Leave refresh_json unused on other stores, avoiding a rewrite of every plan.
DROP TABLE IF EXISTS runner_head_refresh_history;
DROP TABLE IF EXISTS runner_head_refresh_text;
DROP TABLE IF EXISTS runner_head_conversion_state;
DROP TABLE IF EXISTS runner_head_conversion_phase;

DROP TABLE IF EXISTS catalog_flow_pack_agent;
DROP TRIGGER IF EXISTS directory_to_project_marker_requires_complete_reports;
DROP TABLE IF EXISTS directory_to_project_cutover_report;
DROP TABLE IF EXISTS external_peer_delivery;
DROP TABLE IF EXISTS harness_spelling_migration;
DROP TABLE IF EXISTS init_handoffs;
DROP TABLE IF EXISTS owned_execution_session;
DROP TABLE IF EXISTS registry_peer_inbox_backfill_log;
DROP TABLE IF EXISTS work_relaunch_sweep;
