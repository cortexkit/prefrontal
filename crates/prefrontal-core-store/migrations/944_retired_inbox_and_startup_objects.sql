DROP INDEX IF EXISTS idx_harness_instance_transition_recovery;
DROP TABLE IF EXISTS harness_instance_transition;
DELETE FROM sqlite_sequence WHERE name = 'harness_instance_transition';

DROP INDEX IF EXISTS work_execution_missing_origin_idx;
DROP INDEX IF EXISTS init_state_scope_idx;
DROP TABLE IF EXISTS init_state;
DROP TABLE IF EXISTS entorhinal_user_seed;
DELETE FROM module_config WHERE key = 'seat_permission_backfill/v1';

DROP INDEX IF EXISTS effect_intent_group_f_open;
DROP INDEX IF EXISTS wake_fire_group_e_open;
DROP INDEX IF EXISTS wake_fire_peer_open;
