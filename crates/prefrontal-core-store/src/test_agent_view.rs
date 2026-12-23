//! Test-only writes through the `agent` view.
//!
//! In the store schema `agent` is a read-only view over the identity replica
//! (`agent_identity_replica_agent`) and the residence and runtime tables, and
//! `agent_name_claim` one over `agent_identity_replica_claim`. Many tests seed
//! agents and name claims with plain SQL against those views. These INSTEAD
//! OF triggers route such writes into the real tables, so tests can keep
//! seeding that way.
//!
//! Only test and `test-support` builds have this module, and only the test
//! opens install it (`AlfonsoCoreStore::open` and the `*_for_tests` helpers);
//! the production open never does. A source check
//! (`scripts/agent-view-writes.py`) refuses non-test code that writes `agent`,
//! so these triggers cannot hide a production write to the view.

use rusqlite::Connection;

/// Trigger names start with this prefix, so tests can find them.
pub const TRIGGER_PREFIX: &str = "test_agent_view_";

const TRIGGERS: &str = "
CREATE TRIGGER IF NOT EXISTS test_agent_view_insert INSTEAD OF INSERT ON agent BEGIN
    INSERT INTO agent_identity_replica_agent(
        agent_id, name, name_version, name_normalization_version, tag, labels_json, role,
        project_id, workspace_id, avatar_genome, avatar_type, avatar_version,
        github_identity_json, terminal_reason, merged_into_agent_id, created_at_ms,
        updated_at_ms, terminal_at_ms, generation, row_json)
    VALUES (
        NEW.agent_id, NEW.name, COALESCE(NEW.name_version, 1),
        COALESCE(NEW.name_normalization_version, 1), COALESCE(NEW.tag, ''),
        COALESCE(NEW.labels_json, '[]'), NEW.role, NEW.project_id, NEW.workspace_id,
        NEW.avatar_genome, NEW.avatar_type, NEW.avatar_version, NEW.github_identity_json,
        NEW.terminal_reason, NEW.merged_into_agent_id, COALESCE(NEW.created_at_ms, 0),
        COALESCE(NEW.updated_at_ms, 0), NEW.terminal_at_ms, COALESCE(NEW.generation, 1), '{}');
    INSERT OR IGNORE INTO machine_binding(machine_id, binding_kind, pairing_state)
        SELECT NEW.residence_machine_id, 'local', 'local'
        WHERE NEW.residence_machine_id IS NOT NULL;
    INSERT INTO agent_residence(
        agent_id, residence_machine_id, residence_harness, residence_address_json,
        residence_epoch, residence_state, updated_at_ms)
        SELECT NEW.agent_id, NEW.residence_machine_id, NEW.residence_harness,
            NEW.residence_address_json, NEW.residence_epoch, NEW.residence_state,
            COALESCE(NEW.updated_at_ms, 0)
        WHERE NEW.residence_machine_id IS NOT NULL;
    -- Every agent created on this machine has a runtime row, with or without
    -- a persona; fleet reads list local agents through it.
    INSERT INTO agent_runtime(agent_id, persona_ref, updated_at_ms)
        VALUES (NEW.agent_id, NEW.persona_ref, COALESCE(NEW.updated_at_ms, 0));
END;
CREATE TRIGGER IF NOT EXISTS test_agent_view_update INSTEAD OF UPDATE ON agent BEGIN
    UPDATE agent_identity_replica_agent SET
        agent_id = NEW.agent_id, name = NEW.name, name_version = NEW.name_version,
        name_normalization_version = NEW.name_normalization_version, tag = NEW.tag,
        labels_json = NEW.labels_json, role = NEW.role, project_id = NEW.project_id,
        workspace_id = NEW.workspace_id, avatar_genome = NEW.avatar_genome,
        avatar_type = NEW.avatar_type, avatar_version = NEW.avatar_version,
        github_identity_json = NEW.github_identity_json, terminal_reason = NEW.terminal_reason,
        merged_into_agent_id = NEW.merged_into_agent_id, created_at_ms = NEW.created_at_ms,
        updated_at_ms = NEW.updated_at_ms, terminal_at_ms = NEW.terminal_at_ms,
        generation = NEW.generation
    WHERE agent_id = OLD.agent_id;
    DELETE FROM agent_residence
        WHERE agent_id = OLD.agent_id AND NEW.residence_machine_id IS NULL;
    INSERT OR IGNORE INTO machine_binding(machine_id, binding_kind, pairing_state)
        SELECT NEW.residence_machine_id, 'local', 'local'
        WHERE NEW.residence_machine_id IS NOT NULL;
    INSERT INTO agent_residence(
        agent_id, residence_machine_id, residence_harness, residence_address_json,
        residence_epoch, residence_state, updated_at_ms)
        SELECT NEW.agent_id, NEW.residence_machine_id, NEW.residence_harness,
            NEW.residence_address_json, NEW.residence_epoch, NEW.residence_state,
            NEW.updated_at_ms
        WHERE NEW.residence_machine_id IS NOT NULL
        ON CONFLICT(agent_id) DO UPDATE SET
            residence_machine_id = excluded.residence_machine_id,
            residence_harness = excluded.residence_harness,
            residence_address_json = excluded.residence_address_json,
            residence_epoch = excluded.residence_epoch,
            residence_state = excluded.residence_state,
            updated_at_ms = excluded.updated_at_ms;
    -- The runtime row lives as long as the agent: an update moves it with the
    -- agent id and changes its persona, but never removes it.
    UPDATE agent_runtime SET agent_id = NEW.agent_id
        WHERE agent_id = OLD.agent_id AND NEW.agent_id <> OLD.agent_id;
    UPDATE agent_runtime SET persona_ref = NULL, updated_at_ms = COALESCE(NEW.updated_at_ms, 0)
        WHERE agent_id = NEW.agent_id AND NEW.persona_ref IS NULL AND persona_ref IS NOT NULL;
    INSERT INTO agent_runtime(agent_id, persona_ref, updated_at_ms)
        SELECT NEW.agent_id, NEW.persona_ref, COALESCE(NEW.updated_at_ms, 0)
        WHERE NEW.persona_ref IS NOT NULL
        ON CONFLICT(agent_id) DO UPDATE SET
            persona_ref = excluded.persona_ref, updated_at_ms = excluded.updated_at_ms;
END;
CREATE TRIGGER IF NOT EXISTS test_agent_view_claim_insert INSTEAD OF INSERT ON agent_name_claim BEGIN
    INSERT INTO agent_identity_replica_claim(
        claim_id, agent_id, namespace_kind, namespace_key, normalized_name,
        name_normalization_version, display_name, claimed_at_ms, released_at_ms)
    VALUES (
        NEW.claim_id, NEW.agent_id, NEW.namespace_kind, NEW.namespace_key, NEW.normalized_name,
        COALESCE(NEW.name_normalization_version, 1), NEW.display_name, NEW.claimed_at_ms,
        NEW.released_at_ms);
END;
CREATE TRIGGER IF NOT EXISTS test_agent_view_claim_update INSTEAD OF UPDATE ON agent_name_claim BEGIN
    UPDATE agent_identity_replica_claim SET
        agent_id = NEW.agent_id, namespace_kind = NEW.namespace_kind,
        namespace_key = NEW.namespace_key, normalized_name = NEW.normalized_name,
        name_normalization_version = NEW.name_normalization_version,
        display_name = NEW.display_name, claimed_at_ms = NEW.claimed_at_ms,
        released_at_ms = NEW.released_at_ms
    WHERE claim_id = OLD.claim_id;
END;
CREATE TRIGGER IF NOT EXISTS test_agent_view_claim_delete INSTEAD OF DELETE ON agent_name_claim BEGIN
    DELETE FROM agent_identity_replica_claim WHERE claim_id = OLD.claim_id;
END;
CREATE TRIGGER IF NOT EXISTS test_agent_view_delete INSTEAD OF DELETE ON agent BEGIN
    DELETE FROM agent_runtime WHERE agent_id = OLD.agent_id;
    DELETE FROM agent_residence WHERE agent_id = OLD.agent_id;
    DELETE FROM agent_identity_replica_agent WHERE agent_id = OLD.agent_id;
END;
";

/// Install the triggers on a test store.
pub fn install(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(TRIGGERS)
}

/// Prepare a test store opened with `AlfonsoCoreStore::open`: install the
/// triggers and, on a new store, record the identity replica as synced and
/// active, as every store in use is once it has reached Entorhinal. Tests of
/// the replica's own activation open with the production open instead.
pub fn prepare(conn: &Connection) -> rusqlite::Result<()> {
    install(conn)?;
    conn.execute_batch(
        "UPDATE agent_identity_replica_state
            SET incarnation='test-incarnation', applied_generation=1, observed_generation=1
          WHERE singleton=1 AND incarnation IS NULL;
         UPDATE agent_identity_cutover SET state='active'
          WHERE singleton=1 AND state='awaiting_import';",
    )
}
