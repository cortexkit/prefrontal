CREATE TABLE head_catalog_hold (
    agent_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('pending_inbox', 'stopped_turn')),
    residence_epoch INTEGER NOT NULL,
    runner_module TEXT NOT NULL,
    native_session TEXT NOT NULL,
    hold_id TEXT NOT NULL UNIQUE,
    revision INTEGER NOT NULL CHECK (revision >= 0),
    state TEXT NOT NULL CHECK (state IN ('waiting', 'released', 'episode', 'unverified')),
    triggering_attempt_id TEXT,
    triggering_run_id TEXT,
    blocked_send_id TEXT,
    blocked_run_id TEXT,
    stopped_run_id TEXT,
    claimed_attempt_id TEXT UNIQUE,
    claimed_send_id TEXT,
    continuation_item_id TEXT,
    snapshot_version INTEGER NOT NULL,
    policy_snapshot_json TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (agent_id, kind),
    CHECK ((claimed_attempt_id IS NULL) = (claimed_send_id IS NULL)),
    CHECK (claimed_send_id IS NULL OR state IN ('waiting', 'released')),
    CHECK (continuation_item_id IS NULL OR kind = 'stopped_turn')
);

ALTER TABLE inbox_attempt ADD COLUMN catalog_hold_id TEXT;
ALTER TABLE inbox_attempt ADD COLUMN catalog_refusal_json TEXT;
ALTER TABLE inbox_attempt ADD COLUMN runner_submission_id TEXT;
CREATE INDEX inbox_attempt_catalog_hold ON inbox_attempt(catalog_hold_id)
    WHERE catalog_hold_id IS NOT NULL;

-- Item retirement has several writers, including withdrawal, expiry and
-- replacement. Use the inbox attempts to find the retired item's catalog hold.
CREATE TRIGGER head_catalog_retire_item AFTER UPDATE OF state ON inbox_item
WHEN OLD.target_kind='head' AND NEW.state='retired' AND OLD.state<>NEW.state
BEGIN
    DELETE FROM head_catalog_hold
    WHERE agent_id=OLD.target_id AND continuation_item_id=OLD.item_id;

    DELETE FROM head_catalog_hold
    WHERE agent_id=OLD.target_id AND kind='pending_inbox'
      AND EXISTS (SELECT 1 FROM inbox_attempt a JOIN inbox_attempt_member m USING(attempt_id)
          WHERE a.catalog_hold_id=head_catalog_hold.hold_id AND m.item_id=OLD.item_id AND m.kept=1)
      AND NOT EXISTS (SELECT 1 FROM inbox_attempt a JOIN inbox_attempt_member m USING(attempt_id)
          JOIN inbox_item i USING(item_id) WHERE a.catalog_hold_id=head_catalog_hold.hold_id AND m.kept=1
          AND i.target_kind='head' AND i.target_id=OLD.target_id AND i.state IN ('pending','in_flight','unconfirmed'));
END;
