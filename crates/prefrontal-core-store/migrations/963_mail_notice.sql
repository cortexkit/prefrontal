CREATE TABLE mail_assignment (
    assignment_id TEXT PRIMARY KEY NOT NULL,
    agent_id TEXT NOT NULL,
    source TEXT NOT NULL,
    module_id TEXT NOT NULL,
    address TEXT NOT NULL,
    revision TEXT NOT NULL
);

CREATE INDEX mail_assignment_agent ON mail_assignment(agent_id);

CREATE TABLE mail_notice_batch (
    batch_id TEXT PRIMARY KEY NOT NULL,
    payload_digest TEXT,
    assignment_id TEXT,
    revision TEXT,
    item_id TEXT UNIQUE,
    state TEXT NOT NULL CHECK (state IN ('waiting','delivered','withdrawn','closed')),
    recorded_at_ms INTEGER NOT NULL
);

CREATE UNIQUE INDEX mail_notice_assignment_waiting
    ON mail_notice_batch(assignment_id) WHERE state='waiting';
CREATE INDEX mail_notice_batch_created_at
    ON mail_notice_batch(recorded_at_ms) WHERE state<>'waiting';

-- Keep the result after inbox retention removes the item. A pull read counts
-- as delivery even when it cancels the unsent push and retires the item.
CREATE TRIGGER mail_notice_batch_settle AFTER UPDATE OF state, read_at_ms ON inbox_item
WHEN NEW.family='mail_notice'
    AND (NEW.state IN ('landed','delivered_remote','retired') OR NEW.read_at_ms IS NOT NULL)
BEGIN
    UPDATE mail_notice_batch
       SET state=CASE WHEN NEW.state IN ('landed','delivered_remote') OR NEW.read_at_ms IS NOT NULL
                      THEN 'delivered' ELSE 'withdrawn' END
     WHERE item_id=NEW.item_id AND state='waiting';
END;

CREATE TRIGGER mail_notice_batch_remove AFTER DELETE ON inbox_item
WHEN OLD.family='mail_notice'
BEGIN
    UPDATE mail_notice_batch SET state='withdrawn'
     WHERE item_id=OLD.item_id AND state='waiting';
END;
