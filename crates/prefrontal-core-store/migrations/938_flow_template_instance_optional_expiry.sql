-- Replace the NOT NULL column without rebuilding the table or disturbing its rowids.
DROP INDEX flow_template_expiry_candidates;
ALTER TABLE flow_template_instance DROP COLUMN expiry_repair_at_ms;
ALTER TABLE flow_template_instance RENAME COLUMN expires_at TO old_expires_at;
ALTER TABLE flow_template_instance ADD COLUMN expires_at INTEGER;

-- Copying an unchanged expiry must not dirty every board waiting on a flow.
DROP TRIGGER board_generation_flow_template_instance_UPDATE;
UPDATE flow_template_instance SET expires_at = old_expires_at;
ALTER TABLE flow_template_instance DROP COLUMN old_expires_at;

ALTER TABLE flow_template_instance ADD COLUMN expiry_repair_at_ms INTEGER GENERATED ALWAYS AS (
    CASE
        WHEN (state IN ('ended', 'expired')) IS NOT end_marked
          OR (state = 'expired' AND expires_at IS NOT NULL AND expiry_notified = 0) THEN -9223372036854775808
        WHEN state = 'live' THEN expires_at
    END
) VIRTUAL;
CREATE INDEX flow_template_expiry_candidates ON flow_template_instance(expiry_repair_at_ms)
WHERE expiry_repair_at_ms IS NOT NULL;

CREATE TRIGGER board_generation_flow_template_instance_UPDATE AFTER UPDATE ON flow_template_instance BEGIN
    INSERT INTO board_generation_dirty_owner
    SELECT agent FROM (SELECT i.agent FROM board_item i WHERE i.wait_ref GLOB 'flow:*' AND i.wait_ref='flow:' || OLD.flow_id UNION SELECT d.owner AS agent FROM board_item i
    CROSS JOIN board_dependency d ON d.kind='item' AND d.object_key=i.agent || '/' || i.id
    WHERE i.wait_ref GLOB 'flow:*' AND i.wait_ref='flow:' || OLD.flow_id UNION SELECT i.agent FROM board_item i WHERE i.wait_ref GLOB 'flow:*' AND i.wait_ref='flow:' || NEW.flow_id UNION SELECT d.owner AS agent FROM board_item i
    CROSS JOIN board_dependency d ON d.kind='item' AND d.object_key=i.agent || '/' || i.id
    WHERE i.wait_ref GLOB 'flow:*' AND i.wait_ref='flow:' || NEW.flow_id) AS hit
     WHERE NOT EXISTS(SELECT 1 FROM board_generation_dirty_owner q WHERE q.agent=hit.agent);
END;
