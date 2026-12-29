-- A single attention reservation is 0; a summary reservation stores its pass number.
ALTER TABLE user_notice ADD COLUMN attention_summary_pass INTEGER;

-- IDs are app handles, so deleting the largest row must not free its number.
CREATE TABLE user_notice_id_floor (
    table_name TEXT PRIMARY KEY NOT NULL,
    last_id INTEGER NOT NULL
);
INSERT INTO user_notice_id_floor SELECT 'user_notice', COALESCE(MAX(id),0) FROM user_notice;
INSERT INTO user_notice_id_floor SELECT 'user_notice_mute', COALESCE(MAX(id),0) FROM user_notice_mute;
CREATE TRIGGER user_notice_id_floor_insert AFTER INSERT ON user_notice BEGIN
    UPDATE user_notice_id_floor SET last_id=NEW.id WHERE table_name='user_notice' AND last_id<NEW.id;
END;
CREATE TRIGGER user_notice_mute_id_floor_insert AFTER INSERT ON user_notice_mute BEGIN
    UPDATE user_notice_id_floor SET last_id=NEW.id WHERE table_name='user_notice_mute' AND last_id<NEW.id;
END;

CREATE INDEX user_notice_expiry_due ON user_notice(
    CASE WHEN resolved_at IS NOT NULL THEN resolved_at+7*86400000
         ELSE updated_at+CASE WHEN delivered_severity='info' THEN 7 ELSE 30 END*86400000 END
) WHERE expired_at IS NULL;

-- Unresolved system notices are retained regardless of how long ago they expired.
DROP INDEX user_notice_expired;
CREATE INDEX user_notice_expired ON user_notice(expired_at)
    WHERE expired_at IS NOT NULL AND (sender_kind!='system' OR resolved_at IS NOT NULL);

CREATE INDEX user_notice_push_recovery ON user_notice(
    CASE WHEN last_pushed_severity='attention' THEN pushed_at+3600000
         WHEN update_count>pushed_update_count THEN MAX(COALESCE(pushed_at,updated_at),updated_at)+86400000
         ELSE pushed_at+86400000 END
) WHERE pushed_update_count IS NOT NULL
    AND (last_pushed_severity='urgent' OR last_pushed_severity='attention' AND attention_summary_pass=0);
