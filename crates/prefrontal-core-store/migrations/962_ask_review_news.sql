ALTER TABLE ask_requests ADD COLUMN attachments_revised_at_ms INTEGER;

CREATE INDEX review_by_linked_ask ON review (
    COALESCE(ask_request_id, json_extract(attachment_source_json,'$.ask'), json_extract(subject_json,'$.ask')),
    created_at_ms DESC, review_id DESC
);

CREATE TABLE ask_review_news (
    request_id TEXT PRIMARY KEY NOT NULL REFERENCES ask_requests(request_id) ON DELETE CASCADE,
    first_ms INTEGER,
    last_ms INTEGER,
    due_ms INTEGER GENERATED ALWAYS AS (min(last_ms+20000, first_ms+120000)) VIRTUAL,
    pending_flags INTEGER NOT NULL DEFAULT 0,
    generation INTEGER NOT NULL DEFAULT 0,
    notice_seq INTEGER NOT NULL DEFAULT 0,
    notice_at_ms INTEGER,
    notice_deliver TEXT CHECK (notice_deliver IN ('desktop','phone','none')),
    notice_flags INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;

CREATE INDEX ask_review_news_due ON ask_review_news(due_ms) WHERE due_ms IS NOT NULL;

CREATE TRIGGER ask_review_news_close
AFTER UPDATE OF answered_at, canceled_at, auto_proceeded_at, consumed_at ON ask_requests
WHEN NEW.answered_at IS NOT NULL OR NEW.canceled_at IS NOT NULL
  OR NEW.auto_proceeded_at IS NOT NULL OR NEW.consumed_at IS NOT NULL
BEGIN
    UPDATE ask_review_news SET first_ms=NULL, last_ms=NULL, pending_flags=0
      WHERE request_id=NEW.request_id AND due_ms IS NOT NULL;
END;

-- Waiting notices belong to the origin, not to the exported ask.
CREATE TRIGGER ask_review_news_released AFTER INSERT ON agent_move_kept
WHEN NEW.table_name='ask_requests'
BEGIN
    UPDATE ask_review_news SET first_ms=NULL, last_ms=NULL, pending_flags=0
      WHERE request_id=json_extract(NEW.row_key,'$[0]') AND due_ms IS NOT NULL;
END;
