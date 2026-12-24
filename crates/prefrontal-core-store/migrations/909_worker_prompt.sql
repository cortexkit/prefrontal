-- What a head sent to a running worker after its brief. The send itself is
-- deleted an hour after it settled, but a retry of the work item still needs
-- the text.
CREATE TABLE worker_prompt (
    background_task_id TEXT NOT NULL REFERENCES manager_task(background_task_id) ON DELETE CASCADE,
    -- The id of the send that carried the text.
    message_key TEXT NOT NULL,
    sent_at_ms INTEGER NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (background_task_id, message_key)
) WITHOUT ROWID;
-- These texts are kept exactly as long as the instructions the worker started
-- with. Whatever deletes those, from the row and from the archive, deletes these
-- in the same transaction. `prompt` is only the readable copy and goes earlier.
CREATE TRIGGER worker_prompt_deleted_with_instructions
AFTER UPDATE OF initial_prompt_json, initial_prompt_archive_sha256 ON manager_task
WHEN NEW.initial_prompt_json IS NULL AND NEW.initial_prompt_archive_sha256 IS NULL
  AND (OLD.initial_prompt_json IS NOT NULL OR OLD.initial_prompt_archive_sha256 IS NOT NULL)
BEGIN
    DELETE FROM worker_prompt WHERE background_task_id = NEW.background_task_id;
END;
