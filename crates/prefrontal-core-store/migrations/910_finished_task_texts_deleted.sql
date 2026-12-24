-- The instructions, run record and model choice of a finished worker are
-- deleted when its chat is. Each column keeps the time its text was deleted,
-- so that a deleted text isn't taken for one that was never recorded.
-- `prompt` is the readable copy of the instructions, `initial_prompt_json` the
-- message that was sent, and a work item's description the brief it was given.
ALTER TABLE manager_task ADD COLUMN substrate_run_deleted_at INTEGER;
ALTER TABLE manager_task ADD COLUMN routing_deleted_at INTEGER;
ALTER TABLE manager_task ADD COLUMN initial_prompt_deleted_at INTEGER;
ALTER TABLE manager_task ADD COLUMN prompt_deleted_at INTEGER;
ALTER TABLE work_items ADD COLUMN description_deleted_at INTEGER;
-- A text written after the deletion is present again. The summary kept for the
-- lists described the deleted run, so it goes with the mark.
CREATE TRIGGER manager_task_run_written_after_deletion AFTER UPDATE OF substrate_run_json ON manager_task
WHEN NEW.substrate_run_json IS NOT NULL AND NEW.substrate_run_deleted_at IS NOT NULL
BEGIN
 UPDATE manager_task SET substrate_run_deleted_at=NULL,substrate_run_scan_json=NULL
 WHERE background_task_id=NEW.background_task_id;
END;
-- manager_task_routing_archive_replace already clears the kept summary.
CREATE TRIGGER manager_task_routing_written_after_deletion AFTER UPDATE OF routing_json ON manager_task
WHEN NEW.routing_json IS NOT NULL AND NEW.routing_deleted_at IS NOT NULL
BEGIN
 UPDATE manager_task SET routing_deleted_at=NULL
 WHERE background_task_id=NEW.background_task_id;
END;
CREATE TRIGGER manager_task_prompt_written_after_deletion AFTER UPDATE OF initial_prompt_json ON manager_task
WHEN NEW.initial_prompt_json IS NOT NULL AND NEW.initial_prompt_deleted_at IS NOT NULL
BEGIN
 UPDATE manager_task SET initial_prompt_deleted_at=NULL
 WHERE background_task_id=NEW.background_task_id;
END;
CREATE TRIGGER manager_task_plain_prompt_written_after_deletion AFTER UPDATE OF prompt ON manager_task
WHEN NEW.prompt IS NOT NULL AND NEW.prompt_deleted_at IS NOT NULL
BEGIN
 UPDATE manager_task SET prompt_deleted_at=NULL
 WHERE background_task_id=NEW.background_task_id;
END;
CREATE TRIGGER work_items_description_written_after_deletion AFTER UPDATE OF description ON work_items
WHEN NEW.description IS NOT NULL AND NEW.description_deleted_at IS NOT NULL
BEGIN
 UPDATE work_items SET description_deleted_at=NULL WHERE id=NEW.id;
END;
