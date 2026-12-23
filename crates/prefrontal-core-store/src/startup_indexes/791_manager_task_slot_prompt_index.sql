-- The deferred index builder runs this after serving starts. The key only
-- records membership; equal keys keep the rowid order of the fallback scan.
CREATE INDEX manager_task_slot_prompt_idx ON manager_task((1))
  WHERE json_valid(progress_json) AND json_type(progress_json, '$.slot_prompt') = 'object';
