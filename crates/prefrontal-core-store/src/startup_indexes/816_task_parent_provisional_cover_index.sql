-- Build after startup. A new name lets readers use the original index until this commits.
CREATE INDEX IF NOT EXISTS manager_task_parent_provisional_cover_idx
  ON manager_task(parent_project_id, background_task_id,
                  parent_project_id_provisional_since, parent_origin_dir,
                  parent_project_id_provisional)
  WHERE parent_project_id_provisional = 1;

DROP INDEX IF EXISTS manager_task_parent_provisional_identity_idx;
