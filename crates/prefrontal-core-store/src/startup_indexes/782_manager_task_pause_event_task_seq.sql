CREATE INDEX manager_task_pause_event_task_seq_idx
    ON manager_task_pause_event(background_task_id, seq);
