-- Install on the store writer only, after migrations have created all three source tables.
CREATE TEMP TRIGGER attribution_worker_job_edge
AFTER UPDATE OF task_state,status_snapshot ON main.manager_task
WHEN COALESCE(OLD.task_state,OLD.status_snapshot) IS NOT COALESCE(NEW.task_state,NEW.status_snapshot)
 AND (attribution_job_status(COALESCE(OLD.task_state,OLD.status_snapshot),OLD.terminal_reason) IS NULL)
  <> (attribution_job_status(COALESCE(NEW.task_state,NEW.status_snapshot),NEW.terminal_reason) IS NULL)
BEGIN
    SELECT attribution_job_edge(1,NEW.background_task_id,
        attribution_job_status(COALESCE(NEW.task_state,NEW.status_snapshot),NEW.terminal_reason),
        CASE WHEN attribution_job_status(COALESCE(NEW.task_state,NEW.status_snapshot),NEW.terminal_reason) IS NULL
             THEN NEW.time_updated ELSE COALESCE(NEW.completed_at,NEW.time_updated) END);
END;

CREATE TEMP TRIGGER attribution_seat_job_edge
AFTER UPDATE OF state ON main.llm_attempt
WHEN OLD.state IS NOT NEW.state
 AND (attribution_job_status(OLD.state,NULL) IS NULL) <> (attribution_job_status(NEW.state,NULL) IS NULL)
BEGIN
    SELECT attribution_job_edge(2,NEW.attempt_id,attribution_job_status(
        CASE WHEN json_type(CASE WHEN json_valid(NEW.error_json) THEN NEW.error_json END,
                            '$.consultSpendLimit')='object'
             THEN 'canceled' ELSE NEW.state END,NULL),
        COALESCE(NEW.settled_at,NEW.next_action_at));
END;

CREATE TEMP TRIGGER attribution_sidekick_job_edge
AFTER UPDATE OF status ON main.agent_sidekick_work
WHEN OLD.status IS NOT NEW.status
 AND (attribution_job_status(OLD.status,NULL) IS NULL) <> (attribution_job_status(NEW.status,NULL) IS NULL)
BEGIN
    SELECT attribution_job_edge(3,NEW.request_id,attribution_job_status(NEW.status,NULL),
        COALESCE(NEW.ended_at_ms,NEW.started_at_ms));
END;

CREATE TEMP TRIGGER attribution_detached_sidekick_job_edge
AFTER UPDATE OF state ON main.awaited_work
WHEN NEW.module_id='prefrontal' AND OLD.state IS NOT NEW.state
 AND (attribution_job_status(OLD.state,NULL) IS NULL) <> (attribution_job_status(NEW.state,NULL) IS NULL)
BEGIN
    SELECT attribution_job_edge(3,NEW.work_key,attribution_job_status(NEW.state,NULL),
        COALESCE(NEW.ended_at_ms,NEW.opened_at_ms));
END;
