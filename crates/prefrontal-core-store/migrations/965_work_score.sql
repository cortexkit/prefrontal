-- What the score report shows of an evaluation, in the order in which it reads. The
-- evaluations and their tasks are wide rows spread over the whole file, and a month of them
-- took half a minute to read on a busy disk.
CREATE TABLE work_score (
    created_at INTEGER NOT NULL,
    background_task_id TEXT NOT NULL,
    scorer_json TEXT,
    worker_json TEXT,
    work_quality INTEGER NOT NULL,
    rejected INTEGER NOT NULL CHECK (rejected IN (0, 1)),
    project_id TEXT,
    iq INTEGER,
    PRIMARY KEY (created_at, background_task_id)
) WITHOUT ROWID;

-- Older evaluations are taken over in the background, newest first. Those from `from_ms` on
-- are all in the table.
CREATE TABLE work_score_fill (
    only_row INTEGER PRIMARY KEY CHECK (only_row = 1),
    from_ms INTEGER NOT NULL
);
INSERT INTO work_score_fill VALUES (1, 9223372036854775807);

CREATE VIEW work_score_source AS
SELECT e.created_at, e.background_task_id,
       CASE WHEN json_valid(e.scorer_model_json) THEN json_object(
           'provider', COALESCE(e.scorer_model_json ->> '$.provider', e.scorer_model_json ->> '$.providerID'),
           'model', COALESCE(e.scorer_model_json ->> '$.model', e.scorer_model_json ->> '$.modelID'),
           'variant', e.scorer_model_json ->> '$.variant') END AS scorer_json,
       CASE WHEN json_valid(e.model_json) THEN json_object(
           'provider', CASE WHEN json_type(e.model_json, '$.runner_model') IS NULL
               THEN COALESCE(e.model_json ->> '$.provider', e.model_json ->> '$.providerID')
               ELSE COALESCE(e.model_json ->> '$.runner_model.provider', e.model_json ->> '$.runner_model.providerID') END,
           'model', CASE WHEN json_type(e.model_json, '$.runner_model') IS NULL
               THEN COALESCE(e.model_json ->> '$.model', e.model_json ->> '$.modelID')
               ELSE COALESCE(e.model_json ->> '$.runner_model.model', e.model_json ->> '$.runner_model.modelID') END,
           'variant', CASE WHEN json_type(e.model_json, '$.runner_model') IS NULL
               THEN e.model_json ->> '$.variant'
               ELSE e.model_json ->> '$.runner_model.variant' END) END AS worker_json,
       e.work_quality,
       e.outcome = 'rejected' AS rejected,
       CASE WHEN json_valid(COALESCE(t.routing_json, t.routing_scan_json))
           THEN COALESCE(t.routing_json, t.routing_scan_json) ->> '$.project_id' END AS project_id,
       CASE WHEN json_valid(COALESCE(t.routing_json, t.routing_scan_json))
             AND json_type(COALESCE(t.routing_json, t.routing_scan_json), '$.requirements.iq') = 'integer'
           THEN COALESCE(t.routing_json, t.routing_scan_json) ->> '$.requirements.iq' END AS iq
  FROM manager_task_evaluation e
  LEFT JOIN manager_task t ON t.background_task_id = e.background_task_id
 WHERE e.work_quality IS NOT NULL AND e.outcome IN ('finalized', 'rejected');

CREATE TRIGGER work_score_insert AFTER INSERT ON manager_task_evaluation
WHEN NEW.work_quality IS NOT NULL BEGIN
    DELETE FROM work_score
     WHERE created_at = NEW.created_at AND background_task_id = NEW.background_task_id;
    INSERT INTO work_score
    SELECT * FROM work_score_source WHERE background_task_id = NEW.background_task_id;
END;
CREATE TRIGGER work_score_update AFTER UPDATE ON manager_task_evaluation
WHEN OLD.work_quality IS NOT NULL OR NEW.work_quality IS NOT NULL BEGIN
    DELETE FROM work_score
     WHERE created_at = OLD.created_at AND background_task_id = OLD.background_task_id;
    INSERT INTO work_score
    SELECT * FROM work_score_source WHERE background_task_id = NEW.background_task_id;
END;
CREATE TRIGGER work_score_delete AFTER DELETE ON manager_task_evaluation
WHEN OLD.work_quality IS NOT NULL BEGIN
    DELETE FROM work_score
     WHERE created_at = OLD.created_at AND background_task_id = OLD.background_task_id;
END;
