SELECT CASE WHEN json_valid(progress_json) THEN COALESCE(
  json_type(progress_json,'$.brocaStall')='object'
  AND json_type(progress_json,'$.brocaStall.since')='integer'
  AND typeof(json_extract(progress_json,'$.brocaStall.since'))='integer'
  AND json_type(progress_json,'$.brocaStall.notified')='true',0)
ELSE 0 END
FROM manager_task WHERE background_task_id=?1
