CREATE INDEX IF NOT EXISTS runner_head_harness_switch_retired_release_idx
ON runner_head_harness_switch(agent_id)
WHERE origin = 'app' AND phase = 'aborted'
  AND json_extract(progress_json,'$.retirement_release.status') = 'pending';
