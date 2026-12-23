SELECT l.ordinal,w.kind,w.id,w.title,w.status,w.model_json,w.started_at_ms,w.ended_at_ms,w.score,
  w.task_id,w.broca_session,w.sort_at,w.given_title,w.prompt,w.source,
  (SELECT draft_bytes FROM spec_draft_snapshot WHERE consult_id=w.id AND w.source='spec'),
  NULL,NULL,
  w.paused_at,w.paused_reason
FROM links l JOIN work w ON w.id=l.id
  AND ((l.kind='item' AND w.source='work_item') OR (l.kind='consult' AND w.source='spec'))
ORDER BY l.ordinal,w.id;
