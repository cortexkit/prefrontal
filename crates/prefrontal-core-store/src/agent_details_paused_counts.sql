SELECT kind, count(*) FROM work
WHERE source IN ('work_item','task') AND EXISTS (
  SELECT 1 FROM manager_task_pause p
  WHERE p.background_task_id=work.task_id AND p.resumed_at IS NULL
     AND EXISTS (SELECT 1 FROM manager_task t
       WHERE t.background_task_id=p.background_task_id AND t.finalized_at IS NULL))
GROUP BY kind
UNION ALL
SELECT CASE c.consult_kind WHEN 'spec' THEN 'spec_campaign' ELSE 'consult' END,COUNT(*)
FROM consult_ids ids JOIN consult c USING(consult_id)
JOIN consult_pause p ON p.consult_id=c.consult_id AND p.resumed_at IS NULL
WHERE c.parent_consult_id IS NULL
GROUP BY c.consult_kind;
