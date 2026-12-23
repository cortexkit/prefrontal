SELECT p.partition_id, p.generation, p.active, p.child_consult_id, p.created_at,
  c.phase, c.terminal_reason, c.updated_at
FROM consult_partition p LEFT JOIN consult c ON c.consult_id=p.child_consult_id
WHERE p.parent_consult_id=?1;
