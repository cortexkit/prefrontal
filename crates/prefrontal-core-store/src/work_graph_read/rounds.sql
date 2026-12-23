SELECT consult_id, round, created_at FROM panel_round
WHERE consult_id IN (SELECT value FROM json_each(?1));
