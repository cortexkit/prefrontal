SELECT d.from_id, d.to_id, d.type FROM work_items w
JOIN work_item_deps d ON d.to_id=w.id
WHERE w.campaign_id=?1 AND w.type IN ('task','decision');
