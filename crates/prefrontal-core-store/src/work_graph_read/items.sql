SELECT id, title, status, campaign_role, campaign_revision, created_at, completed_at
FROM work_items WHERE campaign_id=?1 AND type IN ('task','decision');
