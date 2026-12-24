-- Closed work items that still have a brief to delete, in the order they closed.
-- An epic's description names its spec document, and a verification item of a
-- campaign has a fixed one. Neither is a worker's brief.
CREATE INDEX IF NOT EXISTS work_items_brief_expiry_idx ON work_items(
  COALESCE(completed_at,updated_at),
  id)
WHERE status IN ('done','cancelled') AND description IS NOT NULL AND type<>'epic'
  AND (campaign_id IS NULL OR (campaign_role GLOB 's[0-9]*' AND campaign_role NOT GLOB '*v'));
