-- The post-startup index builder runs this so boot does not scan work_items.
CREATE INDEX work_items_work_status_open_creator_idx ON work_items(created_by,id)
  WHERE status NOT IN ('done','cancelled','settled');
