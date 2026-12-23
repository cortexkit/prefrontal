-- Work items close as done (settlement) or cancelled (discard/final rejection).
-- Rejected deliveries can reopen their item; open work must retain review inputs.
-- Use the latest item stamp so a recent re-cancellation cannot age an old delivery.
-- Drive from eligible items before reading blob-bearing snapshots. CROSS JOIN
-- fixes that order even when the planner would otherwise scan every manifest.
    SELECT ds.work_item_id, ds.execution_generation
    FROM work_items wi INDEXED BY work_items_hydration_retention_idx
    CROSS JOIN delivery_snapshot ds INDEXED BY delivery_snapshot_hydration_present_idx ON ds.work_item_id=wi.id
    WHERE wi.status IN ('done','cancelled')
      AND MAX(wi.updated_at,COALESCE(wi.completed_at,wi.updated_at)) < ?1
      AND ds.hydration_manifest_json IS NOT NULL
    -- Match the terminal-age index order so SQLite can stop once the batch is full.
    ORDER BY MAX(wi.updated_at,COALESCE(wi.completed_at,wi.updated_at)),wi.id,wi.status,wi.created_at,wi.rowid,ds.rowid
    LIMIT ?2
