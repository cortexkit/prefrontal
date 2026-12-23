-- The settled commits an agent was told are in no release yet. A row goes when
-- its commit is released, the item is corrected to another commit
-- or to none, or the settlement is too old to be checked.
CREATE TABLE unshipped_work_told (
    agent_id TEXT NOT NULL,
    work_item_id TEXT NOT NULL,
    merged_ref TEXT NOT NULL,
    told_at_ms INTEGER NOT NULL,
    PRIMARY KEY (agent_id, work_item_id, merged_ref)
) WITHOUT ROWID;
