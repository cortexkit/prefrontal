-- The post-startup builder scans retained executions once to index the repair set.
CREATE INDEX work_execution_missing_origin_idx ON work_item_executions(origin_directory)
    WHERE origin_directory IS NULL;
