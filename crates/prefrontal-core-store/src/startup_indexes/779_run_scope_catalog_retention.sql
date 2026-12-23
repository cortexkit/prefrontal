-- Keep the retention seek separate from the live running-deadline index.
CREATE INDEX codemode_run_scope_catalog_retention_idx ON codemode_run_scope(expires_at_ms)
WHERE lifecycle='terminal' AND end_settled=1 AND catalog_json!='[]';
