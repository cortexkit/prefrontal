CREATE INDEX relay_record_open_scope_idx ON relay_record(scope_ref)
    WHERE open = 1 AND scope_ref IS NOT NULL;
