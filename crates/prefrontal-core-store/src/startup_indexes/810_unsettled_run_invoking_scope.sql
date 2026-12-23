CREATE INDEX codemode_run_scope_unsettled_invoking_idx ON codemode_run_scope(invoking_ref)
    WHERE lifecycle <> 'terminal' OR end_settled = 0;
