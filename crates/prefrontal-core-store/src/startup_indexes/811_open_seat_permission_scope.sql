CREATE INDEX module_config_open_seat_scope_idx ON module_config(
    CAST(json_extract(CASE WHEN json_valid(value_json) THEN value_json END, '$.asker.scope_ref') AS TEXT)
)
    WHERE key >= 'seat_permission_open/' AND key < 'seat_permission_open0';
