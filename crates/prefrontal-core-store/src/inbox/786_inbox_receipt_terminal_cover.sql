CREATE INDEX inbox_item_terminal ON inbox_item(terminal_at_ms, insert_seq, item_id, state)
WHERE terminal_at_ms IS NOT NULL;
