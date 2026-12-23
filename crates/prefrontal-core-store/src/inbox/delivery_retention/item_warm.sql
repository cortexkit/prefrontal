-- Seek the item and its main secondary keys, plus the receipt's composite
-- primary key and child rows. Eligibility and ownership are rechecked on write.
WITH item AS MATERIALIZED (
    SELECT * FROM inbox_item WHERE item_id=?1
)
SELECT length(CAST(notice_json AS BLOB)) FROM item
UNION ALL SELECT 1 FROM item i CROSS JOIN inbox_item w INDEXED BY inbox_item_due
    WHERE (w.target_kind,w.target_id,w.state,w.deliver_after_ms,w.insert_seq)
         =(i.target_kind,i.target_id,i.state,i.deliver_after_ms,i.insert_seq)
UNION ALL SELECT 1 FROM item i CROSS JOIN inbox_item w INDEXED BY inbox_item_sender
    WHERE (w.principal,w.delegated_source,w.target_kind,w.target_id,w.state,w.terminal_at_ms)
         =(i.principal,i.delegated_source,i.target_kind,i.target_id,i.state,i.terminal_at_ms)
      AND w.insert_seq=i.insert_seq
UNION ALL SELECT 1 FROM item i CROSS JOIN inbox_item w INDEXED BY inbox_item_editions
    WHERE (w.principal,w.delegated_source,w.target_kind,w.target_id,w.replace_key,w.insert_seq)
        IS (i.principal,i.delegated_source,i.target_kind,i.target_id,i.replace_key,i.insert_seq)
UNION ALL SELECT 1 FROM item i CROSS JOIN inbox_item w INDEXED BY inbox_item_attempt
    WHERE w.attempt_id IS i.attempt_id AND w.state=i.state AND w.insert_seq=i.insert_seq
UNION ALL SELECT 1 FROM item i CROSS JOIN inbox_item w INDEXED BY inbox_item_terminal
    WHERE w.terminal_at_ms IS NOT NULL AND w.terminal_at_ms=i.terminal_at_ms AND w.insert_seq=i.insert_seq
UNION ALL SELECT length(CAST(p.result_json AS BLOB))
    FROM inbox_receipt r INDEXED BY inbox_receipt_item CROSS JOIN inbox_receipt p
    WHERE r.item_id=?1 AND (p.principal,p.delegated_source,p.target_kind,p.target_id,p.idempotency_key)
        =(r.principal,r.delegated_source,r.target_kind,r.target_id,r.idempotency_key)
UNION ALL SELECT count(*) FROM inbox_attempt_member WHERE item_id=?1
UNION ALL SELECT count(*) FROM inbox_attempt_notice WHERE item_id=?1
UNION ALL SELECT count(*) FROM inbox_release_member WHERE item_id=?1
UNION ALL SELECT count(*) FROM inbox_claim_block WHERE item_id=?1
UNION ALL SELECT count(*) FROM inbox_target_refusal WHERE item_id=?1;
