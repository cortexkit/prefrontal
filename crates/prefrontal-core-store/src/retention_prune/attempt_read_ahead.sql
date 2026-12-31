-- What deleting the attempts of one consult walks through: the rows with their long
-- texts, and the child rows. CAST makes SQLite read a text to its end; plain length()
-- and octet_length() can stop early.
WITH attempt AS MATERIALIZED (
    SELECT rowid AS row, attempt_id FROM llm_attempt INDEXED BY llm_attempt_consult_session_idx
     WHERE consult_id=?1
)
SELECT length(CAST(l.registry_context_json AS BLOB))+length(CAST(l.rejected_text AS BLOB))
      +length(CAST(l.error_json AS BLOB))+length(CAST(l.usage_json AS BLOB))
      +length(CAST(l.spec_merge_authorized_sections_json AS BLOB))+l.payload_aging_complete
  FROM attempt a CROSS JOIN llm_attempt l ON l.rowid=a.row
UNION ALL SELECT length(CAST(b.send_payload_json AS BLOB))
  FROM attempt a CROSS JOIN llm_attempt_body b ON b.attempt_id=a.attempt_id
UNION ALL SELECT length(CAST(s.unit_json AS BLOB))
  FROM attempt a CROSS JOIN evidence_staging s ON s.attempt_id=a.attempt_id
UNION ALL SELECT count(*) FROM evidence_staging INDEXED BY idx_evidence_staging_consult_cascade WHERE consult_id=?1
UNION ALL SELECT length(CAST(t.settled_at AS BLOB))
  FROM attempt a CROSS JOIN evidence_tool_call t ON t.attempt_id=a.attempt_id
UNION ALL SELECT length(CAST(i.body_json AS BLOB))+length(CAST(i.reason AS BLOB))
  FROM attempt a CROSS JOIN seat_record_item i ON i.attempt_id=a.attempt_id
UNION ALL SELECT length(CAST(e.body AS BLOB))
  FROM attempt a CROSS JOIN spec_merge_emission e ON e.attempt_id=a.attempt_id
