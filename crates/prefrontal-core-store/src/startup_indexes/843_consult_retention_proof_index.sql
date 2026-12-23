CREATE INDEX IF NOT EXISTS consult_retention_proof_idx
ON consult(consult_id, phase, updated_at);
