-- The id of the secret that the phone holds for this sender key, as the phone
-- named it in the acknowledgement that wrote the row. It goes with the row when
-- that is replaced or deleted. NULL: the phone named no secret for this key.
ALTER TABLE push_sender_key_ack ADD COLUMN secret_id TEXT
  CHECK(secret_id IS NULL OR (length(secret_id) = 16 AND secret_id NOT GLOB '*[^0-9a-f]*'));
