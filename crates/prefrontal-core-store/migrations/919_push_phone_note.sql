-- The public sealing key that a paired phone named itself, over its own
-- connection to this computer. It belongs to the phone's rows in
-- `push_sender_key_ack` and is replaced or deleted together with them. A phone
-- without a row here never named one.
CREATE TABLE push_phone_seal_key (
  phone_fingerprint TEXT PRIMARY KEY CHECK(length(phone_fingerprint) > 0),
  seal_key TEXT NOT NULL CHECK(length(seal_key) = 64 AND seal_key NOT GLOB '*[^0-9a-f]*'),
  noted_at INTEGER NOT NULL
) WITHOUT ROWID;
-- Since when a phone that acknowledged a key has been missing from the lists of
-- paired phones. Only a list that says it is complete starts this, any list
-- with the phone ends it, and after 30 days the phone's rows in all three
-- tables are deleted.
CREATE TABLE push_phone_absence (
  phone_fingerprint TEXT PRIMARY KEY CHECK(length(phone_fingerprint) > 0),
  missing_since_ms INTEGER NOT NULL
) WITHOUT ROWID;
