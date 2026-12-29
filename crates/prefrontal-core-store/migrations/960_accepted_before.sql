CREATE TABLE accepted_before (
    family TEXT NOT NULL,
    key TEXT NOT NULL,
    reply_json TEXT,
    accepted_at_ms INTEGER NOT NULL,
    exchanged_at_ms INTEGER NOT NULL,
    PRIMARY KEY (family, key)
);

CREATE INDEX accepted_before_exchanged_at ON accepted_before(exchanged_at_ms);
