CREATE TABLE plugin_access_notice (
    agent_id TEXT NOT NULL,
    package TEXT NOT NULL,
    grant_instance TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('waiting', 'cancelled')),
    title TEXT,
    summary TEXT,
    PRIMARY KEY (agent_id, package)
) WITHOUT ROWID;
