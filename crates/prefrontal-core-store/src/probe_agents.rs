use std::collections::BTreeSet;

use crate::{AlfonsoCoreStore, CoreStoreError};

impl AlfonsoCoreStore {
    pub fn probe_agent_ids(&self) -> Result<BTreeSet<String>, CoreStoreError> {
        self.with_read(query_probe_agent_ids)
            .map_err(|error| CoreStoreError::new(error.to_string()))
    }
}

pub(crate) fn query_probe_agent_ids(
    c: &rusqlite::Connection,
) -> rusqlite::Result<BTreeSet<String>> {
    c.prepare_cached(
        "SELECT agent_id FROM runner_head_binding WHERE probe=1
         UNION SELECT r.agent_id FROM runner_head_probe_retry r
         WHERE NOT EXISTS (SELECT 1 FROM runner_head_binding b WHERE b.agent_id=r.agent_id)",
    )?
    .query_map([], |row| row.get(0))?
    .collect()
}
