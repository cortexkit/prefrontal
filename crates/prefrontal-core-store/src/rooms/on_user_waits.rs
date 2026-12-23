use std::collections::HashSet;

use rusqlite::Connection;

const KEPT_ASK_IDS_SQL: &str = "SELECT request_id FROM ask_kept_for_later";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct OnUserWaits(HashSet<String>);

impl OnUserWaits {
    /// Read the kept ask IDs once, so multiple items waiting on a question do
    /// not each need a database lookup.
    pub(crate) fn load(conn: &Connection) -> rusqlite::Result<Self> {
        let mut stmt = conn.prepare_cached(KEPT_ASK_IDS_SQL)?;
        let ids = stmt.query_map([], |row| row.get(0))?;
        Ok(Self(ids.collect::<rusqlite::Result<_>>()?))
    }

    /// The reference, not the label, identifies a question for the person.
    pub(crate) fn includes(&self, reference: Option<&str>) -> bool {
        reference
            .and_then(|reference| reference.strip_prefix("ask:"))
            .is_some_and(|id| !self.0.contains(id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fleet_status_board_keep_marks_scan_only_the_kept_ask_table() {
        let scratch = crate::test_scratch::ScratchDir::new("fleet-kept-ask-plan");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "fleet-kept-ask-plan",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_conn(|conn| {
                let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {KEPT_ASK_IDS_SQL}"))?;
                let plan = stmt
                    .query_map([], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(plan, ["SCAN ask_kept_for_later"]);
                Ok(())
            })
            .unwrap();
    }
}
