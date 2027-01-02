//! Evidence of finished reviews. One review can hold tens of megabytes, and SQLite walks and
//! overwrites every page of a deleted text, so each commit removes only a part of it.

use std::collections::{BTreeMap, BTreeSet};

use super::*;

/// The most text that one commit removes, unless a single entry holds more.
const STEP_BYTES: i64 = 2 * 1024 * 1024;
const STEP_ROWS: usize = 64;

// octet_length() answers from the row's header, without the text's own pages.
pub(super) const ROWS_SQL: &str =
    "SELECT unit_id,superseded_by,octet_length(unit_json) FROM consult_evidence
      WHERE consult_id=?1 ORDER BY unit_seq";
/// What deleting these entries walks through. CAST makes SQLite read a text to its end.
pub(super) const READ_AHEAD_SQL: &str =
    "SELECT length(CAST(e.unit_json AS BLOB)),e.producer_key,e.source_fingerprint
       FROM json_each(?2) j CROSS JOIN consult_evidence e ON e.consult_id=?1 AND e.unit_id=j.value";

struct Entry {
    id: String,
    superseded_by: Option<String>,
    bytes: i64,
}

/// An entry names the one that replaced it, so it has to go before that one or with it.
/// Entries that name each other in a circle stay together in the last step.
fn steps(entries: Vec<Entry>) -> Vec<Vec<String>> {
    let mut referrers: BTreeMap<String, usize> = BTreeMap::new();
    for entry in &entries {
        if let Some(next) = &entry.superseded_by {
            *referrers.entry(next.clone()).or_default() += 1;
        }
    }
    let mut left: BTreeMap<String, Entry> = BTreeMap::new();
    let mut ready = Vec::new();
    for entry in entries {
        if !referrers.contains_key(&entry.id) {
            ready.push(entry);
        } else {
            left.insert(entry.id.clone(), entry);
        }
    }
    let mut steps = vec![Vec::new()];
    let mut bytes = 0;
    while let Some(entry) = ready.pop() {
        let step = steps.last().expect("there is always a step");
        if !step.is_empty() && (step.len() >= STEP_ROWS || bytes + entry.bytes > STEP_BYTES) {
            steps.push(Vec::new());
            bytes = 0;
        }
        bytes += entry.bytes;
        if let Some(next) = &entry.superseded_by {
            let waiting = referrers.get_mut(next).expect("counted above");
            *waiting -= 1;
            if *waiting == 0 {
                ready.extend(left.remove(next));
            }
        }
        steps
            .last_mut()
            .expect("there is always a step")
            .push(entry.id);
    }
    if !left.is_empty() {
        steps.push(left.into_keys().collect());
    }
    steps.retain(|step| !step.is_empty());
    debug_assert_eq!(
        steps.iter().flatten().collect::<BTreeSet<_>>().len(),
        steps.iter().map(Vec::len).sum::<usize>()
    );
    steps
}

impl AlfonsoCoreStore {
    pub(super) fn delete_consult_evidence(
        &self,
        consult_id: &str,
        cutoff: i64,
    ) -> Result<usize, CoreStoreError> {
        let entries = self.with_read(|conn| {
            conn.prepare(ROWS_SQL)?
                .query_map([consult_id], |row| {
                    Ok(Entry {
                        id: row.get(0)?,
                        superseded_by: row.get(1)?,
                        bytes: row.get(2)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let delete = format!(
            "DELETE FROM consult_evidence WHERE consult_id=?2
               AND unit_id IN (SELECT value FROM json_each(?3)) AND EXISTS (
                 SELECT 1 FROM (SELECT ?2 AS consult_id) x {} WHERE {})",
            proof_join("consult_id"),
            proof_eligibility("consult_id")
        );
        let mut deleted = 0;
        for step in steps(entries) {
            let ids = serde_json::json!(step).to_string();
            // The pages come from the disk here, and not while the writer waits for them.
            self.with_read(|conn| {
                let mut statement = conn.prepare(READ_AHEAD_SQL)?;
                let mut rows = statement.query(params![consult_id, ids])?;
                while rows.next()?.is_some() {}
                Ok(())
            })?;
            let count = self.with_conn(|conn| {
                let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                let count = tx.execute(&delete, params![cutoff, consult_id, ids])?;
                tx.commit()?;
                Ok(count)
            })?;
            if count == 0 {
                // The review was taken up again meanwhile.
                break;
            }
            deleted += count;
        }
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, superseded_by: Option<&str>, bytes: i64) -> Entry {
        Entry {
            id: id.into(),
            superseded_by: superseded_by.map(str::to_owned),
            bytes,
        }
    }

    #[test]
    fn a_replaced_entry_never_outlives_the_one_that_replaced_it() {
        let entries = vec![
            entry("a", Some("b"), STEP_BYTES),
            entry("b", Some("d"), STEP_BYTES),
            entry("c", Some("d"), STEP_BYTES),
            entry("d", None, STEP_BYTES),
            entry("round-1", Some("round-2"), 1),
            entry("round-2", Some("round-1"), 1),
        ];
        let steps = steps(entries);
        let at = |id: &str| {
            steps
                .iter()
                .position(|step| step.iter().any(|row| row == id))
        };
        assert_eq!(steps.len(), 5, "{steps:?}");
        for (old, new) in [("a", "b"), ("b", "d"), ("c", "d")] {
            assert!(at(old) < at(new), "{steps:?}");
        }
        assert_eq!(at("round-1"), at("round-2"));
    }

    #[test]
    fn a_step_holds_a_bounded_amount_but_at_least_one_entry() {
        let small = (0..200).map(|n| entry(&n.to_string(), None, 10)).collect();
        assert!(steps(small).iter().all(|step| step.len() <= STEP_ROWS));
        let large = (0..3)
            .map(|n| entry(&n.to_string(), None, 9 * STEP_BYTES))
            .collect();
        assert_eq!(steps(large).len(), 3);
    }
}
