//! Indexed, read-only conversation pages keyed only by stable agent identities.

use prefrontal_core::peer_messages::types::PeerMessageUrgency;
use rusqlite::{Connection, OptionalExtension};
use serde::Serialize;

use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerThreadMessage {
    pub id: String,
    pub from_agent_id: String,
    pub to_agent_id: String,
    pub body: String,
    pub urgency: PeerMessageUrgency,
    pub sent_at: i64,
    pub read: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_to_id: Option<String>,
}

pub enum PeerThreadAround {
    Messages {
        at_and_older: Vec<PeerThreadMessage>,
        newer: Vec<PeerThreadMessage>,
    },
    NotFound,
    OutsidePair,
}

#[derive(Clone, Copy)]
enum ThreadStart<'a> {
    Newest,
    Before(i64, &'a str),
    At(i64, &'a str),
    After(i64, &'a str),
}

impl AlfonsoCoreStore {
    pub fn peer_thread(
        &self,
        agent_a: &str,
        agent_b: &str,
        before: Option<(i64, &str)>,
        limit: usize,
    ) -> Result<Vec<PeerThreadMessage>, CoreStoreError> {
        let start = before.map_or(ThreadStart::Newest, |(at, id)| ThreadStart::Before(at, id));
        self.with_read(|conn| read_page(conn, agent_a, agent_b, start, limit))
    }

    /// Read the closest newer messages first so the caller can trim the page before reversing it.
    pub fn peer_thread_after(
        &self,
        agent_a: &str,
        agent_b: &str,
        after: (i64, &str),
        limit: usize,
    ) -> Result<Vec<PeerThreadMessage>, CoreStoreError> {
        let start = ThreadStart::After(after.0, after.1);
        self.with_read(|conn| read_page(conn, agent_a, agent_b, start, limit))
    }

    /// Read enough rows on both sides to fill the page even if one side runs out.
    pub fn peer_thread_around(
        &self,
        agent_a: &str,
        agent_b: &str,
        id: &str,
        limit: usize,
    ) -> Result<PeerThreadAround, CoreStoreError> {
        self.with_read(|conn| {
            let anchor = conn
                .prepare_cached(
                    "SELECT sender_agent_id, recipient_agent_id, created_at, discarded_at IS NOT NULL
                     FROM peer_messages WHERE id = ?1",
                )?
                .query_row([id], |row| {
                    Ok((
                        row.get::<_, Option<String>>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, bool>(3)?,
                    ))
                })
                .optional()?;
            let Some((from, to, at, discarded)) = anchor else {
                return Ok(PeerThreadAround::NotFound);
            };
            let pair = (from.as_deref(), to.as_deref());
            if pair != (Some(agent_a), Some(agent_b)) && pair != (Some(agent_b), Some(agent_a)) {
                return Ok(PeerThreadAround::OutsidePair);
            }
            if discarded {
                return Ok(PeerThreadAround::NotFound);
            }
            let at_and_older = read_page(conn, agent_a, agent_b, ThreadStart::At(at, id), limit + 1)?;
            let newer = read_page(conn, agent_a, agent_b, ThreadStart::After(at, id), limit)?;
            Ok(PeerThreadAround::Messages { at_and_older, newer })
        })
    }
}

fn read_page(
    conn: &Connection,
    agent_a: &str,
    agent_b: &str,
    start: ThreadStart<'_>,
    limit: usize,
) -> rusqlite::Result<Vec<PeerThreadMessage>> {
    let mut stmt = conn.prepare_cached(&thread_sql(start))?;
    let a_index = stmt.parameter_index(":a")?.unwrap();
    let b_index = stmt.parameter_index(":b")?.unwrap();
    let limit_index = stmt.parameter_index(":limit")?.unwrap();
    stmt.raw_bind_parameter(a_index, agent_a)?;
    stmt.raw_bind_parameter(b_index, agent_b)?;
    stmt.raw_bind_parameter(limit_index, limit as i64)?;
    if let ThreadStart::Before(at, id) | ThreadStart::At(at, id) | ThreadStart::After(at, id) =
        start
    {
        let at_index = stmt.parameter_index(":at")?.unwrap();
        let id_index = stmt.parameter_index(":id")?.unwrap();
        stmt.raw_bind_parameter(at_index, at)?;
        stmt.raw_bind_parameter(id_index, id)?;
    }
    let mut rows = stmt.raw_query();
    let mut messages = Vec::new();
    while let Some(row) = rows.next()? {
        let read_at: Option<i64> = row.get(5)?;
        messages.push(PeerThreadMessage {
            id: row.get(0)?,
            from_agent_id: row.get(1)?,
            to_agent_id: row.get(2)?,
            body: row.get(3)?,
            sent_at: row.get(4)?,
            read: read_at.is_some(),
            read_at,
            reply_to_id: row.get(6)?,
            urgency: PeerMessageUrgency::normalize(row.get::<_, Option<String>>(7)?.as_deref()),
        });
    }
    Ok(messages)
}

fn thread_sql(start: ThreadStart<'_>) -> String {
    // Separate ordered index seeks let SQLite merge the directions without
    // sorting the whole conversation. Self-threads need only one direction.
    let boundary = match start {
        ThreadStart::Newest => "",
        ThreadStart::Before(..) => "AND (created_at, id) < (:at, :id)",
        ThreadStart::At(..) => "AND (created_at, id) <= (:at, :id)",
        ThreadStart::After(..) => "AND (created_at, id) > (:at, :id)",
    };
    let order = if matches!(start, ThreadStart::After(..)) {
        "ASC"
    } else {
        "DESC"
    };
    format!(
            "SELECT id, sender_agent_id, recipient_agent_id, body, created_at, read_at, reply_to_pmid, urgency
             FROM peer_messages
              WHERE sender_agent_id = +:a AND recipient_agent_id = +:b
               AND discarded_at IS NULL {boundary}
             UNION ALL
             SELECT id, sender_agent_id, recipient_agent_id, body, created_at, read_at, reply_to_pmid, urgency
             FROM peer_messages
              WHERE sender_agent_id = +:b AND recipient_agent_id = +:a
               AND :a <> :b AND discarded_at IS NULL {boundary}
             ORDER BY created_at {order}, id {order} LIMIT +:limit"
    )
}

#[cfg(test)]
pub(crate) fn cached_page_variants() -> [String; 4] {
    [
        ThreadStart::Newest,
        ThreadStart::Before(0, "anchor"),
        ThreadStart::At(0, "anchor"),
        ThreadStart::After(0, "anchor"),
    ]
    .map(thread_sql)
}

/// Synthetic retained, discarded, unrelated and legacy rows for serving tests.
#[cfg(any(test, feature = "test-support"))]
pub fn seed_fixture(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    store.with_conn(|conn| {
        for (id, from, to, at, read_at, discarded_at, reply_to) in [
            (
                "pm_01",
                Some("agent_a"),
                Some("agent_b"),
                1000,
                None,
                None,
                None,
            ),
            (
                "pm_02",
                Some("agent_b"),
                Some("agent_a"),
                2000,
                Some(2050),
                None,
                None,
            ),
            (
                "pm_03",
                Some("agent_a"),
                Some("agent_b"),
                2000,
                Some(2100),
                None,
                Some("pm_02"),
            ),
            (
                "pm_04",
                Some("agent_b"),
                Some("agent_a"),
                2000,
                None,
                None,
                None,
            ),
            (
                "pm_05",
                Some("agent_a"),
                Some("agent_b"),
                2000,
                None,
                None,
                None,
            ),
            (
                "pm_06",
                Some("agent_b"),
                Some("agent_a"),
                2200,
                None,
                None,
                None,
            ),
            (
                "pm_07",
                Some("agent_a"),
                Some("agent_b"),
                2300,
                None,
                None,
                None,
            ),
            (
                "pm_discarded",
                Some("agent_a"),
                Some("agent_b"),
                3000,
                None,
                Some(3100),
                None,
            ),
            (
                "pm_foreign",
                Some("agent_a"),
                Some("agent_c"),
                4000,
                None,
                None,
                None,
            ),
            (
                "pm_legacy_sender",
                None,
                Some("agent_b"),
                5000,
                None,
                None,
                None,
            ),
            (
                "pm_legacy_recipient",
                Some("agent_a"),
                None,
                6000,
                None,
                None,
                None,
            ),
            ("pm_legacy_both", None, None, 7000, None, None, None),
            (
                "pm_self",
                Some("agent_a"),
                Some("agent_a"),
                8000,
                None,
                None,
                None,
            ),
        ] {
            let body = match id {
                "pm_01" => "Robin, the trail map is on the table.",
                "pm_02" => "Wren, the north bridge is closed.",
                "pm_03" => "I marked the detour on the map, Robin.",
                "pm_04" => "Thanks, Wren. I will take the south path.",
                "pm_05" => "Take the path by the lake.",
                "pm_06" => "I made it to the trailhead.",
                "pm_07" => "Great, see you at the picnic table.",
                _ => id,
            };
            conn.execute(
                "INSERT INTO peer_messages (
                   id, from_name, to_name, from_session_id, to_session_id,
                   sender_agent_id, recipient_agent_id, body, created_at, read_at,
                   discarded_at, reply_to_pmid, recipient_origin_dir, recipient_project_id,
                   recipient_project_id_provisional
                  ) VALUES (?1, 'A', 'B', 'ses_a', 'ses_b', ?2, ?3, ?8, ?4, ?5, ?6, ?7,
                           '/thread-fixture', 'project-thread-fixture', 0)",
                rusqlite::params![id, from, to, at, read_at, discarded_at, reply_to, body],
            )?;
        }
        conn.execute(
            "UPDATE peer_messages SET urgency = 'high' WHERE id = 'pm_03'",
            [],
        )?;
        conn.execute(
            "UPDATE peer_messages SET urgency = 'low' WHERE id = 'pm_02'",
            [],
        )?;
        for n in 0..205 {
            conn.execute(
                "INSERT INTO peer_messages (id, from_name, to_name, sender_agent_id,
                   recipient_agent_id, body, created_at)
                 VALUES (?1, 'A', 'B', 'agent_many_a', 'agent_many_b', 'bounded page', 9000)",
                [format!("pm_many_{n:03}")],
            )?;
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
        let dir = crate::ScratchDir::new("peer-thread");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "peer-thread",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        seed_fixture(&store).unwrap();
        (dir, store)
    }

    #[test]
    fn ordering_both_directions_discarded_and_legacy_rows() {
        let (_dir, store) = fixture();
        let rows = store.peer_thread("agent_a", "agent_b", None, 50).unwrap();
        assert_eq!(
            rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["pm_07", "pm_06", "pm_05", "pm_04", "pm_03", "pm_02", "pm_01"]
        );
        assert_eq!(
            (&*rows[3].from_agent_id, &*rows[3].to_agent_id),
            ("agent_b", "agent_a")
        );
        assert_eq!(
            (&*rows[4].from_agent_id, &*rows[4].to_agent_id),
            ("agent_a", "agent_b")
        );
        assert!(!rows[3].read);
        assert!(rows[4].read);
        assert_eq!(rows[4].read_at, Some(2100));
        assert_eq!(rows[4].reply_to_id.as_deref(), Some("pm_02"));
        assert_eq!(rows[4].body, "I marked the detour on the map, Robin.");
        assert_eq!(rows[4].sent_at, 2000);
        let reversed = store.peer_thread("agent_b", "agent_a", None, 50).unwrap();
        assert_eq!(
            serde_json::to_value(rows).unwrap(),
            serde_json::to_value(reversed).unwrap()
        );
        assert!(store
            .peer_thread("agent_b", "agent_c", None, 50)
            .unwrap()
            .is_empty());
        assert_eq!(
            store
                .peer_thread("agent_a", "agent_a", None, 50)
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn keyset_pages_split_equal_timestamps_without_gaps_or_duplicates() {
        let (_dir, store) = fixture();
        let first = store.peer_thread("agent_a", "agent_b", None, 5).unwrap();
        assert_eq!(
            first.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["pm_07", "pm_06", "pm_05", "pm_04", "pm_03"]
        );
        let second = store
            .peer_thread("agent_a", "agent_b", Some((2000, "pm_03")), 2)
            .unwrap();
        assert_eq!(
            second.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["pm_02", "pm_01"]
        );
        assert!(store
            .peer_thread("agent_a", "agent_b", Some((1000, "pm_01")), 2)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn query_plan_seeks_pair_and_cursor_without_history_sort() {
        let (_dir, store) = fixture();
        // A store starts with the older index until the build after startup.
        assert_ordered_seeks(&store, "peer_messages_thread_idx");
        store.prepare_deferred_migration_indexes().unwrap();
        assert_ordered_seeks(&store, "peer_messages_pair_idx");
        store
            .with_read(|conn| {
                assert!(!crate::startup_indexes::index_present(
                    conn,
                    "peer_messages_thread_idx"
                )?);
                Ok(())
            })
            .unwrap();
    }

    fn assert_ordered_seeks(store: &AlfonsoCoreStore, index: &str) {
        store
            .with_read(|conn| {
                for start in [
                    ThreadStart::Newest,
                    ThreadStart::Before(0, ""),
                    ThreadStart::At(0, ""),
                    ThreadStart::After(0, ""),
                ] {
                    let sql = format!("EXPLAIN QUERY PLAN {}", thread_sql(start));
                    let mut stmt = conn.prepare(&sql)?;
                    let mut rows = stmt.raw_query();
                    let mut plans = Vec::new();
                    while let Some(row) = rows.next()? {
                        plans.push(row.get::<_, String>(3)?);
                    }
                    let plan = plans.join("\n");
                    assert_eq!(
                        plan.matches(&format!("SEARCH peer_messages USING INDEX {index}"))
                            .count(),
                        2,
                        "{plan}"
                    );
                    assert!(!plan.contains("SCAN peer_messages"), "{plan}");
                    assert!(!plan.contains("TEMP B-TREE"), "{plan}");
                    let seek = match start {
                        ThreadStart::Newest => None,
                        ThreadStart::Before(..) | ThreadStart::At(..) => Some("(created_at,id)<"),
                        ThreadStart::After(..) => Some("(created_at,id)>"),
                    };
                    if let Some(seek) = seek {
                        assert_eq!(plan.matches(seek).count(), 2, "{plan}");
                    }
                }
                Ok(())
            })
            .unwrap();
    }
}
