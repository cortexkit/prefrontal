use rusqlite::{params, Connection, Transaction};

// Hub repair replays notices under their original keys. The receipts that
// prevent duplicate wakes reference their inbox items.
const FINISHED_NON_ROOM: &str = "state IN ('landed','retired','delivered_remote')
    AND family NOT IN ('room_post','room_lifecycle')";

pub(super) const CANDIDATE_INDEX: &str = "inbox_item_finished_non_room";

pub(super) fn create_candidate_index_sql() -> String {
    format!(
        "CREATE INDEX IF NOT EXISTS {CANDIDATE_INDEX} ON inbox_item(terminal_at_ms)
         WHERE terminal_at_ms IS NOT NULL AND {FINISHED_NON_ROOM}"
    )
}

const ITEM_UNPINNED: &str = include_str!("item_unpinned.sql");

// Every way an item names an attempt: its own two pointers and the reverse
// member/notice links. Use the same relation for the open-attempt fence and GC.
const ITEM_ATTEMPTS: &str = "SELECT i.attempt_id WHERE i.attempt_id IS NOT NULL
    UNION SELECT i.notice_attempt_id WHERE i.notice_attempt_id IS NOT NULL
    UNION SELECT m.attempt_id FROM inbox_attempt_member m WHERE m.item_id=i.item_id
    UNION SELECT n.attempt_id FROM inbox_attempt_notice n WHERE n.item_id=i.item_id";

fn unpinned() -> String {
    format!(
        "({ITEM_UNPINNED}) AND NOT EXISTS (
           SELECT 1 FROM inbox_attempt a WHERE a.attempt_id IN ({ITEM_ATTEMPTS})
             AND (a.phase NOT IN ('settled','abandoned') OR EXISTS (
               SELECT 1 FROM effect_intent e WHERE e.effect_id IN (a.attempt_id,a.effect_id)
                 AND e.status NOT IN ('completed','terminal','superseded','not_sent'))))"
    )
}

pub(crate) fn candidate_sql(indexed: bool) -> String {
    // Until the partial index is built, filter in the projection so even a
    // page of room history takes at most PAGE visits to the old index.
    let (index, filter) = if indexed {
        (CANDIDATE_INDEX, format!(" AND {FINISHED_NON_ROOM}"))
    } else {
        ("inbox_item_terminal", String::new())
    };
    // The equal-clock branch seeks both the index key and its implicit rowid.
    // A tuple comparison alone seeks only the clock and rereads the skipped ties.
    let unpinned = unpinned();
    format!(
        "WITH page AS MATERIALIZED (
           SELECT terminal_at_ms,insert_seq FROM inbox_item INDEXED BY {index}
           WHERE terminal_at_ms=+?2 AND terminal_at_ms<?1 AND insert_seq>?3{filter}
           UNION ALL
           SELECT terminal_at_ms,insert_seq FROM inbox_item INDEXED BY {index}
           WHERE terminal_at_ms>?2 AND terminal_at_ms<?1{filter}
           ORDER BY terminal_at_ms,insert_seq LIMIT +?4
         )
         SELECT page.terminal_at_ms,page.insert_seq,i.item_id,
           CASE WHEN {FINISHED_NON_ROOM} THEN ({unpinned}) ELSE 0 END
         FROM page CROSS JOIN inbox_item i ON i.insert_seq=page.insert_seq
         ORDER BY page.terminal_at_ms,page.insert_seq"
    )
}

const DELETE_ORPHAN_ATTEMPT: &str = "DELETE FROM inbox_attempt AS a
    WHERE a.attempt_id=?1 AND a.phase IN ('settled','abandoned')
      AND NOT EXISTS (SELECT 1 FROM inbox_item WHERE attempt_id=a.attempt_id)
      AND NOT EXISTS (SELECT 1 FROM inbox_item WHERE notice_attempt_id=a.attempt_id)
      AND NOT EXISTS (SELECT 1 FROM inbox_attempt_member WHERE attempt_id=a.attempt_id)
      AND NOT EXISTS (SELECT 1 FROM inbox_attempt_notice WHERE attempt_id=a.attempt_id)
      AND NOT EXISTS (SELECT 1 FROM inbox_fold_post WHERE attempt_id=a.attempt_id)
      AND NOT EXISTS (SELECT 1 FROM inbox_release WHERE attempt_id=a.attempt_id)
      AND NOT EXISTS (SELECT 1 FROM effect_intent e WHERE e.effect_id IN (a.attempt_id,a.effect_id)
          AND e.status NOT IN ('completed','terminal','superseded','not_sent'))";

fn linked_attempts(conn: &Connection, id: &str) -> rusqlite::Result<Vec<String>> {
    conn.prepare_cached(&format!(
        "SELECT a.attempt_id FROM inbox_item i JOIN inbox_attempt a
            ON a.attempt_id IN ({ITEM_ATTEMPTS}) WHERE i.item_id=?1"
    ))?
    .query_map([id], |row| row.get(0))?
    .collect()
}

fn linked_closed_releases(conn: &Connection, id: &str) -> rusqlite::Result<Vec<String>> {
    conn.prepare_cached(
        "SELECT m.release_id FROM inbox_release_member m JOIN inbox_release r USING(release_id)
         WHERE m.item_id=?1 AND r.state='closed'",
    )?
    .query_map([id], |row| row.get(0))?
    .collect()
}

pub(super) const DETACH_RELEASE_ATTEMPTS: &str =
    "UPDATE inbox_attempt INDEXED BY inbox_attempt_release
    SET release_id=NULL
    WHERE release_id=?2 AND target_kind='head' AND target_id=?1 AND phase IN ('settled','abandoned')
    RETURNING attempt_id";
pub(super) const DELETE_RELEASE: &str = "DELETE FROM inbox_release WHERE release_id=?1";

fn delete_empty_release(
    tx: &Transaction<'_>,
    release: &str,
    attempts: &mut Vec<String>,
) -> rusqlite::Result<()> {
    use rusqlite::OptionalExtension;

    let Some((head, closing_attempt)) = tx
        .prepare_cached(
            "SELECT r.agent_id,r.attempt_id FROM inbox_release r
             WHERE r.release_id=?1 AND r.state='closed'
               AND NOT EXISTS (SELECT 1 FROM inbox_release_member WHERE release_id=?1)
               AND NOT EXISTS (SELECT 1 FROM inbox_attempt a
                               WHERE a.target_kind='head' AND a.target_id=r.agent_id
                                 AND a.phase IN ('claimed','ready','sending')
                                 AND a.release_id=r.release_id)",
        )?
        .query_row([release], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })
        .optional()?
    else {
        return Ok(());
    };

    // Both sides hold a foreign key. Detach the terminal attempts first, then
    // drop the release so the ordinary orphan check can reclaim its attempts.
    // A retry can leave more than one attempt pointing back to this release.
    let mut detach = tx.prepare_cached(DETACH_RELEASE_ATTEMPTS)?;
    attempts.extend(
        detach
            .query_map(params![head, release], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?,
    );
    tx.prepare_cached(DELETE_RELEASE)?.execute([release])?;
    attempts.extend(closing_attempt);
    Ok(())
}

pub(super) fn warm(conn: &Connection, id: &str) -> rusqlite::Result<()> {
    let mut keys = conn.prepare_cached(include_str!("item_warm.sql"))?;
    let mut rows = keys.query([id])?;
    while rows.next()?.is_some() {}
    let mut attempt = conn.prepare_cached(
        "SELECT length(CAST(bytes AS TEXT)), length(CAST(wire_request_json AS BLOB))
           FROM inbox_attempt WHERE attempt_id=?1",
    )?;
    for id in linked_attempts(conn, id)? {
        let mut rows = attempt.query([id])?;
        rows.next()?;
    }
    Ok(())
}

pub(super) fn delete(tx: &Transaction<'_>, id: &str, cutoff: i64) -> rusqlite::Result<usize> {
    let unpinned = unpinned();
    let eligible: bool = tx
        .prepare_cached(&format!(
            "SELECT EXISTS (SELECT 1 FROM inbox_item i
             WHERE i.item_id=?1 AND i.terminal_at_ms<?2 AND {FINISHED_NON_ROOM} AND {unpinned})"
        ))?
        .query_row(params![id, cutoff], |row| row.get(0))?;
    if !eligible {
        return Ok(0);
    }
    let mut attempts = linked_attempts(tx, id)?;
    let releases = linked_closed_releases(tx, id)?;
    // Startup adopts undelivered peer messages without an inbox item. Make
    // their expiry final before deleting the link that prevents re-adoption.
    tx.prepare_cached(
        "UPDATE peer_messages AS p
         SET discarded_at=(SELECT terminal_at_ms FROM inbox_item WHERE item_id=?1)
         WHERE (p.id,p.recipient_agent_id) IN (
            SELECT m.message_id,m.recipient_agent_id FROM inbox_peer_message m
            JOIN inbox_item i USING(item_id)
            WHERE m.item_id=?1 AND i.retired_reason='expired')
           AND p.delivered_at IS NULL AND p.discarded_at IS NULL AND p.read_at IS NULL
           AND NOT EXISTS (SELECT 1 FROM wake_fire f WHERE f.agent_id=p.recipient_agent_id
               AND f.source_kind='peer_message' AND f.input_key=p.id
               AND (f.delivered_at IS NOT NULL OR f.acked_at IS NOT NULL))",
    )?
    .execute([id])?;
    for sql in [
        "DELETE FROM inbox_receipt WHERE item_id=?1",
        "DELETE FROM inbox_attempt_member WHERE item_id=?1",
        "DELETE FROM inbox_attempt_notice WHERE item_id=?1",
        "DELETE FROM inbox_release_member WHERE item_id=?1",
        "DELETE FROM inbox_claim_block WHERE item_id=?1",
        "DELETE FROM inbox_target_refusal WHERE item_id=?1",
    ] {
        tx.prepare_cached(sql)?.execute([id])?;
    }
    let removed = tx
        .prepare_cached("DELETE FROM inbox_item WHERE item_id=?1")?
        .execute([id])?;
    if !releases.is_empty() {
        for release in releases {
            delete_empty_release(tx, &release, &mut attempts)?;
        }
        attempts.sort_unstable();
        attempts.dedup();
    }
    let mut delete_attempt = tx.prepare_cached(DELETE_ORPHAN_ATTEMPT)?;
    for attempt in attempts {
        delete_attempt.execute([attempt])?;
    }
    Ok(removed)
}
