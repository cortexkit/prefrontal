use std::collections::HashMap;

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

use crate::reviews::REVIEW_ASK_LINK;
use crate::{AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
mod tests;

pub(crate) const REPLIED: i64 = 1;
pub(crate) const CHANGED: i64 = 2;

// Review summary values also fingerprint the watch row, so a change can never
// be missed just because two writes happen to have the same timestamp.
pub(crate) const REVIEW_COUNTS: &str = "
    (SELECT count(*) FROM review_note n WHERE n.review_id=r.review_id AND n.state='open'),
    (SELECT count(*) FROM review_reply p WHERE p.review_id=r.review_id
        AND p.author_kind='agent' AND p.author_id=r.agent_id),
    (SELECT max(p.created_at_ms) FROM review_reply p WHERE p.review_id=r.review_id
        AND p.author_kind='agent' AND p.author_id=r.agent_id),
    (SELECT max(rr.created_at_ms) FROM review_round rr WHERE rr.review_id=r.review_id
        AND rr.sender_kind='agent' AND rr.sender_id=r.agent_id)";

pub(super) fn summaries_sql() -> String {
    // A filed review can infer its file only from the question's own attachments,
    // not from a photo or other evidence added in the answer or thread.
    format!(
        "WITH linked AS (
            SELECT ids.value AS ask, r.*, row_number() OVER (
                PARTITION BY ids.value ORDER BY r.created_at_ms DESC, r.review_id DESC) AS position
            FROM json_each(?1) ids CROSS JOIN review r ON {REVIEW_ASK_LINK}=ids.value
        )
        SELECT r.ask, r.review_id,
            COALESCE(json_extract(r.subject_json,'$.artifact'),
                (SELECT CASE WHEN count(*)=1 THEN min(x.artifact_id) END
                 FROM ask_requests a JOIN ask_artifact x USING(request_id)
                 JOIN artifact file ON file.artifact_id=x.artifact_id AND file.kind='file'
                 WHERE r.ask_request_id=a.request_id AND x.is_current=1
                   AND NOT EXISTS (SELECT 1 FROM json_each(a.answer_artifact_ids_json) p
                                   WHERE p.value=x.artifact_id)
                   AND NOT EXISTS (SELECT 1 FROM json_each(a.thread_json) t
                                   JOIN json_each(t.value,'$.artifactIds') p WHERE p.value=x.artifact_id))),
            json_extract(r.subject_json,'$.askRevision'), {REVIEW_COUNTS}
        FROM linked r WHERE r.position<=10 ORDER BY r.ask, r.position"
    )
}

pub(super) fn add_to_projections_in(
    conn: &Connection,
    ids: &str,
    projections: &mut [Value],
) -> rusqlite::Result<()> {
    let mut statement = conn.prepare_cached(&summaries_sql())?;
    let mut rows = statement.query([ids])?;
    let mut reviews: HashMap<String, Vec<Value>> = HashMap::new();
    while let Some(row) = rows.next()? {
        let mut review = json!({
            "id": row.get::<_, String>(1)?,
            "openNotes": row.get::<_, i64>(4)?,
            "agentReplies": row.get::<_, i64>(5)?,
        });
        if let Some(artifact) = row.get::<_, Option<String>>(2)? {
            review["artifact"] = json!(artifact);
        }
        for (index, key) in [
            (3, "askRevision"),
            (6, "lastAgentReplyAtMs"),
            (7, "lastRoundAtMs"),
        ] {
            if let Some(value) = row.get::<_, Option<i64>>(index)? {
                review[key] = json!(value);
            }
        }
        reviews.entry(row.get(0)?).or_default().push(review);
    }
    for projection in projections {
        if let Some(entries) = projection["requestID"]
            .as_str()
            .and_then(|id| reviews.remove(id))
        {
            projection["reviews"] = Value::Array(entries);
        }
    }
    Ok(())
}

const OPEN_ASK: &str = "a.answered_at IS NULL
    AND a.canceled_at IS NULL AND a.auto_proceeded_at IS NULL AND a.consumed_at IS NULL";

const MERGE_BURST: &str = "ON CONFLICT(request_id) DO UPDATE SET
    first_ms=COALESCE(ask_review_news.first_ms,excluded.first_ms),
    last_ms=max(COALESCE(ask_review_news.last_ms,excluded.last_ms),excluded.last_ms),
    pending_flags=ask_review_news.pending_flags|excluded.pending_flags,
    generation=ask_review_news.generation+1";

pub(crate) fn for_review_in(
    conn: &Connection,
    review: &str,
    party: &crate::reviews::ReviewParty,
    at: i64,
    flags: i64,
) -> rusqlite::Result<bool> {
    if party.kind != "agent" {
        return Ok(false);
    }
    let updated = conn
        .prepare_cached(&format!(
            "INSERT INTO ask_review_news(request_id,first_ms,last_ms,pending_flags,generation)
         SELECT a.request_id,?3,?3,?4,1 FROM review r
         JOIN ask_requests a ON a.request_id={REVIEW_ASK_LINK}
         WHERE r.review_id=?1 AND r.agent_id=?2 AND {OPEN_ASK} {MERGE_BURST}"
        ))?
        .execute(params![review, party.id, at, flags])?;
    Ok(updated != 0)
}

pub(crate) fn attachment_changed_in(conn: &Connection, ask: &str, at: i64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE ask_requests SET attachments_revised_at_ms=?2 WHERE request_id=?1",
        params![ask, at],
    )?;
    conn.prepare_cached(&format!(
        "INSERT INTO ask_review_news(request_id,first_ms,last_ms,pending_flags,generation)
         SELECT a.request_id,?2,?2,?3,1 FROM ask_requests a
         WHERE a.request_id=?1 AND {OPEN_ASK} {MERGE_BURST}"
    ))?
    .execute(params![ask, at, CHANGED])?;
    Ok(())
}

#[derive(Debug)]
pub struct PendingReviewNews {
    pub request_id: String,
    pub due_ms: i64,
    generation: i64,
    flags: i64,
}

impl PendingReviewNews {
    pub fn replied(&self) -> bool {
        self.flags & REPLIED != 0
    }

    pub fn changed(&self) -> bool {
        self.flags & CHANGED != 0
    }
}

const NOT_MOVING: &str = "NOT EXISTS (SELECT 1 FROM agent_move_freeze f
     JOIN agent_move_member m USING(cut_id)
     WHERE m.table_name='ask_requests' AND m.row_key=json_array(n.request_id))
   AND NOT EXISTS (SELECT 1 FROM agent_move_kept k
     WHERE k.table_name='ask_requests' AND k.row_key=json_array(n.request_id))";

impl AlfonsoCoreStore {
    pub fn next_ask_review_news(&self) -> Result<Option<PendingReviewNews>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT request_id,due_ms,generation,pending_flags FROM ask_review_news n
                 WHERE due_ms IS NOT NULL AND {NOT_MOVING} ORDER BY due_ms LIMIT 1"
            ))?
            .query_row([], |row| {
                Ok(PendingReviewNews {
                    request_id: row.get(0)?,
                    due_ms: row.get(1)?,
                    generation: row.get(2)?,
                    flags: row.get(3)?,
                })
            })
            .optional()
        })
    }

    pub fn ask_review_news_eligible(
        &self,
        news: &PendingReviewNews,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| eligible_in(conn, news, now))
    }

    /// Consume precisely the burst that was read before routing presence.
    /// If more news came in or the ask closed meanwhile, nothing is recorded.
    pub fn finish_ask_review_news(
        &self,
        news: &PendingReviewNews,
        now: i64,
        decision: Option<(&str, &str)>,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let eligible = eligible_in(&tx, news, now)?;
            let seq = if eligible {
                let Some((agent, deliver)) = decision else {
                    return Ok(None);
                };
                let seq = tx.query_row(
                    "UPDATE ask_review_news SET first_ms=NULL,last_ms=NULL,pending_flags=0,
                         notice_seq=notice_seq+1,notice_at_ms=?2,notice_deliver=?3,notice_flags=?4
                     WHERE request_id=?1 RETURNING notice_seq",
                    params![news.request_id, now, deliver, news.flags],
                    |row| row.get::<_, i64>(0),
                )?;
                crate::presence_delivery::record_ask_delivery_in(
                    &tx,
                    &news.request_id,
                    agent,
                    deliver,
                    now,
                )?;
                Some(seq)
            } else {
                tx.prepare_cached(&format!(
                    "UPDATE ask_review_news AS n SET first_ms=NULL,last_ms=NULL,pending_flags=0
                     WHERE request_id=?1 AND generation=?2 AND due_ms<=?3 AND {NOT_MOVING}"
                ))?
                .execute(params![news.request_id, news.generation, now])?;
                None
            };
            tx.commit_input()?;
            Ok(seq)
        })
    }

    pub fn ask_review_notice_can_push(&self, id: &str, seq: i64) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(&format!(
                "SELECT EXISTS(SELECT 1 FROM ask_review_news n JOIN ask_requests a USING(request_id)
                 WHERE n.request_id=?1 AND n.notice_seq=?2 AND n.notice_deliver='phone'
                   AND a.recipient_kind='user' AND {OPEN_ASK} AND {NOT_MOVING})"
            ))?
            .query_row(params![id, seq], |row| row.get(0))
        })
    }
}

fn eligible_in(conn: &Connection, news: &PendingReviewNews, now: i64) -> rusqlite::Result<bool> {
    conn.prepare_cached(&format!(
        "SELECT EXISTS(SELECT 1 FROM ask_review_news n JOIN ask_requests a USING(request_id)
         WHERE n.request_id=?1 AND n.generation=?2 AND n.due_ms<=?3
           AND a.recipient_kind='user' AND {OPEN_ASK} AND {NOT_MOVING}
           AND (a.urgency<>'low' OR a.blocking<>0)
           AND (n.pending_flags & {REPLIED}<>0 OR ?3>=a.asked_at+600000
             OR EXISTS(SELECT 1 FROM json_each(a.thread_json) t WHERE json_extract(t.value,'$.who')='user')
             OR EXISTS(SELECT 1 FROM review r WHERE {REVIEW_ASK_LINK}=a.request_id AND (
                 EXISTS(SELECT 1 FROM review_note x WHERE x.review_id=r.review_id AND x.author_kind='user')
                 OR EXISTS(SELECT 1 FROM review_reply x WHERE x.review_id=r.review_id AND x.author_kind='user')
                 OR EXISTS(SELECT 1 FROM review_event x WHERE x.review_id=r.review_id AND x.kind='state'
                            AND json_extract(x.body_json,'$.by.kind')='user')))))"
    ))?.query_row(params![news.request_id, news.generation, now], |row| row.get(0))
}
