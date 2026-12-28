use super::{
    add_ask_extras_to_projection, ask_reminder_state_conn, hire_decision, json_err, keep_for_later,
    lineage, response_photos,
};
use prefrontal_core::ask::types::{AskRecipientKind, AskRequest};
use rusqlite::{Connection, OptionalExtension};

#[cfg(test)]
mod receipt_tests;

// Look up inbox receipts by question key and legacy receipts by the ask's parent session;
// unrelated inbox and effect history cannot prove delivery for this ask.
const NOTICE_DELIVERY_SQL: &str = "SELECT MIN(delivered_at) FROM (
 SELECT i.terminal_at_ms AS delivered_at FROM inbox_item i INDEXED BY inbox_item_source_key
  CROSS JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
  WHERE i.family IN ('ask_wake','parent_question_reminder') AND i.state='landed'
    AND i.landing_kind='body' AND a.sending_at_ms IS NOT NULL
    AND json_extract(i.source_json,'$.key')=?1
    AND json_extract(i.source_json,'$.framing_key')=?3
    AND json_extract(a.address_json,'$.session')=?2
    AND ?4<>'' AND instr(json_extract(i.notice_json,'$.content.text'),?4)>0
  UNION ALL SELECT e.settled_at AS delivered_at FROM effect_intent e INDEXED BY effect_intent_target_type_status_idx
  WHERE e.status='completed' AND e.target_session=?2
    AND EXISTS(SELECT 1 FROM json_each(CASE WHEN json_valid(e.payload_json) THEN e.payload_json ELSE '{}' END,
        '$.ask_reminder.asks') named WHERE json_extract(named.value,'$.ask_id')=?1
        AND json_extract(named.value,'$.framing_key')=?3))";

/// The served ask record (`ask_wire_projection`) read on `conn`, so a caller
/// already inside a read snapshot gets the same bytes in that snapshot.
/// An ask filed by a worker rather than by a head: a managed task, a worker
/// session, or a session bound to a worker scope. `head_agent_id` places both
/// kinds under a head, so this is how they are told apart. The ask table must
/// be aliased `a`.
pub(crate) const WORKER_ASK_SQL: &str = "(a.task_id IS NOT NULL
    OR EXISTS(SELECT 1 FROM manager_task t WHERE t.session_id IN (a.asker_session_id,
        CASE WHEN substr(a.asker_session_id,1,8)='alfonso:' THEN substr(a.asker_session_id,9) END))
    OR EXISTS(SELECT 1 FROM manager_task t WHERE t.background_task_id=a.asker_session_id)
    OR EXISTS(SELECT 1 FROM session_scope s WHERE s.kind='worker'
        AND (s.bound_session=a.asker_session_id OR s.scope_ref=a.asker_session_id)))";

pub(crate) fn ask_wire_projection_in(
    conn: &Connection,
    request: &AskRequest,
    include_hire_change_titles: bool,
) -> rusqlite::Result<serde_json::Value> {
    Ok(ask_wire_projections_in(
        conn,
        std::slice::from_ref(request),
        include_hire_change_titles,
    )?
    .remove(0))
}

/// Fetch delivery and answer-photo capabilities together for the whole list.
/// Lists must not issue a capability query for each ask they project.
pub(crate) fn ask_wire_projections_in(
    conn: &Connection,
    requests: &[AskRequest],
    include_hire_change_titles: bool,
) -> rusqlite::Result<Vec<serde_json::Value>> {
    if requests.is_empty() {
        return Ok(Vec::new());
    }
    let ids = serde_json::to_string(
        &requests
            .iter()
            .map(|ask| &ask.request_id)
            .collect::<Vec<_>>(),
    )
    .map_err(json_err)?;
    let mut statement = conn.prepare_cached(&format!(
        "SELECT request_id, deliver, {} FROM ask_requests \
         WHERE request_id IN (SELECT value FROM json_each(?1))",
        response_photos::supports_answer_photos_sql("ask_requests.request_id")
    ))?;
    let metadata = statement
        .query_map([ids.as_str()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                (row.get::<_, Option<String>>(1)?, row.get::<_, bool>(2)?),
            ))
        })?
        .collect::<rusqlite::Result<std::collections::HashMap<_, _>>>()?;
    let mut projections = requests
        .iter()
        .map(|request| {
            let (deliver, answer_photos) = metadata
                .get(&request.request_id)
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            ask_wire_projection_with_metadata_in(conn, request, deliver.clone(), *answer_photos)
        })
        .collect::<rusqlite::Result<Vec<_>>>()?;
    lineage::add_to_projections_in(conn, &ids, &mut projections)?;
    keep_for_later::add_to_projections_in(conn, &ids, &mut projections)?;
    let mut proposals = hire_decision::wire_proposals(conn, requests, include_hire_change_titles)?;
    for (request, projection) in requests.iter().zip(&mut projections) {
        if let Some(proposal) = proposals.remove(&request.request_id) {
            projection["hireDecision"] = proposal.decision;
            if let Some(words) = proposal.words {
                projection["words"] = serde_json::to_value(words).map_err(json_err)?;
            }
        }
    }
    Ok(projections)
}

fn ask_wire_projection_with_metadata_in(
    conn: &Connection,
    request: &AskRequest,
    deliver: Option<String>,
    answer_photos: bool,
) -> rusqlite::Result<serde_json::Value> {
    let mut projection = serde_json::to_value(request).map_err(json_err)?;
    projection["answerPhotos"] = serde_json::json!(answer_photos);
    if let Some(deliver) = deliver.filter(|_| request.recipient_kind == AskRecipientKind::User) {
        projection["deliver"] = serde_json::json!(deliver);
    }
    add_ask_extras_to_projection(conn, request, &mut projection)?;
    let (source, owner_seen): (Option<String>, Option<i64>) = conn
        .prepare_cached(
            "SELECT answer_source,
                CASE WHEN owner_seen_at_ms >= COALESCE(updated_at,asked_at) THEN owner_seen_at_ms END
         FROM ask_requests WHERE request_id=?1",
        )?
        .query_row([&request.request_id], |row| Ok((row.get(0)?, row.get(1)?)))?;
    if let Some(source) = source {
        projection["answerSource"] = serde_json::json!(source);
    }
    if let Some(owner_seen) = owner_seen {
        projection["ownerSeenAtMs"] = serde_json::json!(owner_seen);
    }
    let attribution: Option<(Option<String>, Option<String>, bool)> = conn
        .prepare_cached(
            &format!(
                "SELECT head_agent_id, asker_agent_id, {WORKER_ASK_SQL} FROM ask_requests a WHERE request_id=?1"
            ),
        )?
        .query_row([&request.request_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .optional()?;
    if let Some((head, asker, worker_ask)) = attribution {
        // Only a worker's ask names its lead (ask-head-agent-v1.2): the apps
        // read a present headAgentId as "one of <head>'s workers asks". A
        // head's own ask keeps the stored placement for prefrontal's own
        // notices but leaves it off the wire.
        if let Some(head) = head.filter(|_| worker_ask) {
            projection["headAgentId"] = serde_json::json!(head);
        }
        if let Some(asker) = asker {
            projection["askerAgentID"] = serde_json::json!(asker);
        }
    }
    if request.recipient_kind == AskRecipientKind::Supervisor {
        let recipient: Option<String> = conn.query_row(
            "SELECT supervisor_agent_id FROM ask_requests WHERE request_id=?1",
            [&request.request_id],
            |row| row.get(0),
        )?;
        projection["recipientAgentID"] = serde_json::json!(recipient);
    }
    // A review-request ask names the review it was filed with.
    if let Some(review) = crate::reviews::review_id_for_ask(conn, &request.request_id)? {
        projection["review"] = serde_json::json!(review);
    }
    if let Some(parent) = request.parent_session_id.as_deref() {
        let revision =
            ask_reminder_state_conn(conn, &request.request_id)?.map_or(1, |state| state.revision);
        let framing = crate::effects::ask_reminder_framing_key(request, revision);
        // Delivery is on ask_requests.delivered_at; noticeDeliveredAtMs also counts an addressee
        // read. Earliest proof for the current version (framing key), at the send's frozen
        // address (the runner may host the head elsewhere), carrying the whole question.
        let delivered: Option<i64> = conn.prepare_cached(NOTICE_DELIVERY_SQL)?.query_row(
            rusqlite::params![request.request_id, parent, framing, request.question],
            |row| row.get(0),
        )?;
        if let Some(seen) = delivered.into_iter().chain(owner_seen).min() {
            projection["noticeDeliveredAtMs"] = serde_json::json!(seen);
        }
    }
    Ok(projection)
}
