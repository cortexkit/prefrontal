use std::collections::HashMap;

use super::{
    add_loaded_ask_extras, extras_from_row, hire_decision, json_err, keep_for_later, lineage,
    newest_ask_artifact_pointers, response_photos, review_news, AskArtifactPointer, AskForm,
    WireExtras,
};
use prefrontal_core::ask::types::{AskRecipientKind, AskRequest};
use rusqlite::{Connection, Row};

#[cfg(test)]
mod batch_tests;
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

fn metadata_sql() -> String {
    // An ask without a head cannot expose headAgentId. Skip the worker
    // attribution probes in that case, including on receipt-only refreshes.
    format!(
        "SELECT a.request_id, deliver, {} AS answer_photos,
        attachments_json, thread_json, resolution_at, resolution, revision, updated_at,
        revisions_json, answered_revision, revision_deliver_revision, revision_deliver,
        answer_artifact_ids_json, form_title, form_round, form_rounds_json,
        answer_source, CASE WHEN owner_seen_at_ms >= COALESCE(updated_at,asked_at)
                           THEN owner_seen_at_ms END AS owner_seen,
        CASE WHEN head_agent_id IS NULL THEN NULL
             WHEN {WORKER_ASK_SQL} THEN head_agent_id END AS head_agent_id,
        asker_agent_id, supervisor_agent_id,
         (SELECT review_id FROM review WHERE ask_request_id=a.request_id) AS review,
         attachments_revised_at_ms, n.notice_seq, n.notice_at_ms, n.notice_deliver, n.notice_flags
         FROM ask_requests a LEFT JOIN ask_review_news n ON n.request_id=a.request_id AND n.notice_seq>0
         WHERE a.request_id IN (SELECT value FROM json_each(?1))",
        response_photos::supports_answer_photos_sql("a.request_id")
    )
}

struct Metadata {
    deliver: Option<String>,
    answer_photos: bool,
    extras: WireExtras,
    source: Option<String>,
    owner_seen: Option<i64>,
    head: Option<String>,
    asker: Option<String>,
    supervisor: Option<String>,
    review: Option<String>,
    attachments_revised_at_ms: Option<i64>,
    review_notice: Option<serde_json::Value>,
}

fn metadata(row: &Row<'_>) -> rusqlite::Result<Metadata> {
    let extras = extras_from_row(row, false)?;
    let form = match row.get::<_, Option<String>>("form_title")? {
        None => None,
        Some(title) => Some(AskForm {
            title,
            round: row.get("form_round")?,
            rounds: serde_json::from_str(
                row.get_ref("form_rounds_json")?
                    .as_str()
                    .map_err(json_err)?,
            )
            .map_err(json_err)?,
            revision: extras.revision,
        }),
    };
    let answer_ids = row
        .get::<_, Option<String>>("answer_artifact_ids_json")?
        .map(|value| serde_json::from_str(&value).map_err(json_err))
        .transpose()?
        .unwrap_or_default();
    let revision_deliver = row
        .get::<_, Option<i64>>("revision_deliver_revision")?
        .zip(row.get::<_, Option<String>>("revision_deliver")?);
    let review_notice = if let Some(seq) = row.get::<_, Option<i64>>("notice_seq")? {
        let flags: i64 = row.get("notice_flags")?;
        Some(serde_json::json!({
            "seq": seq,
            "atMs": row.get::<_, i64>("notice_at_ms")?,
            "deliver": row.get::<_, String>("notice_deliver")?,
            "replied": flags & review_news::REPLIED != 0,
            "changed": flags & review_news::CHANGED != 0,
        }))
    } else {
        None
    };
    Ok(Metadata {
        deliver: row.get("deliver")?,
        answer_photos: row.get("answer_photos")?,
        extras: WireExtras {
            extras,
            revision_deliver,
            form,
            answer_ids,
        },
        source: row.get("answer_source")?,
        owner_seen: row.get("owner_seen")?,
        head: row.get("head_agent_id")?,
        asker: row.get("asker_agent_id")?,
        supervisor: row.get("supervisor_agent_id")?,
        review: row.get("review")?,
        attachments_revised_at_ms: row.get("attachments_revised_at_ms")?,
        review_notice,
    })
}

const ARTIFACT_LINKS_SQL: &str = "SELECT request_id, artifact_id, ordinal FROM ask_artifact
    WHERE request_id IN (SELECT value FROM json_each(?1)) AND is_current=1
    ORDER BY request_id, COALESCE(current_ordinal,ordinal)";

type ArtifactLinks = HashMap<String, Vec<(AskArtifactPointer, i64)>>;

fn artifact_links(conn: &Connection, ids: &str) -> rusqlite::Result<ArtifactLinks> {
    let mut statement = conn.prepare_cached(ARTIFACT_LINKS_SQL)?;
    let mut rows = statement.query([ids])?;
    let mut links = ArtifactLinks::new();
    while let Some(row) = rows.next()? {
        let record = crate::artifact::artifact_in_connection(
            conn,
            row.get_ref(1)?.as_str().map_err(json_err)?,
        )?
        .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        links
            .entry(row.get(0)?)
            .or_default()
            .push((AskArtifactPointer::from(&record), row.get(2)?));
    }
    Ok(links)
}

/// Batch the ask metadata and attachment links before projecting individual rows.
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
    let mut statement = conn.prepare_cached(&metadata_sql())?;
    let metadata = statement
        .query_map([ids.as_str()], |row| {
            Ok((row.get::<_, String>(0)?, metadata(row)?))
        })?
        .collect::<rusqlite::Result<HashMap<_, _>>>()?;
    let artifacts: HashMap<_, _> = artifact_links(conn, &ids)?
        .into_iter()
        .map(|(id, pointers)| (id, newest_ask_artifact_pointers(pointers)))
        .collect();
    let mut projections = requests
        .iter()
        .map(|request| {
            let metadata = metadata
                .get(&request.request_id)
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            let artifacts = artifacts
                .get(&request.request_id)
                .map_or(&[][..], Vec::as_slice);
            ask_wire_projection_with_metadata_in(conn, request, metadata, artifacts)
        })
        .collect::<rusqlite::Result<Vec<_>>>()?;
    lineage::add_to_projections_in(conn, &ids, &mut projections)?;
    keep_for_later::add_to_projections_in(conn, &ids, &mut projections)?;
    super::open_again::add_to_projections_in(conn, &ids, &mut projections)?;
    review_news::add_to_projections_in(conn, &ids, &mut projections)?;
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
    metadata: &Metadata,
    artifacts: &[(usize, AskArtifactPointer)],
) -> rusqlite::Result<serde_json::Value> {
    let mut projection = serde_json::to_value(request).map_err(json_err)?;
    projection["answerPhotos"] = serde_json::json!(metadata.answer_photos);
    if let Some(deliver) = metadata
        .deliver
        .as_deref()
        .filter(|_| request.recipient_kind == AskRecipientKind::User)
    {
        projection["deliver"] = serde_json::json!(deliver);
    }
    add_loaded_ask_extras(conn, request, &mut projection, &metadata.extras, artifacts)?;
    if let Some(source) = &metadata.source {
        projection["answerSource"] = serde_json::json!(source);
    }
    if let Some(owner_seen) = metadata.owner_seen {
        projection["ownerSeenAtMs"] = serde_json::json!(owner_seen);
    }
    // Only a worker's ask names its lead. A head's own ask keeps its stored
    // placement for Prefrontal's notices but leaves it off the wire.
    if let Some(head) = &metadata.head {
        projection["headAgentId"] = serde_json::json!(head);
    }
    if let Some(asker) = &metadata.asker {
        projection["askerAgentID"] = serde_json::json!(asker);
    }
    if request.recipient_kind == AskRecipientKind::Supervisor {
        projection["recipientAgentID"] = serde_json::json!(metadata.supervisor);
    }
    // A review-request ask names the review it was filed with.
    if let Some(review) = &metadata.review {
        projection["review"] = serde_json::json!(review);
    }
    if let Some(at) = metadata.attachments_revised_at_ms {
        projection["attachmentsRevisedAtMs"] = serde_json::json!(at);
    }
    if let Some(notice) = &metadata.review_notice {
        projection["reviewNotice"] = notice.clone();
    }
    if let Some(parent) = request.parent_session_id.as_deref() {
        let revision = metadata.extras.extras.revision;
        let framing = crate::effects::ask_reminder_framing_key(request, revision);
        // Delivery is on ask_requests.delivered_at; noticeDeliveredAtMs also counts an addressee
        // read. Earliest proof for the current version (framing key), at the send's frozen
        // address (the runner may host the head elsewhere), carrying the whole question.
        let delivered: Option<i64> = conn.prepare_cached(NOTICE_DELIVERY_SQL)?.query_row(
            rusqlite::params![request.request_id, parent, framing, request.question],
            |row| row.get(0),
        )?;
        if let Some(seen) = delivered.into_iter().chain(metadata.owner_seen).min() {
            projection["noticeDeliveredAtMs"] = serde_json::json!(seen);
        }
    }
    Ok(projection)
}
