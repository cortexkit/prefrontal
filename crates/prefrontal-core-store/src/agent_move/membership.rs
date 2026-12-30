use std::collections::{BTreeMap, BTreeSet};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use rusqlite::{params, types::ValueRef, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{board, json_error, MoveHeader};
use crate::ask::{AskArtifactPointer, AskAttachment, AskThreadEntry};
use crate::startup_indexes::HEAD_ASK_SIDEKICKS;

#[cfg(test)]
mod tests;

pub(super) const ASK_ROUTING_COLUMNS: [&str; 2] = ["supervisor_agent_id", "escalated_at"];

pub(super) struct Table {
    pub name: &'static str,
    pub key: &'static str,
    pub columns: &'static str,
    order: &'static str,
}

impl Table {
    pub(super) const fn all(name: &'static str, key: &'static str) -> Self {
        Self {
            name,
            key,
            columns: "r.*",
            order: key,
        }
    }
}

// The restore_quick_sessions report belongs to this computer, not to any Fonso.
const TABLES: &[Table] = &[
    Table::all("agent_runtime", "agent_id"),
    Table::all("head_model", "agent_id"),
    Table { name: "persona_source_revision", key: "source_revision_hash", columns: "r.*, (SELECT source_utf8 FROM persona_source_content WHERE digest=r.template_bundle_digest) AS template_bundle_json", order: "source_revision_hash" },
    Table::all("persona_active_revision", "target"),
    Table::all("scenario_route", "agent_id"),
    Table::all("wake_policy", "policy_id"),
    Table::all("wake_schedule", "schedule_id"),
    Table::all("inbox_dnd_layer", "layer,agent_id"),
    // `set_at_ms` stays local to this computer's clock. Naming the carried
    // columns keeps `r.*` from sending it to receivers whose schema (and wire
    // column check, which refuses unknown keys) has only these four.
    Table { name: "inbox_move_hold_claim", key: "agent_id,claim", columns: "r.agent_id,r.claim,r.until_ms,r.created_at_ms", order: "agent_id,claim" },
    Table { name: "inbox_dnd_interval", key: "episode_id", columns: "agent_id,started_at_ms,ended_at_ms", order: "episode_id" },
    Table { name: "runner_head_binding", key: "agent_id", columns: "agent_id,runner_module,harness,native_session,model_json,probe,system_append,auth_json,threads", order: "agent_id" },
    Table::all("runner_head_observation", "agent_id"),
    Table::all("ask_requests", "request_id"),
    Table::all("ask_artifact", "request_id,ordinal"),
    Table::all("ask_artifact_replacement", "request_id,replacing_artifact_id,revision"),
    Table::all("ask_photo_response", "request_id,kind,call_json"),
    Table::all("ask_tool_completion", "request_id"),
    Table::all("review", "review_id"),
    Table::all("review_round", "review_id,number"),
    Table::all("review_note", "review_id,note_id"),
    Table::all("review_reply", "review_id,reply_id"),
    Table::all("review_send", "sender,send_id"),
    Table { name: "review_event", key: "seq", columns: "review_id,kind,body_json,at_ms", order: "seq" },
    Table { name: "inbox_item", key: "item_id", columns: "r.*", order: "insert_seq" },
    Table::all("inbox_receipt", "principal,delegated_source,target_kind,target_id,idempotency_key"),
    Table::all("agent_delivery", "agent_id,delivery_id"),
    // Maker provenance stays local until a move format can carry it. Older
    // receivers compare the row's keys to their schema, even for NULL fields.
    Table { name: "artifact", key: "artifact_id", columns: "artifact_id,owner_agent_id,project_id,title,mime,kind,sealed,digest,byte_count,url,staged_from,declared_size,staging_chunks_json,created_at,sealed_at,source_path", order: "artifact_id" },
];

const CONFIGURATION_TABLES: &[Table] = &[
    Table::all("agent_configuration", "agent_id"),
    Table::all("agent_configuration_item", "agent_id,kind,item_id"),
    Table::all("agent_configuration_request", "agent_id,request_key"),
    Table::all("agent_catalog_flow_desired", "agent_id,package"),
    Table::all("agent_catalog_flow_outcome", "agent_id,request_key"),
    Table::all("agent_legacy_flow_rewrite", "agent_id"),
];

const LOCAL_PERSONA: Table = Table {
    name: "agent_local_persona",
    key: "agent_id",
    columns: "r.agent_id,r.digest,(SELECT p.package_json FROM private_persona p \
        WHERE p.digest=r.digest) AS package_json",
    order: "agent_id",
};

/// What the Fonso is for. Format 4 carries it, and a null for one that was cleared.
const PURPOSE: Table = Table {
    name: "agent_purpose",
    key: "agent_id",
    columns: "agent_id,purpose",
    order: "agent_id",
};

const ASK_KEEP_TABLES: &[Table] = &[
    Table::all("ask_kept_for_later", "request_id"),
    Table::all("ask_stale_nudge", "request_id"),
];

/// The person's mutes of what the head and its own flows send. The row id is
/// local, so the wire row names the sender instead.
pub(super) const NOTICE_MUTE: Table = Table {
    name: "user_notice_mute",
    key: "id",
    columns: "sender_kind,sender_id,scope,prefix,until",
    order: "id",
};

const OWN_MUTES: &str = "(sender_kind='agent' AND sender_id=?1) OR (sender_kind='flow'
    AND sender_id IN (SELECT flow_id FROM flow_instance WHERE agent_id=?1))";

/// Every table whose rows a package can carry.
pub(super) fn tables() -> impl Iterator<Item = &'static Table> {
    TABLES
        .iter()
        .chain(CONFIGURATION_TABLES)
        .chain([&LOCAL_PERSONA, &PURPOSE])
        .chain(ASK_KEEP_TABLES)
        .chain(std::iter::once(&NOTICE_MUTE))
        .chain(board::TABLES)
}

pub(super) fn table(name: &str) -> rusqlite::Result<&'static Table> {
    tables()
        .find(|table| table.name == name)
        .ok_or(rusqlite::Error::InvalidQuery)
}

impl Table {
    pub fn sql_name(&self) -> &'static str {
        // The archive row name predates the computer-wide store.
        match self.name {
            "agent_local_persona" => "private_persona_pin",
            name => name,
        }
    }

    pub fn key_predicate(&self) -> String {
        self.key
            .split(',')
            .enumerate()
            .map(|(i, column)| format!("{column}=json_extract(?1,'$[{i}]')"))
            .collect::<Vec<_>>()
            .join(" AND ")
    }
}

type Members = Vec<(&'static str, String)>;

const HEAD_ASK: &str = "a.task_id IS NULL
    AND NOT EXISTS (SELECT 1 FROM agent_sidekick_work s INDEXED BY agent_sidekick_work_session_idx
        WHERE s.session_id=CASE WHEN a.asker_session_id LIKE 'alfonso:%'
            THEN substr(a.asker_session_id,9) ELSE a.asker_session_id END)
    AND NOT EXISTS (SELECT 1 FROM manager_task m INDEXED BY sqlite_autoindex_manager_task_2
        WHERE m.session_id=CASE WHEN a.asker_session_id LIKE 'alfonso:%'
            THEN substr(a.asker_session_id,9) ELSE a.asker_session_id END)
    AND NOT EXISTS (SELECT 1 FROM manager_task m INDEXED BY sqlite_autoindex_manager_task_1
        WHERE m.background_task_id=CASE WHEN a.asker_session_id LIKE 'alfonso:%'
            THEN substr(a.asker_session_id,9) ELSE a.asker_session_id END)
    AND NOT EXISTS (SELECT 1 FROM policy_parked_ask l WHERE l.ask_id=a.request_id)";

fn answering_agent_sql(c: &Connection) -> rusqlite::Result<String> {
    let head_ask = HEAD_ASK_SIDEKICKS.sql(c, HEAD_ASK)?;
    Ok(format!(
        "SELECT a.asker_agent_id FROM ask_requests a
        WHERE a.request_id=?1 AND a.asker_agent_id IS NOT NULL AND {head_ask}"
    ))
}

pub(super) fn answering_agent(c: &Connection, ask: &str) -> rusqlite::Result<Option<String>> {
    c.prepare_cached(&answering_agent_sql(c)?)?
        .query_row([ask], |r| r.get(0))
        .optional()
}

fn moving_agent_asks_sql(c: &Connection) -> rusqlite::Result<String> {
    let head_ask = HEAD_ASK_SIDEKICKS.sql(c, HEAD_ASK)?;
    Ok(format!(
        "SELECT a.request_id FROM ask_requests a
        WHERE a.asker_agent_id=?1 AND {head_ask} ORDER BY a.request_id"
    ))
}

fn keys(
    c: &Connection,
    out: &mut Members,
    name: &str,
    where_sql: &str,
    value: impl rusqlite::ToSql,
) -> rusqlite::Result<()> {
    let table = table(name)?;
    let mut stmt = c.prepare_cached(&format!(
        "SELECT json_array({}) FROM {} WHERE {where_sql} ORDER BY {}",
        table.key,
        table.sql_name(),
        table.order
    ))?;
    for key in stmt.query_map([value], |r| r.get(0))? {
        out.push((table.name, key?));
    }
    Ok(())
}

#[derive(Deserialize)]
struct InboxSource {
    #[serde(default)]
    file_parts: Vec<InboxFile>,
}

#[derive(Deserialize)]
struct InboxFile {
    artifact_id: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AskAttachmentRecord {
    Artifact(AskArtifactPointer),
    Inline {
        #[serde(flatten)]
        _attachment: AskAttachment,
    },
}

pub(super) fn ask_refs(
    c: &Connection,
    ask: &str,
    refs: &mut BTreeSet<String>,
) -> rusqlite::Result<()> {
    let (attachments, thread, answers): (String, String, Option<String>) = c.query_row(
        "SELECT coalesce(attachments_json,'[]'),coalesce(thread_json,'[]'),answer_artifact_ids_json FROM ask_requests WHERE request_id=?1", [ask],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    )?;
    ask_text_refs(&attachments, &thread, answers.as_deref(), refs)?;
    let mut stmt = c.prepare_cached(
        "SELECT artifact_id FROM ask_artifact WHERE request_id=?1
        UNION SELECT replaced_artifact_id FROM ask_artifact_replacement WHERE request_id=?1
        UNION SELECT replacing_artifact_id FROM ask_artifact_replacement WHERE request_id=?1",
    )?;
    for id in stmt.query_map([ask], |r| r.get::<_, String>(0))? {
        refs.insert(id?);
    }
    Ok(())
}

/// The artifacts that a question's own JSON columns name.
fn ask_text_refs(
    attachments: &str,
    thread: &str,
    answers: Option<&str>,
    refs: &mut BTreeSet<String>,
) -> rusqlite::Result<()> {
    let pointers: Vec<AskAttachmentRecord> =
        serde_json::from_str(attachments).map_err(json_error)?;
    refs.extend(pointers.into_iter().filter_map(|p| match p {
        AskAttachmentRecord::Artifact(pointer) => Some(pointer.artifact_id),
        AskAttachmentRecord::Inline { .. } => None,
    }));
    let entries: Vec<AskThreadEntry> = serde_json::from_str(thread).map_err(json_error)?;
    refs.extend(entries.into_iter().filter_map(|e| e.artifact_ids).flatten());
    if let Some(answers) = answers {
        refs.extend(serde_json::from_str::<Vec<String>>(answers).map_err(json_error)?);
    }
    Ok(())
}

/// What [`ask_refs`] finds for every question, with one read per table instead of
/// two per question. Most questions name no file, and their texts aren't read.
pub(super) fn all_ask_refs(c: &Connection, refs: &mut BTreeSet<String>) -> rusqlite::Result<()> {
    let mut stmt = c.prepare_cached(
        "SELECT coalesce(attachments_json,'[]'),coalesce(thread_json,'[]'),answer_artifact_ids_json
         FROM ask_requests WHERE attachments_json<>'[]' OR thread_json<>'[]' OR answer_artifact_ids_json<>'[]'",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let answers: Option<String> = row.get(2)?;
        ask_text_refs(
            &row.get::<_, String>(0)?,
            &row.get::<_, String>(1)?,
            answers.as_deref(),
            refs,
        )?;
    }
    let mut stmt = c.prepare_cached(
        "SELECT artifact_id FROM ask_artifact
        UNION ALL SELECT replaced_artifact_id FROM ask_artifact_replacement
        UNION ALL SELECT replacing_artifact_id FROM ask_artifact_replacement",
    )?;
    for id in stmt.query_map([], |r| r.get::<_, String>(0))? {
        refs.insert(id?);
    }
    Ok(())
}

/// What [`review_refs`] finds for every review, with one read per table.
pub(super) fn all_review_refs(c: &Connection, refs: &mut BTreeSet<String>) -> rusqlite::Result<()> {
    let mut rounds = c.prepare_cached(
        "SELECT snapshot_artifact_id FROM review_round WHERE snapshot_artifact_id IS NOT NULL",
    )?;
    for id in rounds.query_map([], |r| r.get::<_, String>(0))? {
        refs.insert(id?);
    }
    let mut notes =
        c.prepare_cached("SELECT attachments_json FROM review_note WHERE attachments_json<>'[]'")?;
    for attachments in notes.query_map([], |r| r.get::<_, String>(0))? {
        refs.extend(serde_json::from_str::<Vec<String>>(&attachments?).map_err(json_error)?);
    }
    Ok(())
}

pub(super) fn review_refs(
    c: &Connection,
    review: &str,
    refs: &mut BTreeSet<String>,
) -> rusqlite::Result<()> {
    let mut rounds = c.prepare_cached(
        "SELECT snapshot_artifact_id FROM review_round
         WHERE review_id=?1 AND snapshot_artifact_id IS NOT NULL",
    )?;
    for id in rounds.query_map([review], |r| r.get::<_, String>(0))? {
        refs.insert(id?);
    }
    let mut notes =
        c.prepare_cached("SELECT attachments_json FROM review_note WHERE review_id=?1")?;
    for attachments in notes.query_map([review], |r| r.get::<_, String>(0))? {
        refs.extend(serde_json::from_str::<Vec<String>>(&attachments?).map_err(json_error)?);
    }
    Ok(())
}

fn select_reviews(
    c: &Connection,
    out: &mut Members,
    agent: &str,
    carried_asks: &BTreeSet<String>,
    artifacts: &mut BTreeSet<String>,
) -> rusqlite::Result<()> {
    let mut stmt = c.prepare_cached(
        "SELECT review_id, CASE WHEN ask_request_id IS NOT NULL THEN json_array(ask_request_id) END
         FROM review WHERE agent_id=?1 ORDER BY review_id",
    )?;
    let mut ids = Vec::new();
    for row in stmt.query_map([agent], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
    })? {
        let (review, ask) = row?;
        if ask.is_some_and(|key| !carried_asks.contains(&key)) {
            continue;
        }
        review_refs(c, &review, artifacts)?;
        for table in [
            "review",
            "review_round",
            "review_note",
            "review_reply",
            "review_send",
        ] {
            keys(c, out, table, "review_id=?1", &review)?;
        }
        ids.push(review);
    }
    // The source sequence selects each event and orders the stream, but is not a wire column.
    keys(
        c,
        out,
        "review_event",
        "review_id IN (SELECT value FROM json_each(?1))",
        serde_json::to_string(&ids).map_err(json_error)?,
    )
}

pub(super) fn select(
    c: &Connection,
    header: &MoveHeader,
) -> rusqlite::Result<Result<Members, &'static str>> {
    select_members(c, header, true)
}

/// The rows `select` would take for an export of the agent from this computer,
/// without the two refusals that keep a live head from leaving mid-answer or
/// with an unfinished upload. A leftover agent has no live head here: an ask
/// with a ready tool completion is selected like any other, and an unsealed
/// artifact is left out, as an export would leave it out.
pub(super) fn select_leftover(c: &Connection, header: &MoveHeader) -> rusqlite::Result<Members> {
    Ok(select_members(c, header, false)?.unwrap_or_default())
}

fn select_members(
    c: &Connection,
    header: &MoveHeader,
    refuse_unfinished: bool,
) -> rusqlite::Result<Result<Members, &'static str>> {
    let agent = &header.agent_id;
    let mut out = Vec::new();
    for table in [
        "agent_runtime",
        "head_model",
        "scenario_route",
        "runner_head_binding",
        "runner_head_observation",
    ] {
        keys(c, &mut out, table, "agent_id=?1", agent)?;
    }
    // A restore kept these receipts with readable history, not in the queue.
    // That history stays here, so exporting its receipt would send it again.
    keys(
        c,
        &mut out,
        "agent_delivery",
        concat!(
            "agent_id=?1 AND NOT ",
            crate::peer_messages::ended_by_restore!("agent_delivery", receipt)
        ),
        agent,
    )?;
    if header.carries_v4_rows() {
        keys(c, &mut out, NOTICE_MUTE.name, OWN_MUTES, agent)?;
        keys(c, &mut out, PURPOSE.name, "agent_id=?1", agent)?;
    }
    if header.carries_configuration() {
        keys(c, &mut out, LOCAL_PERSONA.name, "agent_id=?1", agent)?;
        for table in CONFIGURATION_TABLES {
            keys(c, &mut out, table.name, "agent_id=?1", agent)?;
        }
    }
    keys(
        c,
        &mut out,
        "persona_source_revision",
        "source_revision_hash=(SELECT source_revision_hash FROM persona_active_revision WHERE target=?1)",
        format!("agent:{agent}"),
    )?;
    keys(
        c,
        &mut out,
        "persona_active_revision",
        "target=?1",
        format!("agent:{agent}"),
    )?;
    for table in ["wake_policy", "wake_schedule"] {
        keys(
            c,
            &mut out,
            table,
            "scope_kind='agent' AND scope_key=?1",
            agent,
        )?;
    }
    keys(
        c,
        &mut out,
        "inbox_dnd_layer",
        "agent_id=?1 AND layer<>'move_hold'",
        agent,
    )?;
    keys(
        c,
        &mut out,
        "inbox_move_hold_claim",
        "agent_id=?1 AND claim='person'",
        agent,
    )?;
    keys(
        c,
        &mut out,
        "inbox_dnd_interval",
        "agent_id=?1 AND ended_at_ms IS NULL",
        agent,
    )?;

    let mut stmt = c.prepare_cached(&moving_agent_asks_sql(c)?)?;
    let mut artifacts = BTreeSet::new();
    for ask in stmt.query_map([agent], |r| r.get::<_, String>(0))? {
        let ask = ask?;
        if refuse_unfinished && c.query_row("SELECT EXISTS(SELECT 1 FROM ask_tool_completion WHERE request_id=?1 AND state IS NOT NULL)", [&ask], |r| r.get(0))? {
            return Ok(Err("ask_tool_completion_ready"));
        }
        ask_refs(c, &ask, &mut artifacts)?;
        for table in [
            "ask_requests",
            "ask_artifact",
            "ask_artifact_replacement",
            "ask_photo_response",
            "ask_tool_completion",
        ] {
            keys(c, &mut out, table, "request_id=?1", &ask)?;
        }
        if header.carries_configuration() {
            for table in ASK_KEEP_TABLES {
                keys(c, &mut out, table.name, "request_id=?1", &ask)?;
            }
        }
    }

    // A pending wake for an ask that stays must be retired by its origin-side
    // answer, not carried without the ask it points to.
    let carried_asks: BTreeSet<_> = out
        .iter()
        .filter(|(table, _)| *table == "ask_requests")
        .map(|(_, key)| key.clone())
        .collect();
    select_reviews(c, &mut out, agent, &carried_asks, &mut artifacts)?;
    for table in board::TABLES {
        keys(c, &mut out, table.name, "agent=?1", agent)?;
    }
    let room = super::rooms::predicate("i");
    // Room posts stay: `MoveHeader::rooms_told` says which ones the head must
    // still be told from the other computer's own copy of the room.
    let stays = if header.carries_v4_rows() {
        format!(
            "({room} AND NOT {})",
            super::rooms::meeting_notice_predicate("i")
        )
    } else {
        room
    };
    let mut stmt = c.prepare_cached(&format!("SELECT i.item_id, i.source_json,
        CASE WHEN i.family IN ('ask_wake','parent_question_reminder') THEN (
            SELECT json_array(a.request_id) FROM ask_requests a WHERE a.request_id=json_extract(i.source_json,'$.key')
        ) END
        FROM inbox_item i WHERE i.target_kind='head' AND i.target_id=?1 AND i.state='pending' AND i.insert_seq<=?2
         AND NOT (i.principal='core' AND i.family IN (?3,?4,?5))
          AND i.family<>?6 AND NOT {stays} ORDER BY i.insert_seq"))?;
    for item in stmt.query_map(
        params![
            agent,
            header.inbox_cutoff,
            crate::inbox::head_catalog::HEAD_CATALOG_CONTINUATION,
            crate::inbox::restart_cut::FAMILY,
            crate::inbox::safety_filter::FAMILY,
            crate::mail_notice::FAMILY,
        ],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
            ))
        },
    )? {
        let (item, source, ask) = item?;
        if ask.is_some_and(|key| !carried_asks.contains(&key)) {
            continue;
        }
        inbox_refs(&source, &mut artifacts)?;
        keys(c, &mut out, "inbox_item", "item_id=?1", &item)?;
        keys(c, &mut out, "inbox_receipt", "item_id=?1", &item)?;
    }
    for artifact in artifacts {
        if refuse_unfinished
            && c.query_row(
                "SELECT EXISTS(SELECT 1 FROM artifact WHERE artifact_id=?1 AND sealed=0)",
                [&artifact],
                |r| r.get(0),
            )?
        {
            return Ok(Err("unsealed_artifact"));
        }
        keys(
            c,
            &mut out,
            "artifact",
            "artifact_id=?1 AND sealed=1",
            &artifact,
        )?;
    }
    keys(
        c,
        &mut out,
        "artifact",
        // Bundle-only files expire here. Explicit ask, review and inbox
        // references were selected above and still carry their artifacts.
        "owner_agent_id=?1 AND sealed=1
         AND NOT EXISTS (SELECT 1 FROM page_bundle WHERE bundle_id=artifact.artifact_id)
         AND NOT EXISTS (SELECT 1 FROM page_bundle_file WHERE artifact_id=artifact.artifact_id)",
        agent,
    )?;
    let mut seen = BTreeSet::new();
    out.retain(|member| seen.insert(member.clone()));
    Ok(Ok(out))
}

pub(super) fn staying_reference(c: &Connection, artifact: &str) -> rusqlite::Result<bool> {
    let mut stmt = c.prepare_cached(
        "SELECT request_id FROM ask_requests a WHERE NOT EXISTS (
        SELECT 1 FROM agent_move_member m JOIN agent_move_freeze f USING(cut_id)
        WHERE m.table_name='ask_requests' AND m.row_key=json_array(a.request_id))",
    )?;
    let mut refs = BTreeSet::new();
    for ask in stmt.query_map([], |r| r.get::<_, String>(0))? {
        ask_refs(c, &ask?, &mut refs)?;
        if refs.contains(artifact) {
            return Ok(true);
        }
        refs.clear();
    }
    let mut stmt = c.prepare_cached(
        "SELECT review_id FROM review r WHERE NOT EXISTS (
         SELECT 1 FROM agent_move_member m JOIN agent_move_freeze f USING(cut_id)
         WHERE m.table_name='review' AND m.row_key=json_array(r.review_id))",
    )?;
    for review in stmt.query_map([], |r| r.get::<_, String>(0))? {
        review_refs(c, &review?, &mut refs)?;
        if refs.contains(artifact) {
            return Ok(true);
        }
        refs.clear();
    }
    let mut stmt = inbox_sources_with_files(c)?;
    for source in stmt.query_map([], |r| r.get::<_, String>(0))? {
        inbox_refs(&source?, &mut refs)?;
        if refs.contains(artifact) {
            return Ok(true);
        }
        refs.clear();
    }
    Ok(false)
}

const INBOX_SOURCES_WITH_FILES_SQL: &str =
    "SELECT source_json FROM inbox_item INDEXED BY inbox_item_files_idx
     WHERE json_type(source_json,'$.file_parts')='array'";

/// The sources of all inbox items that name files. The index is built after startup;
/// until then the same rows are found by reading the whole inbox.
pub(super) fn inbox_sources_with_files(
    c: &Connection,
) -> rusqlite::Result<rusqlite::CachedStatement<'_>> {
    let sql = crate::startup_indexes::INBOX_FILES.sql(c, INBOX_SOURCES_WITH_FILES_SQL)?;
    c.prepare_cached(&sql)
}

pub(super) fn inbox_refs(source: &str, refs: &mut BTreeSet<String>) -> rusqlite::Result<()> {
    let source: InboxSource = serde_json::from_str(source).map_err(json_error)?;
    refs.extend(source.file_parts.into_iter().map(|p| p.artifact_id));
    Ok(())
}

#[derive(Debug)]
pub struct MoveRecord {
    pub table: String,
    pub key: String,
    pub json: Vec<u8>,
    pub text_notice: Option<Box<crate::inbox::InboxItem>>,
}

impl MoveRecord {
    pub fn render_as_handoff(
        &self,
        item: &crate::inbox::InboxItem,
        text: String,
    ) -> rusqlite::Result<Vec<u8>> {
        use cortexkit_role_agent_inbox::post::Content;
        let Record { table, mut row } = serde_json::from_slice(&self.json).map_err(json_error)?;
        let mut notice = item.notice.clone();
        notice.content = Content::text(text);
        notice.data = None;
        notice.links = None;
        let source = item.source.get("file_parts").map_or_else(
            || serde_json::json!({}),
            |files| serde_json::json!({"file_parts": files}),
        );
        row.insert("family".into(), crate::fed_handoff::INBOX_FAMILY.into());
        row.insert(
            "notice_json".into(),
            serde_json::to_string(&notice).map_err(json_error)?.into(),
        );
        row.insert("source_json".into(), source.to_string().into());
        encode_row(&table, row)
    }
}

#[derive(Debug)]
pub struct MoveBlob {
    pub digest: String,
    pub byte_count: u64,
}

#[derive(Debug)]
pub struct MoveSnapshot {
    pub records: Vec<MoveRecord>,
    pub blobs: Vec<MoveBlob>,
}

pub(super) fn project(c: &Connection, table: &Table, key: &str) -> rusqlite::Result<Row> {
    let predicate = table.key_predicate();
    let mut stmt = c.prepare_cached(&format!(
        "SELECT {} FROM {} r WHERE {predicate}",
        table.columns,
        table.sql_name()
    ))?;
    let names: Vec<_> = stmt.column_names().into_iter().map(str::to_owned).collect();
    stmt.query_row([key], |row| {
        let mut values = BTreeMap::new();
        for (i, name) in names.iter().enumerate() {
            let value = match row.get_ref(i)? {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(n) => Value::from(n),
                ValueRef::Real(n) => Value::from(n),
                ValueRef::Text(_) => Value::from(row.get::<_, String>(i)?),
                ValueRef::Blob(bytes)
                    if table.name == "agent_delivery" && name == "canonical_body_bytes" =>
                {
                    Value::from(STANDARD.encode(bytes))
                }
                ValueRef::Blob(_) => {
                    return Err(rusqlite::Error::InvalidColumnType(
                        i,
                        name.clone(),
                        rusqlite::types::Type::Blob,
                    ))
                }
            };
            if !super::ask_extras::is_left_out(table.name, name) {
                values.insert(name.clone(), value);
            }
        }
        if table.name == "ask_requests" {
            // Keep the serialized row for unrouted asks unchanged across the migration.
            for column in ASK_ROUTING_COLUMNS {
                if values.get(column) == Some(&Value::Null) {
                    values.remove(column);
                }
            }
            if values.get("filing_head_agent_id") == Some(&Value::Null) {
                values.remove("filing_head_agent_id");
            }
        }
        if table.name == "agent_configuration" {
            if values.get("autonomy_level") == Some(&Value::Null) {
                values.remove("autonomy_level");
            }
            if values.get("autonomy_only").and_then(Value::as_i64) == Some(0) {
                values.remove("autonomy_only");
            }
        }
        if table.name == "inbox_item" {
            values.remove("insert_seq");
            values.insert("attempt_id".into(), Value::Null);
            values.insert("notice_attempt_id".into(), Value::Null);
            values.insert("notice_state".into(), Value::from("unnamed"));
            if values["family"] == crate::inbox::voice_call::FAMILY {
                let notice = values["notice_json"].as_str().unwrap_or_default();
                let notice =
                    crate::inbox::voice_call::notice_for_a_move(notice).map_err(json_error)?;
                values.insert("notice_json".into(), Value::from(notice));
            }
        }
        if table.name == "runner_head_observation" {
            let observation: Value =
                serde_json::from_str(values["observation_json"].as_str().unwrap_or("{}"))
                    .map_err(json_error)?;
            let kept: BTreeMap<_, _> = [
                "primary_registered",
                "last_finished_run",
                "recent_finished_runs",
            ]
            .into_iter()
            .filter_map(|key| observation.get(key).map(|v| (key, v)))
            .collect();
            values.retain(|key, _| key == "agent_id");
            values.insert(
                "observation_json".into(),
                Value::from(serde_json::to_string(&kept).map_err(json_error)?),
            );
        }
        Ok(values)
    })
}

pub(super) type Row = BTreeMap<String, Value>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    pub table: String,
    pub row: Row,
}

pub(super) fn encode_row(table: &str, row: Row) -> rusqlite::Result<Vec<u8>> {
    serde_jcs::to_vec(&Record {
        table: table.into(),
        row,
    })
    .map_err(json_error)
}

pub(super) fn snapshot(c: &Connection, cut: &str) -> rusqlite::Result<MoveSnapshot> {
    let mut stmt = c.prepare(
        "SELECT table_name,row_key FROM agent_move_member WHERE cut_id=?1 ORDER BY ordinal",
    )?;
    let mut records = Vec::new();
    let mut blobs = BTreeMap::new();
    for member in stmt.query_map([cut], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let (table, key) = member?;
        let spec = self::table(&table)?;
        let row = project(c, spec, &key)?;
        if table == "artifact" {
            if let Some(digest) = row.get("digest").and_then(Value::as_str) {
                let size = c
                    .query_row(
                        "SELECT byte_count FROM artifact_blob WHERE digest=?1",
                        [digest],
                        |r| crate::sql_int::get::<u64>(r, 0),
                    )
                    .optional()?
                    .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
                blobs.insert(digest.to_owned(), size);
            }
        }
        let text_notice = if table == "inbox_item" {
            let id = row["item_id"]
                .as_str()
                .ok_or(rusqlite::Error::InvalidQuery)?;
            let item =
                crate::inbox::load_item(c, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            crate::inbox::move_as_text(c, &item)?.then(|| Box::new(item))
        } else {
            None
        };
        let json = encode_row(&table, row)?;
        records.push(MoveRecord {
            table,
            key,
            json,
            text_notice,
        });
    }
    Ok(MoveSnapshot {
        records,
        blobs: blobs
            .into_iter()
            .map(|(digest, byte_count)| MoveBlob { digest, byte_count })
            .collect(),
    })
}
