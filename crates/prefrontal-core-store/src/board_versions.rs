//! Validate cached board projections against their stored source rows. The public
//! version hashes the reply without clock-derived ask ages or wait rottenness,
//! so source changes that do not affect returned fields cannot move it.
use std::collections::{btree_map::Entry, BTreeMap, BTreeSet};

use blake3::Hasher;
#[cfg(any(test, feature = "test-support"))]
use prefrontal_core::rooms::BoardState;
use prefrontal_core::rooms::{board_room_id, RoomIdentity};
#[cfg(any(test, feature = "test-support"))]
use rusqlite::types::ValueRef;
use rusqlite::{params, Connection, Params};
use serde_json::Value;

// Hash the scoped records, not just MAX(updated_at): equal-millisecond edits,
// non-timestamped dependency edges, and deletes must all change the validator.
pub(crate) static WORK_SCOPE_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    // SQLite 3.54.1 otherwise repeats the indexed visible-work sorts in each branch.
    format!("
WITH RECURSIVE visible AS MATERIALIZED ({}), ancestors(id) AS (
    SELECT parent_id FROM visible WHERE status='open' AND claimed_by IS NULL AND parent_id IS NOT NULL
    UNION SELECT w.parent_id FROM work_items w JOIN ancestors a ON w.id=a.id WHERE w.parent_id IS NOT NULL
), scope(id) AS (
    SELECT id FROM visible
    UNION SELECT value FROM json_each(?2)
    UNION SELECT work_item_id FROM work_item_executions WHERE background_task_id IN (SELECT value FROM json_each(?2))
    UNION SELECT id FROM ancestors
    UNION SELECT d.from_id FROM visible v CROSS JOIN work_item_deps d INDEXED BY work_item_deps_to_idx ON d.to_id=v.id
        WHERE d.type='blocks' AND v.status='open' AND v.claimed_by IS NULL
)", &*crate::work_graph::BOARD_VISIBLE_WORK_ITEMS_SQL)
});
#[cfg(any(test, feature = "test-support"))]
pub(crate) static WORK_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!("{}
SELECT 'item', id, json_array(type,title,status,acceptance_criteria,updated_at,completed_at,parent_id,claimed_by,created_by)
FROM work_items INDEXED BY board_version_work_row_idx WHERE id IN (SELECT id FROM scope)
UNION ALL
SELECT 'dep', id, json_array(from_id,to_id,type,created_at) FROM work_item_deps WHERE to_id IN (SELECT id FROM scope)", &*WORK_SCOPE_SQL)
});
/// Current blocks in block order. The partial index holds only unretired
/// blocks, so the read never fetches the wide bodies of a board's retired
/// history just to discard them.
pub(crate) const BLOCKS_SQL: &str = "SELECT block_id,lane,retired,last_event_seq,last_event_at_ms,body_json FROM board_live_blocks INDEXED BY board_current_blocks_idx WHERE room_id=?1 AND retired=0 ORDER BY block_id";
/// Lane blocks including retired ones: the read-cache marker hashes retired
/// lanes as well.
#[cfg(any(test, feature = "test-support"))]
pub(crate) const ITEM_BLOCKS_SQL: &str = "SELECT block_id,retired,last_event_at_ms,body_json FROM board_live_blocks INDEXED BY board_version_lane_idx WHERE room_id=?1 AND lane='lanes' ORDER BY block_id";
/// Unretired lane blocks only, for dependency collection, which skips retired
/// lanes and so has no reason to read their bodies.
pub(crate) const CURRENT_ITEM_BLOCKS_SQL: &str = "SELECT block_id,retired,last_event_at_ms,body_json FROM board_live_blocks INDEXED BY board_current_blocks_idx WHERE room_id=?1 AND retired=0 AND lane='lanes' ORDER BY block_id";
#[cfg(any(test, feature = "test-support"))]
pub(crate) const REPLIES_SQL: &str = "SELECT id,created_at,from_harness,from_session_id,sender_agent_id FROM peer_messages INDEXED BY board_version_pm_reply_idx WHERE reply_to_pmid=?1 ORDER BY created_at,id";
pub(crate) const SENDERS_SQL: &str = "SELECT sender_agent_id FROM peer_messages WHERE id=?1 AND sender_agent_id IS NOT NULL UNION ALL SELECT sender_agent_id FROM peer_messages WHERE reply_to_pmid=?1 AND sender_agent_id IS NOT NULL";
#[cfg(any(test, feature = "test-support"))]
const ASK_FIELDS: &str = "request_id,recipient_kind,asker_session_id,question,options_json,answer_kind,asked_at,answered_at,canceled_at,consumed_at,auto_proceeded_at,answer,urgency,default_decision,silence_policy_json,attachments_json,thread_json,resolution_at,resolution,revision,updated_at,revisions_json,answered_revision";
pub(crate) const ASK_SQL: &str = "SELECT request_id FROM ask_requests INDEXED BY board_version_ask_visible_idx WHERE asker_session_id=?1 AND recipient_kind='user' AND canceled_at IS NULL AND consumed_at IS NULL ORDER BY request_id";
#[cfg(any(test, feature = "test-support"))]
const SIDEKICK_SQL: &str = "SELECT work_key,state,opened_at_ms,ended_at_ms FROM awaited_work WHERE module_id='prefrontal' AND work_key=?1";
#[cfg(any(test, feature = "test-support"))]
pub(crate) const ACTORS_SQL: &str = "SELECT agent_id FROM agent WHERE residence_harness=?1 AND json_extract(residence_address_json,'$.session')=?2";

fn bytes(hash: &mut Hasher, value: &[u8]) {
    hash.update(&(value.len() as u64).to_le_bytes());
    hash.update(value);
}
#[cfg(any(test, feature = "test-support"))]
fn query(
    conn: &Connection,
    hash: &mut Hasher,
    label: &str,
    sql: &str,
    args: impl Params,
) -> rusqlite::Result<()> {
    query_each(conn, hash, label, sql, args, |_| Ok(()))
}

#[cfg(any(test, feature = "test-support"))]
fn query_each(
    conn: &Connection,
    hash: &mut Hasher,
    label: &str,
    sql: &str,
    args: impl Params,
    mut visit: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    bytes(hash, label.as_bytes());
    let mut statement = conn.prepare_cached(sql)?;
    let columns = statement.column_count();
    hash.update(&(columns as u64).to_le_bytes());
    let mut rows = statement.query(args)?;
    let mut count = 0_u64;
    while let Some(row) = rows.next()? {
        count += 1;
        for column in 0..columns {
            match row.get_ref(column)? {
                ValueRef::Null => {
                    hash.update(b"n");
                }
                ValueRef::Integer(value) => {
                    hash.update(b"i");
                    hash.update(&value.to_le_bytes());
                }
                ValueRef::Real(value) => {
                    hash.update(b"r");
                    hash.update(&value.to_bits().to_le_bytes());
                }
                ValueRef::Text(value) => {
                    hash.update(b"t");
                    bytes(hash, value);
                }
                ValueRef::Blob(value) => {
                    hash.update(b"b");
                    bytes(hash, value);
                }
            }
        }
        visit(row)?;
    }
    hash.update(&count.to_le_bytes());
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
fn sorted_text_query(
    conn: &Connection,
    hash: &mut Hasher,
    label: &str,
    sql: &str,
    args: impl Params,
) -> rusqlite::Result<()> {
    // Keep the text-only work and actor rows in deterministic hash order without
    // asking SQLite to sort payloads or merge the recursive work query.
    let mut statement = conn.prepare_cached(sql)?;
    let columns = statement.column_count();
    let mut rows = statement
        .query_map(args, |row| {
            (0..row.as_ref().column_count())
                .map(|i| row.get::<_, String>(i))
                .collect::<rusqlite::Result<Vec<_>>>()
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.sort_unstable();
    bytes(hash, label.as_bytes());
    hash.update(&(columns as u64).to_le_bytes());
    for row in &rows {
        for value in row {
            hash.update(b"t");
            bytes(hash, value.as_bytes());
        }
    }
    hash.update(&(rows.len() as u64).to_le_bytes());
    Ok(())
}
fn ids(conn: &Connection, sql: &str, args: impl Params) -> rusqlite::Result<Vec<String>> {
    let mut statement = conn.prepare_cached(sql)?;
    let result = statement.query_map(args, |row| row.get(0))?.collect();
    result
}
fn json_error(error: impl std::fmt::Display) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(error.to_string())))
}
#[derive(Default)]
pub(crate) struct Refs {
    pub(crate) work: BTreeSet<String>,
    pub(crate) asks: BTreeSet<String>,
    pub(crate) consults: BTreeSet<String>,
    artifacts: BTreeSet<String>,
    agents: BTreeSet<String>,
    messages: BTreeSet<String>,
    pub(crate) items: BTreeSet<(String, String)>,
    peer_names: BTreeSet<String>,
}
impl Refs {
    fn item(&mut self, item: &Value) {
        self.wait(
            item.pointer("/wait/ref").and_then(Value::as_str),
            item.pointer("/wait/on").and_then(Value::as_str),
            item["state"] == "blocked" && item["eta_ms"].is_null(),
        );
    }

    pub(crate) fn wait(&mut self, reference: Option<&str>, on: Option<&str>, needs_eta: bool) {
        if let Some((kind, id)) = reference.and_then(|value| value.split_once(':')) {
            match kind {
                "work" => {
                    self.work.insert(id.into());
                }
                "ask" => {
                    self.asks.insert(id.into());
                }
                "consult" => {
                    self.consults.insert(id.into());
                }
                "artifact" => {
                    self.artifacts.insert(id.into());
                }
                "peer" => {
                    self.agents.insert(id.into());
                }
                "pm" => {
                    self.messages.insert(id.into());
                }
                "item" => {
                    if let Some((agent, item)) = id.split_once('/') {
                        self.items.insert((agent.into(), item.into()));
                    }
                }
                _ => {}
            }
        }
        if needs_eta
            && !reference
                .is_some_and(|value| value.starts_with("item:") || value.starts_with("peer:"))
        {
            if let Some(on) = on.filter(|on| !matches!(*on, "ci" | "user" | "external")) {
                self.peer_names.insert(on.into());
            }
        }
    }
    fn block(&mut self, body: &Value) {
        let props = &body["props"];
        if let Some(id) = props
            .get("requestId")
            .or_else(|| props.get("requestID"))
            .and_then(Value::as_str)
        {
            self.asks.insert(id.into());
        }
        for item in props["items"].as_array().into_iter().flatten() {
            self.item(item);
        }
        for attachment in props["attach"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            self.attachment(attachment);
        }
    }

    pub(crate) fn attachment(&mut self, attachment: &str) {
        if attachment.starts_with("wi_") {
            self.work.insert(attachment.into());
        }
        if attachment.starts_with("ct_") {
            self.consults.insert(attachment.into());
        }
    }
}

#[cfg(test)]
pub(crate) fn peer_sql(column: &str, index: &str) -> String {
    format!("SELECT count(*),max(created_at),coalesce(sum(read_at),0),coalesce(sum(delivered_at),0),coalesce(sum(discarded_at),0) FROM peer_messages INDEXED BY {index} WHERE {column}=?1")
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn marker(
    conn: &Connection,
    owner: &RoomIdentity,
    head: i64,
) -> rusqlite::Result<String> {
    let mut hash = Hasher::new();
    bytes(&mut hash, b"board-read-cache-v2");
    bytes(&mut hash, owner.harness.as_bytes());
    bytes(&mut hash, owner.session_id.as_bytes());
    hash.update(&head.to_le_bytes());
    let mut refs = Refs::default();
    let room = board_room_id(owner);
    query_each(conn, &mut hash, "board", BLOCKS_SQL, [&room], |row| {
        refs.block(&serde_json::from_str(&row.get::<_, String>(5)?).map_err(json_error)?);
        Ok(())
    })?;
    referenced_items(conn, &mut hash, &mut refs)?;
    let foreign_work = serde_json::to_string(&refs.work).map_err(json_error)?;
    sorted_text_query(
        conn,
        &mut hash,
        "work",
        &WORK_SQL,
        params![owner.session_id, foreign_work],
    )?;
    query(conn, &mut hash, "asks", ASK_SQL, [&owner.session_id])?;
    refs.asks.extend(ids(conn, ASK_SQL, [&owner.session_id])?);
    if !refs.messages.is_empty() {
        sorted_text_query(
            conn,
            &mut hash,
            "owner actors",
            ACTORS_SQL,
            params![owner.harness, owner.session_id],
        )?;
    }
    references(conn, &mut hash, &mut refs)?;
    query(
        conn,
        &mut hash,
        "turn",
        "SELECT last_idle_transition_ms FROM board_enforcement_state WHERE session_id=?1",
        [&owner.session_id],
    )?;
    query(conn,&mut hash,"cleanup","SELECT refusal_count,null_timestamp_skips,last_chat_matched,last_total_live_blocks,last_boards_examined,last_artifact_retired,last_refusal FROM board_live_set_cleanup_state",[])?;
    bytes(
        &mut hash,
        &serde_json::to_vec(&crate::rooms::board_work_summary(conn, owner)?).map_err(json_error)?,
    );
    Ok(hash.finalize().to_hex().to_string())
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn version(state: &BoardState) -> rusqlite::Result<String> {
    let mut stable = serde_json::to_value(state).map_err(json_error)?;
    stable.as_object_mut().unwrap().remove("version");
    for block in stable["blocks"].as_array_mut().into_iter().flatten() {
        if block["kind"] == "ask" {
            block["props"].as_object_mut().unwrap().remove("ageMs");
        }
    }
    for lane in stable["laneBlocks"].as_array_mut().into_iter().flatten() {
        for item in lane["items"].as_array_mut().into_iter().flatten() {
            if let Some(wait) = item["wait"].as_object_mut() {
                // Decline metadata is durable state and must stay in the fingerprint.
                wait.remove("rotten");
            }
        }
    }
    rendered_version(&stable)
}

pub(crate) fn rendered_version(stable: &Value) -> rusqlite::Result<String> {
    let mut hash = Hasher::new();
    bytes(&mut hash, b"board-versions-v2-rendered-state");
    bytes(&mut hash, &serde_json::to_vec(stable).map_err(json_error)?);
    Ok(format!("bv2-{}", &hash.finalize().to_hex()[..32]))
}

#[cfg(any(test, feature = "test-support"))]
fn referenced_items(conn: &Connection, hash: &mut Hasher, refs: &mut Refs) -> rusqlite::Result<()> {
    let mut visited = BTreeSet::new();
    while let Some((agent, item_id)) = refs.items.difference(&visited).next().cloned() {
        visited.insert((agent.clone(), item_id.clone()));
        bytes(hash, agent.as_bytes());
        bytes(hash, item_id.as_bytes());
        query(
            conn,
            hash,
            "item agent",
            "SELECT agent_id,residence_harness,residence_address_json FROM agent WHERE agent_id=?1",
            [&agent],
        )?;
        let Some((harness, session)) = crate::residence_session::board_residence(conn, &agent)?
        else {
            continue;
        };
        let room = board_room_id(&RoomIdentity::new(harness, session));
        let mut statement = conn.prepare_cached(ITEM_BLOCKS_SQL)?;
        let mut rows = statement.query([room])?;
        let mut count = 0_u64;
        while let Some(row) = rows.next()? {
            let body: Value =
                serde_json::from_str(&row.get::<_, String>(3)?).map_err(json_error)?;
            for item in body
                .pointer("/props/items")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter(|item| item["id"].as_str() == Some(item_id.as_str()))
            {
                count += 1;
                bytes(hash, row.get::<_, String>(0)?.as_bytes());
                let retired: i64 = row.get(1)?;
                hash.update(&retired.to_le_bytes());
                if retired != 0 || item["changed_at_ms"].as_i64().is_none() {
                    hash.update(&row.get::<_, Option<i64>>(2)?.unwrap_or(0).to_le_bytes());
                }
                bytes(hash, &serde_json::to_vec(item).map_err(json_error)?);
                if retired == 0 {
                    refs.item(item);
                }
            }
        }
        hash.update(&count.to_le_bytes());
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
fn references(conn: &Connection, hash: &mut Hasher, refs: &mut Refs) -> rusqlite::Result<()> {
    for id in &refs.work {
        let request = id
            .strip_prefix("wi_sk_")
            .map(|id| format!("sk_{id}"))
            .or_else(|| id.starts_with("sk_").then(|| id.clone()));
        if let Some(request) = request {
            query(conn, hash, "work sidekick", SIDEKICK_SQL, [request])?;
        }
    }
    for id in &refs.asks {
        bytes(hash, id.as_bytes());
        query(
            conn,
            hash,
            "referenced ask",
            &format!("SELECT {ASK_FIELDS} FROM ask_requests WHERE request_id=?1"),
            [id],
        )?;
        query(
            conn,
            hash,
            "ask attachments",
            "SELECT COALESCE(current_ordinal,ordinal),artifact_id FROM ask_artifact WHERE request_id=?1 AND is_current=1 ORDER BY COALESCE(current_ordinal,ordinal)",
            [id],
        )?;
        for artifact in ids(
            conn,
            "SELECT artifact_id FROM ask_artifact WHERE request_id=?1 AND is_current=1 ORDER BY COALESCE(current_ordinal,ordinal)",
            [id],
        )? {
            refs.artifacts.insert(artifact);
        }
    }
    for id in &refs.consults {
        bytes(hash, id.as_bytes());
        query(
            conn,
            hash,
            "referenced consult",
            "SELECT consult_id,phase,updated_at FROM consult WHERE consult_id=?1",
            [id],
        )?;
        query(
            conn,
            hash,
            "referenced campaign",
            "SELECT campaign_id,phase,updated_at FROM campaign WHERE campaign_id=?1",
            [id],
        )?;
    }
    for id in &refs.artifacts {
        bytes(hash, id.as_bytes());
        query(
            conn,
            hash,
            "artifact",
            "SELECT * FROM artifact WHERE artifact_id=?1",
            [id],
        )?;
    }
    for id in &refs.messages {
        bytes(hash, id.as_bytes());
        query(
            conn,
            hash,
            "message",
            "SELECT * FROM peer_messages WHERE id=?1",
            [id],
        )?;
        query(conn, hash, "replies", REPLIES_SQL, [id])?;
        refs.agents.extend(ids(conn, SENDERS_SQL, [id])?);
    }
    if !refs.peer_names.is_empty() {
        // A wait with a plain peer name instead of an agent reference needs a
        // name lookup to compute its ETA. Hash only matching names or IDs so
        // renaming an unrelated agent does not invalidate this board.
        let mut statement =
            conn.prepare_cached("SELECT agent_id,name FROM agent ORDER BY agent_id")?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let id: String = row.get(0)?;
            let name: String = row.get(1)?;
            let normalized = crate::agent_registry::normalize_agent_name(&name).ok();
            if refs.peer_names.iter().any(|on| {
                on == &id
                    || crate::agent_registry::normalize_agent_name(on)
                        .ok()
                        .zip(normalized.as_ref())
                        .is_some_and(|(on, name)| on.normalized_name == name.normalized_name)
            }) {
                refs.agents.insert(id);
            }
        }
    }
    for id in &refs.agents {
        bytes(hash, id.as_bytes());
        query(conn,hash,"agent","SELECT agent_id,name,residence_harness,residence_address_json FROM agent WHERE agent_id=?1",[id])?;
    }
    Ok(())
}

/// Materialize the source closure, including absent endpoints, without rendering
/// or computing a version. All reads must share the caller's snapshot.
pub(crate) fn dependencies(
    conn: &Connection,
    owner: &RoomIdentity,
) -> rusqlite::Result<BTreeSet<(String, String)>> {
    let mut refs = Refs::default();
    let mut result = BTreeSet::new();
    let mut blocks = conn.prepare_cached(BLOCKS_SQL)?;
    for body in blocks.query_map([board_room_id(owner)], |r| r.get::<_, String>(5))? {
        refs.block(&serde_json::from_str(&body?).map_err(json_error)?);
    }
    refs.asks.extend(ids(conn, ASK_SQL, [&owner.session_id])?);
    let mut visited = BTreeSet::new();
    // Several waits can name different items on the same agent's board. Their
    // residence and lane bodies cannot change inside this read snapshot.
    let mut item_boards = BTreeMap::new();
    while let Some((agent, item)) = refs.items.difference(&visited).next().cloned() {
        visited.insert((agent.clone(), item.clone()));
        result.insert(("item".into(), format!("{agent}/{item}")));
        refs.agents.insert(agent.clone());
        let board = match item_boards.entry(agent.clone()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let board = match crate::residence_session::board_residence(conn, &agent)? {
                    Some((harness, session)) => {
                        let room = board_room_id(&RoomIdentity::new(harness, session));
                        let mut stmt = conn.prepare_cached(CURRENT_ITEM_BLOCKS_SQL)?;
                        let mut bodies = Vec::new();
                        for body in stmt.query_map([&room], |r| {
                            Ok((r.get::<_, i64>(1)?, r.get::<_, String>(3)?))
                        })? {
                            let (retired, body) = body?;
                            if retired != 0 {
                                continue;
                            }
                            let body: Value = serde_json::from_str(&body).map_err(json_error)?;
                            bodies.push(body);
                        }
                        Some((room, bodies))
                    }
                    None => None,
                };
                entry.insert(board)
            }
        };
        if let Some((room, bodies)) = board {
            result.insert(("room".into(), room.clone()));
            for body in bodies {
                for target in body
                    .pointer("/props/items")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter(|target| target["id"].as_str() == Some(item.as_str()))
                {
                    refs.item(target);
                }
            }
        }
    }
    refs.finish(conn, Some(&owner.session_id), &mut result)?;
    Ok(result)
}

impl Refs {
    pub(crate) fn finish(
        mut self,
        conn: &Connection,
        session: Option<&str>,
        result: &mut BTreeSet<(String, String)>,
    ) -> rusqlite::Result<()> {
        let refs = &mut self;
        let execution_refs = refs
            .work
            .iter()
            .filter(|id| id.starts_with("bg_"))
            .cloned()
            .collect::<Vec<_>>();
        for execution in execution_refs {
            if let Some(item) = crate::work_graph::work_item_for_execution_conn(conn, &execution)? {
                refs.work.insert(item);
            }
            result.insert(("task".into(), execution));
        }
        let work_json = serde_json::to_string(&refs.work).map_err(json_error)?;
        for id in ids(
            conn,
            &format!("{} SELECT id FROM scope", &*WORK_SCOPE_SQL),
            params![session, work_json],
        )? {
            refs.work.insert(id);
        }
        for id in &refs.work {
            if let Some(id) = id
                .strip_prefix("wi_sk_")
                .map(|id| format!("sk_{id}"))
                .or_else(|| id.starts_with("sk_").then(|| id.clone()))
            {
                result.insert(("sidekick".into(), id));
            }
        }
        for id in &refs.asks {
            refs.artifacts.extend(ids(
                conn,
                "SELECT artifact_id FROM ask_artifact WHERE request_id=?1 AND is_current=1",
                [id],
            )?);
        }
        for id in &refs.messages {
            refs.agents.extend(ids(conn, SENDERS_SQL, [id])?);
        }
        for name in &refs.peer_names {
            let key = crate::agent_registry::normalize_agent_name(name)
                .ok()
                .map(|n| n.normalized_name)
                .unwrap_or_else(|| name.clone());
            result.insert(("peer_name".into(), key));
        }
        for (kind, keys) in [
            ("work", self.work),
            ("ask", self.asks),
            ("consult", self.consults),
            ("artifact", self.artifacts),
            ("agent", self.agents),
            ("pm", self.messages),
        ] {
            result.extend(keys.into_iter().map(|key| (kind.into(), key)));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn board_version_fingerprints_each_decline_field() {
        let wire = serde_json::json!({
            "roomId":"board", "sessionId":"owner", "vocabulary":"board-wire-v1",
            "servedSeq":1, "version":"", "lanes":[], "blocks":[],
            "servedBlocks":0, "totalBlocks":0, "health":{"kind":"health","props":{}},
            "laneBlocks":[{"id":"ln_waiting","title":"Waiting","status":"blocked","updated_at_ms":1,
                "items":[{"id":"0123abcd","text":"ship","state":"blocked","wait":{
                    "on":"MC","ref":"peer:agent_mc","since_ms":1,"ref_state":"terminal",
                    "declined_by":"agent_mc","declined_at_ms":2,"declined_reason":"No capacity"
                }}]}]
        });
        let baseline = version(&serde_json::from_value(wire.clone()).unwrap()).unwrap();
        for (key, value) in [
            ("declined_by", serde_json::json!("agent_other")),
            ("declined_at_ms", serde_json::json!(3)),
            ("declined_reason", serde_json::json!("Different reason")),
        ] {
            let mut changed = wire.clone();
            changed["laneBlocks"][0]["items"][0]["wait"][key] = value;
            assert_ne!(
                version(&serde_json::from_value(changed).unwrap()).unwrap(),
                baseline,
                "{key}"
            );
        }
    }

    #[test]
    fn marker_ignores_other_owners_unreferenced_rows() {
        let path = crate::scratch_root().join(format!(
            "board-marker-isolation-{}-{}.db",
            std::process::id(),
            crate::now_ms()
        ));
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "board-marker-isolation",
            path.to_string_lossy(),
        ))
        .unwrap();
        let owner = RoomIdentity::new("opencode", "owner");
        let other = RoomIdentity::new("opencode", "other");
        store.with_conn(|conn| {
            for identity in [&owner, &other] {
                conn.execute("INSERT INTO board_live_blocks(room_id,block_id,lane,body_json,last_event_seq,retired) VALUES (?1,'status','status','{\"props\":{\"text\":\"Ready\"}}',1,0)", [board_room_id(identity)])?;
                conn.execute("INSERT INTO work_items(id,type,title,status,claimed_by,created_by,created_at,updated_at) VALUES (?1,'task','Work','in_progress',?1,?1,1000,1000)", [&identity.session_id])?;
            }
            let before = marker(conn, &owner, 1)?;
            let other_before = marker(conn, &other, 1)?;
            conn.execute("UPDATE work_items SET title='Changed at the same timestamp' WHERE id='other'", [])?;
            conn.execute("UPDATE board_live_blocks SET body_json='{\"props\":{\"text\":\"Busy\"}}' WHERE room_id=?1", [board_room_id(&other)])?;
            conn.execute("INSERT INTO board_enforcement_state(session_id,last_idle_transition_ms) VALUES ('other',2000)", [])?;
            assert_ne!(marker(conn, &other, 1)?, other_before);
            assert_eq!(marker(conn, &owner, 1)?, before);
            conn.execute("DELETE FROM work_items WHERE id='other'", [])?;
            assert_eq!(marker(conn, &owner, 1)?, before);
            conn.execute("UPDATE work_items SET title='Own change at the same timestamp' WHERE id='owner'", [])?;
            assert_ne!(marker(conn, &owner, 1)?, before);
            Ok(())
        }).unwrap();
    }

    #[test]
    fn dependency_items_share_one_board_read_per_snapshot() {
        let scratch = crate::ScratchDir::new("board-item-dependency-reads");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "board-item-dependency-reads",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .register_inbox_test_head("agent_source", "opencode", "source")
            .unwrap();
        let owner = RoomIdentity::new("opencode", "observer");
        let source = board_room_id(&RoomIdentity::new("opencode", "source"));
        store.with_conn(|conn| {
            for (room, body) in [
                (board_room_id(&owner), serde_json::json!({"props":{"items":[
                    {"wait":{"ref":"item:agent_source/one"}},
                    {"wait":{"ref":"item:agent_source/two"}}
                ]}})),
                (source.clone(), serde_json::json!({"props":{"items":[
                    {"id":"one","wait":{"ref":"work:wi_one"}},
                    {"id":"two","wait":{"ref":"ask:ask_two"}},
                    {"id":"unreferenced","wait":{"ref":"work:wi_hidden"}}
                ]}})),
            ] {
                conn.execute("INSERT INTO board_live_blocks(room_id,block_id,lane,body_json,last_event_seq,retired) VALUES (?1,'lanes','lanes',?2,1,0)", params![room, body.to_string()])?;
            }
            conn.prepare_cached(CURRENT_ITEM_BLOCKS_SQL)?.reset_status(rusqlite::StatementStatus::Run);
            let deps = dependencies(conn, &owner)?;
            assert!(deps.contains(&("work".into(), "wi_one".into())));
            assert!(deps.contains(&("ask".into(), "ask_two".into())));
            assert!(!deps.contains(&("work".into(), "wi_hidden".into())));
            assert_eq!(conn.prepare_cached(CURRENT_ITEM_BLOCKS_SQL)?.get_status(rusqlite::StatementStatus::Run), 1,
                "two item references must share the source board read");
            conn.execute("UPDATE board_live_blocks SET body_json=?2 WHERE room_id=?1", params![source,
                serde_json::json!({"props":{"items":[{"id":"one","wait":{"ref":"work:wi_changed"}}]}}).to_string()])?;
            let next = dependencies(conn, &owner)?;
            assert!(next.contains(&("work".into(), "wi_changed".into())));
            assert!(!next.contains(&("work".into(), "wi_one".into())));
            Ok(())
        }).unwrap();
    }

    #[test]
    fn dependency_scope_ignores_retired_lanes_and_hidden_work() {
        let path = crate::scratch_root().join(format!(
            "board-visible-deps-{}-{}.db",
            std::process::id(),
            crate::now_ms()
        ));
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "board-visible-deps",
            path.to_string_lossy(),
        ))
        .unwrap();
        let owner = RoomIdentity::new("opencode", "visible-owner");
        store.with_conn(|conn| {
            for n in 0..7 {
                conn.execute("INSERT INTO work_items(id,type,title,status,claimed_by,created_by,created_at,updated_at,completed_at) VALUES (?1,'task','Done','done',?2,?2,1,?3,?3)", params![format!("wi_old_{n}"),owner.session_id,100+n])?;
            }
            conn.execute("INSERT INTO work_items(id,type,title,status,created_by,created_at,updated_at) VALUES ('wi_created','task','Not claimed','open',?1,1,1)", [&owner.session_id])?;
            conn.execute("INSERT INTO board_live_blocks(room_id,block_id,lane,body_json,last_event_seq,retired) VALUES (?1,'retired','lanes',?2,1,1)", params![board_room_id(&owner), serde_json::json!({"props":{"items":[{"state":"blocked","wait":{"ref":"work:wi_retired_ref"}},{"wait":{"ref":"ask:ask_retired"}},{"wait":{"ref":"artifact:artifact_retired"}}],"attach":["ct_retired"]}}).to_string()])?;
            let deps = dependencies(conn, &owner)?;
            assert_eq!(deps, (2..7).map(|n| ("work".into(),format!("wi_old_{n}"))).collect());
            let before = marker(conn, &owner, 1)?;
            conn.execute("UPDATE work_items SET title='Hidden edit' WHERE id='wi_old_0'", [])?;
            assert_eq!(before, marker(conn, &owner, 1)?);
            conn.execute("UPDATE work_items SET title='Visible edit' WHERE id='wi_old_6'", [])?;
            assert_ne!(before, marker(conn, &owner, 1)?);
            // An explicit live wait still renders an old work item's terminal state.
            conn.execute("INSERT INTO board_live_blocks(room_id,block_id,lane,body_json,last_event_seq,retired) VALUES (?1,'live','lanes','{\"props\":{\"items\":[{\"wait\":{\"ref\":\"work:wi_old_0\"}}]}}',2,0)", [board_room_id(&owner)])?;
            assert!(dependencies(conn, &owner)?.contains(&("work".into(), "wi_old_0".into())));
            conn.execute("UPDATE work_items SET status='open' WHERE id='wi_old_1'", [])?;
            assert!(dependencies(conn, &owner)?.contains(&("work".into(), "wi_old_1".into())));
            Ok(())
        }).unwrap();
    }
}
