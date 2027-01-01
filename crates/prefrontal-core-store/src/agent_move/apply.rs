use std::collections::{BTreeMap, BTreeSet};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use rusqlite::{
    params, params_from_iter, types::Value as SqlValue, Connection, OptionalExtension, Transaction,
};
use serde_json::Value;

use super::{
    board, chat_switches, json_error,
    membership::{self, Record, Row, Table, ASK_ROUTING_COLUMNS},
    private_files, rooms, ChatName, ChatSwitch, MoveBlob, MoveHeader, PrivateFile, FORMAT_V2,
    READ_FORMATS,
};
use crate::agent_configuration::{replay::StoredConfigurationReceipt, valid_tool_names};
use crate::local_persona::{self, LocalPersonaBytes};

mod attachments;
mod known_here;
#[cfg(test)]
mod tests;
pub(super) mod waiting_default;

#[derive(Debug, PartialEq, Eq)]
pub struct MoveCollision {
    pub table: &'static str,
    pub key: String,
}

/// Locally composed values replace the origin's plan and checkout path.
pub struct MoveBindingPlan<'a> {
    pub project_root: &'a str,
    pub plan_json: &'a str,
    pub plan_identity: &'a str,
}

struct CarriedRow {
    table: &'static Table,
    key: String,
    values: Row,
}

pub struct MoveContent {
    private_files: Vec<PrivateFile>,
    rows: Vec<CarriedRow>,
    binding: usize,
    blobs: Vec<MoveBlob>,
    origin_machine_id: String,
    cut_id: String,
    inbox_hold_started_at_ms: Option<i64>,
    frozen_at_ms: Option<i64>,
    chat_switches: Vec<ChatSwitch>,
    ask_extras: BTreeMap<String, super::AskExtras>,
    tools_chosen: Option<bool>,
}

pub(super) fn invalid(reason: impl Into<String>) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        reason.into(),
    )))
}

fn key(values: &Row, columns: &str) -> rusqlite::Result<String> {
    let parts = columns
        .split(',')
        .map(|column| {
            values
                .get(column)
                .filter(|value| value.is_string() || value.is_i64())
                .ok_or_else(|| invalid(format!("missing or invalid move key column {column}")))
        })
        .collect::<rusqlite::Result<Vec<_>>>()?;
    serde_json::to_string(&parts).map_err(json_error)
}

fn text<'a>(row: &'a Row, column: &str) -> rusqlite::Result<&'a str> {
    row.get(column)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(format!("missing move text column {column}")))
}

fn matches(row: &Row, col: &str, expected: &str) -> bool {
    row.get(col).and_then(Value::as_str) == Some(expected)
}

fn null(row: &Row, col: &str) -> bool {
    row.get(col).is_some_and(Value::is_null)
}

fn resume_carried_item(
    row: &mut Row,
    start: i64,
    resume_after: i64,
    now: i64,
) -> rusqlite::Result<()> {
    let Some(expiry) = row.get("expires_at_ms").and_then(Value::as_i64) else {
        return Ok(());
    };
    let created = row
        .get("created_at_ms")
        .and_then(Value::as_i64)
        .ok_or_else(|| invalid("missing carried inbox creation time"))?;
    let paused_at = created.max(start);
    let resume_after = paused_at.max(resume_after);
    if expiry > paused_at && now > resume_after {
        let expiry = Value::from(expiry.saturating_add(now.saturating_sub(resume_after)));
        let mut notice: Value =
            serde_json::from_str(text(row, "notice_json")?).map_err(json_error)?;
        notice["expires_at_ms"] = expiry.clone();
        row.insert("notice_json".into(), Value::from(notice.to_string()));
        row.insert("expires_at_ms".into(), expiry);
    }
    Ok(())
}

impl MoveContent {
    /// Decode the row frames in stream order. The transport verifies the stream
    /// digest and stages the bytes for `blobs()` before applying the rows.
    pub fn decode<'a>(
        header: &MoveHeader,
        frames: impl IntoIterator<Item = &'a [u8]>,
    ) -> rusqlite::Result<Self> {
        Self::decode_with_formats(header, frames, &READ_FORMATS)
    }

    #[cfg(feature = "test-support")]
    pub fn decode_v2_fixture<'a>(
        header: &MoveHeader,
        frames: impl IntoIterator<Item = &'a [u8]>,
    ) -> rusqlite::Result<Self> {
        Self::decode_with_formats(header, frames, &[super::FORMAT_V1, FORMAT_V2])
    }

    fn decode_with_formats<'a>(
        header: &MoveHeader,
        frames: impl IntoIterator<Item = &'a [u8]>,
        readable: &[&str],
    ) -> rusqlite::Result<Self> {
        if !readable.contains(&header.format.as_str()) {
            return Err(invalid("This build cannot read that agent-data format."));
        }
        chat_switches::check(&header.chat_switches).map_err(invalid)?;
        let mut rows = Vec::new();
        let mut counts = BTreeMap::new();
        let mut identities = BTreeSet::new();
        let mut board_alternates = BTreeSet::new();
        let mut review_asks = BTreeSet::new();
        let mut binding = None;
        let mut blobs = BTreeMap::new();
        let mut files = private_files::Rows::new(header)?;
        let agent = &header.agent_id;
        for frame in frames {
            let Record { table, mut row } = serde_json::from_slice(frame).map_err(json_error)?;
            if table == super::PRIVATE_FILES {
                files.push(row, &mut counts)?;
                continue;
            }
            let table = membership::table(&table)?;
            let scoped = match table.name {
                "persona_active_revision" => matches(&row, "target", &format!("agent:{agent}")),
                "persona_source_revision" => text(&row, "template_bundle_json").is_ok(),
                "wake_policy" | "wake_schedule" => {
                    matches(&row, "scope_kind", "agent") && matches(&row, "scope_key", agent)
                }
                "inbox_dnd_interval" => {
                    matches(&row, "agent_id", agent) && null(&row, "ended_at_ms")
                }
                "inbox_dnd_layer" => {
                    matches(&row, "agent_id", agent) && !matches(&row, "layer", "move_hold")
                }
                "inbox_move_hold_claim" => {
                    matches(&row, "agent_id", agent) && matches(&row, "claim", "person")
                }
                "runner_head_binding" => {
                    binding = Some(rows.len());
                    matches(&row, "agent_id", agent)
                        && matches(&row, "runner_module", &header.runner_module)
                        && matches(&row, "native_session", &header.native_session)
                        && matches(&row, "harness", &header.harness)
                }
                "ask_requests" => matches(&row, "asker_agent_id", agent) && null(&row, "task_id"),
                "ask_tool_completion" => null(&row, "state"),
                "ask_artifact" | "ask_artifact_replacement" | "ask_photo_response" => true,
                "ask_kept_for_later" | "ask_stale_nudge" => header.carries_configuration(),
                "review_round" | "review_note" | "review_reply" | "review_send"
                | "review_event" => true,
                "inbox_item" => {
                    matches(&row, "target_kind", "head")
                        && matches(&row, "target_id", agent)
                        && matches(&row, "state", "pending")
                        && matches(&row, "notice_state", "unnamed")
                        && null(&row, "attempt_id")
                        && null(&row, "notice_attempt_id")
                        && (header.carries_v4_rows() && matches(&row, "family", "room_lifecycle")
                            || !rooms::is_room(
                                text(&row, "family")?,
                                &serde_json::from_str(text(&row, "source_json")?)
                                    .map_err(json_error)?,
                            ))
                }
                "inbox_receipt" => {
                    matches(&row, "target_kind", "head") && matches(&row, "target_id", agent)
                }
                "agent_delivery" => {
                    (header.format == FORMAT_V2 || header.carries_configuration())
                        && matches(&row, "agent_id", agent)
                        && delivery_body(&row).is_ok()
                }
                "agent_configuration"
                | "agent_configuration_item"
                | "agent_configuration_request"
                | "agent_catalog_flow_desired"
                | "agent_catalog_flow_outcome"
                | "agent_legacy_flow_rewrite" => {
                    header.carries_configuration() && matches(&row, "agent_id", agent)
                }
                "agent_purpose" => header.carries_v4_rows() && matches(&row, "agent_id", agent),
                "user_notice_mute" => header.carries_v4_rows() && mutes_own(&row, agent)?,
                "agent_local_persona" => {
                    header.carries_configuration()
                        && matches(&row, "agent_id", agent)
                        && local_persona_bytes(&row)?.checked_package().is_some()
                }
                "artifact" => {
                    if let Some(digest) = row.get("digest").and_then(Value::as_str) {
                        if digest.len() != 64
                            || !digest
                                .bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                        {
                            return Err(invalid("invalid carried blob digest"));
                        }
                        let size = row
                            .get("byte_count")
                            .and_then(Value::as_u64)
                            .ok_or_else(|| invalid("invalid carried blob size"))?;
                        if blobs
                            .insert(digest.to_owned(), size)
                            .is_some_and(|prior| prior != size)
                        {
                            return Err(invalid("carried blob sizes disagree"));
                        }
                    }
                    row.get("sealed").and_then(Value::as_i64) == Some(1)
                }
                name if board::is_table(name) => matches(&row, "agent", agent),
                _ => matches(&row, "agent_id", agent),
            };
            if !scoped {
                return Err(invalid(format!(
                    "{} is outside the carried scope",
                    table.name
                )));
            }
            match table.name {
                "ask_requests" => {
                    if row.get("filing_head_agent_id").is_some_and(|value| {
                        !value.is_null()
                            && !value
                                .as_str()
                                .is_some_and(|id| id.is_empty() || id == agent)
                    }) {
                        return Err(invalid("filing_head_agent_id"));
                    }
                    // Snapshots omit unset routing fields. Older archives lack both fields.
                    for column in ASK_ROUTING_COLUMNS {
                        row.entry(column.into()).or_insert(Value::Null);
                    }
                    row.entry("filing_head_agent_id".into())
                        .or_insert(Value::Null);
                }
                "agent_configuration" => {
                    // V3 archives made before incarnation tracking carry only the old version.
                    if let Some(version) = row.remove("persona_version") {
                        if !version.is_string() || row.contains_key("persona_incarnation") {
                            return Err(invalid(
                                "unexpected columns for carried agent_configuration",
                            ));
                        }
                        row.insert("persona_incarnation".into(), Value::Null);
                    }
                    // V3 snapshots can omit unset persona options, but import
                    // validation compares rows against the full carried column set.
                    if header.format == super::FORMAT_V3 {
                        row.entry("options_json".into()).or_insert(Value::Null);
                    }
                    let level = row.entry("autonomy_level".into()).or_insert(Value::Null);
                    if !level.is_null()
                        && !level
                            .as_f64()
                            .is_some_and(|level| (0.0..=1.0).contains(&level))
                    {
                        return Err(invalid("autonomy_level"));
                    }
                    row.entry("autonomy_only".into()).or_insert(Value::from(0));
                }
                "agent_configuration_item" => {
                    row.entry("incarnation".into()).or_insert(Value::Null);
                    // Older V3 archives predate the catalog flow classification.
                    row.entry("legacy_catalog_flow".into())
                        .or_insert(Value::from(0));
                    if !null(&row, "unticked_tools_json") {
                        let tools: Vec<String> =
                            serde_json::from_str(text(&row, "unticked_tools_json")?)
                                .map_err(json_error)?;
                        if !valid_tool_names(&tools) {
                            return Err(invalid("An unticked tool name is empty."));
                        }
                    }
                }
                "agent_configuration_request" => {
                    // Keep the entire receipt: after a move the destination needs
                    // the original request fingerprint to recognize a retry.
                    StoredConfigurationReceipt::decode(text(&row, "outcome_json")?)
                        .map_err(json_error)?;
                }
                _ => {}
            }
            // The open interval is scoped by agent on the wire. Events have no
            // wire identity: even identical frames are distinct stream entries.
            let key = if table.name == "user_notice_mute" {
                serde_json::json!([
                    row["sender_kind"],
                    row["sender_id"],
                    row.get("scope"),
                    row.get("prefix")
                ])
                .to_string()
            } else {
                key(
                    &row,
                    match table.name {
                        "inbox_dnd_interval" => "agent_id",
                        "review_event" => "review_id",
                        _ => table.key,
                    },
                )?
            };
            if table.name != "review_event" && !identities.insert((table.name, key.clone())) {
                return Err(invalid(format!("duplicate {} row", table.name)));
            }
            if let Some((columns, _)) = board::alternate_key(table.name, &row) {
                if !board_alternates.insert((table.name, self::key(&row, columns)?)) {
                    return Err(invalid(format!(
                        "duplicate carried {} alternate key",
                        table.name
                    )));
                }
            }
            if let Some((other, columns)) = board::exclusive_key(table.name) {
                if identities.contains(&(other, self::key(&row, columns)?)) {
                    return Err(invalid(format!(
                        "carried {} id conflicts with {other}",
                        table.name
                    )));
                }
            }
            if let Some((parent, columns)) = board::parent(table.name) {
                if !identities.contains(&(parent, self::key(&row, columns)?)) {
                    return Err(invalid(format!(
                        "{} must follow its carried {parent}",
                        table.name
                    )));
                }
            }
            *counts.entry(table.name.to_owned()).or_insert(0) += 1;
            rows.push(CarriedRow {
                table,
                key,
                values: row,
            });
        }
        if counts != header.counts {
            return Err(invalid("carried row counts differ from move header"));
        }
        let binding = binding.ok_or_else(|| invalid("move has no runner head binding"))?;
        let pointer = rows
            .iter()
            .find(|r| r.table.name == "persona_active_revision");
        let revision = rows
            .iter()
            .filter(|r| r.table.name == "persona_source_revision")
            .collect::<Vec<_>>();
        match (pointer, revision.as_slice()) {
            (None, []) => {}
            (Some(pointer), [revision])
                if pointer.values.get("source_revision_hash")
                    == revision.values.get("source_revision_hash")
                    && pointer.values.get("role") == revision.values.get("role") => {}
            _ => {
                return Err(invalid(
                    "carried persona pointer and source revision disagree",
                ))
            }
        }
        for record in &rows {
            let parent = match record.table.name {
                "ask_artifact"
                | "ask_artifact_replacement"
                | "ask_photo_response"
                | "ask_tool_completion"
                | "ask_kept_for_later"
                | "ask_stale_nudge" => Some(("ask_requests", "request_id")),
                "agent_configuration_item" | "agent_configuration_request" => {
                    Some(("agent_configuration", "agent_id"))
                }
                "inbox_receipt" => Some(("inbox_item", "item_id")),
                "review" if !null(&record.values, "ask_request_id") => {
                    if !review_asks.insert(key(&record.values, "ask_request_id")?) {
                        return Err(invalid("duplicate carried review for an ask"));
                    }
                    Some(("ask_requests", "ask_request_id"))
                }
                "review_round" | "review_send" | "review_event" => Some(("review", "review_id")),
                "review_note" => Some(("review_round", "review_id,round")),
                "review_reply" => Some(("review_note", "review_id,note_id")),
                _ => None,
            };
            if let Some((table, column)) = parent {
                if !identities.contains(&(table, key(&record.values, column)?)) {
                    return Err(invalid(format!(
                        "{} has no carried {table}",
                        record.table.name
                    )));
                }
            }
        }
        let private_files = files.finish(&blobs)?;
        let blobs = blobs
            .into_iter()
            .map(|(digest, byte_count)| MoveBlob { digest, byte_count })
            .collect();
        Ok(Self {
            private_files,
            rows,
            binding,
            blobs,
            origin_machine_id: header.origin_machine_id.clone(),
            cut_id: header.cut_id.clone(),
            inbox_hold_started_at_ms: header.inbox_hold_started_at_ms,
            frozen_at_ms: header.frozen_at_ms,
            chat_switches: header.chat_switches.clone(),
            ask_extras: header.ask_extras.clone(),
            tools_chosen: header.tools_chosen,
        })
    }

    pub fn private_files(&self) -> &[PrivateFile] {
        &self.private_files
    }

    /// Wire-column values for composing the destination runner plan.
    pub fn runner_binding(&self) -> &BTreeMap<String, Value> {
        &self.rows[self.binding].values
    }

    pub fn blobs(&self) -> &[MoveBlob] {
        &self.blobs
    }

    /// Check row identities without changing live state. Caller checks identity,
    /// residence and other import preconditions in the same read snapshot.
    pub fn check_collisions(&self, c: &Connection) -> rusqlite::Result<Option<MoveCollision>> {
        self.check_import_collisions(c, false, &[])
    }

    /// `replaced` names carried tables whose existing local row the import
    /// deletes before writing, so a row there is not a collision.
    pub(super) fn check_import_collisions(
        &self,
        c: &Connection,
        archive: bool,
        replaced: &[&str],
    ) -> rusqlite::Result<Option<MoveCollision>> {
        let mut column_sets = BTreeMap::new();
        for row in &self.rows {
            let table = row.table;
            let columns = match column_sets.entry(table.name) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(wire_columns(c, table)?)
                }
            };
            if row.values.len() != columns.len()
                || !row.values.keys().all(|name| columns.contains(name))
            {
                return Err(invalid(format!(
                    "unexpected columns for carried {}",
                    table.name
                )));
            }
            let collides = if replaced.contains(&table.name) {
                false
            } else if archive && table.name == "runner_head_binding" {
                membership::project(c, table, &row.key)
                    .optional()?
                    .is_some_and(|local| local != row.values)
            } else {
                row.collides(c)?
            };
            if collides {
                return Ok(Some(MoveCollision {
                    table: table.name,
                    key: row.key.clone(),
                }));
            }
        }
        self.chat_switch_collision(c)
    }

    fn chat_switch_collision(&self, c: &Connection) -> rusqlite::Result<Option<MoveCollision>> {
        let agent = text(self.runner_binding(), "agent_id")?;
        Ok(
            chat_switches::collision(c, agent, &self.chat_switches)?.map(|key| MoveCollision {
                table: chat_switches::SUBJECT,
                key,
            }),
        )
    }

    /// Every row that `check_import_collisions` would refuse, instead of only
    /// the first, each with a short reason. A carried row whose columns do not
    /// match this schema is listed too: the import fails on it with an error
    /// rather than a collision. Used to explain an import refusal in full.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn all_import_collisions(
        &self,
        c: &Connection,
        archive: bool,
        replaced: &[&str],
    ) -> rusqlite::Result<Vec<(MoveCollision, &'static str)>> {
        let mut column_sets = BTreeMap::new();
        let mut found = Vec::new();
        for row in &self.rows {
            let table = row.table;
            let columns = match column_sets.entry(table.name) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(wire_columns(c, table)?)
                }
            };
            let collision = || MoveCollision {
                table: table.name,
                key: row.key.clone(),
            };
            if row.values.len() != columns.len()
                || !row.values.keys().all(|name| columns.contains(name))
            {
                found.push((
                    collision(),
                    "carried columns differ from this computer's schema; the import fails with an error",
                ));
                continue;
            }
            let reason = if replaced.contains(&table.name) {
                None
            } else if archive && table.name == "runner_head_binding" {
                membership::project(c, table, &row.key)
                    .optional()?
                    .is_some_and(|local| local != row.values)
                    .then_some("the local binding differs from the archived one")
            } else {
                row.collides(c)?.then_some(match table.name {
                    "persona_source_revision" => {
                        "a local revision with this hash has a different role, payload or template"
                    }
                    "artifact" => "a local artifact with this id has a different file",
                    _ => "a local row already holds this key or another unique key of the row",
                })
            };
            if let Some(reason) = reason {
                found.push((collision(), reason));
            }
        }
        if let Some(collision) = self.chat_switch_collision(c)? {
            found.push((collision, "another agent's harness switch has this id"));
        }
        Ok(found)
    }

    /// Write the carried rows after their blob files are published. On SQL error
    /// the caller must roll back. Identity and residence are the caller's to update.
    pub fn apply(
        &self,
        tx: &Transaction<'_>,
        plan: &MoveBindingPlan<'_>,
        now: i64,
    ) -> rusqlite::Result<Result<(), MoveCollision>> {
        self.apply_import(tx, plan, now, None)
    }

    pub(super) fn apply_import(
        &self,
        tx: &Transaction<'_>,
        plan: &MoveBindingPlan<'_>,
        now: i64,
        archive: Option<&str>,
    ) -> rusqlite::Result<Result<(), MoveCollision>> {
        if let Some(collision) = self.check_import_collisions(tx, archive.is_some(), &[])? {
            return Ok(Err(collision));
        }
        let agent = text(self.runner_binding(), "agent_id")?;
        tx.execute(
            "DELETE FROM agent_legacy_flow_rewrite WHERE agent_id=?1",
            [agent],
        )?;
        let known = known_here::make_room(tx, agent, &self.rows, now)?;
        // Artifacts precede their referencing rows. Preserve relative order of
        // all other records, in particular inbox items and review events with fresh sequences.
        for row in self.rows.iter().filter(|r| r.table.name == "artifact") {
            if row.apply_artifact(tx, now)? {
                row.insert(tx, &attachments::without_source(row))?;
            }
        }
        let person = self
            .rows
            .iter()
            .find(|r| r.table.name == "inbox_move_hold_claim");
        let episode = self
            .rows
            .iter()
            .find(|r| r.table.name == "inbox_dnd_interval");
        let episode_started = known
            .dnd_started_at_ms
            .or_else(|| episode?.values["started_at_ms"].as_i64());
        // Local claims end at the move. A carried person claim will resume the
        // earlier part of the pause at its own deadline or on clear.
        let resumed_after = match person {
            Some(row) => row.values["until_ms"].as_i64(),
            None => self.inbox_hold_started_at_ms,
        };
        let copies = attachments::settle_copies(&self.rows);
        for row in self.rows.iter().filter(|r| r.table.name != "artifact") {
            if row.table.name == "agent_local_persona" {
                local_persona::import_pin(
                    tx,
                    text(&row.values, "agent_id")?,
                    &local_persona_bytes(&row.values)?,
                    now,
                )?;
            } else if row.table.name == "persona_source_revision" {
                row.apply_persona_revision(tx)?;
            } else if row.table.name == "persona_active_revision" {
                self.activate_persona(tx, row, now, archive)?;
            } else if row.table.name == "runner_head_binding" {
                if archive.is_some() && tx.execute(
                    "UPDATE runner_head_binding SET project_root=?2,
                        host_started_at_ms=NULL, adopted_at_ms=NULL, updated_at_ms=?3 WHERE agent_id=?1",
                    params![text(&row.values, "agent_id")?, plan.project_root, now],
                )? != 0 {
                    continue;
                }
                let mut values = row.values.clone();
                values.extend([
                    ("project_root".into(), Value::from(plan.project_root)),
                    ("plan_json".into(), Value::from(plan.plan_json)),
                    ("plan_identity".into(), Value::from(plan.plan_identity)),
                    ("created_at_ms".into(), Value::from(now)),
                    ("updated_at_ms".into(), Value::from(now)),
                ]);
                row.insert(tx, &values)?;
            } else if matches!(row.table.name, "inbox_item" | "inbox_receipt")
                && known.read.contains(text(&row.values, "item_id")?)
            {
                continue;
            } else if row.table.name == "inbox_dnd_interval" && known.dnd_started_at_ms.is_some() {
                continue;
            } else if row.table.name == "inbox_item" {
                let mut values = row.values.clone();
                let source =
                    serde_json::from_str(text(&values, "source_json")?).map_err(json_error)?;
                let next_step = crate::inbox::runner_delivery::wakes_next_step(
                    text(&values, "family")?,
                    &source,
                );
                values.insert("runner_next_step".into(), Value::from(i64::from(next_step)));
                if let (Some(start), Some(resumed_after)) =
                    (self.inbox_hold_started_at_ms, resumed_after)
                {
                    // The episode's release credits peer messages for its whole
                    // duration. Here they get only move time before it began.
                    let resume_until = if matches(&values, "family", "peer_message")
                        && values["dnd_exempt"].as_i64() == Some(0)
                    {
                        episode_started.map_or(now, |started| now.min(started))
                    } else {
                        now
                    };
                    resume_carried_item(&mut values, start, resumed_after, resume_until)?;
                }
                if known.outdated.contains(text(&values, "item_id")?) {
                    values.extend([
                        ("state".into(), Value::from("retired")),
                        ("retired_reason".into(), Value::from("replaced")),
                        ("terminal_at_ms".into(), Value::from(now)),
                    ]);
                }
                row.insert(tx, &values)?;
            } else if row.table.name == "ask_requests" {
                let mut values = row.values.clone();
                if let Some(frozen_at) = self.frozen_at_ms {
                    waiting_default::keep_time_left(&mut values, frozen_at, now);
                }
                row.insert(tx, &values)?;
            } else if row.table.name == "ask_artifact" {
                let mut values = row.values.clone();
                if let Some((column, value)) = copies.get(row.key.as_str()) {
                    values.insert((*column).into(), value.clone());
                }
                row.insert(tx, &values)?;
            } else {
                row.insert(tx, &row.values)?;
                if row.table.name == "agent_configuration" {
                    if let Some(chosen) = self.tools_chosen {
                        tx.execute(
                            "UPDATE agent_configuration SET tools_chosen=?2 WHERE agent_id=?1",
                            params![agent, chosen],
                        )?;
                    }
                }
                if row.table.name == "inbox_move_hold_claim" {
                    crate::inbox::install_imported_move_hold(
                        tx,
                        text(&row.values, "agent_id")?,
                        now,
                    )?;
                }
            }
        }
        let binding = self.runner_binding();
        let current = ChatName {
            runner_module: text(binding, "runner_module")?.into(),
            harness: text(binding, "harness")?.into(),
            session: text(binding, "native_session")?.into(),
        };
        chat_switches::arrive(tx, agent, &current, &self.chat_switches, plan.project_root)?;
        for row in self.rows.iter().filter(|r| r.table.name == "ask_requests") {
            let ask = text(&row.values, "request_id")?;
            if let Some(extras) = self.ask_extras.get(ask) {
                super::ask_extras::arrive(tx, ask, extras)?;
            }
        }
        for row in self.rows.iter().filter(|r| {
            r.table.name == "ask_requests" && matches(&r.values, "recipient_kind", "supervisor")
        }) {
            crate::ask::supervisor::reroute_carried_ask(
                tx,
                text(&row.values, "asker_agent_id")?,
                text(&row.values, "request_id")?,
                now,
            )?;
        }
        // A hold whose only claim is `restart` (a restart window's) stays on the old
        // computer. An imported episode stays open only if a do-not-disturb layer
        // covers the head at its destination.
        if let Some(row) = episode {
            crate::inbox::claim::end_uncovered_imported_dnd_interval(
                tx,
                text(&row.values, "agent_id")?,
                now,
            )?;
        }
        Ok(Ok(()))
    }

    fn activate_persona(
        &self,
        tx: &Transaction<'_>,
        row: &CarriedRow,
        now: i64,
        archive: Option<&str>,
    ) -> rusqlite::Result<()> {
        let id = crate::mint_id(tx, "persona_move")?;
        let target = text(&row.values, "target")?;
        let role = text(&row.values, "role")?;
        let revision = text(&row.values, "source_revision_hash")?;
        let reason = match archive {
            Some(id) => format!("Restored from archive {id}"),
            None => format!(
                "Moved from computer {} (move {})",
                self.origin_machine_id, self.cut_id
            ),
        };
        tx.execute(
            "INSERT INTO persona_activation_event VALUES (?1,'operator',?2,?3,?4,?5)",
            params![
                id,
                if archive.is_some() {
                    "agent-archive"
                } else {
                    "agent-move"
                },
                target,
                now,
                reason,
            ],
        )?;
        tx.execute(
            "INSERT INTO persona_activation_change VALUES (?1,0,?2,?3,NULL,?4)",
            params![id, target, role, revision],
        )?;
        let mut values = row.values.clone();
        values.insert("activation_id".into(), Value::from(id));
        values.insert("updated_at".into(), Value::from(now));
        row.insert(tx, &values)
    }
}

/// Whether the muted sender is the head itself or a flow of its own. A flow's id
/// is computed from its package and its head, so it is the same on every computer.
fn mutes_own(row: &Row, agent: &str) -> rusqlite::Result<bool> {
    let sender = text(row, "sender_id")?;
    Ok(match text(row, "sender_kind")? {
        "agent" => sender == agent,
        "flow" => sender.rsplit_once('_').is_some_and(|(package, _)| {
            crate::flow_instance::instance_flow_id(package, agent) == sender
        }),
        _ => false,
    })
}

fn local_persona_bytes(row: &Row) -> rusqlite::Result<LocalPersonaBytes> {
    Ok(LocalPersonaBytes {
        digest: text(row, "digest")?.into(),
        package_json: text(row, "package_json")?.into(),
    })
}

fn wire_columns(c: &Connection, table: &Table) -> rusqlite::Result<BTreeSet<String>> {
    let mut columns: BTreeSet<_> = c
        .prepare_cached(&format!(
            "SELECT {} FROM {} r LIMIT 0",
            table.columns,
            table.sql_name()
        ))?
        .column_names()
        .into_iter()
        .filter(|column| !super::is_left_out_of_rows(table.name, column))
        .map(str::to_owned)
        .collect();
    if table.name == "inbox_item" {
        columns.remove("insert_seq");
    }
    if table.name == "runner_head_observation" {
        columns.retain(|name| matches!(name.as_str(), "agent_id" | "observation_json"));
    }
    Ok(columns)
}

impl CarriedRow {
    fn reusable_artifact(&self, c: &Connection) -> rusqlite::Result<Option<bool>> {
        let existing = membership::project(c, self.table, &self.key).optional()?;
        Ok(existing.map(|row| {
            // Digest equality identifies files. Links have no digest, so only
            // an identical link qualifies for reuse rather than overwriting it.
            if self.values.get("digest").is_some_and(Value::is_string) {
                row.get("digest") == self.values.get("digest")
            } else {
                row == self.values
            }
        }))
    }

    fn collides(&self, c: &Connection) -> rusqlite::Result<bool> {
        let table = self.table;
        let (predicate, primary_key) = match table.name {
            // A computer could mark a Fonso's old flow choices as handled while the
            // Fonso lived elsewhere. That mark holds nothing of the Fonso's own, and
            // `apply_import` replaces it with what was carried.
            //
            // A purpose here is one the Fonso left behind when it moved away. The
            // carried one is newer and replaces it.
            //
            // A mute here is the same person's. `insert` keeps the longer one.
            "agent_runtime"
            | "review_event"
            | "agent_legacy_flow_rewrite"
            | "agent_purpose"
            | "user_notice_mute" => return Ok(false),
            // `known_here` makes room for these.
            "inbox_receipt"
            | "inbox_dnd_interval"
            | "inbox_dnd_layer"
            | "inbox_move_hold_claim" => return Ok(false),
            "agent_configuration" => {
                let agent = text(&self.values, "agent_id")?;
                return Ok(membership::project(c, table, &self.key)
                    .optional()?
                    .is_some()
                    && !known_here::unused_configuration(c, agent)?);
            }
            // The same id with another request is another message.
            "agent_delivery" => {
                const REQUEST: &str = "canonical_request_hash";
                return Ok(membership::project(c, table, &self.key)
                    .optional()?
                    .is_some_and(|local| local.get(REQUEST) != self.values.get(REQUEST)));
            }
            "persona_source_revision" => {
                // The row is content-addressed: other agents on this computer
                // may already hold the same revision. Only its content decides
                // whether it clashes; `created_at` records when each computer
                // first stored it and differs between computers.
                const CONTENT: [&str; 4] = [
                    "role",
                    "payload_json",
                    "template_bundle_digest",
                    "template_bundle_json",
                ];
                let revision = membership::project(c, table, &self.key).optional()?;
                let template: Option<String> = c
                    .query_row(
                        "SELECT source_utf8 FROM persona_source_content WHERE digest=?1",
                        [text(&self.values, "template_bundle_digest")?],
                        |r| r.get(0),
                    )
                    .optional()?;
                return Ok(revision.is_some_and(|revision| {
                    CONTENT
                        .iter()
                        .any(|column| revision.get(*column) != self.values.get(*column))
                }) || template.is_some_and(|template| {
                    self.values["template_bundle_json"].as_str() != Some(&template)
                }));
            }
            "artifact" => return Ok(self.reusable_artifact(c)? == Some(false)),
            _ => (table.key_predicate(), &self.key),
        };
        let exists = |predicate: &str, key: &str| {
            c.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM {} WHERE {predicate})",
                    table.sql_name()
                ),
                [key],
                |r| r.get::<_, bool>(0),
            )
        };
        if exists(&predicate, primary_key)? {
            return Ok(true);
        }
        if let Some((other, columns)) = board::exclusive_key(table.name) {
            let other = membership::table(other)?;
            if c.query_row(
                &format!(
                    "SELECT EXISTS(SELECT 1 FROM {} WHERE {})",
                    other.name,
                    other.key_predicate()
                ),
                [key(&self.values, columns)?],
                |r| r.get::<_, bool>(0),
            )? {
                return Ok(true);
            }
        }
        let alternate = match table.name {
            "ask_artifact" => Some(("request_id,artifact_id", "")),
            "review" if !null(&self.values, "ask_request_id") => Some(("ask_request_id", "")),
            _ => board::alternate_key(table.name, &self.values),
        };
        if let Some((columns, suffix)) = alternate {
            let predicate = columns
                .split(',')
                .enumerate()
                .map(|(i, col)| format!("{col}=json_extract(?1,'$[{i}]')"))
                .collect::<Vec<_>>()
                .join(" AND ");
            return exists(
                &format!("{predicate}{suffix}"),
                &key(&self.values, columns)?,
            );
        }
        Ok(false)
    }

    fn apply_artifact(&self, tx: &Transaction<'_>, now: i64) -> rusqlite::Result<bool> {
        if self.reusable_artifact(tx)? == Some(true) {
            return Ok(false);
        }
        if let Some(digest) = self.values.get("digest").and_then(Value::as_str) {
            let size = self
                .values
                .get("byte_count")
                .and_then(Value::as_u64)
                .ok_or_else(|| invalid("invalid carried blob size"))?;
            let updated = tx.execute("INSERT INTO artifact_blob(digest,byte_count,refcount,created_at) VALUES(?1,?2,1,?3)
                ON CONFLICT(digest) DO UPDATE SET refcount=refcount+1 WHERE byte_count=excluded.byte_count", params![digest, crate::sql_int::bind(size)?, now])?;
            if updated != 1 {
                return Err(invalid("existing blob has a different byte count"));
            }
        }
        Ok(true)
    }

    fn apply_persona_revision(&self, tx: &Transaction<'_>) -> rusqlite::Result<()> {
        let mut values = self.values.clone();
        let digest = text(&values, "template_bundle_digest")?;
        tx.execute("INSERT INTO persona_source_content(digest,source_utf8) VALUES (?1,?2) ON CONFLICT(digest) DO NOTHING",
            params![digest, text(&values, "template_bundle_json")?])?;
        if membership::project(tx, self.table, &self.key)
            .optional()?
            .is_none()
        {
            values.remove("template_bundle_json");
            self.insert(tx, &values)?;
        }
        Ok(())
    }

    fn insert(&self, tx: &Transaction<'_>, row: &Row) -> rusqlite::Result<()> {
        let mut columns = row.keys().map(String::as_str).collect::<Vec<_>>();
        let mut placeholders = vec!["?"; columns.len()];
        let update = if matches!(self.table.name, "agent_runtime" | "agent_purpose") {
            let assignments = columns
                .iter()
                .filter(|name| **name != "agent_id")
                .map(|name| format!("{name}=excluded.{name}"))
                .collect::<Vec<_>>()
                .join(",");
            format!(" ON CONFLICT(agent_id) DO UPDATE SET {assignments}")
        } else if self.table.name == "user_notice_mute" {
            columns.push("id");
            placeholders.push(
                "(SELECT last_id+1 FROM user_notice_id_floor WHERE table_name='user_notice_mute')",
            );
            " ON CONFLICT DO UPDATE SET until=CASE
                WHEN user_notice_mute.until IS NULL OR excluded.until IS NULL THEN NULL
                ELSE max(user_notice_mute.until,excluded.until) END"
                .into()
        } else {
            String::new()
        };
        let values = row
            .iter()
            .map(|(name, value)| {
                if self.table.name == "agent_delivery" && name == "canonical_body_bytes" {
                    delivery_body(row).map(SqlValue::Blob)
                } else {
                    sql_value(value)
                }
            })
            .collect::<rusqlite::Result<Vec<_>>>()?;
        tx.execute(
            &format!(
                "INSERT INTO {}({}) VALUES({}){update}",
                self.table.name,
                columns.join(","),
                placeholders.join(",")
            ),
            params_from_iter(values),
        )?;
        Ok(())
    }
}

fn delivery_body(row: &Row) -> rusqlite::Result<Vec<u8>> {
    STANDARD
        .decode(text(row, "canonical_body_bytes")?)
        .map_err(|error| invalid(error.to_string()))
}

fn sql_value(value: &Value) -> rusqlite::Result<SqlValue> {
    Ok(match value {
        Value::Null => SqlValue::Null,
        Value::String(text) => SqlValue::Text(text.clone()),
        Value::Number(n) if n.is_i64() => SqlValue::Integer(n.as_i64().expect("checked i64")),
        Value::Number(n) if n.is_f64() => SqlValue::Real(n.as_f64().expect("checked f64")),
        _ => return Err(invalid("non-SQL scalar in carried row")),
    })
}
