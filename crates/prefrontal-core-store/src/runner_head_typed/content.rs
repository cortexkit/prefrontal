use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::error;
use crate::{AlfonsoCoreStore, CoreStoreError};

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn decode_body(bytes: &[u8]) -> rusqlite::Result<Value> {
    serde_json::from_slice(bytes).map_err(|err| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Blob, Box::new(err))
    })
}

/// Hashes and encodes a plan before opening a write transaction. The full bytes
/// are also used for the inline binding.
#[derive(Debug)]
pub struct PreparedPlan {
    key: String,
    identity: String,
    full: String,
    body: Vec<u8>,
    bundle_slots: String,
    bundles: BTreeMap<String, Vec<u8>>,
    pub(super) tool_definitions: Option<super::ToolDefinitions>,
    pub(super) route_projection: Option<super::RouteProjection>,
    pub(super) inherit_routes: bool,
    pub(super) absences: Option<BTreeMap<String, super::ProviderAbsence>>,
}

fn templates(plan: &mut Value) -> impl Iterator<Item = (usize, &mut Value)> {
    plan.get_mut("senders")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(slot, sender)| Some((slot, sender.get_mut("templates")?)))
}

impl PreparedPlan {
    pub fn content_key(plan: &Value) -> Result<String, CoreStoreError> {
        serde_json::to_vec(plan)
            .map(|bytes| digest(&bytes))
            .map_err(error)
    }

    /// Replace template lists with their bundle keys for local plan comparisons.
    /// The result is not a wire plan.
    pub fn comparison_body(plan: &Value) -> Result<Value, CoreStoreError> {
        let mut body = plan.clone();
        for (_, member) in templates(&mut body) {
            if member.as_array().is_some_and(|items| !items.is_empty()) {
                *member = Value::String(Self::content_key(member)?);
            }
        }
        Ok(body)
    }

    pub fn new(identity: &str, plan: &Value) -> Result<Self, CoreStoreError> {
        if !plan.is_object() {
            return Err(error("runner-head plan must be an object"));
        }
        let full = serde_json::to_string(plan).map_err(error)?;
        let mut body = plan.clone();
        let mut bundles = BTreeMap::new();
        let mut bundle_slots = Vec::new();
        for (slot, member) in templates(&mut body) {
            if member.as_array().is_some_and(|items| !items.is_empty()) {
                let bytes = serde_json::to_vec(member).map_err(error)?;
                let key = digest(&bytes);
                bundles.entry(key.clone()).or_insert(bytes);
                bundle_slots.push(slot);
                *member = Value::String(key);
            }
        }
        Ok(Self {
            key: digest(full.as_bytes()),
            identity: identity.to_owned(),
            full,
            body: serde_json::to_vec(&body).map_err(error)?,
            bundle_slots: super::encode(&bundle_slots).map_err(error)?,
            bundles,
            tool_definitions: None,
            route_projection: None,
            inherit_routes: false,
            absences: None,
        })
    }

    pub fn key(&self) -> &str {
        &self.key
    }
    pub fn identity(&self) -> &str {
        &self.identity
    }
    pub fn full_json(&self) -> &str {
        &self.full
    }

    pub fn with_tool_definitions(mut self, tools: Option<super::ToolDefinitions>) -> Self {
        self.tool_definitions = tools;
        self
    }

    pub fn with_route_projection(mut self, projection: Option<super::RouteProjection>) -> Self {
        self.route_projection = projection;
        self
    }

    /// Record, together with the plan a session starts with, the providers it
    /// goes without. `None` leaves the recorded absences as they are.
    pub fn with_absences(
        mut self,
        absences: Option<BTreeMap<String, super::ProviderAbsence>>,
    ) -> Self {
        self.absences = absences;
        self
    }

    pub fn with_inherited_routes(mut self) -> Self {
        self.inherit_routes = true;
        self
    }

    pub(super) fn insert(&self, conn: &Connection) -> rusqlite::Result<()> {
        if conn.execute(
            "INSERT OR IGNORE INTO runner_head_plan VALUES (?1,?2,?3,?4)",
            params![self.key, self.identity, self.body, self.bundle_slots],
        )? == 0
        {
            return Ok(());
        }
        for (key, bytes) in &self.bundles {
            conn.execute(
                "INSERT OR IGNORE INTO runner_head_template_bundle VALUES (?1,?2)",
                params![key, bytes],
            )?;
            conn.execute(
                "INSERT INTO runner_head_plan_bundle VALUES (?1,?2)",
                params![self.key, key],
            )?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum TextSnapshot {
    #[default]
    Absent,
    Unavailable,
    Item(String),
}

impl TextSnapshot {
    pub(super) fn from_sql(key: Option<String>) -> Self {
        match key {
            None => Self::Absent,
            Some(key) if key.is_empty() => Self::Unavailable,
            Some(key) => Self::Item(key),
        }
    }

    pub(super) fn sql(&self) -> Option<&str> {
        match self {
            Self::Absent => None,
            Self::Unavailable => Some(""),
            Self::Item(key) => Some(key),
        }
    }

    pub(super) fn ensure(
        &self,
        conn: &Connection,
        text: Option<&PreparedText>,
    ) -> rusqlite::Result<()> {
        if let Self::Item(key) = self {
            if let Some(text) = text.filter(|text| text.key() == key) {
                text.insert(conn)?;
            } else if !conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_head_text_item WHERE content_key=?1)",
                [key],
                |r| r.get::<_, bool>(0),
            )? {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct PreparedText {
    key: String,
    bytes: Vec<u8>,
}

impl PreparedText {
    pub fn new(items: &[Value]) -> Result<Self, CoreStoreError> {
        let bytes = serde_json::to_vec(items).map_err(error)?;
        Ok(Self {
            key: digest(&bytes),
            bytes,
        })
    }
    pub fn key(&self) -> &str {
        &self.key
    }
    pub fn snapshot(&self) -> TextSnapshot {
        TextSnapshot::Item(self.key.clone())
    }

    pub(super) fn insert(&self, conn: &Connection) -> rusqlite::Result<()> {
        conn.execute(
            "INSERT OR IGNORE INTO runner_head_text_item VALUES (?1,?2)",
            params![self.key, self.bytes],
        )?;
        Ok(())
    }
}

pub(super) fn comparison_body_in(conn: &Connection, key: &str) -> rusqlite::Result<Option<Value>> {
    conn.query_row(
        "SELECT body FROM runner_head_plan WHERE content_key=?1",
        [key],
        |r| decode_body(r.get_ref(0)?.as_blob()?),
    )
    .optional()
}

/// A stored plan as [`comparison_body_in`] reads it, with the identity it was
/// sent under.
pub(super) fn identified_body_in(
    conn: &Connection,
    key: &str,
) -> rusqlite::Result<Option<(Value, String)>> {
    conn.query_row(
        "SELECT body,plan_identity FROM runner_head_plan WHERE content_key=?1",
        [key],
        |r| Ok((decode_body(r.get_ref(0)?.as_blob()?)?, r.get(1)?)),
    )
    .optional()
}

fn text_item_in(conn: &Connection, key: &str) -> rusqlite::Result<Option<Value>> {
    conn.query_row(
        "SELECT body FROM runner_head_text_item WHERE content_key=?1",
        [key],
        |r| decode_body(r.get_ref(0)?.as_blob()?),
    )
    .map(Some)
}

pub(super) fn text_in(
    conn: &Connection,
    snapshot: &TextSnapshot,
) -> rusqlite::Result<Option<Value>> {
    match snapshot {
        TextSnapshot::Absent => Ok(None),
        TextSnapshot::Unavailable => Ok(Some(Value::Null)),
        TextSnapshot::Item(key) => text_item_in(conn, key),
    }
}

pub(super) fn text_hashes_in(
    conn: &Connection,
    snapshot: &TextSnapshot,
) -> rusqlite::Result<Value> {
    let TextSnapshot::Item(key) = snapshot else {
        return Ok(Value::Null);
    };
    conn.prepare_cached(
        "SELECT json_group_array(json_object('item', json_object('provider', value -> '$.item.provider'),
                    'sha256', value -> '$.sha256') ORDER BY key) FILTER (WHERE key IS NOT NULL)
         FROM runner_head_text_item LEFT JOIN json_each(CAST(body AS TEXT))
         WHERE content_key=?1 GROUP BY content_key",
    )?
    .query_row([key], |r| super::json(r, 0))
}

impl AlfonsoCoreStore {
    /// Read plan members for policy decisions and summaries without reading template bundles.
    pub fn runner_head_plan_comparison_body(
        &self,
        key: &str,
    ) -> Result<Option<Value>, CoreStoreError> {
        self.with_read(|conn| comparison_body_in(conn, key))
            .map_err(error)
    }

    pub fn expand_runner_head_plan(&self, key: &str) -> Result<Option<Value>, CoreStoreError> {
        self.with_read(|conn| self.expand_runner_head_plan_conn(conn, key))
            .map_err(error)
    }

    pub(super) fn expand_runner_head_plan_conn(
        &self,
        conn: &Connection,
        key: &str,
    ) -> rusqlite::Result<Option<Value>> {
        let body: Option<(Vec<u8>, Vec<usize>)> = conn
            .query_row(
                "SELECT body,bundle_slots FROM runner_head_plan WHERE content_key=?1",
                [key],
                |r| Ok((r.get(0)?, super::json(r, 1)?)),
            )
            .optional()?;
        let Some((body, slots)) = body else {
            return Ok(None);
        };
        #[cfg(feature = "test-support")]
        self.runner_head_plan_body_decodes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut plan = decode_body(&body)?;
        let mut bundles = BTreeMap::new();
        // Only slots that were extracted are references. All other members,
        // including string values in opaque input, must round-trip unchanged.
        for (slot, member) in templates(&mut plan) {
            if slots.binary_search(&slot).is_err() {
                continue;
            }
            let bundle_key = member.as_str().ok_or(rusqlite::Error::InvalidQuery)?;
            let bundle = match bundles.entry(bundle_key.to_owned()) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let body: Vec<u8> = conn.query_row(
                        "SELECT b.body FROM runner_head_plan_bundle e JOIN runner_head_template_bundle b
                         ON b.content_key=e.bundle_key WHERE e.plan_key=?1 AND e.bundle_key=?2",
                        params![key,bundle_key], |r| r.get(0),
                    )?;
                    #[cfg(feature = "test-support")]
                    self.runner_head_bundle_rows_read
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    entry.insert(decode_body(&body)?)
                }
            };
            *member = bundle.clone();
        }
        Ok(Some(plan))
    }

    /// Outer `None` is absent; JSON null is an explicit unavailable snapshot.
    pub fn read_runner_head_text(
        &self,
        snapshot: &TextSnapshot,
    ) -> Result<Option<Value>, CoreStoreError> {
        match snapshot {
            TextSnapshot::Absent => Ok(None),
            TextSnapshot::Unavailable => Ok(Some(Value::Null)),
            TextSnapshot::Item(key) => self
                .with_read(|conn| text_item_in(conn, key))
                .map_err(error),
        }
    }

    #[cfg(feature = "test-support")]
    pub fn runner_head_plan_body_decode_count(&self) -> usize {
        self.runner_head_plan_body_decodes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(feature = "test-support")]
    pub fn runner_head_bundle_row_read_count(&self) -> usize {
        self.runner_head_bundle_rows_read
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[derive(Default)]
pub(crate) struct Candidates {
    plans: BTreeSet<String>,
    text: BTreeSet<String>,
}

#[derive(Clone, Copy)]
enum PlanReferences {
    Replayable,
    AnyJournal,
}

impl PlanReferences {
    fn contains(self, conn: &Connection, key: &str) -> rusqlite::Result<bool> {
        let sql = match self {
            // Normal plan retention can discard bodies for history that cannot be replayed.
            // The last clause keeps the plan `head_program_plan` reads: a newer accepted
            // plan can wait on top of the one announced to the model.
            Self::Replayable => "SELECT
                EXISTS(SELECT 1 FROM runner_head_first_send WHERE plan_key=?1) OR
                EXISTS(SELECT 1 FROM runner_head_journal j JOIN runner_head_state s USING(agent_id)
                    WHERE j.plan_key=?1 AND (j.generation=s.applied_ref OR
                    (j.generation=s.reserved_generation AND j.outcome='unknown' AND j.request_json IS NOT NULL) OR
                    (j.outcome='accepted' AND (s.baseline_applied IS NULL OR
                       CASE WHEN s.baseline_accepted IS NULL THEN j.generation>s.baseline_applied
                            ELSE j.generation>=s.baseline_accepted END)) OR
                    j.generation=(SELECT n.generation FROM runner_head_journal n
                        WHERE n.agent_id=j.agent_id AND n.outcome='accepted'
                          AND n.generation>COALESCE(s.baseline_applied,s.applied_ref,0)
                          AND 'notes_until_rebuild' IN (n.policy,n.previous_policy)
                        ORDER BY n.generation DESC LIMIT 1)))",
            Self::AnyJournal => "SELECT
                EXISTS(SELECT 1 FROM runner_head_first_send WHERE plan_key=?1) OR
                EXISTS(SELECT 1 FROM runner_head_journal WHERE plan_key=?1)",
        };
        conn.prepare_cached(sql)?.query_row([key], |r| r.get(0))
    }
}

pub(super) fn delete_unreferenced_plan(conn: &Connection, key: &str) -> rusqlite::Result<()> {
    if !PlanReferences::AnyJournal.contains(conn, key)? {
        delete_plan(conn, key)?;
    }
    Ok(())
}

fn delete_plan(conn: &Connection, key: &str) -> rusqlite::Result<()> {
    conn.prepare_cached("DELETE FROM runner_head_plan WHERE content_key=?1")?
        .execute([key])?;
    Ok(())
}

pub(super) fn delete_unreferenced_bundle(conn: &Connection, key: &str) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "DELETE FROM runner_head_template_bundle WHERE content_key=?1 AND
         NOT EXISTS(SELECT 1 FROM runner_head_plan_bundle WHERE bundle_key=?1)",
    )?
    .execute([key])?;
    Ok(())
}

pub(super) fn delete_unreferenced_text(conn: &Connection, key: &str) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "DELETE FROM runner_head_text_item WHERE content_key=?1 AND
         NOT EXISTS(SELECT 1 FROM runner_head_journal WHERE snapshot_key=?1) AND
         NOT EXISTS(SELECT 1 FROM runner_head_journal WHERE archived_snapshot_key=?1) AND
         NOT EXISTS(SELECT 1 FROM runner_head_state WHERE applied_system_text_key=?1)",
    )?
    .execute([key])?;
    Ok(())
}

impl Candidates {
    pub(super) fn plan(&mut self, key: Option<String>) {
        self.plans.extend(key);
    }
    pub(super) fn snapshot(&mut self, snapshot: &TextSnapshot) {
        if let TextSnapshot::Item(key) = snapshot {
            self.text.insert(key.clone());
        }
    }

    pub(super) fn for_agent(conn: &Connection, agent: &str) -> rusqlite::Result<Self> {
        fn keys(conn: &Connection, agent: &str, sql: &str) -> rusqlite::Result<BTreeSet<String>> {
            conn.prepare(sql)?
                .query_map([agent], |r| r.get::<_, Option<String>>(0))?
                .filter_map(|row| row.transpose())
                .collect()
        }
        Ok(Self {
            plans: keys(
                conn,
                agent,
                "SELECT plan_key FROM runner_head_journal WHERE agent_id=?1
                UNION SELECT plan_key FROM runner_head_first_send WHERE agent_id=?1",
            )?,
            text: keys(
                conn,
                agent,
                "SELECT snapshot_key FROM runner_head_journal WHERE agent_id=?1
                UNION SELECT archived_snapshot_key FROM runner_head_journal WHERE agent_id=?1
                UNION SELECT applied_system_text_key FROM runner_head_state WHERE agent_id=?1",
            )?,
        })
    }

    pub(super) fn pruned_by_baseline(
        &mut self,
        conn: &Connection,
        agent: &str,
        after: i64,
        pruned_through: i64,
    ) -> rusqlite::Result<()> {
        let mut stmt = conn.prepare(
            "SELECT j.plan_key FROM runner_head_journal j
             JOIN runner_head_plan p ON p.content_key=j.plan_key
             WHERE j.agent_id=?1 AND j.generation>?2 AND j.generation<=?3 AND j.outcome='accepted'",
        )?;
        for key in stmt.query_map(params![agent, after, pruned_through], |r| r.get(0))? {
            self.plans.insert(key?);
        }
        Ok(())
    }

    pub(crate) fn collect(self, conn: &Connection) -> rusqlite::Result<()> {
        self.collect_with(conn, PlanReferences::Replayable)
    }

    /// Binding replacement collects only what lost its last reference.
    pub(crate) fn collect_unreferenced(self, conn: &Connection) -> rusqlite::Result<()> {
        self.collect_with(conn, PlanReferences::AnyJournal)
    }

    fn collect_with(self, conn: &Connection, refs: PlanReferences) -> rusqlite::Result<()> {
        let mut bundles = BTreeSet::new();
        for key in self.plans {
            if refs.contains(conn, &key)? {
                continue;
            }
            let mut edges = conn.prepare_cached(
                "SELECT bundle_key FROM runner_head_plan_bundle WHERE plan_key=?1",
            )?;
            for bundle in edges.query_map([&key], |r| r.get::<_, String>(0))? {
                bundles.insert(bundle?);
            }
            delete_plan(conn, &key)?;
        }
        for key in bundles {
            delete_unreferenced_bundle(conn, &key)?;
        }
        for key in self.text {
            if !key.is_empty() {
                delete_unreferenced_text(conn, &key)?;
            }
        }
        Ok(())
    }
}
