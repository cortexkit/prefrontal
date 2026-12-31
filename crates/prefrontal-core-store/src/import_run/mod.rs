//! Durable state for desktop chat imports. Owner requests run outside the store.

mod advance;
mod checkpoint;
mod residence;
mod scope;
mod start;
mod supervisor;
mod watch;

pub use checkpoint::ImportCheckpointCache;
pub use residence::ImportResidenceRepair;
pub use start::WAITED_CHAT_TAKEN_OVER;
pub use supervisor::{ImportHeadCreate, HEAD_SLOT_TAKEN};
pub(crate) use watch::{imported_starts, ImportFeed};
pub use watch::{
    Brought, ImportChange, ImportRowSnapshot, ImportRunSnapshot, ImportWatch, ImportedStart,
};

#[cfg(test)]
mod tests;

pub(crate) use scope::{import_scope, staged_import_chat};

use std::collections::BTreeMap;

use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;

use crate::{runner_head::RunnerHeadBinding, AlfonsoCoreStore, CoreStoreError};

macro_rules! stored_enum {
    ($name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        pub enum $name { $(#[serde(rename = $text)] $variant),+ }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $text),+ }
            }
        }

        impl rusqlite::types::FromSql for $name {
            fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
                match value.as_str()? {
                    $($text => Ok(Self::$variant),)+
                    _ => Err(rusqlite::types::FromSqlError::InvalidType),
                }
            }
        }
    };
}

stored_enum!(ImportRunState { Running => "running", Done => "done", Stopped => "stopped" });
stored_enum!(ImportRowState {
    Waiting => "waiting", Pending => "pending", Running => "running",
    Done => "done", Failed => "failed",
});
stored_enum!(ImportRole { Head => "head", Hire => "hire" });
stored_enum!(ImportStep {
    Knowledge => "knowledge", Create => "create", Scope => "scope", Check => "check",
    Prepare => "prepare", Install => "install", CodeHistory => "code_history", History => "history",
    FirstView => "first_view", Adopt => "adopt",
});

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportChat {
    pub harness: String,
    pub session: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenAvatar {
    #[serde(rename = "type")]
    pub avatar_type: String,
    pub genome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FrozenPick {
    pub row_id: String,
    pub chat: ImportChat,
    pub name: String,
    pub tag: String,
    pub model: Value,
    pub persona: String,
    pub avatar: Option<FrozenAvatar>,
    pub folder: String,
    pub project_root: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FrozenProject {
    pub row_id: String,
    pub project_id: String,
    pub workspace_id: String,
    pub roots: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub old_projects: Vec<String>,
    /// The request's head pick; the row can instead be planned as a hire.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<FrozenPick>,
    pub hires: Vec<FrozenPick>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewImportRun {
    pub import_id: String,
    pub request_key: String,
    pub body_digest: String,
    pub projects: Vec<FrozenProject>,
    pub started_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ImportRun {
    pub import_id: String,
    pub request_key: String,
    pub body_digest: String,
    pub projects: Vec<FrozenProject>,
    pub state: ImportRunState,
    pub started_at_ms: i64,
    pub ended_at_ms: Option<i64>,
    pub terminal_count: u32,
    pub rows: Vec<ImportRow>,
}

/// Durable checkpoint of one owner call. Refusals are stored as row failures.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ImportCall {
    pub attempted_at_ms: i64,
    /// Old checkpoints can still reconstruct the key from the row's attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_key: Option<String>,
    /// Thalamus confirmed an install claim but could not read its staging.
    #[serde(default, skip_serializing_if = "is_false")]
    pub install_claimed: bool,
    /// The owner's raw success body. `Some(null)` is still a stored reply.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_json"
    )]
    pub reply: Option<Value>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn present_json<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ImportFailure {
    pub code: String,
    pub message: String,
    pub detail: Value,
    pub retryable: bool,
    pub failed_call: Option<String>,
    #[serde(default)]
    pub retry_keeps_attempt: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ImportBinding {
    pub runner_module: String,
    pub harness: String,
    pub native_session: Option<String>,
    pub project_root: String,
    pub model: Value,
    pub plan: Value,
    pub plan_identity: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_projection: Option<crate::runner_head_typed::RouteProjection>,
    /// The persona that `plan` was composed with. Recording the plan makes it
    /// the head's applied persona, which the runner reads when it starts the chat.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog_guard: Option<crate::catalog_plan::Guard>,
    pub host_started_at_ms: Option<i64>,
    pub adopted_at_ms: Option<i64>,
    pub broca_session_name: Option<String>,
}

impl ImportBinding {
    pub fn runner_binding(&self, agent_id: &str) -> Option<RunnerHeadBinding> {
        Some(RunnerHeadBinding {
            agent_id: agent_id.into(),
            runner_module: self.runner_module.clone(),
            harness: self.harness.clone(),
            native_session: self.native_session.clone()?,
            project_root: self.project_root.clone(),
            model: self.model.clone(),
            plan: self.plan.clone(),
            plan_identity: self.plan_identity.clone(),
            host_started_at_ms: self.host_started_at_ms,
            adopted_at_ms: self.adopted_at_ms,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ImportRow {
    pub import_id: String,
    pub row_id: String,
    pub project_id: String,
    /// `None` for the project's knowledge row.
    pub role: Option<ImportRole>,
    pub chat: Option<ImportChat>,
    pub step: ImportStep,
    pub state: ImportRowState,
    pub attempt: u32,
    pub revision: u32,
    /// Written in the same transition as the successful `agent.create` reply.
    pub agent_id: Option<String>,
    /// A hire's frozen supervisor, once the project's head is known.
    pub supervisor_agent_id: Option<String>,
    pub waiting_on: Option<String>,
    pub failure: Option<ImportFailure>,
    pub calls: BTreeMap<String, ImportCall>,
    pub binding: Option<ImportBinding>,
    pub record_committed: bool,
    recorded_plan_identity: Option<String>,
    pub name_override: Option<String>,
    pub tag_override: Option<String>,
    /// Last `prepare` conversion snapshot stored for this row, if any.
    pub converting: Option<ImportConverting>,
}

/// How far message conversion of a chat has got, in messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportMessageProgress {
    pub done_messages: u64,
    pub all_messages: u64,
}

/// Last stored `prepare` snapshot of a converting row. Keeping `recorded_at_ms`
/// beside the counts lets a driver bound writes to once per five seconds across
/// restarts without counting those writes as import progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportConverting {
    pub recorded_at_ms: i64,
    /// `None` while `prepare` says `running` without usable message counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress: Option<ImportMessageProgress>,
}

impl ImportRow {
    /// App progress shows the step order the stored row has followed so far.
    pub fn uses_prepare(&self) -> bool {
        self.step == ImportStep::Prepare
            || self.is_initial_preflight()
            || self.calls.contains_key("prepare")
    }

    pub fn requires_preparation(&self) -> bool {
        self.chat
            .as_ref()
            .is_some_and(|chat| matches!(chat.harness.as_str(), "opencode2" | "pi"))
    }

    pub fn is_initial_preflight(&self) -> bool {
        self.agent_id.is_none() && matches!(self.step, ImportStep::Check | ImportStep::Prepare)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ImportRefusal {
    pub code: &'static str,
    pub detail: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ImportAdvance {
    Applied,
    Stale,
    Refused(ImportRefusal),
}

fn read_json<T: DeserializeOwned>(row: &Row<'_>, column: &str) -> rusqlite::Result<T> {
    let idx = row.as_ref().column_index(column)?;
    let json: String = row.get(idx)?;
    decode_json(idx, &json)
}

fn read_optional_json<T: DeserializeOwned>(
    row: &Row<'_>,
    column: &str,
) -> rusqlite::Result<Option<T>> {
    let idx = row.as_ref().column_index(column)?;
    let json: Option<String> = row.get(idx)?;
    json.map(|json| decode_json(idx, &json)).transpose()
}

fn decode_json<T: DeserializeOwned>(idx: usize, json: &str) -> rusqlite::Result<T> {
    serde_json::from_str(json).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(idx, rusqlite::types::Type::Text, Box::new(error))
    })
}

fn encode_json<T: Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

fn read_row(row: &Row<'_>) -> rusqlite::Result<ImportRow> {
    let role = row.get("role")?;
    let checkpoint = ImportRow {
        import_id: row.get("import_id")?,
        row_id: row.get("row_id")?,
        project_id: row.get("project_id")?,
        role,
        chat: if role.is_some() {
            Some(ImportChat {
                harness: row.get("chat_harness")?,
                session: row.get("chat_session")?,
            })
        } else {
            None
        },
        step: row.get("step")?,
        state: row.get("state")?,
        attempt: row.get("attempt")?,
        revision: row.get("revision")?,
        agent_id: row.get("agent_id")?,
        supervisor_agent_id: row.get("supervisor_agent_id")?,
        waiting_on: row.get("waiting_on")?,
        failure: read_optional_json(row, "failure_json")?,
        calls: read_json(row, "calls_json")?,
        binding: read_optional_json(row, "binding_json")?,
        record_committed: row
            .get::<_, Option<String>>("recorded_plan_identity")?
            .is_some(),
        recorded_plan_identity: row.get("recorded_plan_identity")?,
        name_override: row.get("name_override")?,
        tag_override: row.get("tag_override")?,
        converting: read_optional_json(row, "converting_json")?,
    };
    #[cfg(any(test, feature = "test-support"))]
    checkpoint::count_body_decode(&checkpoint.row_id);
    Ok(checkpoint)
}

fn load_row(c: &Connection, import_id: &str, row_id: &str) -> rusqlite::Result<Option<ImportRow>> {
    c.query_row(
        "SELECT * FROM import_run_row WHERE import_id=?1 AND row_id=?2",
        params![import_id, row_id],
        read_row,
    )
    .optional()
}

fn load_run(c: &Connection, import_id: &str) -> rusqlite::Result<Option<ImportRun>> {
    let run = c
        .query_row(
            "SELECT * FROM import_run WHERE import_id=?1",
            [import_id],
            |row| {
                Ok(ImportRun {
                    import_id: row.get("import_id")?,
                    request_key: row.get("request_key")?,
                    body_digest: row.get("body_digest")?,
                    projects: read_json(row, "frozen_projects_json")?,
                    state: row.get("state")?,
                    started_at_ms: row.get("started_at_ms")?,
                    ended_at_ms: row.get("ended_at_ms")?,
                    terminal_count: row.get("terminal_count")?,
                    rows: Vec::new(),
                })
            },
        )
        .optional()?;
    run.map(|mut run| {
        run.rows = c
            .prepare("SELECT * FROM import_run_row WHERE import_id=?1 ORDER BY ordinal")?
            .query_map([import_id], read_row)?
            .collect::<rusqlite::Result<_>>()?;
        Ok(run)
    })
    .transpose()
}

impl AlfonsoCoreStore {
    /// Find the active import without reading any history or checkpoint bodies.
    pub fn running_import_id(&self) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT import_id FROM import_run WHERE state='running'",
                [],
                |row| row.get(0),
            )
            .optional()
        })
    }

    pub fn import_run(&self, import_id: &str) -> Result<Option<ImportRun>, CoreStoreError> {
        self.with_read(|c| load_run(c, import_id))
    }

    pub fn import_row(
        &self,
        import_id: &str,
        row_id: &str,
    ) -> Result<Option<ImportRow>, CoreStoreError> {
        self.with_read(|c| load_row(c, import_id, row_id))
    }

    pub fn import_run_state(&self, id: &str) -> Result<Option<ImportRunState>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT state FROM import_run WHERE import_id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()
        })
    }

    pub fn import_projects(&self, id: &str) -> Result<Option<Vec<FrozenProject>>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT frozen_projects_json FROM import_run WHERE import_id=?1",
                [id],
                |r| read_json(r, "frozen_projects_json"),
            )
            .optional()
        })
    }
}
