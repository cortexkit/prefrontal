use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use rusqlite::{types::ValueRef, Connection};

use super::ChangeFeed;

const MAX_KEYS: usize = 2_048;
const MAX_KEY_BYTES: usize = 256;
const TOUCH: &str = "core_details_execution_touch";

const KEYED: &[(&str, &str, &str)] = &[
    (
        "manager_task",
        "background_task_id",
        "background_task_id,substrate,model_json,session_id,substrate_run_scan_json,\
         substrate_run_json,time_created,worktree_json,parent_directory",
    ),
    (
        "manager_task_run_heartbeat",
        "background_task_id",
        "background_task_id,run_observation_json",
    ),
    (
        "work_item_executions",
        "work_item_id",
        "id,work_item_id,background_task_id,created_at",
    ),
];
const SIDEKICK: &[&str] = &["agent_sidekick_work", "agent_sidekick_task_session"];
const CONSULT: &[&str] = &["consult", "llm_attempt"];
const RELEASE: &str = "runner_session_release";

pub(crate) fn observed_inputs() -> impl Iterator<Item = &'static str> {
    SIDEKICK.iter().chain(CONSULT).copied().chain([RELEASE])
}

#[derive(Default)]
struct Keys {
    pending: HashSet<String>,
    overflow: bool,
    changed_at: HashMap<String, u64>,
    cleared_at: u64,
}

impl Keys {
    fn touch(&mut self, value: ValueRef<'_>) {
        if self.overflow || value == ValueRef::Null {
            return;
        }
        if let Ok(key) = value.as_str() {
            if key.len() <= MAX_KEY_BYTES {
                if self.pending.contains(key) {
                    return;
                }
                if self.pending.len() < MAX_KEYS {
                    self.pending.insert(key.to_owned());
                    return;
                }
            }
        }
        self.pending.clear();
        self.overflow = true;
    }

    fn commit(&mut self, at: u64) {
        if self.overflow || self.pending.len() + self.changed_at.len() > MAX_KEYS {
            // Forgetting a key must never make an old cached read valid again.
            self.changed_at.clear();
            self.cleared_at = at;
        }
        for key in self.pending.drain() {
            self.changed_at.insert(key, at);
        }
        self.overflow = false;
    }

    fn discard(&mut self) {
        self.pending.clear();
        self.overflow = false;
    }

    fn changed_after(&self, key: &str, read_at: u64) -> bool {
        self.cleared_at > read_at || self.changed_at.get(key).is_some_and(|&at| at > read_at)
    }

    fn pending(&self) -> bool {
        self.overflow || !self.pending.is_empty()
    }
}

#[derive(Default)]
pub(super) struct ExecutionChanges {
    tasks: Keys,
    items: Keys,
    sidekick: u64,
    consult: u64,
    release: u64,
}

impl ExecutionChanges {
    pub(super) fn commit(&mut self, tables: &HashSet<String>, at: u64) {
        self.tasks.commit(at);
        self.items.commit(at);
        if SIDEKICK.iter().any(|table| tables.contains(*table)) {
            self.sidekick = at;
        }
        if CONSULT.iter().any(|table| tables.contains(*table)) {
            self.consult = at;
        }
        if tables.contains(RELEASE) {
            self.release = at;
        }
    }

    pub(super) fn discard(&mut self) {
        self.tasks.discard();
        self.items.discard();
    }

    pub(super) fn pending_keys(&self) -> bool {
        self.tasks.pending() || self.items.pending()
    }

    fn pending(&self, tables: &HashSet<String>) -> bool {
        self.pending_keys()
            || tables.contains(RELEASE)
            || SIDEKICK
                .iter()
                .chain(CONSULT)
                .any(|table| tables.contains(*table))
    }
}

/// A point at which no execution commit is between its commit hook and publication.
pub struct ExecutionFence<'a> {
    at: u64,
    changes: &'a ExecutionChanges,
}

impl ExecutionFence<'_> {
    pub fn revision(&self) -> u64 {
        self.at
    }

    /// Validate the sources of the execution SQL, including linked task IDs
    /// with no current execution (they can acquire a session later).
    pub fn holds(&self, read_at: u64, source: &str, id: &str, tasks: &[String]) -> bool {
        let changed = self.changes;
        changed.release <= read_at
            && match source {
                "work_item" => {
                    !changed.items.changed_after(id, read_at)
                        && tasks
                            .iter()
                            .all(|task| !changed.tasks.changed_after(task, read_at))
                }
                "task" => !changed.tasks.changed_after(id, read_at),
                "sidekick" | "sidekick_legacy" => changed.sidekick <= read_at,
                "verdict" | "campaign" => changed.consult <= read_at,
                _ => false,
            }
    }
}

impl ChangeFeed {
    pub fn with_execution_fence<T>(&self, read: impl FnOnce(ExecutionFence<'_>) -> T) -> Option<T> {
        let capture = self.capture.lock().ok()?;
        if capture.commit_requested && capture.details_executions.pending(&capture.open) {
            return None;
        }
        Some(read(ExecutionFence {
            at: capture.committed_revision,
            changes: &capture.details_executions,
        }))
    }

    pub(super) fn install_execution_changes(
        &self,
        conn: &Connection,
        existing: &HashSet<String>,
    ) -> rusqlite::Result<()> {
        let capture = Arc::clone(&self.capture);
        conn.create_scalar_function(
            TOUCH,
            3,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            move |ctx| {
                let mut capture = capture.lock().unwrap_or_else(|e| e.into_inner());
                capture.finish_requested_commit();
                let keyed = if ctx.get::<bool>(0)? {
                    &mut capture.details_executions.items
                } else {
                    &mut capture.details_executions.tasks
                };
                keyed.touch(ctx.get_raw(1));
                keyed.touch(ctx.get_raw(2));
                Ok(rusqlite::types::Null)
            },
        )?;
        let mut ddl = String::new();
        for &(table, key, columns) in KEYED
            .iter()
            .filter(|(table, _, _)| existing.contains(*table))
        {
            // Some change-feed tests use stand-in tables with just an id column.
            let has_key = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name=?2)",
                [table, key],
                |row| row.get::<_, bool>(0),
            )?;
            if !has_key {
                continue;
            }
            let item = usize::from(table == "work_item_executions");
            let update = format!("UPDATE OF {columns}");
            let old = format!("COALESCE(OLD.{key},0)");
            let new = format!("COALESCE(NEW.{key},0)");
            for (suffix, event, old, new) in [
                ("i", "INSERT", "NULL", new.as_str()),
                ("u", update.as_str(), old.as_str(), new.as_str()),
                ("d", "DELETE", old.as_str(), "NULL"),
            ] {
                ddl.push_str(&format!(
                    "CREATE TEMP TRIGGER IF NOT EXISTS {TOUCH}_{suffix}_{table}
                    AFTER {event} ON main.{table} BEGIN SELECT {TOUCH}({item},{old},{new}); END;\n"
                ));
            }
        }
        conn.execute_batch(&ddl)
    }
}
