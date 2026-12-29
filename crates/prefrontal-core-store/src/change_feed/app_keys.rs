use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use rusqlite::{types::ValueRef, Connection};

use super::{Capture, ChangeFeed, CHANGE_FUNCTION};
use crate::change_journal::JournalOp;

const MAX_APP_IDS: usize = 256;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct AppIds {
    pub(crate) entities: BTreeSet<String>,
    pub(crate) reviews: BTreeSet<String>,
    pub(crate) keeps: BTreeSet<String>,
    pub(crate) all: bool,
}

impl AppIds {
    fn widen(&mut self) {
        *self = Self {
            all: true,
            ..Self::default()
        };
    }

    fn add(&mut self, id: &str, review: bool) {
        if self.all {
            return;
        }
        let len = self.entities.len() + self.reviews.len();
        let ids = if review {
            &mut self.reviews
        } else {
            &mut self.entities
        };
        if !ids.contains(id) {
            if len >= MAX_APP_IDS {
                self.widen();
            } else {
                ids.insert(id.to_owned());
            }
        }
    }

    pub(crate) fn merge(&mut self, other: &Self) {
        if other.all {
            self.widen();
        } else {
            for id in &other.entities {
                self.add(id, false);
            }
            for id in &other.reviews {
                self.add(id, true);
            }
            if !self.all {
                self.keeps.extend(other.keeps.iter().cloned());
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum AppScope {
    Asks = 0,
    Rooms = 1,
}

impl AppScope {
    pub(super) fn for_op(op: JournalOp) -> Option<Self> {
        match op {
            JournalOp::PendingAsks => Some(Self::Asks),
            JournalOp::RoomList => Some(Self::Rooms),
            JournalOp::Notices => None,
        }
    }
}

fn input(table: &str) -> Option<(AppScope, &str, bool)> {
    // Keyed writers use explicit deletes or upserts, not conflict replacement:
    // SQLite can delete the displaced row without firing its delete trigger.
    let (scope, column, indirect) = match table {
        "ask_requests"
        | "ask_previous_outcome"
        | "ask_kept_for_later"
        | "ask_artifact"
        | "ask_artifact_replacement"
        | "ask_review_news" => (AppScope::Asks, "request_id", false),
        "review" => (AppScope::Asks, "", false),
        "review_round" | "review_note" | "review_reply" => (AppScope::Asks, "review_id", true),
        "rooms"
        | "room_events"
        | "room_members"
        | "room_operator_read_position"
        | "room_person_mention"
        | "room_person_mention_state" => (AppScope::Rooms, "room_id", false),
        _ => return None,
    };
    Some((scope, column, indirect))
}

pub(crate) fn app_input_is_keyed(table: &str) -> bool {
    input(table).is_some()
}

pub(super) fn app_columns(table: &str, event: &str) -> Option<(String, String)> {
    let (_, column, _) = input(table)?;
    let arg = |skip, row| {
        if skip {
            "NULL".to_owned()
        } else if table == "review" {
            // A review can be unlinked, or its link can change in this write.
            crate::reviews::REVIEW_ASK_LINK.replace("r.", &format!("{row}."))
        } else {
            // A present row without a text key is not the same as an absent
            // OLD/NEW side. Make it fail closed instead of silently omitting it.
            format!("COALESCE({row}.{column}, 0)")
        }
    };
    Some((arg(event == "INSERT", "OLD"), arg(event == "DELETE", "NEW")))
}

#[derive(Default)]
pub(super) struct AppCapture {
    active: [usize; 2],
    pub(super) open: AppCommitIds,
}

pub(super) type AppCommitIds = [Option<AppIds>; 2];

impl AppCapture {
    pub(super) fn touch<'a>(
        &mut self,
        table: &str,
        args: impl FnOnce() -> (ValueRef<'a>, ValueRef<'a>),
    ) {
        let Some((scope, _, indirect)) = input(table) else {
            return;
        };
        let index = scope as usize;
        if self.active[index] == 0 {
            return;
        }
        let ids = self.open[index].get_or_insert_with(AppIds::default);
        if ids.all {
            return;
        }
        let (old, new) = args();
        for value in [old, new] {
            match value {
                ValueRef::Null => continue,
                ValueRef::Text(id) => {
                    if let Ok(id) = std::str::from_utf8(id) {
                        ids.add(id, indirect);
                        if !ids.all && table == "ask_kept_for_later" {
                            ids.keeps.insert(id.to_owned());
                        }
                        continue;
                    }
                }
                _ => {}
            }
            ids.widen();
            break;
        }
    }
}

/// Held for as long as a journal writer runs, including its idle grace period.
pub(crate) struct AppCaptureGuard {
    capture: Arc<Mutex<Capture>>,
    scope: AppScope,
}

impl Drop for AppCaptureGuard {
    fn drop(&mut self) {
        let mut capture = self.capture.lock().unwrap_or_else(|e| e.into_inner());
        capture.app.active[self.scope as usize] -= 1;
    }
}

impl ChangeFeed {
    pub(crate) fn capture_app_ids(&self, op: JournalOp) -> Option<AppCaptureGuard> {
        let scope = AppScope::for_op(op)?;
        let index = scope as usize;
        let mut capture = self.capture.lock().unwrap_or_else(|e| e.into_inner());
        if capture.app.active[index] == 0
            && capture
                .open
                .iter()
                .any(|table| input(table).is_some_and(|(scope, _, _)| scope as usize == index))
        {
            // The writer may start halfway through a transaction. Its earlier
            // rows weren't captured, even if subsequent rows are.
            capture.app.open[index]
                .get_or_insert_with(AppIds::default)
                .widen();
        }
        capture.app.active[index] += 1;
        Some(AppCaptureGuard {
            capture: Arc::clone(&self.capture),
            scope,
        })
    }

    pub(super) fn install_app_touch(&self, conn: &Connection) -> rusqlite::Result<()> {
        let capture = Arc::clone(&self.capture);
        conn.create_scalar_function(
            CHANGE_FUNCTION,
            3,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            move |ctx| {
                let table = ctx
                    .get_raw(0)
                    .as_str()
                    .map_err(|error| rusqlite::Error::UserFunctionError(Box::new(error)))?;
                let mut capture = capture.lock().unwrap_or_else(|e| e.into_inner());
                capture.touch_table(table);
                capture
                    .app
                    .touch(table, || (ctx.get_raw(1), ctx.get_raw(2)));
                Ok(rusqlite::types::Null)
            },
        )
    }
}

/// A feed signal that supplies no IDs cannot stand in for per-row capture.
pub(super) fn merge_wake_ids(
    wake: &mut AppIds,
    scope: AppScope,
    matched: &BTreeSet<String>,
    commit: &AppCommitIds,
) {
    if let Some(keys) = &commit[scope as usize] {
        wake.merge(keys);
    } else if matched
        .iter()
        .any(|table| input(table).is_some_and(|(found, _, _)| found as usize == scope as usize))
    {
        wake.widen();
    }
}

#[cfg(test)]
mod tests;
