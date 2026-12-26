//! Tells an agent which work it finished is still in no released branch.
//!
//! The git check in `prefrontal-base` decides which settled commits are
//! unreleased. This module decides who hears about them and when: one notice
//! per agent in 24 hours, each commit once.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::inbox::{
    insert_core_notice_tx, retire_pending_notice_tx, CoreNotice, CoreNoticeOutcome, InboxItem,
    InboxTarget,
};
use crate::sidekick_progress::quoted;
use crate::spend_limit_notices::is_local_head;
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const INBOX_FAMILY: &str = "unshipped_work";

const NOTICE_INTERVAL_MS: i64 = 24 * 60 * 60 * 1_000;
const MAX_LISTED: usize = 10;

/// One settled commit that is in no released branch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnshippedCase {
    pub item: String,
    pub commit: String,
    pub title: String,
    pub repo_path: String,
    pub settled_at_ms: i64,
}

/// What one pass of the git check found.
pub struct UnshippedSweep<'a> {
    pub cases: &'a [UnshippedCase],
    /// Whether this item and commit are known to be off the list. A case the
    /// pass couldn't judge hasn't left it.
    pub left: &'a dyn Fn(&str, &str) -> bool,
    /// False until every recent settlement was checked once since the start.
    /// Telling an agent before that would leave its other cases for a second
    /// notice a day later.
    pub complete: bool,
}

#[derive(Debug, Default)]
pub struct UnshippedTold {
    /// Items whose owner is a live agent on this computer.
    pub owned: HashSet<String>,
    /// Agents whose notice couldn't be written, with the reason. Nothing was
    /// marked as told for them, so the next pass tries again.
    pub failed: Vec<(String, String)>,
}

/// The campaign's owner for a part of a campaign, else the item's own.
pub(crate) const OWNER_SQL: &str = "SELECT o.agent_id FROM work_items w
    JOIN work_owner o ON o.kind=CASE WHEN w.campaign_id IS NULL THEN 'item' ELSE 'consult' END
        AND o.id=COALESCE(w.campaign_id,w.id)
    WHERE w.id=?1";

/// The commit the item's latest settlement stands on: the latest correction's
/// if it was corrected, else the settlement's. NULL when it isn't integrated.
pub(crate) const SETTLED_COMMIT_SQL: &str = "SELECT CASE
        WHEN EXISTS(SELECT 1 FROM work_stamp_correction c WHERE c.item_id=w.id)
        THEN (SELECT c.new_ref FROM work_stamp_correction c WHERE c.item_id=w.id
              ORDER BY c.correction_id DESC LIMIT 1)
        ELSE (SELECT CASE WHEN s.integrated=1
                  THEN COALESCE(NULLIF(w.merged_ref,''),s.resolved_merged_ref) END
              FROM work_settlement_saga s WHERE s.item_id=w.id AND s.outcome='settled'
              ORDER BY s.created_at DESC,s.rowid DESC LIMIT 1)
        END
    FROM work_items w WHERE w.id=?1 AND w.status='done'";

pub(crate) const TOLD_SQL: &str = "SELECT EXISTS(SELECT 1 FROM unshipped_work_told
    WHERE agent_id=?1 AND work_item_id=?2 AND merged_ref=?3)";

pub(crate) const TOLD_TO_AGENT_SQL: &str =
    "SELECT work_item_id,merged_ref FROM unshipped_work_told WHERE agent_id=?1";

/// Reads the whole table: each pass has to judge every row it holds, and it
/// holds only cases that are on the list right now.
const TOLD_AGENTS_SQL: &str = "SELECT DISTINCT agent_id FROM unshipped_work_told";

pub(crate) const LAST_NOTICE_SQL: &str =
    "SELECT item_id,state,retired_reason,created_at_ms,terminal_at_ms,source_json FROM inbox_item
     WHERE principal='core' AND delegated_source=?1 AND target_kind='head' AND target_id=?2
       AND replace_key=?1
     ORDER BY insert_seq DESC LIMIT 1";

pub(crate) const FORGET_SQL: &str = "DELETE FROM unshipped_work_told
    WHERE agent_id=?1 AND work_item_id=?2 AND merged_ref=?3";

/// The part of a notice's stored source this module reads back.
#[derive(Default, Deserialize)]
struct NoticeSource {
    cases: Vec<UnshippedCase>,
    told_at_ms: i64,
}

struct LastNotice {
    item_id: String,
    state: String,
    /// It never reached the agent: it's still waiting, or it was dropped
    /// because a case in it was no longer true.
    undelivered: bool,
    ended_at: i64,
    source: NoticeSource,
}

enum Change {
    Post {
        cases: Vec<UnshippedCase>,
        told_at: i64,
    },
    /// The waiting notice has no case left.
    Retire(String),
}

struct Plan {
    gone: Vec<(String, String)>,
    change: Option<Change>,
}

impl Plan {
    fn is_empty(&self) -> bool {
        self.gone.is_empty() && self.change.is_none()
    }
}

fn owner(conn: &Connection, item: &str) -> rusqlite::Result<Option<String>> {
    conn.prepare_cached(OWNER_SQL)?
        .query_row([item], |row| row.get(0))
        .optional()
}

fn settled_on(conn: &Connection, item: &str, commit: &str) -> rusqlite::Result<bool> {
    let current: Option<Option<String>> = conn
        .prepare_cached(SETTLED_COMMIT_SQL)?
        .query_row([item], |row| row.get(0))
        .optional()?;
    Ok(current.flatten().as_deref() == Some(commit))
}

fn told_to(conn: &Connection, agent: &str) -> rusqlite::Result<Vec<(String, String)>> {
    conn.prepare_cached(TOLD_TO_AGENT_SQL)?
        .query_map([agent], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect()
}

fn last_notice(conn: &Connection, agent: &str) -> rusqlite::Result<Option<LastNotice>> {
    conn.prepare_cached(LAST_NOTICE_SQL)?
        .query_row(params![INBOX_FAMILY, agent], |row| {
            let state: String = row.get(1)?;
            let reason: Option<String> = row.get(2)?;
            let created: i64 = row.get(3)?;
            let source: String = row.get(5)?;
            Ok(LastNotice {
                item_id: row.get(0)?,
                undelivered: state == "pending"
                    || (state == "retired" && reason.as_deref() == Some("obsolete")),
                state,
                ended_at: row.get::<_, Option<i64>>(4)?.unwrap_or(created),
                source: serde_json::from_str(&source).unwrap_or_default(),
            })
        })
        .optional()
}

/// Whether every case in a waiting notice is still true. One that isn't drops
/// the whole notice; the next pass posts the rest again.
pub(crate) fn current(conn: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    let InboxTarget::Head(agent) = &item.target else {
        return Ok(false);
    };
    let Ok(source) = serde_json::from_value::<NoticeSource>(item.source.clone()) else {
        return Ok(false);
    };
    for case in &source.cases {
        let told: bool = conn
            .prepare_cached(TOLD_SQL)?
            .query_row(params![agent, case.item, case.commit], |row| row.get(0))?;
        if !told || !settled_on(conn, &case.item, &case.commit)? {
            return Ok(false);
        }
    }
    Ok(!source.cases.is_empty())
}

fn plan(
    conn: &Connection,
    agent: &str,
    owned: &[&UnshippedCase],
    sweep: &UnshippedSweep<'_>,
    now: i64,
) -> rusqlite::Result<Plan> {
    let (gone, told): (Vec<_>, Vec<_>) = told_to(conn, agent)?
        .into_iter()
        .partition(|(item, commit)| (sweep.left)(item, commit));
    let told: HashSet<_> = told.into_iter().collect();
    let is_told = |case: &UnshippedCase| told.contains(&(case.item.clone(), case.commit.clone()));
    let mut plan = Plan { gone, change: None };
    if crate::agent_move::frozen(conn, agent)? || !is_local_head(conn, agent)? {
        return Ok(plan);
    }
    let last = last_notice(conn, agent)?;
    // A notice being delivered can still come back unsent. Wait for its outcome.
    if last.as_ref().is_some_and(|last| last.state == "in_flight") {
        return Ok(plan);
    }
    let mut cases = Vec::new();
    if let Some(last) = last.as_ref().filter(|last| last.undelivered) {
        for case in &last.source.cases {
            if is_told(case)
                && settled_on(conn, &case.item, &case.commit)?
                && owner(conn, &case.item)?.as_deref() == Some(agent)
            {
                cases.push(case.clone());
            }
        }
    }
    let kept = cases.len();
    let day_passed = match &last {
        None => true,
        Some(last) if last.undelivered => {
            kept == 0 || now.saturating_sub(last.source.told_at_ms) >= NOTICE_INTERVAL_MS
        }
        // A notice Sleep held counts from its delivery, not from when it was written.
        Some(last) => {
            now.saturating_sub(last.source.told_at_ms.max(last.ended_at)) >= NOTICE_INTERVAL_MS
        }
    };
    if sweep.complete && day_passed {
        for case in owned {
            if !is_told(case) && settled_on(conn, &case.item, &case.commit)? {
                cases.push((*case).clone());
            }
        }
    }
    let waiting = last.as_ref().filter(|last| last.state == "pending");
    if cases.is_empty() {
        plan.change = waiting.map(|last| Change::Retire(last.item_id.clone()));
        return Ok(plan);
    }
    let added = cases.len() > kept;
    if !added && waiting.is_some_and(|last| last.source.cases.len() == kept) {
        return Ok(plan);
    }
    cases.sort_by(|left, right| {
        (right.settled_at_ms, &right.item).cmp(&(left.settled_at_ms, &left.item))
    });
    let told_at = match &last {
        // Dropping cases isn't a new notice, so it doesn't restart the day.
        Some(last) if !added => last.source.told_at_ms,
        _ => now,
    };
    plan.change = Some(Change::Post { cases, told_at });
    Ok(plan)
}

fn folder(repo_path: &str) -> &str {
    std::path::Path::new(repo_path)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(repo_path)
}

fn notice_text(cases: &[UnshippedCase]) -> String {
    let mut text = if cases.len() == 1 {
        "1 change you finished isn't in a release yet.".to_owned()
    } else {
        format!(
            "{} changes you finished aren't in a release yet.",
            cases.len()
        )
    };
    for case in cases.iter().take(MAX_LISTED) {
        let settled = chrono::DateTime::from_timestamp_millis(case.settled_at_ms)
            .map(|at| at.format("%-d %B").to_string())
            .unwrap_or_default();
        text.push_str(&format!(
            "\n- {}: \"{}\" ({}), commit {}, settled {settled}",
            quoted(folder(&case.repo_path)),
            quoted(&case.title),
            case.item,
            case.commit.chars().take(10).collect::<String>(),
        ));
    }
    if cases.len() > MAX_LISTED {
        text.push_str(&format!("\n- and {} more", cases.len() - MAX_LISTED));
    }
    text.push_str(
        "\nEach was settled more than 12 hours ago, but its commit is in no branch that counts as \
         released. If it's missing there, merge it. If it landed in another form, for example \
         squashed or reworked, restamp it with the commit that landed as merged_ref. If you \
         dropped it on purpose, restamp it with unintegrated: true and notes. If you release from \
         another branch, name it in \"release_branches\" in that repository's \
         .cortexkit/prefrontal.jsonc. You get this note at most once a day, and only when \
         something new is on the list.",
    );
    text
}

/// Write the notice and mark its cases told in the caller's transaction, so a
/// restart can neither repeat the notice nor lose it.
fn post(
    tx: &Transaction<'_>,
    agent: &str,
    cases: &[UnshippedCase],
    told_at: i64,
    now: i64,
) -> rusqlite::Result<Result<(), String>> {
    let repositories: BTreeSet<_> = cases.iter().map(|case| &case.repo_path).collect();
    let repository = (repositories.len() == 1).then(|| folder(&cases[0].repo_path));
    let notice = CoreNotice {
        family: INBOX_FAMILY,
        idempotency_key: crate::mint_id(tx, INBOX_FAMILY)?,
        text: notice_text(cases),
        read_more: "inbox(action=\"read\")".into(),
        source: json!({"cases": cases, "told_at_ms": told_at, "repository": repository,
            "currentness": {"kind": "unshipped_work"}}),
        template: None,
        slots: Default::default(),
        replace_key: Some(INBOX_FAMILY.into()),
        attention: Attention::Ride,
    };
    match insert_core_notice_tx(tx, &InboxTarget::Head(agent.into()), &notice, now)? {
        CoreNoticeOutcome::Inserted { .. } => {}
        CoreNoticeOutcome::Refused { code } => return Ok(Err(code)),
        CoreNoticeOutcome::Unresolved { reason } => return Ok(Err(reason.into())),
    }
    let mut mark = tx.prepare_cached(
        "INSERT OR IGNORE INTO unshipped_work_told(agent_id,work_item_id,merged_ref,told_at_ms)
         VALUES(?1,?2,?3,?4)",
    )?;
    for case in cases {
        mark.execute(params![agent, case.item, case.commit, now])?;
    }
    Ok(Ok(()))
}

impl AlfonsoCoreStore {
    /// Bring every agent's notice in line with what the git check found.
    pub fn tell_unshipped_work(
        &self,
        sweep: &UnshippedSweep<'_>,
        now: i64,
    ) -> Result<UnshippedTold, CoreStoreError> {
        let mut told = UnshippedTold::default();
        // Most passes change nothing. Find that out without taking the writer.
        let due = self.with_read(|conn| {
            let mut local = HashMap::new();
            let mut agents: BTreeMap<String, Vec<&UnshippedCase>> = BTreeMap::new();
            for case in sweep.cases {
                let Some(agent) = owner(conn, &case.item)? else {
                    continue;
                };
                let here = match local.get(&agent) {
                    Some(here) => *here,
                    None => {
                        let here = is_local_head(conn, &agent)?;
                        local.insert(agent.clone(), here);
                        here
                    }
                };
                if here {
                    told.owned.insert(case.item.clone());
                    agents.entry(agent).or_default().push(case);
                }
            }
            let earlier = conn
                .prepare_cached(TOLD_AGENTS_SQL)?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            for agent in earlier {
                agents.entry(agent).or_default();
            }
            let mut due = Vec::new();
            for (agent, owned) in agents {
                if !plan(conn, &agent, &owned, sweep, now)?.is_empty() {
                    due.push((agent, owned));
                }
            }
            Ok(due)
        })?;
        for (agent, owned) in due {
            let written = self.with_conn(|conn| {
                let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                let plan = plan(&tx, &agent, &owned, sweep, now)?;
                for (item, commit) in &plan.gone {
                    tx.execute(FORGET_SQL, params![agent, item, commit])?;
                }
                match &plan.change {
                    Some(Change::Post { cases, told_at }) => {
                        if let Err(code) = post(&tx, &agent, cases, *told_at, now)? {
                            return Ok(Err(code));
                        }
                    }
                    Some(Change::Retire(item)) => retire_pending_notice_tx(&tx, item, now)?,
                    None => {}
                }
                tx.commit()?;
                Ok(Ok(()))
            });
            let failure = match written {
                Ok(Ok(())) => continue,
                Ok(Err(code)) => code,
                Err(error) => error.to_string(),
            };
            // Leave work in the unshipped findings if its owner's notice failed.
            for case in owned {
                told.owned.remove(&case.item);
            }
            told.failed.push((agent, failure));
        }
        Ok(told)
    }
}

#[cfg(test)]
#[path = "unshipped_work_notices_tests.rs"]
mod tests;
