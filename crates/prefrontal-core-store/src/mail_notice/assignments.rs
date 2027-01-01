use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::Ordering;

use cortexkit_role_agent_inbox::read::ItemState;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use super::{MailNoticeAbout, FAMILY};
use crate::inbox::{load_item, retire_item_tx, InboxItem, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MailAssignment {
    pub assignment_id: String,
    pub agent_id: String,
    pub source: String,
    pub module_id: String,
    pub address: String,
    pub revision: String,
}

#[derive(Debug)]
pub struct AssignmentRefresh {
    pub changed: bool,
    pub changed_providers: BTreeSet<String>,
    pub pending_local: bool,
}

fn providers<'a>(
    rows: impl Iterator<Item = &'a MailAssignment>,
) -> BTreeMap<&'a str, BTreeSet<(&'a str, &'a str)>> {
    let mut by_agent = BTreeMap::<_, BTreeSet<_>>::new();
    for row in rows {
        by_agent
            .entry(row.agent_id.as_str())
            .or_default()
            .insert((row.source.as_str(), row.module_id.as_str()));
    }
    by_agent
}

const CHANGED: &str = "mail_assignment_changed";
const EXPIRED: &str = "mail_notice_expired";
const MAX_AGE_MS: i64 = 30 * 24 * 60 * 60 * 1000;

pub(crate) fn retirement_reason(
    source: &mut serde_json::Value,
    stored: Option<String>,
) -> Option<String> {
    let projected = source
        .as_object_mut()
        .and_then(|object| object.remove("mail_retired_reason"));
    match (
        stored.as_deref(),
        projected.as_ref().and_then(serde_json::Value::as_str),
    ) {
        (Some("obsolete"), Some(reason @ (CHANGED | EXPIRED))) => Some(reason.into()),
        _ => stored,
    }
}

fn retire(tx: &Transaction<'_>, item: &InboxItem, reason: &str, now: i64) -> rusqlite::Result<()> {
    // Keep the inbox's closed SQL reason vocabulary. File the Mail reason
    // alongside the retirement so the decoded item can be more specific.
    tx.execute("UPDATE inbox_item SET source_json=json_set(source_json,'$.mail_retired_reason',?2) WHERE item_id=?1",
        params![item.item_id, reason])?;
    retire_item_tx(tx, item, "obsolete", now)
}

impl AlfonsoCoreStore {
    /// Replace the complete local view; a successful first read also reports a
    /// change so the watcher can schedule notices held while authority was unknown.
    pub fn replace_mail_assignments(
        &self,
        rows: &[MailAssignment],
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.replace_mail_assignments_inner(rows, now, false)
            .map(|update| update.changed)
    }

    pub fn refresh_mail_assignments(
        &self,
        rows: &[MailAssignment],
        now: i64,
    ) -> Result<AssignmentRefresh, CoreStoreError> {
        self.replace_mail_assignments_inner(rows, now, true)
    }

    fn replace_mail_assignments_inner(
        &self,
        rows: &[MailAssignment],
        now: i64,
        local_heads_only: bool,
    ) -> Result<AssignmentRefresh, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let mut next = BTreeMap::new();
            let mut pending = HashMap::new();
            let mut seen = BTreeSet::new();
            let mut local = BTreeMap::new();
            for row in rows {
                if !seen.insert(&row.assignment_id) {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                if local_heads_only {
                    let here = match local.entry(row.agent_id.as_str()) {
                        std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
                        std::collections::btree_map::Entry::Vacant(entry) =>
                            *entry.insert(local_mail_head(&tx, &row.agent_id)?),
                    };
                    if !here {
                        pending.insert(row.assignment_id.clone(), row.clone());
                        continue;
                    }
                }
                next.insert(&row.assignment_id, row);
            }
            let previous = tx.prepare_cached("SELECT assignment_id,agent_id,source,module_id,address,revision FROM mail_assignment ORDER BY assignment_id")?
                .query_map([], |r| Ok(MailAssignment { assignment_id:r.get(0)?, agent_id:r.get(1)?, source:r.get(2)?, module_id:r.get(3)?, address:r.get(4)?, revision:r.get(5)? }))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let changed = !previous.iter().eq(next.values().copied());
            let mut changed_providers = BTreeSet::new();
            if changed {
                let before = providers(previous.iter());
                let after = providers(next.values().copied());
                changed_providers.extend(before.keys().chain(after.keys())
                    .filter(|agent| before.get(*agent) != after.get(*agent))
                    .map(|agent| (*agent).to_owned()));
                tx.execute("DELETE FROM mail_assignment", [])?;
                let mut insert = tx.prepare_cached("INSERT INTO mail_assignment(assignment_id,agent_id,source,module_id,address,revision) VALUES(?1,?2,?3,?4,?5,?6)")?;
                for row in next.values() {
                    insert.execute(params![row.assignment_id,row.agent_id,row.source,row.module_id,row.address,row.revision])?;
                }
            }
            let mut retired = false;
            for item in waiting(&tx, None)? {
                retired |= !check_item(&tx, &item, true, now, Some(&tx))?;
            }
            tx.commit()?;
            let pending_local = !pending.is_empty();
            // Only assignments of Fonsos that are confirmed to be here go to SQL. The
            // others stay in the pending map until the next complete read.
            *self.pending_mail_assignments.lock().unwrap_or_else(|e| e.into_inner()) = pending;
            let became_current = !self.mail_assignments_current.swap(true, Ordering::AcqRel);
            Ok(AssignmentRefresh { changed: changed || retired || became_current, changed_providers, pending_local })
        })
    }

    pub(super) fn mail_assignment_pending(&self, about: &MailNoticeAbout) -> bool {
        self.pending_mail_assignments
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&about.assignment_id)
            .is_some_and(|row| {
                row.source == about.source
                    && row.address == about.address
                    && row.revision == about.revision
            })
    }

    /// Stop admitting Mail without treating the last good reading as a removal.
    /// Use the writer lock so invalidation and a claim or submit have an order.
    pub fn mark_mail_assignments_unknown(&self) -> Result<(), CoreStoreError> {
        self.with_conn(|_| {
            self.mail_assignments_current
                .store(false, Ordering::Release);
            Ok(())
        })
    }

    pub fn mail_tool_modules(&self, agent: &str) -> Result<BTreeSet<String>, CoreStoreError> {
        self.with_read(|c| tool_modules(c, agent))
    }
}

pub(super) fn local_mail_head(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    let head_role = crate::inbox::HEAD_ROLE_SQL;
    let live: bool = c.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND {head_role} AND terminal_reason IS NULL)"),
        [agent],
        |r| r.get(0),
    )?;
    Ok(live && !crate::entorhinal_residence::not_held_here(c, agent)?)
}

/// A lost notice snapshot does not take a reading tool away. The provider
/// checks the current assignment itself on every call.
pub(crate) fn tool_modules(c: &Connection, agent: &str) -> rusqlite::Result<BTreeSet<String>> {
    if !local_mail_head(c, agent)? {
        return Ok(BTreeSet::new());
    }
    c.prepare_cached("SELECT DISTINCT module_id FROM mail_assignment WHERE agent_id=?1")?
        .query_map([agent], |r| r.get(0))?
        .collect()
}

pub(super) fn current_agent(
    c: &Connection,
    about: &MailNoticeAbout,
) -> rusqlite::Result<Option<String>> {
    agent_for(
        c,
        &about.assignment_id,
        &about.source,
        &about.address,
        &about.revision,
    )
}

fn agent_for(
    c: &Connection,
    id: &str,
    source: &str,
    address: &str,
    revision: &str,
) -> rusqlite::Result<Option<String>> {
    c.prepare_cached("SELECT agent_id FROM mail_assignment WHERE assignment_id=?1 AND source=?2 AND address=?3 AND revision=?4")?
        .query_row(params![id,source,address,revision], |r| r.get(0)).optional()
}

/// No assignment query for another family or while the local view is unknown.
/// A claim, direct read or assignment refresh may retire a stale pending item.
pub(crate) fn check_item(
    c: &Connection,
    item: &InboxItem,
    known: bool,
    now: i64,
    cleanup: Option<&Transaction<'_>>,
) -> rusqlite::Result<bool> {
    if item.family != FAMILY {
        return Ok(true);
    }
    if item.state == ItemState::Retired && item.read_at_ms.is_none() {
        return Ok(false);
    }
    let about = &item.source["about"];
    let expired = matches!(
        item.state,
        ItemState::Pending | ItemState::InFlight | ItemState::Unconfirmed
    ) && item.read_at_ms.is_none()
        && about["checked_at_ms"]
            .as_i64()
            .is_some_and(|checked| now.saturating_sub(checked) >= MAX_AGE_MS);
    let reason = if expired {
        EXPIRED
    } else if !known {
        return Ok(false);
    } else if item_matches(c, item, about)? {
        return Ok(true);
    } else {
        CHANGED
    };
    if let Some(tx) = cleanup.filter(|_| item.state == ItemState::Pending) {
        retire(tx, item, reason, now)?;
    }
    Ok(false)
}

fn item_matches(
    c: &Connection,
    item: &InboxItem,
    about: &serde_json::Value,
) -> rusqlite::Result<bool> {
    Ok(
        match (
            &item.target,
            about["kind"].as_str(),
            about["assignment_id"].as_str(),
            about["source"].as_str(),
            about["address"].as_str(),
            about["revision"].as_str(),
        ) {
            (
                InboxTarget::Head(agent),
                Some("mail"),
                Some(id),
                Some(source),
                Some(address),
                Some(revision),
            ) => agent_for(c, id, source, address, revision)?.as_ref() == Some(agent),
            _ => false,
        },
    )
}

fn waiting(tx: &Transaction<'_>, agent: Option<&str>) -> rusqlite::Result<Vec<InboxItem>> {
    let ids = tx
        .prepare_cached(
            "SELECT i.item_id FROM mail_notice_batch b JOIN inbox_item i USING(item_id)
        WHERE b.state='waiting' AND i.state='pending' AND (?1 IS NULL OR i.target_id=?1)",
        )?
        .query_map([agent], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    ids.into_iter()
        .filter_map(|id| load_item(tx, &id).transpose())
        .collect()
}

pub(crate) fn retire_moving(tx: &Transaction<'_>, agent: &str, now: i64) -> rusqlite::Result<()> {
    for item in waiting(tx, Some(agent))? {
        retire(tx, &item, CHANGED, now)?;
    }
    Ok(())
}
