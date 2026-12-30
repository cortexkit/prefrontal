use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use cortexkit_role_agent_inbox::read::ItemState;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use super::{MailNoticeAbout, FAMILY};
use crate::inbox::{load_item, retire_item_tx, InboxItem, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, PartialEq, Eq)]
pub struct MailAssignment {
    pub assignment_id: String,
    pub agent_id: String,
    pub source: String,
    pub address: String,
    pub revision: String,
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
        let next: BTreeMap<_, _> = rows.iter().map(|row| (&row.assignment_id, row)).collect();
        if next.len() != rows.len() {
            return Err(CoreStoreError::new("duplicate mail assignment id".into()));
        }
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let previous = tx.prepare_cached("SELECT assignment_id,agent_id,source,address,revision FROM mail_assignment ORDER BY assignment_id")?
                .query_map([], |r| Ok(MailAssignment { assignment_id:r.get(0)?, agent_id:r.get(1)?, source:r.get(2)?, address:r.get(3)?, revision:r.get(4)? }))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let changed = !previous.iter().eq(next.values().copied());
            if changed {
                tx.execute("DELETE FROM mail_assignment", [])?;
                let mut insert = tx.prepare_cached("INSERT INTO mail_assignment(assignment_id,agent_id,source,address,revision) VALUES(?1,?2,?3,?4,?5)")?;
                for row in rows {
                    insert.execute(params![row.assignment_id,row.agent_id,row.source,row.address,row.revision])?;
                }
            }
            let mut retired = false;
            for item in waiting(&tx, None)? {
                retired |= !check_item(&tx, &item, true, now, Some(&tx))?;
            }
            tx.commit()?;
            let became_current = !self.mail_assignments_current.swap(true, Ordering::AcqRel);
            Ok(changed || retired || became_current)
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
