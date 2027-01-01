use std::sync::atomic::Ordering;

use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::inbox::{insert_tx, load_item, retire_item_tx, InboxContext, InboxTarget};
use crate::{AlfonsoCoreStore, CoreStoreError};

mod assignments;
#[cfg(test)]
mod tests;
pub(crate) use assignments::{check_item, retire_moving, retirement_reason};
pub use assignments::{AssignmentRefresh, MailAssignment};

pub const FAMILY: &str = "mail_notice";
pub const NOTICE_LABEL: &str = "New mail";
pub const SENDER: &str = "reserved:basal";
pub(crate) const BATCH_REPLAY_WINDOW_MS: i64 = 90 * 24 * 60 * 60 * 1000;

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MailNoticeAbout {
    pub assignment_id: String,
    pub revision: String,
    pub source: String,
    pub address: String,
    pub count: u16,
    pub checked_at_ms: i64,
    pub reference: String,
}

/// The reading tool of a source and the guide to it. The source serves both and checks every read
/// itself, so a wrong name here can't open anything.
fn reader(source: &str) -> (String, String) {
    let name = source.strip_suffix("_mail").unwrap_or(source);
    (
        format!("mail_{name}"),
        format!("tool-mail-{}-v1", name.replace('_', "-")),
    )
}

/// What the Fonso reads. The apps build their own row from the notice's `about`.
pub fn mail_text(about: &MailNoticeAbout) -> String {
    let (mails, them) = match about.count {
        1 => ("1 new mail".to_owned(), "it"),
        count => (format!("{count} new mails"), "them"),
    };
    let (tool, guide) = reader(&about.source);
    let call = json!({
        "action": "list",
        "assignment_id": about.assignment_id,
        "revision": about.revision,
        "batch_ref": about.reference,
    });
    format!(
        "{mails} to {}. List {them} in a codemode program: `await tools.{tool}({call})`. Guide: knowhow(id=\"{guide}\").",
        about.address
    )
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum SubmitReply {
    Accepted { accepted_at_ms: i64, replayed: bool },
    AssignmentNotCurrent,
    EarlierWaiting { batch_id: String },
    Closed,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SubmitRefusal {
    AssignmentsUnknown,
    BatchConflict,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum BatchReply {
    Waiting { accepted_at_ms: i64 },
    Delivered { accepted_at_ms: i64 },
    Withdrawn { accepted_at_ms: i64 },
    Unknown,
    Closed,
}

struct Batch {
    digest: Option<String>,
    state: String,
    at: i64,
}

impl Batch {
    fn reply(self) -> rusqlite::Result<BatchReply> {
        let accepted_at_ms = self.at;
        Ok(match self.state.as_str() {
            "waiting" => BatchReply::Waiting { accepted_at_ms },
            "delivered" => BatchReply::Delivered { accepted_at_ms },
            "withdrawn" => BatchReply::Withdrawn { accepted_at_ms },
            "closed" => BatchReply::Closed,
            _ => return Err(rusqlite::Error::InvalidQuery),
        })
    }
}

fn batch(c: &Connection, id: &str) -> rusqlite::Result<Option<Batch>> {
    c.prepare_cached(
        "SELECT payload_digest,state,recorded_at_ms FROM mail_notice_batch WHERE batch_id=?1",
    )?
    .query_row([id], |r| {
        Ok(Batch {
            digest: r.get(0)?,
            state: r.get(1)?,
            at: r.get(2)?,
        })
    })
    .optional()
}

impl AlfonsoCoreStore {
    pub fn submit_mail_notice(
        &self,
        batch_id: &str,
        about: &MailNoticeAbout,
        now: i64,
    ) -> Result<Result<SubmitReply, SubmitRefusal>, CoreStoreError> {
        let digest = blake3::hash(
            &serde_json::to_vec(about).map_err(|e| CoreStoreError::new(e.to_string()))?,
        )
        .to_hex()
        .to_string();
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if let Some(first) = batch(&tx, batch_id)? {
                return if first.state == "closed" {
                    Ok(Ok(SubmitReply::Closed))
                } else if first.digest.as_deref() == Some(&digest) {
                    Ok(Ok(SubmitReply::Accepted { accepted_at_ms: first.at, replayed: true }))
                } else {
                    Ok(Err(SubmitRefusal::BatchConflict))
                };
            }
            if !self.mail_assignments_are_current() {
                return Ok(Err(SubmitRefusal::AssignmentsUnknown));
            }
            let Some(agent) = assignments::current_agent(&tx, about)? else {
                if self.mail_assignment_pending(about) {
                    return Ok(Err(SubmitRefusal::AssignmentsUnknown));
                }
                return Ok(Ok(SubmitReply::AssignmentNotCurrent));
            };
            if !assignments::local_mail_head(&tx, &agent)? {
                return Ok(Err(SubmitRefusal::AssignmentsUnknown));
            }
            let earlier = tx.prepare_cached("SELECT batch_id FROM mail_notice_batch WHERE assignment_id=?1 AND state='waiting'")?
                .query_row([&about.assignment_id], |r| r.get(0)).optional()?;
            if let Some(batch_id) = earlier {
                return Ok(Ok(SubmitReply::EarlierWaiting { batch_id }));
            }
            // The assignment owner may not have observed the move yet.
            // A frozen or departed source must not queue another batch.
            crate::agent_move::agent_write(&tx, &agent)?;
            let item_id = insert_notice(&tx, &agent, about, now)?;
            tx.execute("INSERT INTO mail_notice_batch(batch_id,payload_digest,assignment_id,revision,item_id,state,recorded_at_ms)
                VALUES(?1,?2,?3,?4,?5,'waiting',?6)", params![batch_id,digest,about.assignment_id,about.revision,item_id,now])?;
            tx.commit()?;
            Ok(Ok(SubmitReply::Accepted { accepted_at_ms: now, replayed: false }))
        })
    }

    pub fn read_mail_notice(&self, batch_id: &str) -> Result<BatchReply, CoreStoreError> {
        self.with_read(|c| batch(c, batch_id)?.map_or(Ok(BatchReply::Unknown), Batch::reply))
    }

    pub fn close_mail_notice(
        &self,
        batch_id: &str,
        now: i64,
    ) -> Result<BatchReply, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            if let Some(first) = batch(&tx, batch_id)? {
                return first.reply();
            }
            tx.execute("INSERT INTO mail_notice_batch(batch_id,state,recorded_at_ms) VALUES(?1,'closed',?2)", params![batch_id,now])?;
            tx.commit()?;
            Ok(BatchReply::Closed)
        })
    }

    pub fn withdraw_mail_notice(
        &self,
        assignment_id: &str,
        revision: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let waiting: Option<String> = tx
                .prepare_cached(
                    "SELECT i.item_id FROM mail_notice_batch b
                JOIN inbox_item i USING(item_id) WHERE b.assignment_id=?1 AND b.revision=?2
                AND b.state='waiting' AND i.state='pending'",
                )?
                .query_row(params![assignment_id, revision], |r| r.get(0))
                .optional()?;
            let Some(item) = waiting.map(|id| load_item(&tx, &id)).transpose()?.flatten() else {
                return Ok(false);
            };
            retire_item_tx(&tx, &item, "withdrawn", now)?;
            tx.commit()?;
            Ok(true)
        })
    }

    pub(crate) fn mail_assignments_are_current(&self) -> bool {
        self.mail_assignments_current.load(Ordering::Acquire)
    }
}

fn insert_notice(
    tx: &Transaction<'_>,
    agent: &str,
    about: &MailNoticeAbout,
    now: i64,
) -> rusqlite::Result<String> {
    let mut about_value = json!(about);
    about_value["kind"] = json!("mail");
    let context = InboxContext::namespaced(SENDER, FAMILY, FAMILY, Attention::Wake, false)
        .with_source(json!({"about":about_value}), false);
    let notice = Notice::new(
        crate::mint_id(tx, FAMILY)?,
        Content::text(mail_text(about)),
        Attention::Wake,
    );
    insert_tx(
        tx,
        &context,
        &InboxTarget::Head(agent.into()),
        &notice,
        &[],
        now,
    )?
    .map_err(|refusal| {
        rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(refusal.message)))
    })?
    .item_id
    .ok_or(rusqlite::Error::QueryReturnedNoRows)
}
