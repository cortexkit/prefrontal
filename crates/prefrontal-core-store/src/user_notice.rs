//! Durable user notices, separate from notices addressed to agents in the inbox.
//!
//! Send composes persistence, rate limits, replay and urgent push reservation in
//! one transaction. Caller admission and attachment validation live in core.

use rusqlite::{
    named_params, params, Connection, OptionalExtension, Row, Transaction, TransactionBehavior,
};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub fn decision_wait_delay_ms(global: Option<&serde_json::Value>) -> i64 {
    global
        .and_then(|value| value["notices"]["decision_wait_minutes"].as_i64())
        .unwrap_or(180)
        .saturating_mul(60_000)
}

mod app;
mod flow;
mod push;
mod retention;
mod retraction;
mod say;
mod send;
#[cfg(test)]
pub(crate) use send::send_system_attention_notice_with_subject_conn;
pub(crate) use send::{send_own_notice_conn, send_system_notice_content_conn};
pub(crate) mod system;
pub use app::{UserNoticeAppError, UserNoticeListRow, UserNoticeMute, UserNoticePage};
pub use push::UserNoticePush;
pub use retraction::SayRetraction;
pub use say::{SayNotice, SayNoticeDelivery};
pub use send::{UserNoticeContent, UserNoticeResolveReply, UserNoticeSendReply, UserNoticeSender};
pub mod own;
pub use system::{system_notice_prefix_label, valid_system_notice_key, QuotaWait, QuotaWaitInputs};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct UserNotice {
    pub id: i64,
    pub sender_kind: String,
    pub sender_id: String,
    pub subject_agent_id: Option<String>,
    pub key: Option<String>,
    pub requested_severity: String,
    pub delivered_severity: String,
    pub last_pushed_severity: Option<String>,
    pub pushed_update_count: Option<i64>,
    pub rate_limit_mark: String,
    pub update_count: i64,
    pub title: String,
    pub body: Option<String>,
    /// Only person-facing projections expose the words saved with the English.
    #[serde(skip)]
    pub words_json: Option<String>,
    /// JSON encoded using the same attachment shapes as asks.
    pub attachments: Option<String>,
    pub resolution: Option<String>,
    pub state: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub read_at: Option<i64>,
    pub dismissed_at: Option<i64>,
    pub resolved_at: Option<i64>,
    pub expired_at: Option<i64>,
    pub pushed_at: Option<i64>,
}

impl UserNotice {
    /// Old rows, or rows without a usable words object, still have their English.
    pub fn person_words(&self) -> Option<serde_json::Value> {
        let value: serde_json::Value = serde_json::from_str(self.words_json.as_deref()?).ok()?;
        value.is_object().then_some(value)
    }
}

/// Initial content of an unread notice. The database allocates its numeric id.
#[derive(Debug, Clone)]
pub struct NewUserNotice {
    pub sender_kind: String,
    pub sender_id: String,
    pub subject_agent_id: Option<String>,
    pub key: Option<String>,
    pub requested_severity: String,
    pub delivered_severity: String,
    pub rate_limit_mark: String,
    pub title: String,
    pub body: Option<String>,
    pub words_json: Option<String>,
    pub attachments: Option<String>,
    pub now: i64,
}

pub(crate) fn row_to_user_notice(row: &Row<'_>) -> rusqlite::Result<UserNotice> {
    Ok(UserNotice {
        id: row.get("id")?,
        sender_kind: row.get("sender_kind")?,
        sender_id: row.get("sender_id")?,
        subject_agent_id: row.get("subject_agent_id")?,
        key: row.get("key")?,
        requested_severity: row.get("requested_severity")?,
        delivered_severity: row.get("delivered_severity")?,
        last_pushed_severity: row.get("last_pushed_severity")?,
        pushed_update_count: row.get("pushed_update_count")?,
        rate_limit_mark: row.get("rate_limit_mark")?,
        update_count: row.get("update_count")?,
        title: row.get("title")?,
        body: row.get("body")?,
        words_json: row.get("words_json")?,
        attachments: row.get("attachments")?,
        resolution: row.get("resolution")?,
        state: row.get("state")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
        read_at: row.get("read_at")?,
        dismissed_at: row.get("dismissed_at")?,
        resolved_at: row.get("resolved_at")?,
        expired_at: row.get("expired_at")?,
        pushed_at: row.get("pushed_at")?,
    })
}

pub(crate) fn get_conn(conn: &Connection, id: i64) -> rusqlite::Result<Option<UserNotice>> {
    conn.query_row(
        "SELECT * FROM user_notice WHERE id=?1",
        [id],
        row_to_user_notice,
    )
    .optional()
}

pub(crate) fn get_by_key_conn(
    conn: &Connection,
    sender_kind: &str,
    sender_id: &str,
    key: &str,
) -> rusqlite::Result<Option<UserNotice>> {
    conn.query_row(
        "SELECT * FROM user_notice WHERE sender_kind=?1 AND sender_id=?2 AND key=?3",
        params![sender_kind, sender_id, key],
        row_to_user_notice,
    )
    .optional()
}

pub(crate) fn insert_conn(
    conn: &Connection,
    input: &NewUserNotice,
) -> rusqlite::Result<UserNotice> {
    conn.query_row(
        "INSERT INTO user_notice(id,sender_kind,sender_id,subject_agent_id,key,
            requested_severity,delivered_severity,rate_limit_mark,title,body,attachments,words_json,created_at,updated_at)
         VALUES ((SELECT last_id+1 FROM user_notice_id_floor WHERE table_name='user_notice'),
            ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?12) RETURNING *",
        params![input.sender_kind, input.sender_id, input.subject_agent_id, input.key,
            input.requested_severity, input.delivered_severity, input.rate_limit_mark,
            input.title, input.body, input.attachments, input.words_json, input.now],
        row_to_user_notice,
    )
}

/// Replace mutable fields, preserving the row's identity and creation timestamp.
/// Callers supply lifecycle timestamps and update counts as part of their policy.
pub(crate) fn save_conn(conn: &Connection, notice: &UserNotice) -> rusqlite::Result<bool> {
    conn.execute(
        "UPDATE user_notice SET subject_agent_id=:subject_agent_id,
            requested_severity=:requested_severity,delivered_severity=:delivered_severity,
            last_pushed_severity=:last_pushed_severity,pushed_update_count=:pushed_update_count,
            rate_limit_mark=:rate_limit_mark,update_count=:update_count,title=:title,body=:body,
            attachments=:attachments,words_json=:words_json,resolution=:resolution,state=:state,updated_at=:updated_at,
            read_at=:read_at,dismissed_at=:dismissed_at,resolved_at=:resolved_at,
            expired_at=:expired_at,pushed_at=:pushed_at
         WHERE id=:id AND sender_kind=:sender_kind AND sender_id=:sender_id AND key IS :key",
        named_params! {
            ":id": notice.id, ":sender_kind": notice.sender_kind, ":sender_id": notice.sender_id,
            ":key": notice.key, ":subject_agent_id": notice.subject_agent_id,
            ":requested_severity": notice.requested_severity, ":delivered_severity": notice.delivered_severity,
            ":last_pushed_severity": notice.last_pushed_severity, ":pushed_update_count": notice.pushed_update_count,
            ":rate_limit_mark": notice.rate_limit_mark, ":update_count": notice.update_count,
            ":title": notice.title, ":body": notice.body, ":attachments": notice.attachments,
            ":words_json": notice.words_json,
            ":resolution": notice.resolution, ":state": notice.state, ":updated_at": notice.updated_at,
            ":read_at": notice.read_at, ":dismissed_at": notice.dismissed_at,
            ":resolved_at": notice.resolved_at, ":expired_at": notice.expired_at, ":pushed_at": notice.pushed_at,
        },
    ).map(|changed| changed != 0)
}

impl AlfonsoCoreStore {
    pub fn get_user_notice(&self, id: i64) -> Result<Option<UserNotice>, CoreStoreError> {
        self.with_read(|conn| get_conn(conn, id))
    }

    pub fn get_user_notice_by_key(
        &self,
        sender_kind: &str,
        sender_id: &str,
        key: &str,
    ) -> Result<Option<UserNotice>, CoreStoreError> {
        self.with_read(|conn| get_by_key_conn(conn, sender_kind, sender_id, key))
    }

    /// Persistence-only insertion. A send that also writes charges, push state or
    /// a client reply must instead compose `insert_conn` inside its transaction.
    pub fn create_user_notice(&self, input: &NewUserNotice) -> Result<UserNotice, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let notice = insert_conn(&tx, input)?;
            tx.commit()?;
            Ok(notice)
        })
    }

    /// Persistence-only update; does not perform send or lifecycle transitions.
    pub fn save_user_notice(&self, notice: &UserNotice) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| save_conn(conn, notice))
    }

    /// Open notices for this sender, newest first. App listing also includes resolved
    /// notices and is a separate query with a cross-sender cursor.
    pub fn list_user_notices_for_sender(
        &self,
        sender_kind: &str,
        sender_id: &str,
        limit: usize,
    ) -> Result<Vec<UserNotice>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT * FROM user_notice WHERE sender_kind=+?1 AND sender_id=+?2
                 AND state IN ('unread','read') AND expired_at IS NULL
                 ORDER BY updated_at DESC,id DESC LIMIT +?3",
            )?;
            let rows = query.query_map(
                params![sender_kind, sender_id, limit.clamp(1, 100) as i64],
                row_to_user_notice,
            )?;
            rows.collect()
        })
    }
}

#[cfg(test)]
mod tests;
