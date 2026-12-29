use super::*;

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;

/// Authenticated sender identity. Agent callers must derive this from head scope.
pub struct UserNoticeSender<'a> {
    pub kind: &'a str,
    pub id: &'a str,
    pub subject_agent_id: Option<&'a str>,
}

/// Content already validated by core, including ask-compatible attachments.
pub struct UserNoticeContent {
    pub title: String,
    pub body: Option<String>,
    pub words_json: Option<String>,
    pub severity: String,
    pub key: Option<String>,
    pub attachments: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserNoticeSendReply {
    pub id: i64,
    pub outcome: String,
    pub rate_limited: String,
    pub delivered_severity: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct UserNoticeResolveReply {
    pub id: i64,
    pub state: String,
    pub resolution: Option<String>,
}

pub(super) fn replay(
    conn: &Connection,
    sender: &UserNoticeSender<'_>,
    client_id: Option<&str>,
) -> rusqlite::Result<Option<UserNoticeSendReply>> {
    let Some(client_id) = client_id else {
        return Ok(None);
    };
    conn.query_row(
        "SELECT reply_json FROM user_notice_client_reply
         WHERE sender_kind=?1 AND sender_id=?2 AND client_id=?3",
        params![sender.kind, sender.id, client_id],
        |row| {
            let json: String = row.get(0)?;
            serde_json::from_str(&json).map_err(|err| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Text,
                    Box::new(err),
                )
            })
        },
    )
    .optional()
}

// Each window reuses only its own charge; an info send cannot reserve urgent room.
fn charge(
    conn: &Connection,
    sender: &UserNoticeSender<'_>,
    key: Option<&str>,
    window: &str,
    now: i64,
) -> rusqlite::Result<(bool, bool)> {
    if let Some(key) = key {
        let reused = conn
            .query_row(
                "SELECT limited FROM user_notice_send_charge
             WHERE sender_kind=?1 AND sender_id=?2 AND key=?3 AND window=?4 AND counted_at>?5
             ORDER BY counted_at DESC LIMIT 1",
                params![sender.kind, sender.id, key, window, now - HOUR],
                |row| row.get::<_, bool>(0),
            )
            .optional()?;
        if let Some(limited) = reused {
            return Ok((limited, false));
        }
    }
    let (length, limit) = if window == "daily" {
        (DAY, 20)
    } else {
        (HOUR, 3)
    };
    let count: i64 = conn.query_row(
        "SELECT count(*) FROM user_notice_send_charge
         WHERE window=?2 AND counted_at>?3 AND (
              (?4!='module' AND ((sender_kind='agent' AND sender_id=?1)
              OR (sender_kind='flow' AND notice_id IN (
                  SELECT id FROM user_notice WHERE subject_agent_id=?1))))
              OR (sender_kind='module' AND ?4='module' AND sender_id=?1))",
        params![
            sender.subject_agent_id.unwrap_or(sender.id),
            window,
            now - length,
            sender.kind
        ],
        |row| row.get(0),
    )?;
    Ok((count >= limit, true))
}

pub(super) fn muted_conn(
    conn: &Connection,
    notice: &UserNotice,
    now: i64,
) -> rusqlite::Result<bool> {
    let prefix = notice
        .key
        .as_deref()
        .map(|key| key.split(':').next().unwrap());
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM user_notice_mute
         WHERE sender_kind=?1 AND sender_id=?2 AND (until IS NULL OR until>?3)
         AND (scope='sender' OR (scope='prefix' AND prefix=?4)))",
        params![notice.sender_kind, notice.sender_id, now, prefix],
        |row| row.get(0),
    )
}

pub(super) fn send_conn(
    conn: &Connection,
    sender: &UserNoticeSender<'_>,
    client_id: Option<&str>,
    validate: impl FnOnce() -> Result<UserNoticeContent, &'static str>,
    clock: impl FnOnce() -> i64,
) -> rusqlite::Result<Result<UserNoticeSendReply, &'static str>> {
    if let Some(reply) = replay(conn, sender, client_id)? {
        return Ok(Ok(reply));
    }
    let content = match validate() {
        Ok(content) => content,
        Err(code) => return Ok(Err(code)),
    };
    let now = clock();
    let daily = if sender.kind == "system" {
        (false, false)
    } else {
        charge(conn, sender, content.key.as_deref(), "daily", now)?
    };
    let urgent = if sender.kind == "system" || content.severity != "urgent" {
        (false, false)
    } else {
        charge(conn, sender, content.key.as_deref(), "urgent", now)?
    };
    let (severity, mark) = if daily.0 {
        ("info", "daily")
    } else if urgent.0 {
        ("attention", "urgent_hourly")
    } else {
        (content.severity.as_str(), "none")
    };
    let previous = match content.key.as_deref() {
        Some(key) => get_by_key_conn(conn, sender.kind, sender.id, key)?,
        None => None,
    };
    let (mut notice, outcome) = if let Some(mut notice) = previous {
        let reopened = notice.dismissed_at.is_some()
            || notice.resolved_at.is_some()
            || notice.expired_at.is_some();
        if reopened {
            // A keyed notice keeps its ID, but the prior summary was for the
            // previous alert and must not follow it into a new lifetime.
            conn.execute(
                "DELETE FROM user_notice_summary_push WHERE notice_id=?1",
                [notice.id],
            )?;
            conn.execute(
                "UPDATE user_notice SET attention_summary_pass=NULL WHERE id=?1",
                [notice.id],
            )?;
            notice.resolution = None;
            notice.dismissed_at = None;
            notice.resolved_at = None;
            notice.expired_at = None;
            notice.last_pushed_severity = None;
            notice.pushed_update_count = None;
            notice.pushed_at = None;
        }
        notice.subject_agent_id = sender.subject_agent_id.map(str::to_owned);
        notice.title = content.title;
        notice.body = content.body;
        notice.words_json = content.words_json;
        notice.attachments = content.attachments;
        notice.requested_severity = content.severity.clone();
        notice.delivered_severity = severity.into();
        notice.rate_limit_mark = mark.into();
        notice.state = "unread".into();
        notice.read_at = None;
        notice.updated_at = now;
        notice.update_count += 1;
        (notice, if reopened { "reopened" } else { "updated" })
    } else {
        (
            insert_conn(
                conn,
                &NewUserNotice {
                    sender_kind: sender.kind.into(),
                    sender_id: sender.id.into(),
                    subject_agent_id: sender.subject_agent_id.map(str::to_owned),
                    key: content.key.clone(),
                    requested_severity: content.severity.clone(),
                    delivered_severity: severity.into(),
                    rate_limit_mark: mark.into(),
                    title: content.title,
                    body: content.body,
                    words_json: content.words_json,
                    attachments: content.attachments,
                    now,
                },
            )?,
            "created",
        )
    };
    // A committed urgent reservation is the outbox: dispatch/recovery uses
    // notice-<id>:update:<pushed_update_count> and its per-device receipts.
    // Muted sends reserve nothing, so unmuting cannot release an old push.
    if severity == "urgent"
        && notice.last_pushed_severity.as_deref() != Some("urgent")
        && !muted_conn(conn, &notice, now)?
    {
        notice.last_pushed_severity = Some("urgent".into());
        notice.pushed_update_count = Some(notice.update_count);
        notice.pushed_at = Some(now);
    }
    save_conn(conn, &notice)?;
    if let Some(key) = notice.key.as_deref().filter(|_| sender.kind == "agent") {
        super::retraction::supersede(conn, sender.id, key)?;
    }
    for (window, (limited, insert)) in [("daily", daily), ("urgent", urgent)] {
        if insert {
            conn.execute(
                        "INSERT INTO user_notice_send_charge(sender_kind,sender_id,key,notice_id,window,limited,counted_at)
                         VALUES (?1,?2,?3,?4,?5,?6,?7)",
                        params![sender.kind, sender.id, notice.key, notice.id, window, limited, now],
                    )?;
        }
    }
    let reply = UserNoticeSendReply {
        id: notice.id,
        outcome: outcome.into(),
        rate_limited: mark.into(),
        delivered_severity: severity.into(),
    };
    if let Some(client_id) = client_id {
        let json = serde_json::to_string(&reply).expect("notice reply is serializable");
        conn.execute(
                    "INSERT INTO user_notice_client_reply(sender_kind,sender_id,client_id,notice_id,reply_json)
                     VALUES (?1,?2,?3,?4,?5)",
                    params![sender.kind, sender.id, client_id, notice.id, json],
                )?;
    }
    Ok(Ok(reply))
}

pub(crate) fn send_system_attention_notice_conn(
    conn: &Connection,
    agent_id: &str,
    key: &str,
    text: &str,
    clock: impl FnOnce() -> i64,
) -> rusqlite::Result<()> {
    send_system_attention_notice_with_subject_conn(conn, Some(agent_id), key, text, clock)
}

pub(crate) fn send_system_attention_notice_with_subject_conn(
    conn: &Connection,
    subject_agent_id: Option<&str>,
    key: &str,
    text: &str,
    clock: impl FnOnce() -> i64,
) -> rusqlite::Result<()> {
    let sender = UserNoticeSender {
        kind: "system",
        id: "system",
        subject_agent_id,
    };
    send_conn(
        conn,
        &sender,
        Some(key),
        || {
            Ok(UserNoticeContent {
                title: text.into(),
                body: None,
                words_json: None,
                severity: "attention".into(),
                key: Some(key.into()),
                attachments: None,
            })
        },
        clock,
    )?
    .map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(())
}

pub(crate) fn send_own_notice_conn(
    conn: &Connection,
    subject_agent_id: Option<&str>,
    key: &str,
    notice: &dyn super::own::OwnNotice,
    clock: impl FnOnce() -> i64,
) -> rusqlite::Result<()> {
    send_system_notice_content_conn(conn, subject_agent_id, key, || notice.content(), clock)
}

pub(crate) fn send_system_notice_content_conn(
    conn: &Connection,
    subject_agent_id: Option<&str>,
    key: &str,
    content: impl FnOnce() -> UserNoticeContent,
    clock: impl FnOnce() -> i64,
) -> rusqlite::Result<()> {
    send_conn(
        conn,
        &UserNoticeSender {
            kind: "system",
            id: "system",
            subject_agent_id,
        },
        Some(key),
        || {
            let mut content = content();
            content.key = Some(key.into());
            Ok(content)
        },
        clock,
    )?
    .map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(())
}

pub(super) fn resolve_conn(
    conn: &Connection,
    sender: &UserNoticeSender<'_>,
    key: Option<&str>,
    id: Option<i64>,
    resolution: Option<&str>,
    clock: impl FnOnce() -> i64,
) -> rusqlite::Result<Option<UserNoticeResolveReply>> {
    let row = match (key, id) {
        (_, Some(id)) => get_conn(conn, id)?,
        (Some(key), None) => get_by_key_conn(conn, sender.kind, sender.id, key)?,
        _ => None,
    };
    let Some(mut row) = row.filter(|row| {
        row.sender_kind == sender.kind
            && row.sender_id == sender.id
            && row.expired_at.is_none()
            && key.is_none_or(|key| row.key.as_deref() == Some(key))
    }) else {
        return Ok(None);
    };
    if row.resolved_at.is_none() {
        row.resolved_at = Some(clock());
        row.resolution = resolution.map(str::to_owned);
        if row.state != "dismissed" {
            row.state = "resolved".into();
        }
        save_conn(conn, &row)?;
    }
    Ok(Some(UserNoticeResolveReply {
        id: row.id,
        state: row.state,
        resolution: row.resolution,
    }))
}

impl AlfonsoCoreStore {
    /// Send a system notice to the person about an agent, with a replay key.
    pub fn send_system_attention_notice(
        &self,
        agent_id: &str,
        key: &str,
        text: &str,
        clock: impl FnOnce() -> i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            send_system_attention_notice_conn(&tx, agent_id, key, text, clock)?;
            tx.commit()
        })
    }

    /// Check a committed first reply before preparing attachments outside the
    /// notice transaction. `send_user_notice` checks again under the writer so
    /// concurrent sends still return the same first reply.
    pub fn replay_user_notice(
        &self,
        sender: &UserNoticeSender<'_>,
        client_id: Option<&str>,
    ) -> Result<Option<UserNoticeSendReply>, CoreStoreError> {
        self.with_conn(|conn| replay(conn, sender, client_id))
    }

    /// The caller checks head admission and client-id format before entering here.
    /// Validation runs after replay lookup, under the same IMMEDIATE transaction
    /// as the charge counts, row, urgent reservation and first-reply claim.
    /// `clock` runs after acquiring the writer, so waiting for it cannot age a send.
    pub fn send_user_notice(
        &self,
        sender: &UserNoticeSender<'_>,
        client_id: Option<&str>,
        validate: impl FnOnce() -> Result<UserNoticeContent, &'static str>,
        clock: impl FnOnce() -> i64,
    ) -> Result<Result<UserNoticeSendReply, &'static str>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let reply = send_conn(&tx, sender, client_id, validate, clock)?;
            tx.commit()?;
            Ok(reply)
        })
    }

    /// Sender-scoped resolution never changes updated_at and never submits a push.
    pub fn resolve_user_notice(
        &self,
        sender: &UserNoticeSender<'_>,
        key: Option<&str>,
        id: Option<i64>,
        resolution: Option<&str>,
        clock: impl FnOnce() -> i64,
    ) -> Result<Option<UserNoticeResolveReply>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let reply = resolve_conn(&tx, sender, key, id, resolution, clock)?;
            tx.commit()?;
            Ok(reply)
        })
    }
}

#[cfg(test)]
mod tests;
