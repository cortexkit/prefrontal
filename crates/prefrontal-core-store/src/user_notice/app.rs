use super::*;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct UserNoticeMute {
    pub id: i64,
    pub sender_kind: String,
    pub sender_id: String,
    pub prefix: Option<String>,
    pub until: Option<i64>,
}

pub struct UserNoticePage {
    pub notices: Vec<UserNoticeListRow>,
    pub mutes: Vec<UserNoticeMute>,
    pub next: Option<(i64, i64)>,
}

pub struct UserNoticeListRow {
    pub notice: UserNotice,
    pub message: Option<SayNotice>,
}

#[derive(Debug)]
pub enum UserNoticeAppError {
    NotFound,
    MuteInvalid,
    Storage(CoreStoreError),
}

impl From<CoreStoreError> for UserNoticeAppError {
    fn from(value: CoreStoreError) -> Self {
        Self::Storage(value)
    }
}

fn mute_row(row: &Row<'_>) -> rusqlite::Result<UserNoticeMute> {
    Ok(UserNoticeMute {
        id: row.get("id")?,
        sender_kind: row.get("sender_kind")?,
        sender_id: row.get("sender_id")?,
        prefix: row.get("prefix")?,
        until: row.get("until")?,
    })
}

impl UserNoticeMute {
    pub fn matches(&self, notice: &UserNotice) -> bool {
        self.sender_kind == notice.sender_kind
            && self.sender_id == notice.sender_id
            && (self.prefix.is_none()
                || self.prefix.as_deref()
                    == notice
                        .key
                        .as_deref()
                        .map(|key| key.split(':').next().unwrap()))
    }
}

impl AlfonsoCoreStore {
    /// Whether a timed mute has lapsed but its row has not been cleaned up yet.
    pub fn has_elapsed_user_notice_mutes(&self, now: i64) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM user_notice_mute WHERE until<=?1)",
                [now],
                |row| row.get(0),
            )
        })
    }

    /// Notices and every active mute come from one read snapshot, on every page.
    pub fn list_user_notices(
        &self,
        cursor: Option<(i64, i64)>,
        limit: usize,
        now: i64,
    ) -> Result<UserNoticePage, CoreStoreError> {
        self.with_read(|conn| {
            let tx = conn;
            let limit = limit.clamp(1, 200);
            let mut notices = {
                let mut q = tx.prepare_cached("SELECT n.*, s.call_key, s.runner, s.harness, s.session_id, s.collapse_id, s.excerpt, s.deliver
                    FROM user_notice n LEFT JOIN say_notice s ON s.notice_id=n.id AND s.update_count=n.update_count
                    WHERE n.state IN ('unread','read','resolved') AND n.expired_at IS NULL
                    AND (?1 IS NULL OR (n.updated_at,n.id)<(?1,?2)) ORDER BY n.updated_at DESC,n.id DESC LIMIT +?3")?;
                let rows = q.query_map(params![cursor.map(|c| c.0), cursor.map(|c| c.1), limit as i64 + 1], |row| {
                    Ok(UserNoticeListRow { notice: row_to_user_notice(row)?, message: say::joined_say_notice(row)? })
                })?.collect::<rusqlite::Result<Vec<_>>>()?;
                rows
            };
            let next = if notices.len() > limit {
                notices.truncate(limit);
                notices.last().map(|row| (row.notice.updated_at,row.notice.id))
            } else { None };
            let mutes = {
                let mut q = tx.prepare_cached("SELECT * FROM user_notice_mute WHERE until IS NULL OR until>?1 ORDER BY id")?;
                let rows = q.query_map([now], mute_row)?.collect::<rusqlite::Result<Vec<_>>>()?;
                rows
            };
            Ok(UserNoticePage { notices, mutes, next })
        })
    }

    /// Read and dismiss do not change the last-send clock or withdraw pushes.
    pub fn transition_user_notice(
        &self,
        id: i64,
        dismiss: bool,
        now: i64,
    ) -> Result<Option<(i64, String)>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let Some(row) = get_conn(&tx, id)?.filter(|row| row.expired_at.is_none()) else {
                return Ok(None);
            };
            let state = if dismiss && row.state != "dismissed" {
                tx.execute(
                    "UPDATE user_notice SET state='dismissed',dismissed_at=?2 WHERE id=?1",
                    params![id, now],
                )?;
                "dismissed".into()
            } else if !dismiss && row.state == "unread" {
                tx.execute(
                    "UPDATE user_notice SET state='read',read_at=?2 WHERE id=?1",
                    params![id, now],
                )?;
                "read".into()
            } else {
                row.state
            };
            tx.commit()?;
            Ok(Some((id, state)))
        })
    }

    /// Mark every open notice that hasn't changed since `through` as read, muted ones
    /// too, and say how many. A notice that arrives or changes later stays unread.
    pub fn read_user_notices_through(
        &self,
        through: i64,
        now: i64,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE user_notice SET state='read',read_at=?2
                 WHERE state='unread' AND expired_at IS NULL AND updated_at<=?1",
                params![through, now],
            )
        })
    }

    pub fn mute_user_notice(
        &self,
        id: i64,
        scope: &str,
        duration: &str,
        now: i64,
    ) -> Result<UserNoticeMute, UserNoticeAppError> {
        let until = match duration {
            "1d" => Some(now.saturating_add(86_400_000)),
            "7d" => Some(now.saturating_add(7 * 86_400_000)),
            "forever" => None,
            _ => return Err(UserNoticeAppError::MuteInvalid),
        };
        if !matches!(scope, "sender" | "prefix") {
            return Err(UserNoticeAppError::MuteInvalid);
        }
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let Some(row) = get_conn(&tx,id)?.filter(|row| row.expired_at.is_none()) else { return Ok(Err(UserNoticeAppError::NotFound)); };
            let prefix = if scope == "prefix" {
                let Some(key) = row.key.as_deref() else { return Ok(Err(UserNoticeAppError::MuteInvalid)); };
                Some(key.split(':').next().unwrap())
            } else {
                if row.sender_kind == "system" { return Ok(Err(UserNoticeAppError::MuteInvalid)); }
                None
            };
            crate::agent_move::mute_write(&tx, &row.sender_kind, &row.sender_id)?;
            // Scope participates in identity: a sender mute and an empty prefix coexist.
            let mute = tx.query_row("INSERT INTO user_notice_mute(id,sender_kind,sender_id,scope,prefix,until)
                VALUES ((SELECT last_id+1 FROM user_notice_id_floor WHERE table_name='user_notice_mute'),?1,?2,?3,?4,?5)
                ON CONFLICT DO UPDATE SET until=CASE WHEN user_notice_mute.until IS NULL OR excluded.until IS NULL THEN NULL
                    ELSE max(user_notice_mute.until,excluded.until) END RETURNING *",
                params![row.sender_kind,row.sender_id,scope,prefix,until],mute_row)?;
            tx.commit()?;
            Ok(Ok(mute))
        })?
    }

    pub fn unmute_user_notice(&self, id: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let mute = tx
                .query_row("SELECT * FROM user_notice_mute WHERE id=?1", [id], mute_row)
                .optional()?;
            if let Some(mute) = mute {
                crate::agent_move::mute_write(&tx, &mute.sender_kind, &mute.sender_id)?;
                tx.execute("DELETE FROM user_notice_mute WHERE id=?1", [id])?;
            }
            tx.commit()
        })
    }
}

#[cfg(test)]
mod tests;
