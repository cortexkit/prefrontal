use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SayNoticeDelivery {
    Desktop,
    Phone,
    None,
}

impl SayNoticeDelivery {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Desktop => "desktop",
            Self::Phone => "phone",
            Self::None => "none",
        }
    }
}

impl rusqlite::types::FromSql for SayNoticeDelivery {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        match value.as_str()? {
            "desktop" => Ok(Self::Desktop),
            "phone" => Ok(Self::Phone),
            "none" => Ok(Self::None),
            _ => Err(rusqlite::types::FromSqlError::InvalidType),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SayNotice {
    pub call_key: String,
    pub runner: String,
    pub harness: String,
    pub session_id: String,
    pub collapse_id: String,
    pub excerpt: String,
    pub deliver: SayNoticeDelivery,
}

pub(super) fn joined_say_notice(row: &Row<'_>) -> rusqlite::Result<Option<SayNotice>> {
    let Some(call_key) = row.get::<_, Option<String>>("call_key")? else {
        return Ok(None);
    };
    Ok(Some(say_notice_row(row, call_key)?))
}

fn say_notice_row(row: &Row<'_>, call_key: String) -> rusqlite::Result<SayNotice> {
    Ok(SayNotice {
        call_key,
        runner: row.get("runner")?,
        harness: row.get("harness")?,
        session_id: row.get("session_id")?,
        collapse_id: row.get("collapse_id")?,
        excerpt: row.get("excerpt")?,
        deliver: row.get("deliver")?,
    })
}

impl AlfonsoCoreStore {
    pub fn say_tool_reply(&self, call_id: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            let reply = conn
                .query_row(
                    "SELECT reply_json FROM say_tool_reply WHERE call_id=?1",
                    [call_id],
                    |row| row.get(0),
                )
                .optional()?;
            if reply.is_some() {
                return Ok(reply);
            }
            use crate::restored::accepted_before::{self, Accepted};
            Ok(match accepted_before::lookup(conn, "say", call_id)? {
                Some(Accepted::Exact(reply)) => Some(reply),
                Some(Accepted::Unknown) => {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                None => None,
            })
        })
    }

    pub fn save_say_tool_reply(&self, call_id: &str, reply: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO say_tool_reply(call_id,reply_json,created_at) VALUES(?1,?2,?3)",
                params![call_id, reply, crate::now_ms()],
            )?;
            Ok(())
        })
    }

    pub fn send_say_notice(
        &self,
        sender: &UserNoticeSender<'_>,
        client_id: &str,
        content: UserNoticeContent,
        message: &SayNotice,
        now: i64,
    ) -> Result<Result<UserNoticeSendReply, &'static str>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if let Some(reply) = send::replay(&tx, sender, Some(client_id))? {
                return Ok(Ok(reply));
            }
            let reply = send::send_conn(&tx, sender, Some(client_id), || Ok(content), || now)?;
            if let Ok(reply) = &reply {
                tx.execute(
                    "INSERT INTO say_notice (notice_id,update_count,call_key,runner,harness,session_id,collapse_id,excerpt,deliver_phone,deliver)
                     SELECT id,update_count,?2,?3,?4,?5,?6,?7,?8,?9 FROM user_notice WHERE id=?1
                     ON CONFLICT(notice_id) DO UPDATE SET update_count=excluded.update_count,
                       call_key=excluded.call_key,runner=excluded.runner,harness=excluded.harness,
                       session_id=excluded.session_id,collapse_id=excluded.collapse_id,
                       excerpt=excluded.excerpt,deliver_phone=excluded.deliver_phone,deliver=excluded.deliver",
                    params![reply.id, message.call_key, message.runner, message.harness, message.session_id,
                        message.collapse_id, message.excerpt, message.deliver == SayNoticeDelivery::Phone,
                        message.deliver.as_str()],
                )?;
            }
            tx.commit()?;
            Ok(reply)
        })
    }

    pub fn say_notice_for_update(
        &self,
        id: i64,
        update_count: i64,
    ) -> Result<Option<SayNotice>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT call_key,runner,harness,session_id,collapse_id,excerpt,deliver
                 FROM say_notice WHERE notice_id=?1 AND update_count=?2",
                params![id, update_count],
                |row| say_notice_row(row, row.get("call_key")?),
            )
            .optional()
        })
    }
}
