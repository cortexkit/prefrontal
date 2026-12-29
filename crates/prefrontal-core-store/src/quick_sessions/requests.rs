use super::*;

pub enum RequestState {
    Pending,
    Replay(String),
    Reused,
}

#[repr(i64)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteStep {
    ReleaseRunner = 0,
    EraseContext = 1,
    ReleaseScope = 2,
}

impl DeleteStep {
    fn read(value: i64) -> rusqlite::Result<Self> {
        match value {
            0 => Ok(Self::ReleaseRunner),
            1 => Ok(Self::EraseContext),
            2 => Ok(Self::ReleaseScope),
            _ => Err(rusqlite::Error::IntegralValueOutOfRange(2, value)),
        }
    }
}

pub(super) fn save_reply(conn: &Connection, key: &str, reply_json: &str) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE quick_session_requests SET reply_json=?2 WHERE request_key=?1 AND reply_json IS NULL",
        params![key, reply_json],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn claim_quick_session_request(
        &self,
        key: &str,
        method: &str,
        fingerprint: &str,
    ) -> Result<RequestState, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            tx.execute(
                "INSERT INTO quick_session_requests(request_key,method,fingerprint)
                 VALUES (?1,?2,?3) ON CONFLICT DO NOTHING",
                params![key, method, fingerprint],
            )?;
            let state = tx.query_row(
                "SELECT method,fingerprint,reply_json FROM quick_session_requests WHERE request_key=?1",
                [key],
                |row| {
                    if row.get_ref(0)?.as_str()? != method || row.get_ref(1)?.as_str()? != fingerprint {
                        return Ok(RequestState::Reused);
                    }
                    Ok(match row.get(2)? {
                        Some(reply) => RequestState::Replay(reply),
                        None => RequestState::Pending,
                    })
                },
            )?;
            tx.commit()?;
            Ok(state)
        })
    }

    pub fn save_quick_session_reply(
        &self,
        key: &str,
        reply_json: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| save_reply(conn, key, reply_json))
    }

    pub fn begin_quick_session_delete(&self, key: &str, id: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE quick_sessions SET delete_request_key=?1
                 WHERE id=?2 AND delete_request_key IS NULL AND (opened=1 OR EXISTS (
                    SELECT 1 FROM quick_session_requests r WHERE r.request_key=open_request_key
                    AND r.reply_json IS NOT NULL))",
                params![key, id],
            )?;
            Ok(())
        })
    }

    /// An open with a final reply can be deleted even if delivery was never proved.
    pub fn quick_session_for_deletion(
        &self,
        id: &str,
    ) -> Result<Option<StoredSession>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!(
                    "{SELECT} WHERE id=?1 AND (opened=1 OR EXISTS (
                SELECT 1 FROM quick_session_requests r WHERE r.request_key=open_request_key
                AND r.reply_json IS NOT NULL))"
                ),
                [id],
                decode,
            )
            .optional()
        })
    }

    pub fn quick_session_delete_step(
        &self,
        id: &str,
    ) -> Result<Option<DeleteStep>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
            "SELECT delete_step FROM quick_sessions WHERE id=?1 AND delete_request_key IS NOT NULL",
            [id], |r| DeleteStep::read(r.get(0)?),
        ).optional()
        })
    }

    pub fn pending_quick_session_deletes(
        &self,
    ) -> Result<Vec<(String, String, DeleteStep)>, CoreStoreError> {
        self.with_read(|conn| conn.prepare_cached(
            "SELECT delete_request_key,id,delete_step FROM quick_sessions WHERE delete_request_key IS NOT NULL",
        )?.query_map([], |r| Ok((r.get(0)?,r.get(1)?,DeleteStep::read(r.get(2)?)?)))?.collect())
    }

    /// Runner release ends the chat for the app. Persist the reply and the
    /// watch version in the same commit that hides it from lists.
    pub fn mark_quick_session_runner_released(
        &self,
        key: &str,
        id: &str,
        reply_json: &str,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = transaction(conn)?;
            let original: String = tx.query_row(
                "UPDATE quick_sessions SET delete_step=1 WHERE id=?1 AND delete_step=0
                 AND delete_request_key IS NOT NULL RETURNING delete_request_key",
                [id],
                |r| r.get(0),
            )?;
            save_reply(&tx, &original, reply_json)?;
            save_reply(&tx, key, reply_json)?;
            let version = next_version(&tx)?;
            tx.commit()?;
            Ok(Some(version))
        })
    }

    pub fn mark_quick_session_context_done(&self, id: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE quick_sessions SET delete_step=2 WHERE id=?1 AND delete_step=1",
                [id],
            )?;
            Ok(())
        })
    }

    pub fn finish_quick_session_delete(&self, id: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM quick_sessions WHERE id=?1 AND delete_step=2 AND scope_live=0
                 AND delete_request_key IS NOT NULL",
                [id],
            )?;
            Ok(())
        })
    }
}
