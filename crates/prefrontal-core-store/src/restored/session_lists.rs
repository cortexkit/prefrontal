use serde::Serialize;

use super::marker;
use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct RestoreSession {
    pub session: String,
    pub runner: String,
    pub harness: String,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct RestoreSessionLists {
    pub restore_run: String,
    pub this_computer: bool,
    pub kept: Vec<RestoreSession>,
    pub suppressed: Vec<RestoreSession>,
}

impl AlfonsoCoreStore {
    pub fn kept_on_restore(
        &self,
        run: &str,
    ) -> Result<Option<RestoreSessionLists>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(marker) = marker::read(conn)?.filter(|marker| marker.run == run) else {
                return Ok(None);
            };
            let mut answer = RestoreSessionLists {
                restore_run: marker.run,
                this_computer: marker.this_computer,
                kept: Vec::new(),
                suppressed: Vec::new(),
            };
            let mut stmt = conn.prepare(
                "SELECT session,runner,harness,kept FROM restore_quick_sessions r
                  WHERE restore_run=?1 AND (kept=0 OR EXISTS (
                      SELECT 1 FROM quick_sessions q WHERE q.session=r.session AND q.delete_step=0
                  )) ORDER BY session",
            )?;
            let rows = stmt.query_map([run], |row| {
                Ok((
                    RestoreSession {
                        session: row.get(0)?,
                        runner: row.get(1)?,
                        harness: row.get(2)?,
                    },
                    row.get::<_, bool>(3)?,
                ))
            })?;
            for row in rows {
                let (session, kept) = row?;
                if kept {
                    answer.kept.push(session);
                } else {
                    answer.suppressed.push(session);
                }
            }
            Ok(Some(answer))
        })
    }
}
