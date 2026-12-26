use std::path::Path;

use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::json;

use crate::agent_registry::{registered_head_folder, row_to_agent, SELECT_AGENT};
use crate::inbox::{
    insert_core_notice_tx, CoreNotice, CoreNoticeOutcome, InboxTarget, MODULE_NOTICE_FAMILY,
};
use crate::residence_session::residence_session_when_live;
use crate::{AlfonsoCoreStore, CoreStoreError};

pub struct BringConflictNotice<'a> {
    pub project_id: &'a str,
    pub target_root: &'a str,
    pub at: i64,
    pub text: &'a str,
}

fn cursor(conn: &Connection) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        "SELECT seq FROM project_files_watch_cursor WHERE singleton=1",
        [],
        |row| row.get(0),
    )
    .optional()
}

fn notify_heads(
    tx: &Transaction<'_>,
    seq: i64,
    bring: BringConflictNotice<'_>,
    now: i64,
) -> rusqlite::Result<Result<(), CoreStoreError>> {
    if !Path::new(bring.target_root).is_absolute() {
        return Ok(Ok(()));
    }
    let root = prefrontal_core::directory_key(bring.target_root);
    let heads = tx
        .prepare(&format!(
            "{SELECT_AGENT} WHERE project_id=?1 AND role='head' AND terminal_reason IS NULL
         AND residence_state='live'"
        ))?
        .query_map([bring.project_id], row_to_agent)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let notice = CoreNotice {
        family: MODULE_NOTICE_FAMILY,
        // A restored Engram store gives a number out a second time.
        idempotency_key: format!("engram-project-files:{seq}:{}", bring.at),
        text: bring.text.into(),
        read_more: "the .from-<computer> files beside each listed file".into(),
        source: json!({"module_id": "engram", "seq": seq}),
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: Attention::Wake,
    };
    for head in heads {
        if !crate::residence_session::board_resides_locally(tx, &head.agent_id)?
            || crate::entorhinal_residence::not_held_here(tx, &head.agent_id)?
        {
            continue;
        }
        // Plugin heads may store their folder on the session instead of on the residence.
        let folder = match registered_head_folder(tx, &head)? {
            Some(root) => Some(root),
            None => match head
                .residence
                .as_ref()
                .and_then(residence_session_when_live)
            {
                Some(session) => {
                    crate::peer_messages::directory_for_external_session(tx, &session)?
                        .map(|path| prefrontal_core::directory_key(&path))
                }
                None => None,
            },
        };
        if folder.as_deref().map(Path::new) != Some(Path::new(&root)) {
            continue;
        }
        if let CoreNoticeOutcome::Refused { code } =
            insert_core_notice_tx(tx, &InboxTarget::Head(head.agent_id), &notice, now)?
        {
            return Ok(Err(CoreStoreError::new(format!(
                "project files inbox notice refused: {code}"
            ))));
        }
    }
    Ok(Ok(()))
}

impl AlfonsoCoreStore {
    pub fn project_files_watch_cursor(&self) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(cursor)
    }

    /// Commit the notices and the checkpoint together so a restart never loses a notice
    /// by skipping its row or repeats a completed fan-out. `seq` can be lower than the
    /// checkpoint: Engram's numbers start again when its store is restored.
    pub fn record_project_files_watch_row(
        &self,
        seq: i64,
        notice: Option<BringConflictNotice<'_>>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            if let Some(notice) = notice {
                if let Err(error) = notify_heads(&tx, seq, notice, now)? {
                    return Ok(Err(error));
                }
            }
            tx.execute(
                "INSERT INTO project_files_watch_cursor(singleton,seq) VALUES (1,?1)
                 ON CONFLICT(singleton) DO UPDATE SET seq=excluded.seq",
                [seq],
            )?;
            tx.commit()?;
            Ok(Ok(()))
        })?
    }
}
