use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;

use super::{
    active_cut, json_error, load_cut, private_files, record_reply, MoveFileJournal, MoveHeader,
};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const PREPARE_SPOOL_PREFIX: &str = "prepare-";

pub struct MovePrepareCheckpoint {
    pub spool_name: Option<String>,
    pub len: u64,
    pub digest: Option<String>,
    pub reply: Value,
}

fn load(c: &Connection, cut: &str) -> rusqlite::Result<Option<MovePrepareCheckpoint>> {
    c.query_row(
        "SELECT spool_name,encoded_bytes,stream_digest,reply_json FROM agent_move_prepare_checkpoint WHERE cut_id=?1",
        [cut],
        |r| Ok(MovePrepareCheckpoint {
            spool_name: r.get(0)?,
            len: crate::sql_int::get(r, 1)?,
            digest: r.get(2)?,
            reply: serde_json::from_str(&r.get::<_, String>(3)?).map_err(json_error)?,
        }),
    ).optional()
}

impl AlfonsoCoreStore {
    pub fn load_move_prepare_checkpoint(
        &self,
        cut: &str,
    ) -> Result<Option<MovePrepareCheckpoint>, CoreStoreError> {
        self.with_read(|c| load(c, cut))
    }

    pub fn live_move_spool_names(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            let mut rows = c.prepare(
                "SELECT spool_name FROM agent_move_prepare_checkpoint WHERE spool_name IS NOT NULL
                 UNION ALL SELECT staged_name FROM agent_move_incoming WHERE phase='staged'",
            )?;
            let names = rows.query_map([], |r| r.get(0))?.collect();
            names
        })
    }

    pub fn save_move_prepare_checkpoint(
        &self,
        header: &MoveHeader,
        staged: &MovePrepareCheckpoint,
        members: &[(String, String, String)],
    ) -> Result<bool, CoreStoreError> {
        self.save_move_prepare_checkpoint_with_files(header, staged, members, None)
    }

    pub fn save_move_prepare_checkpoint_with_files(
        &self,
        header: &MoveHeader,
        staged: &MovePrepareCheckpoint,
        members: &[(String, String, String)],
        journal: Option<&MoveFileJournal>,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let cut = &header.cut_id;
            if active_cut(&tx, &header.agent_id)?.as_deref() != Some(cut)
                || !load_cut(&tx, cut)?.is_some_and(|state| state.step == "none")
            {
                return Ok(false);
            }
            tx.execute("INSERT INTO agent_move_prepare_checkpoint VALUES (?1,?2,?3,?4,?5)",
                params![cut,staged.spool_name,crate::sql_int::bind(staged.len)?,staged.digest,staged.reply.to_string()])?;
            if let Some(journal) = journal {
                private_files::save(&tx, cut, &header.agent_id, journal)?;
                tx.execute("UPDATE agent_move_cut SET header_json=?2 WHERE cut_id=?1",
                    params![cut, serde_json::to_string(header).map_err(json_error)?])?;
            }
            for (table, key, digest) in members {
                tx.execute("UPDATE agent_move_member SET digest=?4 WHERE cut_id=?1 AND table_name=?2 AND row_key=?3",
                    params![cut,table,key,digest])?;
            }
            tx.commit()?;
            Ok(true)
        })
    }

    pub fn finish_move_prepare(
        &self,
        header: &MoveHeader,
        request: &Value,
    ) -> Result<Option<Value>, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let cut = &header.cut_id;
            if active_cut(&tx, &header.agent_id)?.as_deref() != Some(cut) { return Ok(None); }
            let Some(staged) = load(&tx, cut)? else { return Ok(None); };
            if tx.execute("UPDATE agent_move_cut SET step='prepared',encoded_bytes=?2,stream_digest=?3 WHERE cut_id=?1 AND step='none'",
                params![cut,crate::sql_int::bind(staged.len)?,staged.digest])? == 0 {
                return Ok(None);
            }
            record_reply(&tx, cut, "agent_data.prepare", request, &staged.reply)?;
            tx.execute("DELETE FROM agent_move_prepare_checkpoint WHERE cut_id=?1", [cut])?;
            tx.commit()?;
            Ok(Some(staged.reply))
        })
    }
}
