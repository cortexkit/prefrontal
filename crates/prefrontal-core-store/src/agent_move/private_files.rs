use std::collections::BTreeMap;

use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{apply::invalid, json_error, MoveHeader, MoveHome, FORMAT_V5};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const PRIVATE_FILES: &str = "private_files";
pub const PRIVATE_FILE_COUNT: usize = 5_000;
pub const PRIVATE_FILE_BYTES: u64 = 64_000_000;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivateFile {
    pub path: String,
    pub digest: String,
    pub size: u64,
    pub executable: bool,
    pub modified_ms: i64,
}

pub(super) struct Rows {
    expected: usize,
    files: Vec<PrivateFile>,
    bytes: u64,
}

impl Rows {
    pub(super) fn new(header: &MoveHeader) -> rusqlite::Result<Self> {
        let count = header.counts.get(PRIVATE_FILES).copied();
        let expected = match (header.format.as_str(), count) {
            (FORMAT_V5, Some(n))
                if (1..=PRIVATE_FILE_COUNT).contains(&n)
                    && matches!(header.home(), Some(MoveHome::Project(_))) =>
            {
                n
            }
            (format, None) if format != FORMAT_V5 => 0,
            _ => return Err(invalid("invalid private workspace file count or format")),
        };
        Ok(Self {
            expected,
            files: Vec::new(),
            bytes: 0,
        })
    }

    pub(super) fn push(
        &mut self,
        row: BTreeMap<String, Value>,
        counts: &mut BTreeMap<String, usize>,
    ) -> rusqlite::Result<()> {
        if self.files.len() == self.expected {
            return Err(invalid("unexpected private workspace file row"));
        }
        let file: PrivateFile =
            serde_json::from_value(Value::Object(row.into_iter().collect())).map_err(json_error)?;
        self.bytes = self.bytes.saturating_add(file.size);
        if self.bytes > PRIVATE_FILE_BYTES
            || file.digest.len() != 64
            || !file
                .digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid("invalid private workspace file size or digest"));
        }
        *counts.entry(PRIVATE_FILES.into()).or_insert(0) += 1;
        self.files.push(file);
        Ok(())
    }

    pub(super) fn finish(
        self,
        artifacts: &BTreeMap<String, u64>,
    ) -> rusqlite::Result<Vec<PrivateFile>> {
        let mut sizes: BTreeMap<&str, u64> =
            artifacts.iter().map(|(k, v)| (k.as_str(), *v)).collect();
        for file in &self.files {
            if sizes
                .insert(&file.digest, file.size)
                .is_some_and(|size| size != file.size)
            {
                return Err(invalid("one move blob digest names two sizes"));
            }
        }
        Ok(self.files)
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct FileOmissions {
    pub count: usize,
    pub names: Vec<String>,
}

impl FileOmissions {
    pub fn add(&mut self, name: &str) {
        self.count += 1;
        if self.names.len() < 5 {
            self.names.push(name.chars().take(240).collect());
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub enum WorkspacePublication {
    NoFiles,
    Staged,
    Renaming { backup: Option<String> },
    Published,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum MoveFileJournal {
    Source {
        omissions: Option<FileOmissions>,
        archived: Option<bool>,
    },
    Incoming {
        omissions: FileOmissions,
        publication: WorkspacePublication,
    },
}

pub(super) fn save(
    conn: &Connection,
    cut: &str,
    agent: &str,
    journal: &MoveFileJournal,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO agent_move_private_files VALUES (?1,?2,?3)
         ON CONFLICT(cut_id) DO UPDATE SET journal_json=excluded.journal_json",
        params![
            cut,
            agent,
            serde_json::to_string(journal).map_err(json_error)?
        ],
    )?;
    Ok(())
}

fn decode(row: &rusqlite::Row<'_>, column: usize) -> rusqlite::Result<MoveFileJournal> {
    serde_json::from_str(&row.get::<_, String>(column)?).map_err(json_error)
}

impl AlfonsoCoreStore {
    pub fn move_file_journal(&self, cut: &str) -> Result<Option<MoveFileJournal>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT journal_json FROM agent_move_private_files WHERE cut_id=?1",
                [cut],
                |r| decode(r, 0),
            )
            .optional()
        })
    }

    pub fn move_file_journals(&self) -> Result<Vec<(String, String)>, CoreStoreError> {
        self.with_read(|c| {
            let mut query = c.prepare("SELECT cut_id,agent_id FROM agent_move_private_files")?;
            let rows = query.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
            rows.collect()
        })
    }

    pub fn save_move_file_journal(
        &self,
        cut: &str,
        agent: &str,
        journal: &MoveFileJournal,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| save(c, cut, agent, journal))
    }

    pub fn delete_move_file_journal(&self, cut: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "DELETE FROM agent_move_private_files WHERE cut_id=?1",
                [cut],
            )?;
            Ok(())
        })
    }
}
