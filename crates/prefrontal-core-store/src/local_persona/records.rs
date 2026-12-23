use std::collections::BTreeMap;

use rusqlite::{params, types::Type, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};

use super::{invalid, LocalPersona, LocalPersonaBytes};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalPersonaOrigin {
    pub name: String,
    pub version: String,
}

/// Option id to value id and its message tool, including values without a tool.
pub type MessageToolSnapshot = BTreeMap<String, BTreeMap<String, Option<String>>>;

#[derive(Debug, Clone)]
pub struct LocalPersonaRow {
    pub name: String,
    pub bytes: LocalPersonaBytes,
    pub lineage: String,
    pub version: i64,
    pub latest: bool,
    pub forked_from: Option<LocalPersonaOrigin>,
    pub edited_from: Option<String>,
    pub message_tool_snapshot: MessageToolSnapshot,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    /// An update of a persona it builds on made this version, not a person.
    pub renewed: bool,
}

pub(super) fn snapshot(package: &LocalPersona) -> MessageToolSnapshot {
    message_tools(&package.body)
}

/// The options of a persona's body that choose the message tool, with every
/// value's tool. A private persona keeps them as its source had them.
pub fn message_tools(body: &serde_json::Value) -> MessageToolSnapshot {
    body["options"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|option| {
            let id = option["id"].as_str()?;
            let values: BTreeMap<_, _> = option["values"]
                .as_array()?
                .iter()
                .filter_map(|value| {
                    Some((
                        value["id"].as_str()?.to_owned(),
                        value["message_tool"].as_str().map(str::to_owned),
                    ))
                })
                .collect();
            values
                .values()
                .any(Option::is_some)
                .then(|| (id.into(), values))
        })
        .collect()
}

pub(super) const ROW_QUERY: &str = "SELECT p.name,p.digest,p.package_json,p.lineage,p.version,
    NOT EXISTS (SELECT 1 FROM private_persona newer
                WHERE newer.lineage=p.lineage AND newer.version>p.version),
    p.forked_from_json,p.edited_from,p.message_tool_snapshot_json,p.created_at_ms,p.updated_at_ms,p.renewed
    FROM private_persona p WHERE p.lineage IS NOT NULL";

pub(super) fn decode_row(row: &Row<'_>) -> rusqlite::Result<LocalPersonaRow> {
    fn decode<T: serde::de::DeserializeOwned>(column: usize, text: &str) -> rusqlite::Result<T> {
        serde_json::from_str(text).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(column, Type::Text, Box::new(error))
        })
    }
    Ok(LocalPersonaRow {
        name: row.get(0)?,
        bytes: LocalPersonaBytes {
            digest: row.get(1)?,
            package_json: row.get(2)?,
        },
        lineage: row.get(3)?,
        version: row.get(4)?,
        latest: row.get(5)?,
        forked_from: row
            .get::<_, Option<String>>(6)?
            .map(|s| decode(6, &s))
            .transpose()?,
        edited_from: row.get(7)?,
        message_tool_snapshot: decode(8, &row.get::<_, String>(8)?)?,
        created_at_ms: row.get(9)?,
        updated_at_ms: row.get(10)?,
        renewed: row.get(11)?,
    })
}

impl AlfonsoCoreStore {
    pub fn private_persona_lineage_tips(&self, name: &str) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| lineage_tips(conn, name))
    }

    pub fn private_persona_latest_versions(
        &self,
        name: &str,
    ) -> Result<Vec<LocalPersonaRow>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(&format!(
                "{ROW_QUERY} AND p.digest IN ({TIP_DIGESTS}) ORDER BY p.digest",
            ))?;
            let rows = query.query_map([name], decode_row)?;
            rows.collect()
        })
    }

    pub fn private_persona(&self, digest: &str) -> Result<Option<LocalPersonaRow>, CoreStoreError> {
        self.with_read(|conn| private_persona(conn, digest))
    }

    pub fn private_personas(&self) -> Result<Vec<LocalPersonaRow>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query =
                conn.prepare_cached(&format!("{ROW_QUERY} ORDER BY p.name,p.digest"))?;
            let rows = query.query_map([], decode_row)?;
            rows.collect()
        })
    }
}

const TIP_DIGESTS: &str =
    "SELECT p.digest FROM private_persona_lineage l JOIN private_persona p ON p.digest=(
           SELECT digest FROM private_persona WHERE lineage=l.id ORDER BY version DESC LIMIT 1
         ) WHERE l.name=?1";

pub(super) fn lineage_tips(conn: &Connection, name: &str) -> rusqlite::Result<Vec<String>> {
    let mut query = conn.prepare_cached(&format!("{TIP_DIGESTS} ORDER BY p.digest"))?;
    let rows = query.query_map([name], |row| row.get(0))?;
    rows.collect()
}

pub(super) fn private_persona(
    conn: &Connection,
    digest: &str,
) -> rusqlite::Result<Option<LocalPersonaRow>> {
    conn.query_row(
        &format!("{ROW_QUERY} AND p.digest=?1"),
        [digest],
        decode_row,
    )
    .optional()
}

pub(super) fn import_lineage(conn: &Connection, name: &str) -> rusqlite::Result<String> {
    // A non-empty lineage wins by its latest stored version, not its counter.
    // If all are empty, use the highest counter so versions are never reused.
    if let Some(lineage) = conn
        .query_row(
            "SELECT l.id FROM private_persona_lineage l
         LEFT JOIN private_persona p ON p.digest=(
             SELECT digest FROM private_persona WHERE lineage=l.id ORDER BY version DESC LIMIT 1
         )
         WHERE l.name=?1 ORDER BY p.version DESC,p.digest,l.high_water DESC,l.id LIMIT 1",
            [name],
            |r| r.get(0),
        )
        .optional()?
    {
        return Ok(lineage);
    }
    conn.query_row(
        "INSERT INTO private_persona_lineage (id,name,high_water)
         VALUES (lower(hex(randomblob(16))),?1,0) RETURNING id",
        [name],
        |r| r.get(0),
    )
}

pub(super) fn next_version(conn: &Connection, lineage: &str) -> rusqlite::Result<i64> {
    conn.query_row(
        "UPDATE private_persona_lineage SET high_water=high_water+1 WHERE id=?1 RETURNING high_water",
        [lineage],
        |r| r.get(0),
    )
}

/// Import bytes within the transaction that introduces their pin (or replaces a retired row).
pub(super) fn import_package(
    conn: &Connection,
    bytes: &LocalPersonaBytes,
    now: i64,
) -> rusqlite::Result<()> {
    let package = bytes.checked_package().ok_or_else(invalid)?;
    if let Some(matches) = conn
        .query_row(
            "SELECT package_json=?2 AND name=?3 FROM private_persona WHERE digest=?1",
            params![bytes.digest, bytes.package_json, package.name],
            |r| r.get::<_, bool>(0),
        )
        .optional()?
    {
        return if matches { Ok(()) } else { Err(invalid()) };
    }
    let (lineage, version) = if package.extends_retired_head() {
        (None, None)
    } else {
        let lineage = import_lineage(conn, &package.name)?;
        let version = next_version(conn, &lineage)?;
        (Some(lineage), Some(version))
    };
    let snapshot = serde_json::to_string(&snapshot(&package))
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    conn.execute(
        "INSERT INTO private_persona
         (digest,name,package_json,lineage,version,message_tool_snapshot_json,created_at_ms,updated_at_ms)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?7)",
        params![bytes.digest, package.name, bytes.package_json, lineage, version, snapshot, now],
    )?;
    Ok(())
}
