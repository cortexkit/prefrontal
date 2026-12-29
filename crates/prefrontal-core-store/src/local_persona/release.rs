use rusqlite::{params, Connection, OptionalExtension, Row, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{records::private_persona, requests, LocalPersonaRow, RequestReceipt};
use crate::{AlfonsoCoreStore, CoreStoreError};

const OPERATION: &str = "persona.publish_prepare";
const INTENTS: &str = "SELECT request_key,params_digest,name,version,manifest,prompt,
    content_hash,reply_json FROM private_persona_release_intent";

/// What one version changed, in its author's words.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseChanges {
    pub version: String,
    pub changes: Vec<String>,
}

#[derive(Debug)]
pub struct ReleaseFiles {
    pub version: String,
    pub manifest: String,
    pub prompt: String,
    /// Newest version first. Empty when the release brings no changelog.
    pub changelog: Vec<ReleaseChanges>,
}

#[derive(Debug)]
pub struct ReleasePlan {
    pub files: ReleaseFiles,
    pub content_hash: String,
    pub reply: Value,
}

#[derive(Debug)]
pub struct ReleaseIntent {
    pub key: String,
    pub params_digest: String,
    pub name: String,
    pub plan: ReleasePlan,
}

pub enum ReleaseStart<E> {
    Replay(Value),
    KeyConflict,
    Open(ReleaseIntent),
    Missing(String),
    Refused(E),
    Begun(ReleaseIntent),
}

impl AlfonsoCoreStore {
    #[cfg(feature = "fault-seams")]
    pub fn fail_persona_release_commit_for_test(&self, fail: bool) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            conn.execute_batch(if fail {
                "CREATE TEMP TRIGGER fail_persona_release_commit
                 BEFORE INSERT ON private_persona_request
                 WHEN NEW.operation='persona.publish_prepare'
                 BEGIN SELECT RAISE(ABORT, 'persona release commit fault'); END;"
            } else {
                "DROP TRIGGER temp.fail_persona_release_commit;"
            })
        })
    }

    /// Resolve and compare the candidate under the same lock that reserves its name and key.
    /// The callbacks must not access the store or write the release files.
    pub fn begin_persona_release<E>(
        &self,
        key: &str,
        params_digest: &str,
        target: Result<&str, E>,
        name: impl FnOnce(&LocalPersonaRow) -> Result<String, E>,
        plan: impl FnOnce(&LocalPersonaRow, &str, Option<ReleaseFiles>) -> Result<ReleasePlan, E>,
    ) -> Result<ReleaseStart<E>, CoreStoreError> {
        use ReleaseStart::*;

        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            match requests::replay(&tx, OPERATION, key, params_digest)? {
                RequestReceipt::Recorded(reply) => return Ok(Replay(reply)),
                RequestReceipt::Conflict => return Ok(KeyConflict),
                RequestReceipt::NotRecorded => {}
            }
            if let Some(intent) = open(&tx, "request_key", key)? {
                return Ok(Open(intent));
            }
            let digest = match target {
                Ok(digest) => digest,
                Err(error) => return Ok(Refused(error)),
            };
            let Some(row) = private_persona(&tx, digest)? else {
                return Ok(Missing(digest.to_owned()));
            };
            let name = match name(&row) {
                Ok(name) => name,
                Err(error) => return Ok(Refused(error)),
            };
            if let Some(intent) = open(&tx, "name", &name)? {
                return Ok(Open(intent));
            }
            let baseline = tx
                .query_row(
                    "SELECT version,manifest,prompt,changelog_json
                     FROM private_persona_release_baseline WHERE name=?1",
                    [&name],
                    |row| {
                        let changelog: Option<String> = row.get(3)?;
                        let changelog = changelog
                            .map(|text| json(3, &text))
                            .transpose()?
                            .unwrap_or_default();
                        files(row, 0, changelog)
                    },
                )
                .optional()?;
            let plan = match plan(&row, &name, baseline) {
                Ok(plan) => plan,
                Err(error) => return Ok(Refused(error)),
            };
            tx.execute(
                "INSERT INTO private_persona_release_intent
                 (request_key,params_digest,name,version,manifest,prompt,content_hash,reply_json)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                params![
                    key,
                    params_digest,
                    name,
                    plan.files.version,
                    plan.files.manifest,
                    plan.files.prompt,
                    plan.content_hash,
                    plan.reply.to_string()
                ],
            )?;
            tx.commit()?;
            Ok(Begun(ReleaseIntent {
                key: key.to_owned(),
                params_digest: params_digest.to_owned(),
                name,
                plan,
            }))
        })
    }

    pub fn open_persona_releases(&self) -> Result<Vec<ReleaseIntent>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare(INTENTS)?;
            let intents = query.query_map([], intent)?;
            intents.collect()
        })
    }

    /// Record the baseline and replay only once the final folder is verified in place.
    pub fn finish_persona_release(&self, key: &str, committed: bool) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if committed {
                let intent =
                    open(&tx, "request_key", key)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
                let files = intent.plan.files;
                tx.execute(
                    "INSERT INTO private_persona_release_baseline
                        (name,version,manifest,prompt,changelog_json)
                     VALUES (?1,?2,?3,?4,?5)
                     ON CONFLICT(name) DO UPDATE SET version=excluded.version,
                        manifest=excluded.manifest,prompt=excluded.prompt,
                        changelog_json=excluded.changelog_json",
                    params![
                        intent.name,
                        files.version,
                        files.manifest,
                        files.prompt,
                        (!files.changelog.is_empty())
                            .then(|| serde_json::json!(files.changelog).to_string()),
                    ],
                )?;
                requests::record(
                    &tx,
                    OPERATION,
                    key,
                    &intent.params_digest,
                    &intent.plan.reply,
                )?;
            }
            tx.execute(
                "DELETE FROM private_persona_release_intent WHERE request_key=?1",
                [key],
            )?;
            tx.commit()
        })
    }
}

fn open(conn: &Connection, field: &str, value: &str) -> rusqlite::Result<Option<ReleaseIntent>> {
    conn.query_row(&format!("{INTENTS} WHERE {field}=?1"), [value], intent)
        .optional()
}

fn files(
    row: &Row<'_>,
    start: usize,
    changelog: Vec<ReleaseChanges>,
) -> rusqlite::Result<ReleaseFiles> {
    Ok(ReleaseFiles {
        version: row.get(start)?,
        manifest: row.get(start + 1)?,
        prompt: row.get(start + 2)?,
        changelog,
    })
}

fn json<T: serde::de::DeserializeOwned>(column: usize, text: &str) -> rusqlite::Result<T> {
    serde_json::from_str(text).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            column,
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })
}

fn intent(row: &Row<'_>) -> rusqlite::Result<ReleaseIntent> {
    let reply: Value = json(7, &row.get::<_, String>(7)?)?;
    let changelog = match reply.get("changelog") {
        Some(changelog) => json(7, &changelog.to_string())?,
        None => Vec::new(),
    };
    Ok(ReleaseIntent {
        key: row.get(0)?,
        params_digest: row.get(1)?,
        name: row.get(2)?,
        plan: ReleasePlan {
            files: files(row, 3, changelog)?,
            content_hash: row.get(6)?,
            reply,
        },
    })
}
