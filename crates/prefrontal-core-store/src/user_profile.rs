//! Last-good user profile replies from Fonsos and Projects (Entorhinal).
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

pub(crate) fn cached_reply(conn: &Connection, context: &str) -> rusqlite::Result<Option<Value>> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT reply_json FROM entorhinal_user_profile WHERE context = ?1",
            [context],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    Ok(raw.and_then(|raw| serde_json::from_str(&raw).ok()))
}

pub(crate) fn global_user(conn: &Connection) -> rusqlite::Result<Value> {
    Ok(cached_reply(conn, "")?
        .and_then(|reply| reply.get("user").cloned())
        .unwrap_or_else(|| json!({})))
}

impl AlfonsoCoreStore {
    /// Reading a previously unseen project ID schedules Entorhinal user.get for
    /// that project during the next background profile refresh.
    pub fn user_profile_context(&self, project_id: Option<&str>) -> Result<Value, CoreStoreError> {
        let context = project_id.unwrap_or("");
        self.with_conn(|conn| {
            conn.execute(
                "INSERT OR IGNORE INTO entorhinal_user_profile(context) VALUES (?1)",
                [context],
            )?;
            let reply = cached_reply(conn, context)?;
            let mut user = reply
                .as_ref()
                .and_then(|r| r.get("user"))
                .cloned()
                .unwrap_or_else(|| json!({}));
            if let Some(expertise) = reply.as_ref().and_then(|r| r.get("effective_expertise")) {
                user["effective_expertise"] = expertise.clone();
            }
            Ok(user)
        })
    }

    pub fn user_profile_contexts(&self) -> Result<Vec<(String, Option<Value>)>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT context, reply_json FROM entorhinal_user_profile ORDER BY context",
            )?;
            let rows = stmt
                .query_map([], |row| {
                    let raw: Option<String> = row.get(1)?;
                    Ok((
                        row.get(0)?,
                        raw.and_then(|raw| serde_json::from_str(&raw).ok()),
                    ))
                })?
                .collect();
            rows
        })
    }

    pub fn cache_user_profile(&self, context: &str, reply: &Value) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute("INSERT INTO entorhinal_user_profile(context, reply_json) VALUES (?1, ?2) ON CONFLICT(context) DO UPDATE SET reply_json = excluded.reply_json", params![context, reply.to_string()])?;
            Ok(())
        })
    }

    pub fn user_profile_mention_names(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_conn(|conn| {
            let user = global_user(conn)?;
            Ok(["address_as", "name"]
                .into_iter()
                .filter_map(|field| user[field].as_str().map(str::to_owned))
                .collect())
        })
    }
}
