//! Last-good Entorhinal replies and the durable onboarding seed enrollment.
use crate::{mint_id, AlfonsoCoreStore, CoreStoreError};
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

    /// Called after a successful unscoped user.get. Copy the local onboarding
    /// name at most once per core store; a later removal of the Entorhinal name
    /// does not authorize another seed from the same store.
    pub fn prepare_user_profile_seed(&self) -> Result<Option<Value>, CoreStoreError> {
        // This runs after every unscoped user.get. Once the seed has completed,
        // answer from a reader so the poll never waits on the writer.
        let completed = self.with_read(|conn| {
            conn.query_row(
                "SELECT completed FROM entorhinal_user_seed WHERE singleton = 1",
                [],
                |row| row.get::<_, bool>(0),
            )
            .optional()
        })?;
        if completed == Some(true) {
            return Ok(None);
        }
        self.with_conn(|conn| {
            let prior: Option<(Option<String>, bool)> = conn.query_row(
                "SELECT request_json, completed FROM entorhinal_user_seed WHERE singleton = 1", [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            ).optional()?;
            if prior.as_ref().is_some_and(|(_, completed)| *completed) { return Ok(None) }
            let Some(reply) = cached_reply(conn, "")? else { return Ok(None) };
            if reply["user"]["name"].is_string() {
                conn.execute("INSERT INTO entorhinal_user_seed(singleton, completed) VALUES (1, 1) ON CONFLICT(singleton) DO UPDATE SET completed = 1", [])?;
                return Ok(None);
            }
            if let Some((request, _)) = prior {
                return Ok(request.and_then(|raw| serde_json::from_str(&raw).ok()));
            }
            let captured: Option<String> = conn.query_row(
                "SELECT captured_json FROM init_state WHERE profile_id = 'default' AND scope = 'global' AND project_key = ''",
                [], |row| row.get(0),
            ).optional()?.flatten();
            let captured = captured.and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
            let Some(name) = captured.as_ref().and_then(|v| v["user_name"].as_str()).map(str::trim).filter(|name| !name.is_empty()) else { return Ok(None) };
            let request = json!({"field":"name", "value":name, "request_key":mint_id(conn, "user-seed")?, "actor":"core: onboarding record"});
            conn.execute("INSERT INTO entorhinal_user_seed(singleton, request_json) VALUES (1, ?1)", [request.to_string()])?;
            Ok(Some(request))
        })
    }

    pub fn complete_user_profile_seed(&self) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE entorhinal_user_seed SET completed = 1 WHERE singleton = 1",
                [],
            )?;
            Ok(())
        })
    }
}
