use rusqlite::TransactionBehavior;
use serde_json::json;

use super::*;

/// The failure of a chat that waited for one which another import now brings over.
pub const WAITED_CHAT_TAKEN_OVER: &str = "waited_chat_taken_over";

fn check_start(
    c: &Connection,
    request_key: &str,
    body_digest: &str,
    head_projects: &[&str],
    chats: &[&ImportChat],
) -> rusqlite::Result<Result<Option<String>, ImportRefusal>> {
    let existing: Option<(String, String)> = c
        .query_row(
            "SELECT import_id, body_digest FROM import_run WHERE request_key=?1",
            [request_key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if let Some((id, digest)) = existing {
        return Ok(if digest == body_digest {
            Ok(Some(id))
        } else {
            Err(ImportRefusal {
                code: "request_key_conflict",
                detail: Value::Null,
            })
        });
    }
    if let Some(refusal) = in_progress(c, None)? {
        return Ok(Err(refusal));
    }
    for project_id in head_projects {
        if let Some((import_id, row_id, _)) = claim(c, Claim::Head(project_id), None, chats)? {
            return Ok(Err(ImportRefusal {
                code: "project_head_pending",
                detail: json!({
                    "projectId": project_id, "importId": import_id, "rowId": row_id,
                }),
            }));
        }
    }
    for chat in chats {
        if let Some(refusal) = chat_claim(c, chat, None, chats)? {
            return Ok(Err(refusal));
        }
    }
    Ok(Ok(None))
}

pub(super) fn in_progress(
    c: &Connection,
    except: Option<&str>,
) -> rusqlite::Result<Option<ImportRefusal>> {
    c.query_row(
        "SELECT import_id FROM import_run WHERE state='running' AND import_id IS NOT ?1 LIMIT 1",
        [except],
        |r| {
            Ok(ImportRefusal {
                code: "import_in_progress",
                detail: json!({"importId": r.get::<_, String>(0)?}),
            })
        },
    )
    .optional()
}

pub(super) fn live_project_head(
    c: &Connection,
    project_id: &str,
) -> rusqlite::Result<Option<String>> {
    c.query_row(
        "SELECT agent_id FROM agent_identity_replica_agent
        WHERE project_id=?1 AND role='head' AND terminal_reason IS NULL",
        [project_id],
        |r| r.get(0),
    )
    .optional()
}

enum Claim<'a> {
    Head(&'a str),
    Chat(&'a ImportChat),
}

type ClaimHolder = (String, String, Option<String>);

pub(super) fn chat_claim(
    c: &Connection,
    chat: &ImportChat,
    except: Option<&str>,
    taking_over: &[&ImportChat],
) -> rusqlite::Result<Option<ImportRefusal>> {
    Ok(claim(c, Claim::Chat(chat), except, taking_over)?.map(|(import_id, row_id, agent_id)| ImportRefusal {
        code: "chat_already_imported",
        detail: json!({"chat": chat, "agentId": agent_id, "importId": import_id, "rowId": row_id}),
    }))
}

/// Who holds a project's head or a chat. The caller brings `taking_over` over, so rows
/// that wait for a failed one of those don't count: `release_waiting` ends them.
/// Nor does a row whose Fonso has ended: nobody can go on with that Fonso, so its
/// source chat may be imported into a new one. A living Fonso keeps its chat,
/// also while archived or moved to another computer.
fn claim(
    c: &Connection,
    claim: Claim<'_>,
    except: Option<&str>,
    taking_over: &[&ImportChat],
) -> rusqlite::Result<Option<ClaimHolder>> {
    let (pick, first, second) = match claim {
        Claim::Head(project_id) => (
            "r.project_id=?1 AND r.role='head' AND r.agent_id IS NULL",
            project_id,
            None,
        ),
        Claim::Chat(chat) => (
            "r.chat_harness=?1 AND r.chat_session=?2",
            chat.harness.as_str(),
            Some(chat.session.as_str()),
        ),
    };
    // A created chat wins over dependency release. An unsuccessful check of
    // an uncreated chat also leaves it available to import in a new run.
    // Other rows are held unless a final failure in their chain stops them, or
    // the caller takes over the failed chat that they wait for.
    let mut statement = c.prepare(&format!(
        "SELECT r.import_id, r.row_id, r.agent_id FROM import_run_row r WHERE {pick}
           AND r.import_id IS NOT ?3
           AND NOT (r.agent_id IS NULL AND r.state='failed' AND r.step IN ('check','prepare'))
          AND (r.agent_id IS NOT NULL OR r.state='done' OR NOT EXISTS (
            WITH RECURSIVE wait_chain(row_id) AS (
                SELECT r.row_id
                UNION
                SELECT w.waiting_on FROM wait_chain c JOIN import_run_row w
                  ON w.import_id=r.import_id AND w.row_id=c.row_id WHERE w.state='waiting'
            )
            SELECT 1 FROM wait_chain c JOIN import_run_row w
              ON w.import_id=r.import_id AND w.row_id=c.row_id
             WHERE w.state='failed' AND (json_extract(w.failure_json,'$.retryable')=0
               OR (w.agent_id IS NULL AND w.step IN ('check','prepare') AND EXISTS (
                 SELECT 1 FROM json_each(?4) t
                  WHERE json_extract(t.value,'$.harness')=w.chat_harness
                    AND json_extract(t.value,'$.session')=w.chat_session)))
          ))
          ORDER BY r.import_id, r.ordinal"
    ))?;
    let candidates = statement
        .query_map(
            params![first, second, except, encode_json(&taking_over)?],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?
        .collect::<rusqlite::Result<Vec<ClaimHolder>>>()?;
    for (import_id, row_id, agent_id) in candidates {
        let agent_ended = match agent_id.as_deref() {
            Some(agent) => crate::runner_history_release::chat_has_ended(c, agent)?,
            None => false,
        };
        if !agent_ended {
            return Ok(Some((import_id, row_id, agent_id)));
        }
    }
    Ok(None)
}

/// End the rows of other imports that wait for one of `chats`, which `import_id`
/// takes over after its failed preparation there. They could run only after a retry
/// of that failed chat, which is refused while `import_id` has it. They fail for
/// good, so their own chats are free for a new import, and no retry of the old one
/// creates them a second time.
pub(super) fn release_waiting(
    c: &Connection,
    import_id: &str,
    chats: &[&ImportChat],
) -> rusqlite::Result<Vec<ImportRow>> {
    let failure = ImportFailure {
        code: WAITED_CHAT_TAKEN_OVER.into(),
        message: "This chat waited for another one, and a newer import brings that one over now. Nothing was created for this chat yet. You can import it again.".into(),
        detail: json!({"importId": import_id}),
        retryable: false,
        failed_call: None,
        retry_keeps_attempt: false,
    };
    c.prepare(
        "UPDATE import_run_row SET state='failed', waiting_on=NULL, failure_json=?3, revision=revision+1
         WHERE state='waiting' AND (import_id, row_id) IN (
            WITH RECURSIVE released(import_id, row_id) AS (
                SELECT r.import_id, r.row_id FROM json_each(?2) t JOIN import_run_row r
                  ON r.chat_harness=json_extract(t.value,'$.harness')
                 AND r.chat_session=json_extract(t.value,'$.session')
                 WHERE r.import_id<>?1 AND r.agent_id IS NULL AND r.state='failed'
                   AND r.step IN ('check','prepare')
                UNION
                SELECT w.import_id, w.row_id FROM released d JOIN import_run_row w
                  ON w.import_id=d.import_id AND w.waiting_on=d.row_id WHERE w.state='waiting'
            )
            SELECT import_id, row_id FROM released
         ) RETURNING *",
    )?
    .query_map(
        params![import_id, encode_json(&chats)?, encode_json(&failure)?],
        read_row,
    )?
    .collect()
}

impl AlfonsoCoreStore {
    /// Run the store-only start checks before fetching the frozen project inputs.
    pub fn preflight_import_start(
        &self,
        request_key: &str,
        body_digest: &str,
        head_projects: &[&str],
        chats: &[&ImportChat],
    ) -> Result<Result<Option<String>, ImportRefusal>, CoreStoreError> {
        self.with_read(|c| check_start(c, request_key, body_digest, head_projects, chats))
    }

    pub fn import_live_project_head(
        &self,
        project_id: &str,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            if self.is_agent_identity_cut() {
                live_project_head(c, project_id)
            } else {
                Ok(None)
            }
        })
    }

    /// Insert a validated, frozen request (or replay its original import ID).
    /// The writer rechecks every store refusal, even after a successful preflight.
    pub fn start_import_run(
        &self,
        run: &NewImportRun,
    ) -> Result<Result<String, ImportRefusal>, CoreStoreError> {
        let head_projects = run
            .projects
            .iter()
            .filter(|p| p.head.is_some())
            .map(|p| p.project_id.as_str())
            .collect::<Vec<_>>();
        let chats = run
            .projects
            .iter()
            .flat_map(|p| p.head.iter().chain(&p.hires))
            .map(|pick| &pick.chat)
            .collect::<Vec<_>>();
        let frozen = encode_json(&run.projects).map_err(|e| CoreStoreError::new(e.to_string()))?;
        let mut released = Vec::new();
        let started = self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            match check_start(&tx, &run.request_key, &run.body_digest, &head_projects, &chats)? {
                Ok(Some(id)) => return Ok(Ok(id)),
                Err(refusal) => return Ok(Err(refusal)),
                Ok(None) => (),
            }
            tx.execute("INSERT INTO import_run (import_id, request_key, body_digest, frozen_projects_json, state, started_at_ms)
                VALUES (?1, ?2, ?3, ?4, 'running', ?5)",
                params![run.import_id, run.request_key, run.body_digest, frozen, run.started_at_ms])?;
            released = release_waiting(&tx, &run.import_id, &chats)?;
            let mut ordinal = 0i64;
            for project in &run.projects {
                tx.execute("INSERT INTO import_run_row (import_id, ordinal, row_id, project_id, step, state)
                    VALUES (?1, ?2, ?3, ?4, 'knowledge', 'pending')",
                    params![run.import_id, ordinal, project.row_id, project.project_id])?;
                ordinal += 1;
                let Some(head) = &project.head else { continue };
                let supervisor = if self.is_agent_identity_cut() {
                    live_project_head(&tx, &project.project_id)?
                } else {
                    None
                };
                let first_role = if supervisor.is_some() { ImportRole::Hire } else { ImportRole::Head };
                for (role, pick) in std::iter::once((first_role, head))
                    .chain(project.hires.iter().map(|hire| (ImportRole::Hire, hire))) {
                    let step = match pick.chat.harness.as_str() {
                        "opencode2" | "pi" => ImportStep::Check,
                        _ => ImportStep::Create,
                    };
                    tx.execute("INSERT INTO import_run_row (import_id, ordinal, row_id, project_id, step, state,
                        role, chat_harness, chat_session, waiting_on, supervisor_agent_id)
                        VALUES (?1, ?2, ?3, ?4, ?10, 'waiting', ?5, ?6, ?7, ?8, ?9)",
                        params![run.import_id, ordinal, pick.row_id, project.project_id, role.as_str(),
                            pick.chat.harness, pick.chat.session, project.row_id, supervisor, step.as_str()])?;
                    ordinal += 1;
                }
            }
            tx.commit_at(run.started_at_ms)?;
            Ok(Ok(run.import_id.clone()))
        })?;
        self.publish_released(&released);
        Ok(started)
    }

    pub(super) fn publish_released(&self, released: &[ImportRow]) {
        for row in released {
            self.import_feed
                .publish(&row.import_id, ImportChange::Row(row.into()));
        }
    }
}
