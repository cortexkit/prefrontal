use rusqlite::TransactionBehavior;
use serde_json::json;

use super::*;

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
        if let Some((import_id, row_id, _)) = claim(c, Claim::Head(project_id), None)? {
            return Ok(Err(ImportRefusal {
                code: "project_head_pending",
                detail: json!({
                    "projectId": project_id, "importId": import_id, "rowId": row_id,
                }),
            }));
        }
    }
    for chat in chats {
        if let Some(refusal) = chat_claim(c, chat, None)? {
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
) -> rusqlite::Result<Option<ImportRefusal>> {
    Ok(claim(c, Claim::Chat(chat), except)?.map(|(import_id, row_id, agent_id)| ImportRefusal {
        code: "chat_already_imported",
        detail: json!({"chat": chat, "agentId": agent_id, "importId": import_id, "rowId": row_id}),
    }))
}

fn claim(
    c: &Connection,
    claim: Claim<'_>,
    except: Option<&str>,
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
    // Other rows are held unless a final failure in their chain stops them.
    c.query_row(
        &format!(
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
             WHERE w.state='failed' AND json_extract(w.failure_json,'$.retryable')=0
          ))
          ORDER BY r.import_id, r.ordinal LIMIT 1"
        ),
        params![first, second, except],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .optional()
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
        self.with_conn(|c| {
            let tx = crate::board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            match check_start(&tx, &run.request_key, &run.body_digest, &head_projects, &chats)? {
                Ok(Some(id)) => return Ok(Ok(id)),
                Err(refusal) => return Ok(Err(refusal)),
                Ok(None) => (),
            }
            tx.execute("INSERT INTO import_run (import_id, request_key, body_digest, frozen_projects_json, state, started_at_ms)
                VALUES (?1, ?2, ?3, ?4, 'running', ?5)",
                params![run.import_id, run.request_key, run.body_digest, frozen, run.started_at_ms])?;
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
        })
    }
}
