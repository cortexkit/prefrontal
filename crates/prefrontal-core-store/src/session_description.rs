//! What each plan of a session says about it, kept after the plan's body is
//! replaced or deleted, and the scope rows that `session.describe` reads.

use prefrontal_core::manager::task_record::{WorkerRoleChoice, WorkerRoleSource};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::Value;

use crate::session_scope::SessionScopeKind;
use crate::{AlfonsoCoreStore, CoreStoreError};

pub(crate) const NAMESPACE: &str = "session_description";

const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
/// How long a description outlives the plan that replaced its own. A run goes
/// by the plan it started with, and one that waits for a person can live for
/// weeks.
pub const REPLACED_KEPT_MS: i64 = 60 * DAY_MS;
/// How long the descriptions of an ended scope are kept.
pub const ENDED_KEPT_MS: i64 = 30 * DAY_MS;

/// A parent chain longer than this can only be a corrupt loop.
const MAX_LINEAGE: usize = 16;

pub const DESCRIPTION_SQL: &str =
    "SELECT plan_id,agent_id,project_id,role_contract,role_package,role_package_version,read_only,step_transforms_json
       FROM session_description WHERE scope_ref=?1 AND plan_id=?2";
/// The plan the runner took last. Until it took one, the plan sent last.
pub const APPLIED_SQL: &str =
    "SELECT plan_id,agent_id,project_id,role_contract,role_package,role_package_version,read_only,step_transforms_json
       FROM session_description WHERE scope_ref=?1
      ORDER BY applied_at_ms DESC NULLS LAST, recorded_at_ms DESC, plan_id LIMIT 1";
pub const SCOPE_SQL: &str =
    "SELECT kind,scope_epoch,harness,worker_runner,bound_session,agent_id,task_id,
            sidekick_session IS NOT NULL,attempt_session
       FROM session_scope WHERE scope_ref=?1 AND removed_at IS NULL";
pub const QUICK_SCOPE_SQL: &str = "SELECT runner,harness,session,project_id,persona,persona_version
       FROM quick_sessions WHERE scope=?1 AND scope_live=1";
pub const RUN_SQL: &str = "SELECT run_id,scope_epoch,invoking_ref,invoking_epoch
       FROM codemode_run_scope
      WHERE scope_ref=?1 AND lifecycle<>'terminal' AND expires_at_ms>?2";
/// Records past their time, each half through its own index. The plan a live
/// session runs under stays although a newer one was sent, because the runner
/// may have refused the newer one.
pub const EXPIRED_SQL: &str = "SELECT scope_ref,plan_id FROM (
         SELECT d.scope_ref,d.plan_id FROM session_description d INDEXED BY session_description_replaced
          WHERE d.replaced_at_ms IS NOT NULL AND d.replaced_at_ms<?1
            AND NOT (d.ended_at_ms IS NULL AND d.applied_at_ms IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM session_description n
                 WHERE n.scope_ref=d.scope_ref AND n.applied_at_ms>d.applied_at_ms))
         UNION
         SELECT scope_ref,plan_id FROM session_description INDEXED BY session_description_ended
          WHERE ended_at_ms IS NOT NULL AND ended_at_ms<?2)
      LIMIT ?3";

/// One step from a session towards the Fonso it works for: the Fonso whose own
/// session it is, the scope it was started from, the Fonso that its work is
/// recorded for, and the project of its own work.
pub const OWNERSHIP_SQL: &str = "SELECT s.agent_id, s.parent_ref,
       COALESCE(
           (SELECT agent_id FROM work_owner WHERE kind='task' AND id=s.task_id),
           (SELECT w.agent_id FROM sidekick_session_binding b
              JOIN agent_sidekick_work w ON w.request_id=b.request_id
             WHERE b.scope_ref=s.scope_ref)),
       CASE
         WHEN s.agent_id IS NOT NULL THEN (SELECT project_id FROM agent WHERE agent_id=s.agent_id)
         WHEN s.task_id IS NOT NULL THEN (
             SELECT CASE
                 WHEN json_valid(t.worktree_json) AND json_extract(t.worktree_json,'$.projectId') IS NOT NULL
                 THEN CASE WHEN json_extract(t.worktree_json,'$.projectIdProvisional')=0
                           THEN json_extract(t.worktree_json,'$.projectId') END
                 WHEN t.parent_project_id_provisional=0 THEN t.parent_project_id END
               FROM manager_task t WHERE t.background_task_id=s.task_id)
         WHEN s.sidekick_session IS NOT NULL THEN (
             SELECT w.caller_project_id FROM sidekick_session_binding b
               JOIN agent_sidekick_work w ON w.request_id=b.request_id
              WHERE b.scope_ref=s.scope_ref)
         WHEN s.attempt_session IS NOT NULL THEN (
             SELECT c.caller_project_id FROM llm_attempt a JOIN consult c ON c.consult_id=a.consult_id
              WHERE a.session_id=s.attempt_session AND c.caller_project_id_provisional=0
              ORDER BY a.created_at DESC,a.attempt_id DESC LIMIT 1)
         WHEN s.consult_read_session IS NOT NULL THEN (
             SELECT project_id FROM consult_follow_up_scope WHERE session=s.consult_read_session)
       END
  FROM session_scope s WHERE s.scope_ref=?1";
pub const AGENT_NAME_SQL: &str = "SELECT name FROM agent WHERE agent_id=?1";
pub const PROJECT_NAME_SQL: &str = "SELECT name FROM agent_placement WHERE project_id=?1";
pub const HEAD_BINDING_SQL: &str = "SELECT plan_identity FROM runner_head_binding
                      WHERE agent_id=?1 AND harness=?2 AND native_session=?3";
pub const HEAD_APPLIED_SQL: &str = "SELECT j.plan_identity FROM runner_head_state s
                       JOIN runner_head_journal j ON j.agent_id=s.agent_id AND j.generation=s.applied_ref
                      WHERE s.agent_id=?1";
pub const HEAD_JOURNAL_PLAN_SQL: &str =
    "SELECT p.body FROM runner_head_journal j JOIN runner_head_plan p ON p.content_key=j.plan_key
                          WHERE j.agent_id=?1 AND j.plan_identity=?2 LIMIT 1";
pub const SEAT_PLAN_SQL: &str = "SELECT phase,json_extract(registry_context_json,'$.repositorySession.plan')
                   FROM llm_attempt WHERE session_id=?1 ORDER BY created_at DESC,attempt_id DESC LIMIT 1";
pub const SEAT_ROLE_SQL: &str = "SELECT p.source_capture_json FROM llm_attempt a
                   JOIN campaign_role_pin_resolved p
                     ON p.campaign_id=a.consult_id AND p.role_id='athena.panel_member'
                  WHERE a.session_id=?1 ORDER BY a.created_at DESC,a.attempt_id DESC LIMIT 1";

/// The parts of an answer that stay the same for one plan of a session.
#[derive(Clone, Debug, PartialEq)]
pub struct PlanDescription {
    pub plan_id: String,
    pub agent_id: Option<String>,
    pub project_id: Option<String>,
    pub role_contract: Option<String>,
    pub role_package: Option<String>,
    pub role_package_version: Option<String>,
    pub read_only: bool,
    /// Providers and subscriptions in plan order, as a JSON list.
    pub step_transforms: Value,
}

/// A live scope as `session.describe` finds it by its ref.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DescribedScope {
    /// The epoch of the scope that was asked for.
    pub epoch: u64,
    /// Set when the ref is a code program's run. `session` is then the session
    /// that started the program.
    pub run_id: Option<String>,
    pub session: DescribedSession,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DescribedSession {
    pub scope_ref: String,
    pub epoch: u64,
    pub kind: SessionScopeKind,
    pub runner: Option<String>,
    pub harness: String,
    pub session: Option<String>,
    pub subject: DescribedSubject,
}

/// What a live scope was opened for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DescribedSubject {
    Head { agent_id: String },
    Quick { persona: String, version: String },
    Task { task_id: String },
    Sidekick,
    Seat { session: String },
    Other,
}

/// The plan Prefrontal still stores for a session, with its identity.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredPlan {
    pub identity: String,
    pub plan: Value,
}

/// The package name and version of a recorded role choice, `None` for a
/// built-in role. A choice names its package as `name@version`, and a scoped
/// package's name starts with an `@` of its own.
pub fn package_of(choice: &WorkerRoleChoice) -> Option<(String, Option<String>)> {
    if choice.source == WorkerRoleSource::Builtin {
        return None;
    }
    Some(match choice.id.rsplit_once('@') {
        Some((name, version)) if !name.is_empty() => (name.to_owned(), Some(version.to_owned())),
        _ => (choice.id.clone(), None),
    })
}

fn read_description(row: &rusqlite::Row<'_>) -> rusqlite::Result<PlanDescription> {
    let steps: String = row.get(7)?;
    Ok(PlanDescription {
        plan_id: row.get(0)?,
        agent_id: row.get(1)?,
        project_id: row.get(2)?,
        role_contract: row.get(3)?,
        role_package: row.get(4)?,
        role_package_version: row.get(5)?,
        read_only: row.get(6)?,
        step_transforms: serde_json::from_str(&steps).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(7, rusqlite::types::Type::Text, error.into())
        })?,
    })
}

fn read_session(conn: &Connection, scope_ref: &str) -> rusqlite::Result<Option<DescribedSession>> {
    let row = conn
        .prepare_cached(SCOPE_SQL)?
        .query_row([scope_ref], |row| {
            let kind: String = row.get(0)?;
            let harness: String = row.get(2)?;
            let bound: Option<String> = row.get(4)?;
            let agent_id: Option<String> = row.get(5)?;
            let task_id: Option<String> = row.get(6)?;
            let attempt: Option<String> = row.get(8)?;
            // A head's scope is bound to `<harness>:<session>`, a worker's to
            // the session alone.
            let (kind, session) = if kind == "head" {
                let session = bound
                    .as_deref()
                    .and_then(|bound| bound.split_once(':'))
                    .filter(|(named, session)| *named == harness && !session.is_empty())
                    .map(|(_, session)| session.to_owned());
                (SessionScopeKind::Head, session)
            } else {
                (SessionScopeKind::Worker, bound)
            };
            let subject = match (agent_id, task_id, attempt) {
                (Some(agent_id), _, _) => DescribedSubject::Head { agent_id },
                (_, Some(task_id), _) => DescribedSubject::Task { task_id },
                (_, _, Some(session)) => DescribedSubject::Seat { session },
                _ if row.get(7)? => DescribedSubject::Sidekick,
                _ => DescribedSubject::Other,
            };
            Ok(DescribedSession {
                scope_ref: scope_ref.to_owned(),
                epoch: crate::sql_int::get(row, 1)?,
                kind,
                runner: row.get(3)?,
                harness,
                session,
                subject,
            })
        })
        .optional()?;
    if let Some(mut found) = row {
        if let DescribedSubject::Head { agent_id } = &found.subject {
            found.runner = conn
                .prepare_cached(
                    "SELECT runner_module FROM runner_head_binding
                      WHERE agent_id=?1 AND harness=?2 AND native_session=?3",
                )?
                .query_row(params![agent_id, found.harness, found.session], |row| {
                    row.get(0)
                })
                .optional()?;
        }
        if found.runner.is_none() && found.harness == "broca" {
            // Only this harness has one possible runner.
            found.runner = Some("broca".into());
        }
        return Ok(Some(found));
    }
    conn.prepare_cached(QUICK_SCOPE_SQL)?
        .query_row([scope_ref], |row| {
            Ok(DescribedSession {
                scope_ref: scope_ref.to_owned(),
                epoch: 1,
                kind: SessionScopeKind::Head,
                runner: row.get(0)?,
                harness: row.get(1)?,
                session: row.get(2)?,
                subject: DescribedSubject::Quick {
                    persona: row.get(4)?,
                    version: row.get(5)?,
                },
            })
        })
        .optional()
}

/// The Fonso a session works for and the project of its work. Work without a
/// project of its own belongs to that of the session it was started from.
fn ownership(
    conn: &Connection,
    scope_ref: &str,
) -> rusqlite::Result<(Option<String>, Option<String>)> {
    let (mut recorded, mut project) = (None, None);
    let mut next = Some(scope_ref.to_owned());
    for _ in 0..MAX_LINEAGE {
        let Some(current) = next.take() else { break };
        let step = conn
            .prepare_cached(OWNERSHIP_SQL)?
            .query_row([&current], |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            })
            .optional()?;
        let Some((agent, parent, owner, own_project)) = step else {
            break;
        };
        project = project.or(own_project);
        if agent.is_some() {
            return Ok((agent, project));
        }
        recorded = recorded.or(owner);
        next = parent;
    }
    Ok((recorded, project))
}

impl AlfonsoCoreStore {
    /// The live session behind a scope ref, or the session that started the
    /// program whose run it is. `None` for a ref that is unknown or ended.
    pub fn described_scope(
        &self,
        scope_ref: &str,
        now: i64,
    ) -> Result<Option<DescribedScope>, CoreStoreError> {
        self.with_read(|conn| {
            if let Some(session) = read_session(conn, scope_ref)? {
                return Ok(Some(DescribedScope {
                    epoch: session.epoch,
                    run_id: None,
                    session,
                }));
            }
            let run = conn
                .prepare_cached(RUN_SQL)?
                .query_row(params![scope_ref, now], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        crate::sql_int::get::<u64>(row, 1)?,
                        row.get::<_, String>(2)?,
                        crate::sql_int::get::<u64>(row, 3)?,
                    ))
                })
                .optional()?;
            let Some((run_id, epoch, invoking_ref, invoking_epoch)) = run else {
                return Ok(None);
            };
            // A run doesn't outlive the epoch of the session it was started in.
            Ok(read_session(conn, &invoking_ref)?
                .filter(|session| session.epoch == invoking_epoch)
                .map(|session| DescribedScope {
                    epoch,
                    run_id: Some(run_id),
                    session,
                }))
        })
    }

    /// The Fonso a session belongs to or works for, and its project.
    pub fn described_ownership(
        &self,
        session: &DescribedSession,
    ) -> Result<(Option<String>, Option<String>), CoreStoreError> {
        if let DescribedSubject::Quick { .. } = session.subject {
            let project = self.with_read(|conn| {
                conn.prepare_cached(QUICK_SCOPE_SQL)?
                    .query_row([&session.scope_ref], |row| row.get::<_, Option<String>>(3))
                    .optional()
            })?;
            // A quick session can do without a project.
            return Ok((None, project.flatten()));
        }
        self.with_read(|conn| ownership(conn, &session.scope_ref))
    }

    /// The display names of a Fonso and a project.
    pub fn described_names(
        &self,
        agent_id: Option<&str>,
        project_id: Option<&str>,
    ) -> Result<(Option<String>, Option<String>), CoreStoreError> {
        self.with_read(|conn| {
            let agent = conn
                .prepare_cached(AGENT_NAME_SQL)?
                .query_row([agent_id], |row| row.get(0))
                .optional()?;
            let project = conn
                .prepare_cached(PROJECT_NAME_SQL)?
                .query_row([project_id], |row| row.get(0))
                .optional()?
                .flatten();
            Ok((agent, project))
        })
    }

    pub fn session_description(
        &self,
        scope_ref: &str,
        plan_id: &str,
    ) -> Result<Option<PlanDescription>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(DESCRIPTION_SQL)?
                .query_row([scope_ref, plan_id], read_description)
                .optional()
        })
    }

    /// The description of the plan a runner took last on this scope. A Fonso's
    /// runner can apply a plan long after it took it, so for a Fonso ask
    /// [`Self::head_applied_plan_identity`] first.
    pub fn applied_session_description(
        &self,
        scope_ref: &str,
    ) -> Result<Option<PlanDescription>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(APPLIED_SQL)?
                .query_row([scope_ref], read_description)
                .optional()
        })
    }

    /// Whether `plan_id` is already recorded as the scope's newest plan in this
    /// epoch, so that a repeated send needs no write.
    pub fn session_description_is_newest(
        &self,
        scope_ref: &str,
        scope_epoch: u64,
        plan_id: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM session_description
                  WHERE scope_ref=?1 AND plan_id=?2 AND scope_epoch>=?3
                    AND replaced_at_ms IS NULL AND ended_at_ms IS NULL)",
            )?
            .query_row(
                params![scope_ref, plan_id, crate::sql_int::bind(scope_epoch)?],
                |row| row.get(0),
            )
        })
    }

    /// Record a plan that is about to be sent as the scope's newest. A plan
    /// that comes back in the same epoch keeps its first description, because a
    /// reader keeps the answer it got for it.
    pub fn record_session_description(
        &self,
        scope_ref: &str,
        scope_epoch: u64,
        description: &PlanDescription,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            tx.execute(
                "UPDATE session_description SET replaced_at_ms=?3
                  WHERE scope_ref=?1 AND replaced_at_ms IS NULL AND plan_id<>?2",
                params![scope_ref, description.plan_id, now],
            )?;
            tx.execute(
                "DELETE FROM session_description WHERE scope_ref=?1 AND plan_id=?2 AND scope_epoch<?3",
                params![
                    scope_ref,
                    description.plan_id,
                    crate::sql_int::bind(scope_epoch)?
                ],
            )?;
            insert(&tx, scope_ref, scope_epoch, description, None, None, now)?;
            tx.execute(
                "UPDATE session_description SET replaced_at_ms=NULL,recorded_at_ms=?3
                  WHERE scope_ref=?1 AND plan_id=?2",
                params![scope_ref, description.plan_id, now],
            )?;
            tx.commit()
        })
    }

    /// Record a plan that was sent before descriptions were kept. A plan sent
    /// since then stays the newest.
    pub fn keep_session_description(
        &self,
        scope_ref: &str,
        scope_epoch: u64,
        description: &PlanDescription,
        applied: bool,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = rusqlite::Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let newer: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM session_description
                  WHERE scope_ref=?1 AND replaced_at_ms IS NULL AND plan_id<>?2)",
                [scope_ref, &description.plan_id],
                |row| row.get(0),
            )?;
            insert(
                &tx,
                scope_ref,
                scope_epoch,
                description,
                (applied && !newer).then_some(now),
                newer.then_some(now),
                now,
            )?;
            tx.commit()
        })
    }

    /// The runner took this plan.
    pub fn mark_session_description_applied(
        &self,
        scope_ref: &str,
        plan_id: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| mark_applied(conn, scope_ref, plan_id, now))
    }

    pub fn prune_session_descriptions(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        let replaced = now.saturating_sub(REPLACED_KEPT_MS);
        let ended = now.saturating_sub(ENDED_KEPT_MS);
        let expired = self.with_read(|conn| {
            conn.prepare(EXPIRED_SQL)?
                .query_map(params![replaced, ended, limit.max(1) as i64], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        // Check again in the write: a plan can be sent again and a worker can
        // be revived after the read above.
        self.write_retention_batches(&expired, |tx, (scope_ref, plan_id)| {
            tx.prepare_cached(
                "DELETE FROM session_description WHERE scope_ref=?1 AND plan_id=?2
                    AND (replaced_at_ms<?3 OR ended_at_ms<?4)",
            )?
            .execute(params![scope_ref, plan_id, replaced, ended])
        })
    }

    /// The role choice a worker's task was launched with.
    pub fn task_role_choice(
        &self,
        task_id: &str,
    ) -> Result<Option<WorkerRoleChoice>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT worker_role_json FROM manager_task WHERE background_task_id=?1",
            )?
            .query_row([task_id], |row| row.get::<_, Option<String>>(0))
            .optional()
        })
        .map(|choice| {
            choice
                .flatten()
                .and_then(|choice| serde_json::from_str(&choice).ok())
        })
    }

    /// The identity of the plan the runner applies now for this session of a
    /// Fonso. `None` when no runner is bound to that session.
    pub fn head_applied_plan_identity(
        &self,
        agent_id: &str,
        harness: &str,
        session: Option<&str>,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|conn| {
            let bound: Option<String> = conn
                .prepare_cached(HEAD_BINDING_SQL)?
                .query_row(params![agent_id, harness, session], |row| row.get(0))
                .optional()?;
            if bound.is_none() {
                return Ok(None);
            }
            let applied: Option<String> = conn
                .prepare_cached(HEAD_APPLIED_SQL)?
                .query_row([agent_id], |row| row.get(0))
                .optional()?
                .flatten();
            Ok(applied.or(bound))
        })
    }

    /// A plan of this Fonso that is still stored under `identity`. Its text
    /// templates can be replaced by their keys, so it isn't the wire plan.
    pub fn stored_head_plan(
        &self,
        agent_id: &str,
        identity: &str,
    ) -> Result<Option<StoredPlan>, CoreStoreError> {
        self.with_read(|conn| {
            let bound: Option<String> = conn
                .prepare_cached(
                    "SELECT plan_json FROM runner_head_binding WHERE agent_id=?1 AND plan_identity=?2",
                )?
                .query_row([agent_id, identity], |row| row.get(0))
                .optional()?;
            let body: Option<Vec<u8>> = match bound {
                Some(plan) => Some(plan.into_bytes()),
                None => conn
                    .prepare_cached(
                        HEAD_JOURNAL_PLAN_SQL,
                    )?
                    .query_row([agent_id, identity], |row| row.get(0))
                    .optional()?,
            };
            body.map(|body| {
                Ok(StoredPlan {
                    identity: identity.to_owned(),
                    plan: serde_json::from_slice(&body).map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            0,
                            rusqlite::types::Type::Blob,
                            error.into(),
                        )
                    })?,
                })
            })
            .transpose()
        })
    }

    /// The phase of a consult seat's newest attempt and the plan stored for it.
    pub fn seat_plan(
        &self,
        attempt_session: &str,
    ) -> Result<Option<(String, Option<Value>)>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(SEAT_PLAN_SQL)?
                .query_row([attempt_session], |row| {
                    let plan: Option<String> = row.get(1)?;
                    Ok((
                        row.get(0)?,
                        plan.and_then(|plan| serde_json::from_str(&plan).ok()),
                    ))
                })
                .optional()
        })
    }

    /// The role choice pinned for the panel of a seat's consult.
    pub fn seat_role_choice(
        &self,
        attempt_session: &str,
    ) -> Result<Option<WorkerRoleChoice>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(SEAT_ROLE_SQL)?
                .query_row([attempt_session], |row| row.get::<_, Option<String>>(0))
                .optional()
        })
        .map(|capture| {
            capture
                .flatten()
                .and_then(|capture| serde_json::from_str::<Value>(&capture).ok())
                .and_then(|capture| serde_json::from_value(capture["worker_role"].clone()).ok())
        })
    }
}

pub(crate) fn mark_applied(
    conn: &Connection,
    scope_ref: &str,
    plan_id: &str,
    now: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE session_description SET applied_at_ms=?3 WHERE scope_ref=?1 AND plan_id=?2",
        params![scope_ref, plan_id, now],
    )
    .map(|_| ())
}

#[allow(clippy::too_many_arguments)]
fn insert(
    conn: &Connection,
    scope_ref: &str,
    scope_epoch: u64,
    description: &PlanDescription,
    applied_at_ms: Option<i64>,
    replaced_at_ms: Option<i64>,
    now: i64,
) -> rusqlite::Result<()> {
    // A scope that ended before this write gets no trigger any more.
    conn.execute(
        "INSERT INTO session_description
            (scope_ref,plan_id,scope_epoch,agent_id,project_id,role_contract,role_package,role_package_version,
             read_only,step_transforms_json,recorded_at_ms,applied_at_ms,replaced_at_ms,ended_at_ms)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,
             CASE WHEN EXISTS(SELECT 1 FROM quick_sessions WHERE scope=?1 AND scope_live=1) THEN NULL
                  WHEN EXISTS(SELECT 1 FROM session_scope WHERE scope_ref=?1)
                  THEN (SELECT removed_at FROM session_scope WHERE scope_ref=?1)
                  ELSE ?11 END)
         ON CONFLICT(scope_ref,plan_id) DO NOTHING",
        params![
            scope_ref,
            description.plan_id,
            crate::sql_int::bind(scope_epoch)?,
            description.agent_id,
            description.project_id,
            description.role_contract,
            description.role_package,
            description.role_package_version,
            description.read_only,
            description.step_transforms.to_string(),
            now,
            applied_at_ms,
            replaced_at_ms,
        ],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;
