use super::*;
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub(crate) const LOOKBACK_MS: i64 = 30 * 24 * 60 * 60 * 1_000;
const INDEX_PAGE: i64 = 1_000;
const REPAIR_PAGE: i64 = 100;

#[derive(PartialEq, Eq)]
struct State {
    since: i64,
    through: i64,
    indexed: i64,
    repaired: i64,
    unresolved: usize,
    completed: bool,
    sidekick_cursor: Option<(i64, String, String)>,
    sidekick_completed: bool,
    catchup_after: Option<i64>,
}

fn state(conn: &Connection) -> rusqlite::Result<Option<State>> {
    conn.query_row(
        "SELECT since_ms,through_seq,index_seq,repair_seq,unresolved,completed,
                sidekick_time_ms,sidekick_request,sidekick_session,sidekick_completed,catchup_after_seq
         FROM attribution_project_repair WHERE id=1",
        [],
        |r| {
            Ok(State {
                since: r.get(0)?,
                through: r.get(1)?,
                indexed: r.get(2)?,
                repaired: r.get(3)?,
                unresolved: crate::sql_int::get(r, 4)?,
                completed: r.get(5)?,
                sidekick_cursor: match r.get::<_, Option<i64>>(6)? {
                    Some(at) => Some((at, r.get(7)?, r.get(8)?)),
                    None => None,
                },
                sidekick_completed: r.get(9)?,
                catchup_after: r.get(10)?,
            })
        },
    )
    .optional()
}

#[derive(Clone)]
enum Evidence {
    Confirmed(String),
    Root {
        path: String,
        expected: Option<String>,
    },
    Unknown,
}

enum Work {
    Index(i64, Vec<(String, String)>),
    Correct(i64, Vec<(Fact, Evidence)>),
    Sidekicks(Vec<SidekickLane>),
}

struct SidekickLane {
    started: i64,
    request: String,
    session: String,
    fact: Option<Fact>,
    runs: Vec<(String, i64)>,
}

pub struct ProjectRepairBatch {
    state: State,
    work: Work,
}

impl ProjectRepairBatch {
    pub fn roots(&self) -> BTreeSet<String> {
        let Work::Correct(_, rows) = &self.work else {
            return BTreeSet::new();
        };
        rows.iter()
            .filter_map(|(_, evidence)| match evidence {
                Evidence::Root { path, .. } => Some(path.clone()),
                _ => None,
            })
            .collect()
    }
}

#[derive(Debug, Default)]
pub struct ProjectRepairProgress {
    pub completed_summary: Option<usize>,
}

fn mason_evidence(conn: &Connection, session: &str) -> rusqlite::Result<Evidence> {
    let raw = unwrap_broca_session(session);
    let mut query = conn.prepare(
        "SELECT worktree_json,parent_project_id,parent_project_id_provisional
         FROM manager_task WHERE session_id IN (?1,?2) LIMIT 2",
    )?;
    let mut rows = query.query(params![session, raw])?;
    let Some(row) = rows.next()? else {
        return Ok(Evidence::Unknown);
    };
    let worktree: Option<String> = row.get(0)?;
    let parent: Option<String> = row.get(1)?;
    let parent_provisional: Option<bool> = row.get(2)?;
    if rows.next()?.is_some() {
        return Ok(Evidence::Unknown);
    }
    let meta: serde_json::Value = worktree
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    let project = meta["projectId"].as_str().filter(|id| !id.is_empty());
    if let Some(project) = project {
        if meta["projectIdProvisional"].as_bool() == Some(false) {
            return Ok(Evidence::Confirmed(project.into()));
        }
    } else if let Some(parent) =
        parent.filter(|id| !id.is_empty() && parent_provisional == Some(false))
    {
        return Ok(Evidence::Confirmed(parent));
    }
    Ok(match meta["repoRoot"].as_str().filter(|p| !p.is_empty()) {
        Some(path) => Evidence::Root {
            path: path.into(),
            expected: project.map(str::to_owned),
        },
        None => Evidence::Unknown,
    })
}

fn oneshot_evidence(
    conn: &Connection,
    subject: &Subject,
    session: &str,
) -> rusqlite::Result<Evidence> {
    let mut query = conn.prepare(
        "SELECT DISTINCT caller_project_id FROM observe_runs
         WHERE kind='oneshot' AND session_id IN (?1,?2) AND caller_project_id!='' LIMIT 2",
    )?;
    let mut sources = query.query(params![session, unwrap_broca_session(session)])?;
    if let Some(source) = sources.next()? {
        let project = source.get(0)?;
        return Ok(if sources.next()?.is_none() {
            Evidence::Confirmed(project)
        } else {
            Evidence::Unknown
        });
    }
    let mut projects = BTreeSet::new();
    if let Some(project) = current(conn, subject)?
        .filter(|fact| fact.workload == "oneshot")
        .and_then(|fact| fact.project_id)
    {
        projects.insert(project);
    }
    for run in session_run_keys(conn, subject)? {
        if let Some(fact) = current_by_key(conn, &run)? {
            if fact.workload == "oneshot" && fact.parent.as_ref() == Some(subject) {
                projects.extend(fact.project_id);
            }
        }
    }
    Ok(match projects.len() {
        1 => Evidence::Confirmed(projects.pop_first().unwrap()),
        _ => Evidence::Unknown,
    })
}

fn module_sidekicks(
    conn: &Connection,
    state: &State,
    now: i64,
) -> rusqlite::Result<Vec<SidekickLane>> {
    let cursor = state.sidekick_cursor.as_ref();
    let mut query = conn.prepare(
        "SELECT w.started_at_ms,w.request_id,s.session_id,s.resume_json
         FROM agent_sidekick_work w JOIN agent_sidekick_task_session s USING(request_id)
         WHERE w.module_id IS NOT NULL AND w.started_at_ms BETWEEN ?1 AND ?2
           AND (?3 IS NULL OR (w.started_at_ms,w.request_id,s.session_id)>(?3,?4,?5))
         ORDER BY w.started_at_ms,w.request_id,s.session_id LIMIT ?6",
    )?;
    let mut rows = query.query(params![
        state.since,
        state.since.saturating_add(LOOKBACK_MS),
        cursor.map(|c| c.0),
        cursor.map(|c| &c.1),
        cursor.map(|c| &c.2),
        REPAIR_PAGE,
    ])?;
    let mut lanes = Vec::new();
    while let Some(row) = rows.next()? {
        let started = row.get(0)?;
        let request: String = row.get(1)?;
        let session: String = row.get(2)?;
        let fact = sidekick_fact(conn, &request, &session, now)?;
        let mut runs = Vec::new();
        if fact.is_some() {
            let raw: Option<String> = row.get(3)?;
            let journal: serde_json::Value = raw
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or_default();
            for turn in journal["turns"].as_array().into_iter().flatten() {
                if let Some(run) = turn["run_id"].as_str().filter(|id| !id.is_empty()) {
                    runs.push((
                        run.to_owned(),
                        turn["sent_at_ms"].as_i64().unwrap_or(started),
                    ));
                }
            }
        }
        lanes.push(SidekickLane {
            started,
            request,
            session,
            fact,
            runs,
        });
    }
    Ok(lanes)
}

fn prepare(conn: &Connection, state: State, now: i64) -> rusqlite::Result<ProjectRepairBatch> {
    if state.completed {
        return Ok(ProjectRepairBatch {
            work: Work::Sidekicks(module_sidekicks(conn, &state, now)?),
            state,
        });
    }
    if state.indexed < state.through {
        let end = (state.indexed + INDEX_PAGE).min(state.through);
        let links = conn
            .prepare(
                "SELECT json_extract(body_json,'$.parent'),subject_key FROM attribution_fact
             WHERE seq>?1 AND seq<=?2 AND json_extract(body_json,'$.subject.kind')='run'
               AND json_extract(body_json,'$.parent.kind')='session'",
            )?
            .query_map(params![state.indexed, end], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        return Ok(ProjectRepairBatch {
            state,
            work: Work::Index(end, links),
        });
    }
    let end = (state.repaired + REPAIR_PAGE).min(state.through);
    let mut evidence_by_session = HashMap::<_, Evidence>::new();
    let mut rows = Vec::new();
    let mut query = conn.prepare(
        "SELECT f.body_json FROM attribution_fact f
         WHERE f.seq>?1 AND f.seq<=?2
            AND (f.seq>COALESCE(?5,?2)
                 OR json_extract(f.body_json,'$.effective_from_ms') BETWEEN ?3 AND ?4)
           AND json_extract(f.body_json,'$.workload') IN ('mason','oneshot')
           AND json_extract(f.body_json,'$.project_id') IS NULL
           AND NOT EXISTS(SELECT 1 FROM attribution_fact WHERE supersedes=f.fact_id)",
    )?;
    for body in query.query_map(
        params![
            state.repaired,
            end,
            state.since,
            state.since.saturating_add(LOOKBACK_MS),
            state.catchup_after,
        ],
        |r| r.get::<_, String>(0),
    )? {
        let fact: Fact = serde_json::from_str(&body?).map_err(json_error)?;
        let subject = match &fact.subject {
            Subject::Session { .. } => Some(&fact.subject),
            Subject::Run { .. } => fact.parent.as_ref(),
            Subject::Job { .. } => None,
        };
        let evidence = if let Some(subject @ Subject::Session { session, .. }) = subject {
            let entry = evidence_by_session.entry((key(subject)?, fact.workload.clone()));
            match entry {
                std::collections::hash_map::Entry::Occupied(entry) => entry.get().clone(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let evidence = if fact.workload == "mason" {
                        mason_evidence(conn, session)?
                    } else {
                        oneshot_evidence(conn, subject, session)?
                    };
                    entry.insert(evidence).clone()
                }
            }
        } else {
            Evidence::Unknown
        };
        rows.push((fact, evidence));
    }
    Ok(ProjectRepairBatch {
        state,
        work: Work::Correct(end, rows),
    })
}

impl AlfonsoCoreStore {
    /// Discover source evidence and old run links from the saved snapshot on
    /// a read connection so the startup pass does not delay live recording.
    pub fn prepare_attribution_project_repair(
        &self,
        now: i64,
    ) -> Result<Option<ProjectRepairBatch>, CoreStoreError> {
        if self.with_read(state)?.is_none() {
            self.with_conn(|conn| {
                conn.execute(
                    "INSERT OR IGNORE INTO attribution_project_repair(id,since_ms,through_seq)
                 SELECT 1,?1,COALESCE(MAX(seq),0) FROM attribution_fact",
                    [now.saturating_sub(LOOKBACK_MS)],
                )
            })
            .map_err(|err| CoreStoreError::new(err.to_string()))?;
        }
        self.with_read(|conn| match state(conn)? {
            Some(state) if !state.completed || !state.sidekick_completed => {
                prepare(conn, state, now).map(Some)
            }
            _ => Ok(None),
        })
    }

    /// `projects` contains only confirmed project-registry answers for the requested
    /// roots. The caller retries the page instead of applying it on an outage.
    pub fn apply_attribution_project_repair(
        &self,
        batch: ProjectRepairBatch,
        projects: &BTreeMap<String, String>,
        now: i64,
    ) -> Result<ProjectRepairProgress, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            if state(&tx)?.as_ref() != Some(&batch.state) {
                return Ok(ProjectRepairProgress::default());
            }
            let mut progress = ProjectRepairProgress::default();
            match batch.work {
                Work::Index(end, links) => {
                    let mut insert = tx.prepare_cached(
                        "INSERT OR IGNORE INTO attribution_run_session(session_key,run_key) VALUES(?1,?2)",
                    )?;
                    for (session, run) in links {
                        insert.execute(params![session,run])?;
                    }
                    tx.execute("UPDATE attribution_project_repair SET index_seq=?1 WHERE id=1",[end])?;
                }
                Work::Correct(end, rows) => {
                    let mut unresolved = batch.state.unresolved;
                    for (fact, evidence) in rows {
                        // A live confirmation may have filled this project after discovery.
                        if current(&tx, &fact.subject)?.is_none_or(|current| current.seq != fact.seq) {
                            continue;
                        }
                        let project = match &evidence {
                            Evidence::Confirmed(project) => Some(project),
                            Evidence::Root { path, expected } => projects.get(path).filter(|id| {
                                expected.as_ref().is_none_or(|expected| expected == *id)
                            }),
                            Evidence::Unknown => None,
                        };
                        if let Some(project) = project {
                            supersede_project(&tx, fact, project, now)?;
                        } else {
                            unresolved += 1;
                        }
                    }
                    let complete = end == batch.state.through;
                    tx.execute(
                        "UPDATE attribution_project_repair SET repair_seq=?1,unresolved=?2,completed=?3 WHERE id=1",
                        params![end,crate::sql_int::bind(unresolved)?,complete],
                    )?;
                    if complete && batch.state.sidekick_completed {
                        progress.completed_summary = Some(unresolved);
                    }
                }
                Work::Sidekicks(lanes) => {
                    let complete = lanes.len() < REPAIR_PAGE as usize;
                    let mut retained = tx.prepare_cached(
                        "SELECT EXISTS(SELECT 1 FROM agent_sidekick_task_session WHERE request_id=?1 AND session_id=?2)",
                    )?;
                    for lane in &lanes {
                        if let Some(fact) = &lane.fact {
                            if !retained.query_row(params![lane.request,lane.session], |r| r.get::<_, bool>(0))? {
                                continue;
                            }
                            insert(&tx, fact.clone())?;
                            for (run, at) in &lane.runs {
                                record_run_at(&tx, fact.clone(), run, *at, now)?;
                            }
                        }
                    }
                    if let Some(last) = lanes.last() {
                        tx.execute(
                            "UPDATE attribution_project_repair SET sidekick_time_ms=?1,sidekick_request=?2,sidekick_session=?3 WHERE id=1",
                            params![last.started,last.request,last.session],
                        )?;
                    }
                    if complete {
                        tx.execute("UPDATE attribution_project_repair SET sidekick_completed=1 WHERE id=1", [])?;
                        progress.completed_summary = Some(batch.state.unresolved);
                    }
                }
            }
            tx.commit()?;
            Ok(progress)
        }).map_err(|err| CoreStoreError::new(err.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attribution_project_repair_backfills_recent_module_sidekick_facts_once() {
        let dir = crate::ScratchDir::new("attribution-sidekick-repair");
        let descriptor = crate::dev_descriptor(
            "attribution-sidekick-repair",
            dir.join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let now = 1_800_000_000_000;
        let recent = now - LOOKBACK_MS;
        store
            .with_conn(|conn| {
                for (request, lane, at, module) in [
                    ("recent", "recent-lane", recent, "magic-context"),
                    ("expired", "expired-lane", recent - 1, "magic-context"),
                    ("later", "later-lane", now + 1, "magic-context"),
                    ("unknown", "unknown-lane", recent, "other-module"),
                ] {
                    conn.execute(
                        "INSERT INTO agent_sidekick_work(request_id,module_id,caller_session,title,status,started_at_ms)
                         VALUES(?1,?2,'mc-dream:lab-test','reader','answered',?3)",
                        params![request, module, at],
                    )?;
                    conn.execute(
                        "INSERT INTO agent_sidekick_task_session(request_id,session_id,task_position,model_json,resume_json)
                         VALUES(?1,?2,1,'null',?3)",
                        params![request, lane, r#"{"turns":[{"run_id":"old-run"},{"run_id":"old-run"}]}"#],
                    )?;
                }
                // The older repair could already be complete when the new phase starts.
                conn.execute(
                    "INSERT INTO attribution_project_repair(id,since_ms,through_seq,completed) VALUES(1,?1,0,1)",
                    [recent],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(store.attribution_read(0, 100).unwrap().facts.is_empty());
        let batch = store
            .prepare_attribution_project_repair(now)
            .unwrap()
            .unwrap();
        assert!(batch.roots().is_empty());
        let duplicate = store
            .prepare_attribution_project_repair(now)
            .unwrap()
            .unwrap();
        assert_eq!(
            store
                .apply_attribution_project_repair(batch, &BTreeMap::new(), now)
                .unwrap()
                .completed_summary,
            Some(0)
        );
        assert_eq!(
            store
                .apply_attribution_project_repair(duplicate, &BTreeMap::new(), now)
                .unwrap()
                .completed_summary,
            None
        );
        let facts = store.attribution_read(0, 100).unwrap().facts;
        assert_eq!(
            facts.len(),
            2,
            "only the recent lane and its run: {facts:?}"
        );
        assert_eq!(
            facts[0].subject,
            session_subject("broca", "broca", "alfonso:recent-lane")
        );
        assert_eq!(facts[1].subject, run_subject(&facts[0].subject, "old-run"));
        for fact in &facts {
            assert_eq!(
                fact.parent,
                Some(session_subject("broca", "broca", "mc-dream:lab-test"))
            );
            assert_eq!(fact.alfonso, None);
            assert_eq!(fact.task.as_deref(), Some("magic-context.sidekick"));
            assert_eq!(fact.project_id, None);
            assert_eq!(fact.effective_from_ms, recent);
        }
        drop(store);
        let reopened = crate::open_migrated_for_tests(&descriptor).unwrap();
        assert!(reopened
            .prepare_attribution_project_repair(now + 1)
            .unwrap()
            .is_none());
        assert_eq!(reopened.attribution_read(0, 100).unwrap().facts, facts);
    }

    #[test]
    fn attribution_project_repair_corrects_recent_subjects_once_across_reopen() {
        let dir = crate::ScratchDir::new("attribution-project-repair");
        let descriptor = crate::dev_descriptor(
            "attribution-project-repair",
            dir.join("store.db").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let now = 1_800_000_000_000;
        let recent = now - 1_000;
        let stale = now - 31 * 24 * 60 * 60 * 1_000;
        let known = session_subject("broca", "broca", "alfonso:known");
        let mason = session_subject("broca", "broca", "alfonso:worker");
        let legacy = session_subject("broca", "broca", "alfonso:legacy-worker");
        let run = run_subject(&mason, "worker-run");
        let known_run = run_subject(&known, "known-oneshot-run");
        let unresolved = session_subject("broca", "broca", "alfonso:unknown");
        let old = session_subject("broca", "broca", "alfonso:old");
        store.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute("INSERT INTO manager_task (background_task_id,status_snapshot,session_id,substrate,time_created,time_updated,worktree_json) VALUES ('worker','completed','worker','broca',?1,?1,?2)", params![recent, r#"{"repoRoot":"/repo","projectId":"pj-mason","projectIdProvisional":false,"projectIdProvisionalSince":null}"#])?;
            tx.execute("INSERT INTO manager_task (background_task_id,status_snapshot,session_id,substrate,time_created,time_updated,worktree_json) VALUES ('legacy-worker','completed','legacy-worker','broca',?1,?1,?2)", params![recent, r#"{"repoRoot":"/legacy","projectIdHint":"not-the-project"}"#])?;
            for (subject, at, project) in [(&known, recent, Some("pj-oneshot")), (&mason, recent, None), (&legacy, recent, None), (&unresolved, recent, None), (&old, stale, None)] {
                let workload = if subject == &mason || subject == &legacy { "mason" } else { "oneshot" };
                insert(&tx, session_fact(subject.clone(), None, None, workload, None, project.map(str::to_owned), at, at))?;
                if subject == &mason || subject == &known {
                    insert(&tx, session_fact(if subject == &mason { run.clone() } else { known_run.clone() }, None, Some(subject.clone()), workload, None, None, at, at))?;
                }
            }
            // These facts predate the lookup table, so their run links were not written.
            tx.execute("DELETE FROM attribution_run_session", [])?;
            tx.commit()
        }).unwrap();
        let original = store.attribution_read(0, 100).unwrap();
        let index = store
            .prepare_attribution_project_repair(now)
            .unwrap()
            .unwrap();
        assert!(store
            .apply_attribution_project_repair(index, &BTreeMap::new(), now)
            .unwrap()
            .completed_summary
            .is_none());
        assert_eq!(
            store
                .with_read(|conn| session_run_keys(conn, &mason))
                .unwrap(),
            vec![key(&run).unwrap()]
        );
        drop(store);
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let mut summary = None;
        let mut roots = BTreeSet::new();
        let answers = BTreeMap::from([("/legacy".into(), "pj-registered".into())]);
        while let Some(batch) = store.prepare_attribution_project_repair(now).unwrap() {
            roots.extend(batch.roots());
            summary = store
                .apply_attribution_project_repair(batch, &answers, now)
                .unwrap()
                .completed_summary;
        }
        assert_eq!(roots, BTreeSet::from(["/legacy".into()]));
        assert_eq!(summary, Some(1));
        let corrections = store.attribution_read(original.through, 100).unwrap();
        assert_eq!(corrections.facts.len(), 4);
        for (subject, project) in [
            (&mason, "pj-mason"),
            (&run, "pj-mason"),
            (&legacy, "pj-registered"),
            (&known_run, "pj-oneshot"),
        ] {
            let before = original
                .facts
                .iter()
                .find(|fact| &fact.subject == subject)
                .unwrap();
            let after = corrections
                .facts
                .iter()
                .find(|fact| &fact.subject == subject)
                .unwrap();
            assert_eq!(after.project_id.as_deref(), Some(project));
            assert_eq!(after.supersedes.as_deref(), Some(before.fact_id.as_str()));
            assert_eq!(after.effective_from_ms, before.effective_from_ms);
        }
        drop(store);
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        assert!(store
            .prepare_attribution_project_repair(now + 1)
            .unwrap()
            .is_none());
        assert!(store
            .attribution_read(corrections.through, 100)
            .unwrap()
            .facts
            .is_empty());
    }

    #[test]
    fn attribution_project_repair_catches_up_only_the_post_snapshot_facts_once() {
        let dir = crate::ScratchDir::new("attribution-project-catchup");
        let descriptor = crate::dev_descriptor(
            "attribution-project-catchup",
            dir.join("store.db").to_string_lossy(),
        );
        let original_now = 2 * LOOKBACK_MS;
        let now = original_now + LOOKBACK_MS;
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let record = |store: &AlfonsoCoreStore, session: &str, at: i64| {
            let subject = session_subject("broca", "broca", &wrap_broca_session(session));
            store.with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                tx.execute("INSERT INTO manager_task (background_task_id,status_snapshot,session_id,substrate,time_created,time_updated,worktree_json) VALUES (?1,'completed',?1,'broca',?2,?2,?3)", params![session, at, r#"{"repoRoot":"/legacy","projectIdHint":"not-the-project"}"#])?;
                insert(&tx, session_fact(subject.clone(), None, None, "mason", None, None, at, at))?;
                if session == "delta" {
                    insert(&tx, session_fact(run_subject(&subject, "delta-run"), None, Some(subject.clone()), "mason", None, None, at, at))?;
                }
                tx.commit()
            }).unwrap();
            subject
        };
        let old = record(&store, "old", original_now);
        while let Some(batch) = store
            .prepare_attribution_project_repair(original_now)
            .unwrap()
        {
            store
                .apply_attribution_project_repair(batch, &BTreeMap::new(), original_now)
                .unwrap();
        }
        let delta = record(&store, "delta", now);
        let missing = store.attribution_read(1, 100).unwrap();
        assert_eq!(missing.facts.len(), 2);

        // Put the completed first repair into catch-up, as a store upgraded
        // after its first repair finished has it: facts recorded after the
        // original snapshot, up to the newest, still need repair.
        store
            .with_conn(|conn| {
                conn.execute_batch(
                    "UPDATE attribution_project_repair
                        SET catchup_after_seq = through_seq,
                            through_seq = (SELECT MAX(seq) FROM attribution_fact),
                            unresolved = CASE WHEN completed = 1 AND sidekick_completed = 1
                                              THEN 0 ELSE unresolved END,
                            completed = 0
                      WHERE through_seq < (SELECT MAX(seq) FROM attribution_fact);",
                )
            })
            .unwrap();
        drop(store);
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let future = record(&store, "future", now + 1);

        let index = store
            .prepare_attribution_project_repair(now)
            .unwrap()
            .unwrap();
        assert!(index.roots().is_empty());
        store
            .apply_attribution_project_repair(index, &BTreeMap::new(), now)
            .unwrap();
        drop(store);

        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        let correction = store
            .prepare_attribution_project_repair(now)
            .unwrap()
            .unwrap();
        assert_eq!(correction.roots(), BTreeSet::from(["/legacy".into()]));
        let answers = BTreeMap::from([("/legacy".into(), "pj-registered".into())]);
        let progress = store
            .apply_attribution_project_repair(correction, &answers, now)
            .unwrap();
        assert_eq!(progress.completed_summary, Some(0));
        assert!(store
            .prepare_attribution_project_repair(now + 1)
            .unwrap()
            .is_none());
        store
            .with_read(|conn| {
                for subject in [&old, &future] {
                    assert!(current(conn, subject)?.unwrap().project_id.is_none());
                }
                for (before, subject) in missing
                    .facts
                    .iter()
                    .zip([delta.clone(), run_subject(&delta, "delta-run")])
                {
                    let after = current(conn, &subject)?.unwrap();
                    assert_eq!(after.project_id.as_deref(), Some("pj-registered"));
                    assert_eq!(after.supersedes.as_deref(), Some(before.fact_id.as_str()));
                    assert_eq!(after.effective_from_ms, now);
                }
                Ok(())
            })
            .unwrap();
    }
}
