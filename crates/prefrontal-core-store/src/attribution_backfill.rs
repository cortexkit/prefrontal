use super::*;
use serde_json::Value;
use std::time::{Duration, Instant};

pub(crate) const SINCE: i64 = 1_790_812_800_000; // 2026-10-01T00:00:00Z
const MAX_FACTS: usize = 200;

// Historical task runs use mason_run_anchors, or the admitting run_sends entry's
// send_id joined to mason_send_anchors. Attempts use
// sent_at, and oneshots use started_at_ms. Head and sidekick snapshots retain no
// per-run start clock; they and undated attempts fall back to session launch/bind
// time. Undated task executions use immutable task time_created, since started_at
// can move to a later revived leg. These fallbacks are lower bounds. A snapshot's
// latest observation time is not a run start time. Live hooks keep exact intake time.

// A group is one retained source row. The second part of source_key is a
// subject key, so even a source with more than 200 runs can resume mid-row.
const SOURCES: &str = r#"
WITH RECURSIVE eligible_consults(id) AS (
 SELECT consult_id FROM llm_attempt WHERE created_at>=?1
 UNION SELECT c.parent_consult_id FROM consult c JOIN eligible_consults e ON c.consult_id=e.id WHERE c.parent_consult_id IS NOT NULL
), callers(session) AS (
 SELECT parent_session_id FROM manager_task WHERE COALESCE(started_at,time_created)>=?1 AND substrate IN ('broca','thalamus-harness') AND session_id IS NOT NULL
 UNION SELECT caller_session FROM consult WHERE consult_id IN (SELECT id FROM eligible_consults)
 UNION SELECT t.parent_session_id FROM manager_task t JOIN callers c ON t.session_id=c.session
), owners(agent) AS (
 SELECT o.agent_id FROM work_owner o JOIN manager_task t ON o.kind='task' AND o.id=t.background_task_id WHERE COALESCE(t.started_at,t.time_created)>=?1 AND t.substrate IN ('broca','thalamus-harness') AND t.session_id IS NOT NULL
 UNION SELECT o.agent_id FROM work_owner o WHERE o.kind='consult' AND o.id IN (SELECT id FROM eligible_consults)
 UNION SELECT agent_id FROM agent_sidekick_work WHERE started_at_ms>=?1 AND agent_id IS NOT NULL
 UNION SELECT b.agent_id FROM runner_head_binding b JOIN callers c ON b.native_session=c.session
 UNION SELECT a.agent_id FROM agent a JOIN callers c ON json_extract(a.residence_address_json,'$.session')=c.session OR json_extract(a.residence_address_json,'$.lineage')=c.session
), sources(kind,id,session,source_time) AS (
 SELECT 'head',agent_id,native_session,adopted_at_ms FROM runner_head_binding
 WHERE adopted_at_ms IS NOT NULL AND (adopted_at_ms>=?1 OR agent_id IN (SELECT agent FROM owners))
 UNION ALL SELECT 'task',background_task_id,session_id,COALESCE(started_at,time_created) FROM manager_task
 WHERE session_id IS NOT NULL AND session_id!='' AND COALESCE(started_at,time_created)>=?1
 UNION ALL SELECT 'attempt',attempt_id,session_id,created_at FROM llm_attempt WHERE created_at>=?1
 UNION ALL SELECT 'sidekick',w.request_id,s.session_id,w.started_at_ms FROM agent_sidekick_work w JOIN agent_sidekick_task_session s USING(request_id) WHERE w.started_at_ms>=?1 AND w.agent_id IS NOT NULL
 UNION ALL SELECT 'sidekick',w.request_id,w.session_id,w.started_at_ms FROM agent_sidekick_work w WHERE w.started_at_ms>=?1 AND w.session_id IS NOT NULL AND w.agent_id IS NOT NULL
 AND NOT EXISTS(SELECT 1 FROM agent_sidekick_task_session s WHERE s.request_id=w.request_id AND s.session_id=w.session_id)
 UNION ALL SELECT 'oneshot',run_key,session_id,started_at_ms FROM observe_runs WHERE kind='oneshot' AND started_at_ms>=?1
), keyed AS (
 SELECT *,json_array(kind,id,session) AS group_key FROM sources
)
SELECT kind,id,session,source_time,group_key FROM keyed
WHERE (source_time,group_key)>=(?2,?3) ORDER BY source_time,group_key LIMIT 200
"#;

#[derive(Debug, Default)]
pub struct BackfillBatch {
    pub inserted: usize,
    pub skipped: usize,
    pub completed: bool,
    /// Includes commit, but not time spent waiting to acquire the writer.
    pub writer_elapsed: Duration,
}

#[derive(Clone)]
struct Source {
    kind: String,
    id: String,
    session: String,
    time: i64,
    group: String,
}

struct Candidate {
    source: Source,
    member: String,
    session: Option<Fact>,
    run: Option<(String, i64)>,
}

struct Prepared {
    phase: String,
    before_time: i64,
    before_key: String,
    candidates: Vec<Candidate>,
    exhausted: bool,
}

fn json(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or(Value::Null)
}

fn session(conn: &Connection, source: &Source, now: i64) -> rusqlite::Result<Option<Fact>> {
    match source.kind.as_str() {
        "head" => head_fact(conn, &source.id, now),
        "task" => task_fact(conn, &source.id, now),
        "attempt" => attempt_fact(conn, &source.id, now),
        "sidekick" => sidekick_fact(conn, &source.id, &source.session, now),
        "oneshot" => Ok(oneshot_fact(conn, &source.session, now)?.map(|mut fact| {
            if let Subject::Session { session, .. } = &mut fact.subject {
                *session = wrap_broca_session(session);
            }
            fact
        })),
        _ => Err(rusqlite::Error::InvalidQuery),
    }
}

fn members(
    conn: &Connection,
    source: &Source,
    fact: Fact,
) -> rusqlite::Result<Vec<(Fact, Vec<(String, i64)>)>> {
    let mut result = vec![(fact.clone(), Vec::new())];
    let mut clocks = Value::Null;
    let mut run_time = source.time;
    match source.kind.as_str() {
        "task" => {
            let task = conn.query_row(
                "SELECT * FROM manager_task WHERE background_task_id=?1",
                [&source.id],
                |r| crate::payload_archive::full_task(conn, r),
            )?;
            run_time = task.time_created;
            let parsed = crate::task_run_heartbeat::hydrate_parsed(conn, task)?;
            clocks = parsed.run_value().unwrap_or(Value::Null);
            let raw = clocks.to_string();
            result = task_session_facts(&fact, Some(&raw));
        }
        "head" if matches!(&fact.subject, Subject::Session {runner,..} if runner=="broca") => {
            let raw: Option<String> = conn
                .query_row(
                    "SELECT observation_json FROM runner_head_observation WHERE agent_id=?1",
                    [&source.id],
                    |r| r.get(0),
                )
                .optional()?;
            let value = raw.as_deref().map(json).unwrap_or(Value::Null);
            for field in ["current_run", "latest_started_run", "last_finished_run"] {
                if let Some(run) = value[field].as_str() {
                    result[0].1.push(run.into());
                }
            }
            for run in value["recent_finished_runs"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                result[0].1.push(run.into());
            }
        }
        "attempt" => {
            let (raw, sent): (Option<String>, Option<i64>) = conn.query_row(
                "SELECT registry_context_json,sent_at FROM llm_attempt WHERE attempt_id=?1",
                [&source.id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            run_time = sent.unwrap_or(source.time);
            if let Some(run) = raw.as_deref().map(json).and_then(|v| {
                v["brocaSend"]["receipt"]["run_id"]
                    .as_str()
                    .map(str::to_owned)
            }) {
                result[0].1.push(run);
            }
        }
        "sidekick" => {
            let raw: Option<String> = conn.query_row("SELECT resume_json FROM agent_sidekick_task_session WHERE request_id=?1 AND session_id=?2", params![source.id,source.session], |r|r.get(0)).optional()?.flatten();
            let value = raw.as_deref().map(json).unwrap_or(Value::Null);
            for turn in value["turns"].as_array().into_iter().flatten() {
                if let Some(run) = turn["run_id"].as_str() {
                    result[0].1.push(run.into());
                }
            }
        }
        "oneshot" => {
            result[0].1=conn.prepare("SELECT DISTINCT run_id FROM routing_report_run WHERE task_id=?1 AND run_id NOT LIKE 'unstarted:%' ORDER BY run_id")?
                .query_map([&source.id], |r|r.get(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        }
        _ => {}
    }
    Ok(result
        .into_iter()
        .map(|(fact, runs)| {
            let runs = runs
                .into_iter()
                .map(|run| {
                    let send = clocks["run_sends"][&run]["send_id"]
                        .as_str()
                        .unwrap_or(&run);
                    let at = clocks["mason_run_anchors"][&run]
                        .as_i64()
                        .or_else(|| clocks["mason_send_anchors"][send].as_i64())
                        .unwrap_or(run_time);
                    (run, at)
                })
                .collect();
            (fact, runs)
        })
        .collect())
}

fn prepare(conn: &Connection, now: i64) -> rusqlite::Result<Option<Prepared>> {
    let state: Option<(String,i64,String)> = conn.query_row("SELECT phase,source_time,source_key FROM attribution_backfill WHERE completed=0 ORDER BY CASE phase WHEN 'sessions' THEN 0 ELSE 1 END LIMIT 1", [], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((phase, before_time, before_key)) = state else {
        return Ok(None);
    };
    let cursor = json(&before_key);
    let group = cursor[0].as_str().unwrap_or("");
    let member = cursor[1].as_str().unwrap_or("");
    let sources = conn
        .prepare(SOURCES)?
        .query_map(params![SINCE, before_time, group], |r| {
            Ok(Source {
                kind: r.get(0)?,
                id: r.get(1)?,
                session: r.get(2)?,
                time: r.get(3)?,
                group: r.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut candidates = Vec::new();
    let mut exhausted = sources.len() < MAX_FACTS;
    for source in sources {
        let mut entries = Vec::new();
        if let Some(fact) = session(conn, &source, now)? {
            for (fact, runs) in members(conn, &source, fact)? {
                if phase == "sessions" {
                    entries.push((key(&fact.subject)?, Some(fact), None));
                } else {
                    for (run, at) in runs.into_iter().filter(|(run, _)| !run.is_empty()) {
                        let subject = run_subject(&fact.subject, &run);
                        entries.push((key(&subject)?, Some(fact.clone()), Some((run, at))));
                    }
                }
            }
        }
        // Even a source with no recorded runner or no runs advances the cursor.
        if entries.is_empty() {
            entries.push((String::new(), None, None));
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        entries.dedup_by(|a, b| a.0 == b.0);
        for (entry, fact, run) in entries {
            if source.time == before_time && source.group == group && entry.as_str() <= member {
                continue;
            }
            if candidates.len() == MAX_FACTS {
                exhausted = false;
                break;
            }
            candidates.push(Candidate {
                source: source.clone(),
                member: entry,
                session: fact,
                run,
            });
        }
        if candidates.len() == MAX_FACTS {
            exhausted = false;
            break;
        }
    }
    Ok(Some(Prepared {
        phase,
        before_time,
        before_key,
        candidates,
        exhausted,
    }))
}

fn retained(conn: &Connection, source: &Source) -> rusqlite::Result<bool> {
    let sql = match source.kind.as_str() {
        "head" => "SELECT EXISTS(SELECT 1 FROM runner_head_binding WHERE agent_id=?1 AND native_session=?2 AND runner_module IN ('broca','thalamus-harness') AND adopted_at_ms IS NOT NULL)",
        "task" => "SELECT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?1 AND session_id=?2)",
        "attempt" => "SELECT EXISTS(SELECT 1 FROM llm_attempt WHERE attempt_id=?1 AND session_id=?2)",
        "sidekick" => "SELECT EXISTS(SELECT 1 FROM agent_sidekick_work w WHERE request_id=?1 AND (session_id=?2 OR EXISTS(SELECT 1 FROM agent_sidekick_task_session s WHERE s.request_id=w.request_id AND s.session_id=?2)))",
        "oneshot" => "SELECT EXISTS(SELECT 1 FROM observe_runs WHERE kind='oneshot' AND run_key=?1 AND session_id=?2)",
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    conn.query_row(sql, params![source.id, source.session], |r| r.get(0))
}

fn apply(conn: &Connection, page: Prepared, now: i64) -> rusqlite::Result<BackfillBatch> {
    let started = Instant::now();
    let tx = conn.unchecked_transaction()?;
    let state: (i64, String, bool) = tx.query_row(
        "SELECT source_time,source_key,completed FROM attribution_backfill WHERE phase=?1",
        [&page.phase],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    if state != (page.before_time, page.before_key, false) {
        return Ok(BackfillBatch::default());
    }
    let mut result = BackfillBatch::default();
    let mut time = page.before_time;
    let mut cursor = state.1;
    let total = page.candidates.len();
    let mut processed = 0;
    for candidate in page.candidates {
        // Leave room for a legacy run's missing session in the same transaction.
        if result.inserted + 2 > MAX_FACTS
            || (processed > 0 && started.elapsed() >= Duration::from_millis(10))
        {
            break;
        }
        if let Some(fact) = candidate.session {
            let run_retained = if let Some((run, _)) = candidate
                .run
                .as_ref()
                .filter(|_| candidate.source.kind == "oneshot")
            {
                tx.query_row("SELECT EXISTS(SELECT 1 FROM routing_report_run WHERE task_id=?1 AND run_id=?2)",params![candidate.source.id,run],|r|r.get::<_,bool>(0))?
            } else {
                true
            };
            if retained(&tx, &candidate.source)? && run_retained {
                result.inserted += usize::from(insert(&tx, fact.clone())?);
                if let Some((run, at)) = candidate.run {
                    let mut run_fact = current(&tx, &fact.subject)?.expect("session inserted");
                    run_fact.parent = Some(run_fact.subject.clone());
                    run_fact.subject = run_subject(&fact.subject, &run);
                    run_fact.supersedes = None;
                    run_fact.effective_from_ms = at;
                    run_fact.recorded_at_ms = now;
                    result.inserted += usize::from(insert(&tx, run_fact)?);
                }
            }
        } else if page.phase == "sessions" {
            result.skipped += 1;
        }
        time = candidate.source.time;
        cursor = serde_json::to_string(&(candidate.source.group, candidate.member))
            .map_err(json_error)?;
        processed += 1;
    }
    let complete = page.exhausted && processed == total;
    tx.execute("UPDATE attribution_backfill SET source_time=?2,source_key=?3,completed=?4,skipped=skipped+?5 WHERE phase=?1",params![page.phase,time,cursor,complete,crate::sql_int::bind(result.skipped)?])?;
    result.completed = complete && page.phase == "runs";
    tx.commit()?;
    result.writer_elapsed = started.elapsed();
    Ok(result)
}

impl AlfonsoCoreStore {
    /// Discovery and payload hydration use a read snapshot, never the writer.
    /// Re-check retained source identity under the writer before appending facts.
    pub fn attribution_backfill_batch(&self, now: i64) -> Result<BackfillBatch, CoreStoreError> {
        let page = self.with_read(|conn| prepare(conn, now))?;
        match page {
            Some(page) => self
                .with_conn(|conn| apply(conn, page, now))
                .map_err(|error| CoreStoreError::new(error.to_string())),
            None => Ok(BackfillBatch {
                completed: true,
                ..Default::default()
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(path: &std::path::Path) -> AlfonsoCoreStore {
        crate::open_migrated_for_tests(&crate::dev_descriptor(
            "attribution-backfill",
            path.to_string_lossy(),
        ))
        .unwrap()
    }

    fn seed_oneshot(conn: &Connection, started_at_ms: i64) {
        conn.execute("INSERT INTO observe_runs(kind,run_key,session_id,project_root,model,started_at_ms,finished_at_ms,state,detail_json) VALUES('oneshot','one','one-session','/private','model',?1,?1,'ok','{}')",[started_at_ms]).unwrap();
        conn.execute("INSERT INTO routing_report_run(decision_id,run_id,task_id) VALUES('decision','one-run','one')",[]).unwrap();
    }

    fn seed(conn: &Connection, count: usize) {
        let tx = conn.unchecked_transaction().unwrap();
        tx.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms,adopted_at_ms) VALUES('head','thalamus-harness','claude-code','ses_0000006789abcdef0123456789abcdef','/private','{}','{}','plan',1,1,1)",[]).unwrap();
        for i in 0..count {
            tx.execute("INSERT INTO manager_task(background_task_id,session_id,substrate,status_snapshot,time_created,time_updated,started_at,parent_session_id) VALUES(?1,?2,'broca','running',?3,?3,?3,'ses_0000006789abcdef0123456789abcdef')",params![format!("task-{i:04}"),format!("worker-{i:04}"),SINCE+i as i64]).unwrap();
        }
        tx.execute("INSERT INTO manager_task(background_task_id,session_id,status_snapshot,time_created,time_updated) VALUES('unknown','unknown-session','done',?1,?1)",[SINCE]).unwrap();
        seed_oneshot(&tx, SINCE + count as i64);
        tx.execute("INSERT INTO observe_runs(kind,run_key,session_id,project_root,model,started_at_ms,state,detail_json) VALUES('oneshot','too-old','old-session','/private','model',?1,'running','{}')",[SINCE-1]).unwrap();
        tx.commit().unwrap();
    }

    fn seed_attempts(conn: &Connection) {
        conn.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES('group','verdict','test','/private','{}','{}','done',?1,?1,'/private','project',0)",[SINCE]).unwrap();
        for i in 0..2 {
            let id = format!("attempt-{i}");
            let context =
                serde_json::json!({"brocaSend":{"receipt":{"run_id":format!("attempt-run-{i}")}}})
                    .to_string();
            conn.execute("INSERT INTO llm_attempt(attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at,registry_context_json,sent_at) VALUES(?1,'group','verdict','fanout',0,?1,1,0,'d',?1,?1,'replied',?2,?2,?3,?4)",params![id,SINCE,context,SINCE+10]).unwrap();
        }
    }

    // The writer-hold bound is a wall-clock measurement, so it is checked by name on
    // a quiet machine, not under the full suite's parallel load:
    // cargo nextest run -p prefrontal-core-store --run-ignored only \
    //   -E 'test(=attribution::backfill::tests::backfill_store_copy_holds_the_writer_under_20ms)'
    #[test]
    fn backfill_pruned_between_snapshot_and_writer_is_omitted_and_completes() {
        let scratch = crate::ScratchDir::new("attribution-backfill-prune");
        let store = fixture(&scratch.join("store.db"));
        store
            .with_conn(|c| {
                seed(c, 0);
                seed_attempts(c);
                Ok(())
            })
            .unwrap();
        assert_eq!(store.backfill_terminal_consult_usage(10).unwrap(), 1);
        let page = store
            .with_read(|c| prepare(c, SINCE + 10))
            .unwrap()
            .unwrap();
        // Retention removes the finished snapshot row and the abandoned running row.
        assert_eq!(store.prune_observe_runs(SINCE + 1, 200).unwrap(), 2);
        assert_eq!(
            store
                .prune_raw_consult_attempts(SINCE + 10 * 86_400_000, 7, 200)
                .unwrap(),
            2
        );
        store.with_conn(|c| apply(c, page, SINCE + 10)).unwrap();
        drop(store);
        let store = fixture(&scratch.join("store.db"));
        for _ in 0..10 {
            if store
                .attribution_backfill_batch(SINCE + 20)
                .unwrap()
                .completed
            {
                break;
            }
        }
        assert!(
            store
                .attribution_backfill_batch(SINCE + 30)
                .unwrap()
                .completed
        );
        assert!(store.attribution_read(0, 1000).unwrap().facts.is_empty());
    }

    #[test]
    fn backfill_oneshot_run_pruned_after_session_phase_is_not_published() {
        let scratch = crate::ScratchDir::new("attribution-backfill-report-prune");
        let store = fixture(&scratch.join("store.db"));
        store
            .with_conn(|c| {
                // Seed only the one-shot, so the session phase finishes in one
                // batch even when its first insert uses the whole time budget.
                seed_oneshot(c, SINCE);
                Ok(())
            })
            .unwrap();
        let sessions = store.attribution_backfill_batch(SINCE + 10).unwrap();
        assert_eq!(sessions.inserted, 1);
        let page = store
            .with_read(|c| prepare(c, SINCE + 20))
            .unwrap()
            .unwrap();
        assert_eq!(page.phase, "runs");
        assert!(page.candidates.iter().any(|c| c.run.is_some()));
        assert_eq!(
            store
                .with_conn(
                    |c| c.execute("DELETE FROM routing_report_run WHERE run_id='one-run'", [])
                )
                .unwrap(),
            1
        );
        store.with_conn(|c| apply(c, page, SINCE + 20)).unwrap();
        assert!(
            store
                .attribution_backfill_batch(SINCE + 30)
                .unwrap()
                .completed
        );
        assert_eq!(store.attribution_read(0, 1000).unwrap().facts.len(), 1);
        assert!(store
            .bus_lookup(&format!("attr:{}:2", store.change_feed().incarnation()))
            .unwrap()
            .is_none());
    }

    #[test]
    fn backfill_resumes_inside_one_source_with_over_200_runs_and_keeps_sessions_first() {
        let scratch = crate::ScratchDir::new("attribution-backfill-many-runs");
        let path = scratch.join("store.db");
        let store = fixture(&path);
        store.with_conn(|c|{
            seed(c,1);
            seed_attempts(c);
            c.execute("UPDATE manager_task SET started_at=?1 WHERE background_task_id='task-0000'",[SINCE+100])?;
            let runs=(0..425).map(|i|format!("run-{i:04}")).collect::<Vec<_>>();
            let raw=serde_json::json!({"session_executions":[{"raw_session":"retired","run_ids":runs}],"mason_run_anchors":{"run-0000":SINCE+23},"run_sends":{"run-0001":{"send_id":"own-send"}},"mason_send_anchors":{"own-send":SINCE+24}}).to_string();
            c.execute("UPDATE manager_task SET substrate_run_json=?1 WHERE background_task_id='task-0000'",[raw])?;
            Ok(())
        }).unwrap();
        let mut store = store;
        for _ in 0..100 {
            let batch = store.attribution_backfill_batch(SINCE + 1000).unwrap();
            assert!(batch.inserted <= 200);
            if batch.completed {
                break;
            }
            drop(store);
            store = fixture(&path);
        }
        assert!(
            store
                .attribution_backfill_batch(SINCE + 2000)
                .unwrap()
                .completed
        );
        let facts = store.attribution_read(0, 1000).unwrap().facts;
        assert_eq!(facts.len(), 434); // six sessions and 428 runs
        assert!(facts[..6]
            .iter()
            .all(|f| matches!(f.subject, Subject::Session { .. })));
        assert!(facts[6..]
            .iter()
            .all(|f| matches!(f.subject, Subject::Run { .. })));
        let retired = session_subject("broca", "broca", "alfonso:retired");
        let effective = |id: &str| {
            facts
                .iter()
                .find(|f| {
                    f.subject
                        == Subject::Run {
                            harness: "broca".into(),
                            run_id: id.into(),
                        }
                })
                .unwrap()
                .effective_from_ms
        };
        assert_eq!(effective("attempt-run-0"), SINCE + 10);
        assert_eq!(effective("run-0000"), SINCE + 23);
        assert_eq!(effective("run-0001"), SINCE + 24);
        assert_eq!(effective("run-0002"), SINCE);
        assert_eq!(
            facts
                .iter()
                .filter(|f| f.parent.as_ref() == Some(&retired))
                .count(),
            425
        );
    }
}
