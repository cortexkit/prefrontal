use crate::inbox::{
    insert_core_notice_tx, CoreNotice, CoreNoticeOutcome, InboxCurrentness, InboxTarget,
};
use crate::{owned_execution_stall::Movement, AlfonsoCoreStore, CoreStoreError};
use cortexkit_role_agent_inbox::post::Attention;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Display facts captured from transcript and status reads already performed for sidekick sessions.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidekickSessionProgress {
    /// Unknown if the transcript read did not cover the whole session.
    pub steps_finished: Option<usize>,
    pub last_tool: Option<String>,
    pub last_tool_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_movement: Option<Movement>,
    /// Last content in the current attempt, or its start before any content arrives.
    pub silent_since_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause: Option<SidekickPause>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_retry_reroute: Option<SidekickReroute>,
}
prefrontal_core::held_bytes!(serialized: SidekickSessionProgress);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidekickReroute {
    pub from: String,
    pub to: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidekickPause {
    pub reason: String,
    pub awaits: Option<Value>,
}

impl SidekickPause {
    fn is_spend_limit(&self) -> bool {
        self.reason == "spend_limit"
    }
}

#[derive(Serialize, Deserialize)]
struct StoredProgress {
    #[serde(flatten)]
    progress: SidekickSessionProgress,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    spend_pause_notice_id: Option<String>,
}

pub const SPEND_PAUSE_INBOX_FAMILY: &str = "sidekick_spend_pause";

pub(crate) fn movement_order(movement: &Movement) -> (i64, u8) {
    let precision = match movement.kind.as_str() {
        "tool_result" => 3,
        "tool_call" => 2,
        "runner_progress" => 1,
        _ => 0,
    };
    (movement.at_ms, precision)
}

/// Who asked a sidekick and its first question line, for the owning head.
/// `asker` is the asking worker's bg_ id, `head` when the head asked itself,
/// or empty when the asking worker can no longer be found.
pub fn describe_sidekick_request(asker: &str, question: Option<&str>) -> String {
    let who = match asker {
        "head" => "You asked it".to_owned(),
        "" => "A worker asked it".to_owned(),
        worker => format!("Worker {worker} asked it"),
    };
    match question.map(str::trim).filter(|q| !q.is_empty()) {
        Some(question) => format!("{who}: \"{}\".", quoted(question)),
        None => format!("{who}."),
    }
}

/// One sentence per paused task, from the records `sidekick_pauses` returns.
/// The runner's reason code stays in the text so it can be searched for.
pub fn describe_sidekick_pauses(pauses: &[Value]) -> String {
    pauses
        .iter()
        .map(|pause| {
            let task = pause["task"].as_u64().unwrap_or(1);
            let model = pause["model"].as_str().unwrap_or("its model");
            let reason = pause["reason"].as_str().unwrap_or("unknown");
            let waiting = match reason {
                "concurrency_full" => {
                    format!("Task {task} waits for a free run slot on {model} (concurrency_full)")
                }
                reason => format!("Task {task} is paused on {model} ({reason})"),
            };
            let next = pause["awaits"]["next_ms"]
                .as_i64()
                .and_then(chrono::DateTime::from_timestamp_millis)
                .map(|at| format!("; the runner checks again at {}", at.format("%H:%M:%S UTC")))
                .unwrap_or_default();
            format!("{waiting}{next}.")
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Agent-written text inside a notice: one short line that cannot close the
/// quotes or markup around it.
pub(crate) fn quoted(text: &str) -> String {
    let line = text.lines().next().unwrap_or_default();
    let mut out: String = line
        .chars()
        .take(160)
        .map(|c| match c {
            '"' | '`' => '\'',
            '<' => '\u{2039}',
            '>' => '\u{203A}',
            c => c,
        })
        .collect();
    if line.chars().count() > 160 {
        out.push('…');
    }
    out
}

const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(5);

/// A new runner attempt starts a new silence clock even within the same session.
#[derive(Clone, PartialEq, Eq)]
pub struct SidekickProgressAttempt {
    pub run_id: Option<String>,
    pub step_id: u64,
    pub attempt: u64,
    pub started_at_ms: i64,
}
prefrontal_core::held_bytes!(SidekickProgressAttempt { run_id });

#[derive(Clone)]
struct Checkpoint {
    attempt: SidekickProgressAttempt,
    at: Instant,
    persisted: SidekickSessionProgress,
    latest: SidekickSessionProgress,
}
prefrontal_core::held_bytes!(Checkpoint {
    attempt,
    persisted,
    latest
});

impl Checkpoint {
    fn defer(&self, progress: &SidekickSessionProgress, now: Instant) -> bool {
        let (Some(latest), Some(persisted), Some(next)) = (
            self.latest.silent_since_ms,
            self.persisted.silent_since_ms,
            progress.silent_since_ms,
        ) else {
            return false;
        };
        next >= latest
            && next.saturating_sub(persisted) < CHECKPOINT_INTERVAL.as_millis() as i64
            && now.saturating_duration_since(self.at) < CHECKPOINT_INTERVAL
            && self.latest.steps_finished == progress.steps_finished
            && self.latest.last_tool == progress.last_tool
            && self.latest.last_tool_at_ms == progress.last_tool_at_ms
            && (self.latest.last_movement == progress.last_movement
                || matches!((&self.latest.last_movement, &progress.last_movement),
                    (Some(old), Some(new)) if old.kind == "runner_progress"
                        && new.kind == old.kind && new.at_ms >= old.at_ms))
    }
}

#[derive(Default)]
pub(crate) struct SidekickProgressCheckpoints(Mutex<HashMap<String, HashMap<String, Checkpoint>>>);

impl SidekickProgressCheckpoints {
    pub(crate) fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("store.sidekick_progress", &self.0);
    }
}

impl SidekickProgressCheckpoints {
    fn remove(&self, request: &str, session: &str) {
        let mut requests = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(sessions) = requests.get_mut(request) {
            sessions.remove(session);
            if sessions.is_empty() {
                requests.remove(request);
            }
        }
    }
}

#[cfg(test)]
#[path = "sidekick_progress/storage_tests.rs"]
mod storage_tests;

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn fixture() -> AlfonsoCoreStore {
        let dir = crate::ScratchDir::new("sidekick-progress-noop");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "sidekick-progress-noop",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(dir);
        store.with_conn(|c| c.execute_batch(
            "INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms) VALUES('request','agent','title','running',1);
             INSERT INTO agent_sidekick_task_session(request_id,session_id,task_position,model_json,session_order) VALUES('request','session',1,'{}',1);"
        )).unwrap();
        store
    }

    pub(super) fn active_attempt() -> SidekickProgressAttempt {
        SidekickProgressAttempt {
            run_id: Some("run".into()),
            step_id: 1,
            attempt: 1,
            started_at_ms: 1_000,
        }
    }

    fn persisted(store: &AlfonsoCoreStore) -> SidekickSessionProgress {
        let raw: String = store.with_read(|c| c.query_row(
            "SELECT progress_json FROM agent_sidekick_session_progress WHERE request_id='request' AND session_id='session'",
            [], |row| row.get(0),
        )).unwrap();
        serde_json::from_str(&raw).unwrap()
    }

    #[test]
    fn sidekick_progress_writer_hold_during_content_stream() {
        use prefrontal_core::write_ledger::with_store_label;

        let store = fixture();
        let mut progress = SidekickSessionProgress {
            steps_finished: Some(1),
            last_tool: Some("read".into()),
            last_tool_at_ms: Some(100),
            last_movement: Some(Movement {
                at_ms: 1_000,
                kind: "runner_progress".into(),
            }),
            silent_since_ms: Some(1_000),
            ..Default::default()
        };
        let before = store.writer_access_call_count();
        let start = Instant::now();
        const POLLS: i64 = 90;
        with_store_label("consult_recovery", || {
            for tick in 0..POLLS {
                let at = 1_000 + tick * 100;
                progress.silent_since_ms = Some(at);
                progress.last_movement.as_mut().unwrap().at_ms = at;
                store
                    .save_sidekick_session_progress_at(
                        "request",
                        "session",
                        &progress,
                        Some(active_attempt()),
                        start + Duration::from_millis((tick * 100) as u64),
                    )
                    .unwrap();
                assert_eq!(
                    store.sidekick_progress_sessions("request").unwrap().1[0]
                        .progress
                        .as_ref(),
                    Some(&progress)
                );
            }
        });
        let writes = store.writer_access_call_count() - before;
        assert_eq!(writes, 2, "initial checkpoint and one after five seconds");
        assert_eq!(persisted(&store).silent_since_ms, Some(6_000));
        let hold = store
            .access_timing
            .totals_for_probe()
            .into_iter()
            .find(|(label, _, _, _)| label == "consult_recovery:persist_sidekick_session_progress")
            .unwrap()
            .2;
        println!("sidekick content stream: calls={POLLS} writer_entries={writes} writer_hold_total_us={}", hold.as_micros());
    }

    #[test]
    fn sidekick_checkpoint_preserves_structural_changes_and_session_end() {
        let store = fixture();
        let start = Instant::now();
        let mut attempt = active_attempt();
        let mut progress = SidekickSessionProgress {
            steps_finished: Some(1),
            silent_since_ms: Some(1_000),
            ..Default::default()
        };
        let record =
            |progress: &SidekickSessionProgress, attempt: &SidekickProgressAttempt, elapsed| {
                store
                    .save_sidekick_session_progress_at(
                        "request",
                        "session",
                        progress,
                        Some(attempt.clone()),
                        start + Duration::from_millis(elapsed),
                    )
                    .unwrap();
            };
        record(&progress, &attempt, 0);
        progress.silent_since_ms = Some(1_100);
        record(&progress, &attempt, 100);
        assert_eq!(persisted(&store).silent_since_ms, Some(1_000));

        progress.last_tool = Some("read".into());
        record(&progress, &attempt, 200);
        assert_eq!(persisted(&store), progress);
        attempt.attempt += 1;
        progress.silent_since_ms = Some(1_300);
        record(&progress, &attempt, 300);
        assert_eq!(persisted(&store), progress);
        progress.silent_since_ms = Some(15_000);
        record(&progress, &attempt, 400);
        assert_eq!(
            persisted(&store),
            progress,
            "content after a long silence is not covered by the last checkpoint"
        );

        progress.silent_since_ms = Some(15_100);
        record(&progress, &attempt, 500);
        assert_eq!(persisted(&store).silent_since_ms, Some(15_000));
        store
            .flush_sidekick_session_progress("request", "session")
            .unwrap();
        assert_eq!(
            persisted(&store),
            progress,
            "suspension keeps the latest observation"
        );

        record(&progress, &attempt, 600);
        progress.silent_since_ms = Some(15_200);
        record(&progress, &attempt, 700);
        store
            .clear_sidekick_session_step("request", "session")
            .unwrap();
        progress.silent_since_ms = None;
        assert_eq!(persisted(&store), progress);
        assert_eq!(
            store.sidekick_progress_sessions("request").unwrap().1[0].progress,
            Some(progress)
        );
    }

    #[test]
    fn unchanged_sidekick_progress_never_enters_the_writer() {
        let store = fixture();
        let progress = SidekickSessionProgress {
            steps_finished: Some(1),
            ..Default::default()
        };
        store
            .save_sidekick_session_progress("request", "session", &progress, None)
            .unwrap();
        let writers = store.writer_access_call_count();
        store
            .save_sidekick_session_progress("request", "session", &progress, None)
            .unwrap();
        store
            .save_sidekick_session_progress("missing", "session", &progress, None)
            .unwrap();
        assert_eq!(store.writer_access_call_count(), writers);
    }
}

pub struct SidekickProgressSession {
    pub task_position: u32,
    pub lane: Option<&'static str>,
    pub identity: SidekickSessionIdentity,
    pub progress: Option<SidekickSessionProgress>,
    /// None means no valid receipt; false means the task completed without answering.
    pub answered: Option<bool>,
    pub kept_answer: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct SidekickSessionIdentity {
    pub session_id: String,
    route: Option<String>,
    runner: Option<SidekickRunner>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SidekickRunner {
    module: Option<String>,
    harness: Option<String>,
}

impl SidekickSessionIdentity {
    pub(crate) fn new(session_id: String, raw: &str) -> Self {
        let model = serde_json::from_str::<Value>(raw).unwrap_or_default();
        Self {
            session_id,
            route: model["routeKey"].as_str().map(str::to_owned),
            runner: serde_json::from_value(model["runner"].clone()).ok(),
        }
    }
}

pub fn describe_sidekick_sessions(sessions: &Value) -> String {
    sessions
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|session| {
            let id = session["session_id"].as_str()?;
            let route = session["route"].as_str().unwrap_or("?");
            let module = session["runner"]["module"].as_str().unwrap_or("?");
            let harness = session["runner"]["harness"].as_str().unwrap_or("?");
            Some(format!(
                "It ran as session {id} on {route}, runner {module} ({harness})."
            ))
        })
        .collect::<Vec<_>>()
        .join(" ")
}

const PROGRESS_LOOKUP: &str = "SELECT CASE WHEN p.request_id IS NULL THEN s.progress_json ELSE p.progress_json END
    FROM agent_sidekick_task_session s LEFT JOIN agent_sidekick_session_progress p USING (request_id, session_id)
    WHERE s.request_id=?1 AND s.session_id=?2";

pub(crate) fn put_progress_json(
    conn: &Connection,
    request: &str,
    session: &str,
    json: Option<&str>,
) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT INTO agent_sidekick_session_progress(request_id, session_id, progress_json)
         VALUES (?1, ?2, ?3) ON CONFLICT(request_id, session_id) DO UPDATE
         SET progress_json=excluded.progress_json WHERE progress_json IS NOT excluded.progress_json",
    )?
    .execute(params![request, session, json])?;
    Ok(())
}

// Review groups can pause independently, but the caller has one task to wait on.
const LIVE_TASK_PAUSES: &str = "WITH sessions AS (
         SELECT s.session_id, CASE WHEN p.request_id IS NULL THEN s.progress_json ELSE p.progress_json END AS progress_json
         FROM agent_sidekick_task_session s
         LEFT JOIN agent_sidekick_session_progress p USING (request_id, session_id)
         WHERE s.request_id=?1 AND s.task_position=?2
           AND EXISTS (SELECT 1 FROM awaited_work w JOIN agent_sidekick_work a ON a.request_id=w.work_key
                       WHERE w.module_id='prefrontal' AND w.work_key=?1 AND w.state='open' AND a.status='running')
           AND NOT EXISTS (SELECT 1 FROM agent_sidekick_session_outcome o
                           JOIN agent_sidekick_task_session t USING (request_id, session_id)
                           WHERE t.request_id=?1 AND t.task_position=?2)
     ) SELECT session_id, progress_json FROM sessions WHERE json_extract(progress_json,'$.pause.reason')='spend_limit'";

fn live_task_pauses(
    conn: &Connection,
    request: &str,
    task: u32,
) -> rusqlite::Result<Vec<(String, StoredProgress)>> {
    conn.prepare_cached(LIVE_TASK_PAUSES)?
        .query_map(params![request, task], |row| {
            let raw: String = row.get(1)?;
            let progress = serde_json::from_str::<StoredProgress>(&raw).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    1,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })?;
            Ok((row.get(0)?, progress))
        })?
        .collect()
}

pub(crate) fn spend_pause_notice_current(
    conn: &Connection,
    request: &str,
    task: u32,
    episode: &str,
) -> rusqlite::Result<bool> {
    Ok(conn
        .prepare_cached(&format!(
        "{LIVE_TASK_PAUSES} AND json_extract(progress_json,'$.spend_pause_notice_id')=?3 LIMIT 1"
    ))?
        .exists(params![request, task, episode])?)
}

fn post_spend_pause_if_due(
    tx: &Transaction<'_>,
    request: &str,
    session: &str,
) -> rusqlite::Result<()> {
    let Some((task, title, route, kind, owner)) = tx.prepare_cached(
        "SELECT s.task_position, a.title, json_extract(s.model_json,'$.routeKey'), w.owner_kind, w.owner_id
         FROM agent_sidekick_task_session s JOIN agent_sidekick_work a USING (request_id)
         JOIN awaited_work w ON w.work_key=s.request_id AND w.module_id='prefrontal'
         WHERE s.request_id=?1 AND s.session_id=?2 AND w.state='open' AND a.status='running'",
    )?.query_row(params![request, session], |row| {
        Ok((row.get::<_, u32>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?,
            row.get::<_, String>(3)?, row.get::<_, String>(4)?))
    }).optional()? else {
        return Ok(());
    };
    let pauses = live_task_pauses(tx, request, task)?;
    let Some(pause) = pauses
        .iter()
        .find(|(id, _)| id == session)
        .and_then(|(_, stored)| stored.progress.pause.as_ref())
    else {
        return Ok(());
    };
    let notice_id = if let Some(id) = pauses
        .iter()
        .find_map(|(_, stored)| stored.spend_pause_notice_id.clone())
    {
        id
    } else {
        let target = match kind.as_str() {
            "head" => crate::awaited_work::delivery::head_target(tx, &owner)?,
            "worker" => Some(InboxTarget::Worker(owner)),
            _ => None,
        };
        let Some(target) = target else { return Ok(()) };
        let now = crate::now_ms();
        let since_ms = pause
            .awaits
            .as_ref()
            .and_then(|wait| wait["since_ms"].as_i64());
        let at_ms = since_ms.unwrap_or(now);
        let time = chrono::DateTime::from_timestamp_millis(at_ms)
            .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
            .unwrap_or_else(|| "just now".to_owned());
        let id = crate::mint_id(tx, SPEND_PAUSE_INBOX_FAMILY)?;
        let handle = json!(request);
        let cancel = format!(
            "If you no longer need its answer, cancel it with work(action=\"cancel\", id={handle})."
        );
        let notice = CoreNotice {
            family: SPEND_PAUSE_INBOX_FAMILY,
            idempotency_key: id.clone(),
            text: format!(
                "Your sidekick {handle} ({}) is paused: task {task} on {} hit a spend limit at {time}. \
                 An approval card may be waiting for the person. The task continues by itself if the \
                 person approves or when the limit resets.\n{cancel}",
                json!(title), json!(route),
            ),
            read_more: cancel,
            source: json!({"currentness": InboxCurrentness::SidekickSpendPause {
                request_id: request.into(), task, episode: id.clone(),
            }, "title": title, "route": route, "since_ms": since_ms}),
            template: None,
            slots: Default::default(),
            replace_key: None,
            attention: Attention::Wake,
        };
        if !matches!(
            insert_core_notice_tx(tx, &target, &notice, now)?,
            CoreNoticeOutcome::Inserted { .. }
        ) {
            return Ok(());
        }
        id
    };
    // Each paused group retains the notice ID until it resumes or closes, so a
    // group that resumes cannot clear the task's notice while another is paused.
    for (session, mut stored) in pauses {
        if stored.spend_pause_notice_id.is_none() {
            stored.spend_pause_notice_id = Some(notice_id.clone());
            let json = serde_json::to_string(&stored).expect("sidekick progress serializes");
            put_progress_json(tx, request, &session, Some(&json))?;
        }
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// The Broca session serializes its progress writes and flushes or clears its checkpoint on drop.
    pub fn save_sidekick_session_progress(
        &self,
        request: &str,
        session: &str,
        progress: &SidekickSessionProgress,
        attempt: Option<SidekickProgressAttempt>,
    ) -> Result<(), CoreStoreError> {
        self.save_sidekick_session_progress_at(request, session, progress, attempt, Instant::now())
    }

    fn save_sidekick_session_progress_at(
        &self,
        request: &str,
        session: &str,
        progress: &SidekickSessionProgress,
        attempt: Option<SidekickProgressAttempt>,
        now: Instant,
    ) -> Result<(), CoreStoreError> {
        let checkpoints = &self.sidekick_progress_checkpoints;
        if let Some(attempt) = &attempt {
            let mut requests = checkpoints.0.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(checkpoint) = requests
                .get_mut(request)
                .and_then(|sessions| sessions.get_mut(session))
            {
                if &checkpoint.attempt == attempt && checkpoint.defer(progress, now) {
                    checkpoint.latest.clone_from(progress);
                    return Ok(());
                }
            }
        }
        let persisted = self.persist_sidekick_session_progress(request, session, progress, None)?;
        if let (Some(attempt), Some(persisted)) = (attempt, persisted) {
            checkpoints
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(request.into())
                .or_default()
                .insert(
                    session.into(),
                    Checkpoint {
                        attempt,
                        at: now,
                        latest: persisted.clone(),
                        persisted,
                    },
                );
        } else {
            checkpoints.remove(request, session);
        }
        Ok(())
    }

    fn persist_sidekick_session_progress(
        &self,
        request: &str,
        session: &str,
        progress: &SidekickSessionProgress,
        base: Option<&SidekickSessionProgress>,
    ) -> Result<Option<SidekickSessionProgress>, CoreStoreError> {
        let base =
            base.map(|base| serde_json::to_string(base).expect("sidekick progress serializes"));
        let change = |conn: &Connection| {
            conn.prepare_cached(PROGRESS_LOOKUP)?
                .query_row(params![request, session], |row| {
                    let current: Option<String> = row.get(0)?;
                    let mut next = progress.clone();
                    let old = current
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<StoredProgress>(raw).ok());
                    // A partial transcript can omit the last event we already saw.
                    if let Some(old) = old
                        .as_ref()
                        .and_then(|stored| stored.progress.last_movement.as_ref())
                        .filter(|old| {
                            next.last_movement
                                .as_ref()
                                .is_none_or(|new| movement_order(old) > movement_order(new))
                        })
                    {
                        next.last_movement = Some(old.clone());
                    }
                    let spend_paused = next
                        .pause
                        .as_ref()
                        .is_some_and(SidekickPause::is_spend_limit);
                    let stored = StoredProgress {
                        progress: next,
                        spend_pause_notice_id: old
                            .and_then(|stored| stored.spend_pause_notice_id)
                            .filter(|_| spend_paused),
                    };
                    let latest = base.is_none() || current == base;
                    let check_notice =
                        latest && spend_paused && stored.spend_pause_notice_id.is_none();
                    let json =
                        serde_json::to_string(&stored).expect("sidekick progress serializes");
                    let write = current.as_deref() != Some(&json) && latest;
                    Ok((stored.progress, write.then_some(json), check_notice))
                })
                .optional()
        };
        match self.with_read(change)? {
            None => Ok(None),
            Some((next, None, false)) => Ok(Some(next)),
            Some(_) => self.with_conn(|conn| {
                let tx = rusqlite::Transaction::new_unchecked(
                    conn,
                    rusqlite::TransactionBehavior::Immediate,
                )?;
                let change = change(&tx)?;
                if let Some((_, Some(json), _)) = &change {
                    put_progress_json(&tx, request, session, Some(json))?;
                    // A late observation on a compacted lane needs another retention pass.
                    // Ordinary checkpoints never write the journal row.
                    tx.execute(
                        "UPDATE agent_sidekick_task_session SET journal_retention=1
                         WHERE request_id=?1 AND session_id=?2 AND journal_retention=2",
                        params![request, session],
                    )?;
                }
                if matches!(change, Some((_, _, true))) {
                    post_spend_pause_if_due(&tx, request, session)?;
                }
                tx.commit()?;
                Ok(change.map(|(next, _, _)| next))
            }),
        }
    }

    pub fn flush_sidekick_session_progress(
        &self,
        request: &str,
        session: &str,
    ) -> Result<(), CoreStoreError> {
        let checkpoints = &self.sidekick_progress_checkpoints;
        let pending = checkpoints
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(request)
            .and_then(|sessions| sessions.get(session))
            .filter(|checkpoint| checkpoint.latest != checkpoint.persisted)
            .cloned();
        let result = pending.as_ref().map_or(Ok(()), |checkpoint| {
            // Compaction can replace the durable base before the lane flushes.
            self.persist_sidekick_session_progress(
                request,
                session,
                &checkpoint.latest,
                Some(&checkpoint.persisted),
            )
            .map(|_| ())
        });
        checkpoints.remove(request, session);
        result
    }

    pub fn clear_sidekick_session_step(
        &self,
        request: &str,
        session: &str,
    ) -> Result<(), CoreStoreError> {
        let result = self.with_conn(|conn| {
            conn.execute(
                "WITH current(progress_json) AS (
                     SELECT CASE WHEN p.request_id IS NULL THEN s.progress_json ELSE p.progress_json END
                     FROM agent_sidekick_task_session s LEFT JOIN agent_sidekick_session_progress p USING (request_id, session_id)
                     WHERE s.request_id=?1 AND s.session_id=?2
                 )
                 INSERT INTO agent_sidekick_session_progress(request_id, session_id, progress_json)
                 SELECT ?1, ?2, json_remove(json_set(progress_json,'$.silent_since_ms',NULL),'$.pause','$.spend_pause_notice_id')
                 FROM current WHERE json_extract(progress_json,'$.silent_since_ms') IS NOT NULL
                    OR json_extract(progress_json,'$.pause') IS NOT NULL
                 ON CONFLICT(request_id, session_id) DO UPDATE SET progress_json=excluded.progress_json",
                params![request, session],
            )?;
            Ok(())
        });
        self.sidekick_progress_checkpoints.remove(request, session);
        result
    }

    pub fn sidekick_pauses(&self, request: &str) -> Result<Vec<Value>, CoreStoreError> {
        self.with_read(|conn| sidekick_pauses(conn, request))
    }

    pub fn sidekick_progress_sessions(
        &self,
        request: &str,
    ) -> Result<(usize, Vec<SidekickProgressSession>), CoreStoreError> {
        self.read_sidekick_progress_sessions(request, false)
    }

    /// A running or cancelled request can show the text of the tasks that are done.
    pub fn sidekick_progress_sessions_with_answers(
        &self,
        request: &str,
    ) -> Result<(usize, Vec<SidekickProgressSession>), CoreStoreError> {
        self.read_sidekick_progress_sessions(request, true)
    }

    fn read_sidekick_progress_sessions(
        &self,
        request: &str,
        include_answers: bool,
    ) -> Result<(usize, Vec<SidekickProgressSession>), CoreStoreError> {
        // Read the overlay first. Use it only while the durable row is still at
        // its base checkpoint, so it cannot hide a concurrent write or clear.
        let checkpoints = self
            .sidekick_progress_checkpoints
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(request)
            .cloned();
        self.with_read(|conn| {
            let raw: Option<String> = conn.query_row(
                "SELECT COALESCE((SELECT request FROM agent_sidekick_work WHERE request_id=?1),(SELECT request_json FROM awaited_work WHERE module_id='prefrontal' AND work_key=?1))",
                [request], |row| row.get(0),
            ).optional()?.flatten();
            let raw = raw.and_then(|raw| serde_json::from_str::<Value>(&raw).ok());
            let tasks = raw.as_ref().and_then(|value| value.get("tasks").unwrap_or(value).as_array());
            let count = tasks.map_or(0, Vec::len);
             let mut answers = HashMap::new();
             if include_answers {
                 let mut statement = conn.prepare(
                     "SELECT o.session_id, s.answer_json
                      FROM agent_sidekick_session_outcome o
                      JOIN agent_sidekick_task_session s USING (request_id, session_id)
                      WHERE o.request_id=?1 AND o.answered=1",
                 )?;
                 let mut rows = statement.query([request])?;
                 while let Some(row) = rows.next()? {
                     let raw: String = row.get(1)?;
                     if let Ok(mut receipt) = serde_json::from_str::<Value>(&raw) {
                         if let Some(Value::String(text)) = receipt.get_mut("text").map(Value::take) {
                             answers.insert(row.get::<_, String>(0)?, text);
                         }
                     }
                 }
             }
             let sessions = conn.prepare(
                  "SELECT s.task_position, CASE WHEN p.request_id IS NULL THEN s.progress_json ELSE p.progress_json END,
                          o.answered, s.session_id, s.model_json
                  FROM agent_sidekick_task_session s
                  LEFT JOIN agent_sidekick_session_progress p USING (request_id, session_id)
                  LEFT JOIN agent_sidekick_session_outcome o USING (request_id, session_id)
                  WHERE s.request_id=?1 ORDER BY s.task_position,s.session_order",
            )?.query_map([request], |row| {
                 let raw: Option<String> = row.get(1)?;
                 let mut progress = raw.and_then(|raw| serde_json::from_str(&raw).ok());
                 let session: String = row.get(3)?;
                 if let Some(checkpoints) = &checkpoints {
                     if let Some(checkpoint) = checkpoints.get(&session) {
                        if progress.as_ref() == Some(&checkpoint.persisted) {
                            progress = Some(checkpoint.latest.clone());
                        }
                    }
                 }
                 let task_position: u32 = row.get(0)?;
                 let lane = tasks.and_then(|tasks| tasks.get((task_position as usize).saturating_sub(1)))
                     .and_then(crate::awaited_work::sidekick::task_lane);
                  Ok(SidekickProgressSession {
                      task_position,
                      lane,
                      kept_answer: answers.remove(&session),
                      identity: SidekickSessionIdentity::new(session, &row.get::<_, String>(4)?),
                     progress,
                     answered: row.get(2)?,
                })
            })?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((count, sessions))
        })
    }
}

pub(crate) fn sidekick_pauses(conn: &Connection, request: &str) -> rusqlite::Result<Vec<Value>> {
    let mut statement = conn.prepare_cached(
        "WITH pauses AS (
             SELECT s.task_position, s.session_order, s.model_json,
                    json_extract(CASE WHEN p.request_id IS NULL THEN s.progress_json ELSE p.progress_json END,'$.pause') AS pause
             FROM agent_sidekick_task_session s
             LEFT JOIN agent_sidekick_session_progress p USING (request_id, session_id)
             LEFT JOIN agent_sidekick_session_outcome o USING (request_id, session_id)
             WHERE s.request_id=?1 AND o.request_id IS NULL
         )
         SELECT task_position, model_json, pause FROM pauses WHERE pause IS NOT NULL
         ORDER BY task_position,session_order",
    )?;
    let pauses = statement
        .query_map([request], |row| {
            let task = row.get::<_, u32>(0)?;
            let model = serde_json::from_str::<Value>(&row.get::<_, String>(1)?).ok();
            let pause = serde_json::from_str::<SidekickPause>(&row.get::<_, String>(2)?).ok();
            Ok(pause.map(|pause| {
                json!({"task": task, "model": model.as_ref().and_then(|model| model["routeKey"].as_str()),
                    "reason": pause.reason, "awaits": pause.awaits})
            }))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(pauses.into_iter().flatten().collect())
}
