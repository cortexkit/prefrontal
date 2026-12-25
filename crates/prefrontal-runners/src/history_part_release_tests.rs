//! Deleting a chat that ran in three sessions, against runners that keep the
//! rules of the runner contract: a left session goes only when no part holds a
//! message of it, and a part only when all its sessions were left and no chat
//! of its own runner names it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use cortexkit_role_llm_runner::session_retention::ReleaseState;
use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core_store::agent_identity_replica::{
    IdentityAgent, IdentityEntry, IdentityPage, IdentitySnapshot,
};
use prefrontal_core_store::agent_registry::{AgentResidence, ResidenceHarness, ResidenceState};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
use prefrontal_test_support::ScratchDir;
use serde_json::json;

use super::*;
use crate::runner_session_release::{run_placed_release_pass, CleanupOutcome, ReleaseTarget};

const AGENT: &str = "agent_0000000000000001";
const OTHER: &str = "agent_0000000000000002";
const THALAMUS: &str = "thalamus-harness";
const MINUTE: i64 = 60_000;

#[derive(Clone, Copy, PartialEq)]
enum Stop {
    /// The process ends before the call reaches the runner.
    Before,
    /// The runner did it, and the process ends before core wrote it down.
    After,
}

#[derive(Default)]
struct Runners {
    /// Session to its runner and whether the chat left it.
    sessions: BTreeMap<String, (String, bool)>,
    /// Part to the sessions whose messages it holds. Every part here is in the
    /// store of `THALAMUS`.
    parts: BTreeMap<String, Vec<String>>,
    down: BTreeSet<String>,
    /// Refuse a session the runner doesn't know, instead of answering `absent`.
    refuses_unknown: bool,
    calls: Vec<String>,
    keys: BTreeMap<String, BTreeSet<String>>,
    stop: Option<(usize, Stop)>,
}

fn refused(code: &str) -> LlmRunnerConsumerError {
    LlmRunnerConsumerError::Module {
        method: "release".into(),
        code: code.into(),
        message: "refused".into(),
        detail: None,
    }
}

impl Runners {
    fn stops(&self, at: Stop) -> bool {
        self.stop == Some((self.calls.len(), at))
    }

    fn release_session(
        &mut self,
        module: &str,
        session: &str,
    ) -> Result<ReleaseState, LlmRunnerConsumerError> {
        let Some((owner, left)) = self.sessions.get(session) else {
            return if self.refuses_unknown {
                Err(refused("unknown_session"))
            } else {
                Ok(ReleaseState::absent())
            };
        };
        assert_eq!(owner, module, "{session} was asked of another runner");
        if *left
            && self
                .parts
                .values()
                .any(|sessions| sessions.iter().any(|s| s == session))
        {
            return Err(refused(SEALED_PART_IN_USE));
        }
        self.sessions.remove(session);
        Ok(ReleaseState::deleted())
    }

    fn release_part(&mut self, row: &HistoryPartRelease) -> Result<bool, LlmRunnerConsumerError> {
        let name = &row.part.locator;
        self.keys
            .entry(name.clone())
            .or_default()
            .insert(row.request_key.clone());
        let Some(sessions) = self.parts.get(name).cloned() else {
            return Ok(false);
        };
        // The chat's running session is the only one that names its parts.
        if self.sessions.iter().any(|(session, (module, left))| {
            !left && module == THALAMUS && session.starts_with("ses_c")
        }) {
            return Err(refused(SEALED_PART_IN_USE));
        }
        for session in &sessions {
            assert!(self.sessions.get(session).is_none_or(|(_, left)| *left));
            self.sessions.remove(session);
        }
        self.parts.remove(name);
        Ok(true)
    }
}

struct World {
    scratch: ScratchDir,
    store: Option<Arc<AlfonsoCoreStore>>,
    runners: Arc<Mutex<Runners>>,
}

fn open(scratch: &ScratchDir) -> Arc<AlfonsoCoreStore> {
    Arc::new(
        open_migrated_for_tests(&dev_descriptor(
            "history-part-release",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    )
}

fn identity(id: &str, name: &str) -> IdentityAgent {
    serde_json::from_value(json!({
        "agent_id": id, "name": name, "tag": name.to_lowercase(), "role": "head",
        "project_id": format!("project-{name}"), "workspace_id": null, "labels": [], "avatar": null,
        "github_identity": null, "status": "live", "merged_into": null,
        "supervisor_agent_id": null, "request_key": null, "name_version": 1,
        "name_normalization_version": 1, "created_at_ms": 1, "updated_at_ms": 1,
        "terminal_at_ms": null, "agent_generation": 1,
    }))
    .unwrap()
}

fn part(name: &str, first: u64) -> serde_json::Value {
    json!({
        "store": THALAMUS, "locator": name, "incarnation": "one", "position": "end",
        "first": first, "tag_before": first - 1,
        "through": {"ordinal": first + 9, "mid": format!("m{}", first + 9), "tag_checkpoint": first + 9},
    })
}

fn switched(
    store: &AlfonsoCoreStore,
    agent: &str,
    epoch: i64,
    from: (&str, &str),
    parts: &[serde_json::Value],
) {
    let source = json!({
        "agent_id": agent, "harness": from.0, "native_session": from.1,
        "runner_module": if from.0 == "broca" { "broca" } else { THALAMUS },
        "project_root": "/project", "model": null, "plan": null, "plan_identity": "",
        "host_started_at_ms": null, "adopted_at_ms": 1,
    });
    let sealed =
        json!({"parts": parts, "fits": true, "through": {"mid": "new", "source_entry": 99}});
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,
                    target_harness,target_model_json,phase,state,history,sealed_json)
                 VALUES(?1||?3,?1,?2,?3,'claude-code','{}','committed','done','sealed',?4)",
                rusqlite::params![agent, source.to_string(), epoch, sealed.to_string()],
            )
        })
        .unwrap();
}

impl World {
    /// `AGENT` ran in ses_a, then ses_b, and lives in ses_c. Two parts were
    /// sealed before it left ses_a, and nothing in ses_b. `OTHER` has a chat of
    /// its own with the same history. `AGENT` was just retired.
    fn new() -> Self {
        Self::living_at(THALAMUS)
    }

    fn living_at(current: &str) -> Self {
        let harness = if current == "broca" {
            ResidenceHarness::Broca
        } else {
            ResidenceHarness::ClaudeCode
        };
        let scratch = ScratchDir::new("history-part-release");
        let store = open(&scratch);
        store.ensure_local_machine_binding().unwrap();
        store
            .with_board_write_for_test(|c| {
                c.execute_batch(
                    "DELETE FROM agent_identity_replica_claim; DELETE FROM agent_identity_replica_agent;
                     UPDATE agent_identity_replica_state SET incarnation=NULL, applied_generation=NULL,
                        observed_generation=NULL WHERE singleton=1;
                     UPDATE agent_identity_cutover SET state='awaiting_import' WHERE singleton=1;",
                )
            })
            .unwrap();
        let mut row = identity(AGENT, "First");
        let incarnation = "0123456789abcdef".to_owned();
        let epoch = store.begin_agent_identity_sync("test").unwrap();
        store
            .replace_agent_identity_snapshot(
                &IdentitySnapshot {
                    incarnation: incarnation.clone(),
                    generation: 1,
                    agents: vec![row.clone(), identity(OTHER, "Second")],
                    claims: vec![],
                },
                epoch,
                1,
            )
            .unwrap();
        store.activate_agent_identity_replica(1).unwrap();
        let machine = store.ensure_local_machine_binding().unwrap().machine_id;
        for (agent, suffix) in [(AGENT, ""), (OTHER, "_other")] {
            let session = |name: &str| format!("{name}{suffix}");
            store
                .bind_agent_first_residence(
                    agent,
                    &AgentResidence {
                        machine_id: machine.clone(),
                        harness: harness.clone(),
                        address_json: json!({
                            "session": session("ses_c"), "project_root": "/project"
                        })
                        .to_string(),
                        epoch: 1,
                        state: ResidenceState::Live,
                    },
                    None,
                    1,
                )
                .unwrap();
            let parts = [part(&session("part-1"), 1), part(&session("part-2"), 11)];
            switched(&store, agent, 1, ("opencode2", &session("ses_a")), &parts);
            switched(&store, agent, 2, ("broca", &session("ses_b")), &parts);
        }
        let mut runners = Runners::default();
        for suffix in ["", "_other"] {
            for (name, module, left) in [
                ("ses_a", THALAMUS, true),
                ("ses_b", "broca", true),
                // The other chat's running session names only its own parts.
                (
                    if suffix.is_empty() { "ses_c" } else { "live" },
                    current,
                    false,
                ),
            ] {
                runners
                    .sessions
                    .insert(format!("{name}{suffix}"), (module.into(), left));
            }
            for name in ["part-1", "part-2"] {
                runners
                    .parts
                    .insert(format!("{name}{suffix}"), vec![format!("ses_a{suffix}")]);
            }
        }
        row.status = "retired".into();
        row.terminal_at_ms = Some(10);
        row.agent_generation = 2;
        store
            .apply_agent_identity_page(
                &IdentityPage {
                    incarnation,
                    generation: 2,
                    cursor: 2,
                    entries: vec![IdentityEntry {
                        seq: 2,
                        op: "agent.dispose".into(),
                        agent_id: AGENT.into(),
                        agent_generation: 2,
                        row,
                        claims: vec![],
                        old_display_name: None,
                        new_display_name: None,
                        status: None,
                        merged_into: None,
                    }],
                },
                epoch,
                10,
            )
            .unwrap();
        // Everything the release needs has to be in its own rows by now.
        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "DELETE FROM runner_head_harness_switch WHERE agent_id=?1",
                    [AGENT],
                )
            })
            .unwrap();
        Self {
            scratch,
            store: Some(store),
            runners: Arc::new(Mutex::new(runners)),
        }
    }

    fn store(&self) -> &AlfonsoCoreStore {
        self.store.as_deref().unwrap()
    }

    fn restart(&mut self) {
        let old = self.store.take().unwrap();
        assert_eq!(
            Arc::strong_count(&old),
            1,
            "nothing keeps the old store open"
        );
        drop(old);
        self.store = Some(open(&self.scratch));
    }

    /// One pass over sessions, parts, and the sessions a part freed. Answers
    /// `false` when the process ended in the middle of it.
    async fn pass(&self, now: i64) -> bool {
        tokio::select! {
            biased;
            () = async {
                self.sessions(now).await;
                if self.parts(now).await.released > 0 {
                    self.sessions(now).await;
                }
            } => true,
            () = tokio::time::sleep(std::time::Duration::from_secs(3600)) => false,
        }
    }

    async fn sessions(&self, now: i64) {
        run_placed_release_pass(
            self.store(),
            now,
            |_, _| false,
            |placement: WorkerPlacement, _: PathBuf, session, _, _, target, _| {
                let runners = Arc::clone(&self.runners);
                async move {
                    assert!(matches!(
                        (session.as_str(), target),
                        ("ses_c", ReleaseTarget::FormerHead) | (_, ReleaseTarget::LeftSession)
                    ));
                    let answer = {
                        let mut runners = runners.lock().unwrap();
                        if runners.down.contains(&placement.module) {
                            return None;
                        }
                        runners.calls.push(session.clone());
                        if runners.stops(Stop::Before) {
                            None
                        } else {
                            let answer = runners.release_session(&placement.module, &session);
                            (!runners.stops(Stop::After)).then_some(answer)
                        }
                    };
                    match answer {
                        Some(answer) => Some(answer.map(CleanupOutcome::Released)),
                        None => std::future::pending().await,
                    }
                }
            },
        )
        .await;
    }

    async fn parts(&self, now: i64) -> PartReleasePass {
        run_part_release_pass(self.store(), now, |row| {
            let runners = Arc::clone(&self.runners);
            async move {
                assert_eq!(row.part.store, THALAMUS);
                let answer = {
                    let mut runners = runners.lock().unwrap();
                    if runners.down.contains(&row.part.store) {
                        return None;
                    }
                    runners.calls.push(row.part.locator.clone());
                    if runners.stops(Stop::Before) {
                        None
                    } else {
                        let answer = runners.release_part(&row);
                        (!runners.stops(Stop::After)).then_some(answer)
                    }
                };
                match answer {
                    Some(answer) => Some(answer),
                    None => std::future::pending().await,
                }
            }
        })
        .await
    }

    fn assert_only_the_other_chat_is_left(&self) {
        let runners = self.runners.lock().unwrap();
        let sessions: Vec<_> = runners.sessions.keys().map(String::as_str).collect();
        assert_eq!(sessions, ["live_other", "ses_a_other", "ses_b_other"]);
        let parts: Vec<_> = runners.parts.keys().map(String::as_str).collect();
        assert_eq!(parts, ["part-1_other", "part-2_other"]);
        assert!(runners.calls.iter().all(|call| !call.ends_with("_other")));
        for (part, keys) in &runners.keys {
            assert_eq!(keys.len(), 1, "{part} was asked for with different keys");
        }
        drop(runners);
        let store = self.store();
        for row in store.list_runner_session_releases().unwrap() {
            assert!(row.finished_at_ms.is_some(), "{row:?}");
        }
        for row in store.list_history_part_releases().unwrap() {
            assert!(row.finished_at_ms.is_some(), "{row:?}");
        }
    }

    fn calls(&self) -> Vec<String> {
        std::mem::take(&mut self.runners.lock().unwrap().calls)
    }
}

#[tokio::test(start_paused = true)]
async fn a_deleted_chat_releases_its_sessions_and_parts_in_order_and_nothing_else() {
    let world = World::new();
    assert!(world.pass(20).await);
    assert_eq!(
        world.calls(),
        ["ses_c", "ses_a", "ses_b", "part-1", "part-2", "ses_a"]
    );
    world.assert_only_the_other_chat_is_left();
    let outcome = |session| {
        let row = world.store().runner_session_release("/project", session);
        row.unwrap().unwrap().outcome
    };
    assert_eq!(outcome("ses_b").as_deref(), Some("deleted"));
    assert_eq!(outcome("ses_a").as_deref(), Some("absent"));

    assert!(world.pass(100 * MINUTE).await);
    assert!(world.calls().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_restart_at_any_call_forgets_nothing_and_repeats_with_the_same_key() {
    for stop in [Stop::Before, Stop::After] {
        for at in 1.. {
            let mut world = World::new();
            world.runners.lock().unwrap().stop = Some((at, stop));
            if world.pass(20).await {
                assert_eq!(at, 7, "every call of the undisturbed pass was cut once");
                break;
            }
            world.runners.lock().unwrap().stop = None;
            world.restart();
            for minutes in 1..=4 {
                assert!(world.pass(20 + minutes * 5 * MINUTE).await);
            }
            world.assert_only_the_other_chat_is_left();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_parts_runner_that_is_away_for_hours_delays_only_what_it_holds() {
    let mut world = World::living_at("broca");
    world.runners.lock().unwrap().down.insert(THALAMUS.into());
    let mut now = 20;
    for _ in 0..12 {
        assert!(world.pass(now).await);
        now += 30 * MINUTE;
    }
    assert_eq!(world.calls(), ["ses_c", "ses_b"]);
    let parts = world.store().list_history_part_releases().unwrap();
    assert!(parts.iter().all(|row| row.finished_at_ms.is_none()));

    world.restart();
    world.runners.lock().unwrap().down.clear();
    now += 60 * MINUTE;
    assert!(world.pass(now).await);
    assert_eq!(world.calls(), ["ses_a", "part-1", "part-2", "ses_a"]);
    world.assert_only_the_other_chat_is_left();
}

#[tokio::test(start_paused = true)]
async fn the_releases_of_such_a_chat_never_expire() {
    let world = World::new();
    world
        .runners
        .lock()
        .unwrap()
        .down
        .extend([THALAMUS.into(), "broca".into()]);
    assert!(world.pass(20).await);
    let two_years = 2 * 365 * 24 * 60 * MINUTE;
    assert!(world.pass(two_years).await);
    world.runners.lock().unwrap().down.clear();
    assert!(world.pass(two_years + 120 * MINUTE).await);
    world.assert_only_the_other_chat_is_left();
}

#[test]
fn a_store_is_only_known_from_a_runner_that_declares_the_group() {
    let mut description = json!({
        "majors": [{"version": "llm-runner/v1"}],
        "capabilities": ["sealed_history"],
        "sealed_history": {"store": THALAMUS, "reads": [THALAMUS, "broca"]},
    });
    assert_eq!(declared_store(&description), Some(THALAMUS));
    description["capabilities"] = json!([]);
    assert_eq!(declared_store(&description), None);
}

/// The rows of a chat that arrived with a move name sessions and parts that this
/// computer never had.
#[tokio::test(start_paused = true)]
async fn what_the_runner_never_knew_ends_at_the_first_answer() {
    let world = World::new();
    {
        let mut runners = world.runners.lock().unwrap();
        runners.refuses_unknown = true;
        for session in ["ses_a", "ses_b"] {
            runners.sessions.remove(session);
        }
        for part in ["part-1", "part-2"] {
            runners.parts.remove(part);
        }
    }
    assert!(world.pass(20).await);
    assert_eq!(
        world.calls(),
        ["ses_c", "ses_a", "ses_b", "part-1", "part-2"]
    );
    world.assert_only_the_other_chat_is_left();
    let sessions = world.store().list_runner_session_releases().unwrap();
    for row in sessions.iter().filter(|row| row.session_id != "ses_c") {
        assert_eq!(row.outcome.as_deref(), Some("absent"), "{row:?}");
        assert_eq!(row.last_error, None);
    }
    for row in world.store().list_history_part_releases().unwrap() {
        assert_eq!(row.outcome.as_deref(), Some("absent"), "{row:?}");
        assert_eq!(row.last_error, None);
    }
}

/// A pass reads its rows once and then calls runners for a while. The chat can
/// start to come back between two of those calls.
#[tokio::test]
async fn a_chat_that_starts_to_arrive_during_a_pass_loses_nothing_more() {
    let arrive = |store: &AlfonsoCoreStore| {
        store
            .with_board_write_for_test(|c| {
                c.execute_batch(&format!(
                    "INSERT OR IGNORE INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
                     VALUES('cut','{AGENT}','[]','none',1);
                     INSERT OR IGNORE INTO agent_move_incoming(cut_id,agent_id,phase,plan_json,plan_identity,
                        project_root,staged_name)
                     VALUES('cut','{AGENT}','staged','null','','/project','staged');"
                ))
            })
            .unwrap();
    };

    let world = World::new();
    let mut asked = Vec::new();
    run_placed_release_pass(
        world.store(),
        20,
        |_, _| false,
        |_, _, session, _, _, _, _| {
            asked.push(session);
            arrive(world.store());
            async { Some(Ok(CleanupOutcome::Released(ReleaseState::deleted()))) }
        },
    )
    .await;
    assert_eq!(asked, ["ses_c"]);

    let world = World::new();
    assert!(world
        .store()
        .finish_runner_session_release("/project", "ses_c", "deleted", 20)
        .unwrap());
    let mut asked = Vec::new();
    let pass = run_part_release_pass(world.store(), 20, |row| {
        asked.push(row.part.locator);
        arrive(world.store());
        async { Some(Ok(true)) }
    })
    .await;
    assert_eq!((asked, pass.released), (vec!["part-1".to_owned()], 1));
    assert!(world
        .store()
        .due_history_part_releases(i64::MAX, 10)
        .unwrap()
        .is_empty());
}
