use std::{collections::BTreeMap, sync::Mutex};

use prefrontal_core_store::runner_head::RunnerHeadBinding;
use rusqlite::params;
use serde_json::{json, Value};

use super::*;

const RUN: &str = "new-computer";
const OLD: &str = "/srv/old/project";
const NEW: &str = "/srv/new/project";
const TAKEN_BACK: &str = "Your chat goes on where it stood before it changed its program. What was said after that change isn't in the backup.";

struct Fixture {
    _scratch: prefrontal_test_support::ScratchDir,
    store: AlfonsoCoreStore,
}

impl Fixture {
    fn new(restored: bool) -> Self {
        let scratch = prefrontal_test_support::ScratchDir::new("restored-chats");
        let path = scratch.path().join("store.db");
        let store = prefrontal_core_store::open_migrated_for_tests(
            &prefrontal_core_store::dev_descriptor("restored-chats", path.to_string_lossy()),
        )
        .unwrap();
        if restored {
            store.with_board_write_for_test(|c| {
                c.execute("INSERT INTO module_config VALUES ('restored',?1,2)", [json!({
                    "run":RUN,"old_name":"Old","old_machine_id":"old","copied_at_ms":1,
                    "restored_at_ms":2,"this_computer":false,"done":["machine","residence","folders"]
                }).to_string()])?;
                Ok(())
            }).unwrap();
        }
        Self {
            _scratch: scratch,
            store,
        }
    }

    fn reopen(self) -> Self {
        let Self { _scratch, store } = self;
        drop(store);
        let path = _scratch.path().join("store.db");
        let store = prefrontal_core_store::open_migrated_for_tests(
            &prefrontal_core_store::dev_descriptor("restored-chats", path.to_string_lossy()),
        )
        .unwrap();
        Self { _scratch, store }
    }

    fn binding(agent: &str, epoch: i64, root: &str) -> RunnerHeadBinding {
        let (harness, runner) = if epoch % 2 == 0 {
            ("broca", "broca")
        } else {
            ("claude-code", "thalamus-harness")
        };
        RunnerHeadBinding {
            agent_id: agent.into(),
            runner_module: runner.into(),
            harness: harness.into(),
            native_session: format!("{agent}-{epoch}"),
            project_root: root.into(),
            model: json!({}),
            plan: json!({}),
            plan_identity: format!("plan-{epoch}"),
            host_started_at_ms: Some(epoch + 1),
            adopted_at_ms: Some(epoch + 1),
        }
    }

    fn head(&self, agent: &str, epoch: i64) {
        let binding = Self::binding(agent, epoch, NEW);
        self.store
            .register_inbox_test_head(agent, &binding.harness, &binding.native_session)
            .unwrap();
        self.store.record_runner_head_plan(&binding, 2).unwrap();
        self.store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE agent_residence SET residence_epoch=?2,
                residence_address_json=json_set(residence_address_json,'$.project_root',?3)
                WHERE agent_id=?1",
                    params![agent, epoch, NEW],
                )?;
                if c.execute(
                    "UPDATE module_config SET value_json=json_insert(
                       json_set(value_json,'$.fonsos',coalesce(json_extract(value_json,'$.fonsos'),json_array())),
                       '$.fonsos[#]',?1) WHERE key='restored'",
                    [agent],
                )? != 0 {
                    c.execute("INSERT INTO entorhinal_residence (agent_id,status,holder,epoch,observed_at_ms) VALUES(?1,'held_here','local',1,3)", [agent])?;
                }
                Ok(())
            })
            .unwrap();
        self.store.reconcile_session_scopes(3, 60_000).unwrap();
    }

    fn committed(&self, agent: &str, epoch: i64, history: &str, origin: &str) -> String {
        let source = Self::binding(agent, epoch, OLD);
        let destination = Self::binding(agent, epoch + 1, OLD);
        let id = format!("move-{agent}-{epoch}");
        self.store.with_board_write_for_test(|c| {
            c.execute("INSERT INTO runner_head_harness_switch (switch_id,agent_id,source_binding_json,source_epoch,
                    target_harness,target_model_json,destination_binding_json,phase,origin,state,history,step,
                    step_states_json,started_at_ms,ended_at_ms,done_notice_sent)
                VALUES (?1,?2,?3,?4,?5,'{}',?6,'committed',?7,'done',?8,'leave','{\"leave\":\"done\"}',?4+1,?4+2,1)",
                params![id, agent, serde_json::to_string(&source).unwrap(), epoch, destination.harness,
                    serde_json::to_string(&destination).unwrap(), origin, history])?;
            Ok(())
        }).unwrap();
        id
    }

    fn notice(&self, agent: &str) -> String {
        self.store
            .with_board_write_for_test(|c| {
                c.query_row(
                    "SELECT json_extract(notice_json,'$.content.text') FROM inbox_item
                WHERE family='computer_restored' AND target_id=?1 ORDER BY insert_seq DESC LIMIT 1",
                    [agent],
                    |r| r.get(0),
                )
            })
            .unwrap()
    }

    fn original_notice(&self, agent: &str, read: bool) {
        use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
        use prefrontal_core_store::inbox::{InboxContext, InboxTarget};
        let notice = Notice::new(
            format!("computer-restored:{RUN}"),
            Content::text("Backup notice."),
            Attention::Wake,
        );
        self.store
            .inbox_insert(
                &InboxContext::core("computer_restored", Attention::Wake),
                &InboxTarget::Head(agent.into()),
                &notice,
                &[],
                2,
            )
            .unwrap()
            .unwrap();
        if read {
            self.store.with_board_write_for_test(|c| {
                c.execute("UPDATE inbox_item SET read_at_ms=3 WHERE family='computer_restored' AND target_id=?1", [agent])?;
                Ok(())
            }).unwrap();
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Call {
    Head(String),
    Leave(String, String, String),
    Abort(String, String, String),
}

#[derive(Default)]
struct StandIns {
    // Broca and Thalamus each answer only for their own sessions.
    heads: Mutex<BTreeMap<(String, String), Head>>,
    aborts: Mutex<BTreeMap<String, RestoreAbortAnswer>>,
    lose_leave: Mutex<bool>,
    lose_abort: Mutex<Option<String>>,
    calls: Mutex<Vec<Call>>,
}

impl StandIns {
    fn set(&self, agent: &str, epoch: i64, reply: Head) {
        let b = Fixture::binding(agent, epoch, NEW);
        self.heads
            .lock()
            .unwrap()
            .insert((b.runner_module, b.native_session), reply);
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl Runner for StandIns {
    async fn head(&self, route: &RestoreChatRoute) -> Option<Head> {
        self.calls
            .lock()
            .unwrap()
            .push(Call::Head(route.session.clone()));
        self.heads
            .lock()
            .unwrap()
            .get(&(route.runner.clone()?, route.session.clone()))
            .copied()
    }

    async fn leave(&self, route: &RestoreChatRoute, id: &str, key: &str) -> bool {
        self.calls
            .lock()
            .unwrap()
            .push(Call::Leave(route.session.clone(), id.into(), key.into()));
        !std::mem::take(&mut *self.lose_leave.lock().unwrap())
    }

    async fn abort(
        &self,
        route: &RestoreChatRoute,
        id: &str,
        key: &str,
    ) -> Option<RestoreAbortAnswer> {
        self.calls
            .lock()
            .unwrap()
            .push(Call::Abort(route.session.clone(), id.into(), key.into()));
        let mut lose = self.lose_abort.lock().unwrap();
        if lose.as_deref() == Some(id) {
            *lose = None;
            if id.starts_with("restore:") {
                self.aborts.lock().unwrap().remove(id);
            }
            return None;
        }
        Some(
            self.aborts
                .lock()
                .unwrap()
                .remove(id)
                .unwrap_or(RestoreAbortAnswer::NothingHeld),
        )
    }
}

async fn finish(f: &Fixture, stand_ins: &StandIns) {
    for _ in 0..8 {
        if !refresh(&f.store, stand_ins).await.unwrap() {
            return;
        }
    }
    panic!("the chats step did not finish: {:?}", stand_ins.calls());
}

#[tokio::test]
async fn no_route_keeps_one_chat_pending_and_a_lost_leave_never_turns_into_abort() {
    let f = Fixture::new(true);
    f.head("moving", 1);
    f.head("other", 0);
    let id = f.committed("moving", 0, "sealed", "app");
    let runners = StandIns::default();
    assert!(refresh(&f.store, &runners).await.unwrap());
    let other = format!("restore:{RUN}:other");
    assert_eq!(
        runners
            .calls()
            .into_iter()
            .filter(|c| !matches!(c, Call::Head(_)))
            .collect::<Vec<_>>(),
        [Call::Abort("other-0".into(), other.clone(), other)]
    );
    runners.set("moving", 1, Head::Present);
    runners.set("moving", 0, Head::Unknown);
    *runners.lose_leave.lock().unwrap() = true;
    assert!(refresh(&f.store, &runners).await.unwrap());
    assert_eq!(
        f.store.restored_marker().unwrap().unwrap().chats.switches[&id],
        RestoredSwitch::Leave
    );
    let before = runners.calls().len();
    let f = f.reopen();
    runners.set("moving", 1, Head::Unknown);
    finish(&f, &runners).await;
    let synthetic = format!("restore:{RUN}:moving");
    assert_eq!(
        &runners.calls()[before..],
        &[
            Call::Leave("moving-0".into(), id.clone(), format!("{id}:leave")),
            Call::Abort("moving-1".into(), synthetic.clone(), synthetic),
        ]
    );
}

#[tokio::test]
async fn a_crash_after_rollback_resumes_abort_and_keeps_the_new_computers_folder() {
    let f = Fixture::new(true);
    f.head("back", 1);
    f.original_notice("back", false);
    let id = f.committed("back", 0, "sealed", "app");
    let scope = f.store.session_scope_for_agent("back").unwrap().unwrap();
    // Both runner answers are clear; stop just after the decision commits.
    assert!(f
        .store
        .record_restored_switch(RUN, &id, RestoredSwitch::Abort, 4)
        .unwrap());
    let f = f.reopen();
    let current = f.store.runner_head_binding("back").unwrap().unwrap();
    assert_eq!(current.native_session, "back-0");
    assert_eq!(current.plan_identity, "plan-0");
    assert_eq!(current.project_root, NEW);
    let residence = f
        .store
        .get_agent_row("back")
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    assert_eq!(residence.epoch, 0);
    assert_eq!(
        serde_json::from_str::<Value>(&residence.address_json).unwrap()["project_root"],
        NEW
    );
    let rebound = f.store.session_scope_for_agent("back").unwrap().unwrap();
    assert_eq!(rebound.scope_ref, scope.scope_ref);
    assert_eq!(rebound.scope_epoch, scope.scope_epoch + 1);
    let runners = StandIns::default();
    *runners.lose_abort.lock().unwrap() = Some(id.clone());
    finish(&f, &runners).await;
    let synthetic = format!("restore:{RUN}:back");
    let abort = Call::Abort("back-0".into(), id.clone(), format!("{id}:abort_source"));
    assert_eq!(
        runners.calls(),
        [
            abort.clone(),
            abort,
            Call::Abort("back-0".into(), synthetic.clone(), synthetic)
        ]
    );
    assert_eq!(f.notice("back"), format!("Backup notice.\n\n{TAKEN_BACK}"));
}

#[tokio::test]
async fn copy_checks_both_sessions_before_rebinding_or_reporting_no_chat() {
    let f = Fixture::new(true);
    for agent in ["found", "gone", "kept"] {
        f.head(agent, 1);
        f.committed(agent, 0, "copy", "app");
        if agent == "found" {
            f.store.with_board_write_for_test(|c| {
                c.execute("INSERT INTO runner_session_release(project_root,session_id,runner,harness,reason,requested_at_ms,next_attempt_at_ms)
                    VALUES (?1,'found-0','broca','broca','switch_source',1,1)", [OLD])?;
                c.execute("UPDATE runner_head_harness_switch SET point_of_no_return_at_ms=1,
                    call_replies_json='{\"translate\":{\"Accepted\":{}}}' WHERE switch_id='move-found-0'", [])?;
                Ok(())
            }).unwrap();
        }
        if agent == "gone" {
            f.original_notice(agent, true);
        }
    }
    assert!(f
        .store
        .due_runner_session_releases(3, 10)
        .unwrap()
        .is_empty());
    let runners = StandIns::default();
    for agent in ["found", "gone", "kept"] {
        runners.set(
            agent,
            0,
            if agent == "gone" {
                Head::Unknown
            } else {
                Head::Present
            },
        );
        runners.set(
            agent,
            1,
            if agent == "kept" {
                Head::Present
            } else {
                Head::Unknown
            },
        );
    }
    finish(&f, &runners).await;
    f.store.enqueue_abandoned_switch_source_releases(4).unwrap();
    assert!(f
        .store
        .runner_session_release(OLD, "found-0")
        .unwrap()
        .is_none());
    assert_eq!(
        f.store
            .runner_head_binding("found")
            .unwrap()
            .unwrap()
            .native_session,
        "found-0"
    );
    assert_eq!(
        f.store
            .runner_head_binding("gone")
            .unwrap()
            .unwrap()
            .native_session,
        "gone-1"
    );
    assert_eq!(f.notice("gone"), "Backup notice.");
    assert_missing_chat_notice(&f, "gone");
    assert!(!runners.calls().iter().any(|c| matches!(c, Call::Leave(..))));
    assert!(!runners.calls().iter().any(
        |c| matches!(c, Call::Abort(session, _, _) if session == "gone-0" || session == "kept-0")
    ));
}

fn assert_missing_chat_notice(f: &Fixture, agent: &str) {
    let rows = f.store.with_board_write_for_test(|conn| {
        conn.query_row(
            "SELECT count(*), requested_severity, body FROM user_notice WHERE key=?1 AND sender_kind='system'",
            [format!("chat-missing:{RUN}:{agent}")],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
        )
    }).unwrap();
    assert_eq!(rows, (1, "attention".into(), "Its board, tasks and messages are here, but it can’t answer without its chat. Bring back another backup that has the chat, or hire a new Fonso for its work.".into()));
}

#[tokio::test]
async fn restored_chat_abort_reports_an_unknown_chat_without_writing_to_it() {
    let f = Fixture::new(true);
    f.head("missing", 0);
    f.original_notice("missing", false);
    let runners = StandIns::default();
    runners.aborts.lock().unwrap().insert(
        format!("restore:{RUN}:missing"),
        RestoreAbortAnswer::SessionUnknown,
    );
    finish(&f, &runners).await;
    finish(&f, &runners).await;
    assert_eq!(f.notice("missing"), "Backup notice.");
    assert_missing_chat_notice(&f, "missing");
}

#[tokio::test]
async fn woken_restored_fonso_inbox_waits_until_its_chat_can_receive() {
    use prefrontal_core_store::inbox::{
        ActivityObservation, ClaimReply, ClaimTrigger, DndLayerKey, InboxClaim, InboxTarget,
        MoveHoldOwner,
    };
    let f = Fixture::new(true);
    let agent = "wake-before-chat";
    f.head(agent, 0);
    assert!(f
        .store
        .mark_runner_head_adopted(agent, "plan-0", 2)
        .unwrap());
    f.store
        .inbox_dnd_set_for(
            &DndLayerKey::MoveHold(agent.into()),
            None,
            4,
            MoveHoldOwner::Person,
        )
        .unwrap()
        .unwrap();
    let woke = f
        .store
        .inbox_person_wrote("broca", "broca", &format!("{agent}-0"), 5, 5)
        .unwrap();
    assert!(woke.woke);
    f.original_notice(agent, false);
    let item = f
        .store
        .with_board_write_for_test(|conn| {
            conn.query_row(
                "SELECT item_id FROM inbox_item WHERE target_id=?1 AND family='computer_restored'",
                [agent],
                |r| r.get::<_, String>(0),
            )
        })
        .unwrap();
    let claim = InboxClaim {
        target: InboxTarget::Head(agent.into()),
        candidate_ids: vec![item],
        trigger: ClaimTrigger::Wake,
        expected_residence_epoch: 0,
        observation: ActivityObservation {
            boot_id: "restored".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
        ride_only_ids: vec![],
        now_ms: crate::now_ms() as i64,
    };
    assert_eq!(
        f.store.inbox_claim(&claim).unwrap(),
        ClaimReply::NothingClaimable
    );
    finish(&f, &StandIns::default()).await;
    let reply = f.store.inbox_claim(&claim).unwrap();
    assert!(matches!(reply, ClaimReply::Claimed(_)), "{reply:?}");
}

#[tokio::test]
async fn sealed_chat_rolls_back_only_with_two_clear_answers_and_can_still_wait_for_its_folder() {
    let f = Fixture::new(true);
    f.head("waiting", 1);
    f.head("missing", 1);
    f.committed("waiting", 0, "sealed", "app");
    f.committed("missing", 0, "sealed", "app");
    f.store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO module_config VALUES
            ('restore_head_folder:waiting','{\"project\":\"p\",\"last_name\":\"project\"}',2)", [])?;
        c.execute("UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.project_root','/srv/old/current')
                   WHERE agent_id='waiting'", [])?;
        c.execute("UPDATE runner_head_binding SET project_root='/srv/old/current' WHERE agent_id='waiting'", [])?;
        Ok(())
    }).unwrap();
    let runners = StandIns::default();
    runners.set("waiting", 1, Head::Unknown);
    runners.set("missing", 1, Head::Unknown);
    assert!(refresh(&f.store, &runners).await.unwrap());
    assert!(f
        .store
        .restored_marker()
        .unwrap()
        .unwrap()
        .chats
        .switches
        .is_empty());
    assert!(runners.calls().iter().all(|c| matches!(c, Call::Head(_))));

    runners.set("waiting", 0, Head::Present);
    runners.set("missing", 0, Head::Unknown);
    finish(&f, &runners).await;
    assert!(f.store.restored_head_waits_for_folder("waiting").unwrap());
    let waiting = f
        .store
        .restored_head_folders()
        .unwrap()
        .into_iter()
        .find(|f| f.agent == "waiting")
        .unwrap();
    assert_ne!(waiting.old_path.as_deref(), Some(OLD));
    assert!(f
        .store
        .bind_restored_head_folder(&waiting, NEW, 10)
        .unwrap());
    let restored = f.store.runner_head_binding("waiting").unwrap().unwrap();
    assert_eq!(restored.native_session, "waiting-0");
    assert_eq!(restored.project_root, NEW);
    assert_eq!(
        f.store
            .runner_head_binding("missing")
            .unwrap()
            .unwrap()
            .native_session,
        "missing-1"
    );
    assert_missing_chat_notice(&f, "missing");
    assert!(!runners.calls().iter().any(|c| match c {
        Call::Leave(..) => true,
        Call::Abort(session, _, _) => session == "missing-0",
        Call::Head(_) => false,
    }));
}

#[tokio::test]
async fn three_changes_skip_left_intermediate_sessions_and_one_unknown_change_is_lifted() {
    let f = Fixture::new(true);
    f.head("three", 3);
    for epoch in 0..3 {
        f.committed("three", epoch, "sealed", "app");
    }
    f.head("twice", 1);
    f.original_notice("twice", true);
    f.committed("twice", 0, "sealed", "app");
    f.head("operator", 1);
    f.committed("operator", 0, "sealed", "operator");
    f.head("frozen", 0);
    let runners = StandIns::default();
    runners.set("three", 3, Head::Present);
    runners.set("three", 2, Head::Present);
    // The destination of the one committed row is left in the runner's backup
    // because there was a second move, whose row is not in this backup.
    runners.set("twice", 1, Head::Present);
    runners.set("twice", 0, Head::Present);
    let key = format!("restore:{RUN}:twice");
    *runners.lose_abort.lock().unwrap() = Some(key.clone());
    runners
        .aborts
        .lock()
        .unwrap()
        .insert(key.clone(), RestoreAbortAnswer::Left);
    runners
        .aborts
        .lock()
        .unwrap()
        .insert(format!("restore:{RUN}:frozen"), RestoreAbortAnswer::Frozen);
    finish(&f, &runners).await;
    let calls = runners.calls();
    assert_eq!(
        calls
            .iter()
            .filter(|c| matches!(c, Call::Leave(..)))
            .count(),
        2
    );
    assert!(!calls.iter().any(|c| matches!(c, Call::Head(s) if s == "three-1" || s == "three-0" || s.starts_with("operator"))));
    assert_eq!(
        calls
            .iter()
            .filter(|c| **c == Call::Abort("twice-1".into(), key.clone(), key.clone()))
            .count(),
        2
    );
    assert_eq!(f.notice("twice"), TAKEN_BACK);
    assert_eq!(f.notice("frozen"), TAKEN_BACK);
    let marker = f.store.restored_marker().unwrap().unwrap();
    assert!(marker.is_finished());
    assert_eq!(
        marker.chats.agents["twice"],
        RestoreAbortAnswer::LiftedOnRetry
    );
    assert_eq!(marker.chats.agents["frozen"], RestoreAbortAnswer::Frozen);
    assert!(!refresh(&f.store, &runners).await.unwrap());
    assert_eq!(runners.calls(), calls);
}

#[tokio::test]
async fn ordinary_start_never_asks_the_runners_to_restore_a_chat() {
    let f = Fixture::new(false);
    f.head("ordinary", 1);
    f.committed("ordinary", 0, "sealed", "app");
    let runners = StandIns::default();
    assert!(!refresh(&f.store, &runners).await.unwrap());
    assert!(runners.calls().is_empty());
    let source = Fixture::binding("ordinary", 1, NEW);
    assert!(f
        .store
        .start_sealed_runner_head_switch(
            "restore:reserved",
            "ordinary",
            Some(&source),
            "broca",
            &json!({}),
            2
        )
        .is_err());
}
