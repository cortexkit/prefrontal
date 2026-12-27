//! Group (a) of the move to the inbox, worker completion and failure: the
//! notice is an inbox item committed with the worker's terminal row, addressed
//! to the head (or worker) that launched it, rendered at delivery as the
//! completion intent was rendered at dispatch.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cortexkit_role_agent_inbox::{
    post::{check_notice_len, Attention, Content},
    read::ItemState,
};
use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};
use prefrontal_core_module::inbox::family_a::{worker_completion_notice, CoreTemplates};
use prefrontal_core_module::inbox::scheduler::{
    InboxAdapter, InboxObserver, InboxScheduler, NoFamilyRules, TargetActivity, TargetKind,
};
use prefrontal_core_store::{
    dev_descriptor, inbox::*, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};

const T0: i64 = 1_000_000;
const RUN: i64 = 100;
const HEAD_SCOPE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

struct Fixture {
    _dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-group-a");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "inbox-group-a",
                dir.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        let conn = Connection::open(dir.join("store.sqlite")).unwrap();
        Self {
            _dir: dir,
            store,
            conn,
        }
    }

    /// A worker task, running in `session`, launched from `parent`.
    fn task(&self, id: &str, parent: &str, session: &str) {
        self.conn
            .execute(
                "INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,
                   substrate,task_state,status_snapshot,recovery_state,session_id,started_at,row_version,
                   time_created,time_updated)
                 VALUES(?1,?2,'/test','test','broca','running','running','active',?3,?4,1,1,1)",
                params![id, parent, session, RUN],
            )
            .unwrap();
    }

    /// The worker's scope row, naming the head scope as its parent.
    fn worker_scope(&self, id: &str, scope_ref: &str, parent_ref: Option<&str>) {
        self.conn
            .execute(
                "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,parent_ref,created_at,updated_at)
                 VALUES(?1,'worker',1,'broca',?2,?3,?4,1,1)",
                params![scope_ref, id, format!("session-{id}"), parent_ref],
            )
            .unwrap();
    }

    /// A head agent living in `session`, with its own scope row.
    fn head(&self, agent: &str, session: &str) {
        self.store
            .register_inbox_test_head(agent, "opencode", session)
            .unwrap();
    }

    fn head_scope(&self, agent: &str) {
        self.conn
            .execute(
                "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,created_at,updated_at)
                 VALUES(?1,'head',1,'opencode',?2,1,1)",
                params![HEAD_SCOPE, agent],
            )
            .unwrap();
    }

    /// The worker ends `state`, with its completion notice built as the
    /// terminal finalizer builds it.
    fn finish(
        &self,
        id: &str,
        state: &str,
        text: &str,
    ) -> (TaskCasOutcome, Option<CoreNoticeOutcome>) {
        let task = self.store.get_task(id).unwrap().unwrap();
        let payload = json!({
            "source_task_id": id,
            "parts": [{"type": "text", "text": format!("<system-reminder>\n{text}\n</system-reminder>")}],
        });
        let completion = worker_completion_notice(
            &payload,
            id,
            task.started_at.unwrap(),
            &format!("wi_sk_{id}"),
            task.parent_session_id.as_deref().unwrap(),
        );
        self.store
            .terminalize_with_completion(
                id,
                &TaskStateUpdate {
                    task_state: Some(state.into()),
                    status_snapshot: Some(state.into()),
                    recovery_state: Some("terminal".into()),
                    terminal_reason: Some(
                        if state == "cancelled" {
                            "cancelled_by_parent"
                        } else {
                            "completed"
                        }
                        .into(),
                    ),
                    completed_at: Some(T0),
                    ..TaskStateUpdate::default()
                },
                task.row_version,
                &[],
                Some(&completion),
                false,
                false,
                T0,
            )
            .unwrap()
    }

    fn item(&self, id: &str) -> InboxItem {
        self.store.inbox_get(id).unwrap().unwrap()
    }

    fn inserted(outcome: Option<CoreNoticeOutcome>) -> (String, InboxTarget, bool) {
        match outcome {
            Some(CoreNoticeOutcome::Inserted {
                item_id,
                target,
                excerpt,
            }) => (item_id, target, excerpt),
            other => panic!("expected an inserted notice, got {other:?}"),
        }
    }

    fn alarms(&self, kind: &str) -> i64 {
        self.conn
            .query_row(
                "SELECT count(*) FROM inbox_alarm WHERE kind=?1",
                [kind],
                |r| r.get(0),
            )
            .unwrap()
    }

    fn notify_intents(&self) -> i64 {
        self.conn
            .query_row(
                "SELECT count(*) FROM effect_intent WHERE effect_id LIKE 'notify-%'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }

    fn task_state(&self, id: &str) -> String {
        self.store
            .get_task(id)
            .unwrap()
            .unwrap()
            .task_state
            .unwrap()
    }

    fn text_slot(item: &InboxItem) -> String {
        match &item.notice.content {
            Content::Template(content) => {
                content.template.slots["text"].as_str().unwrap().to_owned()
            }
            Content::Text(content) => content.text.clone(),
        }
    }
}

#[test]
fn a_completion_is_one_inbox_item_committed_with_the_terminal_row_and_writes_no_notify_intent() {
    let f = Fixture::new();
    f.head("head-a", "ses-head");
    f.task("w1", "ses-head", "ses-w1");
    let (cas, outcome) = f.finish(
        "w1",
        "completed",
        "Background task w1 finished (completed).",
    );
    assert!(matches!(cas, TaskCasOutcome::Applied { .. }));
    let (item_id, target, excerpt) = Fixture::inserted(outcome);
    assert_eq!(target, InboxTarget::Head("head-a".into()));
    assert!(!excerpt);
    let item = f.item(&item_id);
    assert_eq!(item.state, ItemState::Pending);
    assert_eq!(item.family, WORKER_COMPLETION);
    assert_eq!(item.principal, "core");
    // Run-scoped key: a follow-up run's completion is a different item.
    assert_eq!(
        item.notice.idempotency_key,
        format!("worker_completion:w1:{RUN}")
    );
    assert_eq!(item.source["currentness"]["kind"], WORKER_RUN_CURRENTNESS);
    assert_eq!(f.notify_intents(), 0);
    assert_eq!(f.task_state("w1"), "completed");
}

#[test]
fn the_head_comes_from_the_worker_scope_parent_after_the_head_moved_to_a_new_session() {
    let f = Fixture::new();
    // The head launched the worker from ses-old and lives in ses-new now.
    f.head("head-a", "ses-new");
    f.head_scope("head-a");
    f.task("w1", "ses-old", "ses-w1");
    f.worker_scope("w1", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Some(HEAD_SCOPE));
    let (_, outcome) = f.finish("w1", "completed", "done");
    assert_eq!(
        Fixture::inserted(outcome).1,
        InboxTarget::Head("head-a".into())
    );
}

#[test]
fn a_task_without_a_scope_parent_finds_the_head_living_in_its_parent_session() {
    let f = Fixture::new();
    f.head("head-a", "ses-head");
    f.task("w1", "ses-head", "ses-w1");
    let (_, outcome) = f.finish("w1", "completed", "done");
    assert_eq!(
        Fixture::inserted(outcome).1,
        InboxTarget::Head("head-a".into())
    );
}

#[test]
fn a_worker_launched_by_a_worker_notifies_the_parent_worker() {
    let f = Fixture::new();
    f.head("head-a", "ses-head");
    f.task("parent", "ses-head", "ses-parent");
    f.task("child", "ses-parent", "ses-child");
    let (_, outcome) = f.finish("child", "completed", "done");
    assert_eq!(
        Fixture::inserted(outcome).1,
        InboxTarget::Worker("parent".into())
    );
}

#[test]
fn an_unresolvable_parent_commits_the_terminal_without_a_notice_and_counts_an_alarm() {
    let f = Fixture::new();
    f.task("lost", "ses-nobody", "ses-lost");
    let (cas, outcome) = f.finish("lost", "completed", "done");
    assert!(matches!(cas, TaskCasOutcome::Applied { .. }));
    assert_eq!(
        outcome,
        Some(CoreNoticeOutcome::Unresolved {
            reason: "parent_not_found"
        })
    );
    assert_eq!(f.task_state("lost"), "completed");
    assert_eq!(f.alarms("worker_completion_parent_not_found"), 1);
    // Two live heads in one session is ambiguous: neither is chosen.
    f.head("head-a", "ses-shared");
    f.conn
        .execute(
            "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,
               residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
             VALUES('head-b','Other','fixture','head','project-other','test-machine','opencode',
               '{\"session\":\"ses-shared\"}',1,'live',1,1)",
            [],
        )
        .unwrap();
    f.task("torn", "ses-shared", "ses-torn");
    let (_, outcome) = f.finish("torn", "completed", "done");
    assert_eq!(
        outcome,
        Some(CoreNoticeOutcome::Unresolved {
            reason: "parent_ambiguous"
        })
    );
    assert_eq!(f.alarms("worker_completion_parent_ambiguous"), 1);
    assert_eq!(f.task_state("torn"), "completed");
}

#[test]
fn the_65th_pending_completion_terminalizes_and_is_counted_as_an_alarm_even_under_dnd() {
    let f = Fixture::new();
    f.head("head-a", "ses-head");
    // No scheduler runs here, so completions accumulate even if they qualify to pass DND.
    f.conn
        .execute(
            "INSERT INTO inbox_dnd_layer(layer,agent_id,until_ms,created_at_ms,updated_at_ms)
             VALUES('user_agent','head-a',?1,1,1)",
            [T0 + 3_600_000],
        )
        .unwrap();
    for index in 0..65 {
        let id = format!("w{index}");
        f.task(&id, "ses-head", &format!("ses-{id}"));
        let (cas, outcome) = f.finish(&id, "completed", "done");
        assert!(matches!(cas, TaskCasOutcome::Applied { .. }), "{id}");
        let (item_id, _, _) = Fixture::inserted(outcome);
        assert_eq!(f.item(&item_id).state, ItemState::Pending);
        assert_eq!(f.task_state(&id), "completed");
        let alarms = f.alarms("worker_completion_pending_over_limit");
        assert_eq!(
            alarms,
            i64::from(index >= INBOX_PENDING_LIMIT as i32),
            "{id}"
        );
    }
}

#[test]
fn a_20_kib_completion_is_a_bounded_excerpt_that_names_work_show() {
    let f = Fixture::new();
    f.head("head-a", "ses-head");
    f.task("big", "ses-head", "ses-big");
    let text = format!(
        "Background task big finished (completed).\n{}",
        "result line\n".repeat(20 * 1024 / 12)
    );
    assert!(text.len() > 20 * 1024 - 64);
    let (cas, outcome) = f.finish("big", "completed", &text);
    assert!(matches!(cas, TaskCasOutcome::Applied { .. }));
    let (item_id, _, excerpt) = Fixture::inserted(outcome);
    assert!(excerpt);
    let item = f.item(&item_id);
    assert!(check_notice_len(&item.notice).is_ok());
    let stored = Fixture::text_slot(&item);
    assert!(stored.starts_with("Background task big finished (completed).\nresult line"));
    assert!(
        stored.ends_with("Read the full text with work(\"show\", id=wi_sk_big).]"),
        "{}",
        &stored[stored.len() - 200..]
    );
}

#[test]
fn a_target_terminal_refusal_commits_the_terminal_counts_an_alarm_and_leaves_the_parents_notice_alone(
) {
    let f = Fixture::new();
    f.head("head-a", "ses-head");
    f.task("parent", "ses-head", "ses-parent");
    f.task("child", "ses-parent", "ses-child");
    // The parent worker is cancelled for good; its own completion notice landed.
    let (_, parent_outcome) = f.finish(
        "parent",
        "cancelled",
        "Background task parent failed (cancelled).",
    );
    let (parent_notice, _, _) = Fixture::inserted(parent_outcome);
    f.conn
        .execute(
            "UPDATE inbox_item SET state='landed',landing_kind='body',terminal_at_ms=?2 WHERE item_id=?1",
            params![parent_notice, T0],
        )
        .unwrap();
    let before = f.item(&parent_notice);
    let (cas, outcome) = f.finish("child", "completed", "done");
    assert!(matches!(cas, TaskCasOutcome::Applied { .. }));
    assert_eq!(
        outcome,
        Some(CoreNoticeOutcome::Refused {
            code: "target_terminal".into()
        })
    );
    assert_eq!(f.task_state("child"), "completed");
    assert_eq!(f.alarms("worker_completion_refused_target_terminal"), 1);
    assert_eq!(f.item(&parent_notice), before);
}

#[test]
fn an_idempotency_conflict_keeps_the_first_item_and_counts_an_alarm() {
    let f = Fixture::new();
    f.head("head-a", "ses-head");
    let notice = |text: &str| CoreNotice {
        family: WORKER_COMPLETION,
        idempotency_key: "worker_completion:w1:100".into(),
        text: text.into(),
        read_more: "work(\"show\", id=w1)".into(),
        source: worker_completion_source("w1", RUN),
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: Attention::Wake,
    };
    let head = InboxTarget::Head("head-a".into());
    let first = f
        .store
        .inbox_insert_core_notice(&head, &notice("first"), T0)
        .unwrap();
    let (first_id, _, _) = Fixture::inserted(Some(first));
    // The same key with the same content replays the first result.
    let replay = f
        .store
        .inbox_insert_core_notice(&head, &notice("first"), T0)
        .unwrap();
    assert_eq!(Fixture::inserted(Some(replay)).0, first_id);
    let second = f
        .store
        .inbox_insert_core_notice(&head, &notice("second"), T0)
        .unwrap();
    assert_eq!(
        second,
        CoreNoticeOutcome::Refused {
            code: "idempotency_conflict".into()
        }
    );
    assert_eq!(Fixture::text_slot(&f.item(&first_id)), "first");
    assert_eq!(
        f.alarms("worker_completion_refused_idempotency_conflict"),
        1
    );
}

// ---------------------------------------------------------------------------
// Delivery to an OpenCode head through the host-effect path.
// ---------------------------------------------------------------------------

struct Idle;

impl InboxObserver for Idle {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        Some(TargetActivity {
            idle: true,
            boot_id: "boot-1".into(),
            sequence: 1,
            capabilities: json!({}),
        })
    }
}

#[derive(Default)]
struct Sender(Mutex<Vec<Value>>);

#[async_trait]
impl prefrontal_core_module::inbox::runner_head::RunnerHeadSender for Sender {
    async fn send(
        &self,
        agent_id: &str,
        request: Value,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        assert_eq!(agent_id, "head-a");
        self.0.lock().unwrap().push(request);
        Ok(json!({"state":"active","run_id":"run-completion"}))
    }
}

/// A worker's completion is claimed and delivered to its owning agent,
/// including a hiree rather than the project's head.
#[tokio::test]
async fn a_completion_notice_reaches_a_runner_head_of_every_head_role() {
    for (role, project, workspace) in [
        ("head", Some("project-head-a"), None),
        ("workspace_head", None, Some("workspace-a")),
        ("assistant", None, None),
        ("hiree", Some("project-head-a"), None),
    ] {
        deliver_completion_to_head_with_role(role, project, workspace).await;
    }
}

async fn deliver_completion_to_head_with_role(
    role: &str,
    project: Option<&str>,
    workspace: Option<&str>,
) {
    let f = Fixture::new();
    f.head("head-a", "ses-head");
    f.conn
        .execute(
            "UPDATE agent SET residence_harness='pi', residence_address_json=?1, role=?2, project_id=?3, workspace_id=?4
             WHERE agent_id='head-a'",
            params![
                json!({"v":1,"route":"runner","session":"ses-head",
                    "registration_id":"runner:thalamus-harness:ses-head","project_root":"/fixture",
                    "connection_epoch":1,"generation":1}).to_string(),
                role,
                project,
                workspace
            ],
        )
        .unwrap();
    f.task("w1", "ses-head", "ses-w1");
    let (_, outcome) = f.finish(
        "w1",
        "completed",
        "Background task w1 finished (completed).\nInspect the delivery with work(show).",
    );
    let (item_id, _, _) = Fixture::inserted(outcome);
    f.store
        .record_runner_head_plan(
            &prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: "head-a".into(),
                runner_module: "thalamus-harness".into(),
                harness: "pi".into(),
                native_session: "ses-head".into(),
                project_root: "/fixture".into(),
                model: json!({"provider":"anthropic","id":"claude"}),
                // The completion notice can point at work show only if the head has work.
                plan: json!({
                    "identity": "plan-a",
                    "composition": {"providers": [{
                        "provider": prefrontal_core::MODULE_ID,
                        "tools": [{"name": "work"}]
                    }]}
                }),
                plan_identity: "plan-a".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            T0,
        )
        .unwrap();
    assert!(f
        .store
        .mark_runner_head_adopted("head-a", "plan-a", T0)
        .unwrap());
    let sender = Arc::new(Sender::default());
    let observer: Arc<dyn InboxObserver> = Arc::new(Idle);
    let adapter = Arc::new(
        prefrontal_core_module::inbox::runner_head::RunnerHeadAdapter::new(
            Arc::clone(&f.store),
            sender.clone(),
        ),
    );
    let as_adapter: Arc<dyn InboxAdapter> = adapter.clone();
    let scheduler = InboxScheduler::new(
        Arc::clone(&f.store),
        observer,
        Arc::new(CoreTemplates::new(Arc::clone(&f.store))),
        Arc::new(NoFamilyRules),
    )
    .with_adapter(
        TargetKind::Head,
        prefrontal_core_module::inbox::runner_head::RUNNER_HEAD_ADAPTER,
        as_adapter,
    );
    // Ordinary runner notices retain the runner's idle coalescing window.
    let scheduled = scheduler.run_pass(T0 + 61_000).unwrap();
    assert_eq!(
        scheduled.claimed,
        1,
        "{scheduled:?}; residence={:?}; item={:?}",
        f.store
            .inbox_target_residence(&InboxTarget::Head("head-a".into()))
            .unwrap(),
        f.item(&item_id)
    );
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while f.item(&item_id).state != ItemState::Landed {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the runner accepts the completion notice");
    let calls = sender.0.lock().unwrap().clone();
    assert_eq!(calls.len(), 1, "one delivery to the {role}");
    let text = calls[0]["prompt"].as_str().unwrap().to_owned();
    // The legacy composition ran at render: the work label replaced the task
    // id and the finished task got its work("show") pointer.
    assert!(
        text.contains("Work wi_sk_w1 finished (completed)."),
        "{text}"
    );
    assert!(
        text.contains("Review the delivery with work(\"show\", id=wi_sk_w1)"),
        "{text}"
    );
    assert!(
        text.contains("## Worker completions"),
        "the group heading names the family: {text}"
    );
    assert_eq!(f.item(&item_id).state, ItemState::Landed);
}

/// A consult notice reaches a head registered the way the e2e rigs register
/// one: an assistant with no project, a name claim, and an OpenCode residence
/// addressed by version, server and session.
#[test]
fn a_consult_notice_resolves_an_e2e_shaped_assistant_head() {
    let f = Fixture::new();
    f.conn
        .execute(
            "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
             VALUES('test-machine','local','local')",
            [],
        )
        .unwrap();
    f.conn
        .execute(
            "INSERT INTO agent(agent_id,name,tag,role,workspace_id,residence_machine_id,residence_harness,
               residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
             VALUES ('agent_fixture','Fixture','e2e head','assistant',NULL,'test-machine','opencode',?1,1,'live',1,1)",
            [json!({"version": 1, "server": "e2e-server", "session": "ses-primary"}).to_string()],
        )
        .unwrap();
    let payload = json!({"target_session_id": "ses-primary", "path": "/tmp/consult-c1.md",
        "parts": [{"type": "text", "text": "<system-reminder>\nAthena consult c1 ended in phase done.\n</system-reminder>"}]});
    let notice = legacy_prompt_notice(
        CONSULT_COMPLETION,
        CONSULT_COMPLETION_TEMPLATE,
        "consult_completion:c1:2".into(),
        &payload.to_string(),
        "the consult record c1".into(),
        json!({"consult_id": "c1", "attempt": "2"}),
    );
    let outcome = f
        .store
        .inbox_insert_core_notice_for_session("ses-primary", &notice, T0)
        .unwrap();
    let (_, target, _) = Fixture::inserted(Some(outcome));
    assert_eq!(target, InboxTarget::Head("agent_fixture".into()));
}
