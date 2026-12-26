//! Ask sources enter the inbox with their producer write; only positive
//! presentation evidence consumes an answer or advances a reminder count.

use cortexkit_role_agent_inbox::post::Content;
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
use prefrontal_core::effects::{store::EffectStore, types::IntentOutcome};
use prefrontal_core_store::{
    dev_descriptor, inbox::*, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::sync::Arc;

const NOW: i64 = 1_000_000;

#[tokio::test]
async fn group_b_uses_real_opencode_pi_and_broca_receipts() {
    super::inbox_head::deliver_group_b_answer_on_both_heads().await;
    super::inbox_broca::deliver_group_b_parent_answer().await;
    super::inbox_broca::legacy_worker_files_stay_pending_beside_a_text_delivery().await;
}
struct Fixture {
    _dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
}
impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-group-b");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "inbox-group-b",
                dir.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        let conn = Connection::open(dir.join("store.sqlite")).unwrap();
        store
            .register_inbox_test_head("head", "opencode", "head-session")
            .unwrap();
        conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,substrate,task_state,status_snapshot,
            recovery_state,session_id,started_at,row_version,time_created,time_updated)
            VALUES('worker','head-session','broca','running','running','active','worker-session',100,1,1,1)",[]).unwrap();
        conn.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,created_at,updated_at)
            VALUES('bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','worker',1,'broca','worker','worker-session',1,1)",[]).unwrap();
        conn.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
            VALUES('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,'opencode','head','opencode:head-session',1,1)",[]).unwrap();
        Self {
            _dir: dir,
            store,
            conn,
        }
    }
    fn input(id: &str, user: bool) -> RecordAskInput {
        serde_json::from_value(json!({"requestID":id,"recipientKind":if user {"user"} else {"parent_session"},
            "askerSessionID":if user {"head-session"} else {"worker-session"},"taskID":if user {Value::Null} else {json!("worker")},
            "parentSessionID":"head-session","question":"Which option should I choose?","askedAt":NOW})).unwrap()
    }
    fn ask(&self, id: &str, user: bool) {
        self.store.record(&Self::input(id, user)).unwrap();
    }
    fn item(&self, family: &str) -> InboxItem {
        let id: String = self
            .conn
            .query_row(
                "SELECT item_id FROM inbox_item WHERE family=?1 ORDER BY insert_seq DESC LIMIT 1",
                [family],
                |r| r.get(0),
            )
            .unwrap();
        self.store.inbox_get(&id).unwrap().unwrap()
    }
    fn source_item(&self, key: &str) -> InboxItem {
        let id:String=self.conn.query_row("SELECT item_id FROM inbox_item WHERE json_extract(source_json,'$.key')=?1 ORDER BY insert_seq DESC LIMIT 1",[key],|r|r.get(0)).unwrap();
        self.store.inbox_get(&id).unwrap().unwrap()
    }
    fn count(&self, table: &str) -> i64 {
        self.conn
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }
    fn hold(&self, until: i64) {
        self.store
            .inbox_dnd_set(&DndLayerKey::UserFleet, until, NOW)
            .unwrap()
            .unwrap();
    }
    fn claim(&self, target: InboxTarget, candidates: Vec<String>, now: i64) -> ClaimedInbox {
        let idle = matches!(target, InboxTarget::Head(_));
        match self
            .store
            .inbox_claim(&InboxClaim {
                target,
                candidate_ids: candidates,
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle,
                    capabilities: json!({"steer":true}),
                },
                ride_only_ids: vec![],
                now_ms: now,
            })
            .unwrap()
        {
            ClaimReply::Claimed(claim) => claim,
            other => panic!("{other:?}"),
        }
    }
    fn land(&self, claim: &ClaimedInbox, now: i64) {
        self.sending(claim, now);
        self.store
            .inbox_receipt(&claim.attempt.attempt_id, &ReceiptOutcome::Landed, now + 1)
            .unwrap();
    }
    fn sending(&self, claim: &ClaimedInbox, now: i64) {
        assert_eq!(
            self.store
                .inbox_commit_bytes(&BytesCommit {
                    attempt_id: claim.attempt.attempt_id.clone(),
                    members: claim
                        .items
                        .iter()
                        .map(|item| RenderedMember {
                            item_id: item.item_id.clone(),
                            kept: true,
                            render_failed: false,
                            counted_only: false
                        })
                        .collect(),
                    bytes: b"answer".to_vec(),
                    bytes_hash: "hash".into(),
                    wire_request: json!({}),
                    named_unconfirmed: vec![],
                    ride_only_ids: vec![],
                    now_ms: now
                })
                .unwrap(),
            BytesReply::Ready
        );
        assert!(self
            .store
            .inbox_mark_sending(&claim.attempt.attempt_id, now)
            .unwrap());
    }
    fn clear_inbox(&self) {
        self.conn.execute("DELETE FROM inbox_receipt", []).unwrap();
        self.conn.execute("DELETE FROM inbox_item", []).unwrap();
    }
    fn legacy(&self, id: &str, session: &str, status: &str, payload: Value) {
        self.conn.execute("INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,created_at)
            VALUES(?1,?2,?3,'provider',0,?4,?5,1)",params![id,if payload["ask_reminder"].is_object(){"renudge_parent"}else{"prompt_session"},session,payload.to_string(),status]).unwrap();
    }
}

#[test]
fn a_live_ask_tool_and_an_inbox_attempt_cannot_both_present_the_answer() {
    for message_first in [false, true] {
        let f = Fixture::new();
        f.ask("race", false);
        f.store
            .persist_answer_by("race", "Use A", NOW + 1, Some("head-session"))
            .unwrap();
        let answer = f.item("parent_answer_to_worker");
        if message_first {
            let claim = f.claim(answer.target.clone(), vec![answer.item_id.clone()], NOW + 2);
            assert_eq!(
                f.store
                    .inbox_take_ask_tool_answer("race", None, NOW + 3)
                    .unwrap(),
                None
            );
            assert!(f.store.get("race").unwrap().unwrap().consumed_at.is_none());
            f.land(&claim, NOW + 4);
        } else {
            assert_eq!(
                f.store
                    .inbox_take_ask_tool_answer("race", None, NOW + 2)
                    .unwrap(),
                Some("Use A".into())
            );
            assert_eq!(
                f.store
                    .inbox_get(&answer.item_id)
                    .unwrap()
                    .unwrap()
                    .retired_reason
                    .as_deref(),
                Some("obsolete")
            );
        }
    }
}

#[test]
fn form_rounds_are_distinct_and_a_delayed_landing_cannot_consume_a_reopened_round() {
    let f = Fixture::new();
    let questions = json!([{"id":"q1","kind":"text","title":"Choice","recommended":"default"}]);
    f.store
        .record_form_with_attachments_and_artifacts(
            &Fixture::input("form", true),
            &json!("Choose"),
            &questions,
            &[],
            &[],
            4096,
        )
        .unwrap();
    f.store
        .persist_form_answers_by_at_revision("form", &json!({"q1":"A"}), NOW + 1, None, Some(1))
        .unwrap();
    let first = f.item("user_answer");
    assert_eq!(first.source["round"], 1);
    let claim = f.claim(first.target.clone(), vec![first.item_id.clone()], NOW + 2);
    f.sending(&claim, NOW + 3);
    f.store
        .follow_up_user_ask_form(
            "form",
            "head-session",
            &json!([{"id":"q2","kind":"text","title":"Next","recommended":"default"}]),
            Some(1),
            None,
            NOW + 4,
        )
        .unwrap();
    f.store
        .inbox_receipt(&claim.attempt.attempt_id, &ReceiptOutcome::Landed, NOW + 5)
        .unwrap();
    assert!(f.store.get("form").unwrap().unwrap().consumed_at.is_none());
    f.store
        .persist_form_answers_by_at_revision("form", &json!({"q2":"B"}), NOW + 6, None, Some(2))
        .unwrap();
    let second = f.item("user_answer");
    assert_eq!(second.source["round"], 2);
    assert_ne!(first.notice.idempotency_key, second.notice.idempotency_key);
    f.land(
        &f.claim(second.target.clone(), vec![second.item_id], NOW + 7),
        NOW + 8,
    );
    assert!(f.store.get("form").unwrap().unwrap().consumed_at.is_some());
}

#[test]
fn a_silence_default_is_core_authored_and_held_while_a_user_answer_is_exempt() {
    let f = Fixture::new();
    f.ask("dismiss", true);
    f.ask("default", true);
    f.ask("person", true);
    f.hold(NOW + 1000);
    f.store
        .resolve_user_ask_by("dismiss", "operator", true, None, NOW + 1)
        .unwrap();
    let dismissal = f.item("user_answer");
    assert!(dismissal.dnd_exempt);
    assert_eq!(dismissal.source["resolution_kind"], "dismissed");
    f.store
        .mark_auto_proceeded_at_revision("default", NOW + 2, None)
        .unwrap();
    let default = f.source_item("default");
    assert_eq!(default.family, "ask_auto_resolved");
    assert!(!default.dnd_exempt);
    assert_eq!(default.principal, "core");
    assert!(format!("{:?}", default.notice.content).contains(ASK_AUTO_RESOLVED_DESCRIPTION));
    f.store
        .persist_answer_by("person", "Use A", NOW + 2, None)
        .unwrap();
    let answer = f.item("user_answer");
    assert_eq!(answer.family, "user_answer");
    assert!(answer.dnd_exempt);
    assert_eq!(answer.principal, "user");
    let claim = f.claim(
        dismissal.target.clone(),
        vec![
            dismissal.item_id.clone(),
            default.item_id.clone(),
            answer.item_id.clone(),
        ],
        NOW + 3,
    );
    assert_eq!(claim.items.len(), 2);
    assert!(claim.items.iter().all(|item| item.dnd_exempt));
    assert!(claim
        .items
        .iter()
        .any(|item| item.item_id == answer.item_id));
    assert!(claim
        .items
        .iter()
        .any(|item| item.item_id == dismissal.item_id));
    f.land(&claim, NOW + 4);
    assert!(f
        .store
        .get("dismiss")
        .unwrap()
        .unwrap()
        .consumed_at
        .is_some());
    assert_eq!(
        f.store.inbox_get(&default.item_id).unwrap().unwrap().state,
        ItemState::Pending
    );
    let families = prefrontal_core_module::inbox::manifest::rows()
        .into_iter()
        .filter(|row| row.status == prefrontal_core_module::inbox::manifest::Status::Moved)
        .map(|row| row.family)
        .collect::<Vec<_>>();
    let templates =
        prefrontal_core_module::inbox::family_a::CoreTemplates::new(Arc::clone(&f.store));
    let tools =
        prefrontal_core_module::inbox::tools::InboxTools::new(&f.store, &templates, &families);
    let listed = tools
        .call(
            &prefrontal_core_module::inbox::tools::InboxToolRoute {
                session: "head-session",
                worker_route: false,
            },
            "inbox",
            &json!({"action":"list","family":"ask_auto_resolved"}),
            NOW + 6,
        )
        .unwrap();
    assert_eq!(listed["items"].as_array().unwrap().len(), 1);
    assert_eq!(listed["items"][0]["family"], "ask_auto_resolved");
}

#[test]
fn question_and_answer_and_clarification_writes_are_atomic_with_items() {
    let f = Fixture::new();
    f.conn.execute_batch("CREATE TRIGGER reject_inbox BEFORE INSERT ON inbox_item BEGIN SELECT RAISE(ABORT,'inbox write cut'); END;").unwrap();
    assert!(f.store.record(&Fixture::input("question", false)).is_err());
    assert_eq!(f.count("ask_requests"), 0);
    f.conn.execute_batch("DROP TRIGGER reject_inbox;").unwrap();
    f.ask("question", false);
    f.ask("answer", true);
    assert_eq!(f.item("ask_wake").state, ItemState::Pending);
    f.conn.execute_batch("CREATE TRIGGER reject_inbox BEFORE INSERT ON inbox_item BEGIN SELECT RAISE(ABORT,'inbox write cut'); END;").unwrap();
    assert!(f
        .store
        .persist_answer_by("answer", "option A", NOW + 1, None)
        .is_err());
    assert!(f
        .store
        .get("answer")
        .unwrap()
        .unwrap()
        .answered_at
        .is_none());
    assert!(f
        .store
        .request_ask_clarification("answer", "Explain option B", NOW + 1)
        .is_err());
    let thread: Option<String> = f
        .conn
        .query_row(
            "SELECT thread_json FROM ask_requests WHERE request_id='answer'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(thread.is_none_or(|t| t == "[]"));
    f.conn.execute_batch("DROP TRIGGER reject_inbox;").unwrap();
    f.store
        .request_ask_clarification("answer", "Explain option B", NOW + 2)
        .unwrap();
    f.store
        .persist_answer_by("answer", "option A", NOW + 3, None)
        .unwrap();
    f.store
        .persist_answer_by("answer", "option A", NOW + 4, None)
        .unwrap();
    assert_eq!(f.count("effect_intent"), 0);
    assert_eq!(f.count("inbox_item"), 3);
}

#[test]
fn an_answer_to_the_targets_own_ask_and_a_workers_question_both_pass_dnd() {
    let f = Fixture::new();
    f.ask("question", false);
    f.ask("own", true);
    f.hold(NOW + 100_000);
    f.store
        .request_ask_clarification("own", "More detail please", NOW + 1)
        .unwrap();
    f.store
        .persist_answer_by("own", "Use A", NOW + 2, None)
        .unwrap();
    let answer = f.item("user_answer");
    let clarification = f.item("user_clarification");
    let question = f.item("ask_wake");
    assert_eq!(answer.principal, "user");
    assert!(answer.dnd_exempt && clarification.dnd_exempt);
    assert_eq!(answer.target, InboxTarget::Head("head".into()));
    // The question isn't recorded exempt; its family passes DND because it
    // blocks the worker until the head answers.
    assert!(!question.dnd_exempt && question.passes_dnd());
    let claim = f.claim(
        answer.target.clone(),
        vec![
            question.item_id.clone(),
            answer.item_id.clone(),
            clarification.item_id.clone(),
        ],
        NOW + 3,
    );
    // The user's updates and the worker's question all pass.
    assert_eq!(claim.items.len(), 3);
    assert!(claim.items.iter().all(|item| item.passes_dnd()));
    for id in [&question.item_id, &answer.item_id, &clarification.item_id] {
        assert!(claim.items.iter().any(|item| &item.item_id == id), "{id}");
    }
    assert!(f.store.get("own").unwrap().unwrap().consumed_at.is_none());
    f.land(&claim, NOW + 4);
    assert!(f.store.get("own").unwrap().unwrap().consumed_at.is_some());
    assert_eq!(
        f.store.inbox_get(&question.item_id).unwrap().unwrap().state,
        ItemState::Landed
    );
}

#[test]
fn auto_cancel_age_and_reminder_backoff_exclude_the_entire_dnd_interval() {
    let f = Fixture::new();
    f.ask("question", false);
    let question = f.item("ask_wake");
    let claim = f.claim(question.target.clone(), vec![question.item_id], NOW);
    f.land(&claim, NOW + 1);
    let before = f.store.ask_reminder_state("question").unwrap().unwrap();
    f.store
        .inbox_dnd_set(&DndLayerKey::UserFleet, NOW + 8 * 3_600_000, NOW + 10)
        .unwrap()
        .unwrap();
    let during = f
        .store
        .inbox_ask_clock("question", NOW + 7 * 3_600_000, &[])
        .unwrap();
    assert_eq!(during.age_ms, 10);
    assert!(during.held);
    assert!(!during.due);
    assert_eq!(
        f.store
            .ask_reminder_state("question")
            .unwrap()
            .unwrap()
            .count,
        before.count
    );
    let after = f
        .store
        .inbox_ask_clock("question", NOW + 8 * 3_600_000 + 5, &[])
        .unwrap();
    assert_eq!(after.age_ms, 15);
    assert!(!after.held);
    assert!(!after.due);

    // The computer slept through the end of the DND time. What both cover counts once.
    let asleep = [(NOW + 3_600_000, NOW + 9 * 3_600_000)];
    let delivered_age = |asleep: &[(i64, i64)]| {
        f.store
            .inbox_ask_clock("question", NOW + 9 * 3_600_000 + 5, asleep)
            .unwrap()
            .delivered_age_ms
            .unwrap()
    };
    assert_eq!(delivered_age(&asleep), delivered_age(&[]) - 3_600_000);
    assert!(delivered_age(&asleep) < 20);
}

#[test]
fn parent_question_reminders_back_off_durably_and_reset_for_a_new_ask() {
    let mut f = Fixture::new();
    let deliver = |f: &Fixture, item: InboxItem, now: i64| {
        let claim = f.claim(item.target, vec![item.item_id], now);
        f.sending(&claim, now);
        f.store
            .inbox_receipt(&claim.attempt.attempt_id, &ReceiptOutcome::Landed, now)
            .unwrap();
    };
    f.ask("question", false);
    deliver(&f, f.item("ask_wake"), NOW);
    for (index, minute) in [20, 40, 80, 160, 320, 560, 800].into_iter().enumerate() {
        if index == 2 {
            drop(f.store);
            f.store = Arc::new(
                open_migrated_for_tests(&dev_descriptor(
                    "inbox-group-b",
                    f._dir.join("store.sqlite").to_string_lossy(),
                ))
                .unwrap(),
            );
            let state = f.store.ask_reminder_state("question").unwrap().unwrap();
            assert_eq!(state.count, 3);
            assert_eq!(state.last_reminded_at, Some(NOW + 40 * 60_000));
        }
        let due = NOW + minute * 60_000;
        assert!(
            !f.store
                .inbox_ask_clock("question", due - 1, &[])
                .unwrap()
                .due,
            "reminder {} must not fire before minute {minute}",
            index + 1
        );
        assert!(
            f.store.inbox_ask_clock("question", due, &[]).unwrap().due,
            "reminder {} must fire at minute {minute}",
            index + 1
        );
        f.store
            .inbox_record_ask_wake("question", due, true)
            .unwrap();
        deliver(&f, f.item("parent_question_reminder"), due);
    }

    let fresh = NOW + 800 * 60_000;
    let mut input = Fixture::input("next-question", false);
    input.asked_at = Some(fresh);
    f.store.record(&input).unwrap();
    deliver(&f, f.item("ask_wake"), fresh);
    let state = f
        .store
        .ask_reminder_state("next-question")
        .unwrap()
        .unwrap();
    assert_eq!(state.count, 1);
    assert!(
        !f.store
            .inbox_ask_clock("next-question", fresh + 20 * 60_000 - 1, &[])
            .unwrap()
            .due
    );
    assert!(
        f.store
            .inbox_ask_clock("next-question", fresh + 20 * 60_000, &[])
            .unwrap()
            .due
    );
}

#[test]
fn parent_question_reminder_names_the_workers_pause_call() {
    let f = Fixture::new();
    f.ask("question", false);
    let question = f.item("ask_wake");
    let Content::Text(question_text) = &question.notice.content else {
        panic!("plain inbox notice expected");
    };
    assert!(!question_text.text.contains("work(action=\"pause\""));
    f.land(
        &f.claim(question.target, vec![question.item_id], NOW),
        NOW + 1,
    );
    f.store
        .inbox_record_ask_wake("question", NOW + 20 * 60_000, true)
        .unwrap();
    let reminder = f.item("parent_question_reminder");
    assert_eq!(
        reminder.notice.content,
        Content::text(format!(
            "{}\nTo hold it on purpose, pause it: work(action=\"pause\", id=\"worker\"); answer and resume when ready.",
            question_text.text
        ))
    );
}

#[test]
fn reemitted_reminders_replace_only_the_pending_edition() {
    let f = Fixture::new();
    f.ask("question", false);
    let initial = f.item("ask_wake");
    f.land(
        &f.claim(initial.target.clone(), vec![initial.item_id], NOW),
        NOW + 1,
    );
    f.store
        .inbox_dnd_set(&DndLayerKey::UserFleet, NOW + 1000, NOW + 3)
        .unwrap()
        .unwrap();
    f.store
        .inbox_record_ask_wake("question", NOW + 4, true)
        .unwrap();
    let first = f.item("parent_question_reminder");
    f.store
        .inbox_record_ask_wake("question", NOW + 5, true)
        .unwrap();
    let second = f.item("parent_question_reminder");
    assert_ne!(first.item_id, second.item_id);
    assert_eq!(first.notice.replace_key, second.notice.replace_key);
    assert_eq!(
        f.store
            .inbox_get(&first.item_id)
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("replaced")
    );
    assert_eq!(
        f.store
            .ask_reminder_state("question")
            .unwrap()
            .unwrap()
            .count,
        1
    );
}

#[test]
fn parent_answers_are_run_scoped_and_workers_ignore_fleet_dnd() {
    let f = Fixture::new();
    f.ask("worker-ask", false);
    f.hold(NOW + 1000);
    f.store
        .persist_answer_by("worker-ask", "Use B", NOW + 1, Some("head-session"))
        .unwrap();
    let answer = f.item("parent_answer_to_worker");
    assert_eq!(answer.target, InboxTarget::Worker("worker".into()));
    assert_eq!(answer.principal, "head");
    assert_eq!(answer.source["run"], 100);
    let claim = f.claim(answer.target.clone(), vec![answer.item_id.clone()], NOW + 2);
    f.land(&claim, NOW + 3);
    assert!(f
        .store
        .get("worker-ask")
        .unwrap()
        .unwrap()
        .consumed_at
        .is_some());
}

#[test]
fn adoption_covers_each_legacy_family_once_and_uses_settlement_not_fresh_delivery_for_custody() {
    let f = Fixture::new();
    f.ask("old-question", false);
    f.ask("orphan-question", false);
    f.ask("old-answer", true);
    f.store
        .persist_answer_by("old-answer", "A", NOW + 1, None)
        .unwrap();
    f.clear_inbox();
    f.legacy("ask-wake-old-question","head-session","not_sent",json!({"ask_reminder":{"asks":[{"ask_id":"old-question","revision":1}]},"parts":[{"type":"text","text":"Question"}]}));
    f.legacy("renudge-head-1","head-session","sent_pending",json!({"ask_reminder":{"asks":[{"ask_id":"old-question","revision":1}]},"parts":[{"type":"text","text":"Reminder"}],"plugin_turn_delivery":{"delivery_id":"queued"}}));
    f.legacy(
        "ask-answer-old-answer",
        "head-session",
        "sent_pending",
        json!({"ask_id":"old-answer","parts":[{"type":"text","text":"Answer"}]}),
    );
    f.legacy(
        "ask-clarify-old-answer-0",
        "head-session",
        "sent_pending",
        json!({"ask_id":"old-answer","parts":[{"type":"text","text":"Clarify"}]}),
    );
    f.legacy(
        "ask-answer-worker-old",
        "worker-session",
        "sent_pending",
        json!({"parts":[{"type":"text","text":"Parent answer"}]}),
    );
    f.legacy(
        "enqueue-user-old",
        "head-session",
        "sent_pending",
        json!({"parts":[{"type":"text","text":"Phone"}]}),
    );
    assert_eq!(f.store.inbox_adopt_group_b(NOW + 10).unwrap().adopted, 7);
    assert_eq!(f.store.inbox_adopt_group_b(NOW + 11).unwrap().adopted, 0);
    assert_eq!(f.count("inbox_item"), 7);
    assert_eq!(f.item("user_answer").state, ItemState::Unconfirmed);
    assert!(f.item("user_answer").dnd_exempt);
    f.store
        .settle_intent(
            "ask-answer-old-answer",
            0,
            &IntentOutcome::Completed {
                result_json: "{}".into(),
            },
            NOW + 12,
        )
        .unwrap();
    assert_eq!(f.item("user_answer").state, ItemState::Landed);
    assert_eq!(f.item("user_answer").notice_state, "named");
    f.store
        .supersede_intent("enqueue-user-old", NOW + 13)
        .unwrap();
    assert_eq!(f.item("user_message").state, ItemState::Pending);
}

#[test]
fn ambiguous_legacy_consent_is_held_once_unless_a_legacy_effect_already_owns_it() {
    let f = Fixture::new();
    let old = |id: &str, done: bool| {
        json!({"provider":"cingulate","elicitation_id":id,"owner":"reserved:cerebellum","reason":"queued","delivered":done,
        "notice":{"agent":"head","session":"head-session","text":"<system-reminder>Old consent result</system-reminder>"}})
    };
    let outbox = json!({"records":{"done":old("el_done",true),"pending":old("el_pending",false),"custody":old("el_custody",false)}});
    f.conn
        .execute(
            "INSERT INTO module_config(key,value_json,updated_at) VALUES(?1,?2,1)",
            params![CONSENT_OUTBOX_KEY, outbox.to_string()],
        )
        .unwrap();
    f.legacy(
        "consent-answered-el_custody",
        "head-session",
        "sent_pending",
        json!({"parts":[{"type":"text","text":"old frozen custody bytes"}]}),
    );
    let report = f.store.inbox_adopt_group_b(NOW).unwrap();
    assert_eq!(report.adopted, 1);
    assert_eq!(report.unresolved, 1);
    assert_eq!(f.count("inbox_item"), 1);
    assert_eq!(f.count("inbox_alarm"), 0);
    let item = f.item("ask_auto_resolved");
    assert_eq!(item.source["resolution_kind"], "unknown_legacy");
    assert_eq!(item.principal, "core");
    assert!(!item.dnd_exempt);
    f.land(
        &f.claim(item.target.clone(), vec![item.item_id.clone()], NOW + 1),
        NOW + 2,
    );
    assert_eq!(f.store.inbox_adopt_group_b(NOW + 3).unwrap().adopted, 0);
    assert_eq!(f.count("inbox_item"), 1);
    let raw: String = f
        .conn
        .query_row(
            "SELECT value_json FROM module_config WHERE key=?1",
            [CONSENT_OUTBOX_KEY],
            |r| r.get(0),
        )
        .unwrap();
    let saved: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(saved["records"]["pending"]["delivered"], true);
    assert_eq!(saved["records"]["custody"]["delivered"], false);
    assert_eq!(
        f.store
            .get_intent("consent-answered-el_custody")
            .unwrap()
            .unwrap()
            .status,
        prefrontal_core::effects::types::EffectStatus::SentPending
    );
}

#[test]
fn consent_feed_and_direct_notice_share_one_user_answer_and_one_landing() {
    for feed_first in [true, false] {
        let f = Fixture::new();
        f.hold(NOW + 1000);
        let outbox = json!({"records":{"entry":{"provider":"cingulate","elicitation_id":"el_answer","owner":"reserved:cerebellum","reason":"queued",
            "resolution_kind":"answered","delivered":false,"notice":{"agent":"head","session":"head-session","text":"The user answered the consent card."}}}});
        let body=json!({"elicitation_id":"el_answer","purpose":"consent_answered","asker":{"scope_ref":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","scope_epoch":1},
            "fields":{"outcome":"answered","requester":"browser","choice_id":"allow","choice_label":"Allow once","settled_at_ms":NOW+1}}).to_string();
        prefrontal_core_module::session_notice::Notice::parse(serde_json::from_str(&body).unwrap())
            .unwrap();
        let notice = || {
            f.store
                .record_tool_permission_notice(
                    "el_answer",
                    "consent_answered",
                    &body,
                    None,
                    None,
                    &[("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", 1)],
                    NOW + 1,
                )
                .unwrap()
        };
        if feed_first {
            f.store
                .inbox_save_consent_outbox(CONSENT_OUTBOX_KEY, &outbox.to_string(), NOW + 1)
                .unwrap();
            notice();
        } else {
            notice();
            f.store
                .inbox_save_consent_outbox(CONSENT_OUTBOX_KEY, &outbox.to_string(), NOW + 1)
                .unwrap();
        }
        assert_eq!(f.count("inbox_item"), 1);
        let item = f.item("user_answer");
        assert_eq!(item.principal, "user");
        assert!(item.dnd_exempt);
        f.land(
            &f.claim(item.target.clone(), vec![item.item_id], NOW + 2),
            NOW + 3,
        );
        assert!(f
            .store
            .pending_tool_permission_notices()
            .unwrap()
            .is_empty());
        let raw: String = f
            .conn
            .query_row(
                "SELECT value_json FROM module_config WHERE key=?1",
                [CONSENT_OUTBOX_KEY],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&raw).unwrap()["records"]["entry"]["delivered"],
            true
        );
        assert_eq!(f.store.inbox_adopt_group_b(NOW + 4).unwrap().adopted, 0);
    }
}

#[test]
fn custody_adoption_keeps_a_terminal_worker_unit_until_legacy_settlement() {
    let f = Fixture::new();
    f.ask("terminal-answer", false);
    f.store
        .persist_answer_by("terminal-answer", "Continue", NOW + 1, Some("head-session"))
        .unwrap();
    f.clear_inbox();
    f.conn.execute("UPDATE manager_task SET task_state='cancelled',status_snapshot='cancelled',terminal_reason='cancelled_by_parent',finalized_at=?1 WHERE background_task_id='worker'",[NOW+2]).unwrap();
    f.legacy(
        "ask-answer-terminal-answer",
        "worker-session",
        "sent_pending",
        json!({"ask_id":"terminal-answer","parts":[{"type":"text","text":"Continue"}]}),
    );
    assert_eq!(f.store.inbox_adopt_group_b(NOW + 3).unwrap().adopted, 1);
    assert_eq!(
        f.item("parent_answer_to_worker").state,
        ItemState::Unconfirmed
    );
    f.store
        .supersede_intent("ask-answer-terminal-answer", NOW + 4)
        .unwrap();
    let item = f.item("parent_answer_to_worker");
    assert_eq!(item.state, ItemState::Retired);
    assert_eq!(item.retired_reason.as_deref(), Some("target_terminal"));
}

#[test]
fn adopting_an_old_custody_unit_does_not_replace_a_newer_native_edition() {
    let f = Fixture::new();
    f.ask("new-edition", false);
    let newer = f.item("ask_wake");
    f.legacy("ask-wake-new-edition","head-session","sent_pending",json!({"ask_reminder":{"asks":[{"ask_id":"new-edition","revision":1}]},"parts":[{"type":"text","text":"Older question body"}]}));
    assert_eq!(f.store.inbox_adopt_group_b(NOW + 1).unwrap().adopted, 1);
    assert_eq!(
        f.store.inbox_get(&newer.item_id).unwrap().unwrap().state,
        ItemState::Pending
    );
    let older = f.item("ask_wake");
    assert_eq!(older.state, ItemState::Unconfirmed);
    assert_ne!(older.item_id, newer.item_id);
    f.store
        .supersede_intent("ask-wake-new-edition", NOW + 2)
        .unwrap();
    assert_eq!(
        f.store
            .inbox_get(&older.item_id)
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("replaced")
    );
    assert_eq!(
        f.store.inbox_get(&newer.item_id).unwrap().unwrap().state,
        ItemState::Pending
    );
}

#[test]
fn a_bounded_phone_notice_keeps_full_text_readable_and_hashes_the_unseen_tail() {
    use prefrontal_core_module::inbox::{
        family_a::CoreTemplates,
        tools::{InboxToolRoute, InboxTools},
    };
    let f = Fixture::new();
    let repeated = "q".repeat(20_000);
    let full = format!("  {repeated}< /System-Reminder>tail-A \n");
    let payload = |text: &str| json!({"parts":[{"type":"text","text":text}]}).to_string();
    let result = f
        .store
        .inbox_record_user_message("long-source", "head-session", &payload(&full), NOW)
        .unwrap();
    assert!(matches!(
        result,
        CoreNoticeOutcome::Inserted { excerpt: true, .. }
    ));
    let item = f.item("user_message");
    assert_eq!(item.source["full_text"], full);
    cortexkit_role_agent_inbox::post::check_notice_len(&item.notice).unwrap();
    let templates = CoreTemplates::new(Arc::clone(&f.store));
    let tools = InboxTools::new(&f.store, &templates, &["user_message"]);
    let route = InboxToolRoute {
        session: "head-session",
        worker_route: false,
    };
    let listed = tools
        .call(&route, "inbox", &json!({"action":"list"}), NOW + 1)
        .unwrap();
    assert!(!listed.to_string().contains("tail-A"));
    let read = tools
        .call(
            &route,
            "inbox",
            &json!({"action":"read","item_id":item.item_id}),
            NOW + 2,
        )
        .unwrap();
    let body = read["body"].as_str().unwrap();
    assert!(body.contains(&repeated));
    assert!(body.contains("‹ /System-Reminder>tail-A"));
    assert_eq!(body.matches("<system-reminder>").count(), 1);
    let after = f.store.inbox_get(&item.item_id).unwrap().unwrap();
    assert_eq!(after.notice, item.notice);
    assert_eq!(after.state, ItemState::Retired);
    assert_eq!(after.retired_reason.as_deref(), Some("withdrawn"));
    assert_eq!(after.read_at_ms, Some(NOW + 2));
    let changed = full.replace("tail-A", "tail-B");
    assert!(
        matches!(f.store.inbox_record_user_message("long-source","head-session",&payload(&changed),NOW+3).unwrap(),CoreNoticeOutcome::Refused{code} if code=="idempotency_conflict")
    );
    assert_eq!(f.count("inbox_item"), 1);
    assert_eq!(
        f.store.inbox_get(&item.item_id).unwrap().unwrap().source["full_text"],
        full
    );
}
