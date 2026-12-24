//! Ask reminders: the `renudge_parent` wakes that remind a parent session of asks waiting
//! on its answer (the periodic renudge and the immediate ask wake).
//!
//! A reminder names its asks in its payload under `ask_reminder.asks`, so whoever hands it
//! to a host can re-check them first. A resolved or no-longer-outstanding ask, including an
//! owner-loop ask whose campaign is terminal or superseded, must
//! not be repeated to the parent: a reminder whose asks are all resolved is retired, and one
//! with some still pending is rewritten to name only those.
//! Reminder counts and hand-off times live on the ask row. Only a new hand-off
//! advances them; retries of the same effect do not. Decision revisions reset the
//! policy, and every transport rechecks it before exposing a reminder to a head.
//!

#[cfg(any(test, feature = "test-support"))]
use serde_json::json;
use serde_json::Value;

use crate::work_run_state::is_work_item_id;
use prefrontal_core::ask::types::{AskPurpose, AskRequest};
use prefrontal_core_store::AlfonsoCoreStore;
pub use prefrontal_core_store::AskReminderRecheck;

/// Payload key carrying the reminder's asks and their revision/framing identity,
/// plus its hold bookkeeping (`held_since`, `released_at`; written by the store).
pub const ASK_REMINDER_PAYLOAD_KEY: &str = "ask_reminder";

#[cfg(any(test, feature = "test-support"))]
pub fn versioned_ask_marker(ask: &prefrontal_core::ask::types::AskRequest, revision: i64) -> Value {
    json!({
        "ask_id": ask.request_id,
        "question": format!("{}{}", ask.question, crate::ask_reminder::parent_ask_decision_details(ask)),
        "revision": revision,
        "framing_key": prefrontal_core_store::ask_reminder_framing_key(ask, revision),
    })
}

/// Whether the payload names an ask reminder. The store reads its current asks at hand-off.
fn is_ask_reminder(payload: &Value) -> bool {
    payload
        .get(ASK_REMINDER_PAYLOAD_KEY)
        .and_then(|marker| marker.get("asks"))
        .is_some_and(Value::is_array)
}

/// Re-check the durable reminder, retiring it or trimming it to its outstanding asks.
pub fn recheck_ask_reminder(
    store: &AlfonsoCoreStore,
    effect_id: &str,
    payload: &Value,
    now: i64,
) -> Result<AskReminderRecheck, String> {
    check_reminder(store, effect_id, payload, now, false)
}

/// Authorize a hand-off and stamp it in the same transaction as the live-state check.
pub fn release_ask_reminder(
    store: &AlfonsoCoreStore,
    effect_id: &str,
    payload: &Value,
    now: i64,
) -> Result<AskReminderRecheck, String> {
    check_reminder(store, effect_id, payload, now, true)
}

fn check_reminder(
    store: &AlfonsoCoreStore,
    effect_id: &str,
    payload: &Value,
    now: i64,
    release: bool,
) -> Result<AskReminderRecheck, String> {
    if !is_ask_reminder(payload) {
        return Ok(AskReminderRecheck::NotAReminder);
    }
    store
        .recheck_ask_reminder(effect_id, now, release, format_ask_reminders)
        .map_err(|error| error.to_string())
}

/// Repeated asks deliberately contain no decision framing: the head already has
/// it. Keep one readable line, bounded by characters rather than UTF-8 bytes.
pub fn format_ask_reminders(pending: &[prefrontal_core_store::AskReminder]) -> String {
    if pending
        .iter()
        .any(|reminder| reminder.full_notice.is_some())
    {
        let notices = pending
            .iter()
            .map(|reminder| {
                reminder.full_notice.clone().unwrap_or_else(|| {
                    crate::ask_reminder::format_full_ask_reminder(
                        &reminder.ask.request_id,
                        &format!(
                            "{}{}",
                            reminder.ask.question,
                            crate::ask_reminder::parent_ask_decision_details(&reminder.ask)
                        ),
                        crate::ask_reminder::work_prompt_target(&reminder.ask),
                    )
                })
            })
            .collect::<Vec<_>>()
            .join("\n");
        let count = pending.len();
        let introduction = if count == 1 {
            "While none of your sessions could be reached, a worker asked a question. It is still open; answer it as usual:".to_owned()
        } else {
            format!("While none of your sessions could be reached, {count} worker questions waited. They are still open; answer each one as usual:")
        };
        return format!("<system-reminder>\n{introduction}\n{notices}\n</system-reminder>");
    }
    let requests = pending
        .iter()
        .map(|reminder| {
            let ask = &reminder.ask;
            if reminder.full {
                let text = crate::ask_reminder::format_full_ask_reminder(
                    &ask.request_id,
                    &format!(
                        "{}{}",
                        ask.question,
                        crate::ask_reminder::parent_ask_decision_details(ask)
                    ),
                    crate::ask_reminder::work_prompt_target(ask),
                );
                if reminder.deadline_warning {
                    format!("{text}\n  Auto-proceed deadline imminent.")
                } else {
                    text
                }
            } else {
                let preview: String = ask
                    .question
                    .lines()
                    .next()
                    .unwrap_or_default()
                    .chars()
                    .take(120)
                    .collect();
                let warning = if reminder.deadline_warning {
                    "; auto-proceed deadline imminent"
                } else {
                    ""
                };
                format!(
                    "- Ask id: {} — {preview} (age: {}m{warning})",
                    if ask.purpose == prefrontal_core::ask::types::AskPurpose::ToolPermission {
                        prefrontal_core::wakes::render::sanitize_wake_value(&ask.request_id)
                    } else {
                        ask.request_id.clone()
                    },
                    reminder.age_ms / 60_000
                )
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("<system-reminder>\nYou have {} unanswered question(s) waiting on your reply:\n{requests}\n</system-reminder>", pending.len())
}

pub fn work_prompt_target(ask: &AskRequest) -> Option<&str> {
    if ask.purpose == AskPurpose::ToolPermission {
        return Some(&ask.request_id);
    }
    ask.task_id
        .as_deref()
        // `wi:` is a campaign slice id; a prompt to it reaches that slice's own
        // holds, which the campaign id cannot single out once several slices hold.
        .filter(|id| id.starts_with("bg_") || is_work_item_id(id) || id.starts_with("ct_"))
        .or_else(|| {
            ask.asker_session_id
                .starts_with("ct_")
                .then_some(ask.asker_session_id.as_str())
        })
}

/// The id that an answer to `ask_id` is sent to, given the ask's
/// [`work_prompt_target`]. A worker's question is answered by its own id,
/// because text to the worker's id is a message to it.
pub fn answer_id<'a>(ask_id: &'a str, target: &'a str) -> &'a str {
    if target.starts_with("bg_") {
        ask_id
    } else {
        target
    }
}

pub fn format_full_ask_reminder(ask_id: &str, question: &str, target: Option<&str>) -> String {
    if target.is_some_and(|id| id.starts_with("acc_")) {
        return format!(
            "- Ask id: {}\n  {question}",
            prefrontal_core::wakes::render::sanitize_wake_value(ask_id)
        );
    }
    // A first reminder must still be answerable, including its options. Later
    // reminders use a one-line preview instead of repeating this decision text.
    let shown = question.chars().take(2000).collect::<String>();
    let instruction = match target.map(|target| answer_id(ask_id, target)) {
        // A question that already names its answer call on this target gets no
        // second, differently worded call beside it.
        Some(id) if shown.contains(&format!("work(action=\"prompt\", id=\"{id}\"")) => String::new(),
        Some(id) => format!("\n  Answer with: work(action=\"prompt\", id=\"{id}\", prompt=\"<your answer>\")"),
        None => "\n  Find the item or campaign with work(action=\"list\"), then answer with work(action=\"prompt\", id=\"<item or campaign id>\", prompt=\"<your answer>\")".to_string(),
    };
    format!(
        "- Ask id: {ask_id}\n  Question: {shown}{instruction}{}",
        if question.contains("... [detail truncated]") || question.chars().count() > 2000 {
            target
                .map(|id| format!("\nFull ask: work(action=\"show\", id=\"{id}\")"))
                .unwrap_or_default()
        } else {
            String::new()
        }
    )
}

pub fn parent_ask_decision_details(ask: &AskRequest) -> String {
    let mut details = String::new();
    if let Some(options) = ask.options.as_ref().filter(|options| !options.is_empty()) {
        details.push_str(&format!(
            "\nOptions: {}",
            options
                .iter()
                .map(|option| format!("\"{}\"", option.label))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    for (label, value) in [
        ("Context", ask.context.as_deref()),
        ("Default decision", ask.default_decision.as_deref()),
        ("Why it matters", ask.why_it_matters.as_deref()),
    ] {
        if let Some(value) = value {
            let preview: String = value.chars().take(600).collect();
            let marker = if value.chars().count() > 600 {
                "... [detail truncated]"
            } else {
                ""
            };
            details.push_str(&format!("\n{label}: {preview}{marker}"));
        }
    }
    details
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::ask::types::{RecordAskInput, ResolveUserAskResult};
    use prefrontal_core::effects::store::EffectStore;
    use prefrontal_core::effects::types::{EffectStatus, RecordIntentInput};
    use prefrontal_core_store::{
        dev_descriptor, open_migrated_for_tests, ASK_REMINDER_RESOLVED_REASON,
    };

    const NOW: i64 = 1_700_000_000_000;
    const HEAD: &str = "ses_reminder_head";
    const CAMPAIGN: &str = "ct_reminder_campaign";
    const OWNER_ASK: &str = "owner-loop-ct_reminder_campaign-r1";
    const EFFECT: &str = "renudge-reminder-test";

    struct Fixture {
        store: AlfonsoCoreStore,
        conn: rusqlite::Connection,
        payload: Value,
    }

    fn fixture(ask_id: &str, recipient: &str) -> Fixture {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = prefrontal_test_support::scratch_root().join(format!(
            "ask-reminder-{}-{nonce}-{:?}",
            std::process::id(),
            std::thread::current().id(),
        ));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("store.db");
        let store =
            open_migrated_for_tests(&dev_descriptor("ask-reminder-test", path.to_string_lossy()))
                .unwrap();
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute(
            "INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_session, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since, effective_config_json)
             VALUES (?1, 'spec', 'primary', ?2, '/repo', '{}', '{}', 'synthesize', ?3, ?3, '/repo', 'fixture-project', 0, NULL, json_object('maxPanelSize',5,'iqFloor',json_object('audit',70.0,'designReview',70.0,'diagnose',80.0,'evaluate',60.0,'explain',50.0),'gather',json_object('maxPackageTokens',json_object('audit',48000,'designReview',40000,'diagnose',32000,'evaluate',24000,'explain',12000),'maxSteps',80)))",
            rusqlite::params![CAMPAIGN, HEAD, NOW],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO campaign (campaign_id, phase, created_at, updated_at)
             VALUES (?1, 'synthesize', ?2, ?2)",
            rusqlite::params![CAMPAIGN, NOW],
        )
        .unwrap();
        let input: RecordAskInput = serde_json::from_value(json!({
            "requestID": ask_id, "recipientKind": recipient,
            "askerSessionID": if recipient == "user" { HEAD } else { CAMPAIGN },
            "taskID": if recipient == "user" { None } else { Some(CAMPAIGN) },
            "parentSessionID": if recipient == "user" { None } else { Some(HEAD) },
            "question": "Continue, mint, or park?", "askedAt": NOW,
        }))
        .unwrap();
        AskStore::record(&store, &input).unwrap();
        let payload = json!({
            "target_session_id": HEAD,
            "parts": [{"type": "text", "text": "Continue, mint, or park?"}],
            "ask_reminder": {"asks": [versioned_ask_marker(&AskStore::get(&store, ask_id).unwrap().unwrap(), 1)]},
        });
        store
            .record_intent(
                &RecordIntentInput {
                    effect_id: EFFECT.into(),
                    task_id: None,
                    effect_type: "renudge_parent".into(),
                    target_session: Some(HEAD.into()),
                    owner_provider: "substrate:broca".into(),
                    intent_epoch: 0,
                    transport: Some("in_process".into()),
                    payload_json: payload.to_string(),
                    reconcile_deadline: None,
                },
                NOW,
            )
            .unwrap();
        Fixture {
            store,
            conn,
            payload,
        }
    }

    fn assert_dropped(f: &Fixture) {
        let row = f.store.get_intent(EFFECT).unwrap().unwrap();
        assert_eq!(row.status, EffectStatus::Superseded);
        assert_eq!(
            row.terminal_reason.as_deref(),
            Some(ASK_REMINDER_RESOLVED_REASON)
        );
        assert_eq!(row.settled_at, Some(NOW + 2));
        let payload: Value = serde_json::from_str(&row.payload_json).unwrap();
        assert!(
            payload["ask_reminder"].get("released_at").is_none(),
            "not handed to the host"
        );
    }

    #[test]
    fn ask_reminder_for_superseded_owner_loop_campaign_is_dropped() {
        let f = fixture(OWNER_ASK, "parent_session");
        // The preliminary check passes; supersession on another connection races the
        // actual delivery claim. Leaving the ask unanswered isolates the campaign guard.
        assert!(matches!(
            recheck_ask_reminder(&f.store, EFFECT, &f.payload, NOW + 1).unwrap(),
            AskReminderRecheck::Pending(_)
        ));
        f.conn
            .execute(
                "UPDATE campaign SET phase = 'superseded' WHERE campaign_id = ?1",
                [CAMPAIGN],
            )
            .unwrap();
        assert!(AskStore::get(&f.store, OWNER_ASK)
            .unwrap()
            .unwrap()
            .answered_at
            .is_none());
        assert_eq!(
            AskStore::list_pending_for_user(&f.store, Some(HEAD))
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            release_ask_reminder(&f.store, EFFECT, &f.payload, NOW + 2).unwrap(),
            AskReminderRecheck::Retired
        );
        assert_dropped(&f);
    }

    #[test]
    fn ask_reminder_for_dismissed_ask_is_dropped() {
        let f = fixture("ask_dismissed", "user");
        assert!(matches!(
            recheck_ask_reminder(&f.store, EFFECT, &f.payload, NOW + 1).unwrap(),
            AskReminderRecheck::Pending(_)
        ));
        assert!(matches!(
            AskStore::resolve_user_ask(&f.store, "ask_dismissed", HEAD, None, NOW + 1).unwrap(),
            ResolveUserAskResult::Ok(_)
        ));
        assert!(AskStore::list_pending_for_user(&f.store, Some(HEAD))
            .unwrap()
            .is_empty());
        assert_eq!(
            release_ask_reminder(&f.store, EFFECT, &f.payload, NOW + 2).unwrap(),
            AskReminderRecheck::Retired
        );
        assert_dropped(&f);
    }

    #[test]
    fn ask_reminder_for_still_open_owner_loop_ask_is_delivered() {
        let f = fixture(OWNER_ASK, "parent_session");
        assert_eq!(
            AskStore::list_pending_for_user(&f.store, Some(HEAD))
                .unwrap()
                .len(),
            1
        );
        let AskReminderRecheck::Pending(checked) =
            release_ask_reminder(&f.store, EFFECT, &f.payload, NOW + 2).unwrap()
        else {
            panic!("a still-open ask must be handed to its host")
        };
        assert_eq!(checked["ask_reminder"]["released_at"], NOW + 2);
        assert_eq!(checked["parts"], f.payload["parts"]);
        let row = f.store.get_intent(EFFECT).unwrap().unwrap();
        assert_eq!(row.status, EffectStatus::SentPending);
        assert!(
            row.settled_at.is_none(),
            "host acknowledgement still owns settlement"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&row.payload_json).unwrap(),
            checked
        );
    }

    #[test]
    fn ask_reminder_without_stored_campaign_identity_is_not_misread_as_resolved() {
        let f = fixture("owner-loop-unparseable-mint-r0", "parent_session");
        f.conn
            .execute("UPDATE ask_requests SET task_id=NULL", [])
            .unwrap();
        assert!(matches!(
            release_ask_reminder(&f.store, EFFECT, &f.payload, NOW + 2).unwrap(),
            AskReminderRecheck::Pending(_)
        ));
    }

    #[test]
    fn ask_reminder_for_finished_or_missing_campaign_is_dropped() {
        for change in [
            "UPDATE campaign SET phase = 'done'",
            "UPDATE campaign SET phase = 'failed'",
            "DELETE FROM campaign",
        ] {
            let f = fixture(OWNER_ASK, "parent_session");
            f.conn.execute(change, []).unwrap();
            assert_eq!(
                release_ask_reminder(&f.store, EFFECT, &f.payload, NOW + 2).unwrap(),
                AskReminderRecheck::Retired,
                "{change}",
            );
            assert_dropped(&f);
        }
    }

    #[test]
    fn ask_reminder_campaign_check_and_release_hold_one_write_transaction() {
        let f = fixture(OWNER_ASK, "parent_session");
        let mut payload = f.payload.clone();
        payload["ask_reminder"]["asks"]
            .as_array_mut()
            .unwrap()
            .push(json!({"ask_id": "ask_gone", "question": "Obsolete?"}));
        f.conn
            .execute(
                "UPDATE effect_intent SET payload_json = ?1 WHERE effect_id = ?2",
                rusqlite::params![payload.to_string(), EFFECT],
            )
            .unwrap();
        f.conn.busy_timeout(std::time::Duration::ZERO).unwrap();
        let checked = f
            .store
            .recheck_ask_reminder(EFFECT, NOW + 2, true, |pending| {
                // Rendering happens after the campaign read, immediately before the release
                // stamp. Another connection cannot supersede the campaign in that interval.
                let error = f
                    .conn
                    .execute("UPDATE campaign SET phase = 'superseded'", [])
                    .expect_err("the hand-off must still hold the SQLite write lock");
                assert!(matches!(error, rusqlite::Error::SqliteFailure(code, _)
                if code.code == rusqlite::ErrorCode::DatabaseBusy));
                format_ask_reminders(pending)
            })
            .unwrap();
        let AskReminderRecheck::Pending(checked) = checked else {
            panic!("the campaign stayed open")
        };
        assert_eq!(checked["ask_reminder"]["released_at"], NOW + 2);
        assert_eq!(checked["ask_reminder"]["asks"].as_array().unwrap().len(), 1);
        assert!(!checked["parts"][0]["text"]
            .as_str()
            .unwrap()
            .contains("ask_gone"));
        assert_eq!(
            f.conn
                .execute("UPDATE campaign SET phase = 'superseded'", [])
                .unwrap(),
            1,
            "supersession can commit once hand-off has committed"
        );
    }

    #[test]
    fn ask_reminder_no_longer_outstanding_for_target_is_dropped() {
        for change in [
            "DELETE FROM ask_requests",
            "UPDATE ask_requests SET parent_session_id = 'ses_new_parent'",
            "UPDATE ask_requests SET consumed_at = 1700000000001",
            "UPDATE ask_requests SET auto_proceeded_at = 1700000000001",
            "UPDATE ask_requests SET canceled_at = 1700000000001",
            "UPDATE ask_requests SET answered_at = 1700000000001",
            // A permission ask whose worker moved on (its wait was released).
            "UPDATE ask_requests SET purpose = 'tool_permission', blocking = 0",
        ] {
            let f = fixture("ask_no_longer_outstanding", "parent_session");
            f.conn.execute(change, []).unwrap();
            assert_eq!(
                release_ask_reminder(&f.store, EFFECT, &f.payload, NOW + 2).unwrap(),
                AskReminderRecheck::Retired,
                "{change}"
            );
            assert_dropped(&f);
        }
    }

    #[test]
    fn ask_reminder_for_permission_ask_still_blocking_its_worker_is_delivered() {
        let f = fixture("acc_still_blocking", "parent_session");
        f.conn
            .execute(
                "UPDATE ask_requests SET purpose = 'tool_permission', blocking = 1",
                [],
            )
            .unwrap();
        assert!(matches!(
            release_ask_reminder(&f.store, EFFECT, &f.payload, NOW + 2).unwrap(),
            AskReminderRecheck::Pending(_)
        ));
    }

    #[test]
    fn ask_reminder_release_uses_durable_payload_not_earlier_snapshot() {
        let f = fixture("ask_current", "user");
        let mut earlier = f.payload.clone();
        earlier["ask_reminder"]["asks"][0]["ask_id"] = json!("ask_removed");
        let AskReminderRecheck::Pending(checked) =
            release_ask_reminder(&f.store, EFFECT, &earlier, NOW + 2).unwrap()
        else {
            panic!("the durable ask is still open")
        };
        assert_eq!(checked["ask_reminder"]["asks"][0]["ask_id"], "ask_current");
    }

    fn record_cycle(f: &Fixture, id: &str, now: i64) {
        f.store
            .record_intent(
                &RecordIntentInput {
                    effect_id: id.into(),
                    task_id: None,
                    effect_type: "renudge_parent".into(),
                    target_session: Some(HEAD.into()),
                    owner_provider: "substrate:broca".into(),
                    intent_epoch: 0,
                    transport: Some("in_process".into()),
                    payload_json: f.payload.to_string(),
                    reconcile_deadline: None,
                },
                now,
            )
            .unwrap();
    }

    fn delivered(f: &Fixture, id: &str, now: i64) -> Value {
        let AskReminderRecheck::Pending(payload) =
            release_ask_reminder(&f.store, id, &f.payload, now).unwrap()
        else {
            panic!("{id} should be due at {now}")
        };
        payload
    }

    #[test]
    fn ask_reminders_double_intervals_compact_after_first_and_reset_on_revision() {
        use prefrontal_core_store::{UpdateUserAskInput, UpdateUserAskResult};
        let id = "ask_backoff";
        let mut f = fixture(id, "user");
        let question = format!("{}\nFULL_QUESTION_BODY", "é".repeat(140));
        f.conn.execute("UPDATE ask_requests SET question = ?1, options_json = ?2, default_decision = 'DEFAULT_DECISION' WHERE request_id = ?3",
            rusqlite::params![question, r#"[{"label":"OPTION_ONE"},{"label":"OPTION_TWO"}]"#, id]).unwrap();
        f.payload["parts"][0]["text"] = json!(format!("{question}\nOPTION_ONE\nDEFAULT_DECISION"));
        f.payload["ask_reminder"]["asks"][0] =
            versioned_ask_marker(&AskStore::get(&f.store, id).unwrap().unwrap(), 1);
        f.conn
            .execute(
                "UPDATE effect_intent SET payload_json = ?1 WHERE effect_id = ?2",
                rusqlite::params![f.payload.to_string(), EFFECT],
            )
            .unwrap();
        let mut at = NOW + 180_000;
        let first = delivered(&f, EFFECT, at);
        assert!(first["parts"][0]["text"]
            .as_str()
            .unwrap()
            .contains("FULL_QUESTION_BODY"));
        // A retry of the same delivery neither counts again nor becomes compact.
        assert_eq!(delivered(&f, EFFECT, at + 1)["parts"], first["parts"]);
        assert_eq!(f.store.ask_reminder_state(id).unwrap().unwrap().count, 1);

        // Literal intervals are the oracle, not values calculated by the policy under test.
        for (cycle, interval) in [
            360_000, 720_000, 1_440_000, 2_880_000, 5_760_000, 11_520_000, 23_040_000, 46_080_000,
            86_400_000, 86_400_000,
        ]
        .into_iter()
        .enumerate()
        {
            let ask = AskStore::get(&f.store, id).unwrap().unwrap();
            let state = f.store.ask_reminder_state(id).unwrap().unwrap();
            assert!(
                !state.is_due(&ask, at + interval - 1),
                "cycle {cycle}: too early"
            );
            record_cycle(&f, &format!("early-{cycle}"), at + interval - 1);
            assert_eq!(
                release_ask_reminder(
                    &f.store,
                    &format!("early-{cycle}"),
                    &f.payload,
                    at + interval - 1
                )
                .unwrap(),
                AskReminderRecheck::Retired
            );
            at += interval;
            assert!(state.is_due(&ask, at), "cycle {cycle}: due boundary");
            let effect = format!("cycle-{cycle}");
            record_cycle(&f, &effect, at);
            let payload = delivered(&f, &effect, at);
            let text = payload["parts"][0]["text"].as_str().unwrap();
            let lines = text
                .lines()
                .filter(|line| line.starts_with("- Ask id:"))
                .collect::<Vec<_>>();
            assert_eq!(lines.len(), 1);
            assert_eq!(
                text.lines().count(),
                4,
                "exactly one line per repeated ask: {text}"
            );
            assert!(lines[0].contains(id) && lines[0].contains(&"é".repeat(120)));
            assert!(lines[0].contains(&format!("age: {}m", (at - NOW) / 60_000)));
            for omitted in [
                "FULL_QUESTION_BODY",
                "OPTION_ONE",
                "OPTION_TWO",
                "DEFAULT_DECISION",
            ] {
                assert!(
                    !payload.to_string().contains(omitted),
                    "repeat leaked {omitted}"
                );
            }
            if cycle == 1 {
                let path = f.conn.path().unwrap().to_owned();
                drop(f.store);
                f.store =
                    open_migrated_for_tests(&dev_descriptor("ask-reminder-test", path)).unwrap();
                assert_eq!(
                    f.store.ask_reminder_state(id).unwrap().unwrap().count,
                    3,
                    "restart must retain backoff"
                );
            }
        }
        let update = UpdateUserAskInput {
            request_id: id.into(),
            asker_session_id: HEAD.into(),
            question: "Revised first line\nREVISED_BODY".into(),
            options: Some(serde_json::from_value(json!([{"label":"REVISED_OPTION"}])).unwrap()),
            default_decision: Some("REVISED_DEFAULT".into()),
            context: None,
            why_it_matters: None,
            reversibility: None,
            scope: None,
            material_damage: None,
            answer_kind: None,
            urgency: None,
            silence_policy: None,
            attachments: None,
            artifact_ids: None,
            at: at + 1,
        };
        assert!(matches!(
            f.store.update_user_ask(&update, 1024).unwrap(),
            UpdateUserAskResult::Updated(_)
        ));
        assert_eq!(f.store.ask_reminder_state(id).unwrap().unwrap().count, 0);
        // Revise while a wake already naming the old ask is waiting in core.
        record_cycle(&f, "revision-wake", at + 2);
        let revised = delivered(&f, "revision-wake", at + 2);
        let text = revised["parts"][0]["text"].as_str().unwrap();
        for included in ["REVISED_BODY", "REVISED_OPTION", "REVISED_DEFAULT"] {
            assert!(text.contains(included), "{text}");
        }
        let ask = AskStore::get(&f.store, id).unwrap().unwrap();
        let state = f.store.ask_reminder_state(id).unwrap().unwrap();
        assert_eq!(state.count, 1);
        assert!(!state.is_due(&ask, at + 2 + 360_000 - 1));
        assert!(state.is_due(&ask, at + 2 + 360_000));
    }

    #[test]
    fn ask_deadline_warning_bypasses_backoff_once() {
        let f = fixture("ask_deadline", "user");
        let deadline = NOW + 600_000;
        f.conn.execute("UPDATE ask_requests SET silence_policy_json = ?1, reminder_count = 8, last_reminded_at = ?2",
            rusqlite::params![json!({"mode":"veto_window","waitUntil":deadline,"effectiveAutonomy":0.5}).to_string(), NOW]).unwrap();
        let ask = AskStore::get(&f.store, "ask_deadline").unwrap().unwrap();
        let state = f.store.ask_reminder_state("ask_deadline").unwrap().unwrap();
        assert!(!state.is_due(&ask, deadline - 30_001));
        let AskReminderRecheck::Pending(payload) =
            release_ask_reminder(&f.store, EFFECT, &f.payload, deadline - 30_000).unwrap()
        else {
            panic!("the final deadline warning must bypass reminder backoff")
        };
        assert!(payload["parts"][0]["text"]
            .as_str()
            .unwrap()
            .contains("auto-proceed deadline imminent"));
        let state = f.store.ask_reminder_state("ask_deadline").unwrap().unwrap();
        assert!(
            !state.is_due(&ask, deadline - 1),
            "only one deadline warning"
        );
        AskStore::mark_auto_proceeded(&f.store, "ask_deadline", deadline).unwrap();
        assert_eq!(
            release_ask_reminder(&f.store, EFFECT, &f.payload, deadline + 1).unwrap(),
            AskReminderRecheck::Retired
        );
    }

    #[test]
    fn decision_framing_edits_without_revision_bump_reset_reminders() {
        let f = fixture("ask_framing", "user");
        delivered(&f, EFFECT, NOW);
        for (index, change) in [
            "UPDATE ask_requests SET options_json = '[{\"label\":\"new option\"}]'",
            "UPDATE ask_requests SET default_decision = 'new default'",
            "UPDATE ask_requests SET question = 'new question'",
        ]
        .into_iter()
        .enumerate()
        {
            f.conn.execute(change, []).unwrap();
            let state = f.store.ask_reminder_state("ask_framing").unwrap().unwrap();
            assert_eq!(state.count, 0);
            assert_eq!(state.last_reminded_at, None);
            let effect = format!("framing-{index}");
            record_cycle(&f, &effect, NOW + 1 + index as i64);
            let payload = delivered(&f, &effect, NOW + 1 + index as i64);
            assert_eq!(payload["ask_reminder"]["asks"][0]["full"], true);
            let text = payload["parts"][0]["text"].as_str().unwrap();
            let expected = ["new option", "new default", "new question"][index];
            assert!(
                text.contains(expected),
                "changed framing must be rendered: {text}"
            );
        }
    }
}
