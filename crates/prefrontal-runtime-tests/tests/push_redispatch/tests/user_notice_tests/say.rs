use std::time::Duration;

use super::{acknowledge, lab_phone, rig, Rig, Roster};
use crate::callosum_consumer::{PushTargetsLookup, PushTargetsLookupFuture};
use crate::push_sender::{PushFuture, PushKind, PushSubmission, PushTransport};
use crate::say::Caller;
use base64::Engine;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use subc_protocol::scope::ScopeStamp;

const MACHINE: &str = "machine-from-hello";
const SAMPLE_JSON: &str = "agent-message-push-samples.json";

struct SampleRoster(Roster);
impl PushTargetsLookup for SampleRoster {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        self.0.read()
    }
    fn machine_id(&self) -> Option<String> {
        Some(MACHINE.into())
    }
}

async fn fixture(name: &str) -> (Rig, ScopeStamp) {
    let mut rig = rig(name, &[("phone-a", "A")]).await;
    rig.manager.configure_push_sender_transport_for_test(
        Arc::new(SampleRoster(Roster(Mutex::new(vec![lab_phone(
            "phone-a", "A", 1,
        )])))),
        rig.transport.clone(),
    );
    acknowledge(&rig, "phone-a").await;
    let stamp = register_head(
        &rig,
        "0123456789abcdef0123456789abcdef",
        "head-a",
        "broca:session-1",
    );
    (rig, stamp)
}

fn register_head(rig: &Rig, head_ref: &str, agent: &str, session: &str) -> ScopeStamp {
    rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap().execute(
        "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
         VALUES (?1,'head',1,'broca',?2,?3,0,0)", [head_ref, agent, session],
    ).unwrap();
    serde_json::from_value(json!({"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},
        "ref":head_ref,"scope_epoch":1,"kind":"head","owner_authorized":true,"attributes":{"agent_id":agent}})).unwrap()
}

async fn send(rig: &Rig, scope: &ScopeStamp, call_key: &str, args: Value, now: i64) -> Value {
    rig.manager
        .say_call(
            Caller {
                scope: Some(scope),
                call_key,
                session: "session-1",
                harness: "broca",
                runner: Some("broca"),
                project_id: None,
                folder: None,
                display: None,
            },
            args,
            now,
            &rig.manager.core_display_port(),
        )
        .await
}

async fn next_push(rig: &Rig) -> PushSubmission {
    next_pushes(rig, 1).await.pop().unwrap()
}

async fn next_pushes(rig: &Rig, count: usize) -> Vec<PushSubmission> {
    let mut submissions = Vec::new();
    for _ in 0..160 {
        submissions.extend(rig.transport.take());
        if submissions.len() >= count {
            assert_eq!(submissions.len(), count);
            return submissions;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("expected {count} pushes, got {}", submissions.len());
}

fn notice_for(rig: &Rig, key: &str) -> Option<prefrontal_core_store::user_notice::UserNotice> {
    rig.manager
        .store
        .get_user_notice_by_key("agent", "head-a", key)
        .unwrap()
}

fn assert_sent(result: &Value) {
    assert_eq!(result["content"][0]["text"], "sent", "{result}");
}

#[tokio::test(start_paused = true)]
async fn attention_say_records_inline_delivery_without_alerting() {
    use cortexkit_presence::{Summary, Watching, Where};
    use prefrontal_core_store::user_notice::SayNoticeDelivery;

    let (rig, scope) = fixture("say-inline").await;
    let now = 100;
    let call_key = "inline-call";
    rig.manager.status_line_holder().presence.set_get_for_test(
        Summary {
            location: Where::Computer,
            watching: vec![Watching {
                agent_id: "head-a".into(),
                shows_inline: vec!["agent_message".into()],
                seen_at_ms: now,
            }],
        },
        now + 1_000,
    );
    assert_sent(
        &send(
            &rig,
            &scope,
            call_key,
            json!({"text":"Already visible in chat", "level":"attention", "key":"inline"}),
            now,
        )
        .await,
    );
    let conn = rusqlite::Connection::open(rig._dir.join("store.sqlite")).unwrap();
    let decision: (String, i64) = conn
        .query_row(
            "SELECT deliver,decided_at_ms FROM push_presence_delivery
             WHERE kind='agent_message' AND agent_id='head-a'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(decision, ("none".into(), now));

    let row = notice_for(&rig, "inline").unwrap();
    let say = rig
        .manager
        .store
        .say_notice_for_update(row.id, row.update_count)
        .unwrap()
        .unwrap();
    assert_eq!(say.deliver, SayNoticeDelivery::None);
    assert!(rig
        .manager
        .store
        .schedule_user_notice_attention(|| now)
        .unwrap()
        .is_none());
    assert!(rig.transport.take().is_empty());
}

#[tokio::test(start_paused = true)]
async fn say_tool_retry_refusal_and_notice_levels() {
    let (rig, scope) = fixture("say-levels").await;
    let first = send(
        &rig,
        &scope,
        "chat",
        json!({"text":"Chat", "key":"chat"}),
        100,
    )
    .await;
    assert_sent(&first);
    assert!(notice_for(&rig, "chat").is_none());
    assert_eq!(
        send(
            &rig,
            &scope,
            "chat",
            json!({"text":"Changed", "level":"urgent", "key":"chat"}),
            100
        )
        .await,
        first
    );
    assert!(notice_for(&rig, "chat").is_none());
    assert_sent(
        &send(
            &rig,
            &scope,
            "info",
            json!({"text":"Info", "level":"info", "key":"info"}),
            100,
        )
        .await,
    );
    assert_eq!(notice_for(&rig, "info").unwrap().delivered_severity, "info");
    let result = send(
        &rig,
        &scope,
        "refuse",
        json!({"text":"Bad media", "level":"urgent", "key":"bad",
        "media":[{"url":"https://example.invalid"},{"repo":"unregistered","pr":1}]}),
        100,
    )
    .await;
    assert_eq!(result["errorCode"], "say_pr_diff_unsupported");
    assert_eq!(
        result["structuredContent"],
        json!({"repo":"unregistered","pr":1})
    );
    assert!(notice_for(&rig, "bad").is_none());
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(rig.transport.take().is_empty());
}

#[tokio::test(start_paused = true)]
async fn say_tool_real_handler_push_samples() {
    let (keyed, scope) = fixture("say-keyed").await;
    assert_sent(
        &send(
            &keyed,
            &scope,
            "key-start",
            json!({"text":"**Release** is blocked", "level":"attention", "key":"release"}),
            100,
        )
        .await,
    );
    let first = next_push(&keyed).await;
    let request = first.request().unwrap();
    assert_eq!(request["params"]["kind"], "notice");
    assert_eq!(request["params"]["interruption_level"], "active");
    let p = super::plaintext(&first);
    assert_eq!(p["kind"], "agent_message");
    assert_eq!(p["key"], "release");
    assert_eq!(p["excerpt"], "Release is blocked");
    assert_eq!(first.collapse_id, "m:k:f927131a1dd494e1482b2c09de6eab0d");

    // Use the same proposed millisecond to make a missing monotonic stamp fail.
    assert_sent(
        &send(
            &keyed,
            &scope,
            "key-escalation",
            json!({"text":"Needs approval now", "level":"urgent", "key":"release"}),
            100,
        )
        .await,
    );
    let escalation = next_push(&keyed).await;
    assert_eq!(escalation.collapse_id, first.collapse_id);
    let request = escalation.request().unwrap();
    assert_eq!(request["params"]["kind"], "notice");
    assert_eq!(request["params"]["interruption_level"], "time-sensitive");
    assert!(super::plaintext(&escalation)["eventAtMs"].as_i64() > p["eventAtMs"].as_i64());
    let row = notice_for(&keyed, "release").unwrap();
    assert_eq!(row.update_count, 2);
    assert_eq!(row.delivered_severity, "urgent");

    assert_sent(
        &send(
            &keyed,
            &scope,
            "key-done",
            json!({"text":"Released", "done":true, "key":"release"}),
            100,
        )
        .await,
    );
    let done = next_push(&keyed).await;
    let retract = super::plaintext(&done);
    assert_eq!(retract["agentMessageId"], first.collapse_id);
    assert_eq!(done.collapse_id, first.collapse_id);
    assert_eq!(retract["kind"], "retraction");
    assert!(retract["eventAtMs"].as_i64() > super::plaintext(&escalation)["eventAtMs"].as_i64());
    assert_eq!(notice_for(&keyed, "release").unwrap().state, "resolved");

    let (other, scope) = fixture("say-other").await;
    assert_sent(
        &send(
            &other,
            &scope,
            "no-key",
            json!({"text":"Attention without a key", "level":"attention"}),
            100,
        )
        .await,
    );
    let unkeyed = next_push(&other).await;
    assert_eq!(unkeyed.collapse_id, "m:f32f554fcee576af8563b05539683049");
    assert!(super::plaintext(&unkeyed).get("key").is_none());
    assert_sent(
        &send(
            &other,
            &scope,
            "urgent",
            json!({"text":"Urgent without a key", "level":"urgent"}),
            100,
        )
        .await,
    );
    let urgent = next_push(&other).await;
    assert_eq!(super::plaintext(&urgent)["level"], "urgent");

    for (call_key, key) in [("summary-1", "audit"), ("summary-2", "publish")] {
        assert_sent(
            &send(
                &other,
                &scope,
                call_key,
                json!({"text":"Review needed", "level":"attention", "key":key}),
                200,
            )
            .await,
        );
    }
    assert!(other.transport.take().is_empty());
    assert_eq!(
        other
            .manager
            .run_user_notice_push_pass_when_due(|| 3_600_101)
            .await,
        1
    );
    let summary = next_push(&other).await;
    assert_eq!(super::plaintext(&summary)["kind"], "notice_summary");
    assert_eq!(super::plaintext(&summary)["count"], 2);

    let (rapid, scope) = fixture("say-rapid").await;
    assert_sent(
        &send(
            &rapid,
            &scope,
            "rapid-1",
            json!({"text":"Building", "level":"urgent", "key":"build"}),
            100,
        )
        .await,
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_sent(
        &send(
            &rapid,
            &scope,
            "rapid-2",
            json!({"text":"Build needs input", "level":"urgent", "key":"build"}),
            1_100,
        )
        .await,
    );
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert!(rapid.transport.take().is_empty());
    let coalesced = next_push(&rapid).await;
    assert_eq!(super::plaintext(&coalesced)["callKey"], "rapid-2");
    assert_sent(
        &send(
            &rapid,
            &scope,
            "rapid-3",
            json!({"text":"Still waiting", "level":"urgent", "key":"build"}),
            4_200,
        )
        .await,
    );
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(rapid.transport.take().is_empty());

    let (desktop, scope) = fixture("say-desktop").await;
    desktop
        .manager
        .status_line_holder()
        .presence
        .set_get_for_test(
            cortexkit_presence::Summary {
                location: cortexkit_presence::Where::Computer,
                watching: vec![],
            },
            10_000,
        );
    assert_sent(
        &send(
            &desktop,
            &scope,
            "desktop",
            json!({"text":"Desktop only", "level":"urgent", "key":"desktop"}),
            100,
        )
        .await,
    );
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(desktop.transport.take().is_empty());
    let row = notice_for(&desktop, "desktop").unwrap();
    assert_eq!(
        desktop
            .manager
            .store
            .say_notice_for_update(row.id, row.update_count)
            .unwrap()
            .unwrap()
            .deliver,
        prefrontal_core_store::user_notice::SayNoticeDelivery::Desktop
    );

    let mut samples = Vec::new();
    let mut envelopes = Vec::new();
    for (tag, submission) in [
        ("attention_with_key", first),
        ("attention_without_key", unkeyed),
        ("urgent", urgent),
        ("key_update_escalation", escalation),
        ("key_update_coalesced", coalesced),
        ("key_retraction", done),
        ("attention_summary", summary),
    ] {
        let plaintext = super::plaintext(&submission);
        assert_eq!(plaintext["machineId"], MACHINE);
        samples.push(
            json!({"tag":tag, "plaintext":plaintext, "submit":submission.request().unwrap()}),
        );
        envelopes.push(submission);
    }
    samples.push(json!({"tag":"desktop", "deliver":"desktop", "submit":null}));
    compare_or_save(samples, envelopes);
}

#[tokio::test(start_paused = true)]
async fn say_same_key_from_two_heads_keeps_distinct_collapse_ids() {
    let (rig, head_a) = fixture("say-collapse-by-agent").await;
    let head_b = register_head(
        &rig,
        "4123456789abcdef0123456789abcdef",
        "head-b",
        "broca:session-2",
    );
    assert_sent(
        &send(
            &rig,
            &head_a,
            "a-attention",
            json!({"text":"First", "key":"release", "level":"attention"}),
            100,
        )
        .await,
    );
    let first = next_push(&rig).await;
    assert_sent(
        &send(
            &rig,
            &head_b,
            "b-urgent",
            json!({"text":"Second", "key":"release", "level":"urgent"}),
            4_000,
        )
        .await,
    );
    let second = next_push(&rig).await;
    assert_eq!(super::plaintext(&first)["agentId"], "head-a");
    assert_eq!(super::plaintext(&second)["agentId"], "head-b");
    assert_ne!(first.collapse_id, second.collapse_id);
    assert!(first.collapse_id.len() <= 64 && second.collapse_id.len() <= 64);

    assert_sent(
        &send(
            &rig,
            &head_a,
            "a-urgent",
            json!({"text":"Escalated", "key":"release", "level":"urgent"}),
            8_000,
        )
        .await,
    );
    let updated = next_push(&rig).await;
    assert_sent(
        &send(
            &rig,
            &head_a,
            "a-done",
            json!({"text":"Done", "key":"release", "done":true}),
            12_000,
        )
        .await,
    );
    let cleared = next_push(&rig).await;
    assert_eq!(updated.collapse_id, first.collapse_id);
    assert_eq!(cleared.collapse_id, first.collapse_id);
    assert_eq!(
        super::plaintext(&cleared)["agentMessageId"],
        first.collapse_id
    );
}

#[test]
fn say_retraction_survives_restart_before_its_timer_runs() {
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};

    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
    };
    let original = runtime();
    let (rig, alert) = original.block_on(async {
        let (rig, scope) = fixture("say-retraction-restart").await;
        assert_sent(
            &send(
                &rig,
                &scope,
                "urgent",
                json!({"text":"Blocked", "key":"release", "level":"urgent"}),
                100,
            )
            .await,
        );
        let alert = next_push(&rig).await;
        assert_sent(
            &send(
                &rig,
                &scope,
                "done",
                json!({"text":"Done", "key":"release", "done":true}),
                4_000,
            )
            .await,
        );
        assert_eq!(notice_for(&rig, "release").unwrap().state, "resolved");
        (rig, alert)
    });
    // Drop the timer and release the old writer lease before reopening the file.
    drop(original);
    let Rig {
        _dir,
        manager,
        vault,
        transport,
        roster,
    } = rig;
    drop(manager);
    assert!(transport.take().is_empty());

    runtime().block_on(async {
        let path = _dir.join("store.sqlite");
        let store = open_migrated_for_tests(&dev_descriptor(
            "say-retraction-restart",
            path.to_string_lossy(),
        ))
        .unwrap();
        let mut restarted = crate::manager_runtime::ManagerRuntime::new_for_tests(
            Arc::new(store),
            _dir.join("subc.json"),
            path,
            _dir.join("project"),
        );
        restarted.push_auth().replace_vault_for_test(vault);
        let resumed_transport = Arc::new(super::Transport::default());
        restarted.configure_push_sender_transport_for_test(roster, resumed_transport.clone());
        assert_eq!(restarted.redispatch_due_pushes(6_999).await, 0);
        assert!(resumed_transport.take().is_empty());
        assert_eq!(restarted.redispatch_due_pushes(7_000).await, 1);
        let sent = resumed_transport.take();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].collapse_id, alert.collapse_id);
        assert_eq!(super::plaintext(&sent[0])["kind"], "retraction");
        assert_eq!(restarted.redispatch_due_pushes(7_000).await, 0);
    });
}

#[tokio::test(start_paused = true)]
async fn say_retraction_retries_only_temporary_failures_and_stops_when_reopened() {
    let (mut rig, scope) = fixture("say-retraction-retry").await;
    rig.roster
        .0
        .lock()
        .unwrap()
        .push(lab_phone("phone-b", "B", 1));
    rig.manager
        .configure_push_sender_transport_for_test(rig.roster.clone(), rig.transport.clone());
    acknowledge(&rig, "phone-b").await;
    assert_sent(
        &send(
            &rig,
            &scope,
            "urgent",
            json!({"text":"Blocked", "key":"release", "level":"urgent"}),
            100,
        )
        .await,
    );
    let alerts = next_pushes(&rig, 2).await;
    let failed = super::target_of("phone-b");
    rig.transport
        .retryable
        .lock()
        .unwrap()
        .insert(failed.clone());
    *rig.transport.retryable_reply.lock().unwrap() = Some(json!({
        "ok": false, "retryable": true, "error": "upstream_unavailable", "retry_after_ms": 91_000
    }));

    assert_sent(
        &send(
            &rig,
            &scope,
            "done",
            json!({"text":"Done", "key":"release", "done":true}),
            4_000,
        )
        .await,
    );
    assert_eq!(rig.manager.dispatch_say_retractions(7_000).await, 1);
    let attempts = rig.transport.take();
    assert_eq!(attempts.len(), 2);
    assert!(attempts
        .iter()
        .all(|sent| sent.collapse_id == alerts[0].collapse_id));
    rig.transport.retryable.lock().unwrap().clear();
    assert_eq!(rig.manager.dispatch_say_retractions(97_999).await, 0);
    assert_eq!(rig.manager.dispatch_say_retractions(98_000).await, 1);
    let retried = rig.transport.take();
    assert_eq!(retried.len(), 1);
    assert_eq!(retried[0].target_x25519_pubkey_hex, failed);
    assert_eq!(retried[0].collapse_id, alerts[0].collapse_id);

    rig.transport.retryable.lock().unwrap().insert(failed);
    assert_sent(
        &send(
            &rig,
            &scope,
            "done-again",
            json!({"text":"Still clear", "key":"release", "done":true}),
            100_000,
        )
        .await,
    );
    assert_eq!(rig.manager.dispatch_say_retractions(103_000).await, 1);
    assert_eq!(rig.transport.take().len(), 2);
    assert_sent(
        &send(
            &rig,
            &scope,
            "reopened",
            json!({"text":"Reopened", "key":"release", "level":"info"}),
            110_000,
        )
        .await,
    );
    assert_eq!(notice_for(&rig, "release").unwrap().state, "unread");
    assert_eq!(rig.manager.dispatch_say_retractions(194_000).await, 0);
    assert!(rig.transport.take().is_empty());
    assert!(rig
        .manager
        .store
        .due_say_retractions(i64::MAX, 10)
        .unwrap()
        .is_empty());
}

/// While a phone keeps failing (here the vault cannot seal for any phone), a
/// retraction is retried on the alert retry schedule, 30 s doubling up to 15
/// minutes, not once a minute for as long as the failure lasts. 24 hours after
/// the condition cleared, the retraction is dropped.
#[tokio::test(start_paused = true)]
async fn say_retraction_backs_off_and_expires_while_a_phone_keeps_failing() {
    const MINUTE: i64 = 60_000;
    let (rig, scope) = fixture("say-retraction-backoff").await;
    assert_sent(
        &send(
            &rig,
            &scope,
            "urgent",
            json!({"text":"Blocked", "key":"release", "level":"urgent"}),
            100,
        )
        .await,
    );
    next_push(&rig).await;
    rig.vault
        .down
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let cleared_at = 4_000;
    assert_sent(
        &send(
            &rig,
            &scope,
            "done",
            json!({"text":"Done", "key":"release", "done":true}),
            cleared_at,
        )
        .await,
    );
    let due_at = || {
        let jobs = rig.manager.store.due_say_retractions(i64::MAX, 10).unwrap();
        assert_eq!(jobs.len(), 1);
        jobs[0].due_at_ms
    };

    // One dispatch pass a minute for two hours. Each attempt moves the due
    // time; record how long it waits after the attempt.
    let start = due_at();
    let mut waits = Vec::new();
    let mut now = start;
    while now <= start + 120 * MINUTE {
        let before = due_at();
        rig.manager.dispatch_say_retractions(now).await;
        let after = due_at();
        if after != before {
            waits.push(after - now);
        }
        now += MINUTE;
    }
    assert_eq!(
        waits,
        [
            30_000, 60_000, 120_000, 240_000, 480_000, 900_000, 900_000, 900_000, 900_000, 900_000,
            900_000, 900_000
        ]
    );
    assert!(
        rig.transport.take().is_empty(),
        "no phone can be sealed for"
    );

    // Still kept just before the window ends, dropped once it has passed.
    rig.manager
        .dispatch_say_retractions(cleared_at + 24 * 60 * MINUTE - 1)
        .await;
    due_at();
    rig.manager
        .dispatch_say_retractions(cleared_at + 24 * 60 * MINUTE)
        .await;
    assert!(rig
        .manager
        .store
        .due_say_retractions(i64::MAX, 10)
        .unwrap()
        .is_empty());
}

fn compare_or_save(samples: Vec<Value>, envelopes: Vec<PushSubmission>) {
    use sha2::{Digest, Sha256};
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/agent-message-push-v1");
    let path = dir.join(SAMPLE_JSON);
    if let Some(output) = std::env::var_os("UPDATE_AGENT_MESSAGE_PUSH_SAMPLES") {
        let output = if output == "1" { path } else { output.into() };
        std::fs::write(
            output,
            serde_json::to_string_pretty(&samples).unwrap() + "\n",
        )
        .unwrap();
        return;
    }
    let manifest = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    for file in [SAMPLE_JSON, "README.md"] {
        let digest = Sha256::digest(std::fs::read(dir.join(file)).unwrap());
        let expected = format!("{digest:x}  {file}");
        assert!(manifest.lines().any(|line| line == expected));
    }
    let mut saved: Vec<Value> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(saved.len(), samples.len());
    for (sample, mut envelope) in saved.iter_mut().zip(envelopes) {
        envelope.sealed_payload = base64::engine::general_purpose::STANDARD
            .decode(
                sample["submit"]["params"]["sealed_payload_base64"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap();
        assert_eq!(super::plaintext(&envelope), sample["plaintext"]);
    }
    for (saved, mut current) in saved.into_iter().zip(samples) {
        if !current["submit"].is_null() {
            current["submit"]["params"]["sealed_payload_base64"] =
                saved["submit"]["params"]["sealed_payload_base64"].clone();
        }
        assert_eq!(saved, current);
    }
}

/// `say_call` asks the store whether the head is a probe. A read that fails
/// says nothing about the head: the call is refused as retryable, not as a
/// probe, and that refusal is not kept as the call's reply, so the runner's
/// retry of the same call sends the message once the store reads again.
#[tokio::test(start_paused = true)]
async fn a_failed_probe_read_is_not_reported_as_a_probe_refusal() {
    static DENIED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let (rig, scope) = fixture("say-probe-read").await;
    let args = json!({"text":"Build finished", "level":"info"});
    rig.manager
        .store
        .deny_sql_table_read("runner_head_binding", &DENIED);
    let during = send(&rig, &scope, "probe-read", args.clone(), 100).await;
    rig.manager.store.clear_sql_fault();
    assert!(
        DENIED.load(std::sync::atomic::Ordering::SeqCst) > 0,
        "the probe check read runner_head_binding"
    );
    assert!(
        !during.to_string().contains("probe agent"),
        "an ordinary head was told it is a probe: {during}"
    );
    assert_eq!(during["errorCode"], "say_reply_unavailable", "{during}");
    assert_eq!(
        rig.manager
            .store
            .say_tool_reply(&crate::say::message_id(
                "head-a",
                Some("broca"),
                "probe-read"
            ))
            .unwrap(),
        None,
        "the failed read must not become the call's reply"
    );

    let retried = send(&rig, &scope, "probe-read", args, 101).await;
    assert_sent(&retried);
}

/// Records what is sent, and holds the first retraction until the test
/// releases it.
#[derive(Default)]
struct HeldRetraction {
    sent: Mutex<Vec<PushSubmission>>,
    held: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl PushTransport for HeldRetraction {
    fn submit<'a>(&'a self, submission: PushSubmission) -> PushFuture<'a, Value> {
        let retraction = submission.kind == PushKind::Retraction;
        self.sent.lock().unwrap().push(submission);
        Box::pin(async move {
            if retraction {
                self.held.notify_one();
                self.release.notified().await;
            }
            json!({"ok": true})
        })
    }
}

async fn wait_for_pushes(transport: &HeldRetraction, count: usize) {
    for _ in 0..160 {
        if transport.sent.lock().unwrap().len() >= count {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("expected {count} pushes");
}

/// A `say` is stored at once, even while a retraction for its key is on the way
/// to the phone. Its alert still comes after that retraction, which would take
/// it off the phone otherwise.
#[tokio::test(start_paused = true)]
async fn a_condition_reported_again_during_its_retraction_alerts_after_it() {
    let (mut rig, scope) = fixture("say-reopened-in-flight").await;
    let transport = Arc::new(HeldRetraction::default());
    rig.manager
        .configure_push_sender_transport_for_test(rig.roster.clone(), transport.clone());
    let red = json!({"text":"The build is red", "key":"build", "level":"urgent"});
    assert_sent(&send(&rig, &scope, "red", red.clone(), 100).await);
    wait_for_pushes(&transport, 1).await;

    let done = json!({"text":"The build is green", "key":"build", "done":true});
    assert_sent(&send(&rig, &scope, "green", done, 10_000).await);
    transport.held.notified().await;

    let again = tokio::time::timeout(
        Duration::from_secs(60),
        send(&rig, &scope, "red-again", red, 20_000),
    )
    .await
    .expect("say waited for the retraction's submission");
    assert_sent(&again);
    tokio::time::sleep(crate::say::push::KEY_QUIET * 3).await;
    assert_eq!(transport.sent.lock().unwrap().len(), 2);
    transport.release.notify_one();
    wait_for_pushes(&transport, 3).await;

    let sent = transport.sent.lock().unwrap();
    let kinds: Vec<_> = sent.iter().map(|push| push.kind).collect();
    assert_eq!(
        kinds,
        [
            PushKind::AgentMessage,
            PushKind::Retraction,
            PushKind::AgentMessage
        ]
    );
    let event = |push: &PushSubmission| super::plaintext(push)["eventAtMs"].as_i64().unwrap();
    assert!(event(&sent[1]) < event(&sent[2]));
}
