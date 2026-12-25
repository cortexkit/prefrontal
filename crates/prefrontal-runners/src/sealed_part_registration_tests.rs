//! The pass against a real store and the replies that Agents and Projects
//! recorded for `agent.set_data_refs`.

use std::sync::{Arc, Mutex};

use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, runner_history_release::HistoryPart,
};
use prefrontal_test_support::ScratchDir;
use serde_json::{json, Value};

use super::*;
use crate::entorhinal_sessions::request_bytes;
use crate::history_part_release::run_part_release_pass;

const SAMPLES: &str =
    include_str!("../../../test-vectors/ento-agent-data-refs-v1/set-data-refs.json");
/// The Fonso of the recorded replies.
const FONSO: &str = "agent_0000000000000042";
const THALAMUS: &str = "thalamus-harness";

fn samples() -> Vec<Value> {
    serde_json::from_str(SAMPLES).unwrap()
}

fn text<'a>(sample: &'a Value, member: &str) -> &'a str {
    sample[member].as_str().unwrap()
}

type Reply = Result<Vec<u8>, ErrorBody>;

/// What the transport hands on for a recorded case.
fn recorded(case: &str) -> Reply {
    let samples = samples();
    let sample = samples.iter().find(|s| s["case"] == case).unwrap();
    let bytes = text(sample, "reply_bytes").as_bytes().to_vec();
    match text(sample, "outcome") {
        "response" => Ok(bytes),
        "error" => Err(serde_json::from_slice(&bytes).unwrap()),
        other => panic!("unknown outcome {other}"),
    }
}

/// Agents and Projects: a recorded case for each call, then success.
#[derive(Default)]
struct Registry {
    away: bool,
    next: Mutex<Vec<Reply>>,
    requests: Mutex<Vec<Value>>,
}

#[async_trait::async_trait]
impl SessionService for Registry {
    async fn data_refs_advertised(&self) -> bool {
        !self.away
    }

    async fn call(&self, method: &str, params: Value) -> Reply {
        let count = params["refs"].as_array().unwrap().len();
        self.requests
            .lock()
            .unwrap()
            .push(serde_json::from_slice(&request_bytes(method, params)).unwrap());
        let mut next = self.next.lock().unwrap();
        if !next.is_empty() {
            return next.remove(0);
        }
        let mut reply: Value = serde_json::from_slice(&recorded("set")?).unwrap();
        reply["result"]["count"] = json!(count);
        Ok(serde_json::to_vec(&reply).unwrap())
    }
}

impl Registry {
    fn answers(&self, replies: impl IntoIterator<Item = Reply>) {
        self.next.lock().unwrap().extend(replies);
    }

    /// The lists sent since the last look, each as `kind/ref`.
    fn sent(&self) -> Vec<Vec<String>> {
        std::mem::take(&mut *self.requests.lock().unwrap())
            .iter()
            .map(|request| {
                assert_eq!(request["method"], SET_DATA_REFS);
                assert_eq!(request["params"]["agent_id"], FONSO);
                request["params"]["refs"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| format!("{}/{}", text(r, "ref_kind"), text(r, "ref")))
                    .collect()
            })
            .collect()
    }
}

struct World {
    scratch: ScratchDir,
    store: Option<AlfonsoCoreStore>,
    registry: Registry,
    registrar: Registrar,
}

impl World {
    fn new() -> Self {
        let mut world = Self {
            scratch: ScratchDir::new("sealed-part-registration"),
            store: None,
            registry: Registry::default(),
            registrar: Registrar::default(),
        };
        world.restart();
        world
    }

    fn restart(&mut self) {
        self.store = None;
        let path = self.scratch.path().join("core.sqlite");
        self.store = Some(
            open_migrated_for_tests(&dev_descriptor(
                "sealed-part-registration",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        self.registrar = Registrar::default();
    }

    fn store(&self) -> &AlfonsoCoreStore {
        self.store.as_ref().unwrap()
    }

    fn sql(&self, sql: &str) {
        self.store()
            .with_board_write_for_test(|c| c.execute_batch(sql))
            .unwrap();
    }

    /// A sealed switch out of `session`. `parts` are (store, locator).
    fn switched(&self, epoch: i64, session: &str, phase: &str, parts: &[(&str, &str)]) {
        let parts: Vec<_> = parts
            .iter()
            .map(|(store, locator)| {
                json!({
                    "store": store, "locator": locator, "incarnation": "one", "position": "end",
                    "first": 1, "tag_before": 0,
                    "through": {"ordinal": 5, "mid": "m5", "tag_checkpoint": 5},
                })
            })
            .collect();
        let sealed =
            json!({"parts": parts, "fits": true, "through": {"mid": "new", "source_entry": 9}});
        let source = json!({
            "agent_id": FONSO, "harness": "opencode2", "native_session": session,
            "runner_module": THALAMUS, "project_root": "/project", "model": null, "plan": null,
            "plan_identity": "", "host_started_at_ms": null, "adopted_at_ms": 1,
        });
        self.store()
            .with_board_write_for_test(|c| {
                c.execute(
                    "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,
                        target_harness,target_model_json,phase,state,history,sealed_json)
                     VALUES('switch-'||?1,?2,?3,?1,'claude-code','{}',?4,
                        CASE ?4 WHEN 'open' THEN 'running' ELSE 'done' END,'sealed',?5)",
                    rusqlite::params![epoch, FONSO, source.to_string(), phase, sealed.to_string()],
                )
            })
            .unwrap();
    }

    async fn pass(&mut self, now: i64) -> RegistrationPass {
        let store = self.store.as_ref().unwrap();
        self.registrar.run_pass(store, &self.registry, now).await
    }

    /// The lists that a pass at `now` sent.
    async fn sent_at(&mut self, now: i64) -> Vec<Vec<String>> {
        self.pass(now).await;
        self.registry.sent()
    }
}

const THREE: [(&str, &str); 3] = [("broca", "p-2"), (THALAMUS, "h-1"), ("broca", "p-1")];
const THREE_SENT: [&str; 3] = [
    "broca-sealed-part/p-1",
    "broca-sealed-part/p-2",
    "thalamus-sealed-part/h-1",
];

#[tokio::test]
async fn every_recorded_exchange_goes_through_the_request_writer_and_the_reply_reader() {
    let mut replayed = 0;
    for sample in samples() {
        if sample["case"] == "capability" {
            continue;
        }
        let case = text(&sample, "case");
        let request: Value = serde_json::from_str(text(&sample, "request_bytes")).unwrap();
        let refs: Vec<DataRef> = serde_json::from_value(request["params"]["refs"].clone()).unwrap();
        let registry = Registry::default();
        registry.answers([recorded(case)]);
        let answer = set_data_refs(&registry, text(&request["params"], "agent_id"), &refs).await;
        assert_eq!(*registry.requests.lock().unwrap(), [request], "{case}");
        let reply: Value = serde_json::from_str(text(&sample, "reply_bytes")).unwrap();
        match answer {
            Ok(changed) => assert_eq!(reply["result"]["changed"], changed, "{case}"),
            Err(error) => {
                assert_eq!(reply["code"], error.code, "{case}");
                assert_eq!(reply.get("detail"), error.detail.as_ref(), "{case}");
            }
        }
        replayed += 1;
    }
    assert_eq!(replayed, 8);

    // An answer for another list says nothing about this one.
    let registry = Registry::default();
    registry.answers([recorded("set"), recorded("clear")]);
    for (agent, refs) in [(FONSO, vec![]), ("agent_00000000000000ff", vec![])] {
        let error = set_data_refs(&registry, agent, &refs).await.unwrap_err();
        assert_eq!(error.code, "invalid_reply");
    }
}

#[test]
fn only_a_registry_that_declares_the_recorded_capability_is_called() {
    let samples = samples();
    let provides = &samples[0]["capabilities"]["provides"];
    let catalog = |module: &str, provides: &Value| {
        let mut entry = subc_control::CatalogEntry::new(module, vec![], vec![]);
        entry.capabilities = Some(
            serde_json::from_value(json!({
                "provides": provides, "requires": [], "must_never_reach": [],
            }))
            .unwrap(),
        );
        CatalogList {
            generation: 1,
            modules: vec![entry],
            subc_ops: vec![],
        }
    };
    assert!(advertised(&catalog("entorhinal", provides)));
    assert!(!advertised(&catalog(
        "entorhinal",
        &json!(["agent-identity/v1"])
    )));
    assert!(!advertised(&catalog("plexus", provides)));
}

#[test]
fn the_copied_samples_are_unchanged() {
    use sha2::{Digest, Sha256};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/ento-agent-data-refs-v1");
    let sha = |name: &str| {
        format!(
            "{:x}",
            Sha256::digest(std::fs::read(root.join(name)).unwrap())
        )
    };
    assert_eq!(
        sha("SHA256SUMS"),
        "17a2ee44e2b773dac787c9cd50ec437b27abc773146210674f2d44971d3a0181"
    );
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut listed = 0;
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(sha(name), digest, "{name}");
        listed += 1;
    }
    assert_eq!(listed, 2);
}

#[tokio::test]
async fn a_committed_switch_is_sent_once_and_a_restart_sends_nothing() {
    let mut world = World::new();
    world.switched(1, "ses_a", "open", &THREE);
    assert!(world.sent_at(1).await.is_empty());

    world.sql("UPDATE runner_head_harness_switch SET phase='committed',state='done'");
    world.registry.answers([recorded("set")]);
    assert_eq!(world.sent_at(2).await, [THREE_SENT]);
    assert!(world.sent_at(3).await.is_empty());
    world.restart();
    assert!(world.sent_at(i64::MAX / 2).await.is_empty());
}

#[tokio::test]
async fn two_chats_of_one_fonso_make_one_list() {
    let mut world = World::new();
    world.switched(1, "ses_a", "committed", &[(THALAMUS, "first-chat")]);
    // The same chat again: its longer list starts with the earlier one.
    world.switched(
        2,
        "ses_b",
        "committed",
        &[(THALAMUS, "first-chat"), ("broca", "first-chat-2")],
    );
    world.switched(7, "ses_x", "committed", &[(THALAMUS, "another-chat")]);
    assert_eq!(
        world.sent_at(1).await,
        [[
            "broca-sealed-part/first-chat-2",
            "thalamus-sealed-part/another-chat",
            "thalamus-sealed-part/first-chat",
        ]]
    );
}

#[tokio::test]
async fn a_deleted_part_leaves_the_list() {
    let mut world = World::new();
    world.switched(1, "ses_a", "committed", &THREE);
    assert_eq!(world.sent_at(1).await.len(), 1);
    world.sql(&format!(
        "INSERT INTO runner_history_part_release(store,locator,incarnation,agent_id,request_key,
            requested_at_ms,next_attempt_at_ms)
         VALUES('broca','p-1','one','{FONSO}','key',1,1)"
    ));
    // Asking for the deletion changes nothing yet.
    assert!(world.sent_at(2).await.is_empty());
    let deleted = run_part_release_pass(world.store(), 3, |row| async move {
        assert_eq!(
            row.part,
            HistoryPart {
                store: "broca".into(),
                locator: "p-1".into(),
                incarnation: "one".into(),
            }
        );
        Some(Ok(true))
    })
    .await;
    assert_eq!(deleted.released, 1);
    assert_eq!(
        world.sent_at(4).await,
        [["broca-sealed-part/p-2", "thalamus-sealed-part/h-1"]]
    );
    assert!(world.sent_at(5).await.is_empty());
}

#[tokio::test]
async fn a_lost_answer_is_repeated_with_growing_pauses() {
    let mut world = World::new();
    world.switched(1, "ses_a", "committed", &THREE);
    let lost = || Err(ErrorBody::new("timeout", "no answer in time"));
    world
        .registry
        .answers([lost(), lost(), recorded("set-again")]);
    let sent = vec![THREE_SENT.map(str::to_owned).to_vec()];
    for (at, expected) in [
        (10, true),
        (1_009, false),
        (1_010, true),
        (3_009, false),
        (3_010, true),
        (i64::MAX / 2, false),
    ] {
        let list = world.sent_at(at).await;
        assert_eq!(
            list,
            if expected { sent.clone() } else { vec![] },
            "at {at}"
        );
    }
}

#[tokio::test]
async fn a_fonso_held_elsewhere_or_unknown_is_not_asked_for_again() {
    for case in ["held-elsewhere", "archived", "unknown-agent"] {
        let mut world = World::new();
        world.switched(1, "ses_a", "committed", &THREE);
        world.registry.answers([recorded(case)]);
        assert_eq!(world.sent_at(1).await.len(), 1, "{case}");
        assert!(world.sent_at(i64::MAX / 2).await.is_empty(), "{case}");
        world.restart();
        assert!(world.sent_at(i64::MAX / 2).await.is_empty(), "{case}");
    }
}

#[tokio::test]
async fn an_open_move_or_a_starting_registry_is_waited_for() {
    for case in ["move-in-progress", "hub-not-ready"] {
        let mut world = World::new();
        world.switched(1, "ses_a", "committed", &THREE);
        world.registry.answers([recorded(case)]);
        assert_eq!(world.pass(1).await.deferred, 1, "{case}");
        assert_eq!(world.pass(1_001).await.registered, 1, "{case}");
        assert_eq!(world.registry.sent().len(), 2, "{case}");
    }
}

#[tokio::test]
async fn nothing_is_sent_without_the_capability_and_pauses_end_when_it_comes() {
    let mut world = World::new();
    world.switched(1, "ses_a", "committed", &THREE);
    world.registry.away = true;
    assert!(world.sent_at(1).await.is_empty());
    world.registry.away = false;
    world
        .registry
        .answers((0..12).map(|_| Err(ErrorBody::new("internal", "broken"))));
    // Each failed try doubles the pause.
    let mut now = 2;
    for attempt in 0..12 {
        assert_eq!(world.sent_at(now).await.len(), 1, "try {attempt}");
        now += retry_delay_ms(FIRST_RETRY_MS, attempt);
    }
    now -= retry_delay_ms(FIRST_RETRY_MS, 11) - 1;
    assert!(world.sent_at(now).await.is_empty());
    world.registry.away = true;
    assert!(world.sent_at(now).await.is_empty());
    world.registry.away = false;
    assert_eq!(world.sent_at(now).await, [THREE_SENT]);
}

#[tokio::test]
async fn a_list_that_would_be_too_short_is_not_sent() {
    for broken in [
        "UPDATE runner_head_harness_switch SET sealed_json=NULL WHERE source_epoch=2",
        "UPDATE runner_head_harness_switch SET sealed_json=replace(sealed_json,'broca','another')
         WHERE source_epoch=2",
    ] {
        let mut world = World::new();
        world.switched(1, "ses_a", "committed", &[(THALAMUS, "h-1")]);
        world.switched(2, "ses_b", "committed", &THREE);
        world.sql(broken);
        assert_eq!(world.pass(1).await.deferred, 1, "{broken}");
        assert!(world.registry.sent().is_empty(), "{broken}");
    }
}

#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Line(String);
        impl tracing::field::Visit for Line {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0 += &format!("{}={value:?} ", field.name());
            }
        }
        let mut line = Line(String::new());
        event.record(&mut line);
        self.0.lock().unwrap().push(line.0);
    }
}

#[tokio::test]
async fn the_log_gets_one_line_for_each_new_code() {
    let mut world = World::new();
    world.switched(1, "ses_a", "committed", &THREE);
    let failed = |code: &str| Err(ErrorBody::new(code, "failed"));
    world.registry.answers([
        failed("timeout"),
        failed("timeout"),
        failed("internal"),
        failed("internal"),
        recorded("move-in-progress"),
        recorded("hub-not-ready"),
        recorded("unknown-agent"),
    ]);
    let warnings = Warnings::default();
    let _guard = tracing::subscriber::set_default(warnings.clone());
    for pass in 0..10 {
        world.pass(pass * 1_000_000_000).await;
    }
    assert_eq!(world.registry.sent().len(), 7);
    let lines = warnings.0.lock().unwrap();
    assert_eq!(lines.len(), 3, "{lines:?}");
    assert!(lines[0].contains("code=\"timeout\""), "{lines:?}");
    assert!(lines[1].contains("code=\"internal\""), "{lines:?}");
    assert!(lines[2].contains("doesn't know this Fonso"), "{lines:?}");
}

/// The clock stands still while anything runs, so only the signal can start the
/// second pass before the next regular look.
#[tokio::test(start_paused = true)]
async fn the_list_goes_out_at_the_start_and_as_soon_as_a_change_is_signalled() {
    let world = World::new();
    world.switched(1, "ses_a", "committed", &[(THALAMUS, "h-1")]);
    let started = tokio::time::Instant::now();
    tokio::select! {
        () = follow(world.store(), &world.registry) => unreachable!("it runs until it is dropped"),
        () = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(world.registry.sent(), [["thalamus-sealed-part/h-1"]]);
            world.switched(2, "ses_b", "committed", &THREE);
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(world.registry.sent().is_empty());
            changed();
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(world.registry.sent(), [THREE_SENT]);
        } => {}
    }
    assert!(started.elapsed() < LOOK_EVERY);
}
