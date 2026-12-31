//! Moves that leave a chat's older messages in sealed parts, as the app sees
//! them: which pairs are offered, what the list says about each, and the kind of
//! switch the start then opens.

use super::*;

const HARNESSES: [&str; 5] = ["opencode2", "claude-code", "antigravity", "pi", "broca"];

/// Both runners as they declare once every pair works with sealed history.
fn all_pairs() -> Value {
    let thalamus = &HARNESSES[..4];
    let within: Vec<Value> = thalamus
        .iter()
        .flat_map(|from| {
            thalamus
                .iter()
                .filter(move |to| *to != from)
                .map(move |to| json!({"from": from, "to": to}))
        })
        .collect();
    json!({
        "capabilities": ["adopt", "plans"],
        "majors": [{"version": "llm-runner/v1", "ops": ["session.adopt", "session.baseline"]}],
        "extensions": ["harness.host_start"],
        "harness_move": {
            "format": "harness-move/v1", "exports": HARNESSES, "imports": HARNESSES, "within": within,
        },
    })
}

pub(crate) struct Sealing {
    pub source: Value,
    pub destination: Value,
    pub history: Choice,
    /// Whether the owners still serve the calls that only a copy needs.
    pub copies: bool,
    /// A harness whose module fails to say what it declares, or never answers.
    pub silent: Option<(&'static str, Silence)>,
    /// A module that is still starting, so the catalog doesn't list it yet.
    pub starting: Option<&'static str>,
}

#[derive(Clone, Copy)]
pub(crate) enum Silence {
    Fails,
    Hangs,
}

impl Sealing {
    pub(crate) fn new() -> Self {
        Self {
            source: all_pairs(),
            destination: all_pairs(),
            history: Ok(SwitchHistory::Sealed),
            copies: true,
            silent: None,
            starting: None,
        }
    }
}

#[subc_client_rs::async_trait]
impl StartReads for Sealing {
    async fn agent_where(&self, _: &str) -> Result<AgentWhere, String> {
        Ok(AgentWhere::Ready)
    }

    async fn head_choices(&self, _: Harness, _: &Model) -> Result<bool, String> {
        Ok(true)
    }

    async fn catalog(&self) -> Result<CatalogList, String> {
        let mut catalog = owner_catalog();
        if !self.copies {
            for (module, op) in [
                (0, "harness_move.translate"),
                (0, "harness_move.install_view"),
                (2, "session.import"),
            ] {
                let ops = catalog["modules"][module]["control_ops"].as_array_mut();
                ops.unwrap().retain(|name| name != op);
            }
        }
        if let Some(id) = self.starting {
            let modules = catalog["modules"].as_array_mut().unwrap();
            modules.retain(|module| module["module_id"] != id);
        }
        Ok(serde_json::from_value(catalog).unwrap())
    }

    async fn runner_describe(&self, _: &RunnerHeadBinding) -> Result<Value, String> {
        Ok(self.source.clone())
    }

    async fn destination_describe(&self, _: Harness) -> Result<Value, String> {
        Ok(self.destination.clone())
    }

    async fn history(&self, _: &RunnerHeadBinding, to: Harness) -> Result<Choice, String> {
        match self.silent.filter(|(harness, _)| *harness == to.name()) {
            Some((_, Silence::Fails)) => return Err("the module is restarting".into()),
            Some((_, Silence::Hangs)) => std::future::pending().await,
            None => {}
        }
        Ok(self.history)
    }
}

fn fixture(source: &str) -> crate::CoreHandler {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    seed_source(&handler.state().unwrap().store, source);
    handler
}

/// A chat that switched with sealed history before.
pub(crate) fn commit_sealed_switch(store: &AlfonsoCoreStore) {
    commit_switch_with_parts(
        store,
        json!([{
            "store": THALAMUS, "locator": "part", "incarnation": "one", "position": "at-5",
            "first": 1, "tag_before": 0, "through": {"ordinal": 5, "mid": "m5", "tag_checkpoint": 5},
        }]),
    );
}

fn commit_switch_with_parts(store: &AlfonsoCoreStore, parts: Value) {
    let source = json!(store.runner_head_binding(AGENT).unwrap().unwrap()).to_string();
    let sealed = json!({
        "fits": true, "through": {"mid": "m9", "source_entry": 9}, "parts": parts,
    });
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,
                    source_epoch,target_harness,target_model_json,phase,state,history,sealed_json)
                 VALUES('earlier',?1,?2,1,'claude-code','{}','committed','done','sealed',?3)",
                rusqlite::params![AGENT, source, sealed.to_string()],
            )
        })
        .unwrap();
}

async fn listed(store: &AlfonsoCoreStore, reads: &dyn StartReads) -> Vec<Value> {
    targets(store, json!({"agentId": AGENT}), reads)
        .await
        .unwrap()["targets"]
        .as_array()
        .unwrap()
        .clone()
}

fn entry<'a>(list: &'a [Value], harness: &str) -> &'a Value {
    list.iter()
        .find(|entry| entry["harness"] == harness)
        .unwrap_or_else(|| panic!("{harness} isn't listed"))
}

async fn start_with(
    store: &AlfonsoCoreStore,
    params: Value,
    reads: &dyn StartReads,
) -> Reply<Value> {
    AppSwitchOps {
        store,
        signal_switch_driver: &|_| {},
    }
    .start(params, reads)
    .await
}

/// A start from an app that showed the notice.
async fn start(store: &AlfonsoCoreStore, harness: &str, reads: &dyn StartReads) -> Reply<Value> {
    let mut params = start_params(harness);
    params["noticeShown"] = json!(true);
    start_with(store, params, reads).await
}

#[tokio::test]
async fn a_sealed_move_is_offered_from_and_to_every_harness_and_starts_sealed() {
    for source in HARNESSES {
        let handler = fixture(source);
        let list = listed(&handler.state().unwrap().store, &Sealing::new()).await;
        assert_eq!(list.len(), HARNESSES.len());
        for target in HARNESSES {
            let what = format!("{source} -> {target}");
            let entry = entry(&list, target);
            if source == target {
                assert_eq!(entry["reason"], "same_harness", "{what}");
                assert!(entry.get("history").is_none(), "{what}");
                continue;
            }
            assert_eq!(entry["offered"], true, "{what}: {entry}");
            assert_eq!(entry["history"], "sealed", "{what}");
            assert_eq!(entry["notice"], FIRST_SEALED_NOTICE, "{what}");

            let fresh = fixture(source);
            let store = &fresh.state().unwrap().store;
            start(store, target, &Sealing::new()).await.unwrap();
            let row = store.latest_app_runner_head_switch(AGENT).unwrap().unwrap();
            assert_eq!(row.history, SwitchHistory::Sealed, "{what}");
            assert_eq!(row.app.unwrap().step, SwitchStep::Seal, "{what}");
        }
    }
}

#[tokio::test]
async fn a_sealed_move_needs_the_pair_from_the_runners_that_make_it() {
    // The messages travel in a package that the first runner exports and the second
    // one imports. One module can also name a pair of its own harnesses.
    for (source, target, side, lists) in [
        ("pi", "opencode2", "source", &["exports", "within"][..]),
        ("antigravity", "broca", "source", &["exports"]),
        ("antigravity", "broca", "destination", &["imports"]),
        ("broca", "pi", "source", &["exports", "within"]),
        ("broca", "claude-code", "destination", &["imports"]),
        ("opencode2", "broca", "source", &["exports"]),
    ] {
        let what = format!("{source} -> {target} without {lists:?}");
        let handler = fixture(source);
        let store = &handler.state().unwrap().store;
        let mut reads = Sealing::new();
        let describe = if side == "source" {
            &mut reads.source
        } else {
            &mut reads.destination
        };
        for list in lists {
            describe["harness_move"][list] = json!([]);
        }
        let refusal = start(store, target, &reads).await.unwrap_err();
        assert_eq!(refusal.0, "harness_unsupported", "{what}");
        assert_no_switch_or_hold(store);
    }
}

/// Thalamus lists the pairs away from Pi and Antigravity only by what it exports
/// and imports.
#[tokio::test]
async fn thalamus_moves_between_all_its_harnesses_as_it_declares() {
    let describe: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/thalamus-sealed-history-describe-v5.5/with-sealed-history.json"
    ))
    .unwrap();
    for source in &HARNESSES[..4] {
        let handler = fixture(source);
        let mut reads = Sealing::new();
        reads.source = describe.clone();
        reads.destination = describe.clone();
        let list = listed(&handler.state().unwrap().store, &reads).await;
        for target in HARNESSES[..4].iter().filter(|target| *target != source) {
            let entry = entry(&list, target);
            assert_eq!(entry["offered"], true, "{source} -> {target}: {entry}");
        }
    }
}

/// A new Pi chat starts with its first message, so Pi's `role.describe` doesn't
/// list `harness.host_start`. For a chat that a switch brings, the call is answered.
#[tokio::test]
async fn a_declared_pair_needs_no_listed_host_start() {
    for (source, target) in [("opencode2", "pi"), ("broca", "pi")] {
        let handler = fixture(source);
        let store = &handler.state().unwrap().store;
        let mut reads = Sealing::new();
        reads.destination["extensions"] = json!([]);
        let list = listed(store, &reads).await;
        assert_eq!(entry(&list, target)["offered"], true, "{source}");
        start(store, target, &reads).await.unwrap();
    }
}

#[test]
fn a_copy_to_a_declared_pair_needs_no_listed_host_start() {
    let mut describe = compatible_destination_describe(Harness::Antigravity);
    describe["extensions"] = json!([]);
    describe["harness_move"] = all_pairs()["harness_move"].clone();
    assert!(thalamus_can_adopt(
        &describe,
        "opencode2",
        Harness::Antigravity
    ));
    describe.as_object_mut().unwrap().remove("harness_move");
    assert!(!thalamus_can_adopt(
        &describe,
        "opencode2",
        Harness::Antigravity
    ));
}

#[tokio::test]
async fn the_limits_are_announced_only_before_the_first_sealed_move() {
    let handler = fixture("opencode2");
    let store = &handler.state().unwrap().store;
    let copied = listed(store, &FakeReads::new()).await;
    let copy = entry(&copied, "claude-code");
    assert_eq!(copy["history"], "copy");
    assert!(copy.get("notice").is_none());

    // An app that can't show them can't start the first one.
    for shown in [None, Some(false)] {
        let mut params = start_params("claude-code");
        if let Some(shown) = shown {
            params["noticeShown"] = json!(shown);
        }
        let refused = start_with(store, params, &Sealing::new())
            .await
            .unwrap_err();
        assert_eq!(refused.0, "switch_notice_required");
    }
    assert!(store
        .open_runner_head_switch_for_agent(AGENT)
        .unwrap()
        .is_none());

    commit_sealed_switch(store);
    let list = listed(store, &Sealing::new()).await;
    let again = entry(&list, "claude-code");
    assert_eq!(again["history"], "sealed");
    assert!(again.get("notice").is_none());
    start_with(store, start_params("claude-code"), &Sealing::new())
        .await
        .unwrap();
}

/// A switch that found nothing closed took nothing away, so the next one may be
/// the first that does.
#[tokio::test]
async fn the_limits_are_still_announced_after_a_move_without_parts() {
    let handler = fixture("opencode2");
    let store = &handler.state().unwrap().store;
    commit_switch_with_parts(store, json!([]));
    let list = listed(store, &Sealing::new()).await;
    assert_eq!(entry(&list, "claude-code")["notice"], FIRST_SEALED_NOTICE);
    let refused = start_with(store, start_params("claude-code"), &Sealing::new())
        .await
        .unwrap_err();
    assert_eq!(refused.0, "switch_notice_required");
    start(store, "claude-code", &Sealing::new()).await.unwrap();
}

#[tokio::test]
async fn a_chat_that_cant_leave_its_parts_is_refused_by_name_and_never_copied() {
    use HistoryRefusal::*;
    for refusal in [
        SourceCannotSeal,
        DestinationCannotSeal,
        DestinationCannotReadParts,
        SourceOutdated,
        DestinationOutdated,
        CompactionProviderCannotFollow,
    ] {
        for source in ["opencode2", "broca"] {
            let handler = fixture(source);
            let store = &handler.state().unwrap().store;
            let reads = Sealing {
                history: Err(refusal),
                ..Sealing::new()
            };
            let list = listed(store, &reads).await;
            let listed = entry(&list, "claude-code");
            assert_eq!(listed["offered"], false);
            assert_eq!(listed["reason"], refusal.code());
            assert_eq!(
                start(store, "claude-code", &reads).await.unwrap_err().0,
                refusal.code()
            );
            assert_no_switch_or_hold(store);
        }
    }
}

#[tokio::test]
async fn the_status_counts_sealed_messages_only_while_it_seals() {
    use prefrontal_core_store::runner_head::switch_harness::app::{SealedFreezeReply, SwitchCall};
    let handler = fixture("opencode2");
    let store = &handler.state().unwrap().store;
    start(store, "claude-code", &Sealing::new()).await.unwrap();
    let id = store
        .latest_app_runner_head_switch(AGENT)
        .unwrap()
        .unwrap()
        .id;
    let read = || status(store, json!({"agentId": AGENT})).unwrap()["switch"].take();
    assert_eq!(read()["step"], "seal");
    assert!(store
        .mark_app_runner_head_switch_call_attempted(&id, SwitchCall::Freeze, 11)
        .unwrap());
    let answer = |reply| {
        assert!(store.record_sealed_freeze_reply(&id, reply, 12).unwrap());
    };
    answer(SealedFreezeReply::Sealing {
        done: 41_000,
        total: 64_000,
    });
    let sealing = read();
    assert_eq!(
        sealing["steps"][0],
        json!({"name": "seal", "state": "running", "progress": {"done": 41_000, "total": 64_000}})
    );
    let names: Vec<_> = sealing["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|step| step["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "seal",
            "hold",
            "wrap_up",
            "export",
            "import",
            "check",
            "move_memory",
            "first_view",
            "start",
            "leave"
        ]
    );
    assert!(sealing["steps"][2].get("progress").is_none());

    answer(SealedFreezeReply::Busy(None));
    let held = read();
    assert_eq!(held["step"], "hold");
    assert_eq!(held["steps"][0], json!({"name": "seal", "state": "done"}));
}

#[tokio::test]
async fn a_pair_that_seals_needs_none_of_the_calls_of_a_copy() {
    for (source, target) in [
        ("opencode2", "claude-code"),
        ("opencode2", "broca"),
        ("claude-code", "broca"),
        ("broca", "opencode2"),
    ] {
        let mut reads = Sealing {
            copies: false,
            ..Sealing::new()
        };
        let sealing = fixture(source);
        let store = &sealing.state().unwrap().store;
        assert_eq!(entry(&listed(store, &reads).await, target)["offered"], true);
        start(store, target, &reads).await.unwrap();

        // Without sealing, a pair that can be copied still needs those calls.
        // Model Runner's chats can't be copied at all, and Claude Code's not to it.
        reads.history = Ok(SwitchHistory::Copy);
        let copying = fixture(source);
        let store = &copying.state().unwrap().store;
        let expected = if source == "broca" || (source, target) == ("claude-code", "broca") {
            "harness_unsupported"
        } else {
            "move_unavailable"
        };
        let list = listed(store, &reads).await;
        assert_eq!(entry(&list, target)["reason"], expected);
        assert_eq!(start(store, target, &reads).await.unwrap_err().0, expected);
        assert_no_switch_or_hold(store);
    }
}

#[tokio::test]
async fn a_module_that_is_still_starting_is_named() {
    for (source, target, module) in [
        ("claude-code", "broca", "broca"),
        ("broca", "opencode2", "thalamus-harness"),
        ("pi", "claude-code", "magic-context"),
    ] {
        let handler = fixture(source);
        let store = &handler.state().unwrap().store;
        let reads = Sealing {
            starting: Some(module),
            ..Sealing::new()
        };
        let refusal = start(store, target, &reads).await.unwrap_err();
        assert_eq!(refusal.0, "move_unavailable", "{source} -> {target}");
        assert_eq!(refusal.1.unwrap()["module"], json!({"id": module}));
        assert_no_switch_or_hold(store);
    }
}

#[tokio::test(start_paused = true)]
async fn a_pair_nobody_answers_for_is_left_out_and_the_others_are_served() {
    for silence in [Silence::Fails, Silence::Hangs] {
        for source in ["opencode2", "broca"] {
            let handler = fixture(source);
            let store = &handler.state().unwrap().store;
            let reads = Sealing {
                silent: Some(("claude-code", silence)),
                ..Sealing::new()
            };
            let asked = tokio::time::Instant::now();
            let list = listed(store, &reads).await;
            assert!(asked.elapsed() <= TARGET_HISTORY_WAIT + Duration::from_millis(10));
            let offered: Vec<_> = list
                .iter()
                .filter(|entry| entry["offered"] == true)
                .map(|entry| entry["harness"].as_str().unwrap())
                .collect();
            let expected: Vec<_> = HARNESSES
                .into_iter()
                .filter(|name| *name != source && *name != "claude-code")
                .collect();
            assert_eq!(offered, expected);
            assert!(!list.iter().any(|entry| entry["harness"] == "claude-code"));

            let refusal = start(store, "claude-code", &reads).await.unwrap_err();
            assert_eq!(refusal.0, "move_check_unavailable");
            assert_no_switch_or_hold(store);
        }
    }
}

/// Whatever a runner lists, a whole chat can be copied only out of OpenCode 2 and
/// Claude Code. A chat on another harness can move only when its older messages can
/// stay where they are.
#[tokio::test]
async fn a_chat_that_cant_be_copied_is_offered_nothing_when_it_cant_seal() {
    for source in ["pi", "antigravity", "broca"] {
        for describe in [all_pairs(), compatible_destination_describe(Harness::Pi)] {
            let handler = fixture(source);
            let store = &handler.state().unwrap().store;
            let reads = Sealing {
                source: describe.clone(),
                destination: describe,
                history: Ok(SwitchHistory::Copy),
                ..Sealing::new()
            };
            for listed in listed(store, &reads).await {
                assert_eq!(listed["offered"], false, "{source}: {listed}");
            }
            assert_eq!(
                start(store, "claude-code", &reads).await.unwrap_err().0,
                "harness_unsupported"
            );
            assert_no_switch_or_hold(store);
        }
    }
}
