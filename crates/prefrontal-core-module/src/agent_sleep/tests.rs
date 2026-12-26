use std::path::PathBuf;

use prefrontal_core_store::{
    dev_descriptor,
    inbox::{DndLayerKey, MoveHoldOwner},
    open_migrated_for_tests, ScratchDir,
};

use super::*;

const APP_SERVER: &str = "example-chat-views";
const NOW: i64 = 1_798_000_000_000;

fn store(name: &str) -> AlfonsoCoreStore {
    let scratch = ScratchDir::new(name);
    let path = scratch.join("store.db");
    let store = open_migrated_for_tests(&dev_descriptor(name, path.to_string_lossy()))
        .unwrap()
        .with_test_scratch(scratch);
    for (agent, session) in [
        ("agent_example_sleeper", "ses_sleeper"),
        ("agent_example_waker", "ses_waker"),
    ] {
        store
            .register_inbox_test_head(agent, "opencode2", session)
            .unwrap();
    }
    store
}

fn hold(store: &AlfonsoCoreStore, agent: &str, until: Option<i64>, owner: MoveHoldOwner) {
    store
        .inbox_dnd_set_for(&DndLayerKey::MoveHold(agent.into()), until, NOW, owner)
        .unwrap()
        .unwrap();
}

fn caller(module: &str) -> Principal {
    Principal::Reserved {
        module_id: module.into(),
    }
}

fn chat(session: &str) -> Value {
    json!({"runner": "thalamus-harness", "harness": "opencode2", "session": session})
}

async fn ask(store: &AlfonsoCoreStore, from: Option<Principal>, params: Value, now: i64) -> Value {
    let modules = std::future::ready(Ok::<_, ()>(vec![
        json!({"module_id":APP_SERVER,"capabilities":{"provides":["app-server/v1"]}}),
    ]));
    match read(store, from.as_ref(), modules, params, now).await {
        Ok(result) => json!({"result": result}),
        Err(error) => json!({"error": error}),
    }
}

#[tokio::test]
async fn the_samples_are_the_operations_answers() {
    let store = &store("agent-sleep-samples");
    hold(store, "agent_example_sleeper", None, MoveHoldOwner::Person);
    let folder =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-sleep-v1");
    let update = std::env::var_os("UPDATE_AGENT_SLEEP_VECTORS").is_some();
    for (file, params, expected) in [
        (
            "asleep",
            chat("ses_sleeper"),
            json!({"result": {"asleep": true, "since_ms": NOW}}),
        ),
        (
            "awake",
            chat("ses_waker"),
            json!({"result": {"asleep": false}}),
        ),
        (
            "without-a-fonso",
            chat("ses_nobody"),
            json!({"result": {"asleep": false}}),
        ),
        (
            "wrong-request",
            json!({"session": "ses_sleeper"}),
            json!({"error": {"code": "invalid_params",
                "message": "The request has missing or invalid fields."}}),
        ),
    ] {
        let reply = ask(store, Some(caller(APP_SERVER)), params.clone(), NOW + 1).await;
        assert_eq!(reply, expected, "{file}");
        let sample = json!({"request": {"method": METHOD, "params": params}, "reply": reply});
        let text = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        let path = folder.join(format!("{file}.json"));
        if update {
            std::fs::write(&path, &text).unwrap();
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text, "{file}");
    }
    for other in [
        None,
        Some(Principal::Direct),
        Some(caller("another-module")),
    ] {
        let refused = ask(store, other, chat("ses_sleeper"), NOW + 1).await;
        assert_eq!(refused["error"]["code"], "occipital_required");
    }
}

#[tokio::test]
async fn only_the_persons_sleep_counts() {
    let store = &store("agent-sleep-other-holds");
    let asleep = |now| async move {
        ask(store, Some(caller(APP_SERVER)), chat("ses_waker"), now).await["result"]["asleep"]
            .take()
    };
    let waker = "agent_example_waker";
    for layer in [DndLayerKey::UserFleet, DndLayerKey::UserAgent(waker.into())] {
        store
            .inbox_dnd_set_for(&layer, None, NOW, MoveHoldOwner::Person)
            .unwrap()
            .unwrap();
    }
    hold(store, waker, Some(NOW + 1_000), MoveHoldOwner::Restart);
    hold(store, waker, None, MoveHoldOwner::Move);
    assert_eq!(asleep(NOW + 1).await, false);

    hold(store, waker, None, MoveHoldOwner::Person);
    assert_eq!(asleep(NOW + 1).await, true);
    store
        .inbox_dnd_clear_for(
            &DndLayerKey::MoveHold(waker.into()),
            NOW + 2,
            MoveHoldOwner::Person,
        )
        .unwrap();
    assert_eq!(asleep(NOW + 3).await, false);
}

/// A message kept for a chat that the Fonso has left goes to its present chat,
/// so the Fonso's Sleep holds it too.
#[tokio::test]
async fn an_older_chat_of_a_sleeping_fonso_is_asleep() {
    let store = &store("agent-sleep-older-chats");
    hold(store, "agent_example_sleeper", None, MoveHoldOwner::Person);
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO runner_head_harness_switch(switch_id,agent_id,target_harness,target_model_json,
                    source_binding_json,source_epoch,destination_binding_json,phase,state)
                 VALUES('switch','agent_example_sleeper','opencode2','{}',?1,1,'{}','committed','done')",
                [json!({"runner_module":"thalamus-harness","harness":"claude-code",
                    "native_session":"ses_before_the_switch"})
                .to_string()],
            )?;
            c.execute(
                "INSERT INTO entorhinal_head_session_end(agent_id,residence_epoch,harness,native_session,queued_at_ms)
                 VALUES('agent_example_sleeper',1,'opencode2','ses_before_the_restart',1)",
                [],
            )
        })
        .unwrap();
    for (harness, session, asleep) in [
        ("claude-code", "ses_before_the_switch", true),
        ("opencode2", "ses_before_the_switch", false),
        ("opencode2", "ses_before_the_restart", true),
    ] {
        let params = json!({"runner":"thalamus-harness","harness":harness,"session":session});
        let reply = ask(store, Some(caller(APP_SERVER)), params, NOW + 1).await;
        assert_eq!(
            reply["result"]["asleep"], asleep,
            "{harness} {session}: {reply}"
        );
    }
}
