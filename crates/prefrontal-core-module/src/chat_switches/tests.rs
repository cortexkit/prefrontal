use std::path::PathBuf;

use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

use super::*;

const AGENT: &str = "agent_example_switches";
const APP_SERVER: &str = "example-chat-views";

fn store(name: &str) -> AlfonsoCoreStore {
    let scratch = ScratchDir::new(name);
    let path = scratch.join("store.db");
    open_migrated_for_tests(&dev_descriptor(name, path.to_string_lossy()))
        .unwrap()
        .with_test_scratch(scratch)
}

fn caller(module: &str) -> Principal {
    Principal::Reserved {
        module_id: module.into(),
    }
}

fn modules() -> impl Future<Output = Result<Vec<Value>, ()>> {
    std::future::ready(Ok(vec![
        json!({"module_id":APP_SERVER,"capabilities":{"provides":["app-server/v1"]}}),
        json!({"module_id":"occipital","capabilities":{"provides":[]}}),
    ]))
}

fn chat(runner: &str, harness: &str, session: &str, adopted_at_ms: Option<i64>) -> Value {
    json!({"runner_module":runner,"harness":harness,"native_session":session,"adopted_at_ms":adopted_at_ms})
}

/// One finished change of harness, with only the members that the read uses.
fn switched(store: &AlfonsoCoreStore, epoch: i64, from: Value, to: Value) {
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO runner_head_harness_switch(switch_id,agent_id,target_harness,target_model_json,
                    source_binding_json,source_epoch,destination_binding_json,phase,state)
                 VALUES('switch-' || ?2,?1,?3,'{}',?4,?2,?5,'committed','done')",
                rusqlite::params![
                    AGENT,
                    epoch,
                    to["harness"].as_str(),
                    from.to_string(),
                    to.to_string()
                ],
            )
        })
        .unwrap();
}

fn vectors() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-chat-switches-v1")
}

#[tokio::test]
async fn the_samples_are_the_operations_answers() {
    let store = &store("chat-switches-samples");
    let open_code = || chat("thalamus-harness", "opencode2", "ses_first", Some(1_000));
    let claude = |at| chat("thalamus-harness", "claude-code", "ses_second", Some(at));
    let update = std::env::var_os("UPDATE_CHAT_SWITCH_VECTORS").is_some();
    for file in ["never-switched", "one-switch", "there-and-back"] {
        match file {
            "one-switch" => switched(store, 1, open_code(), claude(1_798_000_000_000)),
            "there-and-back" => {
                let back = chat(
                    "thalamus-harness",
                    "opencode2",
                    "ses_third",
                    Some(1_798_010_000_000),
                );
                switched(store, 2, claude(1_798_000_000_000), back);
            }
            _ => {}
        }
        let params = json!({"agent_id":AGENT});
        let answer = read(store, Some(&caller(APP_SERVER)), modules(), params.clone())
            .await
            .unwrap();
        let sample = json!({"request":{"method":METHOD,"params":params},"reply":{"result":answer}});
        let text = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        let path = vectors().join(format!("{file}.json"));
        if update {
            std::fs::write(&path, &text).unwrap();
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text, "{file}");
    }
}

#[tokio::test]
async fn only_the_module_that_serves_the_chats_may_ask() {
    let store = &store("chat-switches-callers");
    let ask = |principal: Option<Principal>, params: Value| async move {
        read(store, principal.as_ref(), modules(), params)
            .await
            .map_err(|error| error.code)
    };
    let params = json!({"agent_id":"agent_nobody_knows"});
    assert_eq!(
        ask(Some(caller(APP_SERVER)), params.clone()).await,
        Ok(json!({"switches":[]})),
        "a Fonso that isn't known never switched"
    );
    for other in [None, Some(caller("occipital"))] {
        assert_eq!(
            ask(other, params.clone()).await,
            Err("occipital_required".into())
        );
    }
    for wrong in [json!({}), json!({"agent_id":"a","session":"b"})] {
        assert_eq!(
            ask(Some(caller(APP_SERVER)), wrong).await,
            Err("invalid_params".into())
        );
    }
    let unanswered = async { Err::<Vec<Value>, _>("no module list") };
    let principal = caller(APP_SERVER);
    assert_eq!(
        read(store, Some(&principal), unanswered, params)
            .await
            .unwrap_err()
            .code,
        "store_unavailable"
    );
}
