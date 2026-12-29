use std::cell::Cell;

use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;
use prefrontal_core_store::agent_registry::AgentRole;

use super::super::{LIST, REQUEST_STATUS};
use super::*;
use crate::runner_head_refresh::RefreshAction;
use crate::runner_head_runtime::agent_persona_tests::{adopted_head, sent};

fn copy_default(key: &str, agent: &str, slug: &str) -> Value {
    json!({"request_key":key, "agent_id":agent, "slug":slug,
        "from":{"name":DEFAULT_HEAD_PERSONA, "version":"1.0.0"}})
}

async fn without_refresh(manager: &ManagerRuntime, params: Value) -> Result<Value, ErrorBody> {
    manager
        .save_persona_for_agent_using(params, |_, _| async { panic!("the chat needs no plan") })
        .await
}

fn personas(manager: &ManagerRuntime) -> usize {
    let list = manager.dispatch_persona_authoring(LIST, json!({})).unwrap();
    list["personas"].as_array().unwrap().len()
}

#[tokio::test]
async fn a_repeat_answers_the_same_and_still_gives_the_chat_its_plan() {
    let agent = "agent_persona_copy";
    let manager = adopted_head(agent, "ses_persona_copy").await;
    let mut params = copy_default("copy", agent, "my-head");
    params["apply"] = json!("now");
    let status = || {
        manager
            .dispatch_persona_authoring(
                REQUEST_STATUS,
                json!({"operation":SAVE_FOR_AGENT, "params":params}),
            )
            .unwrap()
    };
    assert_eq!(status(), json!({"state":"not_recorded"}));

    let refused = manager
        .save_persona_for_agent_using(params.clone(), |id, policy| async move {
            assert_eq!((id.as_str(), policy), (agent, Some(Policy::Immediately)));
            Err(ErrorBody::new("runner_head_scope_mismatch", "moved"))
        })
        .await
        .unwrap();
    let digest = refused["digest"].clone();
    let name = "local:persona-my-head";
    assert_eq!(
        refused,
        json!({"digest":digest, "name":name, "version":1,
            "agent":{"agent_id":agent, "persona":{"package":name,"version":digest},
                "plan_sent":false},
            "chat":{"code":"runner_head_scope_mismatch"}})
    );
    assert_eq!(status(), json!({"state":"done", "reply":refused}));
    let stored = || {
        (
            manager.store.catalog_plan_inputs(agent).unwrap(),
            personas(&manager),
        )
    };
    let saved = stored();
    assert_eq!(saved.0.local_digest.as_deref(), digest.as_str());
    assert!(
        manager.store.catalog_plan_is_pending(agent).unwrap(),
        "the plan stays due without a repeat"
    );

    let calls = Cell::new(0);
    let given = manager
        .save_persona_for_agent_using(params.clone(), |_, _| {
            calls.set(calls.get() + 1);
            async { Ok(sent()) }
        })
        .await
        .unwrap();
    assert_eq!(calls.get(), 1);
    let mut expected = refused.clone();
    expected["agent"]["plan_sent"] = json!(true);
    expected.as_object_mut().unwrap().remove("chat");
    assert_eq!(given, expected);
    // Once the chat has its plan, a repeat only reads the record.
    assert_eq!(
        without_refresh(&manager, params.clone()).await.unwrap(),
        given
    );
    assert_eq!(status(), json!({"state":"done", "reply":given}));
    assert_eq!(stored(), saved);

    let mut other = params.clone();
    other["title"] = json!("Another title");
    assert_eq!(
        without_refresh(&manager, other).await.unwrap_err().code,
        "request_key_conflict"
    );
}

#[tokio::test]
async fn a_repeat_leaves_a_fonso_alone_that_got_another_persona_since() {
    let agent = "agent_persona_moved_on";
    let manager = adopted_head(agent, "ses_persona_moved_on").await;
    let mut params = copy_default("copy", agent, "my-head");
    params["apply"] = json!("now");
    let recorded = manager
        .save_persona_for_agent_using(params.clone(), |_, _| async {
            Ok(RefreshOutcome {
                action: RefreshAction::FixedMemberPending,
                ..sent()
            })
        })
        .await
        .unwrap();
    assert_eq!(
        recorded["chat"],
        json!({"code":"runner_head_plan_unavailable"})
    );
    manager
        .agent_set_persona(
            json!({"agent_id":agent, "persona":DEFAULT_HEAD_PERSONA}),
            Some("operator:test"),
        )
        .await
        .unwrap();
    let before = manager.store.catalog_plan_inputs(agent).unwrap();
    assert_eq!(before.local_digest, None);

    assert_eq!(without_refresh(&manager, params).await.unwrap(), recorded);
    assert_eq!(manager.store.catalog_plan_inputs(agent).unwrap(), before);
}

#[tokio::test]
async fn the_chat_waits_for_its_next_refresh_and_a_refusal_saves_nothing() {
    let agent = "agent_persona_later";
    let manager = adopted_head(agent, "ses_persona_later").await;
    let worker = "agent_persona_later_worker";
    manager
        .store
        .seed_board_boot_agent_for_tests(worker, "ses_persona_later_worker", AgentRole::Assistant)
        .unwrap();

    let with = |member: &str, value: Value| {
        let mut params = copy_default("copy", agent, "my-head");
        params[member] = value;
        params
    };
    for (params, code) in [
        (with("apply", json!("later")), "invalid_request"),
        (with("apply", Value::Null), "invalid_request"),
        (with("agent_id", Value::Null), "invalid_params"),
        (with("persona", json!("other")), "invalid_params"),
        (with("agent_id", json!(worker)), "agent_not_head"),
    ] {
        let refused = without_refresh(&manager, params).await.unwrap_err();
        assert_eq!(refused.code, code, "{refused:?}");
        assert_eq!(personas(&manager), 0, "{code}");
    }
    manager
        .store
        .hold_private_persona_edit_for_test(agent, true)
        .unwrap();
    let copy = copy_default("copy", agent, "my-head");
    let refused = without_refresh(&manager, copy.clone()).await.unwrap_err();
    assert_eq!(refused.code, "agent_moving");
    assert_eq!(personas(&manager), 0);
    manager
        .store
        .hold_private_persona_edit_for_test(agent, false)
        .unwrap();

    let reply = without_refresh(&manager, copy).await.unwrap();
    assert_eq!(reply["agent"]["plan_sent"], false);
    assert!(reply.get("chat").is_none(), "{reply}");
    assert!(manager.store.catalog_plan_is_pending(agent).unwrap());
}
