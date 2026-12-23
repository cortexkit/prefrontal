#[test]
fn send_promote_head_admission_and_plan_capabilities_are_unchanged() {
    use crate::llm_runner_consumer::send_promote_describe_tests as samples;
    for (name, [before, after]) in samples::pairs() {
        let inspect = |description: &serde_json::Value| {
            for module in ["thalamus", "broca"] {
                let checked = super::check_runner_head_describe(module, Ok(description.clone()))
                    .unwrap_or_else(|error| panic!("{name} {module}: {error:?}"));
                assert_eq!(&checked, description);
            }
            let caps = super::runner_capabilities(description);
            assert!(
                caps.declares_delivery_order
                    && caps.declares_app_readers
                    && caps.declares_sender_succession
            );
            assert!(
                !caps.declares_optional_tools
                    && !caps.declares_compaction
                    && !caps.declares_tool_upfront
            );
            assert_eq!(caps.declares_fork_answer, name.contains("opencode2"));
            assert_eq!(caps.declares_user_commands, !name.contains("-pi."));
            assert_eq!(caps.declares_rich_ui_stamp, !name.contains("-pi."));
            assert_eq!(caps.declares_system_text_default, !name.contains("-pi."));
            assert_eq!(caps.declares_call_yield, !name.contains("claude-code"));
            assert_eq!(caps.declares_notice_yield, !name.contains("claude-code"));
            assert_eq!(
                caps.step_hooks,
                crate::fetch_plan::plan::StepHooks {
                    pre_user: !name.contains("claude-code"),
                    ..Default::default()
                }
            );
            let controls = ["session.retract", "session.send_status", "send.status"]
                .map(|method| super::queue_control_advertised(description, method));
            assert_eq!(controls, [!name.contains("-pi."), true, false]);
            (caps, controls)
        };
        assert_eq!(inspect(&before), inspect(&after), "{name}");
    }
}

#[test]
fn runner_head_plan_refusal_logs_only_provider_sets() {
    let plan = json!({
        "composition": {"providers": [
            {"provider":"tools","tools":[{"name":"private-schema"}]},
            {"provider":"system"}, {"provider":"step"}, {"provider":"compaction"}
        ]},
        "tool_items": [
            {"provider":"tools","preset":"reader","params":{"secret":"private-params"}},
            {"provider":"tools","preset":"reader"}
        ],
        "system_text_items": [{"provider":"system","preset":"head","params":{"text":"private-text"}}],
        "compaction_item": {"provider":"compaction","preset":"compact","params":{"secret":"private-compaction"}},
        "step_transform_items": [{"provider":"step","preset":"rewrite","subscriptions":["private-subscriptions"]}]
    });
    assert_eq!(
        super::runner_head_plan_provider_sets(&plan),
        json!({
            "composition_providers": ["compaction", "step", "system", "tools"],
            "tool_items": ["tools:reader"], "system_text_items": ["system:head"],
            "compaction_item": "compaction:compact", "step_transform_items": ["step:rewrite"]
        })
    );
    let binding = prefrontal_core_store::runner_head::RunnerHeadBinding {
        agent_id: "agent-refused".into(),
        runner_module: "any-runner".into(),
        harness: "opencode2".into(),
        native_session: "ses_refused".into(),
        project_root: "/private-root".into(),
        model: json!({}),
        plan,
        plan_identity: "private-digest".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    let mut error = subc_protocol::ErrorBody::new("invalid_params", "private-error-text");
    error.detail = Some(json!({"field":"composition.providers", "secret":"private-detail"}));
    let logs = crate::log_capture::LogCapture::default();
    tracing::subscriber::with_default(logs.clone(), || {
        super::log_runner_head_plan_refusal(&binding, &error)
    });
    let entries = logs.entries();
    assert_eq!(entries.len(), 1);
    let (level, line) = &entries[0];
    assert_eq!(*level, tracing::Level::WARN);
    for expected in [
        "agent-refused",
        "any-runner",
        "invalid_params",
        "composition.providers",
        "composition_providers=",
        "tools:reader",
        "system:head",
        "compaction:compact",
        "step:rewrite",
    ] {
        assert!(line.contains(expected), "missing {expected}: {line}");
    }
    assert!(
        !line.contains("private-"),
        "plan bodies or error text leaked: {line}"
    );
    assert!(!line.contains('\n'));
    assert_eq!(
        super::runner_head_plan_provider_sets(&json!({})),
        json!({
            "composition_providers": [], "tool_items": [], "system_text_items": [],
            "compaction_item": null, "step_transform_items": []
        })
    );
}

#[test]
fn fork_answer_head_admission_preserves_unrelated_plan_capabilities() {
    use crate::llm_runner_consumer::broca_fork_answer_tests as samples;
    samples::unchanged(|description| {
        let checked = super::check_runner_head_describe("broca", Ok(description.clone())).unwrap();
        assert_eq!(&checked, description);
        let mut caps = super::runner_capabilities(&checked);
        assert_eq!(
            caps.declares_fork_answer,
            crate::runner_head::declares_group(
                &checked,
                cortexkit_role_llm_runner::capabilities::FORK_ANSWER
            )
        );
        assert!(
            caps.declares_delivery_order
                && caps.declares_optional_tools
                && caps.declares_sender_succession
        );
        assert!(!caps.declares_app_readers && !caps.declares_tool_upfront);
        let queue_controls = ["session.retract", "session.send_status", "send.status"]
            .map(|method| super::queue_control_advertised(&checked, method));
        // Fork admission is now consumed; the other capability projections stay stable.
        caps.declares_fork_answer = false;
        (caps, queue_controls)
    });
}

use super::runner_capabilities;
use serde_json::json;

#[test]
fn broca_contract_0748_runner_head_discovery() {
    use crate::broca_contract_0748_fixtures as samples;
    for &(_, bytes) in samples::DESCRIBES {
        let describe = samples::result(bytes);
        let capabilities = runner_capabilities(&describe);
        assert!(capabilities.declares_optional_tools);
        assert!(capabilities.declares_delivery_order);
        assert!(capabilities.declares_rich_ui_stamp);
        assert!(super::declares_group(&describe, "message_senders"));
        assert!(crate::fetch_plan::admission::describe_advertises_plans(
            &describe
        ));
    }
}

#[test]
fn broca_turn_system_runner_head_capability_discovery() {
    use crate::broca_turn_system_samples as samples;
    for revision in samples::REVISIONS {
        let describe = samples::reply(revision, "role-describe");
        let capabilities = runner_capabilities(&describe);
        assert_eq!(
            capabilities,
            runner_capabilities(&samples::reply("before", "role-describe"))
        );
        assert!(capabilities.declares_optional_tools);
        assert!(capabilities.declares_delivery_order);
        assert!(capabilities.declares_rich_ui_stamp);
        assert!(!capabilities.declares_user_commands);
        assert!(crate::fetch_plan::admission::describe_advertises_plans(
            &describe
        ));
    }
}

#[test]
fn broca_session_change_runner_head_capability_discovery() {
    use crate::broca_session_change_fixtures as samples;
    let describe =
        cortexkit_role_llm_runner::wire::read_reply::<serde_json::Value>(samples::DESCRIBE)
            .unwrap();
    let capabilities = runner_capabilities(&describe);
    assert!(capabilities.declares_optional_tools);
    assert!(capabilities.declares_delivery_order);
    assert!(capabilities.declares_rich_ui_stamp);
    assert!(!capabilities.declares_user_commands);
    assert!(!capabilities.declares_compaction);
    assert!(super::declares_group(&describe, "session_change"));
    assert!(crate::fetch_plan::admission::describe_advertises_plans(
        &describe
    ));
}

#[test]
fn runner_head_reads_rich_ui_stamp_only_from_describe_group() {
    assert!(!runner_capabilities(&json!({"capabilities": ["plans"]})).declares_rich_ui_stamp);
    assert!(
        runner_capabilities(&json!({
            "capabilities": ["plans", "rich_ui_stamp"]
        }))
        .declares_rich_ui_stamp
    );
    assert!(
        !runner_capabilities(&json!({
            "capabilities": ["plans"], "rich_ui_stamp": true
        }))
        .declares_rich_ui_stamp
    );
}

#[test]
fn runner_head_reads_turn_end_word_only_from_describe_group() {
    let group = cortexkit_role_llm_runner::capabilities::TURN_END_WORD;
    assert!(
        !runner_capabilities(&json!({"capabilities": ["plans", "plan_view"]}))
            .declares_turn_end_word
    );
    assert!(
        runner_capabilities(&json!({"capabilities": ["plans", "plan_view", group]}))
            .declares_turn_end_word
    );
    assert!(
        !runner_capabilities(&json!({
            "capabilities": ["plans", "plan_view"], group: true
        }))
        .declares_turn_end_word
    );
}

#[test]
fn thalamus_turn_end_word_describes_produce_head_plans() {
    use crate::fetch_plan::plan::{
        build_plan, say_turn_end_word, ComposedTool, PlanItem, PlanSpec, ToolItem, CORE_PROVIDER,
    };

    let describes: &[(&str, &[u8])] = &[
        ("opencode2", include_bytes!("../../../../test-vectors/thalamus-reader-checks/turn-end-word-v1/role-describe-opencode2.json")),
        ("pi", include_bytes!("../../../../test-vectors/thalamus-reader-checks/turn-end-word-v1/role-describe-pi.json")),
        ("claude-code", include_bytes!("../../../../test-vectors/thalamus-reader-checks/turn-end-word-v1/role-describe-claude-code.json")),
    ];
    let make_plan = |describe: &serde_json::Value| {
        let mut spec = PlanSpec::default();
        spec.runner_capabilities = runner_capabilities(describe);
        spec.tool_items.push(ToolItem {
            item: PlanItem::new(CORE_PROVIDER, "head", json!({})),
            tools: vec![ComposedTool::new("say", &[])],
        });
        spec.system_text_items
            .push(PlanItem::new(CORE_PROVIDER, "head", json!({})));
        spec.turn_end_word = say_turn_end_word(&spec);
        build_plan(&spec).unwrap().value
    };
    for (name, bytes) in describes {
        let describe: serde_json::Value = serde_json::from_slice(bytes).unwrap();
        let checked = super::check_runner_head_describe("thalamus-harness", Ok(describe)).unwrap();
        assert!(
            crate::fetch_plan::admission::describe_advertises_plans(&checked),
            "{name}"
        );
        assert!(
            runner_capabilities(&checked).declares_turn_end_word,
            "{name}"
        );
        assert_eq!(make_plan(&checked)["turn_end_word"], "sent", "{name}");
    }
    // The sample README says Antigravity declares neither plan_view nor
    // turn_end_word; no Antigravity describe is included to test directly.
    let antigravity_groups = json!({"capabilities": ["plans"]});
    assert!(!runner_capabilities(&antigravity_groups).declares_turn_end_word);
    assert!(make_plan(&antigravity_groups)
        .get("turn_end_word")
        .is_none());
}

/// Without this, a runner head's plan drops preset-less system text such
/// as Occipital's rich-UI teaching, though the runner declares the group.
#[test]
fn runner_head_reads_system_text_default_and_step_hooks_from_describe() {
    // A runner admits plans only when its llm-runner major names
    // session.baseline, so both describes carry it.
    let majors = json!([{"version": "llm-runner/v1", "ops": ["session.baseline"]}]);
    let capabilities = runner_capabilities(&json!({
        "majors": majors,
        "capabilities": ["plans", "system_text_default"],
        "step_hooks": ["pre_user"]
    }));
    assert!(capabilities.declares_system_text_default);
    assert!(capabilities.step_hooks.pre_user);
    let bare = runner_capabilities(&json!({"majors": majors, "capabilities": ["plans"]}));
    assert!(!bare.declares_system_text_default);
    assert_eq!(
        bare.step_hooks,
        crate::fetch_plan::plan::StepHooks::default()
    );
}

#[test]
fn antigravity_answers_read_like_those_of_the_other_harnesses() {
    use crate::attestation::{
        answered_text, declares_tag_read, decode_tag_read, serializer_profile_for_harness,
        verify_user_message,
    };
    use crate::llm_runner_consumer::{parse_envelope, LlmRunnerRetractOutcome};
    use cortexkit_role_llm_runner::{
        session_retention::{ReleaseReply, ReleaseState},
        stop_all::StopAllReply,
        tool_calls::ToolCallsPage,
    };
    let bytes = |name: &str| {
        std::fs::read(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/thalamus-antigravity-parity-a-v1")
                .join(format!("{name}.reply.json")),
        )
        .unwrap()
    };
    let describe: serde_json::Value =
        parse_envelope("role.describe", &bytes("role-describe")).unwrap();
    let describe = super::check_runner_head_describe("thalamus-harness", Ok(describe)).unwrap();
    for method in ["session.retract", "session.send_status"] {
        assert!(
            super::queue_control_advertised(&describe, method),
            "{method}"
        );
    }
    assert!(declares_tag_read(&describe));
    for group in [
        "run_tool_calls",
        "session_retention",
        "tag_read_history",
        "stop_all",
    ] {
        assert!(super::declares_group(&describe, group), "{group}");
    }

    let calls: ToolCallsPage = parse_envelope("run.tool_calls", &bytes("run-tool-calls")).unwrap();
    assert!(calls.calls[0]
        .call_key
        .as_deref()
        .is_some_and(|key| key.starts_with("g:")));
    let retracted: LlmRunnerRetractOutcome =
        parse_envelope("session.retract", &bytes("session-retract")).unwrap();
    assert_eq!(retracted, LlmRunnerRetractOutcome::Retracted);
    let released: ReleaseReply =
        parse_envelope("session.release", &bytes("session-release")).unwrap();
    assert_eq!(released.state, ReleaseState::Deleted);
    let _: StopAllReply = parse_envelope("session.stop_all", &bytes("session-stop-all")).unwrap();

    let profile = serializer_profile_for_harness("antigravity");
    for name in ["session-read-tag", "session-read-tag-history"] {
        let mut value: serde_json::Value = parse_envelope("session.read", &bytes(name)).unwrap();
        let reply = decode_tag_read(value.clone()).unwrap();
        assert_eq!(
            answered_text(&reply, profile).as_deref(),
            Some("ANTIGRAVITY_READER_SAMPLE: Please echo the sample text."),
            "{name}"
        );
        // The sample's sender is a module, so its words are nobody's to cite.
        let plan = serde_json::json!({"senders": [{"module": "callosum", "person": true}]});
        let refusal = verify_user_message(&reply, &plan, profile).err().unwrap();
        assert_eq!(refusal.code, "attest_not_person_message");

        value["entry"]["sender"] = serde_json::json!("callosum");
        value["entry"]["client_message_id"] = serde_json::json!("app-1");
        let person = decode_tag_read(value.clone()).unwrap();
        verify_user_message(&person, &plan, profile).unwrap();
        value["entry"]["message"]["parts"][0]["thought"] = serde_json::json!(true);
        let thought = decode_tag_read(value).unwrap();
        let refusal = verify_user_message(&thought, &plan, profile).err().unwrap();
        assert_eq!(refusal.code, "attest_not_text");
    }
}
