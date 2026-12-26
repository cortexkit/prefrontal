use super::*;
use crate::llm_runner_consumer::{read_snapshot_from_wire_value, LlmRunnerStatusSnapshot};

#[test]
fn head_provider_code_sidekick_completeness_reads_all_served_bodies() {
    for sample in crate::broca_head_provider_code_samples::SAMPLES {
        let head: Value = cortexkit_role_llm_runner::wire::read_reply(sample.bytes).unwrap();
        let mut window = SidekickReadWindow {
            first: Some(1),
            next: None,
            incarnation: head["incarnation"].as_str().map(str::to_owned),
            history_version: head["history_version"].as_u64(),
        };
        assert!(window.complete(Some(&head)), "{}", sample.name);
        window.first = Some(2);
        assert!(!window.complete(Some(&head)), "{}", sample.name);
        window.first = None;
        assert!(!window.complete(Some(&head)), "{}", sample.name);
        window.first = Some(1);
        window.next = Some(2);
        assert!(!window.complete(Some(&head)), "{}", sample.name);
        window.next = None;
        assert!(!window.complete(None), "{}", sample.name);
        window.history_version = Some(0);
        assert!(!window.complete(Some(&head)), "{}", sample.name);
    }
}

#[test]
fn sidekick_completeness_uses_snapshot_pair_and_full_one_based_history() {
    let cut_head: Value = cortexkit_role_llm_runner::wire::read_reply(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-head-cut-v1/after-cut.json"
    )))
    .unwrap();
    assert!(cut_head["cut"].is_object());
    assert_eq!(cut_head["first_ordinal"], 3);
    let incarnation = cut_head["incarnation"].as_str().unwrap();
    let version = cut_head["history_version"].as_u64().unwrap();
    for start in [1, 2] {
        let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({
            "history_version":version,"incarnation":incarnation, "lineage_state":{},
            "messages":[{"ordinal":start,"mid":"stable", "message":{"role":"assistant","content":[{"type":"tool_call","id":"call","name":"read","input":{}}]}}]
        })).unwrap();
        let head =
            json!({"history_version":version,"incarnation":incarnation, "first_ordinal":start});
        assert_eq!(
            SidekickReadWindow::from_page(&page).complete(Some(&head)),
            start == 1
        );
        let read = crate::llm_runner_consumer::read_snapshot_from_page(page.clone());
        assert_eq!(
            session_progress(
                &read.messages,
                SidekickReadWindow::from_page(&page).complete(Some(&head)),
                &LlmRunnerStatusSnapshot::default()
            )
            .tool_calls,
            (start == 1).then_some(1)
        );
        for changed in [
            json!({"history_version":version+1,"incarnation":incarnation,"first_ordinal":1}),
            json!({"history_version":version,"incarnation":"other","first_ordinal":1}),
        ] {
            assert!(!SidekickReadWindow::from_page(&page).complete(Some(&changed)));
        }
        assert_eq!(
            SidekickReadWindow::from_page(&page).complete(Some(&cut_head)),
            start == 1
        );
    }
}

#[test]
fn progress_counts_tool_calls_across_turns_and_keeps_only_the_last_assistant_text() {
    let read = read_snapshot_from_wire_value(json!({"history_version":1,"incarnation":"progress-record","lineage_state": {}, "messages": [
        {"ordinal":1,"mid":"m1","message":{"role":"user","content":[{"type":"text","text":"task"}]}},
        {"ordinal":2,"mid":"m2","message":{"role":"assistant","content":[{"type":"tool_call","id":"one","name":"read","input":{}},{"type":"text","text":"old text"}]}},
        {"ordinal":3,"mid":"m3","message":{"role":"user","content":[{"type":"text","text":"recover"}]}},
        {"ordinal":4,"mid":"m4","message":{"role":"assistant","content":[{"type":"tool_call","id":"two","name":"read","input":{}},{"type":"tool_call","id":"three","name":"read","input":{}}]}},
        {"ordinal":5,"mid":"m5","message":{"role":"assistant","content":[{"type":"text","text":"last "},{"type":"text","text":"reply"}]}}
    ]})).unwrap();
    let status = LlmRunnerStatusSnapshot {
        state: Some(LlmRunnerLineageRunState::Completed),
        ..Default::default()
    };
    let progress = session_progress(&read.messages, true, &status);
    assert_eq!(progress.tool_calls, Some(3));
    assert_eq!(progress.last_text.as_deref(), Some("last reply"));
    assert_eq!(
        progress.ending,
        Some("the model stopped without calling submit")
    );
    assert_eq!(
        session_progress(&read.messages, false, &status).tool_calls,
        None
    );
}

#[test]
fn progress_uses_explicit_runner_limits_and_does_not_infer_context_overflow_from_messages() {
    let mut status = LlmRunnerStatusSnapshot::default();
    assert_eq!(
        session_progress(&[], true, &status).ending,
        Some("it wrote no reply")
    );
    for reason in ["length", "max_tokens"] {
        status.final_step_finish_reason = Some(reason.into());
        assert_eq!(
            session_progress(&[], true, &status).ending,
            Some("the reply hit its output limit")
        );
    }
    status.state = Some(LlmRunnerLineageRunState::MaxSteps);
    assert_eq!(
        session_progress(&[], true, &status).ending,
        Some("the turn reached its step limit")
    );
    status.state = Some(LlmRunnerLineageRunState::ContextCeiling);
    assert_eq!(
        session_progress(&[], true, &status).ending,
        Some("the model's context filled up")
    );
    status.state = Some(LlmRunnerLineageRunState::Error);
    status.final_step_finish_reason = None;
    status.error = Some(
        json!({"class":"permanent", "provider_code":"context_length_exceeded", "message":"context overflow"}),
    );
    assert_eq!(
        session_progress(&[], true, &status).ending,
        Some("it wrote no reply")
    );
    status.error = Some(json!({"class":"context_overflow"}));
    assert_eq!(
        session_progress(&[], true, &status).ending,
        Some("the model's context filled up")
    );
}

#[test]
fn a_cut_turn_names_the_output_limit_instead_of_reporting_empty_text() {
    let mut status = LlmRunnerStatusSnapshot::default();
    let read = read_snapshot_from_wire_value(json!({"history_version":1,"incarnation":"progress-record","lineage_state": {}, "messages": [
        {"ordinal":1,"mid":"m1","message":{"role":"user","content":[{"type":"text","text":"task"}]}},
        {"ordinal":2,"mid":"m2","message":{"role":"assistant","content":[{"type":"reasoning","text":"thinking only"}]}}
    ]})).unwrap();
    status.state = Some(LlmRunnerLineageRunState::Completed);
    for finish in ["length", "max_tokens"] {
        status.final_step_finish_reason = Some(finish.into());
        let error = cut_turn(&status, None, &read.messages).unwrap();
        assert_eq!(error.code, "output_limit");
        assert!(error.message.contains("output limit"), "{}", error.message);
        assert!(!error.message.contains("thinking only"));
    }
    status.final_step_finish_reason = Some("stop".into());
    assert!(cut_turn(&status, None, &read.messages).is_none());
    assert_eq!(turn_answer(&read.messages).unwrap_err().code, "no_output");
}
