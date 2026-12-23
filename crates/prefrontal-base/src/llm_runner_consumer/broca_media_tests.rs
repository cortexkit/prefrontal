use super::*;
use crate::broca_media_samples as samples;

struct CapturedRead(&'static str);

struct MediaLimitReply(Value);

#[tokio::test]
async fn broca_media_limit_error_readers_keep_permanent_failures_terminal() {
    let before = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-media-limit-error-1203/before.json"
    ));
    let after = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/broca-media-limit-error-1203/after.json"
    ));
    for (bytes, code) in [
        (before.as_slice(), "request_too_large"),
        (after.as_slice(), "media_limit_exceeded"),
    ] {
        let error: Value = serde_json::from_slice(bytes).unwrap();
        let body = json!({"run_id":"r1", "state":"error", "error":error});
        let reply = serde_json::to_vec(&json!({"result":body})).unwrap();
        let status_wire: cortexkit_role_llm_runner::run::RunStatus =
            parse_envelope("run.status", &reply).unwrap();
        let result_wire: cortexkit_role_llm_runner::run::RunResult =
            parse_envelope("run.result", &reply).unwrap();
        for typed in [status_wire.error.unwrap(), result_wire.error.unwrap()] {
            assert_eq!(typed.class, "permanent");
            assert_eq!(typed.provider_code, code);
            assert_eq!(typed.status, Some(413));
        }
        let consumer = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            MediaLimitReply(body),
        ));
        let root = Path::new("/synthetic");
        let status = consumer
            .status_snapshot(root, "sample", Some("r1"))
            .await
            .unwrap();
        let result = consumer.run_result(root, "sample", "r1").await.unwrap();
        assert_eq!(status.error.as_ref(), Some(&error));
        assert_eq!(result.error.as_ref(), Some(&error));
        assert_eq!(result.state, LlmRunnerLineageRunState::Error);
        assert!(run_state_has_ended(status.state));
        for initiated in [false, true] {
            assert_eq!(
                map_status_snapshot(&status, initiated),
                CanonicalStatus::Terminal {
                    kind: TerminalKind::Crashed
                }
            );
        }
        assert!(!status.runner_wait_at(1_000));
        assert!(!status.account_limit_wait_at(1_000));
        assert!(status.resource_limit_end().is_none());
        assert!(broca_quota_exhaustion(&error, 1_000).is_none());
        assert!(account_scoped_limit(&error).is_none());
        assert!(!broca_stream_cut(&error, false));
        assert!(!broca_stream_cut(&error, true));
        assert!(!is_response_deadline(&error));
        let notice = describe_broca_run_error(&error).unwrap();
        assert!(notice.contains("class permanent"));
        assert!(notice.contains(code));
        assert!(notice.contains(error["message"].as_str().unwrap()));

        // The capture contains an error object, so the surrounding frame is synthetic.
        let frame = json!({"kind":"control", "unit":{"type":"run_finished", "run_id":"r1", "reason":"error", "error":error}});
        let frame_bytes = serde_json::to_vec(&frame).unwrap();
        let typed: cortexkit_role_llm_runner::subscribe::SubscribeEvent =
            serde_json::from_slice(&frame_bytes).unwrap();
        assert_eq!(typed.body["unit"]["error"], error);
        for initiated in [false, true] {
            let event = parse_subscription_event("sample", &frame_bytes, initiated).unwrap();
            assert_eq!(
                event.run_outcome.unwrap().state,
                LlmRunnerLineageRunState::Error
            );
            assert!(matches!(
                &event.events[..],
                [CanonicalEvent::SessionError { .. }]
            ));
            assert!(!event.status_changed);
        }
    }
}

impl RawCallTransport for MediaLimitReply {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        _: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move { Ok(serde_json::to_vec(&json!({"result": self.0})).unwrap()) })
    }
}

impl RawCallTransport for CapturedRead {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            Ok(match request["method"].as_str().unwrap() {
                "role.describe" => samples::bytes(if self.0.starts_with("on-") {
                    "on-describe.jsonl"
                } else {
                    "off-describe.jsonl"
                })
                .to_vec(),
                "session.read" => {
                    assert!(
                        request["params"].get("media").is_none(),
                        "core must not opt into media"
                    );
                    samples::bytes(self.0).to_vec()
                }
                "run.status" => samples::bytes("on-run-status.jsonl").to_vec(),
                "run.result" => samples::bytes("on-run-result.jsonl").to_vec(),
                other => panic!("unexpected request {other}"),
            })
        })
    }
}

#[tokio::test]
async fn broca_media_legacy_bodies_preserve_turns_but_envelopes_are_refused() {
    for (name, answer) in samples::read_answers() {
        assert!(
            parse_envelope::<cortexkit_role_llm_runner::read::ReadPage>(
                "session.read",
                samples::bytes(name)
            )
            .is_err(),
            "{name}"
        );
        if name.contains("history") {
            let history: Value = parse_envelope("session.history", samples::bytes(name)).unwrap();
            let snapshot = snapshot_from_inline_fixture(
                crate::broca_provider_fallback_samples::as_read_answer(history),
            )
            .unwrap();
            samples::assert_messages(&snapshot.messages);
            continue;
        }
        let page = page_from_inline_fixture(answer.clone()).unwrap();
        assert_eq!(page.messages.len(), 6, "{name}");
        assert_eq!(
            page.messages.iter().map(|m| m.ordinal).collect::<Vec<_>>(),
            [0, 1, 2, 3, 4, 5]
        );
        assert_eq!(
            page.messages[3].tool_call_ids.get(&0).map(String::as_str),
            Some("photo")
        );
        assert_eq!(
            page.lineage_state.usage.as_ref(),
            answer["lineage_state"].get("usage")
        );
        samples::assert_messages(&read_snapshot_from_page(page).messages);
        let core = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            CapturedRead(name),
        ));
        let root = Path::new("/synthetic");
        assert!(core.read_page(root, name, None, 200).await.is_err());
        assert!(core.read_snapshot(root, name).await.is_err());
        assert!(core.read(root, name).await.is_err());
        assert!(core
            .read_page_in(root, name, None, 200, None)
            .await
            .is_err());
    }
}

#[test]
fn broca_media_full_message_view_skips_references_but_keeps_tool_text() {
    for (name, answer) in samples::read_answers() {
        let page = page_from_inline_fixture(
            crate::broca_provider_fallback_samples::as_read_answer(answer.clone()),
        )
        .unwrap();
        let person = full_message::message_page(&page.messages, 2).unwrap();
        let mut expected_person = vec![json!({"type":"text","text":"look"})];
        if name.contains("default") {
            expected_person.push(json!({"type":"text","text":samples::PERSON_PLACEHOLDER}));
        }
        assert_eq!(
            person["messages"][0]["parts"],
            json!(expected_person),
            "{name}"
        );
        samples::assert_no_media_dump(&person.to_string());
        for ordinal in [3, 4] {
            let full = full_message::message_page(&page.messages, ordinal).unwrap();
            assert!(full.get("fullContentUnavailable").is_none(), "{name}");
            let text = full["messages"][0]["parts"][0]["content"].as_str().unwrap();
            if name.starts_with("on-") {
                if name.contains("default") {
                    // A text-only envelope shows the tool's own text: short placeholder
                    // text may appear in it, never media objects or the JSON wrapping.
                    assert_eq!(text, samples::default_tool_text(), "{name}");
                } else {
                    assert_eq!(text, "before-mediaafter-media", "{name}");
                }
                samples::assert_no_media_dump(&full.to_string());
            } else {
                // Do not pin the producer's legacy unsupported-resource blob text.
                // It remains tool output, never a top-level message text part.
                assert!(text.contains("before-media") && text.contains("after-media"));
            }
        }
    }
}

#[test]
fn broca_media_default_placeholders_are_short_text_not_media_objects() {
    for name in [
        "on-session-read-default.jsonl",
        "on-session-history-default.jsonl",
    ] {
        let answer = samples::reply(name);
        assert_eq!(
            answer["messages"][2]["message"]["content"],
            json!([
                {"type":"text","text":"look"}, {"type":"text","text":samples::PERSON_PLACEHOLDER}
            ])
        );
        assert_eq!(
            answer["messages"][4]["message"]["content"][0]["output"],
            json!({"kind":"text","text":samples::default_tool_text()})
        );
        let page = page_from_inline_fixture(
            crate::broca_provider_fallback_samples::as_read_answer(answer),
        )
        .unwrap();
        assert_eq!(page.messages[2].parts.len(), 2);
        let snapshot = read_snapshot_from_page(page);
        assert!(
            matches!(&snapshot.messages[2].parts[1], CanonicalPart::Text { text } if text == samples::PERSON_PLACEHOLDER)
        );
    }
    for placeholder in [
        samples::PERSON_PLACEHOLDER,
        samples::IMAGE_PLACEHOLDER,
        samples::PDF_PLACEHOLDER,
    ] {
        assert_eq!(placeholder.lines().count(), 1);
        assert!(placeholder.len() < 120);
    }
}

#[tokio::test]
async fn broca_media_run_status_and_result_typed_and_transport_readers() {
    let wire: RunStatusEnvelope =
        parse_envelope("run.status", samples::bytes("on-run-status.jsonl")).unwrap();
    let snapshot = status_snapshot_from_envelope(wire);
    assert_eq!(snapshot.state, Some(LlmRunnerLineageRunState::Completed));
    assert_eq!(snapshot.final_step_finish_reason.as_deref(), Some("stop"));
    assert_eq!(snapshot.undelivered_steers, Some(vec![]));
    assert_eq!(snapshot.usage.as_ref().unwrap()["unreported_steps"], 2);
    assert!(broca_usage_from_value(snapshot.usage.as_ref()).is_none());
    let result: LlmRunnerRunResult =
        parse_envelope("run.result", samples::bytes("on-run-result.jsonl")).unwrap();
    assert_eq!(result.state, LlmRunnerLineageRunState::Completed);
    let final_message = result.final_message.as_ref().unwrap();
    assert_eq!(final_message.text, "seen");
    assert_eq!(final_message.ordinal, 5);
    assert_eq!(final_message.mid, "m5");
    assert!(broca_usage_from_value(result.usage.as_ref()).is_none());
    let core = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
        CapturedRead("on-session-read-default.jsonl"),
    ));
    let root = Path::new("/synthetic");
    for status in [
        core.status_snapshot(root, "media", Some(&result.run_id))
            .await
            .unwrap(),
        core.status_snapshot_in(root, "media", Some(&result.run_id), None)
            .await
            .unwrap(),
    ] {
        assert_eq!(status.state, Some(LlmRunnerLineageRunState::Completed));
        assert_eq!(status.run_id.as_deref(), Some(result.run_id.as_str()));
    }
    assert_eq!(
        core.run_result(root, "media", &result.run_id)
            .await
            .unwrap(),
        result
    );
    assert_eq!(
        core.run_result_in(root, "media", &result.run_id, None)
            .await
            .unwrap(),
        result
    );
}

#[test]
fn broca_media_live_replay_control_and_typed_event_decoders() {
    for (name, bytes) in samples::frames() {
        let frame: Value = serde_json::from_slice(bytes).unwrap();
        let parsed = parse_subscription_event(name, bytes, false).unwrap();
        cortexkit_role_llm_runner::live::LiveEvent::decode_strict(&frame["event"]).unwrap();
        let envelope: LlmRunnerSubscriptionEnvelope = serde_json::from_slice(bytes).unwrap();
        let reset = frame["event"]["type"] == "display_reset";
        assert_eq!(
            matches!(parsed.display, Some(LlmRunnerDisplayEvent::Reset)),
            reset,
            "{name}"
        );
        assert_eq!(
            matches!(
                display_event_from_envelope(name, &envelope),
                Some(LlmRunnerDisplayEvent::Reset)
            ),
            reset
        );
        if frame["kind"] != "control" {
            continue;
        }
        assert_eq!(
            parsed.cursor.as_ref().unwrap().wal_seq,
            frame["cursor"]["wal_seq"].as_u64().unwrap()
        );
        let events = map_control_unit_to_canonical_events(name, &frame["unit"], false);
        match frame["unit"]["type"].as_str().unwrap() {
            "message_boundary" => assert!(events.is_empty()),
            "tool_call" => assert!(
                matches!(&events[..], [CanonicalEvent::ToolCall { name, part_id: Some(id), .. }] if name == "work" && id == "photo")
            ),
            "assistant_message" | "tool_result" | "step_started" | "step_finished"
            | "run_started" => assert!(
                matches!(&events[..], [CanonicalEvent::SessionActivity { session_id }] if session_id == name)
            ),
            "run_finished" => assert!(!events.is_empty()),
            other => panic!("unasserted control kind {other}"),
        }
        assert_eq!(parsed.events.len(), events.len());
        assert_eq!(
            parsed.display_flush,
            control_unit_flushes_display(&frame["unit"])
        );
        assert!(
            !matches!(parsed.display, Some(LlmRunnerDisplayEvent::Delta { .. })),
            "durable media must not become a display delta: {name}"
        );
        if frame["unit"]["type"] == "run_finished" {
            assert_eq!(
                parsed.run_outcome.unwrap().state,
                LlmRunnerLineageRunState::Completed
            );
            assert!(
                parsed.run_usage.is_none(),
                "empty usage is unmeasured, not zero"
            );
        }
    }
}

#[test]
fn broca_media_display_history_value_reader_keeps_all_rows() {
    for name in ["on-session-history.jsonl", "off-session-history.jsonl"] {
        let history: Value = parse_envelope("session.history", samples::bytes(name)).unwrap();
        assert_eq!(history["history_version"], 0);
        let rows = history["messages"].as_array().unwrap();
        assert_eq!(rows.len(), 6);
        assert_eq!(rows[2]["row"]["text"], "look");
        assert_eq!(rows[3]["row"]["parts"][0]["tool_call_id"], "photo");
        assert_eq!(rows[4]["row"]["parts"][0]["tool_call_id"], "photo");
        assert_eq!(rows[5]["row"]["text"], "seen");
        if name.starts_with("on-") {
            assert_eq!(rows[2]["row"]["parts"][1]["media"]["type"], "media_ref");
            assert_eq!(
                rows[4]["row"]["parts"][0]["content"],
                "before-mediaafter-media"
            );
            assert_eq!(
                rows[4]["row"]["parts"][0]["files"]
                    .as_array()
                    .unwrap()
                    .len(),
                2
            );
        }
    }
}

#[test]
fn broca_media_stall_source_reads_and_mason_harvest() {
    for (name, answer) in samples::read_answers() {
        let output = answer["messages"][4]["message"]["content"][0]["output"].clone();
        let page = page_from_inline_fixture(
            crate::broca_provider_fallback_samples::as_read_answer(answer),
        )
        .unwrap();
        let messages = read_page_to_canonical(page.clone(), &page.lineage_state);
        assert!(crate::worker_liveness::stall_watchdog::in_flight_tool(&messages[..4]).is_some());
        assert!(crate::worker_liveness::stall_watchdog::in_flight_tool(&messages).is_none());
        assert!(crate::finalization_contract::latest_mason_result_since(&messages, 0).is_none());
        let scratch = prefrontal_core_store::ScratchDir::new("broca-media-source-reads");
        assert!(crate::sidekick::lanes::reads::from_transcript(scratch.path(), &page).is_empty());
        let text = crate::sidekick::lanes::reads::result_text(&output, false);
        if name.contains("default") {
            assert_eq!(text, Some(samples::default_tool_text().as_str()));
            samples::assert_no_media_dump(text.unwrap());
        } else {
            assert_eq!(text, None);
        }
    }
}
