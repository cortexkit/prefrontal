use std::path::PathBuf;

use prefrontal_base::harness_move::ports::FirstSendReceipt;

use super::{magic_context as mc, model_runner as broca, thalamus as th, *};

mod sealed;

fn sample_bytes(set: &str, file: &str) -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(set)
        .join(file);
    std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn sample(set: &str, file: &str) -> WireReply {
    WireReply::decode(&sample_bytes(set, file))
        .unwrap_or_else(|_| panic!("{set}/{file}: invalid wire reply"))
}

const BROCA_SET: &str = "move-onto-broca-1204";

#[test]
fn broca_switch_does_not_accept_a_pending_first_send_as_delivery() {
    let pending = serde_json::from_slice(&sample_bytes(
        "runner-send-not-delivered-v1",
        "01-send-reply-pending.json",
    ))
    .unwrap();
    assert_eq!(
        broca::decode_start_send(Ok(pending)),
        Ok(Answer::Accepted(FirstSendReceipt::Pending))
    );
    let read =
        |file| serde_json::from_slice(&sample_bytes("runner-send-not-delivered-v1", file)).unwrap();
    let status = read("02-send-status-not-delivered-handover-failed.json");
    let replay = read("03-send-resend-same-id-not-delivered.json");
    assert!(matches!(
        broca::decode_start_send_status(Ok(status)),
        Ok(FirstSendReceipt::NotDelivered(_))
    ));
    assert!(matches!(
        broca::decode_start_send(Ok(replay)),
        Ok(Answer::Accepted(FirstSendReceipt::NotDelivered(_)))
    ));
    assert_eq!(
        broca::decode_start_send_status(Ok(json!({"state":"active","run_id":"run-first"}))),
        Ok(FirstSendReceipt::Pending)
    );
    let landed = json!({"state":"active","run_id":"run-first","delivered":{"as":"turn"}});
    assert_eq!(
        broca::decode_start_send_status(Ok(landed.clone())),
        Ok(FirstSendReceipt::Landed(landed))
    );
    // Waiting for a person doesn't keep the switch open.
    let held = json!({"state":"held"});
    let asleep = json!({"state":"pending","submission_id":"sub-first",
        "send_awaits":{"party":"person","reason":"agent_asleep","since_ms":1}});
    assert_eq!(
        broca::decode_start_send(Ok(asleep)),
        Ok(Answer::Accepted(FirstSendReceipt::Landed(held.clone())))
    );
    assert_eq!(
        broca::decode_start_send_status(Ok(json!({"state":"paused","run_id":"run-first"}))),
        Ok(FirstSendReceipt::Landed(held))
    );
    for unclear in [
        json!({"state":"finished","delivered":{"as":"unknown"}}),
        json!({"state":"not_delivered"}),
    ] {
        assert_eq!(
            broca::decode_start_send_status(Ok(unclear)),
            Err(CallFailure::UnreadableReply)
        );
    }
}

#[test]
fn broca_immediate_turn_harness_move_and_prompt_delivery() {
    for sample in prefrontal_base::broca_immediate_turn_samples::samples() {
        let body = sample.body();
        assert_eq!(
            crate::prompt_delivery_result(Ok(body.clone())),
            Ok(()),
            "{}",
            sample.file
        );
        if sample.method == "session.send" {
            assert_eq!(
                broca::decode_start_send(Ok(body.clone())),
                Ok(Answer::Accepted(FirstSendReceipt::Landed(body))),
                "{}",
                sample.file
            );
            println!(
                "{}: PASS (harness move accepted first-send reply)",
                sample.file
            );
        }
        println!(
            "{}: PASS (runner-head prompt delivery confirmed)",
            sample.file
        );
    }
}

#[test]
fn a_start_refusal_that_passes_by_itself_is_not_final() {
    use subc_protocol::ErrorBody;
    let start = |code: &str, detail: Value| {
        broca::decode_start_send(Err(ErrorBody::new(code, "refused").with_detail(detail)))
    };
    let for_now = |code: &str, resets_at_ms| {
        Err(CallFailure::RefusedForNow {
            code: code.into(),
            message: "refused".into(),
            resets_at_ms,
        })
    };
    for code in [
        "transient",
        "host_unavailable",
        "fetch_unavailable",
        "scope_not_synced",
        "session_released",
        "catalog_withdrawn",
        "credential_vault_unavailable",
        "routing_unavailable",
        "account_selection_refused",
        "account_limit_exhausted",
        "concurrency_full",
    ] {
        assert_eq!(start(code, json!({})), for_now(code, None), "{code}");
    }
    assert_eq!(
        start("transient", json!({"reason": "recovering"})),
        for_now("transient", None)
    );
    // The person switched the program off, so it can come back.
    assert_eq!(
        start(
            "harness_broken",
            json!({"subject":{"harness":"claude-code"}, "cause":"switched_off"})
        ),
        for_now("harness_broken", None)
    );
    assert!(matches!(
        start(
            "harness_broken",
            json!({"subject":{"harness":"claude-code"}})
        ),
        Err(CallFailure::OwnerRefused { .. })
    ));
    // A code this build doesn't know passes when the refusal itself says so.
    for detail in [
        json!({"retry_after_ms": 500}),
        json!({"class": "transient"}),
        json!({"retryable": true}),
    ] {
        assert_eq!(start("a_new_code", detail), for_now("a_new_code", None));
    }
    // The driver composes a new plan for this one.
    assert_eq!(
        start("plan_stale", json!({})),
        Ok(Answer::Refused(Refused {
            code: "plan_stale".into(),
            message: "refused".into(),
        }))
    );
    let resets_at = 4_102_444_800_000_i64;
    for code in ["account_limit_exhausted", "concurrency_full"] {
        assert_eq!(
            start(code, json!({"resets_at_ms": resets_at})),
            for_now(code, Some(resets_at)),
            "{code}"
        );
    }

    for code in [
        "plan_drift",
        "invalid_params",
        "send_id_reuse",
        "tool_name_collision",
        "scope_owner_mismatch",
        "account_selection_final",
        "a_new_code",
    ] {
        assert_eq!(
            start(code, json!({"class": "terminal"})),
            Err(CallFailure::OwnerRefused {
                code: code.into(),
                message: "refused".into(),
            }),
            "{code}"
        );
    }
}

#[test]
fn aft_copy_session_decodes_real_handler_samples() {
    let vectors = "aft-copy-session-v1";
    for (name, refusal) in [
        ("done.json", None),
        ("done-with-drops.json", None),
        ("already-done.json", None),
        ("nothing-to-copy.json", None),
        ("request-key-conflict.json", Some("request_key_conflict")),
        ("target-not-empty.json", Some("target_not_empty")),
        ("not-allowed.json", Some("not_allowed")),
        ("invalid-params.json", Some("invalid_params")),
    ] {
        let sample: Value = serde_json::from_slice(&sample_bytes(vectors, name)).unwrap();
        let params = &sample["request"]["params"];
        let session = |field: &str| CodeHistorySession {
            harness: text(&params[field]["harness"]).unwrap().into(),
            session: text(&params[field]["session"]).unwrap().into(),
        };
        let request = CodeHistoryRequest {
            request_key: text(&params["request_key"]).unwrap().into(),
            from: session("from"),
            to: session("to"),
            folder: text(&params["folder"]).unwrap().into(),
        };
        let body = aft::copy_session_body(&request).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            sample["request"],
            "{name}"
        );

        let reply = &sample["reply"];
        if let Some(code) = refusal {
            let frame = CallError::Module(parse(reply.clone()).unwrap());
            assert_eq!(
                aft::decode_copy_session(WireReply::from_call(Err(frame)).unwrap()),
                Err(CallFailure::OwnerRefused {
                    code: code.into(),
                    message: text(&reply["message"]).unwrap().into()
                }),
                "{name}"
            );
        } else {
            let frame = serde_json::to_vec(reply).unwrap();
            let decoded =
                aft::decode_copy_session(WireReply::from_call(Ok(frame)).unwrap()).unwrap();
            assert!(matches!(decoded, CodeHistoryCopy::Done { .. }), "{name}");
            assert_eq!(json!(decoded), *reply, "{name}");
        }
    }
    let busy = CallError::Module(parse(json!({"code":"busy", "message":"Busy"})).unwrap());
    assert_eq!(
        aft::decode_copy_session(WireReply::from_call(Err(busy)).unwrap()),
        Ok(CodeHistoryCopy::Busy)
    );
    // The history is the Fonso's own, so it is there in every chat already.
    for own in [
        json!({"code":"agent_boundary", "message":"Another agent's session"}),
        json!({"code":"invalid_params", "message":"Folder is not in a registered project."}),
    ] {
        let own = CallError::Module(parse(own).unwrap());
        assert_eq!(
            aft::decode_copy_session(WireReply::from_call(Err(own)).unwrap()),
            Ok(CodeHistoryCopy::Done {
                undo_files: 0,
                undo_entries: 0,
                checkpoints: 0,
                dropped: Default::default(),
                already_done: true,
            })
        );
    }
    assert_eq!(
        aft::decode_copy_session(WireReply::decode(br#"{"done":{}}"#).unwrap()),
        Err(CallFailure::UnreadableReply)
    );
}

/// Magic Context answers its switch steps only on its internal service: a
/// management-surface route never reaches them and the step waits forever.
#[test]
fn owner_route_targets() {
    assert_eq!(
        target(MAGIC_CONTEXT),
        RouteTarget::InternalService {
            module_id: "magic-context".into(),
            service_id: "mc-harness-switch/v1".into(),
        }
    );
    assert_eq!(
        target(THALAMUS),
        RouteTarget::ManagementSurface {
            module_id: "thalamus-harness".into(),
        }
    );
    assert_eq!(
        target(BROCA),
        RouteTarget::ManagementSurface {
            module_id: "broca".into()
        }
    );
}

#[test]
fn model_runner_samples() {
    let sent = sample(BROCA_SET, "session.send.matching_move.reply.json")
        .result()
        .unwrap();
    assert_eq!(
        broca::decode_start_send(Ok(sent.clone())),
        Ok(Answer::Accepted(FirstSendReceipt::Landed(sent)))
    );
    for name in [
        "session.send.other_model.error.json",
        "session.send.other_preset.error.json",
        "session.send.other_variant.error.json",
    ] {
        let WireReply::Error(error) = sample(BROCA_SET, name) else {
            panic!("{name}: expected refusal")
        };
        assert_eq!(error["code"], "move_model_mismatch", "{name}");
        let expected = expected_refusal("move_model_mismatch", error["message"].as_str().unwrap());
        assert_eq!(
            broca::decode_start_send(Err(parse(error).unwrap())),
            Ok(Answer::Refused(expected)),
            "{name}"
        );
    }
}

fn wire(raw: &str) -> WireReply {
    WireReply::decode(raw.as_bytes()).unwrap()
}

fn refusal(code: &str) -> WireReply {
    WireReply::decode(
        &serde_json::to_vec(&json!({"error":{"code":code,"message":"owner refusal"}})).unwrap(),
    )
    .unwrap()
}

fn expected_refusal(code: &str, message: &str) -> Refused {
    Refused {
        code: code.into(),
        message: message.into(),
    }
}

#[test]
fn magic_context_wrapup_decodes_refusals_and_preserves_progress() {
    assert_eq!(
        mc::decode_wrapup_start(wire(
            r#"{"result":{"outcome":"scheduled","total_messages":4}}"#
        )),
        Ok(Answer::Accepted(WrapUpStart::Scheduled {
            total_messages: 4
        }))
    );
    assert_eq!(
        mc::decode_wrapup_start(wire(
            r#"{"outcome":"nothing_to_do","through_message_id":"m4"}"#
        )),
        Ok(Answer::Accepted(WrapUpStart::NothingToDo {
            through_message_id: Some("m4".into())
        }))
    );
    for (code, expected) in [
        ("session_unknown", WrapUpRefusalKind::SessionUnknown),
        ("session_moving", WrapUpRefusalKind::SessionMoving),
        ("session_moved", WrapUpRefusalKind::SessionMoved),
        ("chat_held", WrapUpRefusalKind::ChatHeld),
    ] {
        assert_eq!(
            mc::decode_wrapup_start(refusal(code)),
            Ok(Answer::Refused(WrapUpRefusal::Owner {
                kind: expected,
                message: "owner refusal".into(),
                detail: None,
            })),
            "{code}"
        );
    }
    let decode_read = |raw| {
        let progress: Value = serde_json::from_str(raw).unwrap();
        mc::decode_summarizer_read(WireReply::Result(json!({
            "state": "ready", "section": "summarizer", "row": {"summarizer": progress},
        })))
        .unwrap()
    };
    let raw = r#"{"state":"waiting","on":"capacity","until_ms":123,"wrapup":{"started_ms":1,"total_messages":5,"done_messages":2,"runs_done":1},"new_field":true}"#;
    let read = decode_read(raw);
    assert_eq!(read.progress, serde_json::from_str::<Value>(raw).unwrap());
    assert!(matches!(
        read.status,
        WrapUpStatus::Waiting {
            until_ms: Some(123)
        }
    ));
    let read =
        decode_read(r#"{"state":"idle","wrapup":{"ended":"finished","through_message_id":"m4"}}"#);
    assert!(
        matches!(read.status, WrapUpStatus::Finished { through_message_id: Some(mid) } if mid == "m4")
    );
    let read = decode_read(r#"{"state":"idle","wrapup":{"ended":"finished"}}"#);
    assert!(matches!(
        read.status,
        WrapUpStatus::Finished {
            through_message_id: None
        }
    ));
    let read =
        decode_read(r#"{"state":"idle","wrapup":{"ended":"stopped","reason":"history_changed"}}"#);
    assert!(matches!(read.status, WrapUpStatus::Stopped));
}

#[test]
fn magic_context_summarizer_distinguishes_spending_limits_from_missing_totals() {
    let sample = |name| {
        let recorded: Value =
            serde_json::from_slice(&sample_bytes("mc-app-read-summarizer-spend-limit-v2", name))
                .unwrap();
        recorded["response"]["result"].clone()
    };
    for (name, expected) in [
        ("reached.session-data.reply.json", 1_800_032_400_000),
        ("no-reset.session-data.reply.json", 1_800_003_600_000),
    ] {
        let read = mc::decode_summarizer_read(WireReply::Result(sample(name))).unwrap();
        assert!(
            matches!(read.status, WrapUpStatus::SpendLimit { until_ms: Some(at) } if at == expected)
        );
    }
    let mut no_time = sample("no-reset.session-data.reply.json");
    no_time["row"]["summarizer"]
        .as_object_mut()
        .unwrap()
        .remove("until_ms");
    let read = mc::decode_summarizer_read(WireReply::Result(no_time)).unwrap();
    assert!(matches!(
        read.status,
        WrapUpStatus::SpendLimit { until_ms: None }
    ));
    let read = mc::decode_summarizer_read(WireReply::Result(sample(
        "totals-unsynced.session-data.reply.json",
    )))
    .unwrap();
    assert!(matches!(
        read.status,
        WrapUpStatus::Waiting {
            until_ms: Some(1_800_000_300_000)
        }
    ));
}

#[test]
fn magic_context_move_check_and_run_owner_answers() {
    let running = r#"{"result":{"state":"running","retry_after_ms":17}}"#;
    assert_eq!(
        mc::decode_move_check(wire(running)),
        Ok(MoveCheck::Running { retry_after_ms: 17 })
    );
    assert_eq!(
        mc::decode_move_run(wire(running)),
        Ok(MoveRun::Running { retry_after_ms: 17 })
    );
    assert_eq!(
        mc::decode_move_check(wire(r#"{"ok":true,"messages":9,"summaries":2}"#)),
        Ok(MoveCheck::Ok)
    );
    assert_eq!(
        mc::decode_move_check(wire(
            r#"{"state":"done","ok":true,"messages":9,"summaries":2,"prompt_tokens":80400}"#
        )),
        Ok(MoveCheck::OkWithPromptTokens {
            prompt_tokens: 80_400
        })
    );
    assert_eq!(
        mc::decode_move_check(wire(
            r#"{"ok":false,"obstacles":[{"code":"history_changed","count":1}]}"#
        )),
        Ok(MoveCheck::Refused(MoveCheckRefusal {
            obstacles: vec![json!({"code":"history_changed","count":1})],
            truncated: false,
        }))
    );
    for code in ["chat_held", "session_already_moved", "session_moved"] {
        assert_eq!(
            mc::decode_move_check(refusal(code)),
            Ok(MoveCheck::OwnerRefused(expected_refusal(
                code,
                "owner refusal"
            )))
        );
    }
    assert_eq!(mc::decode_move_check(refusal("busy")), Ok(MoveCheck::Busy));
    assert_eq!(mc::decode_move_run(refusal("busy")), Ok(MoveRun::Busy));
    assert_eq!(
        mc::decode_move_run(refusal("chat_held")),
        Ok(MoveRun::ChatHeld)
    );
    assert_eq!(
        mc::decode_move_run(refusal("not_checked")),
        Ok(MoveRun::NotChecked)
    );
    for code in ["session_already_moved", "session_moved", "list_gone"] {
        assert_eq!(
            mc::decode_move_run(refusal(code)),
            Ok(MoveRun::Refused(expected_refusal(code, "owner refusal")))
        );
    }
    for rerun in [true, false] {
        let raw = json!({"error":{"code":"move_incomplete","message":"not finished", "detail":{"rerun":rerun}}});
        assert_eq!(
            mc::decode_move_run(wire(&raw.to_string())),
            Ok(MoveRun::Incomplete { rerun })
        );
    }
    for (raw, advanced) in [
        (r#"{"view":{"version":1},"tag_checkpoint":42}"#, false),
        (
            r#"{"view":{"version":1},"tag_checkpoint":42,"source_advanced":true}"#,
            true,
        ),
    ] {
        assert_eq!(
            mc::decode_move_run(wire(raw)),
            Ok(MoveRun::Done {
                view: json!({"version":1}),
                tag_checkpoint: json!(42),
                source_advanced: advanced,
            })
        );
    }
}

#[test]
fn magic_context_move_check_bounds_refusal_detail() {
    let decode = |obstacles| {
        let MoveCheck::Refused(refusal) =
            mc::decode_move_check(WireReply::Result(json!({"ok":false,"obstacles":obstacles})))
                .unwrap()
        else {
            panic!("expected a refused check");
        };
        let detail = serde_json::to_string(&refusal).unwrap();
        assert!(detail.len() <= 4096, "{} bytes", detail.len());
        refusal
    };

    let obstacles: Vec<_> = (0..21)
        .map(|count| json!({"code":"history_changed","count":count}))
        .collect();
    let refusal = decode(obstacles[..20].to_vec());
    assert_eq!(refusal.obstacles, obstacles[..20]);
    assert!(!refusal.truncated);
    let refusal = decode(obstacles.clone());
    assert_eq!(refusal.obstacles, obstacles[..20]);
    assert!(refusal.truncated);

    // Escaping makes this obstacle too large even though the unescaped string is under 4 KiB.
    let large = json!("\\".repeat(2200));
    let small = json!({"code":"history_changed","count":1});
    let refusal = decode(vec![small.clone(), large.clone(), small.clone()]);
    assert_eq!(refusal.obstacles, [small]);
    assert!(refusal.truncated);
    let refusal = decode(vec![large]);
    assert!(refusal.obstacles.is_empty());
    assert!(refusal.truncated);

    let near_limit = json!("x".repeat(4056));
    let refusal = decode(vec![near_limit.clone(), Value::Null, Value::Null]);
    assert_eq!(refusal.obstacles, [near_limit, Value::Null]);
    assert!(refusal.truncated);
    assert_eq!(serde_json::to_vec(&refusal).unwrap().len(), 4096);
}

#[test]
fn malformed_owner_answers_are_not_transport_failures() {
    assert!(WireReply::decode(b"not json").is_err());
    assert!(WireReply::decode(br#"{"error":{"code":"chat_held"}}"#).is_err());
    assert!(matches!(
        mc::decode_summarizer_read(wire(
            r#"{"result":{"state":"ready","section":"summarizer","row":false}}"#
        )),
        Err(CallFailure::UnreadableReply)
    ));
    assert_eq!(
        mc::decode_move_check(wire(r#"{"ok":false,"obstacles":"none"}"#)),
        Err(CallFailure::UnreadableReply)
    );
    assert_eq!(
        mc::decode_move_run(wire(r#"{"view":null,"tag_checkpoint":42}"#)),
        Err(CallFailure::UnreadableReply)
    );
    for (raw, state) in [
        (r#"{"state":"deleted"}"#, Release::Deleted),
        (r#"{"state":"pending"}"#, Release::Pending),
        (r#"{"state":"absent"}"#, Release::Absent),
    ] {
        assert_eq!(
            broca::decode_release(wire(raw)),
            Ok(Answer::Accepted(state))
        );
    }
}

#[test]
fn unknown_error_code_preserves_the_owner_answer_for_each_decoder() {
    let reply = || refusal("future_owner_error");
    for (name, answer) in [
        ("abort", th::decode_abort(reply()).map(drop)),
        ("wrap up start", mc::decode_wrapup_start(reply()).map(drop)),
        (
            "summarizer read",
            mc::decode_summarizer_read(reply()).map(drop),
        ),
        ("summarizer watch hint", reply().result().map(drop)),
        ("move check", mc::decode_move_check(reply()).map(drop)),
        ("move run", mc::decode_move_run(reply()).map(drop)),
        ("release", broca::decode_release(reply()).map(drop)),
        (
            "first send",
            broca::decode_start_send(Err(subc_protocol::ErrorBody::new(
                "future_owner_error",
                "owner refusal",
            )))
            .map(drop),
        ),
    ] {
        assert_eq!(
            answer,
            Err(CallFailure::OwnerRefused {
                code: "future_owner_error".into(),
                message: "owner refusal".into(),
            }),
            "{name}"
        );
    }
}

/// A refused conditional release (llm-runner 0.10.40) is an owner refusal,
/// which stops the switch; it is never read as a release or a transport fault.
#[test]
fn conditional_release_refusals_stop_as_owner_refusals() {
    let refusals =
        crate::runtime_tests::runner::llm_runner_reader_checks_0_10_40::conditional_release_refusals();
    assert_eq!(refusals.len(), 4);
    for refusal in refusals {
        let body: subc_protocol::ErrorBody = serde_json::from_value(refusal.clone()).unwrap();
        let expected = Err(CallFailure::OwnerRefused {
            code: refusal["code"].as_str().unwrap().into(),
            message: refusal["message"].as_str().unwrap().into(),
        });
        let module_error = WireReply::from_call(Err(CallError::Module(body))).unwrap();
        assert_eq!(broca::decode_release(module_error), expected, "{refusal}");
        let enveloped = serde_json::to_vec(&json!({ "error": refusal })).unwrap();
        assert_eq!(
            broca::decode_release(WireReply::decode(&enveloped).unwrap()),
            expected,
            "{refusal}"
        );
    }
}
