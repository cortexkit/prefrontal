//! The recorded samples of both contracts, read through the client's own code.

use std::collections::BTreeSet;

use cortexkit_role_compaction::move_list;
use cortexkit_role_llm_runner::{
    errors, ops, sealed::SealedPart as WirePart, vectors::sealed_history::FILES,
};
use prefrontal_base::harness_move::sealed::{check_list, stored_parts};
use sha2::{Digest, Sha256};

use super::super::sealed::*;
use super::*;

const LISTS: &str = "compaction-sealed-history-v1";

/// The samples of the runner contract that belong to calls of other work: reading
/// a chat with sealed parts, and releasing a part. The packages are read by
/// the destination and never by us.
const NOT_OURS: &[&str] = &[
    "README.md",
    "export-empty-package.jsonl",
    "export-package-compaction.jsonl",
    "export-package.jsonl",
    "history-closed.json",
    "history-display-request.json",
    "history-request.json",
    "read-at-border.json",
    "read-closed-file.json",
    "read-closed.json",
    "read-live.json",
    "read-request.json",
    "release-part-answer.json",
    "release-part-replay.json",
    "release-part-request.json",
    "tag-read-closed.json",
];

fn raw(name: &str) -> &'static str {
    let (_, contents) = FILES
        .iter()
        .find(|(file, _)| *file == name)
        .unwrap_or_else(|| panic!("missing sample {name}"));
    contents
}

fn json_of(name: &str) -> Value {
    serde_json::from_str(raw(name)).unwrap()
}

fn answer_of(name: &str) -> WireReply {
    WireReply::decode(raw(name).as_bytes()).unwrap()
}

fn parts_of(name: &str) -> Vec<SealedPart> {
    stored_parts(serde_json::from_str::<Vec<WirePart>>(raw(name)).unwrap())
}

fn formats_of(head: &str) -> Formats {
    parse(json_of(head)["sealed_formats"].clone()).unwrap()
}

fn refused(refusal: &Value) -> WireReply {
    let mut error = refusal.clone();
    error["message"] = json!("owner refusal");
    WireReply::decode(&serde_json::to_vec(&json!({ "error": error })).unwrap()).unwrap()
}

/// The new model carries a variant, which the contract's requests don't know.
fn target() -> SealedTarget {
    SealedTarget {
        harness: "sample-harness".into(),
        model: json!({"provider":"sample-provider", "model":"sample-model", "variant":"high"}),
    }
}

fn package() -> MovePackage {
    parse(json_of("import-request.json")["package"].clone()).unwrap()
}

fn move_call() -> SealedMoveCall {
    SealedMoveCall {
        move_id: "move-one".into(),
        request_key: "leave-one".into(),
    }
}

#[test]
fn every_request_equals_its_recorded_sample() {
    let freeze = |input_limit| {
        freeze_params(&SealedFreezeRequest {
            move_id: "move-one".into(),
            request_key: "freeze-one".into(),
            to: target(),
            input_limit,
        })
        .unwrap()
    };
    assert_eq!(freeze(Some(4096)), json_of("freeze-request.json"));
    let mut unknown_limit = json_of("freeze-request.json");
    unknown_limit["sealed"]
        .as_object_mut()
        .unwrap()
        .remove("input_limit");
    assert_eq!(freeze(None), unknown_limit);

    assert_eq!(
        export_params(&SealedExportRequest {
            move_id: "move-one".into(),
            request_key: "export-one".into(),
            through_mid: "msg-1651".into(),
            reader: "runner-cedar".into(),
        })
        .unwrap(),
        json_of("export-request.json")
    );

    // The sample leaves out the optional name. We always send one.
    let mut import = json_of("import-request.json");
    import["session_name"] = json!("ses_new");
    assert_eq!(
        import_params(&SealedImportRequest {
            move_id: "move-one".into(),
            request_key: "import-one".into(),
            runner: "runner-cedar".into(),
            to: target(),
            session_name: "ses_new".into(),
            package: package(),
            parts: parts_of("parts.json"),
        })
        .unwrap(),
        import
    );

    assert_eq!(
        leave_params(&move_call()).unwrap(),
        json_of("leave-request.json")
    );
    // An abort carries the same two members and nothing about sealed parts.
    assert_eq!(value(move_call()).unwrap(), json_of("leave-request.json"));
}

#[test]
fn every_freeze_answer_says_where_the_chat_stands() {
    let frozen = |fits| {
        Some(SealedHistory {
            parts: parts_of("parts.json"),
            fits,
            size: None,
            through: NewestMessage {
                mid: "msg-1651".into(),
                source_entry: 1651,
            },
        })
    };
    let answered = |history, formats| SealedFreeze::Frozen { history, formats };
    for (name, expected) in [
        (
            "freeze-sealing.json",
            SealedFreeze::Sealing {
                done: 1500,
                total: 1650,
            },
        ),
        ("freeze-draining.json", SealedFreeze::Busy(None)),
        ("freeze-fits.json", answered(frozen(true), None)),
        ("freeze-does-not-fit.json", answered(frozen(false), None)),
        (
            "freeze-too-large.json",
            answered(
                frozen(false).map(|history| SealedHistory {
                    size: Some(231_400),
                    ..history
                }),
                None,
            ),
        ),
        (
            "freeze-formats.json",
            answered(frozen(true), Some(formats_of("head-sealed-formats.json"))),
        ),
        ("freeze-no-seal.json", answered(None, None)),
    ] {
        assert_eq!(
            decode_freeze(answer_of(name)),
            Ok(Answer::Accepted(expected)),
            "{name}"
        );
    }

    for (wire_size, size) in [(json!(180_000), Some(180_000)), (json!("unknown"), None)] {
        let mut answer = json_of("freeze-does-not-fit.json");
        answer["sealed"]["size"] = wire_size;
        let expected = SealedHistory {
            size,
            ..frozen(false).unwrap()
        };
        assert_eq!(
            decode_freeze(WireReply::Result(answer)),
            Ok(Answer::Accepted(answered(Some(expected), None)))
        );
    }

    let paused = |reason: &str| {
        let mut answer = json_of("freeze-draining.json");
        answer["paused"] = json!(reason);
        decode_freeze(WireReply::Result(answer))
    };
    // Nothing resumes these while the chat is frozen.
    for reason in ["account_limit", "spend_limit", "auth_required", "tool_held"] {
        assert_eq!(
            paused(reason),
            Ok(Answer::Accepted(SealedFreeze::Paused(reason.into())))
        );
    }
    for reason in ["concurrency_full", "restart"] {
        let Ok(Answer::Accepted(SealedFreeze::Busy(Some(blocker)))) = paused(reason) else {
            panic!("a turn paused for {reason} goes on by itself")
        };
        assert_eq!(blocker.code, reason);
    }

    // Neither answer says for sure whether the chat is frozen, or up to where.
    let mut both = json_of("freeze-sealing.json");
    both["idle"] = json!(true);
    let mut no_newest = json_of("freeze-fits.json");
    no_newest.as_object_mut().unwrap().remove("through");
    for broken in [both, no_newest, json!({"frozen":true, "busy":false})] {
        assert_eq!(
            decode_freeze(WireReply::Result(broken)),
            Err(CallFailure::UnreadableReply)
        );
    }
}

#[test]
fn export_import_and_leave_answers_are_read_whole() {
    assert_eq!(
        decode_export("runner-maple", answer_of("export-answer.json")),
        Ok(Answer::Accepted(package()))
    );
    for (field, broken) in [
        ("format", json!("harness-move/v2")),
        ("sha256", json!("short")),
        ("package_id", json!("")),
    ] {
        let mut answer = json_of("export-answer.json");
        answer[field] = broken;
        assert_eq!(
            decode_export("runner-maple", WireReply::Result(answer)),
            Err(CallFailure::UnreadableReply),
            "{field}"
        );
    }

    let Ok(Answer::Accepted(import)) = decode_import(answer_of("import-answer.json")) else {
        panic!("import-answer.json: expected a staged session")
    };
    assert_eq!(import.session_id_new, "session-new");
    assert_eq!(import.session_ref_new, "target-session");
    // The list it names is the version 2 list that Magic Context then reads. We
    // hand on its description only.
    let list = sample_bytes(LISTS, "move-single.json");
    assert_eq!(
        import.list,
        Some(MoveList {
            id: "list-one".into(),
            messages: 1,
            bytes: list.len() as u64,
            sha256: format!("{:x}", Sha256::digest(&list)),
        })
    );
    assert_eq!(
        value(MoveListRef {
            served_by: ListOwner::Destination,
            list: import.list.unwrap(),
        })
        .unwrap(),
        json!({
            "served_by": "destination", "id": "list-one", "messages": 1, "bytes": 1146,
            "sha256": "ffc62ad8db02fcdd125c324301719cee0ae2c24628193bb1b63c7209bc16352e",
        })
    );
    // The old session had no compaction provider, so there is nothing to list.
    assert_eq!(
        decode_import(answer_of("import-answer-no-list.json")),
        Ok(Answer::Accepted(SealedImport {
            session_id_new: "session-new".into(),
            session_ref_new: "target-session".into(),
            list: None,
        }))
    );
    for (field, broken) in [("session_id_new", json!("")), ("list", json!({"id":"x"}))] {
        let mut answer = json_of("import-answer.json");
        answer[field] = broken;
        assert_eq!(
            decode_import(WireReply::Result(answer)),
            Err(CallFailure::UnreadableReply),
            "{field}"
        );
    }

    assert_eq!(
        decode_leave(answer_of("leave-answer.json")),
        Ok(Answer::Accepted(()))
    );
    assert_eq!(
        decode_abort(answer_of("leave-answer.json")),
        Ok(Answer::Accepted(()))
    );
    assert_eq!(
        decode_install_view(WireReply::Result(json!({"version":4, "checksum":"c"}))),
        Ok(Answer::Accepted(()))
    );
}

#[test]
fn every_recorded_bad_list_of_parts_is_refused() {
    let saved = parts_of("parts.json");
    assert_eq!(check_list(None, &saved), Ok(()));
    assert_eq!(check_list(Some(&saved), &saved), Ok(()));
    assert_eq!(
        check_list(Some(&saved), &parts_of("parts-grown.json")),
        Ok(())
    );
    let reasons = [
        ("bad-border-back.json", "last_part_shrank"),
        ("bad-border-mid.json", "last_message_changed"),
        ("bad-earlier-position.json", "older_part_changed"),
        ("bad-gap.json", "message_numbers_broken"),
        ("bad-incarnation.json", "last_part_replaced"),
        ("bad-removed.json", "part_lost"),
        ("bad-tag-back.json", "last_part_shrank"),
    ];
    let recorded = FILES.iter().map(|(name, _)| *name);
    assert!(recorded
        .filter(|name| name.starts_with("bad-"))
        .eq(reasons.iter().map(|(name, _)| *name)));
    for (name, reason) in reasons {
        assert_eq!(
            check_list(Some(&saved), &parts_of(name)),
            Err(reason),
            "{name}"
        );
    }
}

/// A new sample must get a test or a reason not to have one.
#[test]
fn every_runner_sample_is_read_here_or_belongs_to_other_work() {
    let source = include_str!("sealed.rs");
    for (name, _) in FILES {
        let used = source.matches(&format!("\"{name}\"")).count();
        assert!(used > 0, "{name} has no test");
    }
    for name in NOT_OURS {
        assert!(FILES.iter().any(|(file, _)| file == name), "{name}");
    }
}

type Decode = fn(WireReply) -> CallResult<()>;

fn done<T>(answer: CallResult<Answer<T, Refused>>) -> CallResult<()> {
    match answer? {
        Answer::Accepted(_) => panic!("a refusal was read as done"),
        // What the driver's forward path makes of it.
        Answer::Refused(refusal) => Err(CallFailure::OwnerRefused {
            code: format!("final:{}", refusal.code),
            message: refusal.message,
        }),
    }
}

const CALLS: [(&str, Decode); 6] = [
    ("freeze", |reply| done(decode_freeze(reply))),
    ("export", |reply| done(decode_export("runner", reply))),
    ("import", |reply| done(decode_import(reply))),
    ("view", |reply| done(decode_install_view(reply))),
    ("abort", |reply| done(decode_abort(reply))),
    ("leave", |reply| done(decode_leave(reply))),
];

/// Say in one word what the driver does next.
fn outcome(call: &str, refusal: &Value) -> &'static str {
    let (_, decode) = CALLS.iter().find(|(name, _)| *name == call).unwrap();
    let code = refusal["code"].as_str().unwrap();
    match decode(refused(refusal)).unwrap_err() {
        CallFailure::Transport {
            owner_code: Some(owner),
            before_dispatch: true,
            ..
        } if owner == code => "retry",
        CallFailure::OwnerRefused { code: got, .. } if got == format!("final:{code}") => "final",
        CallFailure::OwnerRefused { code: got, .. } if got == code => "stop",
        other => panic!("{call}: {code}: {other:?}"),
    }
}

/// `final` stops the switch too. It also tells the cleanup that the refused call
/// did nothing, so that the chat is thawed at once.
#[test]
fn every_refusal_the_contract_names_has_one_outcome_per_call() {
    use errors::*;
    let table: &[(&str, Value, &[(&str, &str)])] = &[
        (
            INVALID_PARAMS,
            json!({"field":"session_name"}),
            &[
                ("freeze", "final"),
                ("export", "final"),
                ("import", "final"),
                ("view", "final"),
                ("abort", "stop"),
                ("leave", "stop"),
            ],
        ),
        (
            HARNESS_MOVE_NOT_PERMITTED,
            Value::Null,
            &[
                ("freeze", "final"),
                ("export", "final"),
                ("import", "final"),
                ("view", "final"),
                ("abort", "stop"),
                ("leave", "stop"),
            ],
        ),
        (
            HARNESS_MOVE_KEY_REUSED,
            Value::Null,
            &[
                ("freeze", "final"),
                ("export", "final"),
                ("import", "final"),
                ("abort", "stop"),
                ("leave", "stop"),
            ],
        ),
        (
            HARNESS_MOVE_UNSUPPORTED,
            json!({"harness":"pi"}),
            &[
                ("freeze", "final"),
                ("export", "final"),
                ("import", "final"),
            ],
        ),
        (HARNESS_MOVE_CONFLICT, Value::Null, &[("freeze", "retry")]),
        (HARNESS_MOVE_NOT_FROZEN, Value::Null, &[("export", "retry")]),
        (
            HARNESS_MOVE_SOURCE_ADVANCED,
            json!({"newest_mid":"m"}),
            &[("export", "final")],
        ),
        (
            HARNESS_MOVE_ENTRY_UNNUMBERED,
            json!({"mid":"m"}),
            &[("export", "final")],
        ),
        (
            HARNESS_MOVE_PACKAGE_GONE,
            Value::Null,
            &[("import", "final")],
        ),
        (
            HARNESS_MOVE_PACKAGE_INVALID,
            json!({"reason":"sealed_mismatch"}),
            &[("import", "final")],
        ),
        (
            HARNESS_MOVE_SOURCE_UNAVAILABLE,
            Value::Null,
            &[("import", "retry")],
        ),
        (HARNESS_MOVE_STARTED, Value::Null, &[("abort", "stop")]),
        ("install_view_refused", Value::Null, &[("view", "final")]),
        (
            "tag_checkpoint_mismatch",
            json!({"expected":7, "sent":6}),
            &[("view", "final")],
        ),
        (
            "cut_before_move",
            json!({"moved_through":"m"}),
            &[("view", "final")],
        ),
    ];
    for (code, detail, calls) in table {
        for (call, expected) in *calls {
            let refusal = json!({"code":code, "detail":detail});
            assert_eq!(outcome(call, &refusal), *expected, "{call}: {code}");
        }
    }
}

#[test]
fn a_freeze_refused_for_the_disk_keeps_its_sizes() {
    let recorded: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/thalamus-switch-disk-full-v1/session.freeze.refusal.json"
    ))
    .unwrap();
    let freeze = |detail| {
        let mut refusal = recorded.clone();
        refusal["detail"] = detail;
        decode_freeze(WireReply::Error(refusal)).unwrap()
    };
    assert_eq!(
        freeze(recorded["detail"].clone()),
        Answer::Accepted(SealedFreeze::NoSpace {
            free_bytes: Some(536_870_911),
            needed_bytes: 536_870_912,
        })
    );
    // Third-Party Harnesses before 0.1.5 names no sizes.
    for detail in [json!({"reason":"not_enough_space"}), json!({}), Value::Null] {
        assert!(matches!(freeze(detail), Answer::Refused(_)));
    }
}

#[test]
fn every_recorded_refusal_has_one_outcome() {
    let expected = [
        ("sealed_history_required", "freeze", "final"),
        ("sealed_history_unavailable", "freeze", "final"),
        ("harness_move_numbering_differs", "import", "final"),
        ("message_id_repeated", "import", "final"),
        ("undo_past_sealed", "", ""),
        ("session_left", "", ""),
        ("session_not_frozen", "leave", "stop"),
        ("sealed_part_in_use", "", ""),
        ("sealed_history_not_requested", "", ""),
        ("sealed_part_unreadable", "import", "retry"),
        ("sealed_history_not_carried", "", ""),
    ];
    let recorded = json_of("refusals.json");
    let recorded = recorded.as_array().unwrap();
    assert_eq!(recorded.len(), expected.len());
    for (refusal, (code, call, outcome_expected)) in recorded.iter().zip(expected) {
        assert_eq!(refusal["code"], code);
        // The ones without a call answer reads, undo, release and archives. If a
        // runner sent one here all the same, it would stop the switch.
        let calls: Vec<_> = match call {
            "" => CALLS.iter().map(|(name, _)| *name).collect(),
            call => vec![call],
        };
        for call in calls {
            let expected = if outcome_expected.is_empty() {
                "stop"
            } else {
                outcome_expected
            };
            assert_eq!(outcome(call, refusal), expected, "{call}: {code}");
        }
    }
    let export = json!({"code":"sealed_history_required"});
    assert_eq!(outcome("export", &export), "final");
    // Only a key or a disk that is away for now may be asked again.
    for (reason, expected) in [
        ("key_unavailable", "retry"),
        ("io", "retry"),
        ("missing", "final"),
        ("damaged", "final"),
        ("unsupported", "final"),
        ("mismatch", "final"),
    ] {
        let refusal = json!({"code":"sealed_part_unreadable", "detail":{"reason":reason}});
        assert_eq!(outcome("import", &refusal), expected, "{reason}");
    }
}

#[test]
fn an_unknown_refusal_stops_every_call_under_its_own_code() {
    for (call, _) in CALLS {
        assert_eq!(outcome(call, &json!({"code":"future_code"})), "stop");
    }
}

/// The daemon answers for a module that restarts, maybe after the call got
/// through, so it goes out again and counts as possibly done.
#[test]
fn a_module_that_restarts_leaves_every_call_unknown() {
    for (call, decode) in CALLS {
        let failure = decode(refused(&json!({"code":"module_restarting"}))).unwrap_err();
        assert!(
            matches!(
                failure,
                CallFailure::Transport {
                    before_dispatch: false,
                    ..
                }
            ),
            "{call}: {failure:?}"
        );
    }
}

/// A description that declares the group, as small as the contract allows.
fn sealing_describe(member: Value) -> Value {
    let group = cortexkit_role_llm_runner::capabilities::SEALED_HISTORY;
    let mut served = cortexkit_role_llm_runner::REQUIRED_OPS.to_vec();
    served.extend([ops::SEALED_HISTORY_LEAVE, ops::SEALED_HISTORY_RELEASE_PART]);
    json!({
        "majors": [{"version":"llm-runner/v1", "ops":served, "stability":"alpha"}],
        "implementation_version": "test",
        "capabilities": [group],
        "session_capabilities_from": "baseline",
        "sealed_history": member,
    })
}

#[test]
fn a_runner_seals_only_when_it_declares_the_group_correctly() {
    let stores = |describe| decode_stores(WireReply::Result(describe));
    let declared = sealing_describe(json_of("describe-member.json"));
    assert_eq!(
        stores(declared.clone()),
        Ok(Some(SealedStores {
            store: "maple".into(),
            reads: vec!["maple".into(), "cedar".into()],
            formats: None,
        }))
    );
    let named = json_of("describe-member-formats.json");
    assert_eq!(
        stores(sealing_describe(named.clone()))
            .unwrap()
            .unwrap()
            .formats,
        Some(parse(named["formats"].clone()).unwrap())
    );
    // Thalamus as it answers with sealed history switched on and off.
    let recorded = |text| serde_json::from_str::<Value>(text).unwrap();
    let with = recorded(include_str!(
        "../../../../../test-vectors/thalamus-sealed-history-describe-v5.5/with-sealed-history.json"
    ));
    let formats: Formats = parse(with["sealed_history"]["formats"].clone()).unwrap();
    assert!(formats["broca"].contains(&"record-fields/v21".into()));
    // What the plan of a module that the person allowed asks of a runner.
    let runner = crate::runner_head_runtime::runner_capabilities(&with);
    assert!(runner.declares_pre_user_replace);
    assert!(runner.declares_hook_structured);
    assert_eq!(
        stores(with),
        Ok(Some(SealedStores {
            store: "thalamus-harness".into(),
            reads: vec!["thalamus-harness".into(), "broca".into()],
            formats: Some(formats),
        }))
    );
    assert_eq!(
        stores(recorded(include_str!(
            "../../../../../test-vectors/thalamus-sealed-history-describe-v5.5/without-sealed-history.json"
        ))),
        Ok(None)
    );
    // A runner of before the contract, whatever else its description lacks.
    assert_eq!(stores(json!({"capabilities":["plans"]})), Ok(None));
    for (field, broken) in [
        ("capabilities", json!([])),
        ("sealed_history", Value::Null),
        (
            "sealed_history",
            json!({"store":"maple", "reads":["cedar"]}),
        ),
    ] {
        let mut describe = declared.clone();
        describe[field] = broken;
        assert_eq!(
            stores(describe),
            Err(CallFailure::UnreadableReply),
            "{field}"
        );
    }
}

/// Only the runner itself can say that it can't tell. No answer, or one that
/// can't be read, says nothing about the chat.
#[test]
fn a_chats_needed_formats_are_named_unknown_or_unanswered() {
    let mut head = json_of("head-sealed-formats.json");
    assert_eq!(
        decode_chat_sealing(answer_of("head-sealed-formats.json")),
        Ok(ChatSealing {
            formats: Some(formats_of("head-sealed-formats.json")),
            blocked: None,
        })
    );
    head.as_object_mut().unwrap().remove("sealed_formats");
    let unknown = Ok(ChatSealing::default());
    assert_eq!(
        decode_chat_sealing(WireReply::Result(head.clone())),
        unknown
    );
    head["seal_blocked"] = json!({"reason":"calls_unanswered","message":"message 7"});
    assert_eq!(
        decode_chat_sealing(WireReply::Result(head)),
        Ok(ChatSealing {
            formats: None,
            blocked: Some("calls_unanswered".into()),
        })
    );
    for code in ["session_not_found", "future_code"] {
        let refusal = refused(&json!({ "code": code }));
        assert_eq!(decode_chat_sealing(refusal), unknown, "{code}");
    }
    assert!(matches!(
        decode_chat_sealing(refused(&json!({"code":"module_restarting"}))),
        Err(CallFailure::Transport { .. })
    ));
    assert_eq!(
        decode_chat_sealing(WireReply::Result(json!({}))),
        Err(CallFailure::UnreadableReply)
    );
}

/// Recorded answers of Third-Party Harnesses for chats that it can't seal.
#[test]
fn the_runners_recorded_answers_say_why_a_chat_cannot_be_sealed() {
    for (head, reason) in [
        (
            include_str!("../../../../../test-vectors/thalamus-seal-blocked-v1/head-seal-blocked-damaged.json"),
            "damaged",
        ),
        (
            include_str!("../../../../../test-vectors/thalamus-seal-blocked-v1/head-seal-blocked-unsupported.json"),
            "unsupported",
        ),
    ] {
        let head = serde_json::from_str(head).unwrap();
        let sealing = decode_chat_sealing(WireReply::Result(head)).unwrap();
        assert_eq!(sealing.blocked.as_deref(), Some(reason));
    }
    // The runner contract's own example.
    let sealing = decode_chat_sealing(answer_of("head-seal-blocked.json")).unwrap();
    assert_eq!(sealing.blocked.as_deref(), Some("unsupported"));
    assert!(sealing.formats.is_some());
}

#[test]
fn magic_context_follows_only_when_the_catalog_says_so() {
    let module = |provides: Value| {
        vec![
            json!({"module_id":"other", "capabilities":{"provides":["compaction-sealed-history/v1"]}}),
            json!({"module_id":"magic-context", "capabilities":{"provides":provides}}),
        ]
    };
    let follows = |modules: &[Value]| mc::provides_sealed_history(modules);
    let declared = module(json!([
        "compaction-provider/v2",
        "compaction-sealed-history/v1"
    ]));
    assert_eq!(follows(&declared), Ok(true));
    assert_eq!(
        follows(&module(json!(["compaction-provider/v2"]))),
        Ok(false)
    );
    assert_eq!(follows(&[json!({"module_id":"magic-context"})]), Ok(false));
    assert!(matches!(
        follows(&declared[..1]),
        Err(CallFailure::Transport { .. })
    ));
}

/// The list of a chat of which nothing is closed has no border. Magic Context
/// takes it with the view that the old chat had, which can drop results long
/// before anything is summarized. We hand on its description only.
#[test]
fn a_move_list_without_a_border_keeps_a_view_without_a_cut() {
    use cortexkit_role_compaction::view::{Edit, EditOp, View};

    let mut value: Value =
        serde_json::from_slice(&sample_bytes(LISTS, "move-single.json")).unwrap();
    value.as_object_mut().unwrap().remove("sealed_through");
    for ordinal in [
        "/messages/0/entry/ordinal",
        "/messages/0/source/0/ordinal",
        "/newest/ordinal",
        "/source_newest/ordinal",
    ] {
        *value.pointer_mut(ordinal).unwrap() = json!(1);
    }
    let dropped = |part: &str| {
        let op = EditOp::Drop {
            mid: "msg-1651".into(),
            part: Some(part.into()),
        };
        Edit::new(1, op)
    };
    let view = View::seal(1, vec![dropped("result-one"), dropped("result-two")]);
    value["view"] = json!(view);
    let list: move_list::MoveList = serde_json::from_value(value).unwrap();
    assert_eq!(list.border(), None);
    assert_eq!(list.view, Some(view));
    assert_eq!(move_list::check(&list), Ok(()));
}

/// Magic Context reads the list itself. For each recorded bad list, the code the
/// contract gives it must reach the person as it is and stop the switch.
#[test]
fn magic_contexts_refusal_of_every_bad_list_is_kept_as_it_is() {
    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(LISTS);
    let mut codes = BTreeSet::new();
    let mut read = (0, 0);
    for entry in std::fs::read_dir(directory).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        let check = |name: &str| {
            serde_json::from_slice::<move_list::MoveList>(&sample_bytes(LISTS, name))
                .map_err(|_| move_list::LIST_UNREADABLE)
                .and_then(|list| move_list::check(&list).map_err(|error| error.code()))
        };
        if name.starts_with("move-") {
            assert_eq!(check(&name), Ok(()), "{name}");
            read.0 += 1;
        } else if name.starts_with("bad-") {
            codes.insert(check(&name).expect_err(&name));
            read.1 += 1;
        }
    }
    assert_eq!(read, (13, 22));
    // What only Magic Context's own store can tell.
    codes.extend([
        move_list::VIEW_MISMATCH,
        move_list::BORDER_PAST_CUT,
        move_list::BORDER_MISMATCH,
        move_list::FIRST_VIEW_INVALID,
        move_list::FIRST_REQUEST_TOO_LARGE,
    ]);
    assert_eq!(codes.len(), 9);
    for code in codes {
        let expected = expected_refusal(code, "owner refusal");
        assert_eq!(
            mc::decode_move_check(refusal(code)),
            Ok(MoveCheck::OwnerRefused(expected))
        );
        let expected = expected_refusal(code, "owner refusal");
        assert_eq!(
            mc::decode_move_run(refusal(code)),
            Ok(MoveRun::Refused(expected))
        );
    }
}

#[test]
fn a_call_that_carries_the_whole_chat_gets_more_time() {
    for op in [ops::HARNESS_MOVE_EXPORT, ops::HARNESS_MOVE_IMPORT] {
        assert_eq!(options(op).timeout, WHOLE_CHAT_TIMEOUT);
    }
    assert_eq!(options(ops::HARNESS_MOVE_FREEZE).timeout, CALL_TIMEOUT);
}
