//! Whole switches that Thalamus recorded from the real programs, replayed through the
//! client: it must send the recorded requests and read the recorded answers.

use std::path::Path;

use cortexkit_role_llm_runner::ops;
use prefrontal_base::harness_move::sealed::check_list;

use super::super::sealed::*;
use super::*;

struct Call {
    method: String,
    params: Value,
    answer: WireReply,
}

/// The calls of one recording, in order.
fn calls(recording: &str) -> Vec<Call> {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/thalamus-switch-calls-v1")
        .join(recording);
    let mut files: Vec<_> = std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    files.sort();
    files
        .iter()
        .map(|file| {
            let mut call: Value = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
            Call {
                method: text(&call["request"]["method"]).unwrap().into(),
                params: call["request"]["params"].take(),
                answer: WireReply::decode(&serde_json::to_vec(&call["answer"]).unwrap()).unwrap(),
            }
        })
        .collect()
}

fn accepted<T: std::fmt::Debug>(answer: CallResult<Answer<T, Refused>>) -> T {
    match answer {
        Ok(Answer::Accepted(value)) => value,
        other => panic!("a recorded answer wasn't accepted: {other:?}"),
    }
}

fn string(value: &Value) -> String {
    text(value).unwrap().into()
}

/// What an earlier answer of the switch gave for the later requests.
#[derive(Default)]
struct Switch {
    frozen: Option<SealedHistory>,
    package: Option<MovePackage>,
    to: Option<SealedTarget>,
}

/// The recorded calls as the same programs make them for a chat of which nothing
/// is closed: the list of parts is empty, wherever it stands.
fn without_parts(mut calls: Vec<Call>) -> Vec<Call> {
    for call in &mut calls {
        if let Some(sealed) = call.params.pointer_mut("/sealed/parts") {
            *sealed = json!([]);
        }
        if let WireReply::Result(result) = &mut call.answer {
            if let Some(sealed) = result.pointer_mut("/sealed/parts") {
                *sealed = json!([]);
            }
        }
    }
    calls
}

/// Replays the calls of one recording and returns the methods of each switch in it.
fn replay(recording: &str, calls: Vec<Call>) -> Vec<Vec<String>> {
    let mut switches: Vec<Vec<String>> = vec![Vec::new()];
    let mut saved_parts = None;
    let mut switch = Switch::default();
    for Call {
        method,
        params,
        answer,
    } in calls
    {
        let move_id = || string(&params["move_id"]);
        let request_key = || string(&params["request_key"]);
        let steps = switches.last_mut().unwrap();
        if steps.last() != Some(&method) {
            steps.push(method.clone());
        }
        match method.as_str() {
            ops::HARNESS_MOVE_FREEZE => {
                let to = SealedTarget {
                    harness: string(&params["sealed"]["to"]["harness"]),
                    // The switch knows the chosen variant too, but it isn't sent here.
                    model: {
                        let mut model = params["sealed"]["to"]["model"].clone();
                        model["variant"] = json!("high");
                        model
                    },
                };
                let request = SealedFreezeRequest {
                    move_id: move_id(),
                    request_key: request_key(),
                    to: to.clone(),
                    input_limit: None,
                };
                assert_eq!(freeze_params(&request).unwrap(), params);
                switch.to = Some(to);
                match accepted(decode_freeze(answer)) {
                    SealedFreeze::Sealing { done, total } => assert!(done < total),
                    SealedFreeze::Frozen { history, .. } => {
                        let history = history.expect("the chat can be sealed");
                        assert_eq!(
                            check_list(saved_parts.as_deref(), &history.parts),
                            Ok(()),
                            "{recording}"
                        );
                        saved_parts = Some(history.parts.clone());
                        switch.frozen = Some(history);
                    }
                    busy => panic!("nothing runs in the recorded chat: {busy:?}"),
                }
            }
            ops::HARNESS_MOVE_EXPORT => {
                let request = SealedExportRequest {
                    move_id: move_id(),
                    request_key: request_key(),
                    through_mid: switch.frozen.as_ref().unwrap().through.mid.clone(),
                    reader: string(&params["reader"]),
                };
                assert_eq!(export_params(&request).unwrap(), params);
                switch.package = Some(accepted(decode_export("thalamus-harness", answer)));
            }
            ops::HARNESS_MOVE_IMPORT => {
                let request = SealedImportRequest {
                    move_id: move_id(),
                    request_key: request_key(),
                    runner: "thalamus-harness".into(),
                    to: switch.to.clone().unwrap(),
                    session_name: string(&params["session_name"]),
                    package: switch.package.clone().unwrap(),
                    parts: switch.frozen.as_ref().unwrap().parts.clone(),
                };
                assert_eq!(import_params(&request).unwrap(), params);
                let import = accepted(decode_import(answer));
                assert_eq!(import.session_id_new, request.session_name);
                assert!(import.list.unwrap().messages > 0);
            }
            "session.install_view" => {
                let request = InstallViewRequest {
                    view: params["view"].clone(),
                    tag_checkpoint: params["tag_checkpoint"].clone(),
                };
                assert_eq!(value(request).unwrap(), params);
                accepted(decode_install_view(answer));
            }
            ops::SEALED_HISTORY_LEAVE => {
                let request = SealedMoveCall {
                    move_id: move_id(),
                    request_key: request_key(),
                };
                assert_eq!(leave_params(&request).unwrap(), params);
                accepted(decode_leave(answer));
                switch = Switch::default();
                switches.push(Vec::new());
            }
            other => panic!("{other} isn't a call of a switch"),
        }
    }
    assert_eq!(switches.pop(), Some(Vec::new()), "the last switch ended");
    switches
}

#[test]
fn recorded_switches_are_sent_and_read_as_recorded() {
    let one = [
        ops::HARNESS_MOVE_FREEZE,
        ops::HARNESS_MOVE_EXPORT,
        ops::HARNESS_MOVE_IMPORT,
        "session.install_view",
        ops::SEALED_HISTORY_LEAVE,
    ]
    .map(String::from)
    .to_vec();
    for (recording, switches) in [
        ("there-and-back", 2),
        ("without-a-marker", 2),
        ("to-antigravity", 1),
    ] {
        for calls in [calls(recording), without_parts(calls(recording))] {
            assert_eq!(
                replay(recording, calls),
                vec![one.clone(); switches],
                "{recording}"
            );
        }
    }
}

/// The way back can't lose the parts that the way there was committed with.
#[test]
fn a_recorded_list_with_parts_is_never_followed_by_an_empty_one() {
    let frozen: Vec<_> = calls("there-and-back")
        .into_iter()
        .filter(|call| call.method == ops::HARNESS_MOVE_FREEZE)
        .filter_map(|call| match accepted(decode_freeze(call.answer)) {
            SealedFreeze::Frozen { history, .. } => Some(history.unwrap().parts),
            _ => None,
        })
        .collect();
    assert_eq!(check_list(Some(&frozen[0]), frozen.last().unwrap()), Ok(()));
    assert_eq!(check_list(Some(&frozen[0]), &[]), Err("part_lost"));
}
