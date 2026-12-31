use super::*;
use serde_json::json;
use std::{fs, path::Path};

// These sets record the app's requests and answers, not the runner's wire
// protocol or the state of a task, import or switch after it has started.
const APP_RECORDINGS: &[&str] = &[
    "agent-configuration-v1",
    "agent-configuration-skills-v1",
    "agent-persona-v1",
    "agent-sleep-v1",
    "agent-supervisor-app-v1",
    "ask-dismiss-checked-v1",
    "ask-keep-for-later-v1",
    "attachment-upload-v1",
    "desktop-operator-v1",
    "desktop-trust-required-v1",
    "harness-switch-app-v1",
    "harness-switch-app-v2",
    "hire-app-v1",
    "hire-persona-v1",
    "import-run-app-v1",
    "notice-app-v1",
    "paired-app-agent-edits-v1",
    "persona-authoring-v1",
    "persona-flows-v1",
    "person-wrote-v1",
    "plan-change-view-v1",
    "quick-sessions-v1",
    "reviews-round-send-v1",
    "reviews-v1",
    "room-repair-v1",
    "rooms-operator-v1",
    "rooms-operator-hub-v1",
    "runner-head-set-model-v1",
    "session-personas-v1",
    "worker-control-v1",
];

fn exception(operation: &str, code: &str, reply: &Value) -> Option<&'static str> {
    if operation.starts_with("rooms.") {
        match code {
            "identity_conflict"
            | "name_unknown"
            | "name_ambiguous"
            | "external_required"
            | "unknown_recipient"
            | "operator_cannot_invite_human"
            | "operator_cannot_invite_external"
            | "external_harness_unsupported" => {
                return Some("app sent an invalid address or invitee kind");
            }
            "invalid_role" | "wrong_kind" | "validation" => {
                return Some(
                    "app selected an invalid role or sent a request for the wrong room kind",
                );
            }
            "stale_lease"
            | "target_not_present"
            | "signal_target_not_post"
            | "invalid_option"
            | "poll_already_open"
            | "poll_not_open" => {
                return Some("app sent an invalid target or stale control input");
            }
            "already_exists" if operation == "rooms.create" => {
                return Some("app reused a room id with different content");
            }
            _ => {}
        }
    }
    Some(match (operation, code) {
        (_, "invalid_params" | "invalid_request" | "invalid_cursor") => "malformed request",
        ("agent.configure", "invalid") => "missing configuration input",
        ("agent.set_persona", "store_error") => "deferred: persona was saved but not applied",
        ("notice.mute", "notice.mute_invalid") => "malformed mute filter",
        ("notice.read", "notice.not_found") => {
            "deferred: notice expired before it could be marked read"
        }
        ("persona.flows.override", "flow_instance_unknown") => "deferred: automation was not found",
        ("persona.flows.override", "pin_not_supported") => {
            "app sent an unsupported kind of override"
        }
        ("persona.flows.override", "plain_connection_refused") => {
            "only an unattested caller is refused here"
        }
        ("rooms.post", "session_scope_required") => "unattested route",
        ("runner_head.flush", "next_view_unsupported") => {
            "deferred: runner has no next context reduction option"
        }
        ("import.retry", "name_not_allowed" | "tag_not_allowed") => {
            "app tried to edit a fixed field"
        }
        ("review.create", "ambiguous_attachment_ask" | "invalid_subject") => "review tool input",
        ("agent.person_wrote", "occipital_required") => "only Chat Views writes this receipt",
        ("agent.hire", _) if known_hire_failure(reply) => "hire start state",
        (
            "agent.hire",
            "hire_catalog_activation_pending" | "identity_pending" | "notice_failed",
        ) => "deferred: hire stopped outside its start or first message",
        (
            "agent.hire",
            "identity_key_conflict"
            | "identity_refused"
            | "store_error"
            | "persona_not_head_persona",
        ) => "deferred: hire refusal needs a reviewed cause",
        ("review.round", "invalid_state") => "app sent an unsupported state for the note",
        ("import.retry", "model_not_allowed") => {
            "app sent a model for a row that doesn't list it in `retryWith`"
        }
        _ => return None,
    })
}

fn known_hire_failure(reply: &Value) -> bool {
    reply["state"] == "failed" && matches!(reply["step"].as_str(), Some("d" | "e"))
}

fn refusals_in<'a>(sample: &'a Value, found: &mut Vec<(&'a str, &'a Value)>) {
    if let Some(operation) = sample.pointer("/request/method").and_then(Value::as_str) {
        let direct = [
            sample.get("reply"),
            sample.get("response"),
            sample.get("error"),
        ];
        for reply in direct
            .into_iter()
            .flatten()
            .chain(sample["replies"].as_array().into_iter().flatten())
        {
            let refusal = if reply["code"].is_string() {
                reply
            } else if reply["error"].is_object() {
                &reply["error"]
            } else {
                let result = &reply["result"];
                if result["error"].is_object() {
                    &result["error"]
                } else if result["ok"] == false
                    || result["state"] == "refused"
                    || result["status"] == "refused"
                    || (operation == "agent.hire" && result["state"] == "failed")
                {
                    result
                } else {
                    continue;
                }
            };
            if refusal["code"].is_string() {
                found.push((operation, refusal));
            }
        }
    } else if let Some(object) = sample.as_object() {
        for value in object.values() {
            refusals_in(value, found);
        }
    } else if let Some(array) = sample.as_array() {
        for value in array {
            refusals_in(value, found);
        }
    }
}

fn recorded_files(dir: &Path, visit: &mut impl FnMut(&Path, Value)) {
    for entry in fs::read_dir(dir).unwrap().map(Result::unwrap) {
        let path = entry.path();
        if path.is_dir() {
            recorded_files(&path, visit);
        } else if path.extension().is_some_and(|ext| ext == "json") {
            let sample = serde_json::from_slice(&fs::read(&path).unwrap())
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
            visit(&path, sample);
        }
    }
}

#[test]
fn all_recorded_app_action_refusals_are_classified() {
    assert!(rows::ROWS.windows(2).all(|pair| pair[0].0 < pair[1].0));
    let vectors = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors");
    let mut unclassified = Vec::new();
    let mut covered = 0;
    for set in APP_RECORDINGS {
        recorded_files(&vectors.join(set), &mut |path, sample| {
            let mut replies = Vec::new();
            refusals_in(&sample, &mut replies);
            for (operation, refusal) in replies {
                if !is_changing(operation) {
                    continue;
                }
                let code = refusal["code"].as_str().unwrap();
                if row(operation, code).is_some() {
                    covered += 1;
                } else if exception(operation, code, refusal).is_none() {
                    unclassified.push(format!(
                        "{}: {operation}: {code}",
                        path.strip_prefix(&vectors).unwrap().display()
                    ));
                }
            }
        });
    }
    assert!(covered > 0);
    unclassified.sort();
    unclassified.dedup();
    assert!(unclassified.is_empty(), "{}", unclassified.join("\n"));
}

#[test]
fn refusal_precedence_and_origin_preserve_existing_detail() {
    let mut detail = json!({"room_state":"starting", "retry_after_ms":250});
    assert!(decorate("rooms.post", "invalid_state", &mut detail));
    assert_eq!(detail["causes"][0]["code"], "meeting_not_started");
    assert_eq!(detail["retry_after_ms"], 250);

    let mut detail = json!({"code":"template_revoked", "causes":[
        {"code":"template_revoked", "group":"permission", "started":"no"},
        {"code":"provider_unready", "group":"wait", "module":"provider"}
    ]});
    assert!(decorate(
        "agent.configure",
        "flow_change_refused",
        &mut detail
    ));
    assert_eq!(detail["code"], "template_revoked");
    assert_eq!(
        detail["causes"],
        json!([
            {"code":"automation_refused", "group":"other", "started":"no"},
            {"code":"template_revoked", "group":"permission", "started":"no", "module":"basal"},
            {"code":"provider_unready", "group":"wait", "module":"provider"}
        ])
    );
}

#[test]
fn legacy_refusal_detail_stays_verbatim_and_required_values_are_checked() {
    let reply = json!({"result":{"state":"refused", "code":"placement_taken",
        "detail":"The head is still being hired.", "holder_unfinished":true,
        "fonso":{"id":"agent-1","name":"Cedar"}}});
    let decorated = decorate_result("agent.hire", &serde_json::to_vec(&reply).unwrap()).unwrap();
    let decorated: Value = serde_json::from_slice(&decorated).unwrap();
    assert_eq!(decorated["result"]["detail"], reply["result"]["detail"]);
    assert_eq!(
        decorated["result"]["causes"][0]["code"],
        "project_has_unfinished_hire"
    );
    assert_eq!(
        decorated["result"]["causes"][0]["values"]["fonso"],
        reply["result"]["fonso"]
    );
    assert!(detail_causes("rooms.create", "title_too_long", &Value::Null).is_none());
}

#[test]
fn an_apps_word_that_it_reads_causes_is_no_parameter_of_the_operation() {
    let plain = json!({"request_key":"save-1", "slug":"triage"});
    let mut params = plain.clone();
    assert!(!take_client_feature(&mut params));
    params["clientFeatures"] = json!(["causes/v1"]);
    assert!(take_client_feature(&mut params));
    assert_eq!(params, plain);

    let mut params = json!({"clientFeatures":["hire-change-titles", "causes/v1"]});
    assert!(take_client_feature(&mut params));
    assert_eq!(params, json!({"clientFeatures":["hire-change-titles"]}));
    let known = params.clone();
    assert!(!take_client_feature(&mut params));
    assert_eq!(params, known);

    // A wrong type stays for the operation to refuse.
    for wrong in [
        json!({"clientFeatures":"causes/v1"}),
        json!(["causes/v1"]),
        Value::Null,
    ] {
        let mut params = wrong.clone();
        assert!(!take_client_feature(&mut params));
        assert_eq!(params, wrong);
    }
}

#[test]
fn a_missing_persona_dependency_is_named_by_its_package() {
    let mut detail = json!({"package":"@example/flow-inherited", "version":"1.2.3"});
    assert!(decorate(
        "persona.save",
        "persona_dependency_missing",
        &mut detail
    ));
    assert_eq!(
        detail["causes"][0]["values"]["part"],
        "@example/flow-inherited"
    );
    assert!(detail.get("part").is_none());

    // A refused hire says it as `part` already.
    let mut detail = json!({"part":"@example/flow-inherited"});
    assert!(decorate(
        "agent.hire",
        "persona_dependency_missing",
        &mut detail
    ));
    assert_eq!(
        detail["causes"][0]["values"]["part"],
        "@example/flow-inherited"
    );
}
