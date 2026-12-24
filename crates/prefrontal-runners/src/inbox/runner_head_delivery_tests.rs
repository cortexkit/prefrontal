use super::*;
#[cfg(test)]
use crate::inbox::manifest::runner_delivery::group;
#[cfg(test)]
use crate::inbox::manifest::runner_delivery::Group;
#[cfg(test)]
use cortexkit_role_agent_inbox::post::Attention;

#[cfg(test)]
#[test]
fn send_promote_inbox_delivery_and_notice_projection_are_unchanged() {
    crate::llm_runner_consumer::send_promote_describe_tests::unchanged(|description| {
        let mut projected = Vec::new();
        for marker in ["h", "r", "i"] {
            for keep in [false, true] {
                let request = crate::runner_head::core_send_request(
                    json!({"send_id":"send-promote-notice", "prompt":"notice",
                        "_core_inbox_delivery":marker, "_core_inbox_keep":keep}),
                    description,
                );
                assert!(request.get("_core_inbox_delivery").is_none());
                if marker == "h" {
                    assert_eq!(request["delivery"], json!(["steer", "idle_start"]));
                } else if marker == "r" && !(keep && supports_notice_keep(description)) {
                    assert_eq!(request["delivery"], json!(["tool_result", "idle_start"]));
                }
                projected.push(request);
            }
        }
        (
            supports_notice_keep(description),
            supports_notice_with_speaks_for(description),
            projected,
        )
    });
}

#[cfg(test)]
#[test]
fn fork_answer_inbox_delivery_and_notice_projection_are_unchanged() {
    crate::llm_runner_consumer::broca_fork_answer_tests::unchanged(|description| {
        let mut projected = Vec::new();
        for marker in ["h", "r", "i"] {
            for keep in [false, true] {
                let request = crate::runner_head::core_send_request(
                    json!({"send_id":"fork-answer-notice", "prompt":"notice", "_core_inbox_delivery":marker,
                        "_core_inbox_keep":keep, "notice":{"speaks_for":"person"}}),
                    description,
                );
                assert!(request.get("_core_inbox_delivery").is_none());
                if marker == "h" {
                    assert_eq!(request["delivery"], json!(["steer", "idle_start"]));
                } else if marker == "r" {
                    assert_eq!(request["delivery"], json!(["tool_result", "idle_start"]));
                }
                projected.push(request);
            }
        }
        (
            supports_notice_keep(description),
            supports_notice_with_speaks_for(description),
            projected,
        )
    });
}

pub fn describes() -> Vec<Value> {
    let thalamus: Value = serde_json::from_slice(include_bytes!(
        "../../../prefrontal-core-module/src/llm_runner_consumer/fixtures/thalamus-role-describe.json"
    ))
    .unwrap();
    let broca_before: Value = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/broca-turn-system-v1/before/role-describe.response.json"
    ))
    .unwrap();
    let broca_after: Value = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/broca-turn-system-v1/after/role-describe.response.json"
    ))
    .unwrap();
    vec![
        thalamus["result"].clone(),
        broca_before["result"].clone(),
        broca_after["result"].clone(),
    ]
}

/// A session without `steer` can deliver a small urgent message at the next
/// tool result. A message too large for a tool result waits for idle.
#[cfg(test)]
#[test]
fn urgent_send_without_declared_steer_rides_the_next_tool_result() {
    let thalamus: Value = serde_json::from_slice(include_bytes!(
        "../../../prefrontal-core-module/src/llm_runner_consumer/fixtures/thalamus-role-describe.json"
    ))
    .unwrap();
    let mut describe = thalamus["result"].clone();
    describe["delivery_order_modes"]
        .as_array_mut()
        .unwrap()
        .retain(|mode| mode != "steer");
    let urgent = crate::runner_head::core_send_request(
        json!({"send_id":"wake", "prompt":"notice", "_core_inbox_delivery":"h"}),
        &describe,
    );
    assert_eq!(urgent["delivery"], json!(["tool_result", "idle_start"]));
    assert!(urgent.get("yield").is_none());
    let large = crate::runner_head::core_send_request(
        json!({"send_id":"wake", "prompt":"x".repeat(8 * 1024 + 1), "_core_inbox_delivery":"h"}),
        &describe,
    );
    assert_eq!(large["delivery"], json!(["idle_start"]));
    // A session that still declares steer is unchanged.
    let steering = crate::runner_head::core_send_request(
        json!({"send_id":"wake", "prompt":"notice", "_core_inbox_delivery":"h"}),
        &thalamus["result"],
    );
    assert_eq!(steering["delivery"], json!(["steer", "idle_start"]));
}

#[cfg(test)]
fn project(group: Group, prompt: &str, describe: &Value) -> Value {
    crate::runner_head::core_send_request(
        json!({"send_id":"inbox-send", "prompt":prompt,
            "_core_inbox_delivery":group.marker()}),
        describe,
    )
}

#[cfg(test)]
#[test]
fn broca_plan_notes_describe_keeps_inbox_delivery_unchanged() {
    use crate::broca_plan_notes_samples as notes;

    let before = notes::describe_without_plan_notes();
    let after = notes::result(notes::DESCRIBE);
    for (group, delivery) in [
        (Group::NextStep, json!(["steer", "idle_start"])),
        (Group::ToolResult, json!(["tool_result", "idle_start"])),
    ] {
        let projected = project(group, "unchanged notice", &after);
        assert_eq!(projected["delivery"], delivery);
        assert_eq!(projected, project(group, "unchanged notice", &before));
    }
}

#[cfg(test)]
#[test]
fn runner_head_describe_with_turn_system_cleared_keeps_inbox_delivery_and_status_support() {
    use cortexkit_role_llm_runner::{delivery_order::Mode, describe::check_describe};

    let fixture: Value = serde_json::from_slice(include_bytes!(
        "../../../prefrontal-core-module/src/llm_runner_consumer/fixtures/thalamus-role-describe.json"
    ))
    .unwrap();
    let mut describe = fixture["result"].clone();
    describe["delivery_order_modes"]
        .as_array_mut()
        .unwrap()
        .push(json!("turn_system_cleared"));
    // The captured describe predates the canonical send-status operation.
    describe["majors"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|major| major["version"] == cortexkit_role_llm_runner::PROVIDES)
        .unwrap()["ops"]
        .as_array_mut()
        .unwrap()
        .push(json!("session.send_status"));

    for (group, expected) in [
        (Group::NextStep, json!(["steer", "idle_start"])),
        (Group::ToolResult, json!(["tool_result", "idle_start"])),
    ] {
        let request = project(group, "unchanged notice", &describe);
        assert_eq!(request["delivery"], expected);
        assert_eq!(request["prompt"], "unchanged notice");
        assert_eq!(request["send_id"], "inbox-send");
        assert!(request.get("_core_inbox_delivery").is_none());
    }

    let declared = check_describe(&describe).expect("status lines must accept the runner describe");
    assert!(Mode::ToolResult.is_declared_by(&declared));
}

#[cfg(test)]
#[test]
fn kept_person_words_override_user_turn_marks_and_never_ride_a_tool_result() {
    use cortexkit_role_llm_runner_conformance::wire::send::SendRequest;

    for mut describe in describes() {
        for group in ["notice_keep", "message_marks", "call_yield", "notice_yield"] {
            if !crate::runner_head::declares_group(&describe, group) {
                describe["capabilities"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!(group));
            }
        }
        for ordered in [false, true] {
            let mut describe = describe.clone();
            if !ordered {
                describe["capabilities"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|group| group != "delivery_order");
                if !crate::runner_head::declares_group(&describe, "steer") {
                    describe["capabilities"]
                        .as_array_mut()
                        .unwrap()
                        .push(json!("steer"));
                }
            }
            for prompt in [
                "Sample person's words".to_owned(),
                "Sample long person's words".repeat(1024),
            ] {
                let wire = crate::runner_head::core_send_request(
                    json!({"send_id":"personal", "prompt":prompt,
                        "_core_inbox_delivery":"r", "_core_inbox_keep":true,
                        (crate::message_marks::USER_TURN):true, "speaks_for":{"agent_id":"other"}}),
                    &describe,
                );
                assert_eq!(wire["notice"], true);
                assert_eq!(wire["keep"], true);
                assert_eq!(
                    wire["delivery"],
                    if ordered {
                        json!(["steer", "idle_start"])
                    } else {
                        json!("steer")
                    }
                );
                assert!(wire.get("yield").is_none());
                assert!(wire.get("speaks_for").is_none());
                assert!(wire.get("_core_inbox_keep").is_none());
                let typed: SendRequest = serde_json::from_value(wire).unwrap();
                assert_eq!(
                    typed.check_notice_keep(true, Some("core"), "core"),
                    Ok(true)
                );
            }
        }
    }
}

#[cfg(test)]
#[test]
fn runner_head_next_step_yields_only_with_notice_and_call_yield() {
    use cortexkit_role_llm_runner_conformance::wire::{
        delivery_order::PlanSender, send::SendRequest,
    };

    let samples: Value =
        serde_json::from_str(cortexkit_role_llm_runner::vectors::NOTICE_YIELD_JSON).unwrap();
    let senders: Vec<PlanSender> = serde_json::from_value(samples["senders"].clone()).unwrap();
    let ordered = samples["sends"]
        .as_array()
        .unwrap()
        .iter()
        .find(|sample| sample["name"] == "owner-list")
        .unwrap();
    for mut describe in describes() {
        for call_yield in [false, true] {
            for notice_yield in [false, true] {
                describe["capabilities"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|group| group != "call_yield" && group != "notice_yield");
                for (enabled, group) in [(call_yield, "call_yield"), (notice_yield, "notice_yield")]
                {
                    if enabled {
                        describe["capabilities"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!(group));
                    }
                }
                for (family, source) in [
                    ("ask_wake", json!({})),
                    ("ask_wake", json!({"framing_key":"parent-tool-permission"})),
                    ("parent_question_reminder", json!({})),
                    ("peer_message", json!({"urgency":"high"})),
                ] {
                    let request = project(
                        group(family, &source, Attention::Wake).unwrap(),
                        "Sample urgent inbox notice",
                        &describe,
                    );
                    assert_eq!(request["delivery"], ordered["request"]["delivery"]);
                    if call_yield && notice_yield {
                        assert_eq!(request["yield"], ordered["request"]["yield"], "{family}");
                        let typed: SendRequest = serde_json::from_value(request).unwrap();
                        let groups: Vec<String> =
                            serde_json::from_value(describe["capabilities"].clone()).unwrap();
                        assert_eq!(
                            typed.check_notice_yield(&groups, Some("core"), "core", &senders),
                            Ok(true)
                        );
                    } else {
                        assert!(request.get("yield").is_none(), "{family}");
                    }
                }
                for timing in [Group::ToolResult, Group::Quiet] {
                    assert!(project(timing, "Sample ordinary inbox notice", &describe)
                        .get("yield")
                        .is_none());
                }
                let ordinary = crate::runner_head::core_send_request(
                    json!({"send_id":"ordinary", "prompt":"Sample ordinary send", "core_worker_notice_urgent":true}),
                    &describe,
                );
                assert!(ordinary.get("yield").is_none());
            }
        }
    }
}

#[cfg(test)]
#[test]
fn notice_yield_without_delivery_order_keeps_legacy_timing() {
    for mut describe in describes() {
        describe["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|group| {
                group != "delivery_order"
                    && group != "call_yield"
                    && group != "notice_yield"
                    && group != "steer"
            });
        describe["capabilities"].as_array_mut().unwrap().extend([
            json!("steer"),
            json!("call_yield"),
            json!("notice_yield"),
        ]);
        for timing in [Group::NextStep, Group::ToolResult, Group::Quiet] {
            let wire = project(timing, "Sample inbox notice", &describe);
            assert!(wire.get("yield").is_none());
            assert!(wire.get("delivery").is_none());
        }
    }
}

#[cfg(test)]
#[test]
fn runner_head_without_notice_yield_preserves_send_bytes() {
    for describe in describes() {
        for (timing, delivery) in [
            (Group::NextStep, Some(json!(["steer", "idle_start"]))),
            (
                Group::ToolResult,
                Some(json!(["tool_result", "idle_start"])),
            ),
            (Group::Quiet, None),
        ] {
            let mut expected = json!({"send_id":"inbox-send", "prompt":"Sample inbox notice"});
            if let Some(delivery) = delivery {
                expected["delivery"] = delivery;
            }
            crate::message_marks::project(&mut expected, Some(&describe));
            assert_eq!(
                serde_json::to_vec(&project(timing, "Sample inbox notice", &describe)).unwrap(),
                serde_json::to_vec(&expected).unwrap(),
            );
        }
    }
}

#[cfg(test)]
#[test]
fn runner_head_each_group_uses_declared_ordered_delivery_without_changing_text() {
    for describe in describes() {
        serde_json::from_value::<cortexkit_role_llm_runner::describe::RoleDescribe>(
            describe.clone(),
        )
        .unwrap();
        for (family, source, attention, expected) in [
            (
                "ask_wake",
                json!({"framing_key":"parent-tool-permission"}),
                Attention::Wake,
                json!(["steer", "idle_start"]),
            ),
            (
                "parent_question_reminder",
                json!({}),
                Attention::Wake,
                json!(["steer", "idle_start"]),
            ),
            (
                "peer_message",
                json!({"urgency":"high"}),
                Attention::Wake,
                json!(["steer", "idle_start"]),
            ),
            (
                "worker_completion",
                json!({}),
                Attention::Wake,
                json!(["tool_result", "idle_start"]),
            ),
            (
                "user_answer",
                json!({}),
                Attention::Wake,
                json!(["steer", "idle_start"]),
            ),
            (
                "peer_message",
                json!({"urgency":"medium"}),
                Attention::Wake,
                json!(["tool_result", "idle_start"]),
            ),
            (
                "room_post",
                json!({}),
                Attention::Wake,
                json!(["tool_result", "idle_start"]),
            ),
            (
                "peer_message",
                json!({"urgency":"low"}),
                Attention::Wake,
                Value::Null,
            ),
            ("room_post", json!({}), Attention::Ride, Value::Null),
        ] {
            let request = project(
                group(family, &source, attention).unwrap(),
                "unchanged notice",
                &describe,
            );
            assert_eq!(request["delivery"], expected, "{family} {source}");
            assert_eq!(request["prompt"], "unchanged notice");
            assert_eq!(request["send_id"], "inbox-send");
            assert!(request.get("_core_inbox_delivery").is_none());
            assert!(request.get("yield").is_none());
        }
    }
}

#[cfg(test)]
#[test]
fn oversized_tool_result_item_uses_steer_only_when_declared() {
    let prompt = "x".repeat(12 * 1024);
    for mut describe in describes() {
        let with_steer = project(Group::ToolResult, &prompt, &describe);
        assert_eq!(with_steer["delivery"], json!(["steer", "idle_start"]));
        assert_eq!(with_steer["prompt"], prompt);
        assert!(with_steer.get("yield").is_none());

        describe["delivery_order_modes"] = json!(["tool_result", "idle_start"]);
        let without_steer = project(Group::ToolResult, &prompt, &describe);
        assert_eq!(without_steer["delivery"], json!(["idle_start"]));
        assert_eq!(without_steer["prompt"], prompt);

        describe["delivery_order_modes"] = json!(["tool_result"]);
        assert!(project(Group::ToolResult, &prompt, &describe)
            .get("delivery")
            .is_none());
    }
}

#[cfg(test)]
#[test]
fn runner_head_riding_bundle_limit_is_eight_kib_of_utf8_not_characters() {
    for describe in describes() {
        let at_limit = "é".repeat(4096);
        assert_eq!(
            project(Group::ToolResult, &at_limit, &describe)["delivery"],
            json!(["tool_result", "idle_start"])
        );
        let too_large = format!("{at_limit}x");
        let steered = project(Group::ToolResult, &too_large, &describe);
        assert_eq!(steered["delivery"], json!(["steer", "idle_start"]));
        assert_eq!(steered["prompt"], too_large);
        assert_eq!(
            project(Group::NextStep, &too_large, &describe)["delivery"],
            json!(["steer", "idle_start"])
        );
    }
}

#[cfg(test)]
#[test]
fn urgent_room_wakes_keep_idle_start_on_thalamus_and_broca() {
    for describe in describes() {
        for fold in [
            json!({"urgent": true}),
            json!({"urgent_user_mention_seq": 7}),
        ] {
            let source = json!({"room_fold": fold});
            let request = project(
                group("room_post", &source, Attention::Wake).unwrap(),
                "Sample urgent room wake and folded posts",
                &describe,
            );
            assert_eq!(
                request["delivery"],
                json!(["steer", "idle_start"]),
                "{source}"
            );
            assert!(request.get("_core_inbox_delivery").is_none());
        }
    }
}

#[cfg(test)]
#[test]
fn runner_head_uses_only_applicable_declared_modes() {
    for original in describes() {
        for modes in [json!([]), json!(["turn_system"])] {
            let mut describe = original.clone();
            describe["delivery_order_modes"] = modes;
            for group in [Group::NextStep, Group::ToolResult, Group::Quiet] {
                assert!(project(group, "notice", &describe)
                    .get("delivery")
                    .is_none());
            }
        }
        let mut legacy = original.clone();
        legacy["capabilities"] = json!([]);
        legacy
            .as_object_mut()
            .unwrap()
            .remove("delivery_order_modes");
        for group in [Group::NextStep, Group::ToolResult, Group::Quiet] {
            assert!(project(group, "notice", &legacy).get("delivery").is_none());
        }
        let mut describe = original.clone();
        describe["delivery_order_modes"] = json!(["steer", "tool_result"]);
        assert_eq!(
            project(Group::NextStep, "notice", &describe)["delivery"],
            json!(["steer"])
        );
        assert_eq!(
            project(Group::ToolResult, "notice", &describe)["delivery"],
            json!(["tool_result"])
        );
        assert!(project(Group::Quiet, "notice", &describe)
            .get("delivery")
            .is_none());
        describe["delivery_order_modes"] = json!(["steer", "idle_start"]);
        assert!(project(Group::NextStep, "notice", &describe)["delivery"].is_array());
        assert_eq!(
            project(Group::ToolResult, "notice", &describe)["delivery"],
            json!(["steer", "idle_start"])
        );
        // Without steer, an urgent message rides the next tool result instead
        // (see urgent_send_without_declared_steer_rides_the_next_tool_result).
        describe["delivery_order_modes"] = json!(["tool_result", "idle_start"]);
        assert!(project(Group::ToolResult, "notice", &describe)["delivery"].is_array());
        assert_eq!(
            project(Group::NextStep, "notice", &describe)["delivery"],
            json!(["tool_result", "idle_start"])
        );
    }
}
