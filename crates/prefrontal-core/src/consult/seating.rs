//! Round-zero seating projection shared by every `work(show)` renderer.

use serde_json::{json, Value};

use super::plan_view::class_policy_panel_size;

/// Round-zero seating for `work(show)`: `seated` counts the non-null slots of
/// the recorded panel when its JSON is a readable array. Routing's frozen
/// class-policy width takes precedence; otherwise `requested` is the plan's
/// `panel_spec.size` (spec campaigns), else the campaign's panel policy size
/// (verdict campaigns), else the number of readable recorded slots. Unreadable
/// input is represented by `null` rather than a display count inferred from a
/// fallback; this projection does not participate in seating decisions.
pub fn panel_seating(panel_json: &str, plan_json: Option<&str>, panel_policy_json: &str) -> Value {
    let members = serde_json::from_str::<Value>(panel_json)
        .ok()
        .and_then(|value| value.as_array().cloned());
    let seated = members
        .as_ref()
        .map(|members| members.iter().filter(|member| !member.is_null()).count() as u64);

    let plan = plan_json.map(|raw| {
        serde_json::from_str::<Value>(raw)
            .ok()
            .filter(Value::is_object)
    });
    let plan_unreadable = plan_json.is_some() && plan.as_ref().is_some_and(Option::is_none);
    let plan = plan.flatten();
    let plan_size = plan.as_ref().and_then(|plan| {
        plan.pointer("/panel_spec/size")
            .or_else(|| plan.pointer("/panelSpec/size"))
            .and_then(Value::as_u64)
    });

    // An empty policy is the stored representation of no campaign policy. A
    // non-empty value that cannot be decoded as an object must remain unknown:
    // it could have carried the higher-priority routing width.
    let policy = (!panel_policy_json.is_empty()).then(|| {
        serde_json::from_str::<Value>(panel_policy_json)
            .ok()
            .filter(Value::is_object)
    });
    let policy_unreadable = policy.as_ref().is_some_and(Option::is_none);
    let policy = policy.flatten();
    let routing_size = policy
        .as_ref()
        .and_then(class_policy_panel_size)
        .map(|width| width as u64);
    let policy_size = policy.as_ref().and_then(|policy| {
        policy
            .get("size")
            .or_else(|| policy.pointer("/panelSpec/size"))
            .and_then(Value::as_u64)
    });

    let requested = if policy_unreadable {
        None
    } else if routing_size.is_some() {
        routing_size
    } else if plan_unreadable {
        None
    } else {
        plan_size
            .or(policy_size)
            .or_else(|| members.as_ref().map(|members| members.len() as u64))
    };
    json!({ "requested": requested, "seated": seated })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seating_reports_the_planned_size_over_the_seated_count() {
        // Two of four planned seats filled: the projection reported 2/2 because
        // spec campaigns leave the panel policy empty and the fallback was the
        // seated count itself.
        let panel = r#"[{"model":"a"},null,{"model":"b"},null]"#;
        let plan = r#"{"class":"SPEC","panel_spec":{"size":4,"class":"SPEC"}}"#;
        assert_eq!(
            panel_seating(panel, Some(plan), ""),
            json!({ "requested": 4, "seated": 2 })
        );
        // A verdict campaign carries the size in its panel policy instead.
        assert_eq!(
            panel_seating(panel, None, r#"{"size":6}"#),
            json!({ "requested": 6, "seated": 2 })
        );
        // Neither source: the recorded slots are the request, never the seated count.
        assert_eq!(
            panel_seating(panel, None, ""),
            json!({ "requested": 4, "seated": 2 })
        );
    }

    #[test]
    fn seating_uses_routing_policy_width_even_when_classifier_or_seats_differ() {
        let policy = r#"{"selection":"class_policy","width":4,"floor":80}"#;
        let plan = r#"{"panel_spec":{"size":6}}"#;
        assert_eq!(
            panel_seating(r#"[{"model":"a"},null,{"model":"b"}]"#, Some(plan), policy),
            json!({"requested":4,"seated":2})
        );
        assert_eq!(
            panel_seating(
                r#"[{"model":"a"},{"model":"b"},{"model":"c"},{"model":"d"}]"#,
                Some(plan),
                policy
            ),
            json!({"requested":4,"seated":4})
        );
    }
}

#[cfg(test)]
mod unreadable_input_tests {
    use super::panel_seating;
    use serde_json::json;

    #[test]
    fn malformed_panel_json_projects_unknown_seated_count() {
        let projection = panel_seating("not json", Some(r#"{"panel_spec":{"size":3}}"#), "");
        assert_eq!(projection, json!({"requested": 3, "seated": null}));
    }

    #[test]
    fn non_array_panel_json_projects_unknown_seating() {
        let projection = panel_seating("{}", None, "");
        assert_eq!(projection, json!({"requested": null, "seated": null}));
    }

    #[test]
    fn malformed_plan_json_does_not_fall_back_to_recorded_slot_count() {
        let projection = panel_seating(r#"[{"model":"a"}]"#, Some("not json"), "");
        assert_eq!(projection, json!({"requested": null, "seated": 1}));

        let wrong_shape = panel_seating(r#"[{"model":"a"}]"#, Some("[]"), "");
        assert_eq!(wrong_shape, json!({"requested": null, "seated": 1}));
    }

    #[test]
    fn malformed_policy_json_does_not_fall_back_to_recorded_slot_count() {
        for policy in ["not json", "[]"] {
            let projection = panel_seating(r#"[{"model":"a"}]"#, None, policy);
            assert_eq!(projection, json!({"requested": null, "seated": 1}));
        }
    }
}
