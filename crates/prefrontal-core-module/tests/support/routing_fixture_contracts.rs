// Shared by the recorder's unit tests and the e2e rig's routing stand-in;
// each uses only part of it.
#![allow(dead_code)]

use cortexkit_role_routing::describe::{ConsumerEntry, RoleDescribe};
use cortexkit_role_routing::errors::Refusal;
use cortexkit_role_routing::panel::{
    check_panel_answer, parse_select_panel_request_serving, PanelPhase, PanelPolicy, PanelSeat,
    SelectPanelAnswer,
};
use cortexkit_role_routing::select::{
    check_answer, parse_select_request_serving, PinOutcome, RouteRef, RunnerRef, SelectAnswer,
};
use serde_json::{json, Value};

/// Match routing's wire reply, including the native target required by Broca sends.
pub fn route_select_reply(variant: Option<&str>) -> Value {
    json!({
        "result": {
            "selected": {
                "model": { "providerID": "mock", "modelID": "classifier", "variant": variant },
                "routeKey": "mock/classifier",
                "capacityKey": "mock",
                "promptParams": { "variant": variant }
            },
            "runner": { "provider": "mock", "model": "classifier", "variant": variant },
            "decisionID": "classifier-decision"
        }
    })
}

/// The optional groups the routing module declares in `role.describe`.
pub const ROUTING_CAPABILITIES: &[&str] = &[
    cortexkit_role_routing::capabilities::SELECT_HOLD_CONTROL,
    cortexkit_role_routing::capabilities::SELECT_HARNESS,
    cortexkit_role_routing::capabilities::SELECT_SETTINGS,
    cortexkit_role_routing::capabilities::SELECT_TASK_REF,
    cortexkit_role_routing::capabilities::SELECT_PIN_SLOT,
    cortexkit_role_routing::capabilities::SELECT_PREFER,
    cortexkit_role_routing::capabilities::SELECT_PREFER_PROMPT_CACHE,
    cortexkit_role_routing::capabilities::SELECT_EXCLUDE_PROVIDERS,
    cortexkit_role_routing::capabilities::SERVICE_TIER,
];

/// The routing module's `role.describe` reply: a routing/v1 provider serving
/// core's declared consumers and the public selection groups.
pub fn role_describe_reply() -> Value {
    let consumers = [
        "athena", "codemode", "core", "flow", "lab", "mason", "sidekick",
    ]
    .into_iter()
    .map(|id| ConsumerEntry::new(id, matches!(id, "codemode" | "flow")))
    .collect();
    let describe = ROUTING_CAPABILITIES
        .iter()
        .fold(RoleDescribe::new(consumers, true), |describe, group| {
            describe.with_capability(*group)
        });
    json!({ "result": describe })
}

/// The routing module's `role.describe` reply when it also serves panel
/// selection (`route.select_panel`), which consult panels need.
pub fn panel_role_describe_reply() -> Value {
    let value = role_describe_reply();
    let mut describe: RoleDescribe = serde_json::from_value(value["result"].clone()).unwrap();
    describe
        .ops
        .push(cortexkit_role_routing::ops::ROUTE_SELECT_PANEL.into());
    json!({ "result": describe.with_capability(cortexkit_role_routing::capabilities::SELECT_PANEL) })
}

/// What the routing module answers a `route.select_panel` with `params`: one
/// seat on the mock member route, checked with the role's own validators. The
/// seat's window is the 128,000-token default a route without a catalog context
/// window gets, which the partition tests size their oversized scopes against.
pub fn route_select_panel_answer(params: &Value) -> Result<Value, Refusal> {
    let mut capabilities = ROUTING_CAPABILITIES.to_vec();
    capabilities.push(cortexkit_role_routing::capabilities::SELECT_PANEL);
    let request = parse_select_panel_request_serving(params, &capabilities)?;
    let route = RouteRef::new("mock", "member");
    let mut seat = PanelSeat::new(
        0,
        PanelPhase::Top,
        SelectAnswer::new(
            "panel-seat-0-decision",
            route.clone(),
            RunnerRef::new("broca", route.clone()),
            128_000,
            32_000,
            4_000_000_000_000,
            format!(
                "{} on broca for consumer {}.",
                route.route_key(),
                request.consumer
            ),
        ),
    );
    seat.family = Some("mock".into());
    seat.temperature = request
        .temperatures
        .as_ref()
        .and_then(|t| t.first().copied());
    if request
        .settings
        .as_ref()
        .and_then(|settings| settings.project_id.as_ref())
        .is_some()
    {
        seat.answer = seat
            .answer
            .with_project_settings(cortexkit_role_routing::select::ProjectSettings::None);
    }
    let answer = SelectPanelAnswer::new("panel-decision", PanelPolicy::new(1, 1, 0), vec![seat]);
    check_panel_answer(&request, &answer)
        .expect("routing fixture must answer the validated panel request");
    Ok(json!({ "result": answer }))
}

/// Members only a routing/v1 `route.select` defines. The older op never sends
/// them, so a body naming one of them and `targetAgent` is a half-converted
/// request.
const V1_ONLY_SELECT_MEMBERS: &[&str] = &[
    "runners",
    "exclude",
    "correlation_id",
    "concurrency_slots",
    "affinity",
    "detail",
    "hold_ok",
    "hold_wait_max_s",
    "harness",
];

/// What the routing module answers a `route.select` with `params`, as a
/// stand-in: `Ok(reply body)` or `Err(refusal)`.
///
/// A body naming `targetAgent` is the older op, answered as before
/// ([`route_select_reply`]), unless it also names a member only routing/v1
/// defines: a request half converted to v1 is refused naming `targetAgent`.
/// Any other body is a routing/v1 request, checked with the role's own
/// validator (which refuses any member v1 does not define) and answered with
/// the pinned model on Broca, or the mock classifier when no concrete pin is supplied.
pub fn route_select_answer(params: &Value, variant: Option<&str>) -> Result<Value, Refusal> {
    if params.get("targetAgent").is_some() {
        if let Some(member) = V1_ONLY_SELECT_MEMBERS
            .iter()
            .find(|member| params.get(**member).is_some())
        {
            return Err(Refusal::invalid_request(
                "targetAgent",
                format!("a routing/v1 route.select (it names {member}) must not name targetAgent"),
            ));
        }
        return Ok(route_select_reply(variant));
    }
    let request = parse_select_request_serving(params, ROUTING_CAPABILITIES)?;
    let route = if let Some(pin) = &request.pin {
        // The role parser has validated provider/model[:variant]. Preserve the pin
        // so transport tests exercise the model and effort their launches requested.
        let (provider, model) = pin.split_once('/').expect("validated model pin");
        let (model, variant) = model
            .rsplit_once(':')
            .map_or((model, None), |(model, variant)| (model, Some(variant)));
        let mut route = RouteRef::new(provider, model);
        route.variant = variant.map(str::to_string);
        route
    } else {
        // An unpinned request gets the mock classifier, or the first mock model the
        // request does not exclude (a retry excludes the route that just failed).
        let excluded = |route: &RouteRef| {
            request
                .exclude
                .as_ref()
                .is_some_and(|exclude| exclude.contains(&route.route_key()))
        };
        let mut attempt = 0;
        loop {
            let model = match attempt {
                0 => "classifier".to_owned(),
                n => format!("classifier-{n}"),
            };
            let mut route = RouteRef::new("mock", &model);
            route.variant = variant.map(str::to_string);
            if !excluded(&route) {
                break route;
            }
            attempt += 1;
        }
    };
    let mut answer = SelectAnswer::new(
        format!("{}-v1-decision", request.consumer),
        route.clone(),
        RunnerRef::new("broca", route.clone()),
        200_000,
        32_000,
        4_000_000_000_000,
        format!(
            "{} on broca for consumer {}.",
            route.route_key(),
            request.consumer
        ),
    );
    if request.pin.is_some() {
        answer = answer.with_pin_outcome(PinOutcome::Pinned);
    }
    if request
        .settings
        .as_ref()
        .and_then(|settings| settings.project_id.as_ref())
        .is_some()
    {
        answer =
            answer.with_project_settings(cortexkit_role_routing::select::ProjectSettings::None);
    }
    check_answer(&request, &answer).expect("routing fixture must answer the validated request");
    Ok(json!({ "result": answer }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concrete_pins_preserve_the_requested_model_and_variant() {
        for (pin, variant) in [("mock/m-test", None), ("mock/m-test:xhigh", Some("xhigh"))] {
            let reply = route_select_answer(
                &json!({
                    "consumer": "mason", "requirements": {"iq": 50, "eq": 50},
                    "runners": ["broca"], "pin": pin,
                }),
                Some("low"),
            )
            .unwrap();
            let answer: SelectAnswer = serde_json::from_value(reply["result"].clone()).unwrap();
            assert_eq!(answer.route.provider, "mock");
            assert_eq!(answer.route.model, "m-test");
            assert_eq!(answer.route.variant.as_deref(), variant);
            assert_eq!(answer.runner.model, answer.route);
            assert_eq!(answer.pin_outcome, Some(PinOutcome::Pinned));
        }
    }

    #[test]
    fn unpinned_requests_keep_the_classifier_default() {
        let reply = route_select_answer(
            &json!({"consumer": "core", "requirements": {"iq": 30}, "runners": ["broca"]}),
            Some("high"),
        )
        .unwrap();
        let answer: SelectAnswer = serde_json::from_value(reply["result"].clone()).unwrap();
        assert_eq!(answer.route.provider, "mock");
        assert_eq!(answer.route.model, "classifier");
        assert_eq!(answer.route.variant.as_deref(), Some("high"));
        assert!(answer.pin_outcome.is_none());
    }

    #[test]
    fn unpinned_requests_skip_an_excluded_classifier() {
        let reply = route_select_answer(
            &json!({"consumer": "core", "requirements": {"iq": 30}, "runners": ["broca"],
                "exclude": ["mock/classifier"]}),
            None,
        )
        .unwrap();
        let answer: SelectAnswer = serde_json::from_value(reply["result"].clone()).unwrap();
        assert_eq!(answer.route.route_key(), "mock/classifier-1");
    }
}
