use super::*;
use cortexkit_role_routing::select::{RouteRef, RunnerRef};
use std::collections::VecDeque;
use std::sync::Mutex;

#[derive(Default)]
pub struct Peer {
    routing: Mutex<VecDeque<Result<Vec<u8>, RoutingCallError>>>,
    catalog: Mutex<VecDeque<Result<Vec<u8>, RoutingCallError>>>,
    pub sent: Mutex<Vec<Value>>,
    catalog_sent: Mutex<Vec<Value>>,
    timeouts: Mutex<Vec<(bool, Duration)>>,
    catalog_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
}
pub fn bytes(value: Value) -> Result<Vec<u8>, RoutingCallError> {
    Ok(serde_json::to_vec(&value).unwrap())
}
fn unavailable() -> RoutingCallError {
    RoutingCallError::Transport("offline".into())
}
impl RoutingLink for Peer {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        self.sent
            .lock()
            .unwrap()
            .push(serde_json::from_slice(&body).unwrap());
        let reply = self
            .routing
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err(unavailable()));
        Box::pin(async { reply })
    }
    fn call_with_timeout(
        &self,
        body: Vec<u8>,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        self.timeouts.lock().unwrap().push((false, timeout));
        self.call(body)
    }
    fn call_scoped_with_timeout(
        &self,
        body: Vec<u8>,
        _scope: subc_client_rs::ScopeSelector,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        self.timeouts.lock().unwrap().push((true, timeout));
        self.call(body)
    }
    fn fusiform_call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        let call: Value = serde_json::from_slice(&body).unwrap();
        let gate = if call["name"] == "catalog.get" {
            self.catalog_gate.lock().unwrap().take()
        } else {
            None
        };
        self.catalog_sent.lock().unwrap().push(call);
        let reply = self
            .catalog
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err(unavailable()));
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.acquire().await.unwrap().forget();
            }
            reply
        })
    }
    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        Box::pin(async { Err(unavailable()) })
    }
}
struct Dialer(Arc<Peer>);
impl RoutingDialer for Dialer {
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        let peer: Arc<dyn RoutingLink> = self.0.clone();
        Box::pin(async { Ok(peer) })
    }
}
pub fn recorder(
    routing: Vec<Result<Vec<u8>, RoutingCallError>>,
    catalog: Vec<Result<Vec<u8>, RoutingCallError>>,
) -> (LazyRoutingCooldownRecorder, Arc<Peer>) {
    let peer = Arc::new(Peer {
        routing: Mutex::new(routing.into()),
        catalog: Mutex::new(catalog.into()),
        ..Peer::default()
    });
    (
        LazyRoutingCooldownRecorder::with_dialer(Arc::new(Dialer(peer.clone()))),
        peer,
    )
}
pub fn describe() -> Value {
    let value = routing_fixture_contracts::role_describe_reply();
    let mut description: RoleDescribe = serde_json::from_value(value["result"].clone()).unwrap();
    description
        .ops
        .extend(["route.select_panel".into(), "route.consumer_models".into()]);
    json!({"result":description.with_capability("select_panel").with_capability("consumer_models").with_capability("report_outcomes").with_capability("report_usage_run_id").with_capability("observe_backoff")})
}

pub fn describe_estimates() -> Value {
    let mut value = describe();
    value["result"]["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("select_panel_estimate"));
    value
}
#[test]
fn panel_consumer_is_explicit_not_derived_from_class() {
    for (class, consumer) in [
        ("LAB", prefrontal_core::module_name!(".athena")),
        ("AUDIT", prefrontal_core::module_name!(".lab")),
    ] {
        let mut request = input();
        request.panel_spec["class"] = json!(class);
        request.consumer = consumer.into();
        let body = super::routing_panels::request_body(&request, None, vec![], false);
        assert_eq!(body["consumer"], consumer);
        assert_eq!(body["class"], class.to_lowercase());
    }
}

#[test]
fn routing_panel_seats_serialize_submit_tool_and_plans() {
    let mut request = input();
    request.required_capabilities = Some(json!({"vision":true,"minContext":1234}));
    let req = |supported| super::routing_panels::request_body(&request, None, vec![], supported);
    assert_eq!(
        req(false)["requirements"],
        json!({"modalities":["image"],"context_window":1234})
    );
    let params = req(true);
    assert_eq!(
        params["requirements"],
        json!({"modalities":["image"],"context_window":1234,"harness_capabilities":["submit_tool","plans"]})
    );
    cortexkit_role_routing::panel::parse_select_panel_request_serving(
        &params,
        cortexkit_role_routing::capabilities::KNOWN,
    )
    .unwrap();
}

pub fn input() -> RouteSelectPanelInput {
    RouteSelectPanelInput {
        cost: None,
        consumer: prefrontal_core::module_name!(".athena").to_string(),
        project_root: None,
        package_tokens: Some(1),
        task_id: "panel-task".into(),
        seed: Some("same".into()),
        panel_spec: json!({"class":"AUDIT","size":99,"iqFloor":99,"diversity":"none"}),
        substrate: WorkerSubstrate::Broca,
        exclude_route_keys: vec![],
        required_capabilities: None,
        available_models: vec!["ignored/model".into()],
        subscription_keys: vec!["ignored/model".into()],
        send_id: Some("send".into()),
    }
}
pub fn seat(slot: u64, provider: &str, model: &str) -> cortexkit_role_routing::panel::PanelSeat {
    use cortexkit_role_routing::panel::{PanelPhase, PanelSeat};
    let route = RouteRef::new(provider, model);
    let mut answer = SelectAnswer::new(
        format!("decision-{provider}-{model}"),
        route.clone(),
        RunnerRef::new("broca", route),
        200_000,
        32_000,
        4_000_000_000_000,
        "fixture",
    );
    answer.service_tier_chosen = Some("fast".into());
    let mut seat = PanelSeat::new(slot, PanelPhase::Top, answer);
    seat.family = Some(provider.into());
    seat
}
pub fn panel(seats: Vec<cortexkit_role_routing::panel::PanelSeat>) -> Value {
    use cortexkit_role_routing::panel::{PanelPolicy, SelectPanelAnswer};
    json!({"result":SelectPanelAnswer::new("panel",PanelPolicy::new(seats.len() as u64,seats.len() as u64,0),seats)})
}

#[tokio::test]
async fn spend_cost_panel_selection_and_estimate_require_panel_and_seat_echoes() {
    let restricted = RouteSelectPanelInput {
        cost: Some(Cost::NothingExtra),
        ..input()
    };
    let (reader, peer) = recorder(vec![bytes(describe())], vec![]);
    let error = reader.select_panel(restricted.clone()).await.unwrap_err();
    let refusal = v1_select_refusal(&error).unwrap();
    assert_eq!(refusal.code.as_str(), COST_RESTRICTION_UNCONFIRMED);
    assert_eq!(refusal.detail["reason"], "group_undeclared");
    assert_eq!(peer.sent.lock().unwrap().len(), 1);

    let mut described = describe_estimates();
    described["result"]["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!(COST_NOTHING_EXTRA));
    let estimate_sample: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/route-select-panel-estimate-v1/three-seats.json"
    ))
    .unwrap();
    for (estimate, base) in [
        (false, panel(vec![seat(0, "a", "m")])),
        (true, estimate_sample["reply"].clone()),
    ] {
        let mut complete = base;
        complete["result"]["cost"] = json!("nothing_extra");
        for seat in complete["result"]["seats"].as_array_mut().unwrap() {
            seat["answer"]["cost"] = json!("nothing_extra");
        }
        for missing in ["panel", "seat", "none"] {
            let mut answer = complete.clone();
            if missing == "panel" {
                answer["result"].as_object_mut().unwrap().remove("cost");
            } else if missing == "seat" {
                answer["result"]["seats"][0]["answer"]
                    .as_object_mut()
                    .unwrap()
                    .remove("cost");
            }
            let (reader, peer) = recorder(vec![bytes(described.clone()), bytes(answer)], vec![]);
            let result = if estimate {
                reader.estimate_panel(restricted.clone()).await
            } else {
                reader.select_panel(restricted.clone()).await
            };
            if missing == "none" {
                assert!(!result.unwrap().members.is_empty());
            } else {
                let refusal = v1_select_refusal(&result.unwrap_err()).unwrap();
                assert_eq!(refusal.code.as_str(), COST_RESTRICTION_UNCONFIRMED);
                assert_eq!(refusal.detail["reason"], "echo_mismatch");
            }
            assert_eq!(
                peer.sent.lock().unwrap()[1]["params"]["cost"],
                "nothing_extra"
            );
        }
    }
}

#[tokio::test]
async fn spend_cost_replacement_inherits_a_confirmed_panel_without_sending_or_echoing_cost() {
    use cortexkit_role_routing::panel::{PanelClass, PanelReplacement, SelectPanelRequest};

    let cost = Cost::NothingExtra;
    let mut request = SelectPanelRequest::new(PanelClass::Audit, "athena");
    let mut answer = panel(vec![seat(0, "a", "m")])["result"].clone();
    let record = |request: &SelectPanelRequest, answer: &Value| json!({"request": request, "answer": answer, "history": []});
    let (reader, peer) = recorder(vec![], vec![]);
    let error = reader
        .replace_panel(record(&request, &answer), 0, vec![], Some(cost))
        .await
        .unwrap_err();
    let refusal = v1_select_refusal(&error).unwrap();
    assert_eq!(refusal.detail["reason"], "panel_not_restricted");
    request.cost = Some(cost);
    let error = reader
        .replace_panel(record(&request, &answer), 0, vec![], Some(cost))
        .await
        .unwrap_err();
    let refusal = v1_select_refusal(&error).unwrap();
    assert_eq!(refusal.detail["reason"], "echo_mismatch");
    assert!(peer.sent.lock().unwrap().is_empty());

    answer["cost"] = json!(cost);
    answer["seats"][0]["answer"]["cost"] = json!(cost);
    let mut described = describe();
    described["result"]["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!(COST_NOTHING_EXTRA));
    let replacement = PanelReplacement::seated("panel", seat(0, "b", "m"));
    let (reader, peer) = recorder(
        vec![bytes(described), bytes(json!({"result": replacement}))],
        vec![],
    );
    let (member, _) = reader
        .replace_panel(record(&request, &answer), 0, vec![], Some(cost))
        .await
        .unwrap();
    assert_eq!(member.unwrap().route_key, "b/m");
    assert_eq!(
        peer.sent.lock().unwrap()[1]["params"],
        json!({"replace":{"panel_id":"panel","slot":0}})
    );
}
#[cfg(test)]
fn page(version: i64, resolved: i64, models: Value, next: Option<&str>) -> Value {
    json!({"source":"models.dev","catalog_version":version,"resolved_at_ms":resolved,"models":models,"next_page_token":next})
}
#[cfg(test)]
fn status(version: i64) -> Result<Vec<u8>, RoutingCallError> {
    bytes(json!({"result":{"catalog_version":version}}))
}

#[tokio::test]
async fn panel_estimate_deadline_is_longer_than_seat_holding_select() {
    let sample: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/route-select-panel-estimate-v1/three-seats.json"
    ))
    .unwrap();
    for scoped in [false, true] {
        for estimate in [false, true] {
            let reply = if estimate {
                sample["reply"].clone()
            } else {
                panel(vec![seat(0, "a", "m")])
            };
            let (mut reader, peer) =
                recorder(vec![bytes(describe_estimates()), bytes(reply)], vec![]);
            if scoped {
                reader.bound_scope = Some(subc_client_rs::ScopeSelector::new(
                    subc_protocol::Principal::Direct,
                    "panel-deadline",
                    Some(2),
                ));
            }
            if estimate {
                reader.estimate_panel(input()).await.unwrap();
            } else {
                reader.select_panel(input()).await.unwrap();
            }
            let sent = peer.sent.lock().unwrap();
            assert_eq!(sent.len(), 2);
            assert_eq!(sent[1]["method"], "route.select_panel");
            assert_eq!(
                sent[1]["params"].get("estimate").cloned(),
                estimate.then_some(json!(true)),
            );
            assert_eq!(
                *peer.timeouts.lock().unwrap(),
                vec![
                    (scoped, Duration::from_secs(3)),
                    (scoped, Duration::from_secs(if estimate { 20 } else { 3 })),
                ],
            );
        }
    }
}

#[tokio::test]
async fn panel_estimate_unknown_field_falls_back_to_select_then_cancel() {
    for advertised in [false, true] {
        let mut replies = vec![bytes(if advertised {
            describe_estimates()
        } else {
            describe()
        })];
        if advertised {
            replies.push(Err(RoutingCallError::Module {
                code: "invalid_request".into(),
                message: "unknown field".into(),
                detail: Some(json!({"field":"estimate"})),
            }));
        }
        replies.extend([
            bytes(panel(vec![seat(0, "a", "m"), seat(1, "b", "m")])),
            bytes(json!({"result":{"decision_id":"decision-a-m","report_id":"cancel-a","outcome":"cancelled"}})),
            bytes(json!({"result":{"decision_id":"decision-b-m","report_id":"cancel-b","outcome":"cancelled"}})),
        ]);
        let (reader, peer) = recorder(replies, vec![]);
        let result = reader.estimate_panel(input()).await.unwrap();
        assert_eq!(result.members.len(), 2);
        let sent = peer.sent.lock().unwrap();
        let selected_at = if advertised { 2 } else { 1 };
        if advertised {
            assert_eq!(sent[1]["params"]["estimate"], true);
        }
        assert_eq!(sent[selected_at]["method"], "route.select_panel");
        assert!(sent[selected_at]["params"].get("estimate").is_none());
        assert_eq!(sent.len(), selected_at + 3);
        for (report, decision) in sent[selected_at + 1..]
            .iter()
            .zip(["decision-a-m", "decision-b-m"])
        {
            assert_eq!(report["method"], "route.report");
            assert_eq!(report["params"]["decision_id"], decision);
            assert_eq!(report["params"]["outcome"], "cancelled");
        }
        let mut expected_timeouts = vec![(false, Duration::from_secs(3)); sent.len()];
        if advertised {
            expected_timeouts[1].1 = Duration::from_secs(20);
        }
        assert_eq!(*peer.timeouts.lock().unwrap(), expected_timeouts);
    }
}

#[tokio::test]
async fn panel_estimate_other_refusals_and_malformed_replies_do_not_select_or_cancel() {
    for reply in [
        Err(RoutingCallError::Module {
            code: "invalid_request".into(),
            message: "bad class".into(),
            detail: Some(json!({"field":"class"})),
        }),
        Err(unavailable()),
        bytes(panel(vec![seat(0, "a", "m")])),
    ] {
        let (reader, peer) = recorder(vec![bytes(describe_estimates()), reply], vec![]);
        assert!(reader.estimate_panel(input()).await.is_err());
        let sent = peer.sent.lock().unwrap();
        assert_eq!(
            sent.len(),
            2,
            "only the exact unknown estimate field refusal permits fallback"
        );
        assert_eq!(sent[1]["params"]["estimate"], true);
    }
}

#[tokio::test]
async fn missing_groups_and_failed_describe_send_no_public_request() {
    for group in ["select_panel", "consumer_models"] {
        let value = routing_fixture_contracts::role_describe_reply();
        let mut role: RoleDescribe = serde_json::from_value(value["result"].clone()).unwrap();
        role.ops.push(if group == "select_panel" {
            "route.consumer_models".into()
        } else {
            "route.select_panel".into()
        });
        let description = json!({"result":role.with_capability(if group == "select_panel" {"consumer_models"} else {"select_panel"})});
        let (reader, peer) = recorder(vec![bytes(description)], vec![]);
        let error = if group == "select_panel" {
            reader.select_panel(input()).await.unwrap_err()
        } else {
            reader.catalog_model_keys().await.unwrap_err()
        };
        assert!(v1_select_refusal(&error).is_some(), "{error}");
        assert_eq!(peer.sent.lock().unwrap().len(), 1);
    }
    let (reader, peer) = recorder(vec![Err(unavailable())], vec![]);
    assert!(v1_select_refusal(&reader.select_panel(input()).await.unwrap_err()).is_some());
    assert_eq!(peer.sent.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn bare_exclusion_cold_snapshot_refuses_without_panel_send() {
    let (reader, peer) = recorder(vec![], vec![Err(unavailable())]);
    let mut request = input();
    request.exclude_route_keys = vec!["blocked".into()];
    assert!(v1_select_refusal(&reader.select_panel(request).await.unwrap_err()).is_some());
    assert!(peer.sent.lock().unwrap().is_empty());
}

#[tokio::test]
async fn missing_catalog_model_from_excluded_provider_is_replaced_or_dropped_cancelled() {
    use cortexkit_role_routing::panel::{PanelReplacement, ReplacementCause};
    for permitted in [false, true] {
        let offending = seat(0, "blocked", "missing");
        let permitted_seat = seat(0, "allowed", "replacement");
        let replacement = if permitted {
            PanelReplacement::seated("panel", permitted_seat)
        } else {
            PanelReplacement::unseated("panel", 0, ReplacementCause::NoCandidate)
        };
        let (reader, peer) = recorder(
            vec![
                bytes(describe()),
                bytes(panel(vec![offending, seat(1, "other", "m")])),
                bytes(json!({"result":replacement})),
                bytes(
                    json!({"result":{"decision_id":"decision-blocked-missing","report_id":"cancel","outcome":"cancelled"}}),
                ),
            ],
            vec![
                status(1),
                bytes(page(
                    1,
                    10,
                    json!({"blocked/known":{"existence":"present"}}),
                    None,
                )),
            ],
        );
        let mut request = input();
        request.exclude_route_keys = vec!["blocked".into()];
        let result = reader.select_panel(request).await.unwrap();
        assert_eq!(result.members.len(), if permitted { 2 } else { 1 });
        assert!(result
            .members
            .iter()
            .all(|member| !member.route_key.starts_with("blocked/")));
        assert!(result
            .members
            .iter()
            .any(|member| member.route_key == "other/m"));
        let sent = peer.sent.lock().unwrap();
        assert_eq!(sent[1]["params"]["exclude"], json!(["blocked/known"]));
        assert_eq!(
            sent[2],
            json!({"method":"route.select_panel","params":{"replace":{"panel_id":"panel","slot":0},"exclude":["blocked/missing"]}})
        );
        assert_eq!(sent[3]["method"], "route.report");
        assert_eq!(sent[3]["params"]["decision_id"], "decision-blocked-missing");
        assert_eq!(sent[3]["params"]["outcome"], "cancelled");
    }
}

#[tokio::test(start_paused = true)]
async fn catalog_pages_restart_and_timer_resolves_same_version_preserving_last_snapshot() {
    let changed = Err(RoutingCallError::Module {
        code: "catalog_changed".into(),
        message: "changed".into(),
        detail: None,
    });
    let (reader, peer) = recorder(
        vec![],
        vec![
            status(1),
            bytes(page(
                1,
                10,
                json!({"discard/m":{"existence":"present"}}),
                Some("obsolete"),
            )),
            changed,
            bytes(page(
                1,
                20,
                json!({"a/m":{"existence":"present","model.lineage":"a"}}),
                Some("next"),
            )),
            bytes(page(1, 20, json!({"b/m":{"existence":"present"}}), None)),
            status(1),
            bytes(page(1, 30, json!({"new/m":{"existence":"present"}}), None)),
            Err(unavailable()),
        ],
    );
    let first = reader.catalog_snapshot().await.unwrap();
    assert_eq!(first.resolved_at_ms, 20);
    assert_eq!(
        first.models.keys().cloned().collect::<Vec<_>>(),
        ["a/m", "b/m"]
    );
    assert!(Arc::ptr_eq(
        &first,
        &reader.catalog_snapshot().await.unwrap()
    ));
    assert_eq!(peer.catalog_sent.lock().unwrap().len(), 5);
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(45 * 60)).await;
    tokio::task::yield_now().await;
    let second = reader.catalog_snapshot().await.unwrap();
    assert_eq!(second.resolved_at_ms, 30);
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(Arc::ptr_eq(
        &second,
        &reader.catalog_snapshot().await.unwrap()
    ));
    let sent = peer.catalog_sent.lock().unwrap();
    assert_eq!(sent[1]["arguments"]["paged"], true);
    assert_eq!(sent[2]["arguments"]["page_token"], "obsolete");
    assert!(sent[3]["arguments"].get("page_token").is_none());
    assert_eq!(sent[4]["arguments"]["page_token"], "next");
}

#[cfg(test)]
fn catalog_get_count(peer: &Peer) -> usize {
    peer.catalog_sent
        .lock()
        .unwrap()
        .iter()
        .filter(|call| call["name"] == "catalog.get")
        .count()
}

#[cfg(test)]
async fn advance_catalog(duration: Duration) {
    tokio::task::yield_now().await;
    tokio::time::advance(duration).await;
    tokio::task::yield_now().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_event_burst_coalesces_fifty_changes() {
    let (reader, peer) = recorder(vec![], vec![status(1), bytes(page(1, 10, json!({}), None))]);
    for _ in 0..50 {
        reader.refresh_catalog_event().await.unwrap();
        advance_catalog(Duration::from_millis(20)).await;
    }
    assert_eq!(catalog_get_count(&peer), 0);
    advance_catalog(Duration::from_millis(1900)).await;
    assert_eq!(catalog_get_count(&peer), 0);
    advance_catalog(Duration::from_millis(100)).await;
    assert_eq!(catalog_get_count(&peer), 1);
    advance_catalog(Duration::from_secs(5)).await;
    assert_eq!(catalog_get_count(&peer), 1);
}

#[tokio::test(start_paused = true)]
async fn catalog_event_long_burst_has_a_fifteen_second_cap() {
    let (reader, peer) = recorder(
        vec![],
        vec![
            status(1),
            bytes(page(1, 10, json!({}), None)),
            status(2),
            bytes(page(2, 20, json!({}), None)),
        ],
    );
    for second in 0..30 {
        reader.refresh_catalog_event().await.unwrap();
        advance_catalog(Duration::from_secs(1)).await;
        if second < 14 {
            assert_eq!(catalog_get_count(&peer), 0);
        }
        if second == 14 {
            assert_eq!(catalog_get_count(&peer), 1);
        }
    }
    assert_eq!(catalog_get_count(&peer), 2);
    advance_catalog(Duration::from_secs(3)).await;
    assert_eq!(catalog_get_count(&peer), 2);
}

#[tokio::test(start_paused = true)]
async fn catalog_event_during_refresh_schedules_followup() {
    let (reader, peer) = recorder(
        vec![],
        vec![
            status(1),
            bytes(page(1, 10, json!({}), None)),
            status(2),
            bytes(page(2, 20, json!({}), None)),
        ],
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *peer.catalog_gate.lock().unwrap() = Some(gate.clone());
    reader.refresh_catalog_event().await.unwrap();
    advance_catalog(Duration::from_secs(2)).await;
    assert_eq!(catalog_get_count(&peer), 1);
    reader.refresh_catalog_event().await.unwrap();
    advance_catalog(Duration::from_secs(3)).await;
    assert_eq!(catalog_get_count(&peer), 1);
    gate.add_permits(1);
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    assert_eq!(catalog_get_count(&peer), 2);
    assert_eq!(reader.catalog_snapshot().await.unwrap().catalog_version, 2);
    advance_catalog(Duration::from_secs(3)).await;
    assert_eq!(catalog_get_count(&peer), 2);
}

#[tokio::test(start_paused = true)]
async fn catalog_event_failed_refresh_retries() {
    let (reader, peer) = recorder(
        vec![],
        vec![
            status(1),
            Err(unavailable()),
            status(1),
            bytes(page(1, 20, json!({}), None)),
        ],
    );
    reader.refresh_catalog_event().await.unwrap();
    advance_catalog(Duration::from_secs(2)).await;
    assert_eq!(catalog_get_count(&peer), 1);
    advance_catalog(Duration::from_secs(30)).await;
    assert_eq!(catalog_get_count(&peer), 2);
    assert_eq!(reader.catalog_snapshot().await.unwrap().resolved_at_ms, 20);
}

#[tokio::test]
async fn catalog_force_refresh_checks_status_and_get_even_when_cached_version_matches() {
    let (reader, peer) = recorder(
        vec![],
        vec![
            status(1),
            bytes(page(1, 10, json!({}), None)),
            status(1),
            bytes(page(
                1,
                20,
                json!({"fresh/m":{"existence":"present"}}),
                None,
            )),
            Err(unavailable()),
            status(1),
            Err(unavailable()),
        ],
    );
    assert_eq!(reader.catalog_snapshot().await.unwrap().resolved_at_ms, 10);
    reader.force_catalog_refresh().await.unwrap();
    assert_eq!(reader.catalog_snapshot().await.unwrap().resolved_at_ms, 20);
    assert!(
        reader.force_catalog_refresh().await.is_err(),
        "cached status is not a successful event read"
    );
    assert!(
        reader.force_catalog_refresh().await.is_err(),
        "cached get is not a successful event read"
    );
    assert_eq!(
        peer.catalog_sent
            .lock()
            .unwrap()
            .iter()
            .map(|call| call["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "catalog.status",
            "catalog.get",
            "catalog.status",
            "catalog.get",
            "catalog.status",
            "catalog.status",
            "catalog.get"
        ]
    );
    assert_eq!(reader.catalog_snapshot().await.unwrap().resolved_at_ms, 20);
}

#[test]
fn fusiform_model_facts_match_frozen_rows_except_zero_and_placeholder_output() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../prefrontal-core-module/fixtures/routing-wire/replay/model-facts.golden.json");
    let golden: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let mut compared = 0;
    for row in golden["rows"].as_array().unwrap() {
        let key = format!(
            "{}/{}",
            row["request"]["params"]["providerID"].as_str().unwrap(),
            row["request"]["params"]["modelID"].as_str().unwrap()
        );
        let old = &row["catalog_fact"];
        let models = if old.is_null() {
            json!({})
        } else {
            json!({key.clone():{"existence":"present","model.lineage":old["family"],"model.family":"not-the-lineage","limit.context":old["contextWindow"].as_f64().map(|v|v as u64),"limit.output":old["maxOutputTokens"],"capability.input_modalities":if old["supportsVision"] == true { json!(["image"]) } else { json!(["text"]) }}})
        };
        let snapshot: fusiform_catalog::Snapshot =
            serde_json::from_value(page(1, 1, models, None)).unwrap();
        let actual = snapshot.fact(&key);
        let mut expected: RouteModelFact =
            serde_json::from_value(row["reply"]["result"].clone()).unwrap();
        if expected.max_output_tokens.is_some_and(|output| {
            output == 0
                || expected
                    .context_window
                    .is_some_and(|context| output >= context)
        }) {
            expected.max_output_tokens = None;
        }
        assert_eq!(actual, expected, "{key}");
        compared += 1;
    }
    assert!(compared >= 4);
}

#[test]
fn facts_unknown_fields_vision_lineage_prices_and_variants() {
    let snapshot: fusiform_catalog::Snapshot = serde_json::from_value(page(1,1,json!({"p/m":{
        "existence":"present","model.lineage":"weights","model.family":"wrong","limit.context":"unreadable","limit.output":0,
        "capability.input_modalities":["text"],"capability.attachment":true,
        "capability.reasoning_options":[{"type":"effort","values":["low","high","low"]},{"type":"budget_tokens","min":1}],
        "rate.input":{"state":"priced","currency":"USD","units":1250000000i64,"exponent":9},"rate.output":{"state":"unpriced"}
    },"p/fallback":{"existence":"present","capability.attachment":true},"p/bad":{"existence":"unknown"}}),None)).unwrap();
    let fact = snapshot.fact("p/m");
    assert_eq!(fact.family.as_deref(), Some("weights"));
    assert_eq!(fact.context_window, None);
    assert_eq!(fact.max_output_tokens, None);
    assert_eq!(fact.supports_vision, Some(false));
    assert_eq!(snapshot.fact("p/fallback").supports_vision, Some(true));
    assert!(!snapshot.fact("p/bad").known);
    assert!(!snapshot.fact("missing/m").known);
    assert_eq!(snapshot.variants("p/m"), ["low", "high"]);
    assert_eq!(
        fusiform_catalog::rate(&snapshot.entry("p/m").unwrap(), "rate.input"),
        Some(1.25)
    );
    assert_eq!(
        fusiform_catalog::rate(&snapshot.entry("p/m").unwrap(), "rate.output"),
        None
    );
}

#[test]
fn available_models_matches_historical_golden_and_real_deprecated_status() {
    use cortexkit_role_routing::consumer_models::{ConsumerModel, ConsumerModelsAnswer};
    let mut answer = ConsumerModelsAnswer::new("1", "core");
    for (model, elo, eq, billing) in [
        ("deprecated", 1700.0, 1600.0, None),
        ("excluded", 1800.0, 1700.0, None),
        ("fractional", 1750.25, 1650.75, None),
        ("unscored", 0.0, 0.0, Some("subscription")),
    ] {
        let mut row = ConsumerModel::new("p", model, model == "excluded")
            .with_elo(elo)
            .with_eq(eq);
        row.billing = billing.map(|value| serde_json::from_value(json!(value)).unwrap());
        answer.models.push(row);
    }
    let mut models = serde_json::Map::new();
    for (model, window, cost, vision) in [
        ("deprecated", 200_000, 1, true),
        ("excluded", 200_000, 1, true),
        ("fractional", 128_000, 2, true),
        ("unscored", 1_000, 1, false),
    ] {
        models.insert(format!("p/{model}"),json!({"existence":"present","limit.context":window,"rate.output":{"state":"priced","currency":"USD","exponent":0,"units":cost},"capability.attachment":vision}));
    }
    let mut snapshot: fusiform_catalog::Snapshot =
        serde_json::from_value(page(1, 1, json!(models), None)).unwrap();
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../prefrontal-core-module/fixtures/routing-wire/replay/available-models.golden.json",
    );
    let golden: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let mut params = json!({"availableModels":["p/excluded","p/fractional","p/unscored","p/deprecated"],"include":"scored"});
    // The historical row named p/deprecated carries no status in the frozen
    // input. Its name alone must not change the byte-equal historical rendering.
    for include in ["scored", "all"] {
        params["include"] = json!(include);
        assert_eq!(
            consumer_models::render(&params, &answer, Some(&snapshot)).unwrap(),
            golden[include].as_str().unwrap()
        );
    }
    let mut deprecated = snapshot.models["p/deprecated"].read();
    deprecated["model.status"] = json!("deprecated");
    snapshot.models.insert(
        "p/deprecated".into(),
        serde_json::from_value(deprecated).unwrap(),
    );
    params["include"] = json!("scored");
    assert!(!consumer_models::render(&params, &answer, Some(&snapshot))
        .unwrap()
        .contains("p/deprecated"));
    params["include"] = json!("all");
    assert!(consumer_models::render(&params, &answer, Some(&snapshot))
        .unwrap()
        .lines()
        .any(|line| line.starts_with("p/deprecated") && line.contains("deprecated upstream")));
}

#[tokio::test]
async fn replacement_history_rejects_displaced_route_and_decision_and_cause_keeps_state() {
    use cortexkit_role_routing::panel::{
        PanelReplacement, PanelState, ReplacementCause, SelectPanelAnswer, SelectPanelRequest,
    };
    for reuse_decision in [false, true] {
        let mut reused = seat(
            0,
            if reuse_decision { "d" } else { "a" },
            if reuse_decision { "new" } else { "m" },
        );
        if reuse_decision {
            reused.answer.decision_id = "decision-a-m".into();
        }
        let (reader, _) = recorder(
            vec![
                bytes(describe()),
                bytes(panel(vec![seat(0, "a", "m"), seat(1, "b", "m")])),
                bytes(json!({"result":PanelReplacement::seated("panel",seat(0,"c","new"))})),
                bytes(json!({"result":PanelReplacement::seated("panel",reused)})),
            ],
            vec![],
        );
        let selected = reader.select_panel(input()).await.unwrap();
        let record = selected.policy.unwrap()["routing_v1_panel"].clone();
        let (member, record) = reader.replace_panel(record, 0, vec![], None).await.unwrap();
        assert_eq!(member.unwrap().route_key, "c/new");
        let error = reader
            .replace_panel(record, 0, vec![], None)
            .await
            .unwrap_err();
        assert!(
            error
                .to_lowercase()
                .contains(if reuse_decision { "decision" } else { "route" }),
            "{error}"
        );
    }
    let (reader, _) = recorder(
        vec![
            bytes(describe()),
            bytes(panel(vec![seat(0, "a", "m")])),
            bytes(
                json!({"result":PanelReplacement::unseated("panel",0,ReplacementCause::NoCandidate)}),
            ),
        ],
        vec![],
    );
    let selected = reader.select_panel(input()).await.unwrap();
    let (member, record) = reader
        .replace_panel(
            selected.policy.unwrap()["routing_v1_panel"].clone(),
            0,
            vec![],
            None,
        )
        .await
        .unwrap();
    assert!(member.is_none());
    let request: SelectPanelRequest = serde_json::from_value(record["request"].clone()).unwrap();
    let answer: SelectPanelAnswer = serde_json::from_value(record["answer"].clone()).unwrap();
    let mut state = PanelState::new(request, answer);
    for replacement in
        serde_json::from_value::<Vec<PanelReplacement>>(record["history"].clone()).unwrap()
    {
        state.apply(&replacement);
    }
    assert_eq!(state.seats()[&0].answer.route.route_key(), "a/m");
}

#[tokio::test]
async fn panel_replacement_refusals_remain_typed_and_exact() {
    for (slot, code, field) in [
        (1, "invalid_request", Some("replace.slot")),
        (0, "unknown_decision", None),
    ] {
        let refusal = Err(RoutingCallError::Module {
            code: code.into(),
            message: "fixture".into(),
            detail: field.map(|field| json!({"field":field})),
        });
        let (reader, peer) = recorder(
            vec![
                bytes(describe()),
                bytes(panel(vec![seat(0, "a", "m")])),
                refusal,
            ],
            vec![],
        );
        let selected = reader.select_panel(input()).await.unwrap();
        let error = reader
            .replace_panel(
                selected.policy.unwrap()["routing_v1_panel"].clone(),
                slot,
                vec![],
                None,
            )
            .await
            .unwrap_err();
        let refusal = v1_select_refusal(&error).unwrap();
        assert_eq!(refusal.code.as_str(), code);
        if let Some(field) = field {
            assert_eq!(refusal.detail["field"], field);
        }
        assert_eq!(
            peer.sent.lock().unwrap().last().unwrap()["params"],
            json!({"replace":{"panel_id":"panel","slot":slot}})
        );
    }
}

#[tokio::test(start_paused = true)]
async fn catalog_resolved_identity_and_failed_refresh_keep_last_snapshot() {
    let (reader, peer) = recorder(
        vec![],
        vec![
            status(1),
            bytes(page(
                1,
                10,
                json!({"a/m":{"existence":"present","limit.context":200_000,"limit.output":200_000}}),
                None,
            )),
            status(2),
            bytes(page(
                2,
                10,
                json!({"wrong/m":{"existence":"present"}}),
                None,
            )),
            status(3),
            Err(unavailable()),
            status(4),
            bytes(page(
                4,
                40,
                json!({"a/m":{"existence":"present","limit.context":"bad","limit.output":"bad","capability.input_modalities":true,"capability.attachment":true}}),
                None,
            )),
        ],
    );
    let original = reader.catalog_snapshot().await.unwrap();
    assert_eq!(
        reader.cached_budget_fact("a/m").unwrap().max_output_tokens,
        Some(200_000)
    );
    assert_eq!(original.fact("a/m").max_output_tokens, None);
    for _ in 0..2 {
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(Arc::ptr_eq(
            &original,
            &reader.catalog_snapshot().await.unwrap()
        ));
    }
    tokio::time::advance(Duration::from_secs(60)).await;
    let updated = reader.catalog_snapshot().await.unwrap();
    assert_eq!(updated.resolved_at_ms, 40);
    let fact = updated.fact("a/m");
    assert!(fact.known);
    assert_eq!(fact.context_window, None);
    assert_eq!(fact.max_output_tokens, None);
    assert_eq!(fact.supports_vision, None);
    assert_eq!(peer.catalog_sent.lock().unwrap().len(), 8);
}

#[tokio::test]
async fn consumer_models_replaces_model_tables_without_requesting_rendered_text() {
    use cortexkit_role_routing::consumer_models::{ConsumerModel, ConsumerModelsAnswer};
    let mut models = ConsumerModelsAnswer::new("test", prefrontal_core::module_name!(".wake"));
    models.models.push(ConsumerModel::new("p", "m", false));
    let (reader, peer) = recorder(
        vec![bytes(describe()), bytes(json!({"result":models}))],
        vec![],
    );
    assert_eq!(reader.catalog_model_keys().await.unwrap(), ["p/m"]);
    assert_eq!(
        peer.sent.lock().unwrap().last().unwrap(),
        &json!({"method":"route.consumer_models","params":{"consumer":prefrontal_core::module_name!(".wake")}})
    );
}

#[tokio::test]
async fn concurrency_full_panel_shortfall_preserves_nested_refusal_and_reset() {
    use super::concurrency_full_tests as sample;
    for (name, seated) in [("panel-all-full", 0), ("panel-partial", 1)] {
        let reply = sample::panel_reply(name);
        let shortfall = sample::panel_reply_shortfall(name);
        let (recorder, peer) = recorder(vec![bytes(describe()), bytes(reply)], vec![]);
        let selected = recorder.select_panel(input()).await.unwrap();
        assert_eq!(selected.members.len(), seated, "{name}");
        assert_eq!(selected.shortfall, Some(shortfall.clone()), "{name}");
        for cause in shortfall["detail"]["causes"].as_array().unwrap() {
            let refusal: cortexkit_role_routing::errors::Refusal =
                serde_json::from_value(cause["detail"].clone()).unwrap();
            assert_eq!(
                crate::routing_wait::concurrency_full_reset(&refusal),
                Some(sample::RESET),
                "{name}"
            );
        }
        assert_eq!(
            peer.sent
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call["method"] == "route.select_panel")
                .count(),
            1
        );
    }
}

#[tokio::test(start_paused = true)]
async fn first_release_pending_warmup_recovers_on_first_served_reply() {
    let pin: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/fusiform-first-release-pending-v1/catalog-status-first-release-pending.json"
    ))
    .unwrap();
    let pending = bytes(json!({"result": pin["response"]}));
    let (reader, peer) = recorder(
        vec![],
        vec![
            pending.clone(),
            Err(unavailable()),
            pending.clone(),
            Err(unavailable()),
            status(2000),
            bytes(page(2000, 20, json!({"a/m":{"existence":"present"}}), None)),
        ],
    );
    // Fresh install: status answers version 0 while catalog.get refuses with
    // the existing retryable unavailable. The reader serves no snapshot yet.
    assert!(reader.catalog_snapshot().await.is_none());
    assert!(reader.cached_budget_fact("a/m").is_none());
    assert_eq!(catalog_get_count(&peer), 1);
    // The miss is not latched and not permanently cached: once the 60 s
    // negative-cache window expires the reader polls status again instead of
    // sticking to "no catalog", and a second pending window still retries.
    advance_catalog(Duration::from_secs(61)).await;
    assert!(reader.catalog_snapshot().await.is_none());
    assert_eq!(catalog_get_count(&peer), 2);
    // The first served reply after the pending window replaces the empty
    // cache; facts readers see the new row immediately.
    advance_catalog(Duration::from_secs(61)).await;
    let served = reader.catalog_snapshot().await.unwrap();
    assert_eq!(served.catalog_version, 2000);
    assert!(served.entry("a/m").is_some());
    assert!(reader.cached_budget_fact("a/m").unwrap().known);
    assert_eq!(
        peer.catalog_sent
            .lock()
            .unwrap()
            .iter()
            .map(|call| call["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "catalog.status",
            "catalog.get",
            "catalog.status",
            "catalog.get",
            "catalog.status",
            "catalog.get"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn first_release_pending_version_zero_then_real_replaces_without_guard() {
    let pin: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/fusiform-first-release-pending-v1/catalog-status-first-release-pending.json"
    ))
    .unwrap();
    let pending = bytes(json!({"result": pin["response"]}));
    let (reader, _) = recorder(
        vec![],
        vec![
            pending,
            bytes(page(0, 10, json!({"a/m":{"existence":"present"}}), None)),
            status(2000),
            bytes(page(2000, 20, json!({"a/m":{"existence":"present"}}), None)),
        ],
    );
    // Version 0 is a present version, not a missing one: it loads a snapshot.
    let first = reader.catalog_snapshot().await.unwrap();
    assert_eq!(first.catalog_version, 0);
    // A later real version replaces it: no version, rewind or monotonic guard
    // rejects the 0-to-real step.
    advance_catalog(Duration::from_secs(61)).await;
    let second = reader.catalog_snapshot().await.unwrap();
    assert_eq!(second.catalog_version, 2000);
    assert_eq!(second.resolved_at_ms, 20);
    assert!(!Arc::ptr_eq(&first, &second));
}

#[tokio::test]
async fn concurrency_full_panel_estimate_top_level_refusal_does_not_fallback() {
    let (recorder, peer) = recorder(
        vec![
            bytes(describe_estimates()),
            Err(super::concurrency_full_tests::module_error("select")),
        ],
        vec![],
    );
    let error = recorder.estimate_panel(input()).await.unwrap_err();
    assert_eq!(
        v1_select_refusal(&error).unwrap(),
        super::concurrency_full_tests::refusal("select")
    );
    assert_eq!(
        peer.sent
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "route.select_panel")
            .count(),
        1
    );
    assert!(!peer
        .sent
        .lock()
        .unwrap()
        .iter()
        .any(|call| call["method"] == "route.select" || call["method"] == "route.report"));
}

/// Routing's own recordings, read by the calls that this module makes.
#[tokio::test]
async fn spend_cost_reads_what_routing_recorded() {
    let recorded: Value = serde_json::from_str(include_str!(
        "../../../test-vectors/route-nothing-extra-v1/nothing_extra_frames.json"
    ))
    .unwrap();
    let frame = |case: &str| {
        let frames = recorded["frames"].as_array().unwrap();
        let frame = frames.iter().find(|frame| frame["case"] == case).unwrap();
        frame["reply"].clone()
    };
    let mut described = describe_estimates();
    described["result"]["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!(COST_NOTHING_EXTRA));
    let restricted = RouteSelectPanelInput {
        cost: Some(Cost::NothingExtra),
        ..input()
    };
    for case in ["panel", "estimate"] {
        let (reader, _) = recorder(vec![bytes(described.clone()), bytes(frame(case))], vec![]);
        let chosen = if case == "estimate" {
            reader.estimate_panel(restricted.clone()).await
        } else {
            reader.select_panel(restricted.clone()).await
        };
        assert!(!chosen.unwrap().members.is_empty(), "{case}");
    }
    let answer: cortexkit_role_routing::select::SelectAnswer =
        serde_json::from_value(frame("select")["result"].clone()).unwrap();
    assert_eq!(answer.cost.as_deref(), Some("nothing_extra"));
    for (case, code, reason) in [
        ("no_route", "no_route", "none_without_extra_cost"),
        ("pin_unavailable", "pin_unavailable", "costs_extra"),
    ] {
        let refusal: cortexkit_role_routing::errors::Refusal =
            serde_json::from_value(frame(case)).unwrap();
        assert_eq!(refusal.code.as_str(), code);
        assert_eq!(refusal.detail["reason"], reason);
        // Without a time to try again: the caller has to end or go back to the first model.
        assert!(!refusal.detail.contains_key("reset_at_ms"));
    }
}
