use super::{app_reads, hire_cases, Fixture, Samples};
use super::{callosum, record, request, AT, CONTEXT, DEFAULT_HEAD_PERSONA, PROJECT, QUESTION, WHY};
use crate::{RouteBindRequest, RouteContext, RouteHandle, RouteTarget};
use serde_json::{json, Value};
use subc_client_rs::test_support::ModuleHarness;

pub(super) const CLIENT_FEATURE: &str = "hire-change-titles";
pub(super) const WORKSPACE_SKILL_ID: &str = "fixture-notes";
pub(super) const WORKSPACE_SKILL_TITLE: &str = "Workspace review notes";
pub(super) const CAPABILITY_ID: &str = "code.read/v1";
pub(super) const CAPABILITY_TITLE: &str = "Code reading";
pub(super) const FLOW_ID: &str = "phone-template";
pub(super) const FLOW_TITLE: &str = "Fixture flow";
pub(super) const UNTITLED_ID: &str = "unknown-plugin:missing-tool/v1";

pub(super) fn write_workspace_skill(project_root: &std::path::Path) {
    let folder = project_root.join(".agents/skills").join(WORKSPACE_SKILL_ID);
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(
        folder.join("SKILL.md"),
        format!(
            "---\nname: {WORKSPACE_SKILL_ID}\ntitle: {WORKSPACE_SKILL_TITLE}\ndescription: Notes for triaging review threads.\n---\nReview the diff.\n"
        ),
    )
    .unwrap();
}

pub(super) fn three_changes() -> Value {
    json!([
        {"kind":"capability", "id":CAPABILITY_ID, "checked":false},
        {"kind":"flow", "id":FLOW_ID, "checked":false},
        {"kind":"skill", "id":WORKSPACE_SKILL_ID, "checked":false},
    ])
}

pub(super) fn untitled_change() -> Value {
    json!({"kind":"capability", "id":UNTITLED_ID, "checked":true})
}

pub(super) fn four_changes() -> Value {
    let mut changes = three_changes().as_array().unwrap().clone();
    changes.push(untitled_change());
    Value::Array(changes)
}

pub(super) fn proposer_route(f: &Fixture, head: &str) -> RouteContext {
    let session = f
        .store()
        .runner_head_binding(head)
        .unwrap()
        .unwrap()
        .native_session;
    RouteContext {
        session,
        classified_project_id: Some(PROJECT.into()),
        route_origin_path: f.root.join("project"),
        provisional: false,
        ..hire_cases::route("opencode2", false, false)
    }
}

pub(super) fn proposal_args(changes: Value, start_folder: &std::path::Path) -> Value {
    let mut args = hire_cases::params("titled-config", hire_cases::hiree());
    args.as_object_mut().unwrap().remove("request_key");
    args["action"] = json!("propose");
    args["reason"] = json!(WHY);
    args["start_folder"] = json!(start_folder);
    args["configuration"] = changes;
    args
}

pub(super) fn feature_params(request_id: &str) -> Value {
    json!({"requestID":request_id, "clientFeatures":[CLIENT_FEATURE]})
}

pub(super) fn untitled_params(request_id: &str) -> Value {
    json!({"requestID":request_id})
}

pub(super) fn expected_four_titles() -> [Option<&'static str>; 4] {
    [
        Some(CAPABILITY_TITLE),
        Some(FLOW_TITLE),
        Some(WORKSPACE_SKILL_TITLE),
        None,
    ]
}

pub(super) async fn read_app(
    module: &mut ModuleHarness,
    route: RouteHandle,
    method: &str,
    params: Value,
) -> Value {
    let request = request(method, params);
    let corr = module
        .send_request(route, serde_json::to_vec(&request).unwrap())
        .await;
    let body = module.read_reply(route, corr).await.body;
    serde_json::from_slice(&body).unwrap()
}

pub(super) fn card_from_list<'a>(reply: &'a Value, ask_id: &str) -> &'a Value {
    reply["result"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|row| row["requestID"] == ask_id)
        .unwrap_or_else(|| panic!("ask {ask_id} missing from {reply}"))
}

pub(super) fn assert_untitled_configuration(card: &Value, changes: &Value) {
    assert_eq!(card["action"], "hire", "{card}");
    assert!(card.get("configuration_titles").is_none(), "{card}");
    assert_eq!(card["configuration"], *changes, "{card}");
}

pub(super) fn assert_titled_configuration(card: &Value, changes: &Value, titles: &[Option<&str>]) {
    assert_eq!(card["action"], "hire", "{card}");
    assert!(card.get("configuration_titles").is_none(), "{card}");
    let entries = card["configuration"]
        .as_array()
        .expect("configuration array");
    let expected = changes.as_array().unwrap();
    assert_eq!(entries.len(), expected.len(), "{entries:?}");
    assert_eq!(titles.len(), expected.len());
    for ((entry, change), title) in entries.iter().zip(expected).zip(titles) {
        let mut stripped = entry.clone();
        let present = stripped.as_object_mut().unwrap().remove("title");
        assert_eq!(&stripped, change, "entry changed beyond title: {entry}");
        match title {
            Some(title) => assert_eq!(
                present.as_ref().and_then(Value::as_str),
                Some(*title),
                "entry {entry}"
            ),
            None => assert_eq!(present, None, "unexpected title on {entry}"),
        }
    }
}

pub(super) async fn bind_desktop_and_phone(
    module: &mut ModuleHarness,
) -> (RouteHandle, RouteHandle) {
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "titles-desktop",
        ))
        .await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(13, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("fed-phone:sample", "titles-phone"),
            )
            .with_principal(callosum()),
        )
        .await;
    (desktop, phone)
}

pub(super) async fn bind_second_phone(module: &mut ModuleHarness) -> RouteHandle {
    module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(14, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("fed-phone:sample", "titles-phone-2"),
            )
            .with_principal(callosum()),
        )
        .await
}

pub(super) async fn collect_samples(f: &Fixture, head: &str, samples: &mut Samples) {
    let project_root = f.root.join("project");
    write_workspace_skill(&project_root);
    f.publish_default_persona().await;
    let route = proposer_route(f, head);
    let changes = four_changes();
    let mut args = proposal_args(changes.clone(), &project_root);
    // A package selection resolves without depending on which catalog persona
    // materials the shared fixture's consumer serves by this point.
    args["persona"] = json!({"package": DEFAULT_HEAD_PERSONA});

    let reply = crate::runner_head_tool_runtime::hire_tool::execute(
        &f.handler.state().unwrap(),
        &route,
        &args,
        AT,
    )
    .await
    .expect("titled configuration proposal")
    .structured
    .unwrap();
    assert!(reply["request"].get("hireDecision").is_none());
    assert!(
        !reply.to_string().contains(WORKSPACE_SKILL_TITLE),
        "{reply}"
    );
    let ask_id = reply["requestID"].as_str().unwrap().to_owned();
    let stored = f.store().open_edited_hire_params(&ask_id).unwrap().unwrap();
    assert_eq!(stored["configuration"], changes);

    let mut local = Samples::new();
    record(
        &mut local,
        "configuration-titles-proposal",
        request("hire", args.clone()),
        json!({"result":reply}),
    );

    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let (desktop, phone) = bind_desktop_and_phone(&mut module).await;

    for (name, app) in [
        ("configuration-untitled-pending-desktop", desktop),
        ("configuration-untitled-pending-phone", phone),
    ] {
        let get = app_reads::capture(
            &mut module,
            app,
            &mut local,
            name,
            "ask.get",
            untitled_params(&ask_id),
        )
        .await;
        assert_eq!(get["result"]["answer"], Value::Null);
        assert_untitled_configuration(&get["result"]["hireDecision"], &changes);
    }
    for (name, app) in [
        ("configuration-titles-pending-desktop", desktop),
        ("configuration-titles-pending-phone", phone),
    ] {
        let get = app_reads::capture(
            &mut module,
            app,
            &mut local,
            name,
            "ask.get",
            feature_params(&ask_id),
        )
        .await;
        assert_eq!(get["result"]["answer"], Value::Null);
        assert_titled_configuration(
            &get["result"]["hireDecision"],
            &changes,
            &expected_four_titles(),
        );
    }
    // Pending lists on both apps follow the same feature gate (checked here; the
    // shared app fixture has other open cards so list replies are not recorded).
    for params in [json!({}), json!({"clientFeatures":[CLIENT_FEATURE]})] {
        for app in [desktop, phone] {
            let list = read_app(
                &mut module,
                app,
                "ask.list_pending_for_user",
                params.clone(),
            )
            .await;
            let card = card_from_list(&list, &ask_id);
            if params.get("clientFeatures").is_some() {
                assert_titled_configuration(
                    &card["hireDecision"],
                    &changes,
                    &expected_four_titles(),
                );
            } else {
                assert_untitled_configuration(&card["hireDecision"], &changes);
            }
        }
    }

    // Answering without the feature keeps the answer reply in the old shape.
    let declined = read_app(
        &mut module,
        desktop,
        "ask.persist_answer",
        json!({"requestID":ask_id, "answer":"Decline", "answeredAt":AT + 1}),
    )
    .await;
    assert_eq!(declined["result"]["ok"], true, "{declined}");
    assert_untitled_configuration(&declined["result"]["request"]["hireDecision"], &changes);

    for (name, app, params) in [
        (
            "configuration-untitled-answered-desktop",
            desktop,
            untitled_params(&ask_id),
        ),
        (
            "configuration-untitled-answered-phone",
            phone,
            untitled_params(&ask_id),
        ),
        (
            "configuration-titles-answered-desktop",
            desktop,
            feature_params(&ask_id),
        ),
        (
            "configuration-titles-answered-phone",
            phone,
            feature_params(&ask_id),
        ),
    ] {
        let get = app_reads::capture(&mut module, app, &mut local, name, "ask.get", params).await;
        assert_eq!(get["result"]["answer"], "Decline");
        if name.starts_with("configuration-untitled") {
            assert_untitled_configuration(&get["result"]["hireDecision"], &changes);
        } else {
            assert_titled_configuration(
                &get["result"]["hireDecision"],
                &changes,
                &expected_four_titles(),
            );
        }
    }
    module.shutdown().await;

    // A card recorded without stored titles (the shape proposals from before this
    // change have) gains no title even when the reader names the feature.
    let legacy_id = "ask-titles-legacy";
    let mut legacy_params = hire_cases::params("legacy-titles", hire_cases::hiree());
    legacy_params.as_object_mut().unwrap().remove("request_key");
    legacy_params["configuration"] =
        json!([{"kind":"capability", "id":CAPABILITY_ID, "checked":false}]);
    let legacy_input = json!({
        "requestID":legacy_id, "recipientKind":"user", "askerSessionID":route.session,
        "question":QUESTION, "context":CONTEXT, "whyItMatters":WHY,
        "options":[{"label":"Approve"},{"label":"Decline"}], "askedAt":AT
    });
    f.store()
        .record_hire_decision(
            head,
            &serde_json::from_value(legacy_input).unwrap(),
            &prefrontal_core_store::hire_request::HireDecisionAction::Hire {
                params: legacy_params.clone(),
            },
        )
        .unwrap()
        .unwrap();

    let mut legacy_module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let (legacy_desktop, _) = bind_desktop_and_phone(&mut legacy_module).await;
    let legacy_get = app_reads::capture(
        &mut legacy_module,
        legacy_desktop,
        &mut local,
        "configuration-titles-legacy-ask",
        "ask.get",
        feature_params(legacy_id),
    )
    .await;
    assert_untitled_configuration(
        &legacy_get["result"]["hireDecision"],
        &legacy_params["configuration"],
    );
    legacy_module.shutdown().await;

    let session = route.session.as_str();
    for (name, mut entry) in local {
        normalize_recorded(&mut entry, &ask_id, session);
        assert!(
            samples.insert(name, entry).is_none(),
            "duplicate sample {name}"
        );
    }
}

fn normalize_recorded(value: &mut Value, ask_id: &str, session: &str) {
    match value {
        Value::String(text) => {
            if text.contains(ask_id) {
                *text = text.replace(ask_id, "ask-titled-configuration-sample");
            }
            if text.contains(session) {
                *text = text.replace(session, "ses_titled_configuration");
            }
        }
        Value::Array(items) => {
            for item in items {
                normalize_recorded(item, ask_id, session);
            }
        }
        Value::Object(fields) => {
            for (key, field) in fields.iter_mut() {
                if matches!(
                    key.as_str(),
                    "answeredAt" | "answeredAtMs" | "resolutionAtMs"
                ) && field.as_i64().is_some_and(|at| at > AT + 100)
                {
                    *field = json!(AT + 1);
                }
                normalize_recorded(field, ask_id, session);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests;
