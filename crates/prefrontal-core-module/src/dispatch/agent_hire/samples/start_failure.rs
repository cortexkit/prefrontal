use prefrontal_core_store::hire_request::HireReply;

use super::catalog::{deferred_details_status, deferred_operator_hire, publish_persona};
use super::*;

const UNSERVED: &str = "It needs team-rules, which isn't answering right now.";
const LATE: &str = "The team-rules module didn't answer in time.";

/// The first Fonso of a project fails to start because of a module its persona
/// needs. The next hire into the project learns who holds the place.
pub(super) async fn collect(samples: &mut Samples) {
    let f = Fixture::new();
    let desktop = hire_cases::route("ck-desktop", true, false);
    let first = hire_cases::params("needs-team-rules", json!({"project_id":PROJECT}));
    let hire = async |samples: &mut Samples, name, params: &Value, runner| {
        hire_cases::capture(&f, samples, name, &desktop, params.clone(), runner).await
    };
    let mut failed = hire(
        samples,
        "hire-start-persona-capability-unserved",
        &first,
        RunnerReply::CapabilityUnserved,
    )
    .await;
    let causes = failed.as_object_mut().unwrap().remove("causes").unwrap();
    assert_eq!(causes[0]["code"], "hire_chat_not_started");
    let agent = failed["agent_id"].as_str().unwrap();
    let expected = json!({"state":"failed","step":"d","code":"start_failed",
        "detail":UNSERVED,"agent_id":agent});
    assert_eq!(failed, expected);
    let stored = f.store().hire_request("needs-team-rules").unwrap().unwrap();
    assert_eq!(json!(stored.reply.unwrap()), expected);

    let mut refused = hire(
        samples,
        "hire-placement-taken-by-unfinished-hire",
        &hire_cases::params("second-head", json!({"project_id":PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    let refusal = refused.as_object_mut().unwrap();
    assert_eq!(refusal.remove("holder_unfinished"), Some(json!(true)));
    assert_eq!(
        refusal.remove("fonso"),
        Some(json!({"id":agent,"name":"needs-team-rules"}))
    );
    let causes = refusal.remove("causes").unwrap();
    assert_eq!(causes[0]["code"], "project_has_unfinished_hire");
    assert_eq!(causes[0]["values"]["fonso"]["id"], agent);
    assert_eq!(
        refused,
        json!({"state":"refused","code":"placement_taken",
            "detail":"The project already has a Fonso, needs-team-rules, whose hire didn't finish. Try that hire again, or retire needs-team-rules first."})
    );

    let mut discarded = Samples::new();
    let late = hire(&mut discarded, "late", &first, RunnerReply::ProviderLate).await;
    assert_eq!(late["code"], "start_failed");
    assert_eq!(late["detail"], LATE);
    let busy = hire(&mut discarded, "busy", &first, RunnerReply::Busy).await;
    assert_eq!(busy["code"], "runner_busy");
    assert!(busy.get("detail").is_none(), "{busy}");
    let started = hire(&mut discarded, "started", &first, RunnerReply::Accept).await;
    assert_eq!(
        serde_json::from_value::<HireReply>(started).unwrap(),
        HireReply::Started {
            agent_id: agent.into()
        }
    );
}

#[tokio::test]
async fn a_direct_hire_says_which_module_held_its_start() {
    let _persona =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    collect(&mut Samples::new()).await;
}

#[tokio::test]
async fn a_deferred_start_says_which_module_held_it_until_it_fails_otherwise() {
    let (f, agent, publish) = deferred_operator_hire("claude-opus-4-7").await;
    publish_persona(&f, &publish).await;
    let checks = f.checks("unready-catalog-app");
    let mut retries = Default::default();
    let mut now = AT;
    for (runner, code, detail, text) in [
        (
            RunnerReply::CapabilityUnserved,
            "start_failed",
            Some(UNSERVED),
            format!("Couldn't start its chat. {UNSERVED} CortexKit tries again by itself."),
        ),
        (
            RunnerReply::ProviderLate,
            "start_failed",
            Some(LATE),
            format!("Couldn't start its chat. {LATE} CortexKit tries again by itself."),
        ),
        (
            RunnerReply::RefuseStart,
            "start_failed",
            None,
            "Couldn't start its chat. CortexKit tries again by itself.".to_owned(),
        ),
    ] {
        now = sample_runner::resume_deferred(f.manager(), &checks, runner, &mut retries, now)
            .await
            .expect("the start is tried again");
        let mut expected = json!({"state":"failed","code":code,"text":text,"retrying":true,
            "causes":[{"code":"hire_chat_not_started", "group":"other", "values":{"again":"by_itself"}}]});
        if let Some(detail) = detail {
            expected["detail"] = json!(detail);
        }
        assert_eq!(deferred_details_status(&f, &agent).await, expected);
    }
    let next = sample_runner::resume_deferred(
        f.manager(),
        &checks,
        RunnerReply::Accept,
        &mut retries,
        now,
    )
    .await;
    assert_eq!(next, None);
    assert!(deferred_details_status(&f, &agent).await.is_null());
}

/// A hire from the app whose start fails is shown on the home page and on the
/// agent's page until core's next attempt starts the chat.
#[tokio::test]
async fn a_failed_direct_start_shows_in_the_fleet_and_in_the_details() {
    use prefrontal_core_module::persona_selection_test_support::{
        catalog_fixture, default_persona_pin,
    };

    let _persona =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let f = Fixture::new();
    catalog_fixture(f.manager(), &f.root)
        .publish(3, &[default_persona_pin(&f.root)])
        .await;
    let desktop = hire_cases::route("ck-desktop", true, false);
    let mut params = hire_cases::params("needs-team-rules", json!({"project_id":PROJECT}));
    // Core resumes a hire that names a catalog package.
    params["persona"] = json!({"package":DEFAULT_HEAD_PERSONA});
    let mut discarded = Samples::new();
    let mut hire = async |name, runner| {
        hire_cases::capture(&f, &mut discarded, name, &desktop, params.clone(), runner).await
    };
    let failed = hire("failed", RunnerReply::CapabilityUnserved).await;
    let agent = failed["agent_id"].as_str().unwrap();
    let expected = json!({"state":"failed","code":"start_failed","retrying":true,"detail":UNSERVED,
        "text":format!("Couldn't start its chat. {UNSERVED} CortexKit tries again by itself."),
        "causes":[{"code":"hire_chat_not_started", "group":"other", "values":{"again":"by_itself"}}]});

    let view = f.manager().fleet_view();
    view.refresh_now().await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(12, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:details", "start-failed"),
            )
            .with_principal(callosum()),
        )
        .await;
    let mut samples = Samples::new();
    let fleet = app_reads::capture(
        &mut module,
        phone,
        &mut samples,
        "fleet-start-failed",
        "fleet.status",
        json!({}),
    )
    .await;
    module.shutdown().await;
    assert_eq!(fleet["result"]["agents"][0]["agentId"], agent);
    assert_eq!(fleet["result"]["agents"][0]["status"], expected);
    assert_eq!(deferred_details_status(&f, agent).await, expected);
    let mut samples = serde_json::to_value(samples).unwrap();
    normalize(&f, &mut samples);
    check_fleet_sample(
        "response.start-failed.json",
        "FLEET_START_FAILED_VECTOR_OUTPUT",
        samples["fleet-start-failed"]["reply"]["result"].take(),
    );

    let before = view.snapshot().version();
    assert_eq!(
        hire("started", RunnerReply::AcceptWithCatalogPlan).await["state"],
        "started"
    );
    view.refresh_now().await;
    let changes = view.snapshot().changes_since(before).unwrap();
    assert_eq!(changes[0]["agentId"], agent);
    assert_eq!(changes[0].get("status"), Some(&Value::Null));
    assert!(deferred_details_status(&f, agent).await.is_null());
}

/// A running Fonso whose persona needs a module that the person hasn't allowed
/// says so on the home page and on its own page, until the hold ends.
#[tokio::test]
async fn a_fonso_held_for_a_module_shows_it_in_the_fleet_and_in_the_details() {
    use prefrontal_base::fetch_plan::required::{Unserved, UnservedReason};

    let _persona =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let f = Fixture::new();
    let hired = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "hired",
        &hire_cases::route("ck-desktop", true, false),
        hire_cases::params("needs-key-guard", json!({"project_id":PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(hired["state"], "started");
    let agent = hired["agent_id"].as_str().unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(12, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:details", "held-for-module"),
            )
            .with_principal(callosum()),
        )
        .await;
    let view = f.manager().fleet_view();
    let mut samples = Samples::new();
    for (fleet, details, reason, card) in [
        (
            "fleet-waiting-for-permission",
            "details-waiting-for-permission",
            Some(UnservedReason::WaitingForPermission),
            Some("el_00000000000000000001"),
        ),
        (
            "fleet-not-allowed",
            "details-not-allowed",
            Some(UnservedReason::NotAllowed),
            None,
        ),
        ("fleet-runs-again", "details-runs-again", None, None),
    ] {
        view.refresh_now().await;
        let before = view.snapshot().version();
        let expected = match reason {
            Some(reason) => {
                let missing = Unserved::new("key-guard:step_transform_provider/v2")
                    .by("key-guard")
                    .because(reason)
                    .with_card(card);
                f.store()
                    .hold_head_for_module(
                        agent,
                        &missing.detail(),
                        prefrontal_core_store::user_notice::own::Thing::new(
                            "key-guard",
                            "key-guard",
                        ),
                        AT,
                    )
                    .unwrap();
                let mut expected =
                    json!({"state":"waiting","code":reason.as_str(),"text":missing.message()});
                if let Some(card) = card {
                    expected["card_id"] = json!(card);
                }
                expected
            }
            None => {
                f.store().release_head_module_hold(agent, AT).unwrap();
                Value::Null
            }
        };
        view.refresh_now().await;
        // A watch of the fleet hears of each change.
        let changes = view.snapshot().changes_since(before).unwrap();
        assert_eq!(changes[0]["agentId"], agent);
        assert_eq!(changes[0].get("status"), Some(&expected));
        for (name, method, params) in [
            (fleet, "fleet.status", json!({})),
            (details, "agent.details", json!({"agentId":agent})),
        ] {
            let reply =
                app_reads::capture(&mut module, phone, &mut samples, name, method, params).await;
            let row = match method {
                "fleet.status" => &reply["result"]["agents"][0],
                _ => &reply["result"],
            };
            assert_eq!(row["status"], expected, "{name}");
        }
    }
    module.shutdown().await;

    let mut samples = serde_json::to_value(samples).unwrap();
    normalize(&f, &mut samples);
    for (name, sample) in samples.as_object_mut().unwrap() {
        if name.starts_with("fleet-") {
            sample["reply"]["result"]["token"] = json!("opaque-view-token");
        }
    }
    let text = format!("{}\n", serde_json::to_string_pretty(&samples).unwrap());
    let file = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/held-for-module-v1/samples.json");
    if std::env::var_os("UPDATE_HELD_FOR_MODULE_VECTORS").is_some() {
        std::fs::write(&file, &text).unwrap();
    }
    assert_eq!(std::fs::read_to_string(&file).unwrap(), text);
}

/// What the apps must tell apart from a wait: a first start that nobody tries again.
async fn a_first_start_that_failed_for_good() -> Value {
    let (f, agent, publish) = deferred_operator_hire("claude-opus-4-7").await;
    publish_persona(&f, &publish).await;
    let next = sample_runner::resume_deferred(
        f.manager(),
        &f.checks("unready-catalog-app"),
        RunnerReply::WithoutHostStart,
        &mut Default::default(),
        AT,
    )
    .await;
    assert_eq!(next, None);
    f.manager().fleet_view().refresh_now().await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(12, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:details", "first-start-failed"),
            )
            .with_principal(callosum()),
        )
        .await;
    let mut samples = Samples::new();
    for (name, method, params) in [
        ("fleet-first-start-failed", "fleet.status", json!({})),
        (
            "details-first-start-failed",
            "agent.details",
            json!({"agentId":agent}),
        ),
    ] {
        let reply =
            app_reads::capture(&mut module, phone, &mut samples, name, method, params).await;
        let row = match method {
            "fleet.status" => reply["result"]["agents"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["agentId"] == agent)
                .unwrap(),
            _ => &reply["result"],
        };
        assert_eq!(row["status"]["state"], "failed", "{row}");
        assert_eq!(row["status"]["retrying"], false);
        assert_eq!(row["status"]["causes"][0]["code"], "hire_program_too_old");
    }
    module.shutdown().await;
    let mut samples = serde_json::to_value(samples).unwrap();
    normalize(&f, &mut samples);
    samples
}

/// On a computer that was replaced, or that is used again, a Fonso takes no messages before its
/// place is confirmed. The home page and its own page say so until the wait ends.
#[tokio::test]
async fn a_fonso_that_is_not_confirmed_here_shows_it_in_the_fleet_and_in_the_details() {
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
    use prefrontal_core_store::replaced_computer::{Replacement, ReplacementState};

    let _persona =
        prefrontal_core_module::agent_configuration::test_support::use_configuration_fixture(true);
    let f = Fixture::new();
    let hired = hire_cases::capture(
        &f,
        &mut Samples::new(),
        "hired",
        &hire_cases::route("ck-desktop", true, false),
        hire_cases::params("moved-computer", json!({"project_id":PROJECT})),
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(hired["state"], "started");
    let agent = hired["agent_id"].as_str().unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(12, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:details", "not-confirmed-here"),
            )
            .with_principal(callosum()),
        )
        .await;
    let view = f.manager().fleet_view();
    let mut samples = Samples::new();
    let replacement = |state| Replacement {
        id: "10".repeat(16),
        by: Some("Studio".into()),
        at_ms: AT + 10,
        state,
    };
    for (fleet, details, code) in [
        (
            "fleet-computer-replaced",
            "details-computer-replaced",
            Some("computer_replaced"),
        ),
        (
            "fleet-residence-pending",
            "details-residence-pending",
            Some("residence_pending"),
        ),
        ("fleet-works-again", "details-works-again", None),
        (
            "fleet-chat-missing",
            "details-chat-missing",
            Some("restored_chat_missing"),
        ),
    ] {
        view.refresh_now().await;
        let before = view.snapshot().version();
        match code {
            Some("computer_replaced") => {
                f.store()
                    .observe_computer_replacement(replacement(ReplacementState::Replaced), AT + 10)
                    .unwrap();
            }
            // The Fonso was reported as deleted by mistake and came back without its chat.
            Some("restored_chat_missing") => {
                f.store()
                    .with_board_write_for_test(|conn| {
                        conn.execute_batch(&format!(
                            "INSERT INTO entorhinal_head_session_end(agent_id,residence_epoch,harness,
                                 native_session,outcome,ended_at_ms,last_attempt_at_ms,queued_at_ms,
                                 released_at_ms,release_reason)
                               SELECT agent_id,1,harness,native_session,'ended',{at},{at},{at},{at},'deleted'
                               FROM runner_head_binding WHERE agent_id='{agent}';
                             DELETE FROM agent_residence WHERE agent_id='{agent}';",
                            at = AT + 40
                        ))
                    })
                    .unwrap();
            }
            Some(_) => {
                f.store()
                    .observe_computer_replacement(replacement(ReplacementState::Kept), AT + 20)
                    .unwrap();
            }
            None => {
                f.store()
                    .record_entorhinal_residence(&EntorhinalResidence {
                        agent_id: agent.into(),
                        status: "held_here".into(),
                        epoch: 1,
                        observed_at_ms: AT + 30,
                        holder: None,
                        holder_name: None,
                        holder_box: None,
                    })
                    .unwrap();
                f.store().notify_kept_computer(AT + 30).unwrap();
            }
        }
        view.refresh_now().await;
        // A watch of the fleet hears of each change.
        let changes = view.snapshot().changes_since(before).unwrap();
        assert_eq!(changes[0]["agentId"], agent);
        let status = changes[0]["status"].clone();
        assert_eq!(status["code"].as_str(), code, "{status}");
        assert_eq!(
            status["state"].as_str(),
            code.map(|code| if code == "residence_pending" {
                "waiting"
            } else {
                "failed"
            })
        );
        for (name, method, params) in [
            (fleet, "fleet.status", json!({})),
            (details, "agent.details", json!({"agentId":agent})),
        ] {
            let reply =
                app_reads::capture(&mut module, phone, &mut samples, name, method, params).await;
            let row = match method {
                "fleet.status" => &reply["result"]["agents"][0],
                _ => &reply["result"],
            };
            assert_eq!(row["status"], status, "{name}");
        }
    }
    module.shutdown().await;

    let mut samples = serde_json::to_value(samples).unwrap();
    normalize(&f, &mut samples);
    let failed = Box::pin(a_first_start_that_failed_for_good()).await;
    samples
        .as_object_mut()
        .unwrap()
        .extend(failed.as_object().unwrap().clone());
    for (name, sample) in samples.as_object_mut().unwrap() {
        if name.starts_with("fleet-") {
            sample["reply"]["result"]["token"] = json!("opaque-view-token");
        }
    }
    let text = format!("{}\n", serde_json::to_string_pretty(&samples).unwrap());
    let file = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/not-confirmed-here-v1/samples.json");
    if std::env::var_os("UPDATE_NOT_CONFIRMED_HERE_VECTORS").is_some() {
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, &text).unwrap();
    }
    assert_eq!(std::fs::read_to_string(&file).unwrap(), text);
}

/// `agent.details` of a hired Fonso whose start waits for a module.
pub(crate) async fn capture_agent_details() -> Value {
    let (f, agent, publish) = deferred_operator_hire("claude-opus-4-7").await;
    publish_persona(&f, &publish).await;
    sample_runner::resume_deferred(
        f.manager(),
        &f.checks("unready-catalog-app"),
        RunnerReply::CapabilityUnserved,
        &mut Default::default(),
        AT,
    )
    .await;
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let phone = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(12, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:details", "start-failed"),
            )
            .with_principal(callosum()),
        )
        .await;
    let mut samples = Samples::new();
    app_reads::capture(
        &mut module,
        phone,
        &mut samples,
        "start-failed",
        "agent.details",
        json!({"agentId":agent}),
    )
    .await;
    let mut sample = samples.remove("start-failed").unwrap();
    assert_eq!(sample["reply"]["result"]["status"]["detail"], UNSERVED);
    normalize_sample_folders(&mut sample, &f.root, "/work/hire-app", &["project"]);
    sample
}
