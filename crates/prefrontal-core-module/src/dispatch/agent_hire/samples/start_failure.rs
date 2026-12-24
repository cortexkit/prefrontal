use prefrontal_core_store::hire_request::HireReply;

use super::catalog::{deferred_details_status, deferred_operator_hire, publish_persona};
use super::*;

const UNSERVED: &str = "A capability this Fonso's persona requires isn't served by any module on this computer, so its plan can't be built. The team-rules module offers it but doesn't answer right now. Try again in a minute.";
const LATE: &str = "The team-rules module didn't answer in time. Try again in a minute.";

/// The first Fonso of a project fails to start because of a module its persona
/// needs. The next hire into the project learns who holds the place.
pub(super) async fn collect(samples: &mut Samples) {
    let f = Fixture::new();
    let desktop = hire_cases::route("ck-desktop", true, false);
    let first = hire_cases::params("needs-team-rules", json!({"project_id":PROJECT}));
    let hire = async |samples: &mut Samples, name, params: &Value, runner| {
        hire_cases::capture(&f, samples, name, &desktop, params.clone(), runner).await
    };
    let failed = hire(
        samples,
        "hire-start-persona-capability-unserved",
        &first,
        RunnerReply::CapabilityUnserved,
    )
    .await;
    let agent = failed["agent_id"].as_str().unwrap();
    let expected = json!({"state":"failed","step":"d","code":"start_failed",
        "detail":UNSERVED,"agent_id":agent});
    assert_eq!(failed, expected);
    let stored = f.store().hire_request("needs-team-rules").unwrap().unwrap();
    assert_eq!(json!(stored.reply.unwrap()), expected);

    let refused = hire(
        samples,
        "hire-placement-taken-by-unfinished-hire",
        &hire_cases::params("second-head", json!({"project_id":PROJECT})),
        RunnerReply::Accept,
    )
    .await;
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
            format!("Couldn't start its chat. {UNSERVED}"),
        ),
        (
            RunnerReply::ProviderLate,
            "start_failed",
            Some(LATE),
            format!("Couldn't start its chat. {LATE}"),
        ),
        (
            RunnerReply::RefuseStart,
            "start_failed",
            None,
            "Couldn't start its chat. Try the hire again.".to_owned(),
        ),
    ] {
        now = sample_runner::resume_deferred(f.manager(), &checks, runner, &mut retries, now)
            .await
            .expect("the start is tried again");
        let mut expected = json!({"state":"failed","code":code,"text":text});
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
