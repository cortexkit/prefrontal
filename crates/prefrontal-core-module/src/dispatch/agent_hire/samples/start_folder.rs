use super::*;
use prefrontal_base::agent_registry_ops::ApprovedHire;

const FIRST: &str = "project";
const SECOND: &str = "z-project";

fn set_roots(f: &Fixture, roots: &[&str], rootless: bool) {
    let mut snapshot = f.store().agent_placement_snapshot().unwrap().unwrap();
    let project = snapshot
        .projects
        .iter_mut()
        .find(|p| p.project_id == PROJECT)
        .unwrap();
    project.rootless = rootless;
    project.roots = roots
        .iter()
        .map(|root| f.root.join(root).to_str().unwrap().into())
        .collect();
    f.store().replace_agent_placement(&snapshot).unwrap();
}

async fn app_hire(f: &Fixture, params: Value) -> Value {
    hire_cases::capture(
        f,
        &mut Samples::new(),
        "start-folder",
        &hire_cases::route("ck-desktop", true, false),
        params,
        RunnerReply::Accept,
    )
    .await
}

async fn setup(proposer_root: &str) -> (Fixture, RouteContext) {
    let f = Fixture::new();
    std::fs::create_dir(f.root.join(SECOND)).unwrap();
    set_roots(&f, &[proposer_root], false);
    let head = app_hire(
        &f,
        hire_cases::params("proposing-head", json!({"project_id":PROJECT})),
    )
    .await;
    set_roots(&f, &[FIRST, SECOND], false);
    let mut route = proposer_route(&f, &head);
    route.route_origin_path = f.root.join(FIRST);
    (f, route)
}

fn proposer_route(f: &Fixture, head: &Value) -> RouteContext {
    assert_eq!(head["state"], "started", "{head}");
    let binding = f
        .store()
        .runner_head_binding(head["agent_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    RouteContext {
        session: binding.native_session,
        route_origin_path: binding.project_root.into(),
        classified_project_id: Some(PROJECT.into()),
        provisional: false,
        ..hire_cases::route("opencode2", false, false)
    }
}

async fn propose(
    f: &Fixture,
    route: &RouteContext,
    folder: Option<&Path>,
) -> Result<Value, subc_protocol::ErrorBody> {
    let mut args = hire_cases::params("proposed-hire", hire_cases::hiree());
    args.as_object_mut().unwrap().remove("request_key");
    args["action"] = json!("propose");
    args["reason"] = json!(WHY);
    if let Some(folder) = folder {
        args["start_folder"] = json!(folder);
    }
    crate::runner_head_tool_runtime::hire_tool::execute(
        &f.handler.state().unwrap(),
        route,
        &args,
        AT,
    )
    .await
    .map(|reply| reply.structured.unwrap())
}

async fn approve(f: &Fixture, proposal: &Value) -> Value {
    let ask = proposal["requestID"].as_str().unwrap();
    f.store()
        .persist_answer_by(ask, "Approve", AT + 1, Some("person"))
        .unwrap();
    let authority = ApprovedHire::from_recorded_approval(f.store(), ask)
        .unwrap()
        .unwrap();
    let checks = f.checks("start-folder");
    let reply = prefrontal_base::agent_hire::run_approved(
        f.store(),
        f.relay.as_ref(),
        &checks,
        &authority,
        |request| sample_runner::finish(f.manager(), request, &checks, None, RunnerReply::Accept),
    )
    .await;
    json!(reply)
}

async fn assert_started(f: &Fixture, result: &Value, root: &Path) {
    assert_eq!(result["state"], "started", "{result}");
    let agent = result["agent_id"].as_str().unwrap();
    let binding = f.store().runner_head_binding(agent).unwrap().unwrap();
    assert_eq!(Path::new(&binding.project_root), root);
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            12,
            "ck-desktop",
            "start-folder-details",
        ))
        .await;
    let details = app_reads::capture(
        &mut module,
        desktop,
        &mut Samples::new(),
        "details",
        "agent.details",
        json!({"agentId":agent}),
    )
    .await;
    assert_eq!(
        details["result"]["project"]["working_root"],
        json!(root),
        "{details}"
    );
    assert_eq!(details["result"]["start_folder"], json!(root), "{details}");
    module.shutdown().await;
}

#[tokio::test]
async fn hire_proposal_ask_names_the_proposing_computer() {
    use prefrontal_base::head_directory::HeadDirectory;
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

    let (f, route) = setup(FIRST).await;
    let proposer = f.store().resolve_head(&route.session).unwrap();
    let computer_id = "0123456789abcdef0123456789abcdef";
    f.store()
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: proposer.agent_id,
            status: "held_here".into(),
            holder: Some(computer_id.into()),
            holder_box: Some(computer_id.into()),
            holder_name: Some("vm-scratch".into()),
            epoch: 1,
            observed_at_ms: AT,
        })
        .unwrap();

    let proposal = propose(&f, &route, None).await.unwrap();
    let card = &proposal["request"];
    assert!(
        card["context"].as_str().unwrap().contains("vm-scratch"),
        "{card}"
    );
}

#[tokio::test]
async fn hire_start_folder_uses_the_named_folder_instead_of_the_first_root() {
    let (f, route) = setup(FIRST).await;
    let folder = f.root.join(SECOND);
    let proposal = propose(&f, &route, Some(&folder.join("..").join(SECOND)))
        .await
        .unwrap();
    assert_started(&f, &approve(&f, &proposal).await, &folder).await;
    assert!(proposal["request"]["context"]
        .as_str()
        .unwrap()
        .contains(folder.to_str().unwrap()));
    let key = format!("hire-ask:{}", proposal["requestID"].as_str().unwrap());
    let saved = f.store().hire_request(&key).unwrap().unwrap();
    assert_eq!(saved.params["start_folder"], json!(folder));
}

#[tokio::test]
async fn hire_start_folder_defaults_to_the_proposing_heads_working_root() {
    let (f, route) = setup(SECOND).await;
    let proposal = propose(&f, &route, None).await.unwrap();
    assert_started(&f, &approve(&f, &proposal).await, &f.root.join(SECOND)).await;
}

#[tokio::test]
async fn hire_start_folder_omits_the_rootless_proposers_private_folder() {
    let f = Fixture::new();
    set_roots(&f, &[], true);
    let head = app_hire(
        &f,
        hire_cases::params("proposing-head", json!({"project_id":PROJECT})),
    )
    .await;
    let route = proposer_route(&f, &head);
    let proposal = propose(&f, &route, None).await.unwrap();
    let result = approve(&f, &proposal).await;
    assert_eq!(result["state"], "started", "{result}");
    let key = format!("hire-ask:{}", proposal["requestID"].as_str().unwrap());
    let saved = f.store().hire_request(&key).unwrap().unwrap();
    assert!(saved.params.get("start_folder").is_none());
    assert_eq!(saved.launch.unwrap().bound_folder, "");
}

#[tokio::test]
async fn hire_start_folder_app_accepts_a_project_root() {
    let (f, _) = setup(FIRST).await;
    let folder = f.root.join(SECOND);
    let mut params = hire_cases::params("app-hire", hire_cases::hiree());
    params["start_folder"] = json!(folder);
    assert_started(&f, &app_hire(&f, params).await, &folder).await;
    let default = app_hire(&f, hire_cases::params("app-default", hire_cases::hiree())).await;
    assert_started(&f, &default, &f.root.join(FIRST)).await;
}

#[tokio::test]
async fn hire_start_folder_app_edit_without_the_field_keeps_the_cards_folder() {
    let (f, route) = setup(SECOND).await;
    let proposal = propose(&f, &route, None).await.unwrap();
    let mut params = hire_cases::params("app-edit-hire", hire_cases::hiree());
    params["proposal"] = proposal["requestID"].clone();
    assert_started(&f, &app_hire(&f, params).await, &f.root.join(SECOND)).await;
}

#[tokio::test]
async fn hire_start_folder_app_refuses_an_absolute_nonmember_with_its_path() {
    let (f, route) = setup(FIRST).await;
    let folder = f.root.join("checkout-on-another-computer");
    let err = propose(&f, &route, Some(&folder)).await.unwrap_err();
    assert_eq!(err.code, "invalid_start_folder");
    assert_eq!(
        err.message,
        prefrontal_core_store::hire_request::START_FOLDER_MESSAGE
    );
    capture_nonmember(&f, &mut Samples::new()).await;
}

async fn capture_nonmember(f: &Fixture, samples: &mut Samples) {
    let folder = f.root.join("checkout-on-another-computer");
    // The path need not be missing from the filesystem to be outside the project.
    std::fs::create_dir(&folder).unwrap();
    let mut params = hire_cases::params("app-nonlocal-folder", hire_cases::hiree());
    params["start_folder"] = json!(folder);
    let reply = hire_cases::capture(
        f,
        samples,
        "hire-nonlocal-start-folder",
        &hire_cases::route("ck-desktop", true, false),
        params,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(reply["state"], "refused", "{reply}");
    assert_eq!(reply["code"], "folder_not_on_this_computer", "{reply}");
    assert!(
        reply["detail"]
            .as_str()
            .unwrap()
            .contains(folder.to_str().unwrap()),
        "{reply}"
    );
}

#[tokio::test]
async fn hire_start_folder_app_refuses_a_project_without_local_folders() {
    let f = Fixture::new();
    capture_no_local_folders(&f, &mut Samples::new()).await;
    assert!(f.relay.create_calls.lock().unwrap().is_empty());
}

async fn capture_no_local_folders(f: &Fixture, samples: &mut Samples) {
    set_roots(f, &[], false);
    let params = hire_cases::params("app-no-local-folders", json!({"project_id":PROJECT}));
    let reply = hire_cases::capture(
        f,
        samples,
        "hire-project-without-local-folders",
        &hire_cases::route("ck-desktop", true, false),
        params,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(reply["state"], "refused", "{reply}");
    assert_eq!(reply["code"], "folder_not_on_this_computer", "{reply}");
    assert!(
        reply["detail"].as_str().unwrap().contains(PROJECT),
        "{reply}"
    );
}

pub(super) async fn collect_refusals(f: &Fixture, samples: &mut Samples) {
    capture_nonmember(f, samples).await;
    capture_no_local_folders(f, samples).await;
}

#[tokio::test]
async fn hire_start_folder_refuses_relative_paths_and_any_folder_in_a_rootless_project() {
    let (f, route) = setup(FIRST).await;
    for (roots, rootless, folder) in [
        (&[FIRST, SECOND][..], false, PathBuf::from(FIRST)),
        (&[][..], true, f.root.join(FIRST)),
    ] {
        set_roots(&f, roots, rootless);
        let err = propose(&f, &route, Some(&folder)).await.unwrap_err();
        assert_eq!(err.code, "invalid_start_folder");
        assert_eq!(
            err.message,
            prefrontal_core_store::hire_request::START_FOLDER_MESSAGE
        );
        let mut params = hire_cases::params("app-refused", hire_cases::hiree());
        params["start_folder"] = json!(folder);
        let reply = app_hire(&f, params).await;
        assert_eq!(reply["code"], "invalid_start_folder", "{reply}");
        assert_eq!(
            reply["detail"],
            prefrontal_core_store::hire_request::START_FOLDER_MESSAGE
        );
    }
}

#[tokio::test]
async fn hire_start_folder_removed_after_proposal_is_refused_without_starting() {
    let (f, route) = setup(SECOND).await;
    let proposal = propose(&f, &route, None).await.unwrap();
    set_roots(&f, &[FIRST], false);
    let result = approve(&f, &proposal).await;
    assert_eq!(result["state"], "refused", "{result}");
    assert_eq!(result["code"], "placement_root_changed");
    assert_eq!(
        result["detail"],
        prefrontal_core_store::hire_request::START_FOLDER_REMOVED_MESSAGE
    );
    assert_eq!(
        f.relay.create_calls.lock().unwrap().len(),
        1,
        "only the proposing head was created"
    );
}
