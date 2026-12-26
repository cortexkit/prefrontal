use prefrontal_base::agent_hire::parse_placement;
use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};
use prefrontal_core_store::hire_request::{HirePlacement, HireReply, HireStep};
use serde_json::{json, Value};

use super::{hire_cases, Fixture, RunnerReply, Samples, AT, WORKSPACE};

const STARTED: &str = "hire-rootless-project-head";
const STARTED_HIREE: &str = "hire-rootless-project-hiree";
pub(super) const FAILED: &str = "hire-rootless-workspace-unavailable";
const STARTED_PROJECT: &str = "project-cove";
const FAILED_PROJECT: &str = "project-islet";
const FAILED_AGENT: &str = "agent_00000002";

pub(super) fn block_workspace(f: &Fixture, agent: &str) {
    let workspace = f.root.join("agents").join(agent).join("workspace");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::rename(
        &workspace,
        workspace.with_file_name("workspace-before-start"),
    )
    .unwrap();
    std::fs::write(&workspace, "not a directory").unwrap();
}

pub(super) async fn collect(samples: &mut Samples) {
    let f = Fixture::new();
    f.store()
        .replace_agent_placement(&PlacementSnapshot {
            watermark: "hire-app-rootless".into(),
            last_success_ms: AT,
            lag_ms: 0,
            projects: [STARTED_PROJECT, FAILED_PROJECT]
                .into_iter()
                .map(|project| Placement {
                    project_id: project.into(),
                    workspace_id: Some(WORKSPACE.into()),
                    roots: vec![],
                    rootless: true,
                })
                .collect(),
        })
        .unwrap();
    let desktop = hire_cases::route("ck-desktop", true, false);
    let blocked = hire_cases::params("rootless-blocked", json!({"project_id":FAILED_PROJECT}));

    let agents = f.root.join("agents");
    let failed = hire_cases::capture(
        &f,
        samples,
        FAILED,
        &desktop,
        blocked.clone(),
        RunnerReply::Accept,
    )
    .await;
    let failed: HireReply = serde_json::from_value(failed).unwrap();
    let HireReply::Failed {
        step: HireStep::D,
        code,
        detail: None,
        agent_id: Some(agent_id),
    } = &failed
    else {
        panic!("expected a failure after assigning the rootless agent: {failed:?}");
    };
    assert_eq!(agent_id, FAILED_AGENT);
    assert_eq!(code, "rootless_workspace_unavailable");
    assert!(failed.is_retryable());
    assert!(f.store().runner_head_binding(agent_id).unwrap().is_none());
    assert_eq!(
        f.store()
            .hire_request("rootless-blocked")
            .unwrap()
            .unwrap()
            .reply
            .as_ref(),
        Some(&failed)
    );

    let workspace = agents.join(agent_id).join("workspace");
    std::fs::remove_file(&workspace).unwrap();
    std::fs::rename(
        workspace.with_file_name("workspace-before-start"),
        &workspace,
    )
    .unwrap();
    let retried = hire_cases::capture(
        &f,
        &mut Samples::new(),
        FAILED,
        &desktop,
        blocked,
        RunnerReply::Accept,
    )
    .await;
    assert_eq!(
        serde_json::from_value::<HireReply>(retried).unwrap(),
        HireReply::Started {
            agent_id: agent_id.clone()
        }
    );
    assert_eq!(
        f.relay.create_calls.lock().unwrap()["hire:rootless-blocked"],
        1
    );

    let params = hire_cases::params("rootless-head", json!({"project_id":STARTED_PROJECT}));
    let started =
        hire_cases::capture(&f, samples, STARTED, &desktop, params, RunnerReply::Accept).await;
    let HireReply::Started { agent_id } = serde_json::from_value(started).unwrap() else {
        panic!("rootless hire did not start");
    };
    let workspace = agents.join(&agent_id).join("workspace");
    assert!(workspace.is_dir());
    let binding = f.store().runner_head_binding(&agent_id).unwrap().unwrap();
    assert_eq!(binding.project_root, workspace.to_str().unwrap());
    let hire = f.store().hire_request("rootless-head").unwrap().unwrap();
    assert_eq!(hire.launch.unwrap().bound_folder, "");

    let params = hire_cases::params(
        "rootless-hiree",
        json!({"project_id": STARTED_PROJECT, "hire": true}),
    );
    let started = hire_cases::capture(
        &f,
        samples,
        STARTED_HIREE,
        &desktop,
        params,
        RunnerReply::Accept,
    )
    .await;
    let HireReply::Started { agent_id } = serde_json::from_value(started).unwrap() else {
        panic!("rootless hiree did not start");
    };
    let hiree_workspace = agents.join(&agent_id).join("workspace");
    assert_ne!(hiree_workspace, workspace);
    assert!(hiree_workspace.is_dir());
    let binding = f.store().runner_head_binding(&agent_id).unwrap().unwrap();
    assert_eq!(binding.project_root, hiree_workspace.to_str().unwrap());
    let hire = f.store().hire_request("rootless-hiree").unwrap().unwrap();
    assert_eq!(hire.launch.unwrap().bound_folder, "");
}

#[test]
fn hire_app_samples_decode_rootless_hires() {
    let samples: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/hire-app-v1/samples.json"
    )))
    .unwrap();
    let decode = |case, placement| {
        let sample = &samples[case];
        assert_eq!(sample["request"]["method"], "agent.hire");
        let params = &sample["request"]["params"];
        assert_eq!(
            parse_placement(&params["placement"]),
            Some((placement, None))
        );
        assert!(params.get("project_root").is_none());
        serde_json::from_value::<HireReply>(sample["reply"]["result"].clone()).unwrap()
    };
    assert_eq!(
        decode(STARTED, HirePlacement::Head(STARTED_PROJECT.into())),
        HireReply::Started {
            agent_id: "agent_00000003".into()
        }
    );
    assert_eq!(
        decode(STARTED_HIREE, HirePlacement::Hiree(STARTED_PROJECT.into())),
        HireReply::Started {
            agent_id: "agent_00000004".into()
        }
    );
    assert_eq!(
        decode(FAILED, HirePlacement::Head(FAILED_PROJECT.into())),
        HireReply::failed(
            HireStep::D,
            "rootless_workspace_unavailable",
            Some(FAILED_AGENT.into())
        )
    );
}
