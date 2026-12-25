use crate::projects_consumer::scripted_registry::*;
use crate::projects_consumer::*;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;

#[tokio::test]
async fn best_effort_resolve_preserves_workspace_membership_for_policy_and_project_replies() {
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core_store::policy_domain::{
        PolicyScope, PolicyScopeKind, UpsertPolicyDomainRuleInput,
    };

    let dir = prefrontal_test_support::ScratchDir::new("resolve-workspace-policy");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "resolve-workspace-policy",
            dir.path().join("store.db").to_string_lossy(),
        ))
        .unwrap();
    let machine = store.ensure_local_machine_binding().unwrap();
    let agent = store
        .create_agent_row(&CreateAgentRow {
            name: "Workspace policy subject".into(),
            tag: "workspace-policy-subject".into(),
            role: AgentRole::Head,
            project_id: Some("pj-workspace-member".into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: machine.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: json!({"version": 1, "server": "local", "session": "ses_ws"})
                    .to_string(),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    store
        .upsert_policy_domain_rule(&UpsertPolicyDomainRuleInput {
            domain: "approval".into(),
            gate_id: "plexus.github_write".into(),
            scope: PolicyScope {
                kind: PolicyScopeKind::Workspace,
                id: Some("ws-authority".into()),
            },
            verdict: "allow".into(),
            authored_by: "test-user".into(),
            provenance_json: None,
            created_at_ms: 1,
        })
        .unwrap();
    let (consumer, registry, _) = scripted_consumer(
        ScriptedResolve::Answers(json!({
            "result": { "generation": 1, "incarnation": "fixture-process", "gone": false,"projectId": "pj-workspace-member", "via": "root", "workspaceId": "ws-authority"}
        })),
        Err("unused".into()),
    );
    let root = dir.path().to_str().unwrap();
    let request = json!({
        "domain": "approval", "gate_id": "plexus.github_write",
        "subject": {"agent_id": agent.agent_id}, "project_root": root,
    });
    let by_root = crate::policy_ops::dispatch(
        crate::policy_ops::OP_RESOLVE,
        request.clone(),
        &store,
        &consumer,
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        by_root["verdict"], "allow",
        "the root form must use the authority's workspace rule"
    );
    *registry.resolve.lock().unwrap() = ScriptedResolve::Answers(json!({"result": {
        "incarnation": "fixture-process",
        "workspaces": [{"workspaceId": "ws-authority", "name": "Workspace"}],
        "projects": [{"projectId": "pj-workspace-member", "name": "Member", "workspaceId": "ws-authority", "roots": [root], "implicit": false, "refKind": "git"}],
        "generation": 1,
    }}));
    let mut id_request = request;
    id_request.as_object_mut().unwrap().remove("project_root");
    id_request["project_id"] = json!("pj-workspace-member");
    let by_id = crate::policy_ops::dispatch(
        crate::policy_ops::OP_RESOLVE,
        id_request,
        &store,
        &consumer,
        false,
    )
    .await
    .unwrap();
    assert_eq!(by_root, by_id);
    *registry.resolve.lock().unwrap() = ScriptedResolve::Answers(json!({
        "result": { "generation": 1, "incarnation": "fixture-process", "gone": false,"projectId": "pj-workspace-member", "via": "root", "workspaceId": "ws-authority"}
    }));
    let reply = crate::project_resolve::resolve(&consumer, root)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(reply).unwrap()["workspace_id"],
        "ws-authority"
    );
}

/// `project.resolve` reads registration from the registry's provenance,
/// not from how the id is spelled: an implicit reply is unregistered
/// whatever its id looks like, and a worktree of a registered project,
/// which `via` files under implicit, stays registered.
#[tokio::test]
async fn project_resolve_reads_registration_from_the_reply_provenance() {
    let root = std::env::current_dir().unwrap();
    let (consumer, registry, _) = scripted_consumer(resolved_project(), Err("unused".into()));
    for (id, via, registered) in [
        ("pj-implicit2-6c9e7e1bb8a2d4f2", "implicit", false),
        ("pj-implicit1-6c9e7e1bb8a2d4f2", "implicit", false),
        ("pj-home", "worktree", true),
        ("pj-home", "root", true),
    ] {
        *registry.resolve.lock().unwrap() = resolve_reply(id, via, false);
        let reply = crate::project_resolve::resolve(&consumer, root.to_str().unwrap())
            .await
            .unwrap();
        assert_eq!(reply.registered, registered, "{id} via {via}");
        assert_eq!(reply.project_id.as_deref(), Some(id));
    }
}

/// Every refusal Entorhinal gives a worktree attachment reaches the
/// launch caller under its own code, and a code it does not use for that
/// does not.
#[test]
fn attachment_refusals_reach_the_launch_caller_under_their_own_code() {
    use crate::task_lifecycle::launch_admission::{manager_error, refusal};
    let failures: Value = serde_json::from_str(include_str!(
        "../../../prefrontal-core-module/tests/fixtures/entorhinal-goldens/attach-refusals.json"
    ))
    .unwrap();
    for code in failures
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .chain(ATTACHMENT_REFUSAL_CODES.iter().copied())
    {
        assert!(attachment_refusal_code(code), "{code}");
        let error = manager_error(refusal(
            code,
            "/fixture/home",
            "attachment refused",
            "approved",
        ));
        assert_eq!(error.code, code);
    }
    assert!(!attachment_refusal_code("storage_unavailable"));
    let error = manager_error(refusal(
        "storage_unavailable",
        "/fixture/home",
        "attachment refused",
        "approved",
    ));
    assert_eq!(error.code, "invalid_request");
}

#[tokio::test]
async fn identity_real_root_record_replies_keep_gated_launch_policy() {
    use crate::task_lifecycle::launch_admission::{admit, read_checkout_identity, tests::Fixture};
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../test-vectors/project-resolve-v1/resolve-root-records.json"
    ))
    .unwrap();
    for (index, case) in cases.iter().enumerate() {
        let fixture = Fixture::new();
        let query = if index == 4 {
            &fixture.second
        } else {
            &fixture.home
        };
        let mut reply = case["reply"].clone();
        // Wire replay above uses the exact captured bytes. Policy replay moves
        // paths and the checkout token to real Git fixtures so disk identity,
        // not the captured path spelling, decides admission.
        reply["result"]["canonicalRoot"] = json!(query);
        reply["result"]["matchedRoot"] = json!(query);
        reply["result"]["rootRecords"][0]["root"] = json!(query);
        let local_token = read_checkout_identity(query).unwrap().1;
        if index == 2 {
            reply["result"]["rootRecords"][0]["incarnation"]["value"] =
                json!(local_token.value.clone());
        }
        let mut replies = HashMap::new();
        if index == 4 {
            reply["result"]["sourceRoot"] = json!(fixture.home);
            let mut source = cases[0]["reply"].clone();
            source["result"]["canonicalRoot"] = json!(fixture.home);
            source["result"]["matchedRoot"] = json!(fixture.home);
            source["result"]["rootRecords"][0]["root"] = json!(fixture.home);
            replies.insert(fixture.home.clone(), source);
        }
        replies.insert(query.clone(), reply);
        let (consumer, _, _) = scripted_consumer(
            ScriptedResolve::AnswersByRoot(replies),
            Ok(RegistryCatalogAnswer::Registered),
        );
        let shared = SharedProjectsConsumer::new(Arc::new(consumer));
        let result = admit(&shared, query, None, true, false, None, true).await;
        if index == 2 {
            let admitted = result.expect("bound approved root admits").unwrap();
            assert!(admitted.gated);
            let binding = admitted.binding.unwrap();
            assert_eq!(binding.project_id, "pj-remotes-root");
            assert_eq!(binding.root, *query);
            assert_eq!(binding.incarnation, local_token);
            assert_eq!(
                binding.registration_epoch,
                "00000000000000000000000000000001"
            );
        } else {
            let error = result.expect_err("unapproved roots cannot satisfy the gate");
            assert!(error.contains("root_not_approved"), "case {index}: {error}");
            let identity = if index == 3 { "replaced" } else { "unbound" };
            assert!(error.contains(identity), "case {index}: {error}");
            // A retired containment child has no inherited binding. Its source
            // root is re-resolved and must satisfy approval independently.
            if index == 4 {
                assert!(error.contains(&fixture.home), "{error}");
            }
        }
    }
}
