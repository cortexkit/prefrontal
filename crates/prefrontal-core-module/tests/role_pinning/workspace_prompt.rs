//! Workspace system prompt served through `persona.material`: audience
//! filtering, absence without a rooted workspace, named refusals, and per-session
//! pinning of the file content.

use std::path::{Path, PathBuf};

use prefrontal_core_module::persona::ops::dispatch_with_project;
use prefrontal_core_module::persona::wire::{AuthenticatedActor, OP_MATERIAL};
use prefrontal_core_module::persona::workspace_prompt::{
    install_enumeration, observe_project_workspace_root, recent_refusals,
    WORKSPACE_PROMPT_MAX_BYTES,
};
use prefrontal_core_module::projects_consumer::{
    EnumeratedProject, EnumeratedWorkspace, ProjectsEnumerateResult,
};
use serde_json::{json, Value};

use super::{fixture_context, standard_role_persona_md, TestEnv, TEST_LOCK};

const SECTION_HEADING: &str = "# Workspace guidance";

struct HomeGuard(Option<std::ffi::OsString>);

impl HomeGuard {
    fn set(home: &Path) -> Self {
        let previous = std::env::var_os("HOME");
        std::fs::create_dir_all(home).unwrap();
        std::env::set_var("HOME", home);
        Self(previous)
    }
}

impl Drop for HomeGuard {
    fn drop(&mut self) {
        match self.0.take() {
            Some(previous) => std::env::set_var("HOME", previous),
            None => std::env::remove_var("HOME"),
        }
    }
}

fn unique(label: &str) -> String {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    format!(
        "{label}-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    )
}

fn write_workspace_prompt(root: &Path, text: &str) {
    let dir = root.join(".cortexkit");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("WORKSPACE.md"), text).unwrap();
}

fn workspace_file(audience: &str, body: &str) -> String {
    format!("---\naudience: [{audience}]\n---\n\n{body}\n")
}

fn head_context(project: &str) -> Value {
    json!({
        "agent": { "name": null, "agent_id": null, "project": project, "workspace": null, "role": "swe-head" },
        "model": { "provider": "openai", "id": "gpt-5.6-sol", "family": "gpt-5", "variant": "default" },
        "harness": { "id": "opencode", "capabilities": { "enqueue_native": false, "steer_native": false } },
        "tools": {},
        "mcp": {},
        "demand": { "iq": 100, "eq": 90 },
        "config": {
            "tools": { "mode": "work" },
            "board": { "enabled": false },
            "athena": { "enabled": false },
            "status_line": { "gh": false },
            "substrates": { "default": "opencode", "workloads": {} },
        },
        "env": { "os": "darwin", "timezone": "UTC", "locale": "en-US" },
    })
}

fn serve_head(env: &TestEnv, project: &str, session: &str, turn: &str) -> Value {
    let agent = format!("head-{project}");
    let store = env.store();
    let first = store.get_agent_row(&agent).unwrap().is_none();
    store
        .register_inbox_test_head(&agent, "opencode", session)
        .unwrap();
    if first {
        store
            .with_board_write_for_test(|db| {
                db.execute(
                    "UPDATE agent SET project_id=?1 WHERE agent_id=?2",
                    [project, &agent],
                )
            })
            .unwrap();
        prefrontal_core_module::persona_selection_test_support::seed_applied_head_persona(
            store, &agent,
        );
    }
    let mut context = head_context(project);
    context["agent"]["agent_id"] = json!(agent);
    context["agent"]["name"] = json!(store.get_agent_row(&agent).unwrap().unwrap().name);
    let response = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v1",
            "kind": "agent",
            "target": { "kind": "agent", "role": "swe-head", "agent_id": agent },
            "context": context,
            "correlation": { "session_id": session, "turn_id": turn },
        }),
        Some(AuthenticatedActor {
            session_id: session.to_string(),
            person: false,
        }),
        env.store(),
        None,
        None,
    );
    assert!(
        response.get("error").is_none(),
        "head material refused: {response}"
    );
    response
}

fn serve_mason(env: &TestEnv, project: &str, session: &str) -> Value {
    env.revisions
        .set("mason", &standard_role_persona_md("mason", "Mason body"));
    let mut context = fixture_context("mason");
    context["agent"]["project"] = json!(project);
    let response = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v1",
            "kind": "role",
            "target": "mason",
            "context": context,
            "correlation": { "session_id": session, "turn_id": "turn-1" },
        }),
        Some(env.operator_actor()),
        env.store(),
        Some(&env.project),
        None,
    );
    assert!(
        response.get("error").is_none(),
        "mason material refused: {response}"
    );
    response
}

/// Serve mason material the way a worker's own host does: the worker session
/// is the authenticated actor and the context makes no project claim, so the
/// project must come from the worker's task row.
fn serve_mason_as_worker(env: &TestEnv, worker_session: &str) -> Value {
    env.revisions
        .set("mason", &standard_role_persona_md("mason", "Mason body"));
    let mut context = fixture_context("mason");
    context["agent"]["project"] = Value::Null;
    let response = dispatch_with_project(
        OP_MATERIAL,
        json!({
            "context_version": "persona-context/v1",
            "kind": "role",
            "target": "mason",
            "context": context,
            "correlation": { "session_id": worker_session, "turn_id": "turn-1" },
        }),
        Some(AuthenticatedActor {
            session_id: worker_session.to_string(),
            person: false,
        }),
        env.store(),
        Some(&env.project),
        None,
    );
    assert!(
        response.get("error").is_none(),
        "worker mason material refused: {response}"
    );
    response
}

/// Record a running mason task bound to `worker_session`.
fn record_worker_task(
    env: &TestEnv,
    worker_session: &str,
    parent_session: Option<&str>,
    worktree_json: Option<Value>,
) {
    use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
    let task_id = unique("bg_mason");
    let task = env
        .store()
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.clone(),
                parent_session_id: parent_session.map(str::to_string),
                agent: Some("mason".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                worktree_json: worktree_json.map(|value| value.to_string()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    env.store()
        .set_task_session(&task_id, worker_session, task.row_version, 2)
        .unwrap();
}

fn bytes(response: &Value) -> &str {
    response["bytes_utf8"].as_str().unwrap()
}

fn rooted_project(env: &TestEnv, label: &str, file: Option<&str>) -> (String, PathBuf) {
    let project = unique(label);
    let root = env.project.parent().unwrap().join(unique("workspace"));
    std::fs::create_dir_all(&root).unwrap();
    if let Some(file) = file {
        write_workspace_prompt(&root, file);
    }
    observe_project_workspace_root(&project, Some(root.to_str().unwrap()));
    (project, root)
}

#[test]
fn workspace_prompt_reaches_only_the_audiences_it_names() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let env = TestEnv::new("workspace-audience");
    let _home = HomeGuard::set(&env.project.parent().unwrap().join("home"));

    let (head_only, _) = rooted_project(
        &env,
        "head-only",
        Some(&workspace_file("head", "HEAD-ONLY-RULE")),
    );
    let head = serve_head(&env, &head_only, &unique("head-session"), "turn-1");
    assert!(bytes(&head).contains(SECTION_HEADING), "{}", bytes(&head));
    assert!(bytes(&head).contains("HEAD-ONLY-RULE"));
    assert!(bytes(&head).ends_with("HEAD-ONLY-RULE\n</workspace-guidance>\n"));

    let mason = serve_mason(&env, &head_only, &unique("mason-session"));
    assert!(bytes(&mason).contains("Mason body"));
    assert!(
        !bytes(&mason).contains("HEAD-ONLY-RULE"),
        "a head-only workspace prompt reached a mason"
    );

    let (both, _) = rooted_project(
        &env,
        "head-and-mason",
        Some(&workspace_file("head, mason", "SHARED-RULE")),
    );
    let mason = serve_mason(&env, &both, &unique("mason-session"));
    assert!(bytes(&mason).contains("Mason body"));
    assert!(bytes(&mason).contains("SHARED-RULE"));
}

#[test]
fn no_rooted_workspace_means_no_workspace_section() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let env = TestEnv::new("workspace-absent");
    let _home = HomeGuard::set(&env.project.parent().unwrap().join("home"));

    // A rooted workspace with a valid file exists on disk, but the authority
    // says the workspace has no root: nothing is derived from member paths.
    let root = env.project.parent().unwrap().join("unrooted-workspace");
    write_workspace_prompt(&root, &workspace_file("head", "UNROOTED-RULE"));
    let rootless_member = unique("rootless-member");
    let no_workspace = unique("no-workspace");
    install_enumeration(&ProjectsEnumerateResult {
        workspaces: vec![EnumeratedWorkspace {
            workspace_id: "rootless".into(),
            name: "Rootless".into(),
            root: None,
        }],
        projects: vec![
            EnumeratedProject {
                rootless: false,
                project_id: rootless_member.clone(),
                name: "member".into(),
                workspace_id: Some("rootless".into()),
                roots: vec![root.join("member").to_string_lossy().into_owned()],
                root_records: None,
                implicit: false,
                ref_kind: "root".into(),
                device_fingerprint: None,
                last_route_activity_ms: None,
            },
            EnumeratedProject {
                rootless: false,
                project_id: no_workspace.clone(),
                name: "loner".into(),
                workspace_id: None,
                roots: vec![root.to_string_lossy().into_owned()],
                root_records: None,
                implicit: false,
                ref_kind: "root".into(),
                device_fingerprint: None,
                last_route_activity_ms: None,
            },
        ],
        generation: 1,
    });
    for project in [&rootless_member, &no_workspace] {
        let head = serve_head(&env, project, &unique("absent-session"), "turn-1");
        assert!(!bytes(&head).contains(SECTION_HEADING), "{project}");
        assert!(!bytes(&head).contains("UNROOTED-RULE"), "{project}");
    }

    // The same enumeration with a root set serves the file to that member.
    install_enumeration(&ProjectsEnumerateResult {
        workspaces: vec![EnumeratedWorkspace {
            workspace_id: "rootless".into(),
            name: "Rootless".into(),
            root: Some(root.to_string_lossy().into_owned()),
        }],
        projects: vec![EnumeratedProject {
            rootless: false,
            project_id: rootless_member.clone(),
            name: "member".into(),
            workspace_id: Some("rootless".into()),
            roots: vec![root.join("member").to_string_lossy().into_owned()],
            root_records: None,
            implicit: false,
            ref_kind: "root".into(),
            device_fingerprint: None,
            last_route_activity_ms: None,
        }],
        generation: 2,
    });
    let head = serve_head(&env, &rootless_member, &unique("rooted-session"), "turn-1");
    assert!(bytes(&head).contains("UNROOTED-RULE"));
}

#[test]
fn refused_workspace_prompts_are_named_and_leave_material_intact() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let env = TestEnv::new("workspace-refused");
    let _home = HomeGuard::set(&env.project.parent().unwrap().join("home"));

    let oversized = format!(
        "---\naudience: [head]\n---\n{}",
        "x".repeat(WORKSPACE_PROMPT_MAX_BYTES as usize)
    );
    for (label, file, code) in [
        (
            "oversized",
            oversized.as_str(),
            "workspace_prompt_too_large",
        ),
        (
            "no-front-matter",
            "# Rules\n\nREFUSED-RULE\n",
            "workspace_prompt_missing_front_matter",
        ),
        (
            "unknown-audience",
            "---\naudience: [head, reviewers]\n---\nREFUSED-RULE\n",
            "workspace_prompt_unknown_audience",
        ),
    ] {
        let (project, root) = rooted_project(&env, label, Some(file));
        let refused = serve_head(&env, &project, &unique("refused-session"), "turn-1");
        assert!(!bytes(&refused).contains(SECTION_HEADING), "{label}");
        let path = root.join(".cortexkit/WORKSPACE.md");
        assert!(
            recent_refusals()
                .iter()
                .any(|record| record.path == path && record.code == code),
            "{label}: no `{code}` refusal recorded for {}",
            path.display()
        );

        // The refused serve is the agent's ordinary material: identical to a
        // serve for the same project once the file is gone.
        std::fs::remove_file(&path).unwrap();
        let plain = serve_head(&env, &project, &unique("plain-session"), "turn-1");
        assert_eq!(bytes(&refused), bytes(&plain), "{label}");
        assert_eq!(refused["material_hash"], plain["material_hash"], "{label}");
    }
}

#[test]
fn a_session_first_served_before_the_authority_answers_stays_without_the_section() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let env = TestEnv::new("workspace-unknown");
    let _home = HomeGuard::set(&env.project.parent().unwrap().join("home"));

    // The authority has never answered for this project.
    let project = unique("not-yet-answered");
    let session = unique("early-session");
    let early = serve_head(&env, &project, &session, "turn-1");
    assert!(!bytes(&early).contains(SECTION_HEADING));

    // The authority answers: a rooted workspace with a valid prompt.
    let root = env.project.parent().unwrap().join(unique("workspace"));
    write_workspace_prompt(&root, &workspace_file("head", "LATE-RULE"));
    observe_project_workspace_root(&project, Some(root.to_str().unwrap()));

    let later = serve_head(&env, &project, &session, "turn-2");
    assert!(
        !bytes(&later).contains("LATE-RULE"),
        "the workspace section appeared mid-session"
    );
    assert_eq!(bytes(&later), bytes(&early));
    assert_eq!(later["material_hash"], early["material_hash"]);

    let fresh = serve_head(&env, &project, &unique("fresh-session"), "turn-1");
    assert!(bytes(&fresh).contains("LATE-RULE"));
}

#[test]
fn a_worker_mason_takes_its_workspace_from_its_task_project() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let env = TestEnv::new("workspace-worker-hint");
    let _home = HomeGuard::set(&env.project.parent().unwrap().join("home"));

    let (project, _) = rooted_project(
        &env,
        "worker-hint",
        Some(&workspace_file("mason", "WORKER-HINT-RULE")),
    );
    let worker_session = unique("worker-session");
    record_worker_task(
        &env,
        &worker_session,
        None,
        Some(json!({
            "path": env.project.parent().unwrap().join("worktree"),
            "repoRoot": env.project,
            "projectIdHint": project,
        })),
    );
    let mason = serve_mason_as_worker(&env, &worker_session);
    assert!(bytes(&mason).contains("Mason body"));
    assert!(
        bytes(&mason).contains("WORKER-HINT-RULE"),
        "the worker's task project did not reach its workspace prompt"
    );
}

#[test]
fn a_worker_mason_without_a_hint_takes_its_parent_agents_project() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let env = TestEnv::new("workspace-worker-parent");
    let _home = HomeGuard::set(&env.project.parent().unwrap().join("home"));

    let (project, _) = rooted_project(
        &env,
        "worker-parent",
        Some(&workspace_file("mason", "PARENT-AGENT-RULE")),
    );
    // The parent session is the live residence of a registered head in the
    // rooted project.
    let parent_session = unique("head-session");
    let connection = rusqlite::Connection::open(env.root.join("store.db")).unwrap();
    connection
        .execute(
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('test-machine','remote','never_paired')",
            [],
        )
        .unwrap();
    connection
        .execute(
            "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms) VALUES ('agent-parent','agent-parent','head','head',?1,'test-machine','pi',?2,1,'live',1,1)",
            rusqlite::params![project, json!({ "session": parent_session }).to_string()],
        )
        .unwrap();

    let worker_session = unique("worker-session");
    record_worker_task(&env, &worker_session, Some(&parent_session), None);
    let mason = serve_mason_as_worker(&env, &worker_session);
    assert!(bytes(&mason).contains("Mason body"));
    assert!(
        bytes(&mason).contains("PARENT-AGENT-RULE"),
        "the parent agent's project did not reach the worker's workspace prompt"
    );
}

#[test]
fn workspace_prompt_is_pinned_per_session_at_first_serve() {
    let _lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let env = TestEnv::new("workspace-pinning");
    let _home = HomeGuard::set(&env.project.parent().unwrap().join("home"));

    let (project, root) = rooted_project(
        &env,
        "pinned",
        Some(&workspace_file("head", "FIRST-EDITION")),
    );
    let session = unique("pinned-session");
    let first = serve_head(&env, &project, &session, "turn-1");
    assert!(bytes(&first).contains("FIRST-EDITION"));

    write_workspace_prompt(&root, &workspace_file("head", "SECOND-EDITION"));
    let second = serve_head(&env, &project, &session, "turn-2");
    assert_eq!(
        bytes(&second),
        bytes(&first),
        "an edit changed a live session's prompt"
    );
    assert_eq!(second["material_hash"], first["material_hash"]);

    let fresh = serve_head(&env, &project, &unique("fresh-session"), "turn-1");
    assert!(bytes(&fresh).contains("SECOND-EDITION"));
    assert!(!bytes(&fresh).contains("FIRST-EDITION"));
    assert_ne!(fresh["material_hash"], first["material_hash"]);
}
