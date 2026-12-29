//! A hired Fonso (role `hiree`) and a C-level one (role `workspace_head`, which
//! belongs to a workspace and has no project) move between computers like the
//! head of a project.

use super::carried_content::{export, inbox};
use super::incoming::{receive, two_stores, Receiver};
use super::release::{release_request, BOX_A, BOX_B};
use super::*;
use crate::agent_identity_relay::{IdentityRelay, RelayFailure};
use crate::manager_runtime::{tests::runtime, ManagerRuntime};
use crate::projects_consumer::{
    EnumeratedProject, ProjectsConsumer, ProjectsEnumerateResult, ProjectsResolveResult,
    UnavailableCause,
};
use futures_util::future::BoxFuture;
use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};
use prefrontal_core_store::agent_move::MoveHome;

mod private_files;

const WORKSPACE: &str = "workspace-moving";
const HIRED: &str = "role='hiree',supervisor_agent_id='other'";

fn c_level() -> String {
    format!("role='workspace_head',project_id=NULL,workspace_id='{WORKSPACE}'")
}

fn identity(rig: &Rig, columns: &str) {
    rig.sql(&format!(
        "UPDATE agent_identity_replica_agent SET {columns} WHERE agent_id='head'"
    ));
}

fn stores_with(columns: &str) -> (Rig, Rig) {
    let (a, b) = two_stores();
    for rig in [&a, &b] {
        identity(rig, columns);
    }
    b.sql(&format!("UPDATE entorhinal_residence SET status='held_elsewhere',holder_box='{BOX_A}' WHERE agent_id='head'"));
    (a, b)
}

fn text(rig: &Rig, sql: &str) -> Option<String> {
    use rusqlite::OptionalExtension;
    rig.conn()
        .query_row(sql, [], |r| r.get(0))
        .optional()
        .unwrap()
        .flatten()
}

fn purpose(rig: &Rig) -> Option<String> {
    rig.store.agent_hire_metadata(AGENT).unwrap().purpose
}

/// The parts of the Fonso that have to be on the computer it lives on.
fn assert_lives_here(rig: &Rig, message: &str, purpose_text: Option<&str>) {
    assert!(rig.store.inbox_get(message).unwrap().is_some());
    assert_eq!(
        text(
            rig,
            "SELECT question FROM ask_requests WHERE request_id='head-ask' AND answered_at IS NULL"
        )
        .as_deref(),
        Some("Carried?")
    );
    assert!(text(
        rig,
        "SELECT group_concat(props) FROM board_block WHERE agent='head'"
    )
    .is_some_and(|board| board.contains("Ready for review")));
    assert_eq!(purpose(rig).as_deref(), purpose_text);
    assert_eq!(
        text(
            rig,
            "SELECT residence_state FROM agent_residence WHERE agent_id='head'"
        )
        .as_deref(),
        Some("live")
    );
}

async fn arrive(from: &Rig, to: &Rig, cut: &'static str, holder: &str) {
    let (_, door) = export(from, cut).await;
    let receiver = Receiver::new(to);
    for op in ["agent_data.import", "agent_data.activate"] {
        receive(to, &door, &receiver, op, cut).await.unwrap();
    }
    from.call(&door, "agent_data.release", &release_request(cut, holder))
        .await
        .unwrap();
}

#[tokio::test]
async fn hired_and_c_level_fonsos_move_to_another_computer_and_back() {
    let c_level = c_level();
    for (columns, home) in [
        (HIRED, MoveHome::Project("project-head")),
        (c_level.as_str(), MoveHome::Workspace(WORKSPACE)),
    ] {
        let (a, b) = stores_with(columns);
        // A purpose from before the Fonso left this computer the last time.
        b.sql("INSERT INTO agent_purpose(agent_id,purpose) VALUES('head','An old purpose')");
        a.store
            .set_agent_purpose(AGENT, Some("Review new issues"))
            .unwrap();
        let message = inbox(&a, "ordinary", "waiting message", json!({}));
        a.store
            .board_owner_post(
                &RoomIdentity::new("pi", "session"),
                &serde_json::from_value(json!({
                    "lane":"status", "kind":"status", "blockId":"status.main", "sendId":"status-1",
                    "props":{"text":"Ready for review"}, "now":10,
                }))
                .unwrap(),
            )
            .unwrap();

        arrive(&a, &b, CUT, BOX_B).await;
        let header = b.store.agent_move_header(CUT).unwrap().unwrap();
        assert_eq!(header.format, "prefrontal-agent/4");
        assert_eq!(header.home(), Some(home));
        assert_lives_here(&b, &message, Some("Review new issues"));
        assert!(a.store.inbox_get(&message).unwrap().is_none());
        // The supervisor that stayed still sees what the Fonso is for, but only
        // the computer it lives on can change that.
        assert_eq!(purpose(&a).as_deref(), Some("Review new issues"));
        assert!(a.store.set_agent_purpose(AGENT, Some("Lost")).is_err());
        b.store
            .set_agent_purpose(AGENT, Some("Answer support"))
            .unwrap();

        arrive(&b, &a, OTHER_CUT, BOX_A).await;
        assert_lives_here(&a, &message, Some("Answer support"));
        assert!(b.store.inbox_get(&message).unwrap().is_none());
        let row = a.store.get_agent_row(AGENT).unwrap().unwrap();
        assert!(row.role.is_fonso() && row.terminal.is_none());
        assert_eq!(
            a.store
                .agent_hire_metadata(AGENT)
                .unwrap()
                .supervisor_agent_id
                .as_deref(),
            (columns == HIRED).then_some("other")
        );
    }
}

#[tokio::test]
async fn a_cleared_purpose_stays_cleared_when_the_fonso_returns() {
    let (a, b) = stores_with("role='head'");
    a.store.set_agent_purpose(AGENT, Some("Lead")).unwrap();
    arrive(&a, &b, CUT, BOX_B).await;
    b.store.set_agent_purpose(AGENT, None).unwrap();

    arrive(&b, &a, OTHER_CUT, BOX_A).await;
    assert_eq!(purpose(&a), None);
}

/// An archive is refused when it's written in another format than the one this
/// module says it writes.
#[tokio::test]
async fn every_fonso_is_written_in_the_declared_format() {
    for (columns, purpose) in [
        ("role='head'", None),
        ("role='head'", Some("Lead")),
        (HIRED, None),
        (HIRED, Some("Lead")),
    ] {
        let rig = Rig::new();
        identity(&rig, "role='head'");
        rig.store.set_agent_purpose(AGENT, purpose).unwrap();
        identity(&rig, columns);
        let (header, _) = export(&rig, CUT).await;
        assert_eq!(
            header.format,
            prefrontal_core_store::agent_move::WRITE_FORMAT,
            "{columns} {purpose:?}"
        );
        let written = serde_json::to_value(&header).unwrap();
        assert_eq!(written["project_id"], "project-head");
        assert!(written.get("workspace_id").is_none());
    }
}

struct Workspaces(Value);

#[async_trait::async_trait]
impl IdentityRelay for Workspaces {
    async fn call(&self, op: &str, params: Value) -> Result<Value, RelayFailure> {
        assert_eq!(
            (op, params),
            ("enumerate", json!({"workspaceId": WORKSPACE}))
        );
        Ok(self.0.clone())
    }
}

/// What the module that keeps the projects answers on a computer.
struct Projects(Result<Vec<EnumeratedProject>, UnavailableCause>);

impl ProjectsConsumer for Projects {
    fn enumerate<'a>(&'a self) -> BoxFuture<'a, Result<ProjectsEnumerateResult, UnavailableCause>> {
        Box::pin(async move {
            self.0.clone().map(|projects| ProjectsEnumerateResult {
                workspaces: vec![],
                projects,
                generation: 1,
            })
        })
    }

    fn resolve<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Option<ProjectsResolveResult>> {
        Box::pin(async { None })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

fn computer_with(workspace_root: Option<&str>) -> Arc<ManagerRuntime> {
    let runtime = runtime();
    runtime.set_identity_relay(Arc::new(Workspaces(json!({"workspaces":[{
        "workspaceId":WORKSPACE, "root":workspace_root, "approval":{"state":"approved"},
    }]}))));
    runtime
        .shared_projects_consumer()
        .store(Arc::new(Projects(Ok(vec![]))));
    runtime
}

/// The running module on `rig`'s own store, with this answer about the projects.
fn module_on(
    rig: &Rig,
    projects: Result<Vec<EnumeratedProject>, UnavailableCause>,
) -> Arc<ManagerRuntime> {
    let runtime = Arc::new(ManagerRuntime::new_for_tests(
        rig.store.clone(),
        rig.dir.join("no-connection"),
        rig.dir.join("store.db"),
        rig.dir.to_path_buf(),
    ));
    runtime
        .shared_projects_consumer()
        .store(Arc::new(Projects(projects)));
    runtime
}

fn folderless_project(rootless: bool) -> EnumeratedProject {
    EnumeratedProject {
        project_id: "project-head".into(),
        name: "Head's project".into(),
        workspace_id: None,
        roots: vec![],
        rootless,
        root_records: None,
        implicit: false,
        ref_kind: "project".into(),
        device_fingerprint: None,
        last_route_activity_ms: None,
    }
}

fn store_placement(rig: &Rig, rootless: bool) {
    rig.store
        .replace_agent_placement(&PlacementSnapshot {
            watermark: "test".into(),
            last_success_ms: 1,
            lag_ms: 0,
            projects: vec![Placement {
                project_id: "project-head".into(),
                workspace_id: None,
                roots: vec![],
                rootless,
            }],
        })
        .unwrap();
}

/// A project that was registered without folders has a checkout nowhere, so the
/// arriving Fonso works in a private folder, as a hire there does.
#[tokio::test]
async fn a_fonso_of_a_project_without_folders_arrives_in_a_private_folder() {
    for restored in [false, true] {
        let (a, b) = stores_with("role='head'");
        let (_, door) = export(&a, CUT).await;
        let (to, cut) = if restored {
            super::archive::archived(&a);
            super::archive::release(&a, &door).await;
            door.restore(OTHER_CUT, Some(CUT));
            (&a, OTHER_CUT)
        } else {
            (&b, CUT)
        };
        store_placement(to, true);
        let mut receiver = Receiver::new(to);
        receiver.folders = Some(module_on(to, Ok(vec![folderless_project(true)])));
        receive(to, &door, &receiver, "agent_data.import", cut)
            .await
            .unwrap();
        to.sql("UPDATE entorhinal_residence SET status='held_here',epoch=43 WHERE agent_id='head'");
        receive(to, &door, &receiver, "agent_data.activate", cut)
            .await
            .unwrap();

        let private = to
            .store
            .module_data_dir()
            .unwrap()
            .unwrap()
            .join("agents")
            .join(AGENT)
            .join("workspace");
        assert!(private.is_dir());
        let binding = to.store.runner_head_binding(AGENT).unwrap().unwrap();
        assert_eq!(binding.project_root, private.to_str().unwrap());
    }
}

/// Only a confirmed answer that the project has no folders gives a private one.
#[tokio::test]
async fn a_missing_checkout_or_an_unanswered_lookup_gives_no_private_folder() {
    for (projects, code) in [
        (
            Ok(vec![folderless_project(false)]),
            RefusalCode::ParticipantFailed,
        ),
        (
            Err(UnavailableCause::ModuleTimeout),
            RefusalCode::Unavailable,
        ),
    ] {
        let (a, b) = stores_with("role='head'");
        let (_, door) = export(&a, CUT).await;
        // An older answer said otherwise; only the current one counts.
        store_placement(&b, true);
        let mut receiver = Receiver::new(&b);
        receiver.folders = Some(module_on(&b, projects));
        let refused = receive(&b, &door, &receiver, "agent_data.import", CUT)
            .await
            .unwrap_err();
        assert_eq!(refused.code, code);
        assert!(!b.dir.join("agents").exists());
        assert!(!b.store.agent_move_reserved(AGENT).unwrap());
    }
}

#[tokio::test]
async fn a_move_without_a_folder_at_the_destination_is_refused_before_anything_is_written() {
    let c_level = c_level();
    for (columns, missing) in [
        (
            c_level.as_str(),
            "This workspace has no root folder on this computer.",
        ),
        (
            HIRED,
            "No checkout of project project-head is registered on this computer.",
        ),
    ] {
        let (a, b) = stores_with(columns);
        let (_, door) = export(&a, CUT).await;
        let mut receiver = Receiver::new(&b);
        receiver.folders = Some(computer_with(None));
        let refused = receive(&b, &door, &receiver, "agent_data.import", CUT)
            .await
            .unwrap_err();
        assert_eq!(refused.code, RefusalCode::ParticipantFailed);
        assert!(refused.message.contains(missing), "{}", refused.message);
        assert!(!b.store.agent_move_reserved(AGENT).unwrap());
        assert!(b.store.runner_head_binding(AGENT).unwrap().is_none());

        // The Fonso goes on where it was.
        a.call(&door, "agent_data.abort", &request(CUT))
            .await
            .unwrap();
        assert!(a.store.runner_head_binding(AGENT).unwrap().is_some());
        assert!(!a
            .store
            .inbox_move_hold_active(&InboxTarget::Head(AGENT.into()))
            .unwrap());
    }
}

#[tokio::test]
async fn a_c_level_fonso_works_in_the_workspace_folder_of_its_new_computer() {
    let (a, b) = stores_with(&c_level());
    let (_, door) = export(&a, CUT).await;
    let folder = b.dir.join("workspace-root");
    std::fs::create_dir(&folder).unwrap();
    let folder = folder.to_str().unwrap();
    let mut receiver = Receiver::new(&b);
    receiver.folders = Some(computer_with(Some(folder)));
    for op in ["agent_data.import", "agent_data.activate"] {
        receive(&b, &door, &receiver, op, CUT).await.unwrap();
    }
    let binding = b.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(binding.project_root, folder);
}

#[tokio::test]
async fn an_agent_without_its_own_chat_never_moves() {
    let other_role = "role='assistant',project_id=NULL";
    let (a, b) = two_stores();
    // The destination knows it as something else than the Fonso that left.
    let (_, door) = export(&a, CUT).await;
    identity(&b, other_role);
    let refused = receive(&b, &door, &Receiver::new(&b), "agent_data.import", CUT)
        .await
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::ParticipantFailed);
    a.call(&door, "agent_data.abort", &request(CUT))
        .await
        .unwrap();

    identity(&a, other_role);
    let refused = a
        .call(&Door::default(), "agent_data.prepare", &request(OTHER_CUT))
        .await
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::NotExportable);
    assert!(
        refused.message.contains("isn't a Fonso"),
        "{}",
        refused.message
    );

    // A worker's task id names no agent at all.
    let worker = json!({"cutId":"33333333333333333333333333333333",
        "refs":[{"ref_kind":"agent","ref":"bg_0123456789abcdef"}]});
    let refused = a
        .call(&Door::default(), "agent_data.prepare", &worker)
        .await
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::NotExportable);
}

/// A stream that names no home, or two, is damaged; so is a workspace in a
/// format that has none.
#[test]
fn a_header_names_exactly_one_home() {
    let header = |format: &str, project: Option<&str>, workspace: Option<&str>| {
        let mut value = serde_json::to_value(*Rig::new().freeze()).unwrap();
        value["format"] = json!(format);
        value["project_id"] = json!(project);
        value["workspace_id"] = json!(workspace);
        serde_json::from_value::<prefrontal_core_store::agent_move::MoveHeader>(value)
            .unwrap()
            .home()
            .is_some()
    };
    assert!(header("prefrontal-agent/4", None, Some("w")));
    assert!(header("prefrontal-agent/4", Some("p"), None));
    assert!(!header("prefrontal-agent/4", Some("p"), Some("w")));
    assert!(!header("prefrontal-agent/4", None, None));
    assert!(!header("prefrontal-agent/3", None, Some("w")));
}
