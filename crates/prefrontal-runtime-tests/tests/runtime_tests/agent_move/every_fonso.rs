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
    ProjectsConsumer, ProjectsEnumerateResult, ProjectsResolveResult, UnavailableCause,
};
use futures_util::future::BoxFuture;
use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_store::agent_move::MoveHome;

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

/// Only what format 3 can't say makes a move need format 4, so an older
/// computer still receives every other Fonso.
#[tokio::test]
async fn a_move_is_written_in_the_lowest_format_that_says_everything() {
    for (columns, purpose, format) in [
        ("role='head'", None, "prefrontal-agent/3"),
        ("role='head'", Some("Lead"), "prefrontal-agent/4"),
        (HIRED, None, "prefrontal-agent/3"),
    ] {
        let rig = Rig::new();
        identity(&rig, "role='head'");
        rig.store.set_agent_purpose(AGENT, purpose).unwrap();
        identity(&rig, columns);
        let (header, _) = export(&rig, CUT).await;
        assert_eq!(header.format, format, "{columns} {purpose:?}");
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

/// A computer on which no project is registered.
struct NoProjects;

impl ProjectsConsumer for NoProjects {
    fn enumerate<'a>(&'a self) -> BoxFuture<'a, Result<ProjectsEnumerateResult, UnavailableCause>> {
        Box::pin(async {
            Ok(ProjectsEnumerateResult {
                workspaces: vec![],
                projects: vec![],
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
        .store(Arc::new(NoProjects));
    runtime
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
