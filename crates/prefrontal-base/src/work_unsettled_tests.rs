use super::*;
use crate::worktree::TaskWorktree;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::{
    CreateWorkItemInput, MintGraphInput, MintSliceInput, RigorLevel, WorkItemDepType, WorkItemType,
};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use rusqlite::{params, Connection};
use std::path::{Path, PathBuf};

const GLOBAL_FLOW: &str = "flow-hygiene";
const AGENT_FLOW: &str = "flow-hygiene-agent";
const NOW: i64 = 10_000_000;

fn code_hash() -> String {
    "0".repeat(64)
}

struct Fixture {
    _dir: ScratchDir,
    store: AlfonsoCoreStore,
    conn: Connection,
}

fn fixture() -> Fixture {
    let dir = ScratchDir::new("work-unsettled");
    let path = dir.join("store.db");
    let store =
        open_migrated_for_tests(&dev_descriptor("work-unsettled", path.to_string_lossy())).unwrap();
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "PRAGMA foreign_keys=ON;
         INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('unsettled_local','local','local');
         INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('ag_owner','OWNER','owner','assistant',1,1);
         UPDATE agent SET residence_machine_id='unsettled_local',residence_harness='opencode',residence_address_json=json_object('server','srv_test','session','ses_owner','version',1),residence_epoch=1,residence_state='live';",
    )
    .unwrap();
    Fixture {
        _dir: dir,
        store,
        conn,
    }
}

fn request(flow: &str, cursor: Option<&str>) -> Value {
    let mut request =
        json!({"stamp": {"flow_id": flow, "flow_version": 1, "code_hash": code_hash()}});
    if let Some(cursor) = cursor {
        request["cursor"] = json!(cursor);
    }
    request
}

fn call(store: &AlfonsoCoreStore, request: Value) -> Result<Value, SinkError> {
    dispatch_with_authority(
        store,
        Some("reserved:basal"),
        request,
        NOW,
        FlowSinkAuthority::Basal {
            agent_id: None,
            code_hash: Some(&code_hash()),
            basal_owned_scope: true,
        },
    )
}

fn call_basal(store: &AlfonsoCoreStore, request: Value, agent_id: Option<&str>) -> Value {
    dispatch_with_authority(
        store,
        Some("reserved:basal"),
        request,
        NOW,
        FlowSinkAuthority::Basal {
            agent_id,
            code_hash: Some(&code_hash()),
            basal_owned_scope: true,
        },
    )
    .unwrap()
}

fn create_item(fixture: &Fixture, id: &str, title: &str, campaign_role: Option<&str>) {
    let mut input = CreateWorkItemInput::new(WorkItemType::Task, title);
    input.id = Some(id.into());
    input.created_at = Some(1);
    fixture.store.create_item(&input).unwrap();
    if let Some(role) = campaign_role {
        fixture
            .conn
            .execute(
                "UPDATE work_items SET campaign_id='ct_hygiene',campaign_revision=1,campaign_role=?2 WHERE id=?1",
                params![id, role],
            )
            .unwrap();
    }
}

/// Launch a worker for `item` from the owner's session, finish it, and record
/// its delivery declaration when `with_result` is set.
fn execute(
    fixture: &Fixture,
    item: &str,
    task: &str,
    worktree: Option<&TaskWorktree>,
    delivered_at: i64,
    with_result: bool,
) {
    execute_from_session(
        fixture,
        item,
        task,
        "ses_owner",
        worktree,
        delivered_at,
        with_result,
    );
}

fn execute_from_session(
    fixture: &Fixture,
    item: &str,
    task: &str,
    parent_session_id: &str,
    worktree: Option<&TaskWorktree>,
    delivered_at: i64,
    with_result: bool,
) {
    fixture
        .store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: task.into(),
                parent_session_id: Some(parent_session_id.into()),
                task_state: Some("completed".into()),
                status_snapshot: "completed".into(),
                worktree_json: worktree.map(|worktree| serde_json::to_string(worktree).unwrap()),
                ..Default::default()
            },
            item,
            1,
        )
        .unwrap();
    if with_result {
        assert!(fixture
            .store
            .record_terminal_delivery_result(
                task,
                "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\"}</alfonso_background_result>",
                "ses_worker",
                2,
            )
            .unwrap());
    }
    // Pin the terminal time so delivered_at_ms and cursors are byte-stable.
    fixture
        .conn
        .execute(
            "UPDATE manager_task SET completed_at=?2 WHERE background_task_id=?1",
            params![task, delivered_at],
        )
        .unwrap();
}

struct Repo {
    _dir: ScratchDir,
    root: PathBuf,
}

impl Repo {
    fn new() -> Self {
        let dir = ScratchDir::new("work-unsettled-repo");
        let root = dir.path().to_path_buf();
        let repo = Self { _dir: dir, root };
        repo.git(&["init", "-q", "-b", "main"]);
        repo.git(&["config", "user.name", "Test"]);
        repo.git(&["config", "user.email", "test@example.test"]);
        repo.git(&["config", "commit.gpgsign", "false"]);
        repo.git(&["commit", "-q", "--allow-empty", "-m", "base"]);
        repo
    }

    fn git(&self, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .current_dir(&self.root)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    }

    /// Commit one file on a new branch cut from main and return to main. The
    /// returned worktree records main's tip as the dispatch base.
    fn delivery(&self, branch: &str) -> TaskWorktree {
        let base = self.git(&["rev-parse", "HEAD"]);
        self.git(&["checkout", "-q", "-b", branch]);
        std::fs::write(self.root.join(format!("{branch}.txt")), "delivered\n").unwrap();
        self.git(&["add", "."]);
        self.git(&["commit", "-q", "-m", branch]);
        self.git(&["checkout", "-q", "main"]);
        worktree(&self.root, branch, base)
    }
}

fn worktree(root: &Path, branch: &str, base_sha: String) -> TaskWorktree {
    TaskWorktree {
        // The worker's checkout is gone, so delivery is read from the branch.
        path: root.join("reclaimed").to_string_lossy().into_owned(),
        branch: branch.into(),
        base_sha,
        repo_root: root.to_string_lossy().into_owned(),
        hydrated_paths: Vec::new(),
        hydration_errors: Vec::new(),
        launch_hydration_omissions: Vec::new(),
        hydration_pending: false,
        pending_create: false,
        project_id_hint: None,
        execution_binding: None,
        uncommitted_parent_entries: Vec::new(),
        build_output_removed: None,
        checkout_sha: None,
        git_admin_id: None,
    }
}

/// A merged campaign slice that the next slice still waits on, plus a done
/// dependent that no longer waits and an execution that never delivered.
fn merged_with_blocked_slice(repo: &Repo) -> Fixture {
    let fixture = fixture();
    let merged = repo.delivery("merged-slice");
    repo.git(&["merge", "-q", "--ff-only", "merged-slice"]);
    create_item(&fixture, "wi_merged_slice", "Merged slice", Some("s1"));
    create_item(&fixture, "wi_blocked_slice", "Blocked slice", Some("s2"));
    create_item(&fixture, "wi_done_slice", "Done slice", Some("s12"));
    for dependent in ["wi_blocked_slice", "wi_done_slice"] {
        fixture
            .store
            .add_dep("wi_merged_slice", dependent, WorkItemDepType::Blocks)
            .unwrap();
    }
    // Campaign items refuse direct status changes; finish the slice in storage.
    fixture
        .conn
        .execute(
            "UPDATE work_items SET status='done' WHERE id='wi_done_slice'",
            [],
        )
        .unwrap();
    execute(
        &fixture,
        "wi_merged_slice",
        "bg_merged_slice",
        Some(&merged),
        9_000_000,
        true,
    );
    create_item(
        &fixture,
        "wi_no_result",
        "Worker that never delivered",
        None,
    );
    execute(
        &fixture,
        "wi_no_result",
        "bg_no_result",
        None,
        9_100_000,
        false,
    );
    fixture
}

fn unmerged(repo: &Repo) -> Fixture {
    let fixture = fixture();
    let open = repo.delivery("open-follow-up");
    create_item(&fixture, "wi_open_follow_up", "Open follow-up", None);
    execute(
        &fixture,
        "wi_open_follow_up",
        "bg_open_follow_up",
        Some(&open),
        9_200_000,
        true,
    );
    fixture
}

/// One more delivered item than a page holds, without Git facts.
fn paged() -> Fixture {
    let fixture = fixture();
    for index in 0..=PAGE_CAP {
        let item = format!("wi_page_{index:03}");
        create_item(&fixture, &item, &format!("Paged item {index}"), None);
        execute(
            &fixture,
            &item,
            &format!("bg_page_{index:03}"),
            None,
            1_000 + index as i64,
            true,
        );
    }
    fixture
}

#[test]
fn merged_delivery_names_owner_ref_campaign_and_the_slice_still_waiting_on_it() {
    let repo = Repo::new();
    let fixture = merged_with_blocked_slice(&repo);
    let reply = call(&fixture.store, request(GLOBAL_FLOW, None)).unwrap();
    assert_eq!(
        reply,
        json!({"items": [{
            "agent_id": "ag_owner",
            "item_id": "wi_merged_slice",
            "title": "Merged slice",
            "delivery": "merged",
            "merged_ref": "main",
            "delivered_at_ms": 9_000_000,
            "campaign_id": "ct_hygiene",
            "blocks": [{"item_id": "wi_blocked_slice", "title": "Blocked slice"}],
            "unblocks": 1,
            "unblocks_aliases": ["s2"],
        }]}),
        "the done dependent and the undelivered execution are not listed"
    );
    assert!(
        reply["items"][0].get("merged_at_ms").is_none(),
        "core does not record first containment"
    );
}

#[test]
fn a_slice_that_is_on_its_campaigns_branch_is_merged() {
    let repo = Repo::new();
    let fixture = fixture();
    repo.git(&["branch", "campaign/split"]);
    let slice = repo.delivery("split-slice");
    repo.git(&["branch", "-f", "campaign/split", "split-slice"]);
    create_item(&fixture, "wi_split_slice", "Split slice", Some("s1"));
    fixture
        .conn
        .execute_batch(
            "INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_directory,prompt_json,
               resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,
               caller_project_id_provisional)
             VALUES('ct_hygiene','spec','primary','/repo','{}','{}','dispatch',1,1,'/repo','project_fixture',0);
             INSERT INTO campaign(campaign_id,phase,created_at,updated_at,integration_ref)
             VALUES('ct_hygiene','dispatch',1,1,'campaign/split');",
        )
        .unwrap();
    execute(
        &fixture,
        "wi_split_slice",
        "bg_split_slice",
        Some(&slice),
        9_000_000,
        true,
    );
    let reply = call(&fixture.store, request(GLOBAL_FLOW, None)).unwrap();
    assert_eq!(reply["items"][0]["delivery"], "merged");
    assert_eq!(reply["items"][0]["merged_ref"], "campaign/split");
}

#[test]
fn settling_unblocks_excludes_unrelated_blockers_and_bounds_aliases() {
    let fixture = fixture();
    create_item(&fixture, "wi_root", "Root", Some("s2"));
    create_item(&fixture, "wi_unrelated", "Unrelated root", Some("s1"));
    for (id, alias) in [
        ("wi_f3", "s3"),
        ("wi_g1", "s4"),
        ("wi_g2", "s5"),
        ("wi_g3", "s6"),
        ("wi_g4", "s7"),
        ("wi_held", "s8"),
    ] {
        create_item(&fixture, id, alias, Some(alias));
        fixture
            .store
            .add_dep("wi_root", id, WorkItemDepType::Blocks)
            .unwrap();
    }
    fixture
        .store
        .add_dep("wi_unrelated", "wi_held", WorkItemDepType::Blocks)
        .unwrap();
    execute(&fixture, "wi_root", "bg_root", None, 9_000_000, true);
    let reply = call(&fixture.store, request(GLOBAL_FLOW, None)).unwrap();
    assert_eq!(reply["items"][0]["unblocks"], 5);
    assert_eq!(
        reply["items"][0]["unblocks_aliases"],
        json!(["s3", "s4", "s5", "s6"])
    );
}

#[test]
fn settling_unblocks_counts_legacy_minted_slices_not_verifiers() {
    let fixture = fixture();
    let minted = fixture
        .store
        .mint_graph(&MintGraphInput {
            campaign_id: "ct_legacy".into(),
            revision: 1,
            rigor: RigorLevel::R2,
            epic_title: "Legacy campaign".into(),
            spec_document_ref: "spec.md".into(),
            slices: (1..=2)
                .map(|index| MintSliceInput {
                    title: format!("Slice {index}"),
                    acceptance_criteria: vec!["Tested".into()],
                    dependencies: if index == 2 { vec![1] } else { vec![] },
                    file_fence: vec![format!("src/{index}.rs")],
                    description: None,
                })
                .collect(),
        })
        .unwrap();
    let root = minted
        .item_ids
        .iter()
        .find(|id| id.ends_with(":s1"))
        .unwrap();
    execute(&fixture, root, "bg_legacy", None, 9_000_000, true);
    let reply = call(&fixture.store, request(GLOBAL_FLOW, None)).unwrap();
    assert_eq!(reply["items"][0]["unblocks"], 1);
    assert_eq!(reply["items"][0]["unblocks_aliases"], json!(["s2"]));
}

#[test]
fn unmerged_delivery_has_no_merged_ref_campaign_or_blocks() {
    let repo = Repo::new();
    let fixture = unmerged(&repo);
    let reply = call(&fixture.store, request(GLOBAL_FLOW, None)).unwrap();
    assert_eq!(
        reply,
        json!({"items": [{
            "agent_id": "ag_owner",
            "item_id": "wi_open_follow_up",
            "title": "Open follow-up",
            "delivery": "unmerged",
            "delivered_at_ms": 9_200_000,
            "blocks": [],
        }]})
    );
}

#[test]
fn linked_delivery_probes_leave_the_common_object_store_unchanged() {
    use crate::{git_policy::worker::WorkerGit, task_lifecycle::work_service::WorkService};

    let repo = Repo::new();
    std::fs::create_dir(repo.root.join("nested")).unwrap();
    std::fs::write(repo.root.join("nested/shared"), "base\n").unwrap();
    repo.git(&["add", "nested"]);
    repo.git(&["commit", "-qm", "base file"]);
    let mut delivery = worktree(&repo.root, "worker", repo.git(&["rev-parse", "HEAD"]));
    let linked = repo.root.join("linked");
    delivery.path = linked.to_str().unwrap().into();
    repo.git(&["worktree", "add", "-qb", "worker", &delivery.path]);
    std::fs::write(linked.join("nested/shared"), "worker\n").unwrap();
    repo.git(&["-C", &delivery.path, "commit", "-qam", "delivery"]);
    WorkerGit::from_task(&delivery, "bg_linked")
        .unwrap()
        .publish_seal()
        .unwrap();

    let fixture = fixture();
    create_item(&fixture, "wi_linked", "Linked delivery", None);
    execute(
        &fixture,
        "wi_linked",
        "bg_linked",
        Some(&delivery),
        7_000,
        true,
    );
    std::fs::write(repo.root.join("nested/main"), "integration\n").unwrap();
    repo.git(&["add", "nested/main"]);
    repo.git(&["commit", "-qm", "disjoint main change"]);

    let probe = |expected_delivery, expected_paths: &[&str]| {
        let before = repo.git(&["count-objects", "-v"]);
        let reply = call(&fixture.store, request(GLOBAL_FLOW, None)).unwrap();
        assert_eq!(reply["items"][0]["delivery"], expected_delivery);
        assert_eq!(
            repo.git(&["count-objects", "-v"]),
            before,
            "listing wrote to the common object store"
        );
        let paths =
            WorkService::campaign_integration_conflict_paths(&delivery.path, "main", "worker")
                .unwrap();
        assert_eq!(paths, expected_paths);
        assert_eq!(
            repo.git(&["count-objects", "-v"]),
            before,
            "conflict inspection wrote to the common object store"
        );
    };
    probe("unmerged", &[]);
    std::fs::write(repo.root.join("nested/shared"), "conflicting main\n").unwrap();
    repo.git(&["commit", "-qam", "conflicting main change"]);
    probe("unmerged", &["nested/shared"]);
    std::fs::write(repo.root.join("nested/shared"), "worker\n").unwrap();
    repo.git(&["commit", "-qam", "land delivery content without its commit"]);
    probe("merged", &[]);
}

#[test]
fn owner_whose_session_no_live_head_holds_is_reported_as_null() {
    let fixture = fixture();
    create_item(&fixture, "wi_orphan", "Orphaned delivery", None);
    execute(&fixture, "wi_orphan", "bg_orphan", None, 5_000, true);
    fixture
        .conn
        .execute("UPDATE agent SET residence_address_json=json_object('server','srv_test','session','ses_elsewhere','version',1)", [])
        .unwrap();
    let reply = call(&fixture.store, request(GLOBAL_FLOW, None)).unwrap();
    assert_eq!(reply["items"][0]["item_id"], "wi_orphan");
    assert!(reply["items"][0]["agent_id"].is_null(), "{reply}");
    assert_eq!(
        reply["items"][0]["delivery"], "unknown",
        "a delivery without Git facts is unknown, as in the waiting list"
    );
}

fn two_live_owners() -> Fixture {
    let fixture = fixture();
    fixture
        .conn
        .execute_batch(
            "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('ag_other','OTHER','other','assistant',1,1);
             UPDATE agent SET residence_machine_id='unsettled_local',residence_harness='opencode',residence_address_json=json_object('server','srv_test','session','ses_other','version',1),residence_epoch=1,residence_state='live' WHERE agent_id='ag_other';",
        )
        .unwrap();
    create_item(&fixture, "wi_owner", "Owner's delivery", None);
    execute(&fixture, "wi_owner", "bg_owner", None, 5_000, true);
    create_item(&fixture, "wi_other", "Other head's delivery", None);
    execute_from_session(
        &fixture,
        "wi_other",
        "bg_other",
        "ses_other",
        None,
        6_000,
        true,
    );
    fixture
}

#[test]
fn basal_agent_stamp_lists_only_its_own_deliveries() {
    let fixture = two_live_owners();
    let reads = fixture.store.unsettled_context_read_count();
    let reply = call_basal(&fixture.store, request(AGENT_FLOW, None), Some("ag_owner"));
    assert_eq!(
        reply["items"],
        json!([{
            "agent_id": "ag_owner",
            "item_id": "wi_owner",
            "title": "Owner's delivery",
            "delivery": "unknown",
            "delivered_at_ms": 5_000,
            "blocks": [],
        }])
    );
    assert_eq!(
        fixture.store.unsettled_context_read_count() - reads,
        1,
        "the other head's delivery never reaches the context reads"
    );
}

/// A live agent whose residence holds `session`; `live: false` ends it.
fn add_agent(fixture: &Fixture, agent: &str, name: &str, session: &str, live: bool) {
    fixture
        .conn
        .execute(
            "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
             VALUES(?1,?2,lower(?2),'assistant',1,1)",
            params![agent, name],
        )
        .unwrap();
    fixture
        .conn
        .execute(
            "UPDATE agent SET residence_machine_id='unsettled_local',residence_harness='opencode',
               residence_address_json=json_object('server','srv_test','session',?2,'version',1),
               residence_epoch=1,residence_state='live' WHERE agent_id=?1",
            params![agent, session],
        )
        .unwrap();
    if !live {
        fixture
            .conn
            .execute(
                "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=5 WHERE agent_id=?1",
                [agent],
            )
            .unwrap();
    }
}

#[test]
fn basal_agent_stamp_lists_what_the_global_reply_attributes_to_that_agent() {
    let fixture = two_live_owners();
    // Two live agents share a session, so neither owns its deliveries.
    add_agent(&fixture, "ag_twin", "TWIN", "ses_shared", true);
    add_agent(&fixture, "ag_twin_b", "TWINB", "ses_shared", true);
    // An ended agent beside a live one leaves the live one the owner.
    add_agent(&fixture, "ag_half", "HALF", "ses_half", true);
    add_agent(&fixture, "ag_half_gone", "HALFGONE", "ses_half", false);
    // An ended agent alone owns nothing.
    add_agent(&fixture, "ag_gone", "GONE", "ses_gone", false);
    for (index, session) in ["ses_shared", "ses_half", "ses_gone", "ses_elsewhere", ""]
        .into_iter()
        .enumerate()
    {
        let item = format!("wi_from_{index}");
        create_item(&fixture, &item, &format!("From session {index}"), None);
        execute_from_session(
            &fixture,
            &item,
            &format!("bg_from_{index}"),
            session,
            None,
            7_000 + index as i64,
            true,
        );
    }
    let global = call_basal(&fixture.store, request(GLOBAL_FLOW, None), None);
    let mut owners = global["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| (item["item_id"].as_str().unwrap(), item["agent_id"].as_str()))
        .collect::<Vec<_>>();
    owners.sort_unstable();
    assert_eq!(
        owners,
        [
            ("wi_from_0", None),
            ("wi_from_1", Some("ag_half")),
            ("wi_from_2", None),
            ("wi_from_3", None),
            ("wi_from_4", None),
            ("wi_other", Some("ag_other")),
            ("wi_owner", Some("ag_owner")),
        ]
    );
    for agent in [
        "ag_owner",
        "ag_other",
        "ag_twin",
        "ag_twin_b",
        "ag_half",
        "ag_half_gone",
        "ag_gone",
        "ag_unknown",
    ] {
        let expected = global["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| item["agent_id"] == agent)
            .cloned()
            .collect::<Vec<_>>();
        let stamped = call_basal(&fixture.store, request(AGENT_FLOW, None), Some(agent));
        assert_eq!(stamped, json!({"items": expected}), "{agent}");
    }
}

#[test]
fn basal_agent_stamp_pages_only_its_own_deliveries() {
    // Before the owner filter moved into the list query, this stamped call got
    // an empty first page with a cursor, and its one delivery on the second.
    let fixture = paged();
    let last_task = format!("bg_page_{PAGE_CAP:03}");
    fixture
        .conn
        .execute(
            "UPDATE manager_task SET parent_session_id='ses_elsewhere' WHERE background_task_id != ?1",
            [&last_task],
        )
        .unwrap();

    let reads = fixture.store.unsettled_context_read_count();
    let reply = call_basal(&fixture.store, request(AGENT_FLOW, None), Some("ag_owner"));
    let items = reply["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["item_id"], format!("wi_page_{PAGE_CAP:03}"));
    assert!(reply.get("next_cursor").is_none(), "{reply}");
    assert_eq!(fixture.store.unsettled_context_read_count() - reads, 1);
}

#[test]
fn basal_without_agent_stamp_lists_all_deliveries() {
    let fixture = two_live_owners();
    create_item(&fixture, "wi_orphan", "Orphaned delivery", None);
    execute_from_session(
        &fixture,
        "wi_orphan",
        "bg_orphan",
        "ses_elsewhere",
        None,
        7_000,
        true,
    );
    let reply = call_basal(&fixture.store, request(GLOBAL_FLOW, None), None);
    let mut owners = reply["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| (item["item_id"].as_str().unwrap(), item["agent_id"].as_str()))
        .collect::<Vec<_>>();
    owners.sort_unstable();
    assert_eq!(
        owners,
        [
            ("wi_orphan", None),
            ("wi_other", Some("ag_other")),
            ("wi_owner", Some("ag_owner")),
        ]
    );
}

#[test]
fn empty_list_has_no_items_and_no_cursor() {
    let fixture = fixture();
    assert_eq!(
        call(&fixture.store, request(GLOBAL_FLOW, None)).unwrap(),
        json!({"items": []})
    );
}

#[test]
fn pages_hold_at_most_the_cap_and_the_cursor_resumes_without_repeats() {
    let fixture = paged();
    let first = call(&fixture.store, request(GLOBAL_FLOW, None)).unwrap();
    let first_items = first["items"].as_array().unwrap();
    assert_eq!(first_items.len(), PAGE_CAP);
    let cursor = first["next_cursor"]
        .as_str()
        .expect("a full page continues");
    let second = call(&fixture.store, request(GLOBAL_FLOW, Some(cursor))).unwrap();
    assert!(second.get("next_cursor").is_none(), "{second}");
    let ids = first_items
        .iter()
        .chain(second["items"].as_array().unwrap())
        .map(|item| item["item_id"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    let expected = (0..=PAGE_CAP)
        .map(|index| format!("wi_page_{index:03}"))
        .collect::<Vec<_>>();
    assert_eq!(ids, expected);
}

#[test]
fn updated_declarations_do_not_change_board_pages_or_their_continuation() {
    let repo = Repo::new();
    let merged = repo.delivery("selected");
    repo.git(&["merge", "-q", "--ff-only", "selected"]);
    let fixture = paged();
    execute(
        &fixture,
        "wi_page_000",
        "bg_selected",
        Some(&merged),
        1_000,
        true,
    );
    fixture
        .conn
        .execute(
            "UPDATE work_items SET delivery_execution_id='bg_selected' WHERE id='wi_page_000'",
            [],
        )
        .unwrap();

    let pages = |owner| {
        let first = call_basal(&fixture.store, request(AGENT_FLOW, None), owner);
        let cursor = first["next_cursor"].as_str().unwrap();
        assert_eq!(cursor, "1199:bg_page_199");
        assert_eq!(first["items"].as_array().unwrap().len(), PAGE_CAP);
        assert_eq!(first["items"][0]["item_id"], "wi_page_000");
        assert_eq!(first["items"][0]["delivery"], "merged");
        assert_eq!(first["items"][0]["merged_ref"], "main");
        assert_eq!(first["items"][1]["delivery"], "unknown");
        let last = call_basal(&fixture.store, request(AGENT_FLOW, Some(cursor)), owner);
        assert_eq!(last["items"][0]["item_id"], "wi_page_200");
        assert!(last.get("next_cursor").is_none());
        serde_json::to_vec(&[first, last]).unwrap()
    };
    let before = pages(None);
    assert_eq!(pages(Some("ag_owner")), before);

    let notes = "recorded acceptance evidence ".repeat(900);
    let envelope = format!(
        "<alfonso_background_result>{}</alfonso_background_result>",
        json!({
            "status": "completed", "commit_sha": repo.git(&["rev-parse", "HEAD"]), "notes": &notes,
        })
    );
    assert!(fixture
        .store
        .record_terminal_delivery_result("bg_selected", &envelope, "ses_worker", 3)
        .unwrap());
    assert_eq!(pages(None), before);
    assert_eq!(pages(Some("ag_owner")), before);

    let detailed = fixture
        .store
        .list_unsettled_work_executions(None, None)
        .unwrap();
    let selected = detailed
        .into_iter()
        .find(|row| row.background_task_id == "bg_selected")
        .unwrap();
    let detail =
        crate::task_lifecycle::work_list::waiting_execution_rows(vec![selected], NOW, None)
            .unwrap()
            .rows
            .remove(0);
    assert_eq!(detail["deliveryRevision"], 2);
    assert_eq!(detail["acceptanceSummary"], notes);
}

async fn agent_stamped_vector() -> (Value, Value) {
    use crate::flow_approvals::fixture::ready_cache;
    use crate::flow_sinks::dispatch_live_with_revocations;
    use crate::projects_consumer::DisabledProjectsConsumer;
    use crate::status_line::StatusLineHolder;
    use std::sync::Arc;
    use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
    use subc_protocol::Principal;

    const AGENT: &str = "ag_owner";
    const INSTALL: &str = "install-flow-hygiene-agent";
    let mut request = request(AGENT_FLOW, None);
    request["stamp"]["agent_id"] = json!(AGENT);
    request["stamp"]["flow_install_id"] = json!(INSTALL);
    let scope = ScopeStamp::new(
        Principal::Reserved {
            module_id: "basal".into(),
        },
        "0123456789abcdef0123456789abcdef",
        1,
        ScopeKind::Head,
    )
    .with_attributes(
        ScopeAttributes::new()
            .with_flow_id(Some(AGENT_FLOW.into()))
            .with_flow_version(Some(1))
            .with_flow_install_id(Some(INSTALL.into()))
            .with_flow_code_hash(Some(code_hash()))
            .with_agent_id(Some(AGENT.into())),
    )
    .with_owner_authorized(true);
    let fixture = two_live_owners();
    let (revocations, _delivery) = ready_cache().await;
    let reply = dispatch_live_with_revocations(
        &Arc::new(fixture.store),
        &Arc::new(StatusLineHolder::with_line_cap(1)),
        &DisabledProjectsConsumer,
        Some("reserved:basal"),
        OP,
        request.clone(),
        NOW as u64,
        Some(revocations),
        Some(&scope),
    )
    .await
    .unwrap();
    (request, reply)
}

/// Byte-stable replies Basal builds against. Recapture with
/// `UPDATE_WORK_UNSETTLED_VECTORS=1`.
#[tokio::test]
async fn work_unsettled_vectors_match_live_replies() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/work-unsettled-v1");
    let update = std::env::var_os("UPDATE_WORK_UNSETTLED_VECTORS").is_some();
    let repo = Repo::new();
    let global = request(GLOBAL_FLOW, None);
    let (agent_request, agent_reply) = agent_stamped_vector().await;
    let merged = call(&merged_with_blocked_slice(&repo).store, global.clone()).unwrap();
    let unmerged = call(&unmerged(&repo).store, global.clone()).unwrap();
    let empty = call(&fixture().store, global.clone()).unwrap();
    let paged = paged();
    let page_1 = call(&paged.store, global.clone()).unwrap();
    let page_2_request = request(GLOBAL_FLOW, page_1["next_cursor"].as_str());
    let page_2 = call(&paged.store, page_2_request.clone()).unwrap();
    let mut sums = String::new();
    for (file, value) in [
        ("request-global.json", &global),
        ("request-agent-stamped.json", &agent_request),
        ("reply-agent-stamped.json", &agent_reply),
        ("reply-merged-blocked.json", &merged),
        ("reply-unmerged.json", &unmerged),
        ("reply-empty.json", &empty),
        ("reply-page-1.json", &page_1),
        ("request-page-2.json", &page_2_request),
        ("reply-page-2.json", &page_2),
    ] {
        let captured = format!("{}\n", serde_json::to_string_pretty(value).unwrap());
        if update {
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join(file), &captured).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join(file)).unwrap_or_default(),
            captured,
            "{file}"
        );
        use sha2::{Digest, Sha256};
        sums.push_str(&format!(
            "{:x}  {file}\n",
            Sha256::digest(captured.as_bytes())
        ));
    }
    let path = root.join("SHA256SUMS");
    let pinned = std::fs::read_to_string(&path).unwrap();
    // Retain the old local-admission vectors for consumers of the published corpus.
    let (archived, current): (Vec<_>, Vec<_>) = pinned.lines().partition(|line| {
        line.split_whitespace().last().is_some_and(|file| {
            matches!(
                file,
                "request-non-global.json"
                    | "refusal-non-global.json"
                    | "request-unknown-stamp.json"
                    | "refusal-unknown-stamp.json"
            )
        })
    });
    if update {
        std::fs::write(path, format!("{sums}{}\n", archived.join("\n"))).unwrap();
    } else {
        assert_eq!(format!("{}\n", current.join("\n")), sums);
    }
}
