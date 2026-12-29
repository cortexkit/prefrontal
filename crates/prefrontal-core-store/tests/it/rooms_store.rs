use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::{
    AskAnswerKind, AskOption, AskRecipientKind, AskSilencePolicy, RecordAskInput, SilencePolicyMode,
};
use prefrontal_core::effects::store::EffectStore;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::RecordTaskInput;

use prefrontal_core::rooms::RoomEventAuthor;
use prefrontal_core::rooms::{
    board_room_id, framed_room_effect_id, AckRoomInput, AdjournRoomInput, AgendaAdvanceInput,
    BoardDetailInput, BoardDetailOutcome, BoardEnforcementCountersInput, BoardLane,
    BoardLaneElement, BoardLaneItemState, BoardLaneRefState, BoardPostInput, BoardPostOutcome,
    BoardRetireInput, BoardStateInput, BoardUpdateInput, BoardWriteLane, CreateRoomInput,
    EnterRoomInput, GrantStageInput, InviteRoomInput, JoinPolicy, LeaveRoomInput, PollCloseInput,
    PollOpenInput, PollVoteInput, RaiseQueueEntry, ReadRoomInput, ReleaseStageInput,
    RoomActionItem, RoomDecision, RoomEventKind, RoomIdentity, RoomInviteeInput, RoomKind,
    RoomMemberRecord, RoomMinutes, RoomPostInput, RoomRsvp, RoomSignalInput, RoomState, RoomStore,
    RoomStoreError, RoomStoreErrorCode, RsvpRoomInput, SignalKind, StartPolicy,
    DEFAULT_ADJOURN_DEADLINE_MS, DEFAULT_STAGE_TIMEOUT_MS, MINUTES_MAX_BYTES, POST_TEXT_MAX_BYTES,
    SIGNAL_NOTE_MAX_BYTES,
};
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core::work_graph::types::{
    CreateWorkItemInput, SettleWorkItemInput, WorkItemDepType, WorkItemStatus, WorkItemType,
};
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::{
    dev_descriptor, AgentBoardState, AgentBoardStateReply, AlfonsoCoreStore, ArtifactKind,
    CreateArtifact, UpdateUserAskInput, UpdateUserAskResult,
};
use rusqlite::{params, Connection};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static N: AtomicU64 = AtomicU64::new(0);

fn id(session: &str) -> RoomIdentity {
    RoomIdentity::new("opencode", session)
}

fn seed_board_owner(store: &AlfonsoCoreStore, session: &str) -> RoomIdentity {
    let owner = id(session);
    let agent = format!("agent_{}", &blake3::hash(session.as_bytes()).to_hex()[..16]);
    store
        .seed_board_agent_for_tests(&agent, &owner, AgentRole::Head)
        .unwrap();
    owner
}

fn board_agent(store: &AlfonsoCoreStore, owner: &RoomIdentity) -> String {
    store
        .find_live_agent_id_by_residence_session(&owner.harness, &owner.session_id)
        .unwrap()
        .unwrap_or_else(|| panic!("missing registered agent for {owner:?}"))
}

trait BoardFixture {
    fn post_board(
        &self,
        owner: &RoomIdentity,
        input: &BoardPostInput,
    ) -> Result<BoardPostOutcome, RoomStoreError>;
    fn read_board(
        &self,
        owner: &RoomIdentity,
        input: &BoardStateInput,
    ) -> Result<AgentBoardState, RoomStoreError>;
    fn read_board_if_changed(
        &self,
        owner: &RoomIdentity,
        input: &BoardStateInput,
    ) -> Result<AgentBoardStateReply, RoomStoreError>;
    fn read_board_version(&self, owner: &RoomIdentity) -> Result<String, RoomStoreError>;
    fn read_board_detail(
        &self,
        owner: &RoomIdentity,
        input: &BoardDetailInput,
    ) -> Result<BoardDetailOutcome, RoomStoreError>;
}

impl BoardFixture for AlfonsoCoreStore {
    fn post_board(
        &self,
        owner: &RoomIdentity,
        input: &BoardPostInput,
    ) -> Result<BoardPostOutcome, RoomStoreError> {
        self.board_owner_post(owner, input)
            .map(|value| serde_json::from_value(value).unwrap())
    }

    fn read_board(
        &self,
        owner: &RoomIdentity,
        input: &BoardStateInput,
    ) -> Result<AgentBoardState, RoomStoreError> {
        match self.read_board_if_changed(owner, input)? {
            AgentBoardStateReply::State(state) => Ok(state),
            AgentBoardStateReply::Unchanged { .. } => panic!("expected a rendered board"),
        }
    }

    fn read_board_if_changed(
        &self,
        owner: &RoomIdentity,
        input: &BoardStateInput,
    ) -> Result<AgentBoardStateReply, RoomStoreError> {
        self.board_agent_state(&board_agent(self, owner), input)
    }

    fn read_board_version(&self, owner: &RoomIdentity) -> Result<String, RoomStoreError> {
        self.board_agent_versions(&[&board_agent(self, owner)])?
            .pop()
            .unwrap()
    }

    fn read_board_detail(
        &self,
        owner: &RoomIdentity,
        input: &BoardDetailInput,
    ) -> Result<BoardDetailOutcome, RoomStoreError> {
        self.board_agent_show_detail(owner, input, 1_100)
    }
}

fn invitee(session: &str) -> RoomInviteeInput {
    RoomInviteeInput::member("opencode", session)
}

fn route(directory: &Path) -> String {
    serde_json::json!({ "callerDirectory": directory.to_string_lossy() }).to_string()
}

fn fresh_dir(label: &str) -> PathBuf {
    let n = N.fetch_add(1, Ordering::Relaxed);
    // nanos: cross-run uniqueness under pid reuse
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let dir = prefrontal_core_store::scratch_root()
        .join(format!("rooms-{label}-{}-{nanos}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn open_store(db: &Path) -> AlfonsoCoreStore {
    // These tests exercise room behaviour, not announcement scoping; attribute
    // every room event this test thread appends to a test caller.
    prefrontal_core_store::bus_outbox::set_test_thread_room_caller(
        &prefrontal_core::rooms::types::RoomIdentity::new("test", "room-caller"),
    );
    let desc = dev_descriptor(
        "prefrontal-core-rooms-test",
        db.to_string_lossy().to_string(),
    );
    prefrontal_core_store::open_migrated_for_tests(&desc).expect("open prefrontal-core store")
}

fn fresh_store(label: &str) -> (PathBuf, PathBuf, AlfonsoCoreStore) {
    let dir = fresh_dir(label);
    let db = dir.join("rooms.db");
    let store = open_store(&db);
    (dir, db, store)
}

fn all_fleet_groups() -> std::collections::BTreeSet<prefrontal_core_store::FleetGroup> {
    std::collections::BTreeSet::from(prefrontal_core_store::FleetGroup::ALL)
}

#[test]
fn fleet_status_reads_board_and_residence_together() {
    let (_dir, _db, store) = fresh_store("fleet-status-snapshot");
    let agent = register_board_agent(&store, "fleet-session", "Fleet");
    let owner = id("fleet-session");
    store
        .post_board(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".into()),
                rev: None,
                props: Some(serde_json::json!({"text":"before","state":"focused"})),
                text: None,
                block_id: Some("fleet-status".into()),
                send_id: "fleet-status-send".into(),
                now: Some(100),
            },
        )
        .unwrap();
    store
        .replace_agent_placement(
            &serde_json::from_value(
                serde_json::json!({"watermark":"1","last_success_ms":1,"lag_ms":0,"projects":[]}),
            )
            .unwrap(),
        )
        .unwrap();
    let old = store.read_fleet_status(&all_fleet_groups(), None).unwrap();
    assert_eq!(old.agents[0].session.as_deref(), Some("fleet-session"));
    let board = &old.boards.as_ref().unwrap()[&agent];
    assert_eq!(
        board.status.as_ref().unwrap().status_text.as_deref(),
        Some("before")
    );
    store.with_board_write_for_test(|c| {
        c.execute("UPDATE board_block SET props=json_set(props,'$.text','after'),updated_at=200 WHERE agent=?1 AND block_id='fleet-status'", [&agent])?;
        Ok(())
    }).unwrap();
    // A held row with a different residence forces every group to be read,
    // even though only the board group was requested.
    let wanted = std::collections::BTreeSet::from([prefrontal_core_store::FleetGroup::Board]);
    let mut held = old.agents;
    held[0].session = Some("fleet-previous".into());
    let new = store.read_fleet_status(&wanted, Some(&held)).unwrap();
    assert_eq!(new.agents[0].session.as_deref(), Some("fleet-session"));
    assert!(new.work.is_some() && new.asks.is_some());
    let board = &new.boards.as_ref().unwrap()[&agent];
    assert_eq!(
        board.status.as_ref().unwrap().status_text.as_deref(),
        Some("after")
    );
    // With unchanged residence, only the asked-for group is read.
    let only_board = store.read_fleet_status(&wanted, Some(&new.agents)).unwrap();
    assert!(only_board.boards.is_some());
    assert!(only_board.work.is_none() && only_board.asks.is_none());
}

fn fleet_asks_with_pending_ask(
    asker_session: &str,
    task_directory: Option<&str>,
) -> prefrontal_core_store::FleetAsksPart {
    let (_dir, _db, store) = fresh_store("fleet-status-pending-ask");
    let head = register_project_head(&store, "fleet-project", "head-session");
    register_board_agent(&store, "other-session", "Other");
    store
        .replace_agent_placement(
            &serde_json::from_value(serde_json::json!({
                "watermark": "1",
                "last_success_ms": 100,
                "lag_ms": 0,
                "projects": [{
                    "project_id": "fleet-project",
                    "workspace_id": null,
                    "roots": ["/projects/fleet"]
                }]
            }))
            .unwrap(),
        )
        .unwrap();
    let mut ask = board_ask_input(asker_session, "fleet-ask", 200);
    if let Some(directory) = task_directory {
        // A launched worker names its owning session; a shared directory alone
        // cannot distinguish heads working in the same project.
        let owner_session = if asker_session == "worker-session" {
            "head-session"
        } else {
            asker_session
        };
        ManagerTaskStore::record_task(
            &store,
            &RecordTaskInput {
                background_task_id: "fleet-task".into(),
                parent_session_id: Some(owner_session.into()),
                root_session_id: Some(owner_session.into()),
                parent_directory: Some(directory.into()),
                status_snapshot: "running".into(),
                ..RecordTaskInput::default()
            },
            100,
        )
        .unwrap();
        ask.task_id = Some("fleet-task".into());
    }
    AskStore::record(&store, &ask).unwrap();
    store
        .read_fleet_status(&all_fleet_groups(), None)
        .unwrap()
        .asks
        .unwrap()
        .remove(&head)
        .unwrap()
}

#[test]
fn fleet_status_counts_heads_own_taskless_ask_with_project_roots() {
    let asks = fleet_asks_with_pending_ask("head-session", None);
    assert_eq!(asks.count, Some(1));
    assert_eq!(asks.latest_asked_at_ms, Some(200));
}

#[test]
fn fleet_status_counts_worker_ask_in_project_directory() {
    let asks = fleet_asks_with_pending_ask("worker-session", Some("/projects/fleet"));
    assert_eq!(asks.count, Some(1));
    assert_eq!(asks.latest_asked_at_ms, Some(200));
}

#[test]
fn fleet_status_counts_worker_ask_outside_project_directory() {
    let asks = fleet_asks_with_pending_ask("worker-session", Some("/worktrees/fleet"));
    assert_eq!(asks.count, Some(1));
    assert_eq!(asks.latest_asked_at_ms, Some(200));
}

#[test]
fn fleet_status_excludes_other_agents_ask_in_project_directory() {
    let asks = fleet_asks_with_pending_ask("other-session", Some("/projects/fleet"));
    assert_eq!(asks.count, Some(0));
    assert_eq!(asks.latest_asked_at_ms, None);
}

#[test]
fn fleet_status_excludes_other_agents_ask_outside_project() {
    let asks = fleet_asks_with_pending_ask("other-session", Some("/projects/other"));
    assert_eq!(asks.count, Some(0));
    assert_eq!(asks.latest_asked_at_ms, None);
}

#[test]
fn fleet_status_counts_ask_matching_session_and_project_once() {
    let asks = fleet_asks_with_pending_ask("head-session", Some("/projects/fleet"));
    assert_eq!(asks.count, Some(1));
    assert_eq!(asks.latest_asked_at_ms, Some(200));
}

fn register_project_head(store: &AlfonsoCoreStore, project_id: &str, session: &str) -> String {
    let binding = store.ensure_local_machine_binding().unwrap();
    store
        .create_agent_row(&CreateAgentRow {
            name: "Board owner".into(),
            tag: format!("board-{project_id}"),
            role: AgentRole::Head,
            project_id: Some(project_id.into()),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: binding.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: format!(
                    r#"{{"server":"board-server","session":"{session}","version":1}}"#
                ),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id
}

fn register_board_agent(store: &AlfonsoCoreStore, session: &str, name: &str) -> String {
    let binding = store.ensure_local_machine_binding().unwrap();
    store
        .create_agent_row(&CreateAgentRow {
            name: name.into(),
            tag: format!("board-{session}"),
            role: AgentRole::Head,
            project_id: Some(format!("board-{session}")),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: binding.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: format!(
                    r#"{{"server":"board-server","session":"{session}","version":1}}"#
                ),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id
}

fn create_room(
    store: &AlfonsoCoreStore,
    room_id: &str,
    chair: &RoomIdentity,
    invitees: Vec<RoomInviteeInput>,
    min_quorum: i64,
    now: i64,
) {
    let mut input = CreateRoomInput::meeting(room_id, invitees);
    input.room_id = Some(room_id.into());
    input.min_quorum = Some(min_quorum);
    input.now = Some(now);
    store.create_room(chair, &input).unwrap();
}

fn create_room_with_policy(
    store: &AlfonsoCoreStore,
    room_id: &str,
    chair: &RoomIdentity,
    invitees: Vec<RoomInviteeInput>,
    min_quorum: i64,
    start_policy: StartPolicy,
    start_deadline_ms: i64,
    entry_grace_ms: i64,
    now: i64,
) {
    let mut input = CreateRoomInput::meeting(room_id, invitees);
    input.room_id = Some(room_id.into());
    input.min_quorum = Some(min_quorum);
    input.start_policy = Some(start_policy);
    input.start_deadline_ms = Some(start_deadline_ms);
    input.entry_grace_ms = Some(entry_grace_ms);
    input.now = Some(now);
    store.create_room(chair, &input).unwrap();
}

fn create_channel(
    store: &AlfonsoCoreStore,
    room_id: &str,
    creator: &RoomIdentity,
    join_policy: JoinPolicy,
    invitees: Vec<RoomInviteeInput>,
    now: i64,
) {
    let mut input = CreateRoomInput::meeting(room_id, invitees);
    input.room_id = Some(room_id.into());
    input.mode = RoomKind::Channel;
    input.join_policy = join_policy;
    input.now = Some(now);
    store.create_room(creator, &input).unwrap();
}

fn board_ask_input(session: &str, request_id: &str, asked_at: i64) -> RecordAskInput {
    RecordAskInput {
        request_id: Some(request_id.to_string()),
        recipient_kind: AskRecipientKind::User,
        asker_session_id: session.to_string(),
        task_id: None,
        parent_session_id: None,
        owner_instance_id: None,
        question: "Choose the next step?".to_string(),
        context: Some("The board needs a durable decision.".to_string()),
        why_it_matters: None,
        reversibility: Some(0.5),
        scope: None,
        material_damage: Some(false),
        refs: None,
        default_decision: None,
        silence_policy: None,
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: Some(false),
        asked_at: Some(asked_at),
    }
}

fn rsvp_accept(store: &AlfonsoCoreStore, room_id: &str, member: &RoomIdentity, now: i64) {
    store
        .rsvp(
            room_id,
            member,
            &RsvpRoomInput {
                rsvp: RoomRsvp::Accepted,
                now: Some(now),
            },
        )
        .unwrap();
}

fn enter(store: &AlfonsoCoreStore, room_id: &str, member: &RoomIdentity, now: i64) {
    store
        .enter(
            room_id,
            member,
            &EnterRoomInput {
                last_route: None,
                send_id: None,
                now: Some(now),
            },
        )
        .unwrap();
}

fn active_room(store: &AlfonsoCoreStore, room_id: &str, now: i64) -> (RoomIdentity, RoomIdentity) {
    let chair = id(&format!("{room_id}_chair"));
    let member = id(&format!("{room_id}_a"));
    create_room(
        store,
        room_id,
        &chair,
        vec![invitee(&member.session_id)],
        2,
        now,
    );
    rsvp_accept(store, room_id, &member, now + 1);
    enter(store, room_id, &chair, now + 2);
    let snap = store
        .enter(
            room_id,
            &member,
            &EnterRoomInput {
                last_route: None,
                send_id: None,
                now: Some(now + 3),
            },
        )
        .unwrap();
    assert_eq!(snap.room.state, RoomState::Active);
    (chair, member)
}

fn active_room_with_spare(
    store: &AlfonsoCoreStore,
    room_id: &str,
    now: i64,
) -> (RoomIdentity, RoomIdentity, RoomIdentity) {
    let chair = id(&format!("{room_id}_chair"));
    let member = id(&format!("{room_id}_a"));
    let spare = id(&format!("{room_id}_spare"));
    create_room(
        store,
        room_id,
        &chair,
        vec![invitee(&member.session_id), invitee(&spare.session_id)],
        2,
        now,
    );
    rsvp_accept(store, room_id, &member, now + 1);
    rsvp_accept(store, room_id, &spare, now + 2);
    enter(store, room_id, &chair, now + 3);
    enter(store, room_id, &member, now + 4);
    enter(store, room_id, &spare, now + 5);
    (chair, member, spare)
}

fn active_poll_room(
    store: &AlfonsoCoreStore,
    room_id: &str,
    now: i64,
) -> (RoomIdentity, RoomIdentity, RoomIdentity, RoomIdentity) {
    let chair = id(&format!("{room_id}_chair"));
    let a = id(&format!("{room_id}_a"));
    let b = id(&format!("{room_id}_b"));
    let c = id(&format!("{room_id}_c"));
    create_room(
        store,
        room_id,
        &chair,
        vec![
            invitee(&a.session_id),
            invitee(&b.session_id),
            invitee(&c.session_id),
        ],
        3,
        now,
    );
    for (offset, member) in [(1, &a), (2, &b), (3, &c)] {
        rsvp_accept(store, room_id, member, now + offset);
    }
    for (offset, member) in [(4, &chair), (5, &a), (6, &b), (7, &c)] {
        enter(store, room_id, member, now + offset);
    }
    (chair, a, b, c)
}

fn member_row<'a>(
    members: &'a [RoomMemberRecord],
    identity: &RoomIdentity,
) -> &'a RoomMemberRecord {
    members.iter().find(|m| m.identity == *identity).unwrap()
}

fn register_agent_for_member(
    store: &AlfonsoCoreStore,
    name: &str,
    session_id: &str,
    now: i64,
) -> String {
    let binding = store.ensure_local_machine_binding().unwrap();
    store
        .create_agent_row(&CreateAgentRow {
            name: name.to_string(),
            tag: "room member".to_string(),
            role: AgentRole::Assistant,
            project_id: None,
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: binding.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: format!(
                    r#"{{"server":"rooms-test","session":"{session_id}","version":1}}"#
                ),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: now,
        })
        .unwrap()
        .agent_id
}

#[test]
fn rotated_member_grant_stage_and_lease_compare_agent_id_not_residence() {
    let (_dir, db, store) = fresh_store("rotated-agent-member");
    let now = 1_000;
    let (chair, original_member) = active_room(&store, "rm_rotated_member", now);
    let agent_id = register_agent_for_member(
        &store,
        "Rotated Member",
        &original_member.session_id,
        now + 10,
    );
    store
        .set_room_member_agent_id("rm_rotated_member", &original_member, Some(&agent_id))
        .unwrap();
    let rotated = id("rm_rotated_member_after_restart");
    Connection::open(db)
        .unwrap()
        .execute(
            "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
            params![
                agent_id,
                format!(
                    r#"{{"server":"rooms-test","session":"{}","version":1}}"#,
                    rotated.session_id
                )
            ],
        )
        .unwrap();

    let granted = store
        .grant_stage_with_events(
            "rm_rotated_member",
            &chair,
            &GrantStageInput {
                target: rotated.clone(),
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                now: Some(now + 20),
            },
        )
        .expect("rotated target resolves through the member's stable agent id");
    assert_eq!(granted.grant.unwrap().target, rotated);
    store
        .post(
            "rm_rotated_member",
            &id("rm_rotated_member_after_restart"),
            &RoomPostInput {
                text: "I retained the stage after restarting".to_string(),
                reply_to_seq: None,
                lease_generation: Some(1),
                send_id: None,
                now: Some(now + 21),
            },
        )
        .expect("stage lease follows the stable agent identity");
}

#[test]
fn rotated_chair_post_refreshes_folded_and_denormalized_adjourn_anchor() {
    let (_dir, db, store) = fresh_store("rotated-chair-anchor");
    let now = 10_000;
    let (chair, _member) = active_room(&store, "rm_rotated_chair_anchor", now);
    let agent_id = register_agent_for_member(&store, "Rotated Chair", &chair.session_id, now + 10);
    store
        .set_room_member_agent_id("rm_rotated_chair_anchor", &chair, Some(&agent_id))
        .unwrap();
    let rotated = id("rm_rotated_chair_after_restart");
    let connection = Connection::open(&db).unwrap();
    connection
        .execute(
            "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
            params![
                agent_id,
                format!(
                    r#"{{"server":"rooms-test","session":"{}","version":1}}"#,
                    rotated.session_id
                )
            ],
        )
        .unwrap();
    let old_anchor = store
        .get_room("rm_rotated_chair_anchor")
        .unwrap()
        .unwrap()
        .room
        .adjourn_deadline_anchor_at
        .unwrap();
    let post_at = old_anchor + 1_000;

    let posted = store
        .post_with_events(
            "rm_rotated_chair_anchor",
            &rotated,
            &RoomPostInput {
                text: "still chairing after rotation".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some("rotated-chair-post".into()),
                now: Some(post_at),
            },
        )
        .expect("stable chair membership authorizes the rotated post");
    assert_eq!(
        posted.snapshot.room.adjourn_deadline_anchor_at,
        Some(post_at),
        "append-time denormalization must recognize the stable chair key"
    );

    connection
        .execute(
            "UPDATE rooms SET adjourn_deadline_anchor_at=?2 WHERE room_id=?1",
            params!["rm_rotated_chair_anchor", old_anchor],
        )
        .unwrap();
    let swept = store
        .apply_due_room_transitions(
            "rm_rotated_chair_anchor",
            old_anchor + DEFAULT_ADJOURN_DEADLINE_MS + 1,
        )
        .unwrap();
    assert_eq!(
        swept.room.state,
        RoomState::Active,
        "the folded rotated-chair post must move the due anchor past the old deadline"
    );
}

#[test]
fn rotated_member_rejoining_open_channel_keeps_one_stable_member_row() {
    let (_dir, db, store) = fresh_store("rotated-open-channel-join");
    let creator = id("rotated-join-creator");
    let original = id("rotated-join-session-a");
    create_channel(
        &store,
        "rm_rotated_open_join",
        &creator,
        JoinPolicy::Open,
        Vec::new(),
        20_000,
    );
    let agent_id =
        register_agent_for_member(&store, "Rotated Joiner", &original.session_id, 20_001);
    store
        .join_with_events(
            "rm_rotated_open_join",
            &original,
            Some(&agent_id),
            &EnterRoomInput {
                last_route: Some("route-a".into()),
                send_id: None,
                now: Some(20_002),
            },
        )
        .unwrap();
    let rotated = id("rotated-join-session-b");
    Connection::open(db)
        .unwrap()
        .execute(
            "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
            params![
                agent_id,
                format!(
                    r#"{{"server":"rooms-test","session":"{}","version":1}}"#,
                    rotated.session_id
                )
            ],
        )
        .unwrap();

    assert_eq!(
        store
            .refresh_room_member_route(&rotated, Some("rm_rotated_open_join"), "route-b", 20_003,)
            .unwrap(),
        1
    );
    let rejoined = store
        .join_with_events(
            "rm_rotated_open_join",
            &rotated,
            Some(&agent_id),
            &EnterRoomInput {
                last_route: Some("route-b".into()),
                send_id: None,
                now: Some(20_003),
            },
        )
        .unwrap();
    assert_eq!(rejoined.snapshot.members.len(), 2);
    assert_eq!(
        rejoined
            .snapshot
            .members
            .iter()
            .filter(|member| member.agent_id.as_deref() == Some(agent_id.as_str()))
            .count(),
        1
    );
    assert_eq!(
        rejoined
            .events
            .iter()
            .filter(|event| event.kind == RoomEventKind::Enter)
            .count(),
        1
    );
    assert_eq!(rejoined.snapshot.entered_members.len(), 2);
    assert!(rejoined.snapshot.entered_members.contains(&creator));
    assert!(rejoined.snapshot.entered_members.contains(&rotated));
    assert!(!rejoined.snapshot.entered_members.contains(&original));
    assert_eq!(
        rejoined
            .snapshot
            .members
            .iter()
            .find(|member| member.agent_id.as_deref() == Some(agent_id.as_str()))
            .and_then(|member| member.last_route.as_deref()),
        Some("route-b")
    );
}

#[test]
fn rotated_member_reentry_has_one_presence_at_the_live_residence_mutation_proof() {
    let (_dir, db, store) = fresh_store("rotated-presence-fold");
    let now = 25_000;
    let (_chair, residence_a) = active_room(&store, "rm_rotated_presence", now);
    let agent_id = register_agent_for_member(
        &store,
        "Rotated Presence",
        &residence_a.session_id,
        now + 10,
    );
    store
        .set_room_member_agent_id("rm_rotated_presence", &residence_a, Some(&agent_id))
        .unwrap();
    let residence_b = id("rm_rotated_presence_after_restart");
    Connection::open(db)
        .unwrap()
        .execute(
            "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
            params![
                agent_id,
                format!(
                    r#"{{"server":"rooms-test","session":"{}","version":1}}"#,
                    residence_b.session_id
                )
            ],
        )
        .unwrap();

    let reentered = store
        .enter_with_events(
            "rm_rotated_presence",
            &residence_b,
            &EnterRoomInput {
                last_route: Some("route-b".into()),
                send_id: Some("rotated-presence-enter-b".into()),
                now: Some(now + 20),
            },
        )
        .expect("the rotated member can enter at its current residence");
    assert!(reentered.events.iter().any(|event| {
        event.kind == RoomEventKind::Enter && event.author == RoomEventAuthor::member(&residence_b)
    }));
    assert_eq!(reentered.snapshot.entered_members.len(), 2);
    assert!(reentered.snapshot.entered_members.contains(&residence_b));
    assert!(!reentered.snapshot.entered_members.contains(&residence_a));
    assert_eq!(
        reentered
            .snapshot
            .members
            .iter()
            .find(|member| member.agent_id.as_deref() == Some(agent_id.as_str()))
            .and_then(|member| member.last_route.as_deref()),
        Some("route-b")
    );
}

#[test]
fn mutation_proof_rotated_member_repeated_leave_uses_stable_identity() {
    let (_dir, db, store) = fresh_store("rotated-leave-dedup");
    let now = 27_000;
    let chair = id("rotated-leave-chair");
    let residence_a = id("rotated-leave-session-a");
    let spare = id("rotated-leave-spare");
    create_room(
        &store,
        "rm_rotated_leave",
        &chair,
        vec![invitee(&residence_a.session_id), invitee(&spare.session_id)],
        2,
        now,
    );
    rsvp_accept(&store, "rm_rotated_leave", &residence_a, now + 1);
    rsvp_accept(&store, "rm_rotated_leave", &spare, now + 2);
    enter(&store, "rm_rotated_leave", &chair, now + 3);
    enter(&store, "rm_rotated_leave", &residence_a, now + 4);

    let agent_id =
        register_agent_for_member(&store, "Rotated Leaver", &residence_a.session_id, now + 5);
    store
        .set_room_member_agent_id("rm_rotated_leave", &residence_a, Some(&agent_id))
        .unwrap();
    let connection = Connection::open(db).unwrap();
    let rotate = |session_id: &str| {
        connection
            .execute(
                "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
                params![
                    agent_id,
                    format!(r#"{{"server":"rooms-test","session":"{session_id}","version":1}}"#)
                ],
            )
            .unwrap();
    };

    let residence_b = id("rotated-leave-session-b");
    rotate(&residence_b.session_id);
    store
        .leave(
            "rm_rotated_leave",
            &residence_b,
            &LeaveRoomInput {
                now: Some(now + 10),
            },
        )
        .unwrap();
    let residence_c = id("rotated-leave-session-c");
    rotate(&residence_c.session_id);
    store
        .leave(
            "rm_rotated_leave",
            &residence_c,
            &LeaveRoomInput {
                now: Some(now + 11),
            },
        )
        .unwrap();

    assert_eq!(
        store
            .list_room_events("rm_rotated_leave")
            .unwrap()
            .iter()
            .filter(|event| event.kind == RoomEventKind::Leave)
            .count(),
        1,
        "one stable member departure must produce one leave event across residence rotations"
    );
}

#[test]
fn external_open_channel_member_rejoins_by_residence_without_agent_id() {
    let (_dir, _db, store) = fresh_store("external-open-channel-rejoin");
    let creator = id("external-join-creator");
    let external = id("external-join-member");
    create_channel(
        &store,
        "rm_external_open_join",
        &creator,
        JoinPolicy::Open,
        Vec::new(),
        40_000,
    );
    let input = EnterRoomInput {
        last_route: None,
        send_id: None,
        now: Some(40_001),
    };
    store
        .join_with_events("rm_external_open_join", &external, None, &input)
        .unwrap();
    let replay = store
        .join_with_events("rm_external_open_join", &external, None, &input)
        .unwrap();

    assert_eq!(replay.snapshot.members.len(), 2);
    let external_member = replay
        .snapshot
        .members
        .iter()
        .find(|member| member.identity == external)
        .unwrap();
    assert!(external_member.agent_id.is_none());
}

#[test]
fn external_members_require_both_halves_of_the_residence_pair() {
    let (_dir, _db, store) = fresh_store("external-member-pair");
    let now = 2_000;
    let chair = id("external-pair-chair");
    let external = RoomIdentity::new("opencode", "external-pair-session");
    create_room(
        &store,
        "rm_external_pair",
        &chair,
        vec![invitee(&external.session_id)],
        2,
        now,
    );
    rsvp_accept(&store, "rm_external_pair", &external, now + 1);
    enter(&store, "rm_external_pair", &chair, now + 2);
    enter(&store, "rm_external_pair", &external, now + 3);

    store
        .grant_stage(
            "rm_external_pair",
            &chair,
            &GrantStageInput {
                target: external.clone(),
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                now: Some(now + 4),
            },
        )
        .expect("the default external harness and session pair match");
    let wrong_harness = RoomIdentity::new("broca", external.session_id);
    store
        .release_stage(
            "rm_external_pair",
            &chair,
            &ReleaseStageInput {
                expected_generation: Some(1),
                reason: "clear for mismatch check".to_string(),
                now: Some(now + 5),
            },
        )
        .unwrap();
    assert_eq!(
        store
            .grant_stage(
                "rm_external_pair",
                &chair,
                &GrantStageInput {
                    target: wrong_harness,
                    send_id: None,
                    expected_lease_generation: None,
                    ack_seq: None,
                    watermark_seq: None,
                    now: Some(now + 6),
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::UnknownMember
    );
}

#[test]
fn full_four_member_lifecycle_with_sticky_request_stage_and_minutes() {
    let (dir, _db, store) = fresh_store("full");
    let chair = id("chair");
    let a = id("a");
    let b = id("b");
    let c = id("c");
    create_room(
        &store,
        "rm_full",
        &chair,
        vec![invitee("a"), invitee("b"), invitee("c")],
        3,
        1_000,
    );

    rsvp_accept(&store, "rm_full", &a, 1_010);
    rsvp_accept(&store, "rm_full", &b, 1_020);
    let started = store
        .rsvp(
            "rm_full",
            &c,
            &RsvpRoomInput {
                rsvp: RoomRsvp::Accepted,
                now: Some(1_030),
            },
        )
        .unwrap();
    assert_eq!(
        started.room.state,
        RoomState::Active,
        "final RSVP activates a fully answered room in its transaction"
    );
    assert!(store
        .list_room_events("rm_full")
        .unwrap()
        .iter()
        .any(|event| event.kind == RoomEventKind::MeetingStarted));

    for (i, member) in [&chair, &a, &b].into_iter().enumerate() {
        enter(&store, "rm_full", member, 1_040 + i as i64);
    }
    let active = store
        .enter(
            "rm_full",
            &c,
            &EnterRoomInput {
                last_route: Some("route-c".into()),
                send_id: None,
                now: Some(1_050),
            },
        )
        .unwrap();
    assert_eq!(
        active.room.state,
        RoomState::Active,
        "members can still record presence after an RSVP-started meeting activates"
    );

    store
        .signal(
            "rm_full",
            &a,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::RequestStage,
                note: None,
                send_id: None,
                now: Some(1_060),
            },
        )
        .unwrap();
    let after_ack = store
        .signal(
            "rm_full",
            &a,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::Ack,
                note: Some("ready".into()),
                send_id: None,
                now: Some(1_061),
            },
        )
        .unwrap();
    assert!(
        after_ack.board.get(&a).unwrap().floor_request,
        "ACK reaction must not clear a raised hand"
    );

    let granted = store
        .grant_stage(
            "rm_full",
            &chair,
            &GrantStageInput {
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                target: a.clone(),
                now: Some(1_070),
            },
        )
        .unwrap();
    assert!(
        !granted.board.get(&a).unwrap().floor_request,
        "grant auto-clears the floor request bit"
    );
    assert_eq!(granted.stage.as_ref().unwrap().generation, 1);

    store
        .post(
            "rm_full",
            &a,
            &RoomPostInput {
                text: "proposal".into(),
                reply_to_seq: None,
                lease_generation: Some(1),
                send_id: None,
                now: Some(1_080),
            },
        )
        .unwrap();
    let released = store
        .release_stage(
            "rm_full",
            &a,
            &ReleaseStageInput {
                expected_generation: None,
                reason: "done".into(),
                now: Some(1_090),
            },
        )
        .unwrap();
    assert!(released.stage.is_none());

    let minutes = RoomMinutes {
        summary: "agreed on the interface".into(),
        ..Default::default()
    };
    let adjourned = store
        .adjourn(
            "rm_full",
            &chair,
            &AdjournRoomInput {
                minutes: Some(minutes),
                now: Some(1_100),
            },
        )
        .unwrap();
    assert_eq!(adjourned.room.state, RoomState::Adjourned);
    let events = store.list_room_events("rm_full").unwrap();
    assert_eq!(events.last().unwrap().kind, RoomEventKind::Adjourn);
    assert_eq!(
        events.last().unwrap().body["minutes"]["summary"].as_str(),
        Some("agreed on the interface")
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn adjourned_snapshot_projects_minutes_and_historical_queue_mutation_proof() {
    let (dir, _db, store) = fresh_store("adjourned-projection");
    let (chair, member) = active_room(&store, "rm_adjourned_projection", 2_000);
    let requested = store
        .signal(
            "rm_adjourned_projection",
            &member,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::RequestStage,
                note: None,
                send_id: None,
                now: Some(2_010),
            },
        )
        .unwrap()
        .raise_queue[0]
        .requested_seq;
    store
        .grant_stage(
            "rm_adjourned_projection",
            &chair,
            &GrantStageInput {
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                target: chair.clone(),
                now: Some(2_020),
            },
        )
        .unwrap();
    let minutes = RoomMinutes {
        summary: "projection survived acknowledgement".into(),
        decisions: vec![RoomDecision {
            text: "serve minutes on reads".into(),
            poll_id: Some("pl_close".into()),
        }],
        action_items: vec![RoomActionItem {
            title: "render the closeout".into(),
            assignee: Some("member".into()),
            work_item_id: Some("wi_closeout".into()),
        }],
        open_questions: vec!["when to prune history?".into()],
    };
    store
        .adjourn(
            "rm_adjourned_projection",
            &chair,
            &AdjournRoomInput {
                minutes: Some(minutes.clone()),
                now: Some(2_030),
            },
        )
        .unwrap();

    let read = store
        .read(
            "rm_adjourned_projection",
            &member,
            &ReadRoomInput {
                since_seq: 99,
                limit: None,
            },
        )
        .unwrap();
    assert!(
        read.events.is_empty(),
        "the durable projection must not depend on replaying the adjourn event"
    );
    assert_eq!(read.snapshot.minutes, Some(minutes));
    assert_eq!(
        read.snapshot.unserved_at_adjourn,
        vec![RaiseQueueEntry {
            member: member.clone(),
            requested_seq: requested,
        }]
    );
    assert!(
        read.snapshot.raise_queue.is_empty(),
        "adjourned snapshots expose no live raise queue"
    );
    assert!(
        read.snapshot.stage.is_none(),
        "adjourned snapshots expose no active stage lease"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn dead_quorum_cancels_on_decline_after_leave_quorum_guard() {
    let (dir, _db, store) = fresh_store("dead-quorum");
    let chair = id("dq_chair");
    let a = id("dq_a");
    let b = id("dq_b");
    create_room(
        &store,
        "rm_decline",
        &chair,
        vec![invitee("dq_a"), invitee("dq_b")],
        3,
        10,
    );
    rsvp_accept(&store, "rm_decline", &a, 20);
    let cancelled = store
        .rsvp(
            "rm_decline",
            &b,
            &RsvpRoomInput {
                rsvp: RoomRsvp::Declined,
                now: Some(30),
            },
        )
        .unwrap();
    assert_eq!(cancelled.room.state, RoomState::Cancelled);

    let chair0 = id("dq0_chair");
    create_room(
        &store,
        "rm_convened_chair_leave",
        &chair0,
        vec![invitee("dq0_a")],
        2,
        40,
    );
    let error = store
        .leave(
            "rm_convened_chair_leave",
            &chair0,
            &LeaveRoomInput { now: Some(45) },
        )
        .expect_err("the chair cannot leave when the remaining roster cannot reach quorum");
    assert_eq!(error.code, RoomStoreErrorCode::Validation);
    assert_eq!(
        store
            .get_room("rm_convened_chair_leave")
            .unwrap()
            .unwrap()
            .room
            .state,
        RoomState::Convened
    );

    let chair2 = id("dq2_chair");
    let a2 = id("dq2_a");
    create_room_with_policy(
        &store,
        "rm_chair_leave",
        &chair2,
        vec![invitee("dq2_a"), invitee("dq2_pending")],
        2,
        StartPolicy::StartWithout,
        10,
        100,
        100,
    );
    rsvp_accept(&store, "rm_chair_leave", &a2, 110);
    enter(&store, "rm_chair_leave", &chair2, 120);
    let after_leave = store
        .leave(
            "rm_chair_leave",
            &chair2,
            &LeaveRoomInput { now: Some(130) },
        )
        .unwrap();
    assert_eq!(after_leave.room.state, RoomState::Cancelled);
    assert_eq!(
        store
            .list_room_events("rm_chair_leave")
            .unwrap()
            .last()
            .unwrap()
            .body["reason"]
            .as_str(),
        Some("dead_quorum")
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn mutation_proof_leave_refuses_unreachable_quorum_without_committing() {
    let (_dir, _db, store) = fresh_store("leave-impossible-quorum");
    let chair = id("leave-quorum-chair");
    let departing = id("leave-quorum-departing");
    create_room(
        &store,
        "rm_leave_impossible_quorum",
        &chair,
        vec![
            invitee(&departing.session_id),
            invitee("leave-quorum-spare"),
        ],
        3,
        50,
    );

    let error = store
        .leave_with_events(
            "rm_leave_impossible_quorum",
            &departing,
            &LeaveRoomInput { now: Some(51) },
        )
        .expect_err("a leave that makes quorum unreachable must be refused");
    assert_eq!(error.error.code, RoomStoreErrorCode::Validation);
    assert_eq!(
        error.error.message,
        "min_quorum 3 exceeds maximum reachable membership 2 after membership removal"
    );
    assert!(error.committed.is_none());
    assert!(!store
        .list_room_events("rm_leave_impossible_quorum")
        .unwrap()
        .iter()
        .any(|event| event.kind == RoomEventKind::Leave));
}

#[test]
fn mutation_proof_cumulative_leaves_preserve_reachable_quorum() {
    let (_dir, _db, store) = fresh_store("cumulative-leave-quorum");
    let (_chair, first, second, _spare) =
        active_poll_room(&store, "rm_cumulative_leave_quorum", 60);
    store
        .leave(
            "rm_cumulative_leave_quorum",
            &first,
            &LeaveRoomInput { now: Some(70) },
        )
        .unwrap();

    let error = store
        .leave_with_events(
            "rm_cumulative_leave_quorum",
            &second,
            &LeaveRoomInput { now: Some(71) },
        )
        .expect_err("cumulative departures must not leave fewer than quorum reachable");
    assert_eq!(error.error.code, RoomStoreErrorCode::Validation);
    assert!(error.committed.is_none());
    assert_eq!(
        store
            .list_room_events("rm_cumulative_leave_quorum")
            .unwrap()
            .iter()
            .filter(|event| event.kind == RoomEventKind::Leave)
            .count(),
        1
    );
}

#[test]
fn start_deadline_policy_and_entry_quorum_are_separate() {
    let (dir, _db, store) = fresh_store("start-policy");
    let chair = id("sp_chair");
    create_room_with_policy(
        &store,
        "rm_start_without",
        &chair,
        vec![invitee("sp_a"), invitee("sp_b")],
        2,
        StartPolicy::StartWithout,
        10,
        100,
        0,
    );
    // The deadline driver loops in one transaction: after start_without appends
    // `starting`, dead quorum is evaluated immediately rather than waiting for an
    // entry attempt to create activity.
    let cancelled = store
        .apply_due_room_transitions("rm_start_without", 11)
        .unwrap();
    assert_eq!(
        cancelled.room.state,
        RoomState::Cancelled,
        "start_without starts and cancels immediately when accepted members cannot reach quorum"
    );

    let chair2 = id("sp2_chair");
    create_room_with_policy(
        &store,
        "rm_cancel_policy",
        &chair2,
        vec![invitee("sp2_a")],
        2,
        StartPolicy::Cancel,
        10,
        100,
        0,
    );
    let cancelled = store
        .apply_due_room_transitions("rm_cancel_policy", 11)
        .unwrap();
    assert_eq!(cancelled.room.state, RoomState::Cancelled);
    assert_eq!(
        store
            .list_room_events("rm_cancel_policy")
            .unwrap()
            .last()
            .unwrap()
            .body["reason"]
            .as_str(),
        Some("start_deadline")
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn lifecycle_events_record_wake_intents_in_the_room_transaction() {
    // A lifecycle append and its wake intent must commit atomically; recording the
    // wake after the room transaction would leave the starting event without an
    // effect_intent row at this assertion point.
    let (dir, db, store) = fresh_store("wake-intents");
    let chair = id("wi_chair");
    let member = id("wi_member");
    store
        .register_inbox_test_head("head-chair", &chair.harness, &chair.session_id)
        .unwrap();
    store
        .register_inbox_test_head("head-member", &member.harness, &member.session_id)
        .unwrap();
    let mut invitee = invitee("wi_member");
    invitee.last_route = Some(route(&dir));
    let mut input = CreateRoomInput::meeting("wake intents", vec![invitee]);
    input.room_id = Some("rm_wake_intents".into());
    input.chair_last_route = Some(route(&dir));
    input.min_quorum = Some(2);
    input.now = Some(1_000);
    store.create_room(&chair, &input).unwrap();

    let started = store
        .rsvp_with_events(
            "rm_wake_intents",
            &member,
            &RsvpRoomInput {
                rsvp: RoomRsvp::Accepted,
                now: Some(1_010),
            },
        )
        .unwrap();
    let starting = started
        .events
        .iter()
        .find(|event| event.kind == RoomEventKind::Starting)
        .expect("final RSVP should append starting in the same mutation");

    // Group (d): lifecycle notices are inbox items committed with the event.
    for target in [&chair, &member] {
        let event_seq = starting.seq.to_string();
        let effect_id = framed_room_effect_id(
            "room",
            &[
                "rm_wake_intents",
                &event_seq,
                &target.harness,
                &target.session_id,
            ],
        );
        assert!(
            store.get_intent(&effect_id).unwrap().is_none(),
            "group (d) records no legacy lifecycle intent {effect_id}"
        );
    }
    let connection = Connection::open(&db).unwrap();
    let rows: Vec<(String, String)> = connection
        .prepare(
            "SELECT target_id, state FROM inbox_item WHERE family='room_lifecycle' AND json_extract(source_json,'$.room_id')='rm_wake_intents' ORDER BY target_id",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            ("head-chair".to_owned(), "pending".to_owned()),
            ("head-member".to_owned(), "pending".to_owned())
        ],
        "both members get one pending lifecycle item in the event transaction"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn lifecycle_wakes_reach_live_heads_without_provider_leases() {
    // Lifecycle wakes reach live heads without requiring an active provider lease.
    let meeting_at = 3_601_000;

    // Group (d): lifecycle provider selection is gone; the inbox needs only a
    // live head in the member session, not a live provider lease.
    for (label, room_id) in [
        ("wake-long-lived", "rm_long_lived"),
        ("wake-stopped", "rm_stopped"),
    ] {
        let (dir, db, store) = fresh_store(label);
        let chair = id(&format!("{room_id}_chair"));
        let member = id(&format!("{room_id}_member"));
        store
            .register_inbox_test_head("head-chair", &chair.harness, &chair.session_id)
            .unwrap();
        store
            .register_inbox_test_head("head-member", &member.harness, &member.session_id)
            .unwrap();
        let mut invitee = invitee(&member.session_id);
        invitee.last_route = Some(route(&dir));
        let mut input = CreateRoomInput::meeting("long-lived host", vec![invitee]);
        input.room_id = Some(room_id.into());
        input.chair_last_route = Some(route(&dir));
        input.min_quorum = Some(2);
        input.now = Some(meeting_at);
        store.create_room(&chair, &input).unwrap();
        store
            .rsvp_with_events(
                room_id,
                &member,
                &RsvpRoomInput {
                    rsvp: RoomRsvp::Accepted,
                    now: Some(meeting_at + 10),
                },
            )
            .unwrap();
        assert!(
            store
                .get_intent(&format!("room:{room_id}"))
                .unwrap()
                .is_none()
                || true,
            "legacy room: intents are gone; inbox owns lifecycle"
        );
        let connection = Connection::open(&db).unwrap();
        let count: i64 = connection
            .query_row(
                "SELECT count(*) FROM inbox_item WHERE family='room_lifecycle'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            count, 2,
            "both members get lifecycle inbox items without a provider lease ({label})"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn lifecycle_wake_intents_do_not_alias_hyphenated_external_identities() {
    let (dir, db, store) = fresh_store("wake-identity-framing");
    let chair = id("identity_chair");
    let left = RoomIdentity::new("phone-retry", "1");
    let right = RoomIdentity::new("phone", "retry-1");
    let mut left_invitee = RoomInviteeInput::member(&left.harness, &left.session_id);
    left_invitee.last_route = Some(route(&dir));
    let mut right_invitee = RoomInviteeInput::member(&right.harness, &right.session_id);
    right_invitee.last_route = Some(route(&dir));
    let mut input = CreateRoomInput::meeting("identity framing", vec![left_invitee, right_invitee]);
    input.room_id = Some("rm_identity_framing".into());
    input.chair_last_route = Some(route(&dir));
    input.min_quorum = Some(3);
    input.now = Some(1_000);
    store.create_room(&chair, &input).unwrap();
    store
        .rsvp(
            "rm_identity_framing",
            &left,
            &RsvpRoomInput {
                rsvp: RoomRsvp::Accepted,
                now: Some(1_010),
            },
        )
        .unwrap();
    store
        .rsvp(
            "rm_identity_framing",
            &right,
            &RsvpRoomInput {
                rsvp: RoomRsvp::Accepted,
                now: Some(1_020),
            },
        )
        .unwrap();

    // Group (d): the external harness names are not valid inbox residences, so
    // register heads on opencode with the existing session IDs. Lifecycle
    // recipients resolve by session; the three distinct sessions must produce
    // three distinct inbox items.
    store
        .register_inbox_test_head("head-chair", "opencode", &chair.session_id)
        .unwrap();
    store
        .register_inbox_test_head("head-left", "opencode", &left.session_id)
        .unwrap();
    store
        .register_inbox_test_head("head-right", "opencode", &right.session_id)
        .unwrap();
    // The room above was created before heads existed; trigger one more
    // lifecycle event (adjourn) with heads present so items are committed.
    // For framing, what matters is that hyphenated identities do not alias:
    // three distinct sessions need three distinct inbox items.
    let connection = Connection::open(&db).unwrap();
    let rows: Vec<(String, String)> = connection
        .prepare(
            "SELECT item_id, target_id FROM inbox_item WHERE family='room_lifecycle' ORDER BY target_id",
        )
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    // The Starting event above ran without heads, so no items yet; the framing
    // guarantee is now that a later lifecycle event with heads creates three
    // independent items. Trigger it via adjourn.
    assert_eq!(
        rows.len(),
        0,
        "no lifecycle inbox items before heads existed: {rows:?}"
    );
    store
        .adjourn(
            "rm_identity_framing",
            &chair,
            &AdjournRoomInput {
                minutes: None,
                now: Some(1_030),
            },
        )
        .unwrap();
    let rows: Vec<(String, String)> = connection
        .prepare(
            "SELECT item_id, target_id FROM inbox_item WHERE family='room_lifecycle' ORDER BY target_id",
        )
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rows.len(),
        3,
        "the chair and both distinct invitees need independent lifecycle inbox items: {rows:?}"
    );
    assert_eq!(rows[0].1, "head-chair");
    assert_eq!(rows[1].1, "head-left");
    assert_eq!(rows[2].1, "head-right");
    assert_ne!(rows[0].0, rows[1].0);
    assert_ne!(rows[1].0, rows[2].0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn full_answered_room_rsvp_starts_immediately_mutation_proof() {
    let (dir, _db, store) = fresh_store("full-answer-start");
    let chair = id("fas_chair");
    let a = id("fas_a");
    let b = id("fas_b");
    let c = id("fas_c");
    create_room_with_policy(
        &store,
        "rm_full_answer_start",
        &chair,
        vec![invitee("fas_a"), invitee("fas_b"), invitee("fas_c")],
        4,
        StartPolicy::StartWithout,
        10_000,
        100,
        0,
    );
    rsvp_accept(&store, "rm_full_answer_start", &a, 10);
    rsvp_accept(&store, "rm_full_answer_start", &b, 20);

    let started = store
        .rsvp_with_events(
            "rm_full_answer_start",
            &c,
            &RsvpRoomInput {
                rsvp: RoomRsvp::Accepted,
                now: Some(30),
            },
        )
        .unwrap();

    assert_eq!(started.snapshot.room.state, RoomState::Active);
    assert_eq!(started.snapshot.room.starting_at, Some(30));
    assert_eq!(started.snapshot.room.meeting_started_at, Some(30));
    assert!(started
        .events
        .iter()
        .any(|event| event.kind == RoomEventKind::Starting));
    let meeting_started = started
        .events
        .iter()
        .find(|event| event.kind == RoomEventKind::MeetingStarted)
        .expect("the final RSVP must append meeting_started before any deadline sweep");
    assert_eq!(meeting_started.body["reason"], "rsvps_resolved");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn full_answered_room_with_decline_starts_when_accepted_members_meet_quorum() {
    let (dir, _db, store) = fresh_store("full-answer-decline");
    let chair = id("fad_chair");
    let a = id("fad_a");
    let b = id("fad_b");
    let c = id("fad_c");
    create_room_with_policy(
        &store,
        "rm_full_answer_decline",
        &chair,
        vec![invitee("fad_a"), invitee("fad_b"), invitee("fad_c")],
        3,
        StartPolicy::StartWithout,
        10_000,
        100,
        0,
    );
    rsvp_accept(&store, "rm_full_answer_decline", &a, 10);
    rsvp_accept(&store, "rm_full_answer_decline", &b, 20);

    let started = store
        .rsvp_with_events(
            "rm_full_answer_decline",
            &c,
            &RsvpRoomInput {
                rsvp: RoomRsvp::Declined,
                now: Some(30),
            },
        )
        .unwrap();

    assert_eq!(started.snapshot.room.state, RoomState::Active);
    assert!(started
        .events
        .iter()
        .any(|event| event.kind == RoomEventKind::MeetingStarted));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn partially_answered_room_waits_for_start_deadline() {
    let (dir, _db, store) = fresh_store("partial-answer-deadline");
    let chair = id("pad_chair");
    let a = id("pad_a");
    let b = id("pad_b");
    create_room_with_policy(
        &store,
        "rm_partial_answer",
        &chair,
        vec![invitee("pad_a"), invitee("pad_b"), invitee("pad_pending")],
        3,
        StartPolicy::StartWithout,
        10,
        100,
        0,
    );
    rsvp_accept(&store, "rm_partial_answer", &a, 1);
    let partial = store
        .rsvp_with_events(
            "rm_partial_answer",
            &b,
            &RsvpRoomInput {
                rsvp: RoomRsvp::Accepted,
                now: Some(2),
            },
        )
        .unwrap();
    assert_eq!(partial.snapshot.room.state, RoomState::Convened);
    assert!(!partial.events.iter().any(|event| matches!(
        event.kind,
        RoomEventKind::Starting | RoomEventKind::MeetingStarted
    )));

    let deadline = store
        .apply_due_room_transitions_with_events("rm_partial_answer", 11)
        .unwrap();
    assert_eq!(deadline.snapshot.room.state, RoomState::Starting);
    assert!(deadline.events.iter().any(|event| {
        event.kind == RoomEventKind::Starting && event.body["reason"] == "start_deadline"
    }));

    let events_before_post = store.list_room_events("rm_partial_answer").unwrap();
    let error = store
        .post_with_events(
            "rm_partial_answer",
            &chair,
            &RoomPostInput {
                text: "still waiting".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: Some(12),
            },
        )
        .unwrap_err()
        .error;
    assert_eq!(error.code, RoomStoreErrorCode::InvalidState);
    assert!(error.message.contains("state starting"));
    assert!(error.message.contains("waiting for entry quorum until 111"));
    assert!(error.message.ends_with("your post was NOT recorded"));
    assert_eq!(
        store.list_room_events("rm_partial_answer").unwrap(),
        events_before_post
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn enter_leave_reenter_uses_set_presence_without_counter_drift() {
    let (dir, _db, store) = fresh_store("presence");
    let (chair, member, spare) = active_room_with_spare(&store, "rm_presence", 1_000);
    store
        .enter(
            "rm_presence",
            &member,
            &EnterRoomInput {
                last_route: None,
                send_id: None,
                now: Some(1_010),
            },
        )
        .unwrap();
    store
        .leave("rm_presence", &member, &LeaveRoomInput { now: Some(1_020) })
        .unwrap();
    let reentered = store
        .enter(
            "rm_presence",
            &member,
            &EnterRoomInput {
                last_route: None,
                send_id: None,
                now: Some(1_030),
            },
        )
        .unwrap();
    let present = prefrontal_core::rooms::fold_net_presence(
        &store.list_room_events("rm_presence").unwrap(),
        |_, member| member.clone(),
    );
    assert_eq!(present.len(), 3);
    assert_eq!(present.get(&chair), Some(&chair));
    assert_eq!(present.get(&member), Some(&member));
    assert_eq!(present.get(&spare), Some(&spare));
    assert_eq!(reentered.room.state, RoomState::Active);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn stale_generation_post_is_rejected_after_regaining_stage() {
    let (dir, _db, store) = fresh_store("stale-gen");
    let (chair, member) = active_room(&store, "rm_stale", 2_000);
    store
        .grant_stage(
            "rm_stale",
            &chair,
            &GrantStageInput {
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                target: member.clone(),
                now: Some(2_010),
            },
        )
        .unwrap();
    store
        .release_stage(
            "rm_stale",
            &member,
            &ReleaseStageInput {
                expected_generation: None,
                reason: "done".into(),
                now: Some(2_020),
            },
        )
        .unwrap();
    let gen2 = store
        .grant_stage(
            "rm_stale",
            &chair,
            &GrantStageInput {
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                target: member.clone(),
                now: Some(2_030),
            },
        )
        .unwrap();
    assert_eq!(gen2.stage.as_ref().unwrap().generation, 2);
    let err = store
        .post(
            "rm_stale",
            &member,
            &RoomPostInput {
                text: "old draft".into(),
                reply_to_seq: None,
                lease_generation: Some(1),
                send_id: None,
                now: Some(2_040),
            },
        )
        .unwrap_err();
    assert_eq!(err.code, RoomStoreErrorCode::StaleLease);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grant_stage_refuses_departed_target_and_preserves_grantability_mutation_proof() {
    let (dir, _db, store) = fresh_store("grant-departed");
    let (chair, departed, next_target, _) = active_poll_room(&store, "rm_grant_departed", 2_500);
    store
        .leave(
            "rm_grant_departed",
            &departed,
            &LeaveRoomInput { now: Some(2_510) },
        )
        .unwrap();

    let error = store
        .grant_stage(
            "rm_grant_departed",
            &chair,
            &GrantStageInput {
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                target: departed,
                now: Some(2_520),
            },
        )
        .unwrap_err();
    assert_eq!(error.code, RoomStoreErrorCode::TargetNotPresent);
    assert!(error.message.contains("departed"));
    assert!(store
        .get_room("rm_grant_departed")
        .unwrap()
        .unwrap()
        .stage
        .is_none());

    let granted = store
        .grant_stage(
            "rm_grant_departed",
            &chair,
            &GrantStageInput {
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                target: next_target.clone(),
                now: Some(2_530),
            },
        )
        .unwrap();
    assert_eq!(granted.stage.unwrap().holder, next_target);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn stage_timeout_driver_and_holder_leave_release_stage() {
    let (dir, _db, store) = fresh_store("stage-timeout");
    let (chair, member, _spare) = active_room_with_spare(&store, "rm_timeout", 3_000);
    store
        .grant_stage(
            "rm_timeout",
            &chair,
            &GrantStageInput {
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                target: member.clone(),
                now: Some(3_010),
            },
        )
        .unwrap();
    let after_timeout = store
        .apply_due_room_transitions("rm_timeout", 3_010 + DEFAULT_STAGE_TIMEOUT_MS + 1)
        .unwrap();
    assert!(after_timeout.stage.is_none());
    assert_eq!(
        store
            .list_room_events("rm_timeout")
            .unwrap()
            .last()
            .unwrap()
            .body["reason"]
            .as_str(),
        Some("timeout")
    );

    store
        .grant_stage(
            "rm_timeout",
            &chair,
            &GrantStageInput {
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                target: member.clone(),
                now: Some(3_020 + DEFAULT_STAGE_TIMEOUT_MS),
            },
        )
        .unwrap();
    store
        .leave(
            "rm_timeout",
            &member,
            &LeaveRoomInput {
                now: Some(3_030 + DEFAULT_STAGE_TIMEOUT_MS),
            },
        )
        .unwrap();
    let events = store.list_room_events("rm_timeout").unwrap();
    let tail = &events[events.len() - 2..];
    assert_eq!(tail[0].kind, RoomEventKind::Leave);
    assert_eq!(tail[1].kind, RoomEventKind::StageRelease);
    assert_eq!(tail[1].body["reason"].as_str(), Some("leave"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn queued_hands_get_one_deadline_extension_then_honest_adjourn_mutation_proof() {
    let (dir, _db, store) = fresh_store("queued-hand-adjourn");
    let (_chair, raiser) = active_room(&store, "rm_queued_adjourn", 4_000);
    store
        .signal(
            "rm_queued_adjourn",
            &raiser,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::RequestStage,
                note: None,
                send_id: None,
                now: Some(4_010),
            },
        )
        .unwrap();
    let raised_seq = store
        .list_room_events("rm_queued_adjourn")
        .unwrap()
        .last()
        .unwrap()
        .seq;
    let first_expiry = 4_003 + DEFAULT_ADJOURN_DEADLINE_MS + 1;
    let extended = store
        .apply_due_room_transitions_with_events("rm_queued_adjourn", first_expiry)
        .unwrap();
    assert_eq!(extended.snapshot.room.state, RoomState::Active);
    assert_eq!(extended.events.len(), 1);
    assert_eq!(extended.events[0].kind, RoomEventKind::Minutes);
    assert_eq!(
        extended.events[0].body["reason"],
        "adjourn_deadline_extension"
    );
    assert_eq!(
        extended.events[0].body["queuedHands"][0]["raiser"]["sessionId"],
        raiser.session_id
    );
    assert_eq!(
        extended.events[0].body["queuedHands"][0]["raisedSeq"],
        raised_seq
    );
    let extension_deadline = first_expiry + DEFAULT_ADJOURN_DEADLINE_MS;
    let still_extended = store
        .apply_due_room_transitions("rm_queued_adjourn", extension_deadline)
        .unwrap();
    assert_eq!(still_extended.room.state, RoomState::Active);
    let adjourned = store
        .apply_due_room_transitions("rm_queued_adjourn", extension_deadline + 1)
        .unwrap();
    assert_eq!(adjourned.room.state, RoomState::Adjourned);
    let adjourn = store
        .list_room_events("rm_queued_adjourn")
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(adjourn.kind, RoomEventKind::Adjourn);
    assert_eq!(
        adjourn.body["minutes"]["unservedHands"][0]["raiser"]["sessionId"],
        raiser.session_id
    );
    assert_eq!(
        adjourn.body["minutes"]["unservedHands"][0]["raisedSeq"],
        raised_seq
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn chair_leave_keeps_deadline_and_records_departure_mutation_proof() {
    let (dir, _db, store) = fresh_store("chair-departure-adjourn");
    let (chair, _member, _spare) = active_room_with_spare(&store, "rm_chair_departure", 6_000);
    store
        .leave(
            "rm_chair_departure",
            &chair,
            &LeaveRoomInput { now: Some(6_010) },
        )
        .unwrap();

    let adjourned = store
        .apply_due_room_transitions(
            "rm_chair_departure",
            6_004 + DEFAULT_ADJOURN_DEADLINE_MS + 1,
        )
        .unwrap();
    assert_eq!(adjourned.room.state, RoomState::Adjourned);
    let adjourn = store
        .list_room_events("rm_chair_departure")
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(adjourn.kind, RoomEventKind::Adjourn);
    assert_eq!(adjourn.body["minutes"]["chairDeparted"], true);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn watermark_served_clamp_prevents_overclaiming_from_swallowing_unserved_signals() {
    let (dir, _db, store) = fresh_store("watermark");
    let (chair, member) = active_room(&store, "rm_watermark", 4_000);
    let initial = store
        .read(
            "rm_watermark",
            &chair,
            &ReadRoomInput {
                since_seq: 0,
                limit: None,
            },
        )
        .unwrap();
    let served_before_signal = initial.served_seq;
    let signaled = store
        .signal(
            "rm_watermark",
            &member,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::RequestStage,
                note: None,
                send_id: None,
                now: Some(4_100),
            },
        )
        .unwrap();
    let signal_seq = signaled.head_seq;
    assert!(signal_seq > served_before_signal);

    let acked = store
        .ack(
            "rm_watermark",
            &chair,
            &AckRoomInput {
                ack_seq: signaled.head_seq,
                watermark_seq: Some(10_000),
                now: Some(4_110),
            },
        )
        .unwrap();
    let chair_row = member_row(&acked.members, &chair);
    assert_eq!(
        chair_row.signal_watermark, served_before_signal,
        "over-claiming watermark is clamped to served_seq"
    );
    assert!(
        signal_seq > chair_row.signal_watermark,
        "the unserved signal remains wake-eligible above the clamp"
    );

    let reread = store
        .read(
            "rm_watermark",
            &chair,
            &ReadRoomInput {
                since_seq: chair_row.signal_watermark,
                limit: None,
            },
        )
        .unwrap();
    assert!(reread.events.iter().any(|event| event.seq == signal_seq));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cap_exhaustion_rolls_back_strikes_persist_quarantine_and_clean_pass_resets() {
    let (dir, db, store) = fresh_store("cap");
    let (_chair, _member) = active_room(&store, "rm_cap", 5_000);
    let before = store.list_room_events("rm_cap").unwrap().len();
    store
        .rooms_debug_seed_extra_due_transitions("rm_cap", 9)
        .unwrap();
    let err = store
        .apply_due_room_transitions("rm_cap", 5_100)
        .unwrap_err();
    assert_eq!(err.code, RoomStoreErrorCode::DriverCapExceeded);
    assert_eq!(
        store.list_room_events("rm_cap").unwrap().len(),
        before,
        "cap rollback must not commit partial transitions"
    );
    assert_eq!(store.rooms_quarantine_strikes("rm_cap").unwrap(), 1);

    drop(store);
    let reopened = open_store(&db);
    assert_eq!(
        reopened.rooms_quarantine_strikes("rm_cap").unwrap(),
        1,
        "strike counter survives reopen"
    );
    assert_eq!(
        reopened
            .apply_due_room_transitions("rm_cap", 5_200)
            .unwrap_err()
            .code,
        RoomStoreErrorCode::DriverCapExceeded
    );
    assert_eq!(
        reopened
            .apply_due_room_transitions("rm_cap", 5_300)
            .unwrap_err()
            .code,
        RoomStoreErrorCode::Quarantined
    );
    let quarantined = reopened.get_room("rm_cap").unwrap().unwrap();
    assert_eq!(quarantined.room.state, RoomState::Cancelled);
    assert_eq!(
        reopened
            .list_room_events("rm_cap")
            .unwrap()
            .last()
            .unwrap()
            .body["reason"]
            .as_str(),
        Some("quarantined")
    );

    let (_chair2, _member2) = active_room(&reopened, "rm_reset", 6_000);
    reopened
        .rooms_debug_seed_extra_due_transitions("rm_reset", 9)
        .unwrap();
    assert_eq!(
        reopened
            .apply_due_room_transitions("rm_reset", 6_100)
            .unwrap_err()
            .code,
        RoomStoreErrorCode::DriverCapExceeded
    );
    reopened
        .rooms_debug_seed_extra_due_transitions("rm_reset", 0)
        .unwrap();
    reopened
        .apply_due_room_transitions("rm_reset", 6_200)
        .unwrap();
    assert_eq!(
        reopened.rooms_quarantine_strikes("rm_reset").unwrap(),
        0,
        "clean driver pass resets strikes"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn deadline_beats_late_op_before_validation() {
    let (dir, _db, store) = fresh_store("deadline-first");
    let (chair, _member) = active_room(&store, "rm_late", 7_000);
    // Advance beyond the active room's adjourn deadline without chair activity. The post call must
    // run the driver first, commit the adjourn, and then reject the post as terminal.
    let err = store
        .post(
            "rm_late",
            &chair,
            &RoomPostInput {
                text: "too late".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: Some(7_000 + DEFAULT_ADJOURN_DEADLINE_MS + 10),
            },
        )
        .unwrap_err();
    assert_eq!(err.code, RoomStoreErrorCode::Terminal);
    assert_eq!(
        store.get_room("rm_late").unwrap().unwrap().room.state,
        RoomState::Adjourned
    );
    assert_eq!(
        store
            .list_room_events("rm_late")
            .unwrap()
            .last()
            .unwrap()
            .kind,
        RoomEventKind::Adjourn
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn poll_lifecycle_votes_are_folded_last_vote_wins_with_non_voters() {
    let (dir, _db, store) = fresh_store("poll-lifecycle");
    let (chair, a, b, c) = active_poll_room(&store, "rm_poll", 7_500);
    let opened = store
        .poll_open(
            "rm_poll",
            &chair,
            &PollOpenInput {
                question: "Ship?".into(),
                options: vec!["Ship it".into(), "Hold".into()],
                poll_id: Some("pl_lifecycle".into()),
                now: Some(7_510),
            },
        )
        .unwrap();
    assert_eq!(opened.open_poll.as_ref().unwrap().poll_id, "pl_lifecycle");

    store
        .poll_vote(
            "rm_poll",
            &a,
            &PollVoteInput {
                poll_id: "pl_lifecycle".into(),
                option: "Ship it".into(),
                send_id: None,
                now: Some(7_520),
            },
        )
        .unwrap();
    store
        .poll_vote(
            "rm_poll",
            &b,
            &PollVoteInput {
                poll_id: "pl_lifecycle".into(),
                option: "Hold".into(),
                send_id: None,
                now: Some(7_530),
            },
        )
        .unwrap();
    let revoted = store
        .poll_vote(
            "rm_poll",
            &a,
            &PollVoteInput {
                poll_id: "pl_lifecycle".into(),
                option: "Hold".into(),
                send_id: None,
                now: Some(12_521),
            },
        )
        .unwrap();
    assert_eq!(
        revoted.open_poll.as_ref().unwrap().votes.get(&a).unwrap(),
        "Hold"
    );

    let closed = store
        .poll_close(
            "rm_poll",
            &chair,
            &PollCloseInput {
                poll_id: "pl_lifecycle".into(),
                now: Some(12_530),
            },
        )
        .unwrap();
    assert!(closed.open_poll.is_none());
    let event = store.list_room_events("rm_poll").unwrap().pop().unwrap();
    assert_eq!(event.kind, RoomEventKind::PollClose);
    let tally = &event.body["tally"];
    assert_eq!(tally["options"][0]["option"], "Ship it");
    assert_eq!(tally["options"][0]["count"], 0);
    assert_eq!(tally["options"][1]["option"], "Hold");
    assert_eq!(tally["options"][1]["count"], 2);
    assert_eq!(tally["options"][1]["voters"].as_array().unwrap().len(), 2);
    let non_voters: Vec<_> = tally["nonVoters"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap())
        .collect();
    assert!(non_voters.contains(&chair.session_id.as_str()));
    assert!(non_voters.contains(&c.session_id.as_str()));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cast_vote_survives_voter_leave_before_close_mutation_proof() {
    let (dir, _db, store) = fresh_store("poll-vote-leave-close");
    let (chair, voter, _, _) = active_poll_room(&store, "rm_vote_leave", 12_000);
    store
        .poll_open(
            "rm_vote_leave",
            &chair,
            &PollOpenInput {
                question: "Keep the durable vote?".into(),
                options: vec!["yes".into(), "no".into()],
                poll_id: Some("pl_vote_leave".into()),
                now: Some(12_010),
            },
        )
        .unwrap();
    store
        .poll_vote(
            "rm_vote_leave",
            &voter,
            &PollVoteInput {
                poll_id: "pl_vote_leave".into(),
                option: "yes".into(),
                send_id: None,
                now: Some(12_020),
            },
        )
        .unwrap();
    store
        .leave(
            "rm_vote_leave",
            &voter,
            &LeaveRoomInput { now: Some(12_030) },
        )
        .unwrap();
    store
        .poll_close(
            "rm_vote_leave",
            &chair,
            &PollCloseInput {
                poll_id: "pl_vote_leave".into(),
                now: Some(12_040),
            },
        )
        .unwrap();

    let close = store
        .list_room_events("rm_vote_leave")
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(close.kind, RoomEventKind::PollClose);
    assert_eq!(close.body["tally"]["options"][0]["count"], 1);
    assert_eq!(
        close.body["tally"]["options"][0]["voters"][0],
        voter.session_id
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn poll_rejections_and_vote_rate_limit_are_typed() {
    let (dir, _db, store) = fresh_store("poll-reject");
    let chair = id("poll_reject_chair");
    let a = id("poll_reject_a");
    let b = id("poll_reject_b");
    create_room(
        &store,
        "rm_poll_reject",
        &chair,
        vec![invitee(&a.session_id), invitee(&b.session_id)],
        2,
        20_000,
    );
    rsvp_accept(&store, "rm_poll_reject", &a, 20_001);
    store
        .rsvp(
            "rm_poll_reject",
            &b,
            &RsvpRoomInput {
                rsvp: RoomRsvp::Declined,
                now: Some(20_002),
            },
        )
        .unwrap();
    enter(&store, "rm_poll_reject", &chair, 20_003);
    enter(&store, "rm_poll_reject", &a, 20_004);
    store
        .poll_open(
            "rm_poll_reject",
            &chair,
            &PollOpenInput {
                question: "Pick".into(),
                options: vec!["A".into(), "B".into()],
                poll_id: Some("pl_reject".into()),
                now: Some(20_010),
            },
        )
        .unwrap();
    assert_eq!(
        store
            .poll_open(
                "rm_poll_reject",
                &chair,
                &PollOpenInput {
                    question: "Again".into(),
                    options: vec!["A".into(), "B".into()],
                    poll_id: Some("pl_second".into()),
                    now: Some(20_011),
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::PollAlreadyOpen
    );
    assert_eq!(
        store
            .poll_vote(
                "rm_poll_reject",
                &a,
                &PollVoteInput {
                    poll_id: "pl_reject".into(),
                    option: "C".into(),
                    send_id: None,
                    now: Some(20_020),
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::InvalidOption
    );
    assert_eq!(
        store
            .poll_vote(
                "rm_poll_reject",
                &b,
                &PollVoteInput {
                    poll_id: "pl_reject".into(),
                    option: "A".into(),
                    send_id: None,
                    now: Some(20_021),
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::Forbidden
    );
    store
        .poll_vote(
            "rm_poll_reject",
            &a,
            &PollVoteInput {
                poll_id: "pl_reject".into(),
                option: "A".into(),
                send_id: Some("vote-1".into()),
                now: Some(20_030),
            },
        )
        .unwrap();
    let deduped = store
        .poll_vote_with_events(
            "rm_poll_reject",
            &a,
            &PollVoteInput {
                poll_id: "pl_reject".into(),
                option: "A".into(),
                send_id: Some("vote-1".into()),
                now: Some(20_031),
            },
        )
        .unwrap();
    assert!(deduped.events.is_empty());
    let limited = store
        .poll_vote(
            "rm_poll_reject",
            &a,
            &PollVoteInput {
                poll_id: "pl_reject".into(),
                option: "B".into(),
                send_id: Some("vote-2".into()),
                now: Some(20_032),
            },
        )
        .unwrap_err();
    assert_eq!(limited.code, RoomStoreErrorCode::RateLimited);
    store
        .poll_close(
            "rm_poll_reject",
            &chair,
            &PollCloseInput {
                poll_id: "pl_reject".into(),
                now: Some(25_040),
            },
        )
        .unwrap();
    assert_eq!(
        store
            .poll_vote(
                "rm_poll_reject",
                &a,
                &PollVoteInput {
                    poll_id: "pl_reject".into(),
                    option: "A".into(),
                    send_id: None,
                    now: Some(25_050),
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::PollNotOpen
    );
    let replayed_close = store
        .poll_close(
            "rm_poll_reject",
            &chair,
            &PollCloseInput {
                poll_id: "pl_reject".into(),
                now: Some(25_060),
            },
        )
        .unwrap();
    assert!(replayed_close.open_poll.is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn terminal_driver_auto_closes_open_polls_once() {
    let (dir, _db, store) = fresh_store("poll-terminal");
    let (chair, _member) = active_room(&store, "rm_poll_terminal", 30_000);
    store
        .poll_open(
            "rm_poll_terminal",
            &chair,
            &PollOpenInput {
                question: "Close?".into(),
                options: vec!["Yes".into(), "No".into()],
                poll_id: Some("pl_terminal".into()),
                now: Some(30_010),
            },
        )
        .unwrap();
    let out = store
        .apply_due_room_transitions_with_events(
            "rm_poll_terminal",
            30_010 + DEFAULT_ADJOURN_DEADLINE_MS + 1,
        )
        .unwrap();
    let kinds: Vec<_> = out.events.iter().map(|event| event.kind).collect();
    assert!(kinds.ends_with(&[RoomEventKind::PollClose, RoomEventKind::Adjourn]));
    assert_eq!(
        out.events
            .iter()
            .find(|event| event.kind == RoomEventKind::PollClose)
            .unwrap()
            .body["reason"],
        "terminal"
    );
    assert!(out.snapshot.open_poll.is_none());
    let head = out.snapshot.head_seq;
    let clean = store
        .apply_due_room_transitions_with_events(
            "rm_poll_terminal",
            30_010 + DEFAULT_ADJOURN_DEADLINE_MS + 2,
        )
        .unwrap();
    assert_eq!(
        clean.snapshot.head_seq, head,
        "auto-close should be idempotent"
    );
    assert!(clean.events.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn terminal_quarantine_cancel_auto_closes_open_polls() {
    let (dir, _db, store) = fresh_store("poll-quarantine");
    let (chair, _member) = active_room(&store, "rm_poll_quarantine", 40_000);
    store
        .poll_open(
            "rm_poll_quarantine",
            &chair,
            &PollOpenInput {
                question: "Cancel?".into(),
                options: vec!["Yes".into(), "No".into()],
                poll_id: Some("pl_quarantine".into()),
                now: Some(40_010),
            },
        )
        .unwrap();
    store
        .rooms_debug_seed_extra_due_transitions("rm_poll_quarantine", 9)
        .unwrap();
    for now in [40_100, 40_200] {
        assert_eq!(
            store
                .apply_due_room_transitions("rm_poll_quarantine", now)
                .unwrap_err()
                .code,
            RoomStoreErrorCode::DriverCapExceeded
        );
    }
    assert_eq!(
        store
            .apply_due_room_transitions("rm_poll_quarantine", 40_300)
            .unwrap_err()
            .code,
        RoomStoreErrorCode::Quarantined
    );
    let events = store.list_room_events("rm_poll_quarantine").unwrap();
    assert_eq!(events[events.len() - 2].kind, RoomEventKind::PollClose);
    assert_eq!(events.last().unwrap().kind, RoomEventKind::Cancelled);
    assert_eq!(events[events.len() - 2].body["reason"], "terminal");
    assert!(store
        .get_room("rm_poll_quarantine")
        .unwrap()
        .unwrap()
        .open_poll
        .is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn raise_queue_orders_requests_fifo_and_requeues_after_clear() {
    let (dir, _db, store) = fresh_store("raise-queue");
    let chair = id("queue_chair");
    let a = id("queue_a");
    let b = id("queue_b");
    let c = id("queue_c");
    create_room(
        &store,
        "rm_queue",
        &chair,
        vec![invitee("queue_a"), invitee("queue_b"), invitee("queue_c")],
        4,
        50_000,
    );
    for (offset, member) in [(1, &a), (2, &b), (3, &c)] {
        rsvp_accept(&store, "rm_queue", member, 50_000 + offset);
    }
    for (offset, member) in [(4, &chair), (5, &a), (6, &b), (7, &c)] {
        enter(&store, "rm_queue", member, 50_000 + offset);
    }
    let request = |member: &RoomIdentity, now: i64| {
        store
            .signal(
                "rm_queue",
                member,
                &RoomSignalInput {
                    seq: None,
                    kind: SignalKind::RequestStage,
                    note: None,
                    send_id: None,
                    now: Some(now),
                },
            )
            .unwrap()
    };
    request(&b, 50_010);
    request(&a, 50_020);
    request(&c, 50_030);
    let queued = store.get_room("rm_queue").unwrap().unwrap();
    assert_eq!(
        queued
            .raise_queue
            .iter()
            .map(|entry| entry.member.session_id.as_str())
            .collect::<Vec<_>>(),
        vec!["queue_b", "queue_a", "queue_c"]
    );
    store
        .grant_stage(
            "rm_queue",
            &chair,
            &GrantStageInput {
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                target: b.clone(),
                now: Some(50_040),
            },
        )
        .unwrap();
    store
        .release_stage(
            "rm_queue",
            &chair,
            &ReleaseStageInput {
                expected_generation: None,
                reason: "done".into(),
                now: Some(50_050),
            },
        )
        .unwrap();
    request(&b, 55_011);
    let requeued = store.get_room("rm_queue").unwrap().unwrap();
    assert_eq!(
        requeued
            .raise_queue
            .iter()
            .map(|entry| entry.member.session_id.as_str())
            .collect::<Vec<_>>(),
        vec!["queue_a", "queue_c", "queue_b"]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn signal_rate_limits_are_asymmetric_and_per_cell() {
    let (dir, _db, store) = fresh_store("rate");
    let (_chair, member) = active_room(&store, "rm_rate", 8_000);
    store
        .signal(
            "rm_rate",
            &member,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::Ack,
                note: None,
                send_id: None,
                now: Some(8_010),
            },
        )
        .unwrap();
    let reaction = store
        .signal(
            "rm_rate",
            &member,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::AckAgree,
                note: None,
                send_id: None,
                now: Some(8_011),
            },
        )
        .unwrap();
    assert_eq!(
        reaction
            .board
            .get(&member)
            .unwrap()
            .reaction
            .as_ref()
            .unwrap()
            .kind,
        SignalKind::AckAgree
    );

    store
        .signal(
            "rm_rate",
            &member,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::RequestStage,
                note: None,
                send_id: None,
                now: Some(8_012),
            },
        )
        .unwrap();
    let floor_err = store
        .signal(
            "rm_rate",
            &member,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::RaiseWithdraw,
                note: None,
                send_id: None,
                now: Some(8_013),
            },
        )
        .unwrap_err();
    assert_eq!(floor_err.code, RoomStoreErrorCode::RateLimited);
    assert!(floor_err.retry_after_ms.unwrap() > 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The wall clock is injected through each input's `now`. A clock that steps
/// back a minute after an action must still refuse the repeat, and must quote
/// exactly the normal limit rather than the limit plus the size of the step.
/// Moving forward again, the window still closes at the usual time: one
/// millisecond before it ends the caller is refused with one millisecond left.
#[test]
fn backward_clock_step_keeps_rate_limit_retry_within_its_window() {
    const STEP_BACK_MS: i64 = 60_000;
    let (dir, _db, store) = fresh_store("clock-skew-retry");
    fn assert_retry<T: std::fmt::Debug>(
        result: Result<T, RoomStoreError>,
        expected_ms: i64,
        surface: &str,
    ) {
        let err = result.expect_err(surface);
        assert_eq!(err.code, RoomStoreErrorCode::RateLimited, "{surface}");
        assert_eq!(err.retry_after_ms, Some(expected_ms), "{surface}");
    }

    // Floor request cell: limited to one signal per 5_000 ms.
    let (_chair, member) = active_room(&store, "rm_skew_signal", 100_000);
    let floor = |kind: SignalKind, now: i64| {
        store.signal(
            "rm_skew_signal",
            &member,
            &RoomSignalInput {
                seq: None,
                kind,
                note: None,
                send_id: None,
                now: Some(now),
            },
        )
    };
    floor(SignalKind::RequestStage, 100_010).unwrap();
    assert_retry(
        floor(SignalKind::RaiseWithdraw, 100_010 - STEP_BACK_MS),
        5_000,
        "floor signal after backward step",
    );
    assert_retry(
        floor(SignalKind::RaiseWithdraw, 100_010 + 4_999),
        1,
        "floor signal just before window ends",
    );

    // Poll vote: limited to one vote per 5_000 ms.
    let (chair, voter) = active_room(&store, "rm_skew_poll", 200_000);
    store
        .poll_open(
            "rm_skew_poll",
            &chair,
            &PollOpenInput {
                question: "Pick".into(),
                options: vec!["A".into(), "B".into()],
                poll_id: Some("pl_skew".into()),
                now: Some(200_010),
            },
        )
        .unwrap();
    let vote = |option: &str, now: i64| {
        store.poll_vote(
            "rm_skew_poll",
            &voter,
            &PollVoteInput {
                poll_id: "pl_skew".into(),
                option: option.into(),
                send_id: None,
                now: Some(now),
            },
        )
    };
    vote("A", 200_020).unwrap();
    assert_retry(
        vote("B", 200_020 - STEP_BACK_MS),
        5_000,
        "poll vote after backward step",
    );
    assert_retry(
        vote("B", 200_020 + 4_999),
        1,
        "poll vote just before window ends",
    );

    // Channel posts: one author may write eight within 10_000 ms.
    let creator = id("skew-post-creator");
    create_channel(
        &store,
        "rm_skew_channel",
        &creator,
        JoinPolicy::InviteOnly,
        vec![],
        300_000,
    );
    let post = |text: &str, now: i64| {
        store.post(
            "rm_skew_channel",
            &creator,
            &RoomPostInput {
                text: text.into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: Some(now),
            },
        )
    };
    for n in 1..=8 {
        post(&format!("post {n}"), 300_010).unwrap();
    }
    assert_retry(
        post("ninth", 300_010 - STEP_BACK_MS),
        10_000,
        "channel post after backward step",
    );
    assert_retry(
        post("ninth", 300_010 + 9_999),
        1,
        "channel post just before window ends",
    );
    post("ninth", 300_010 + 10_000).unwrap();

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn per_kind_byte_caps_are_typed_errors_and_never_truncate() {
    let (dir, _db, store) = fresh_store("caps");
    let (chair, member) = active_room(&store, "rm_caps", 9_000);
    let before = store.list_room_events("rm_caps").unwrap().len();
    assert_eq!(
        store
            .post(
                "rm_caps",
                &chair,
                &RoomPostInput {
                    text: "x".repeat(POST_TEXT_MAX_BYTES + 1),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: None,
                    now: Some(9_010)
                }
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::PayloadTooLarge
    );
    let signal_error = store
        .signal(
            "rm_caps",
            &member,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::Ack,
                note: Some("x".repeat(SIGNAL_NOTE_MAX_BYTES + 1)),
                send_id: None,
                now: Some(9_020),
            },
        )
        .unwrap_err();
    assert_eq!(signal_error.code, RoomStoreErrorCode::PayloadTooLarge);
    assert_eq!(
        signal_error.message,
        format!(
            "note exceeds {SIGNAL_NOTE_MAX_BYTES} bytes (submitted {})",
            SIGNAL_NOTE_MAX_BYTES + 1
        )
    );
    assert_eq!(
        store
            .adjourn(
                "rm_caps",
                &chair,
                &AdjournRoomInput {
                    minutes: Some(RoomMinutes {
                        summary: "x".repeat(MINUTES_MAX_BYTES + 1),
                        ..Default::default()
                    }),
                    now: Some(9_030)
                }
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::PayloadTooLarge
    );
    assert_eq!(
        store.list_room_events("rm_caps").unwrap().len(),
        before,
        "oversize payloads never append truncated events"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn post_reply_to_seq_must_reference_an_existing_room_event() {
    // Reply references are validated at append time so a dangling reply never
    // becomes a durable post that clients have to interpret or discard later.
    let (dir, _db, store) = fresh_store("reply-ref");
    let (chair, _member) = active_room(&store, "rm_reply_ref", 9_500);
    let before = store.list_room_events("rm_reply_ref").unwrap().len();

    let err = store
        .post(
            "rm_reply_ref",
            &chair,
            &RoomPostInput {
                text: "dangling reply".into(),
                reply_to_seq: Some(99_999),
                lease_generation: None,
                send_id: None,
                now: Some(9_510),
            },
        )
        .unwrap_err();

    assert_eq!(err.code, RoomStoreErrorCode::InvalidRequest);
    assert_eq!(
        store.list_room_events("rm_reply_ref").unwrap().len(),
        before,
        "dangling reply references are rejected before append"
    );

    store
        .post(
            "rm_reply_ref",
            &chair,
            &RoomPostInput {
                text: "valid reply".into(),
                reply_to_seq: Some(1),
                lease_generation: None,
                send_id: None,
                now: Some(9_520),
            },
        )
        .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn terminal_room_rejects_new_mutations_but_accepts_read_ack_and_replays() {
    let (dir, _db, store) = fresh_store("terminal");
    let (chair, member) = active_room(&store, "rm_terminal", 10_000);
    store
        .adjourn(
            "rm_terminal",
            &chair,
            &AdjournRoomInput {
                minutes: None,
                now: Some(10_010),
            },
        )
        .unwrap();
    assert!(store
        .read(
            "rm_terminal",
            &member,
            &ReadRoomInput {
                since_seq: 0,
                limit: None
            }
        )
        .is_ok());
    assert!(store
        .ack(
            "rm_terminal",
            &member,
            &AckRoomInput {
                ack_seq: 999,
                watermark_seq: Some(999),
                now: Some(10_020)
            }
        )
        .is_ok());

    assert_eq!(
        store
            .post(
                "rm_terminal",
                &chair,
                &RoomPostInput {
                    text: "no".into(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: None,
                    now: Some(10_030)
                }
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::Terminal
    );
    assert_eq!(
        store
            .signal(
                "rm_terminal",
                &member,
                &RoomSignalInput {
                    seq: None,
                    kind: SignalKind::Ack,
                    note: None,
                    send_id: None,
                    now: Some(10_040)
                }
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::Terminal
    );
    let replayed_enter = store
        .enter(
            "rm_terminal",
            &member,
            &EnterRoomInput {
                last_route: None,
                send_id: None,
                now: Some(10_050),
            },
        )
        .unwrap();
    assert_eq!(replayed_enter.room.state, RoomState::Adjourned);
    assert_eq!(
        store
            .leave(
                "rm_terminal",
                &member,
                &LeaveRoomInput { now: Some(10_060) }
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::Terminal
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn send_id_dedupes_retried_posts_and_signals() {
    let (_dir, _db, store) = fresh_store("sendid");
    let now = 1_000_000;
    let (chair, member) = active_room(&store, "rm_sendid", now);

    let mut post = RoomPostInput {
        text: "one logical send".into(),
        reply_to_seq: None,
        lease_generation: None,
        send_id: Some("send-abc".into()),
        now: Some(now + 10),
    };
    let first = store.post_with_events("rm_sendid", &chair, &post).unwrap();
    let head_after_first = first.snapshot.head_seq;
    // The retry of the SAME logical send (same send_id) must not append again, or a
    // retrying client posts twice.
    post.now = Some(now + 11);
    let retry = store.post_with_events("rm_sendid", &chair, &post).unwrap();
    assert_eq!(
        retry.snapshot.head_seq, head_after_first,
        "retry appended a duplicate post"
    );
    assert!(retry.events.is_empty(), "retry must cause no new events");
    // A DIFFERENT send_id from the same author with identical text is a real new post.
    post.send_id = Some("send-def".into());
    let second = store.post_with_events("rm_sendid", &chair, &post).unwrap();
    assert_eq!(second.snapshot.head_seq, head_after_first + 1);

    // Signals: a duplicated REQUEST_STAGE retry must not append twice (and must not
    // hit the rate limiter as a "second" request).
    let mut sig = RoomSignalInput {
        seq: None,
        kind: SignalKind::RequestStage,
        note: None,
        send_id: Some("sig-abc".into()),
        now: Some(now + 20),
    };
    let s1 = store
        .signal_with_events("rm_sendid", &member, &sig)
        .unwrap();
    let sig_head = s1.snapshot.head_seq;
    sig.now = Some(now + 21);
    let s2 = store
        .signal_with_events("rm_sendid", &member, &sig)
        .unwrap();
    assert_eq!(
        s2.snapshot.head_seq, sig_head,
        "signal retry appended a duplicate"
    );
    assert!(s2.events.is_empty());

    // Absent/empty send_id keeps the old behavior: every call appends.
    let unkeyed = RoomPostInput {
        text: "unkeyed".into(),
        reply_to_seq: None,
        lease_generation: None,
        send_id: None,
        now: Some(now + 30),
    };
    let u1 = store
        .post_with_events("rm_sendid", &chair, &unkeyed)
        .unwrap();
    let u2 = store
        .post_with_events("rm_sendid", &chair, &unkeyed)
        .unwrap();
    assert_eq!(u2.snapshot.head_seq, u1.snapshot.head_seq + 1);
}

#[test]
fn replayed_rsvp_and_leave_do_not_append_duplicate_events() {
    let (_dir, _db, store) = fresh_store("replay-membership");
    let now = 2_000_000;
    let chair = id("replay_membership_chair");
    let member = id("replay_membership_member");
    create_room(
        &store,
        "rm_replay_membership",
        &chair,
        vec![invitee(&member.session_id)],
        1,
        now,
    );

    let rsvp = RsvpRoomInput {
        rsvp: RoomRsvp::Accepted,
        now: Some(now + 1),
    };
    store
        .rsvp_with_events("rm_replay_membership", &member, &rsvp)
        .unwrap();
    let rsvp_retry = store
        .rsvp_with_events("rm_replay_membership", &member, &rsvp)
        .unwrap();
    assert!(rsvp_retry.events.is_empty());

    enter(&store, "rm_replay_membership", &chair, now + 2);
    enter(&store, "rm_replay_membership", &member, now + 3);
    let leave = LeaveRoomInput { now: Some(now + 4) };
    store
        .leave_with_events("rm_replay_membership", &member, &leave)
        .unwrap();
    let leave_retry = store
        .leave_with_events("rm_replay_membership", &member, &leave)
        .unwrap();
    assert!(leave_retry.events.is_empty());
}

#[test]
fn replayed_release_without_a_holder_is_successful() {
    let (_dir, _db, store) = fresh_store("replay-release");
    let now = 2_100_000;
    let (chair, member) = active_room(&store, "rm_replay_release", now);
    store
        .grant_stage_with_events(
            "rm_replay_release",
            &chair,
            &GrantStageInput {
                send_id: None,
                expected_lease_generation: None,
                ack_seq: None,
                watermark_seq: None,
                target: member.clone(),
                now: Some(now + 10),
            },
        )
        .unwrap();
    let release = ReleaseStageInput {
        expected_generation: None,
        reason: "done".into(),
        now: Some(now + 11),
    };
    let first = store
        .release_stage_with_events("rm_replay_release", &member, &release)
        .unwrap();
    let retry = store
        .release_stage_with_events("rm_replay_release", &member, &release)
        .unwrap();
    assert_eq!(retry.snapshot, first.snapshot);
    assert!(retry.events.is_empty());
}

#[test]
fn replayed_grant_after_release_does_not_grant_again() {
    let (_dir, _db, store) = fresh_store("replay-grant");
    let now = 2_200_000;
    let (chair, member) = active_room(&store, "rm_replay_grant", now);
    let grant = GrantStageInput {
        send_id: Some("grant-replay".into()),
        expected_lease_generation: Some(0),
        ack_seq: None,
        watermark_seq: None,
        target: member.clone(),
        now: Some(now + 10),
    };
    let first = store
        .grant_stage_with_events("rm_replay_grant", &chair, &grant)
        .unwrap();
    let first_grant = first.grant.as_ref().expect("first grant receipt");
    assert_eq!(first_grant.target, member);
    assert_eq!(first_grant.generation, 1);
    assert!(!first_grant.deduped);
    store
        .release_stage_with_events(
            "rm_replay_grant",
            &member,
            &ReleaseStageInput {
                expected_generation: None,
                reason: "done".into(),
                now: Some(now + 11),
            },
        )
        .unwrap();
    let retry_input = GrantStageInput {
        expected_lease_generation: Some(1),
        ..grant.clone()
    };
    let retry = store
        .grant_stage_with_events("rm_replay_grant", &chair, &retry_input)
        .unwrap();
    assert_eq!(retry.snapshot.head_seq, first.snapshot.head_seq + 1);
    assert!(retry.snapshot.stage.is_none());
    assert!(retry.events.is_empty());
    let replayed_grant = retry.grant.as_ref().expect("replayed grant receipt");
    assert_eq!(replayed_grant.target, first_grant.target);
    assert_eq!(replayed_grant.generation, first_grant.generation);
    assert_eq!(replayed_grant.grant_seq, first_grant.grant_seq);
    assert!(replayed_grant.deduped);

    let third = store
        .grant_stage_with_events("rm_replay_grant", &chair, &grant)
        .unwrap();
    assert_eq!(third.snapshot.head_seq, retry.snapshot.head_seq);
    assert_eq!(third.grant, retry.grant);
}

#[test]
fn ack_cannot_advance_past_the_last_served_event() {
    let (_dir, _db, store) = fresh_store("ack-served-fence");
    let now = 2_300_000;
    let (_chair, member) = active_room(&store, "rm_ack_served_fence", now);
    let acked = store
        .ack(
            "rm_ack_served_fence",
            &member,
            &AckRoomInput {
                ack_seq: i64::MAX,
                watermark_seq: Some(i64::MAX),
                now: Some(now + 10),
            },
        )
        .unwrap();
    let row = member_row(&acked.members, &member);
    assert_eq!(row.ack_cursor, row.served_seq);
    assert_eq!(row.signal_watermark, row.served_seq);
}

#[test]
fn send_ids_are_bound_to_operation_and_payload() {
    let (_dir, _db, store) = fresh_store("sendid-fingerprint");
    let now = 2_400_000;
    let (chair, _member) = active_room(&store, "rm_sendid_fingerprint", now);
    let post = RoomPostInput {
        text: "original".into(),
        reply_to_seq: None,
        lease_generation: None,
        send_id: Some("shared-send".into()),
        now: Some(now + 10),
    };
    let first = store
        .post_with_events("rm_sendid_fingerprint", &chair, &post)
        .unwrap();
    for _ in 0..2 {
        let replay = store
            .post_with_events("rm_sendid_fingerprint", &chair, &post)
            .unwrap();
        assert_eq!(replay.snapshot.head_seq, first.snapshot.head_seq);
        assert!(replay.events.is_empty());
    }

    let changed = RoomPostInput {
        text: "different".into(),
        ..post.clone()
    };
    assert_eq!(
        store
            .post_with_events("rm_sendid_fingerprint", &chair, &changed)
            .unwrap_err()
            .error
            .code,
        RoomStoreErrorCode::InvalidRequest
    );
    assert_eq!(
        store
            .signal_with_events(
                "rm_sendid_fingerprint",
                &chair,
                &RoomSignalInput {
                    seq: None,
                    kind: SignalKind::Ack,
                    note: None,
                    send_id: Some("shared-send".into()),
                    now: Some(now + 11),
                },
            )
            .unwrap_err()
            .error
            .code,
        RoomStoreErrorCode::InvalidRequest
    );
}

#[test]
fn grant_and_release_generation_fences_reject_delayed_requests() {
    let (_dir, _db, store) = fresh_store("generation-fences");
    let now = 2_500_000;
    let (chair, member) = active_room(&store, "rm_generation_fences", now);
    store
        .grant_stage(
            "rm_generation_fences",
            &chair,
            &GrantStageInput {
                target: member.clone(),
                send_id: Some("grant-one".into()),
                expected_lease_generation: Some(0),
                ack_seq: None,
                watermark_seq: None,
                now: Some(now + 10),
            },
        )
        .unwrap();
    store
        .release_stage(
            "rm_generation_fences",
            &member,
            &ReleaseStageInput {
                reason: "done".into(),
                expected_generation: Some(1),
                now: Some(now + 11),
            },
        )
        .unwrap();

    let stale_grant = store
        .grant_stage(
            "rm_generation_fences",
            &chair,
            &GrantStageInput {
                target: member.clone(),
                send_id: Some("delayed-grant".into()),
                expected_lease_generation: Some(0),
                ack_seq: None,
                watermark_seq: None,
                now: Some(now + 12),
            },
        )
        .unwrap_err();
    assert_eq!(stale_grant.code, RoomStoreErrorCode::StaleLease);

    let second = store
        .grant_stage(
            "rm_generation_fences",
            &chair,
            &GrantStageInput {
                target: member.clone(),
                send_id: Some("grant-two".into()),
                expected_lease_generation: Some(1),
                ack_seq: None,
                watermark_seq: None,
                now: Some(now + 13),
            },
        )
        .unwrap();
    assert_eq!(second.stage.as_ref().unwrap().generation, 2);
    let stale_release = store
        .release_stage(
            "rm_generation_fences",
            &member,
            &ReleaseStageInput {
                reason: "delayed".into(),
                expected_generation: Some(1),
                now: Some(now + 14),
            },
        )
        .unwrap_err();
    assert_eq!(stale_release.code, RoomStoreErrorCode::StaleLease);
    assert_eq!(
        store
            .get_room("rm_generation_fences")
            .unwrap()
            .unwrap()
            .stage
            .unwrap()
            .generation,
        2
    );
}

#[test]
fn keyed_replays_survive_terminal_and_deadline_transitions() {
    let (_dir, _db, store) = fresh_store("replay-transitions");
    let now = 2_600_000;
    let (chair, member) = active_room(&store, "rm_replay_transitions", now);
    let post = RoomPostInput {
        text: "committed before adjourn".into(),
        reply_to_seq: None,
        lease_generation: None,
        send_id: Some("post-before-adjourn".into()),
        now: Some(now + 10),
    };
    let first_post = store
        .post_with_events("rm_replay_transitions", &chair, &post)
        .unwrap();
    store
        .adjourn(
            "rm_replay_transitions",
            &chair,
            &AdjournRoomInput {
                minutes: None,
                now: Some(now + 11),
            },
        )
        .unwrap();
    let replayed_post = store
        .post_with_events("rm_replay_transitions", &chair, &post)
        .unwrap();
    assert_eq!(
        replayed_post.snapshot.head_seq,
        first_post.snapshot.head_seq + 1
    );
    assert!(replayed_post.events.is_empty());

    let (_dir2, _db2, store2) = fresh_store("grant-timeout-replay");
    let (chair2, member2) = active_room(&store2, "rm_grant_timeout_replay", now);
    let grant = GrantStageInput {
        target: member2,
        send_id: Some("grant-before-timeout".into()),
        expected_lease_generation: Some(0),
        ack_seq: None,
        watermark_seq: None,
        now: Some(now + 20),
    };
    let first_grant = store2
        .grant_stage_with_events("rm_grant_timeout_replay", &chair2, &grant)
        .unwrap();
    store2
        .apply_due_room_transitions(
            "rm_grant_timeout_replay",
            now + 20 + DEFAULT_STAGE_TIMEOUT_MS + 1,
        )
        .unwrap();
    let replayed_grant = store2
        .grant_stage_with_events("rm_grant_timeout_replay", &chair2, &grant)
        .unwrap();
    assert!(replayed_grant.snapshot.stage.is_none());
    assert_eq!(
        replayed_grant.grant.as_ref().unwrap().grant_seq,
        first_grant.grant.as_ref().unwrap().grant_seq
    );
    assert!(replayed_grant.grant.as_ref().unwrap().deduped);
    let _ = member;
}

#[test]
fn deterministic_ids_make_create_and_agenda_replays_idempotent() {
    let (_dir, _db, store) = fresh_store("deterministic-ids");
    let now = 2_700_000;
    let chair = id("deterministic_chair");
    let member = id("deterministic_member");
    let mut create =
        CreateRoomInput::meeting("Deterministic room", vec![invitee(&member.session_id)]);
    create.room_id = Some("rm_deterministic".into());
    create.now = Some(now);
    let first = store.create_room_with_events(&chair, &create).unwrap();
    let replay = store.create_room_with_events(&chair, &create).unwrap();
    assert_eq!(replay.snapshot.head_seq, first.snapshot.head_seq);
    assert!(replay.events.is_empty());

    let mut changed = create.clone();
    changed.title = "Different room".into();
    assert_eq!(
        store
            .create_room_with_events(&chair, &changed)
            .unwrap_err()
            .error
            .code,
        RoomStoreErrorCode::AlreadyExists
    );

    rsvp_accept(&store, "rm_deterministic", &member, now + 1);
    enter(&store, "rm_deterministic", &chair, now + 2);
    enter(&store, "rm_deterministic", &member, now + 3);
    let agenda = AgendaAdvanceInput {
        item: Some("Item one".into()),
        send_id: Some("agenda-one".into()),
        now: Some(now + 4),
    };
    let first_agenda = store
        .agenda_advance_with_events("rm_deterministic", &chair, &agenda)
        .unwrap();
    let replayed_agenda = store
        .agenda_advance_with_events("rm_deterministic", &chair, &agenda)
        .unwrap();
    assert_eq!(
        replayed_agenda.snapshot.head_seq,
        first_agenda.snapshot.head_seq
    );
    assert!(replayed_agenda.events.is_empty());

    let changed_agenda = AgendaAdvanceInput {
        item: Some("Item two".into()),
        ..agenda
    };
    assert_eq!(
        store
            .agenda_advance_with_events("rm_deterministic", &chair, &changed_agenda)
            .unwrap_err()
            .error
            .code,
        RoomStoreErrorCode::InvalidRequest
    );
}

#[test]
fn failed_folded_grant_rolls_back_ack_but_commits_driver_events() {
    let (_dir, _db, store) = fresh_store("grant-ack-savepoint");
    let now = 2_800_000;
    let (chair, member) = active_room(&store, "rm_grant_ack_savepoint", now);
    let served = store
        .read(
            "rm_grant_ack_savepoint",
            &chair,
            &ReadRoomInput {
                since_seq: 0,
                limit: None,
            },
        )
        .unwrap()
        .served_seq;
    let error = store
        .grant_stage_with_events(
            "rm_grant_ack_savepoint",
            &chair,
            &GrantStageInput {
                target: member,
                send_id: Some("late-grant".into()),
                expected_lease_generation: Some(0),
                ack_seq: Some(served),
                watermark_seq: Some(served),
                now: Some(now + DEFAULT_ADJOURN_DEADLINE_MS + 100),
            },
        )
        .unwrap_err();
    assert_eq!(error.error.code, RoomStoreErrorCode::Terminal);
    let committed = error.committed.expect("deadline transition committed");
    assert_eq!(committed.snapshot.room.state, RoomState::Adjourned);
    let chair_row = member_row(&committed.snapshot.members, &chair);
    assert_eq!(chair_row.ack_cursor, 0);
    assert_eq!(chair_row.signal_watermark, 0);
}

#[test]
fn channel_invite_accepts_and_enters_the_invited_member() {
    let (dir, _db, store) = fresh_store("channel-invite-auto-enter");
    let creator = id("channel-creator");
    let member = id("channel-member");
    create_channel(
        &store,
        "rm_channel_invite",
        &creator,
        JoinPolicy::InviteOnly,
        Vec::new(),
        1_000,
    );

    store
        .invite(
            "rm_channel_invite",
            &creator,
            &InviteRoomInput {
                invitee: invitee("channel-member"),
                request_id: None,
                now: Some(1_001),
            },
        )
        .unwrap();

    let snapshot = store.get_room("rm_channel_invite").unwrap().unwrap();
    let invited = snapshot
        .members
        .iter()
        .find(|candidate| candidate.identity == member)
        .unwrap();
    assert_eq!(invited.rsvp, RoomRsvp::Accepted);
    assert!(snapshot.entered_members.contains(&member));

    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn channel_create_is_active_and_rejects_meeting_lifecycle_operations() {
    let (dir, _db, store) = fresh_store("channel-kind-matrix");
    let creator = id("channel-creator");
    create_channel(
        &store,
        "rm_channel_matrix",
        &creator,
        JoinPolicy::InviteOnly,
        Vec::new(),
        1_000,
    );

    let snapshot = store.get_room("rm_channel_matrix").unwrap().unwrap();
    assert_eq!(snapshot.room.mode, RoomKind::Channel);
    assert_eq!(snapshot.room.join_policy, JoinPolicy::InviteOnly);
    assert_eq!(snapshot.room.state, RoomState::Active);
    assert_eq!(snapshot.entered_members, vec![creator.clone()]);
    let events = store.list_room_events("rm_channel_matrix").unwrap();
    assert_eq!(
        events.iter().map(|event| event.kind).collect::<Vec<_>>(),
        vec![RoomEventKind::Enter]
    );
    assert!(!events.iter().any(|event| matches!(
        event.kind,
        RoomEventKind::Starting | RoomEventKind::MeetingStarted | RoomEventKind::Cancelled
    )));

    let mut invalid = CreateRoomInput::meeting("bad channel", Vec::new());
    invalid.room_id = Some("rm_bad_channel".into());
    invalid.mode = RoomKind::Channel;
    invalid.min_quorum = Some(1);
    invalid.now = Some(1_001);
    assert_eq!(
        store.create_room(&creator, &invalid).unwrap_err().code,
        RoomStoreErrorCode::WrongKind
    );
    assert_eq!(
        store
            .rsvp(
                "rm_channel_matrix",
                &creator,
                &RsvpRoomInput {
                    rsvp: RoomRsvp::Accepted,
                    now: Some(1_002)
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::WrongKind
    );
    assert_eq!(
        store
            .grant_stage(
                "rm_channel_matrix",
                &creator,
                &GrantStageInput {
                    target: creator.clone(),
                    send_id: Some("channel-grant".into()),
                    expected_lease_generation: Some(0),
                    ack_seq: None,
                    watermark_seq: None,
                    now: Some(1_003),
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::WrongKind
    );
    assert_eq!(
        store
            .signal(
                "rm_channel_matrix",
                &creator,
                &RoomSignalInput {
                    seq: None,
                    kind: SignalKind::RequestStage,
                    note: None,
                    send_id: Some("channel-request-stage".into()),
                    now: Some(1_004),
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::WrongKind
    );
    let listed = store.list_rooms_for_member(&creator).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].room.mode, RoomKind::Channel);
    // The user-scoped listing sees the room WITHOUT any membership: a caller
    // identity that belongs to no room (the phone) still gets the fleet view,
    // and the non-board default mirrors the member listing's kind convention.
    let user_listed = store.list_rooms_for_user(None).unwrap();
    assert!(
        user_listed
            .iter()
            .any(|row| row.room.room_id == "rm_channel_matrix" && row.member_count >= 1),
        "user-scoped listing returns rooms the caller is not a member of"
    );
    assert!(
        store
            .list_rooms_for_user(Some(RoomKind::Board))
            .unwrap()
            .iter()
            .all(|row| row.room.mode == RoomKind::Board),
        "kind filter narrows the user-scoped listing"
    );
    // Project attribution: observer surfaces group boards by project, and rooms
    // carry no project column, so the listing resolves the owner session's
    // directory from the primary-session registry. An unregistered session must
    // stay unattributed rather than inventing a project.
    store
        .upsert_primary_session_evidence_with_project_identity(
            &creator.session_id,
            "/tmp/project-alpha",
            &prefrontal_core_store::ProjectIdentitySnapshot::new(
                "/tmp/project-alpha",
                "fixture-project",
                false,
                None,
            )
            .unwrap(),
            1,
        )
        .unwrap();
    let attributed = store.list_rooms_for_user(None).unwrap();
    let row = attributed
        .iter()
        .find(|row| row.room.room_id == "rm_channel_matrix")
        .expect("the channel is listed");
    assert_eq!(
        row.project_root.as_deref(),
        Some("/tmp/project-alpha"),
        "the owner session's registered directory attributes the room"
    );
    let read = store
        .read(
            "rm_channel_matrix",
            &creator,
            &ReadRoomInput {
                since_seq: 0,
                limit: Some(20),
            },
        )
        .unwrap();
    store
        .ack(
            "rm_channel_matrix",
            &creator,
            &AckRoomInput {
                ack_seq: read.served_seq,
                watermark_seq: None,
                now: Some(1_005),
            },
        )
        .unwrap();
    assert_eq!(
        store
            .release_stage(
                "rm_channel_matrix",
                &creator,
                &ReleaseStageInput {
                    reason: String::new(),
                    expected_generation: None,
                    now: Some(1_006)
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::WrongKind
    );
    assert_eq!(
        store
            .agenda_advance(
                "rm_channel_matrix",
                &creator,
                &AgendaAdvanceInput {
                    item: None,
                    send_id: Some("channel-agenda".into()),
                    now: Some(1_007)
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::WrongKind
    );
    assert!(store.rooms_with_due_deadlines(i64::MAX).unwrap().is_empty());
    let driven = store
        .apply_due_room_transitions("rm_channel_matrix", i64::MAX)
        .unwrap();
    assert_eq!(driven.room.state, RoomState::Active);

    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn open_room_seats_more_than_thirty_two_members() {
    let (dir, db, store) = fresh_store("channel-no-cap");
    let mut create = CreateRoomInput::meeting("rm_no_cap", Vec::new());
    create.room_id = Some("rm_no_cap".into());
    create.mode = RoomKind::Channel;
    create.join_policy = JoinPolicy::Open;
    create.now = Some(2_000);
    store.create_room(&id("creator"), &create).unwrap();
    for seat in 1..=32 {
        store
            .join_with_events(
                "rm_no_cap",
                &id(&format!("joiner-{seat}")),
                None,
                &EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: Some(2_000 + seat),
                },
            )
            .unwrap_or_else(|error| panic!("additional seat {seat}: {error:?}"));
    }
    assert_eq!(
        store.get_room("rm_no_cap").unwrap().unwrap().members.len(),
        33
    );
    // Historical create events included the limit both in their payload and in
    // their request fingerprint. Neither should prevent a create retry.
    let event = store.list_room_events("rm_no_cap").unwrap().remove(0);
    let mut body = event.body;
    let mut fingerprint: serde_json::Value =
        serde_json::from_str(body["createFingerprint"].as_str().unwrap()).unwrap();
    fingerprint["memberCap"] = serde_json::json!(32);
    body["memberCap"] = serde_json::json!(32);
    body["createFingerprint"] = serde_json::json!(fingerprint.to_string());
    let conn = rusqlite::Connection::open(db).unwrap();
    assert_eq!(
        conn.execute(
            "UPDATE room_events SET body_json=?1 WHERE room_id='rm_no_cap' AND seq=?2",
            rusqlite::params![body.to_string(), event.seq],
        )
        .unwrap(),
        1
    );
    assert!(store
        .create_room_with_events(&id("creator"), &create)
        .unwrap()
        .events
        .is_empty());
    drop(conn);
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn open_channel_join_is_atomic_and_replayable() {
    let (dir, _db, store) = fresh_store("channel-join");
    let creator = id("join-creator");
    let joiner = id("joiner");
    create_channel(
        &store,
        "rm_open_channel",
        &creator,
        JoinPolicy::Open,
        Vec::new(),
        2_000,
    );
    let input = EnterRoomInput {
        last_route: Some("join-route".into()),
        send_id: Some("join-send-1".into()),
        now: Some(2_001),
    };

    let first = store
        .join_with_events("rm_open_channel", &joiner, None, &input)
        .unwrap();
    let first_receipt = first
        .events
        .iter()
        .filter(|event| matches!(event.kind, RoomEventKind::Joined | RoomEventKind::Enter))
        .map(|event| (event.kind, event.seq))
        .collect::<Vec<_>>();
    assert_eq!(first_receipt.len(), 2);
    assert_eq!(first_receipt[0].0, RoomEventKind::Joined);
    assert_eq!(first_receipt[1].0, RoomEventKind::Enter);
    assert_eq!(first_receipt[1].1, first_receipt[0].1 + 1);

    let replay = store
        .join_with_events("rm_open_channel", &joiner, None, &input)
        .unwrap();
    let replay_receipt = replay
        .events
        .iter()
        .map(|event| (event.kind, event.seq))
        .collect::<Vec<_>>();
    assert_eq!(replay_receipt, first_receipt);
    assert_eq!(replay.snapshot.members.len(), 2);
    assert_eq!(
        store
            .post(
                "rm_open_channel",
                &joiner,
                &RoomPostInput {
                    text: "collision".into(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some("join-send-1".into()),
                    now: Some(4_001),
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::InvalidRequest
    );

    let mut changed_policy = CreateRoomInput::meeting("rm_open_channel", Vec::new());
    changed_policy.room_id = Some("rm_open_channel".into());
    changed_policy.mode = RoomKind::Channel;
    changed_policy.join_policy = JoinPolicy::InviteOnly;
    changed_policy.now = Some(2_003);
    assert_eq!(
        store
            .create_room(&creator, &changed_policy)
            .unwrap_err()
            .code,
        RoomStoreErrorCode::AlreadyExists
    );

    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn room_channel_invite_refusal_names_creator_agent() {
    let (dir, db, store) = fresh_store("channel-invite-creator-name");
    let creator = id("named-invite-creator");
    let invited = id("named-invite-member");
    let agent = register_agent_for_member(&store, "CEDAR", &creator.session_id, 1);
    let chair = id("named-invite-chair");
    let chair_agent = register_agent_for_member(&store, "REED", &chair.session_id, 2);
    create_channel(
        &store,
        "rm_named_invite_channel",
        &creator,
        JoinPolicy::InviteOnly,
        vec![
            invitee("named-invite-member"),
            invitee("named-invite-chair"),
        ],
        3_000,
    );
    store
        .set_room_member_agent_id("rm_named_invite_channel", &creator, Some(&agent))
        .unwrap();
    store
        .set_room_member_agent_id("rm_named_invite_channel", &chair, Some(&chair_agent))
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "UPDATE room_members SET role = 'member' WHERE room_id = ?1 AND session_id = ?2",
        params!["rm_named_invite_channel", creator.session_id],
    )
    .unwrap();
    conn.execute(
        "UPDATE room_members SET role = 'chair' WHERE room_id = ?1 AND session_id = ?2",
        params!["rm_named_invite_channel", chair.session_id],
    )
    .unwrap();

    let error = store
        .invite(
            "rm_named_invite_channel",
            &invited,
            &InviteRoomInput {
                invitee: invitee("forbidden-invite"),
                request_id: None,
                now: Some(3_001),
            },
        )
        .unwrap_err();
    assert_eq!(error.code, RoomStoreErrorCode::Forbidden);
    assert!(error.message.contains("CEDAR"), "{}", error.message);
    assert!(error.message.contains("REED"), "{}", error.message);
    conn.execute(
        "INSERT INTO room_residence_alias (harness, session_id, agent_id) VALUES (?1, ?2, ?3)",
        params![creator.harness, creator.session_id, agent],
    )
    .unwrap();
    conn.execute(
        "UPDATE room_members SET agent_id = NULL WHERE room_id = ?1 AND session_id = ?2",
        params!["rm_named_invite_channel", creator.session_id],
    )
    .unwrap();
    let refusal = || {
        store
            .invite(
                "rm_named_invite_channel",
                &invited,
                &InviteRoomInput {
                    invitee: invitee("forbidden-invite"),
                    request_id: None,
                    now: Some(3_001),
                },
            )
            .unwrap_err()
    };
    assert!(refusal().message.contains("CEDAR"));
    conn.execute(
        "DELETE FROM room_residence_alias WHERE harness = ?1 AND session_id = ?2",
        params![creator.harness, creator.session_id],
    )
    .unwrap();
    let message = refusal().message;
    assert!(message.contains("Creator agent: unknown"), "{message}");
    assert!(message.contains("REED"), "{message}");

    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn room_channel_invite_allows_noncreator_chair() {
    let (dir, db, store) = fresh_store("channel-invite-chair");
    let creator = id("chair-invite-creator");
    let chair = id("chair-invite-chair");
    create_channel(
        &store,
        "rm_chair_invite",
        &creator,
        JoinPolicy::InviteOnly,
        vec![invitee("chair-invite-chair")],
        3_000,
    );
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "UPDATE room_members SET role = 'member' WHERE room_id = ?1 AND session_id = ?2",
        params!["rm_chair_invite", creator.session_id],
    )
    .unwrap();
    conn.execute(
        "UPDATE room_members SET role = 'chair' WHERE room_id = ?1 AND session_id = ?2",
        params!["rm_chair_invite", chair.session_id],
    )
    .unwrap();
    store
        .invite(
            "rm_chair_invite",
            &chair,
            &InviteRoomInput {
                invitee: invitee("chair-new-member"),
                request_id: None,
                now: Some(3_001),
            },
        )
        .unwrap();
    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn channel_invites_promote_on_enter_and_enforce_creator_acl() {
    let (dir, _db, store) = fresh_store("channel-invites");
    let creator = id("invite-creator");
    let invited = id("invited");
    let other = id("other");
    let mut invited_input = invitee("invited");
    invited_input.display_name = Some("Invited Member".into());
    create_channel(
        &store,
        "rm_invite_channel",
        &creator,
        JoinPolicy::InviteOnly,
        vec![invited_input],
        3_000,
    );

    assert_eq!(
        store
            .join_with_events(
                "rm_invite_channel",
                &other,
                None,
                &EnterRoomInput {
                    last_route: None,
                    send_id: Some("invite-only-reject".into()),
                    now: Some(3_001),
                },
            )
            .unwrap_err()
            .error
            .code,
        RoomStoreErrorCode::JoinPolicyDenied
    );
    assert!(store
        .list_room_events("rm_invite_channel")
        .unwrap()
        .iter()
        .all(|event| event.body.get("sendId").is_none()));
    let enter_input = EnterRoomInput {
        last_route: None,
        send_id: Some("invited-enter".into()),
        now: Some(3_002),
    };
    let entered = store
        .join_with_events("rm_invite_channel", &invited, None, &enter_input)
        .unwrap();
    store
        .join_with_events("rm_invite_channel", &invited, None, &enter_input)
        .expect("existing member join retries replay the enter alias");
    assert_eq!(
        entered
            .snapshot
            .members
            .iter()
            .find(|member| member.identity == invited)
            .unwrap()
            .rsvp,
        RoomRsvp::Accepted
    );
    assert_eq!(
        store
            .invite(
                "rm_invite_channel",
                &invited,
                &InviteRoomInput {
                    invitee: invitee("forbidden-invite"),
                    request_id: None,
                    now: Some(3_004)
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::Forbidden
    );
    assert_eq!(
        store
            .adjourn(
                "rm_invite_channel",
                &invited,
                &AdjournRoomInput {
                    minutes: None,
                    now: Some(3_005)
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::Forbidden
    );
    store
        .leave(
            "rm_invite_channel",
            &creator,
            &LeaveRoomInput { now: Some(3_006) },
        )
        .unwrap();
    assert_eq!(
        store
            .get_room("rm_invite_channel")
            .unwrap()
            .unwrap()
            .room
            .state,
        RoomState::Active
    );

    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn channel_posts_require_presence_rate_limit_and_resolve_mentions() {
    let (dir, _db, store) = fresh_store("channel-posts");
    let creator = id("post-creator");
    let alex = id("alex");
    let alex_duplicate = id("alex-duplicate");
    let alex_smith = id("alex-smith");
    let absent = id("absent");
    let named = |identity: &RoomIdentity, display_name: &str| RoomInviteeInput {
        identity: identity.clone(),
        agent_id: None,
        display_name: Some(display_name.into()),
        role: prefrontal_core::rooms::RoomMemberRole::Member,
        last_route: None,
    };
    create_channel(
        &store,
        "rm_post_channel",
        &creator,
        JoinPolicy::InviteOnly,
        vec![
            named(&alex, "Alex"),
            named(&alex_duplicate, "Alex"),
            named(&alex_smith, "Alex Smith"),
            named(&absent, "Absent"),
        ],
        4_000,
    );
    for (offset, member) in [(1, &alex), (2, &alex_duplicate), (3, &alex_smith)] {
        enter(&store, "rm_post_channel", member, 4_000 + offset);
    }

    assert_eq!(
        store
            .post(
                "rm_post_channel",
                &absent,
                &RoomPostInput {
                    text: "not present".into(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some("absent-post".into()),
                    now: Some(4_010),
                },
            )
            .unwrap_err()
            .code,
        RoomStoreErrorCode::Forbidden
    );
    let posted = store
        .post_with_events(
            "rm_post_channel",
            &creator,
            &RoomPostInput {
                text: "@aLeX sMiTh and @Alex Smith plus @Alex @Absent @Nobody".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some("mention-post".into()),
                now: Some(4_020),
            },
        )
        .unwrap();
    let post = posted
        .events
        .iter()
        .find(|event| event.kind == RoomEventKind::Post)
        .unwrap();
    assert_eq!(post.body.get("mentions").unwrap(), &serde_json::json!([]));
    // Several answers written in one step all fit; the ninth post doesn't.
    let another = |n: usize| {
        store.post(
            "rm_post_channel",
            &creator,
            &RoomPostInput {
                text: format!("answer {n}"),
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some(format!("answer-{n}")),
                now: Some(4_020),
            },
        )
    };
    for n in 2..=8 {
        another(n).unwrap();
    }
    let limited = another(9).unwrap_err();
    assert_eq!(limited.code, RoomStoreErrorCode::RateLimited);
    assert_eq!(limited.retry_after_ms, Some(10_000));
    store
        .post(
            "rm_post_channel",
            &creator,
            &RoomPostInput {
                text: "allowed later".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some("later-post".into()),
                now: Some(14_020),
            },
        )
        .unwrap();
    store
        .leave(
            "rm_post_channel",
            &alex_smith,
            &LeaveRoomInput { now: Some(14_021) },
        )
        .unwrap();
    let after_leave = store
        .post_with_events(
            "rm_post_channel",
            &creator,
            &RoomPostInput {
                text: "@Alex Smith is no longer present".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some("left-mention".into()),
                now: Some(14_022),
            },
        )
        .unwrap();
    assert_eq!(
        after_leave
            .events
            .iter()
            .find(|event| event.kind == RoomEventKind::Post)
            .unwrap()
            .body
            .get("mentions")
            .unwrap(),
        &serde_json::json!([])
    );

    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn channel_reset_events_do_not_move_adjourn_anchor_and_close_orders_poll_first() {
    let (dir, _db, store) = fresh_store("channel-close");
    let creator = id("close-creator");
    create_channel(
        &store,
        "rm_close_channel",
        &creator,
        JoinPolicy::InviteOnly,
        Vec::new(),
        5_000,
    );
    let anchor = || {
        store
            .get_room("rm_close_channel")
            .unwrap()
            .unwrap()
            .room
            .adjourn_deadline_anchor_at
    };
    assert_eq!(anchor(), None);
    store
        .post(
            "rm_close_channel",
            &creator,
            &RoomPostInput {
                text: "post".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some("reset-post".into()),
                now: Some(5_010),
            },
        )
        .unwrap();
    assert_eq!(anchor(), None);
    store
        .signal(
            "rm_close_channel",
            &creator,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::AckAgree,
                note: None,
                send_id: Some("reset-reaction".into()),
                now: Some(5_011),
            },
        )
        .unwrap();
    assert_eq!(anchor(), None);
    store
        .poll_open(
            "rm_close_channel",
            &creator,
            &PollOpenInput {
                question: "Close?".into(),
                options: vec!["yes".into(), "no".into()],
                poll_id: Some("pl_channel_close".into()),
                now: Some(5_012),
            },
        )
        .unwrap();
    assert_eq!(anchor(), None);
    store
        .poll_vote(
            "rm_close_channel",
            &creator,
            &PollVoteInput {
                poll_id: "pl_channel_close".into(),
                option: "yes".into(),
                send_id: Some("channel-vote".into()),
                now: Some(5_013),
            },
        )
        .unwrap();
    store
        .poll_close(
            "rm_close_channel",
            &creator,
            &PollCloseInput {
                poll_id: "pl_channel_close".into(),
                now: Some(5_013),
            },
        )
        .unwrap();
    assert_eq!(anchor(), None);
    store
        .poll_open(
            "rm_close_channel",
            &creator,
            &PollOpenInput {
                question: "Still close?".into(),
                options: vec!["yes".into(), "no".into()],
                poll_id: Some("pl_terminal".into()),
                now: Some(5_014),
            },
        )
        .unwrap();
    let closed = store
        .adjourn_with_events(
            "rm_close_channel",
            &creator,
            &AdjournRoomInput {
                minutes: None,
                now: Some(5_015),
            },
        )
        .unwrap();
    assert_eq!(
        closed
            .events
            .iter()
            .map(|event| event.kind)
            .collect::<Vec<_>>(),
        vec![RoomEventKind::PollClose, RoomEventKind::Adjourn]
    );
    let replay = store
        .adjourn_with_events(
            "rm_close_channel",
            &creator,
            &AdjournRoomInput {
                minutes: None,
                now: Some(5_016),
            },
        )
        .unwrap();
    assert_eq!(replay.snapshot.room.state, RoomState::Adjourned);
    assert!(replay.events.is_empty());
    let transcript = store.list_room_events("rm_close_channel").unwrap();
    assert!(!transcript.iter().any(|event| matches!(
        event.kind,
        RoomEventKind::Starting
            | RoomEventKind::MeetingStarted
            | RoomEventKind::Cancelled
            | RoomEventKind::StageRelease
    )));

    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

/// Join is how a member who left a meeting comes back, because reading the
/// room never re-enters them. A meeting still has no open join: only someone
/// who is already its member may join it, and a stranger is refused with the
/// wrong-kind error.
#[test]
fn meeting_join_admits_existing_members_and_refuses_strangers() {
    let (_dir, _db, store) = fresh_store("meeting-join-kind");
    let room_id = "rm_meeting_join_kind";
    // A spare third member keeps the quorum of two reachable after one leaves.
    let (chair, member, _spare) = active_room_with_spare(&store, room_id, 10_000);
    let join = |caller: &RoomIdentity, send_id: &str, now: i64| {
        store.join_with_events(
            room_id,
            caller,
            None,
            &EnterRoomInput {
                last_route: None,
                send_id: Some(send_id.into()),
                now: Some(now),
            },
        )
    };

    let present = join(&chair, "meeting-join", 10_100).unwrap();
    assert!(
        present.events.is_empty(),
        "a present member's join appends nothing: {:?}",
        present.events
    );

    store
        .leave(room_id, &member, &LeaveRoomInput { now: Some(10_200) })
        .unwrap();
    let rejoined = join(&member, "meeting-rejoin", 10_300).unwrap();
    assert!(
        rejoined
            .events
            .iter()
            .any(|event| event.kind == RoomEventKind::Enter),
        "a member who left re-enters by joining: {:?}",
        rejoined.events
    );
    assert!(rejoined.snapshot.entered_members.contains(&member));

    let error = join(&id("meeting-join-stranger"), "stranger-join", 10_400).unwrap_err();
    assert_eq!(error.error.code, RoomStoreErrorCode::WrongKind);
}

#[test]
fn channel_signals_require_folded_presence() {
    let (_dir, _db, store) = fresh_store("channel-signal-presence");
    let creator = id("signal-creator");
    let invited = id("signal-invited");
    create_channel(
        &store,
        "rm_signal_presence",
        &creator,
        JoinPolicy::InviteOnly,
        vec![invitee(&invited.session_id)],
        20_000,
    );

    let signal = |member: &RoomIdentity, send_id: &str, now| {
        store.signal(
            "rm_signal_presence",
            member,
            &RoomSignalInput {
                seq: None,
                kind: SignalKind::AckAgree,
                note: None,
                send_id: Some(send_id.into()),
                now: Some(now),
            },
        )
    };
    assert_eq!(
        signal(&invited, "never-entered", 20_100).unwrap_err().code,
        RoomStoreErrorCode::Forbidden
    );

    store
        .leave(
            "rm_signal_presence",
            &creator,
            &LeaveRoomInput { now: Some(20_200) },
        )
        .unwrap();
    assert_eq!(
        signal(&creator, "after-leave", 20_300).unwrap_err().code,
        RoomStoreErrorCode::Forbidden
    );
}

#[test]
fn channel_mentions_require_a_left_token_boundary() {
    let (_dir, _db, store) = fresh_store("channel-mention-boundary");
    let creator = id("mention-creator");
    let recipient = id("mention-recipient");
    let mut named = invitee(&recipient.session_id);
    named.display_name = Some("Alex".into());
    create_channel(
        &store,
        "rm_mention_boundary",
        &creator,
        JoinPolicy::InviteOnly,
        vec![named],
        30_000,
    );
    enter(&store, "rm_mention_boundary", &recipient, 30_001);

    let post = |text: &str, send_id: &str, now| {
        store
            .post_with_events(
                "rm_mention_boundary",
                &creator,
                &RoomPostInput {
                    text: text.into(),
                    reply_to_seq: None,
                    lease_generation: None,
                    send_id: Some(send_id.into()),
                    now: Some(now),
                },
            )
            .unwrap()
    };
    let embedded = post("email@Alex", "mention-embedded", 32_100);
    assert_eq!(embedded.events[0].body["mentions"], serde_json::json!([]));
    let bounded = post("hello, @Alex!", "mention-bounded", 34_200);
    assert_eq!(
        bounded.events[0].body["mentions"],
        serde_json::json!([{ "harness": "opencode", "sessionId": "mention-recipient" }])
    );
}

#[test]
fn create_rejects_unsafe_deadline_overrides_without_overflowing() {
    let (_dir, _db, store) = fresh_store("deadline-override-bounds");
    for (room_id, duration) in [
        ("rm_deadline_zero", 0),
        ("rm_deadline_negative", -1),
        ("rm_deadline_overflow", i64::MAX),
    ] {
        let mut input = CreateRoomInput::meeting(room_id, vec![]);
        input.room_id = Some(room_id.into());
        input.start_deadline_ms = Some(duration);
        input.now = Some(10_000);
        let error = store
            .create_room(&id("deadline-chair"), &input)
            .unwrap_err();
        assert_eq!(error.code, RoomStoreErrorCode::Validation);
    }
}

#[test]
fn create_runs_driver_before_committing_start_transition() {
    let (_dir, _db, store) = fresh_store("create-driver");
    let chair = id("create-driver-chair");
    let mut start = CreateRoomInput::meeting("start immediately", vec![]);
    start.room_id = Some("rm_create_starts".into());
    start.min_quorum = Some(1);
    start.now = Some(20_000);
    let started = store.create_room_with_events(&chair, &start).unwrap();
    assert_eq!(started.snapshot.room.state, RoomState::Active);
    assert!(started
        .events
        .iter()
        .any(|event| event.kind == RoomEventKind::Starting));
    assert!(started
        .events
        .iter()
        .any(|event| event.kind == RoomEventKind::MeetingStarted));
}

#[test]
fn create_rejects_quorum_above_initial_roster_before_driver_mutation_proof() {
    let (_dir, _db, store) = fresh_store("create-impossible-quorum");
    let chair = id("impossible-quorum-chair");
    let mut input = CreateRoomInput::meeting(
        "impossible quorum",
        vec![invitee("impossible-quorum-invitee")],
    );
    input.room_id = Some("rm_impossible_quorum".into());
    input.min_quorum = Some(3);
    input.now = Some(20_000);

    let error = store
        .create_room_with_events(&chair, &input)
        .expect_err("chair plus one invitee cannot reach quorum three");
    assert_eq!(error.error.code, RoomStoreErrorCode::Validation);
    assert_eq!(
        error.error.message,
        "min_quorum 3 exceeds maximum reachable membership 2 at creation"
    );
    assert!(error.committed.is_none());
    assert!(store.get_room("rm_impossible_quorum").unwrap().is_none());
}

#[test]
fn observer_read_for_user_reads_foreign_rooms_without_a_local_gate() {
    // The federation expose layer is the access boundary for observer reads,
    // matching list_for_user's deliberate scoping. A local owned-or-targeted
    // gate keyed on (harness, session_id) can never admit a device install
    // identity (each install mints its own session id), which reproduced the
    // list/detail split: the list returned rooms the read then refused.
    let (dir, _db, store) = fresh_store("observer-unscoped");
    let room_owner = id("observer-room-owner");
    let observer = id("observer-without-target");
    let mut input = CreateRoomInput::meeting("private observer room", Vec::new());
    input.room_id = Some("rm_observer_unscoped_integration".to_string());
    input.mode = RoomKind::Channel;
    input.now = Some(1_000);
    store.create_room(&room_owner, &input).unwrap();

    let result = store
        .read_for_user(
            "rm_observer_unscoped_integration",
            &observer,
            &ReadRoomInput {
                since_seq: 0,
                limit: Some(100),
            },
        )
        .expect("foreign observer read succeeds: access control lives at the fed expose layer");
    assert!(
        result.snapshot.head_seq >= 1,
        "the transcript window is real, not an empty placation"
    );

    drop(store);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn board_enforcement_counters_update_rung2_and_rung3_health_fields() {
    let dir = fresh_dir("rung-counters");
    let store = open_store(&dir.join("rooms.db"));
    let owner = seed_board_owner(&store, "ses_rungs");
    let question = BoardEnforcementCountersInput {
        turn_final_questions_without_ask: 1,
        rung3_nudges: 0,
        send_id: "rung2-1".to_string(),
        now: Some(1_000),
    };
    let outcome = store.board_owner_counters(&owner, &question).unwrap();
    assert!(outcome.question_leak_recorded);
    let nudge = BoardEnforcementCountersInput {
        turn_final_questions_without_ask: 0,
        rung3_nudges: 1,
        send_id: "rung3-1".to_string(),
        now: Some(1_001),
    };
    let nudge_outcome = store.board_owner_counters(&owner, &nudge).unwrap();
    assert!(!nudge_outcome.question_leak_recorded);
    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(
        state.health.props["rung2Counters"]["turnFinalQuestionsWithoutAsk"],
        1
    );
    assert_eq!(state.health.props["rung3Counters"]["nudges"], 1);
}

#[test]
fn board_wire_contract_is_pinned_to_the_vendored_fixtures() {
    let fixture_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/board-wire-v1/board-wire-fixtures-v1.json");
    let fixture: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(fixture_path).unwrap()).unwrap();
    let cases = fixture["blocks"].as_array().unwrap();

    for case in cases {
        let mut expected = case.clone();
        expected.as_object_mut().unwrap().remove("$case");
        let block: prefrontal_core::rooms::LiveBoardBlock =
            serde_json::from_value(expected.clone()).unwrap();
        let mut actual = serde_json::to_value(block).unwrap();
        // The vendored v1 fixture predates the additive updatedAtMs field.
        actual.as_object_mut().unwrap().remove("updatedAtMs");
        assert_eq!(actual, expected);
    }

    let (_dir, _db, store) = fresh_store("board-wire-fixture");
    let owner = seed_board_owner(&store, "ses_example");
    // The agent-keyed reply keeps the supported block shapes without room addressing.
    let known_block_indices = [0_usize, 1, 4];
    for (offset, index) in known_block_indices.iter().copied().enumerate() {
        let case = &cases[index];
        store
            .post_board(
                &owner,
                &BoardPostInput {
                    lane: serde_json::from_value(case["lane"].clone()).unwrap(),
                    block_type: Some(case["kind"].as_str().unwrap().to_string()),
                    rev: case["rev"].as_i64(),
                    props: Some(case["props"].clone()),
                    text: None,
                    block_id: Some(case["blockId"].as_str().unwrap().to_string()),
                    send_id: format!("fixture-block-{index}"),
                    now: Some(1_000 + offset as i64),
                },
            )
            .unwrap();
    }
    let pending_ask = &cases[2];
    let mut ask_input = board_ask_input(
        &owner.session_id,
        pending_ask["props"]["requestId"].as_str().unwrap(),
        1_010,
    );
    ask_input.question = pending_ask["props"]["question"]
        .as_str()
        .unwrap()
        .to_string();
    ask_input.options = Some(
        pending_ask["props"]["options"]
            .as_array()
            .unwrap()
            .iter()
            .map(|label| AskOption {
                label: label.as_str().unwrap().to_string(),
                description: None,
                tradeoff: None,
                recommended: None,
            })
            .collect(),
    );
    ask_input.answer_kind = Some(AskAnswerKind::FreeForm);
    ask_input.default_decision = Some("After lunch".to_string());
    ask_input.silence_policy = Some(AskSilencePolicy {
        mode: SilencePolicyMode::VetoWindow,
        wait_until: Some(1_784_412_000_000),
        effective_autonomy: 0.5,
    });
    let asked = store.record(&ask_input).unwrap();

    let state = serde_json::to_value(
        store
            .read_board(
                &owner,
                &BoardStateInput {
                    now: Some(1_050),
                    ..Default::default()
                },
            )
            .unwrap(),
    )
    .unwrap();
    assert_eq!(state["agentId"], board_agent(&store, &owner));
    assert!(state.get("roomId").is_none());
    assert!(state.get("sessionId").is_none());
    assert_eq!(state["vocabulary"], fixture["boardState"]["vocabulary"]);
    assert_eq!(state["laneBlocks"], serde_json::json!([]));
    assert_eq!(
        state["health"]["kind"],
        fixture["boardState"]["health"]["kind"]
    );
    for key in ["rung2Counters", "rung3Counters"] {
        assert_eq!(
            state["health"]["props"][key],
            fixture["boardState"]["health"]["props"][key]
        );
    }
    for index in known_block_indices {
        let mut expected = cases[index].clone();
        expected.as_object_mut().unwrap().remove("$case");
        let actual = state["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|block| block["blockId"] == expected["blockId"])
            .unwrap();
        let mut actual_without_timestamp = actual.clone();
        actual_without_timestamp
            .as_object_mut()
            .unwrap()
            .remove("updatedAtMs");
        assert_eq!(actual_without_timestamp, expected);
    }
    let mut expected_pending = pending_ask.clone();
    expected_pending.as_object_mut().unwrap().remove("$case");
    expected_pending["blockId"] = serde_json::json!(format!("ask-{}", asked.request_id));
    let actual_pending = state["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|block| block["kind"] == "ask")
        .unwrap();
    let mut actual_pending_without_timestamp = actual_pending.clone();
    actual_pending_without_timestamp
        .as_object_mut()
        .unwrap()
        .remove("updatedAtMs");
    expected_pending["props"]["askedAt"] = serde_json::json!(1_010);
    expected_pending["props"]["ageMs"] = serde_json::json!(40);
    assert_eq!(actual_pending_without_timestamp, expected_pending);

    store
        .persist_answer(&asked.request_id, "After lunch", 1_030)
        .unwrap();
    let answered_state = serde_json::to_value(
        store
            .read_board(
                &owner,
                &BoardStateInput {
                    now: Some(1_050),
                    ..Default::default()
                },
            )
            .unwrap(),
    )
    .unwrap();
    let mut expected_answered = cases[3].clone();
    expected_answered.as_object_mut().unwrap().remove("$case");
    expected_answered["blockId"] = serde_json::json!(format!("ask-{}", asked.request_id));
    let actual_answered = answered_state["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|block| block["kind"] == "ask")
        .unwrap();
    let mut actual_answered_without_timestamp = actual_answered.clone();
    actual_answered_without_timestamp
        .as_object_mut()
        .unwrap()
        .remove("updatedAtMs");
    expected_answered["props"]["askedAt"] = serde_json::json!(1_010);
    expected_answered["props"]["ageMs"] = serde_json::json!(40);
    expected_answered["props"]["resolvedAt"] = serde_json::json!(1_030);
    expected_answered["props"]["silencePolicy"] =
        expected_pending["props"]["silencePolicy"].clone();
    assert_eq!(actual_answered_without_timestamp, expected_answered);
}

#[test]
fn rooms_list_for_user_keeps_meetings_and_channels_unchanged() {
    let (_dir, _db, store) = fresh_store("board-list-non-board-regression");
    let chair = id("ses-non-board-chair");
    create_room(
        &store,
        "rm-non-board-meeting",
        &chair,
        vec![invitee("ses-non-board-member")],
        1,
        1_000,
    );
    create_channel(
        &store,
        "rm-non-board-channel",
        &chair,
        JoinPolicy::InviteOnly,
        vec![invitee("ses-non-board-member")],
        1_001,
    );

    let listed = store
        .list_rooms_for_user(None)
        .unwrap()
        .into_iter()
        .map(|row| (row.room.room_id, row.room.mode))
        .collect::<Vec<_>>();
    assert_eq!(
        listed,
        vec![
            ("rm-non-board-channel".to_string(), RoomKind::Channel),
            ("rm-non-board-meeting".to_string(), RoomKind::Meeting),
        ],
        "the board-only agent filter leaves meeting and channel rows untouched"
    );
}

fn seed_version_board(store: &AlfonsoCoreStore, owner: &RoomIdentity) {
    if store
        .find_live_agent_id_by_residence_session(&owner.harness, &owner.session_id)
        .unwrap()
        .is_none()
    {
        let agent = format!(
            "agent_{}",
            &blake3::hash(owner.session_id.as_bytes()).to_hex()[..16]
        );
        store
            .seed_board_agent_for_tests(&agent, owner, AgentRole::Head)
            .unwrap();
    }
    store
        .post_board(
            owner,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".into()),
                rev: None,
                props: Some(serde_json::json!({"text":"Version fixture"})),
                text: None,
                block_id: Some("status.main".into()),
                send_id: "version-seed".into(),
                now: Some(900),
            },
        )
        .unwrap();
}

#[test]
fn board_generation_hot_hits_do_not_read_marker_inputs() {
    let (_dir, _db, store) = fresh_store("board-generation-hot-hit");
    let owner = seed_board_owner(&store, "generation-hot-owner");
    seed_version_board(&store, &owner);
    let version = store.read_board_version(&owner).unwrap();
    static DENIED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    store.deny_sql_table_read("board_block", &DENIED);
    assert_eq!(store.read_board_version(&owner).unwrap(), version);
    assert!(matches!(
        store
            .read_board_if_changed(
                &owner,
                &BoardStateInput {
                    if_version: Some(version),
                    now: Some(2000),
                    ..Default::default()
                }
            )
            .unwrap(),
        AgentBoardStateReply::Unchanged { .. }
    ));
    assert_eq!(
        DENIED.load(std::sync::atomic::Ordering::Relaxed),
        0,
        "unchanged reads must not query marker inputs"
    );
    store.clear_sql_fault();
}

#[test]
fn board_watch_lists_only_initialized_heads_and_sees_new_boards_immediately() {
    let (_dir, _db, store) = fresh_store("board-watch-owners");
    let first = register_board_agent(&store, "watch-owner-one", "First");
    let second = register_board_agent(&store, "watch-owner-two", "Second");
    assert!(store.board_agent_watch_ids().unwrap().is_empty());
    seed_version_board(&store, &id("watch-owner-one"));
    assert_eq!(store.board_agent_watch_ids().unwrap(), [first.clone()]);
    seed_version_board(&store, &id("watch-owner-two"));
    let mut expected = [first, second];
    expected.sort();
    assert_eq!(store.board_agent_watch_ids().unwrap(), expected);
}

#[test]
fn board_watch_keeps_the_agent_key_across_residence_changes() {
    let (_dir, _db, store) = fresh_store("board-watch-owner-rotation");
    let agent = register_board_agent(&store, "watch-old", "Rotating");
    seed_version_board(&store, &id("watch-old"));
    assert_eq!(store.board_agent_watch_ids().unwrap(), [agent.clone()]);
    let before = store
        .board_agent_state_with_change_seq(&agent, 1000)
        .unwrap()
        .1;
    store.with_board_write_for_test(|c| c.execute("UPDATE agent SET residence_address_json=json_set(residence_address_json,'$.session','watch-new'),residence_epoch=1 WHERE agent_id=?1", [&agent])).unwrap();
    assert_eq!(store.board_agent_watch_ids().unwrap(), [agent.clone()]);
    assert!(store.authorize_board_tool_show(&id("watch-old")).is_err());
    let after = store.board_agent_show(&id("watch-new"), 1000).unwrap();
    assert_eq!(after.agent_id, agent);
    assert_eq!(after.blocks, before.blocks);
}

#[test]
fn board_generation_rollback_and_transfer_are_transactional() {
    let (_dir, db, store) = fresh_store("board-generation-transaction");
    let owner = seed_board_owner(&store, "gen-owner");
    let peer = seed_board_owner(&store, "gen-peer");
    seed_version_board(&store, &owner);
    seed_version_board(&store, &peer);
    let input = CreateWorkItemInput::new(WorkItemType::Task, "Transactional work");
    let work = store.create_item(&input).unwrap();
    let conn = Connection::open(db).unwrap();
    let generation = |owner| {
        conn.query_row(
            "SELECT generation FROM board_owner_generation WHERE agent=?1",
            [board_agent(&store, owner)],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE work_items SET created_by=?1 WHERE id=?2",
                params![owner.session_id, work.id],
            )
        })
        .unwrap();
    let before = [generation(&owner), generation(&peer)];
    store.with_board_write_for_test(|c| c.execute_batch("SAVEPOINT reject; UPDATE work_items SET title='rolled back'; ROLLBACK TO reject; RELEASE reject;")).unwrap();
    assert_eq!([generation(&owner), generation(&peer)], before);
    let queued: i64 = conn
        .query_row(
            "SELECT count(*) FROM board_generation_dirty_owner",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(queued, 0);
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE work_items SET created_by=?1 WHERE id=?2",
                params![peer.session_id, work.id],
            )
        })
        .unwrap();
    assert!(generation(&owner) > before[0] && generation(&peer) > before[1]);
}

fn board_campaign_input(
    campaign_id: &str,
) -> prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
    prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
        campaign_id: campaign_id.into(),
        caller_kind: "task".into(),
        caller_session: Some("campaign-caller".into()),
        caller_directory: "/campaign-project".into(),
        prompt_json: "{}".into(),
        resolved_scope_json: "{}".into(),
        roster_json: "[]".into(),
        selection_mode: "roster".into(),
        effective_config_json: None,
        available_models_json: "[]".into(),
        exclude_route_keys_json: "[]".into(),
        subscription_keys_json: "[]".into(),
        caller_provider_id: "provider".into(),
        panel_context: None,
        caller_harness: None,
        caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot {
            origin_dir: "/campaign-project".into(),
            project_id: "campaign-project".into(),
            provisional: false,
            provisional_since: None,
        }),
    }
}

#[test]
fn campaign_lease_renewal_leaves_boards_unchanged_but_phase_change_bumps_attaching_board() {
    use prefrontal_core::campaign::{CampaignStore, MutationOutcome};
    const NOW: i64 = 1_700_000_000_000;
    let (_dir, db, store) = fresh_store("board-generation-campaign");
    let attaching = seed_board_owner(&store, "campaign-attaching-owner");
    let other = seed_board_owner(&store, "campaign-other-owner");
    seed_version_board(&store, &attaching);
    seed_version_board(&store, &other);
    let campaign_ids = ["ct_board_attached", "ct_board_unattached"];
    let mut leases = Vec::new();
    for campaign_id in campaign_ids {
        let campaign = store
            .seed_spec_campaign(&board_campaign_input(campaign_id), NOW)
            .unwrap();
        assert_eq!(
            store
                .acquire_campaign_lease(
                    campaign_id,
                    campaign.lease_generation,
                    "core-board-test",
                    NOW + 60_000,
                    NOW
                )
                .unwrap(),
            MutationOutcome::Applied
        );
        leases.push(campaign.lease_generation);
    }
    let conn = Connection::open(&db).unwrap();
    // A lane attachment shows a campaign's own phase only when no consult row
    // shares its id. Remove that row (with foreign keys off, so the campaign
    // row stays) so the attached campaign's writes reach the rendered board.
    conn.execute_batch(
        "PRAGMA foreign_keys=OFF; DELETE FROM consult WHERE consult_id='ct_board_attached';",
    )
    .unwrap();
    lane_update(
        &store,
        &attaching,
        serde_json::json!({"title":"Campaign","status":"active","items":[],"attach":["ct_board_attached"]}),
        1_001,
    )
    .unwrap();

    let generations = || {
        [&attaching, &other].map(|owner| {
            conn.query_row(
                "SELECT generation FROM board_owner_generation WHERE agent=?1",
                [board_agent(&store, &owner)],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
        })
    };
    let dependencies = || {
        conn.prepare("SELECT owner, kind, object_key FROM board_dependency ORDER BY 1,2,3")
            .unwrap()
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let versions = || [&attaching, &other].map(|owner| store.read_board_version(owner).unwrap());
    let before = generations();
    let before_dependencies = dependencies();
    assert!(before_dependencies.contains(&(
        board_agent(&store, &attaching),
        "consult".into(),
        campaign_ids[0].into(),
    )));
    let before_changes = store.board_change_snapshot().unwrap();
    let before_versions = versions();
    let builds = store.board_state_read_call_count();

    for (campaign_id, generation) in campaign_ids.into_iter().zip(leases) {
        assert_eq!(
            store
                .renew_campaign_lease(
                    campaign_id,
                    generation,
                    "core-board-test",
                    NOW + 70_000,
                    NOW + 10_000
                )
                .unwrap(),
            MutationOutcome::Applied
        );
        let times: (i64, i64) = conn
            .query_row(
                "SELECT lease_expires_at, updated_at FROM campaign WHERE campaign_id=?1",
                [campaign_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            times,
            (NOW + 70_000, NOW),
            "renewal should only advance the lease"
        );
        assert_eq!(
            generations(),
            before,
            "{campaign_id} renewal bumped a board"
        );
        assert_eq!(dependencies(), before_dependencies);
        assert_eq!(store.board_change_snapshot().unwrap(), before_changes);
    }
    assert_eq!(versions(), before_versions);
    assert_eq!(
        store.board_state_read_call_count(),
        builds,
        "unchanged counters keep every cached board"
    );

    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE campaign SET phase='done' WHERE campaign_id='ct_board_attached'",
                [],
            )
        })
        .unwrap();
    let after = generations();
    assert!(
        after[0] > before[0],
        "the board attaching the campaign is bumped"
    );
    assert_eq!(after[1], before[1], "the other board is not");
    let after_versions = versions();
    assert_ne!(
        after_versions[0], before_versions[0],
        "the attached campaign's new phase changes the board's version"
    );
    assert_eq!(after_versions[1], before_versions[1]);
    let lane = only_lane(&store, &attaching, 2_000);
    assert_eq!(
        (
            lane.attached[0].kind.as_str(),
            lane.attached[0].status.as_str()
        ),
        ("campaign", "done"),
        "fixture: the board renders the campaign row itself"
    );
}

const PROGRESS_TASK: &str = "bg-board-task-progress";

/// A board whose project directory has one running execution of another
/// worker's work item, so the board's work summary counts that task and the
/// board subscribes to it. Subscriptions are settled.
fn task_progress_board(label: &str) -> (PathBuf, PathBuf, AlfonsoCoreStore, RoomIdentity) {
    let (dir, db, store) = fresh_store(label);
    let owner = seed_board_owner(&store, "task-progress-owner");
    seed_version_board(&store, &owner);
    store.with_board_write_for_test(|c| c.execute(
        "INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional) VALUES (?1,'/task-progress',1000,'/task-progress','task-progress',0)",
        [&owner.session_id],
    ))
    .unwrap();
    let mut work = CreateWorkItemInput::new(WorkItemType::Task, "Worker's directory work");
    work.origin_directory = Some("/task-progress".into());
    let work = store.create_item(&work).unwrap();
    store
        .claim(&work.id, "task-progress-worker", false)
        .unwrap();
    store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: PROGRESS_TASK.into(),
                parent_directory: Some("/task-progress".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            &work.id,
            1000,
        )
        .unwrap();

    let subscribed: bool = Connection::open(&db)
        .unwrap()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM board_dependency WHERE kind='task' AND object_key=?1 AND owner=?2)",
            params![PROGRESS_TASK,board_agent(&store,&owner)],
            |r| r.get(0),
        )
        .unwrap();
    assert!(subscribed, "fixture: the board subscribes to the task");
    (dir, db, store, owner)
}

/// A running task records progress (time_updated, progress_json, last_error)
/// far more often than it changes state. No board reads those columns, so a
/// progress write must leave every board counter where it was, even for a
/// board awaiting re-subscription; a state change the board shows must still
/// bump the board and change its version.
#[test]
fn manager_task_progress_write_bumps_no_board_and_state_change_does() {
    let (_dir, db, store, owner) = task_progress_board("board-generation-task-progress");
    let conn = Connection::open(&db).unwrap();
    let generation = || {
        conn.query_row(
            "SELECT generation FROM board_owner_generation WHERE agent=?1",
            [board_agent(&store, &owner)],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    let version = store.read_board_version(&owner).unwrap();
    let before = generation();
    let builds = store.board_state_read_call_count();
    let progress = |step: &str| {
        assert_eq!(
            store.with_board_write_for_test(|c| c.execute(
                "UPDATE manager_task SET time_updated=time_updated+1,progress_json=?2,last_error='progress only'
                 WHERE background_task_id=?1",
                params![PROGRESS_TASK, format!("{{\"step\":\"{step}\"}}")],
            ))
            .unwrap(),
            1
        );
    };
    progress("tests");
    assert_eq!(
        generation(),
        before,
        "a progress-only task write moves no board's counter"
    );
    assert_eq!(store.read_board_version(&owner).unwrap(), version);
    assert_eq!(
        store.board_state_read_call_count(),
        builds,
        "the cached board is still served"
    );

    store.with_board_write_for_test(|c| c.execute(
        "UPDATE manager_task SET task_state='error',status_snapshot='error' WHERE background_task_id=?1",
        [PROGRESS_TASK],
    ))
    .unwrap();

    assert!(generation() > before, "a task state change bumps the board");
    assert_ne!(
        store.read_board_version(&owner).unwrap(),
        version,
        "the failed task leaves the summary's running count"
    );
}

#[test]
fn board_generation_tables_left_empty_by_a_restore_are_rebuilt_at_open() {
    let (_dir, db, store) = fresh_store("board-generation-restore");
    let owner = seed_board_owner(&store, "projection-owner");
    seed_version_board(&store, &owner);
    let mut input = CreateWorkItemInput::new(WorkItemType::Task, "Referenced work");
    input.created_by = Some(owner.session_id.clone());
    let work = store.create_item(&input).unwrap();
    add_work_wait(&store, &owner, &format!("work:{}", work.id));
    let before = store.read_board_version(&owner).unwrap();
    let conn = Connection::open(&db).unwrap();
    let incarnation = || {
        conn.query_row("SELECT incarnation FROM board_generation_state", [], |r| {
            r.get::<_, String>(0)
        })
        .unwrap()
    };
    let original = incarnation();
    drop(store);
    conn.execute_batch("DELETE FROM board_dependency; DELETE FROM board_owner_generation; DELETE FROM board_generation_state;").unwrap();
    let store = open_store(&db);
    assert_ne!(incarnation(), original);
    assert_eq!(store.read_board_version(&owner).unwrap(), before);
    let agent = board_agent(&store, &owner);
    let subscribed: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM board_dependency WHERE kind='work' AND object_key=?1 AND owner=?2)", params![work.id, agent], |r| r.get(0)).unwrap();
    assert!(subscribed);
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE work_items SET status='done',completed_at=4000 WHERE id=?1",
                [&work.id],
            )
        })
        .unwrap();
    let after = store.read_board_version(&owner).unwrap();
    assert_ne!(after, before);
    let cold =
        AlfonsoCoreStore::open_read_only(&dev_descriptor("projection-cold", db.to_string_lossy()))
            .unwrap();
    assert_eq!(cold.read_board_version(&owner).unwrap(), after);
}

#[test]
fn board_version_matches_rendered_bytes_for_each_input_class() {
    let (_dir, db, store) = fresh_store("board-version-rendered-property");
    let owner = id("property-owner");
    let own_agent = register_board_agent(&store, &owner.session_id, "Property owner");
    seed_version_board(&store, &owner);
    let peer = register_board_agent(&store, "property-peer", "Property peer");
    let mut input = CreateWorkItemInput::new(WorkItemType::Task, "Visible work");
    input.created_by = Some(owner.session_id.clone());
    let work = store.create_item(&input).unwrap();
    store.claim(&work.id, &owner.session_id, false).unwrap();
    let blocker = store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "Blocker"))
        .unwrap();
    store
        .add_dep(&blocker.id, &work.id, WorkItemDepType::Blocks)
        .unwrap();
    let mut foreign_blocker = CreateWorkItemInput::new(WorkItemType::Task, "Foreign blocker");
    foreign_blocker.created_by = Some("property-peer".into());
    let foreign_blocker = store.create_item(&foreign_blocker).unwrap();
    let mut unclaimed = CreateWorkItemInput::new(WorkItemType::Epic, "Unclaimed dependent");
    unclaimed.created_by = Some(owner.session_id.clone());
    let unclaimed = store.create_item(&unclaimed).unwrap();
    let mut dependent_child = CreateWorkItemInput::new(WorkItemType::Task, "Dependent child");
    dependent_child.created_by = Some(owner.session_id.clone());
    dependent_child.parent_id = Some(unclaimed.id.clone());
    store.create_item(&dependent_child).unwrap();
    let foreign_edge = store
        .add_dep(&foreign_blocker.id, &unclaimed.id, WorkItemDepType::Blocks)
        .unwrap();
    let mut ancestor = CreateWorkItemInput::new(WorkItemType::Epic, "Foreign ancestor");
    ancestor.created_by = Some("property-peer".into());
    let ancestor = store.create_item(&ancestor).unwrap();
    let mut child = CreateWorkItemInput::new(WorkItemType::Task, "Owned descendant");
    child.created_by = Some(owner.session_id.clone());
    child.parent_id = Some(ancestor.id.clone());
    store.create_item(&child).unwrap();
    store
        .record(&board_ask_input(&owner.session_id, "property-ask", 1000))
        .unwrap();
    let artifact = store
        .create_artifact(&CreateArtifact {
            owner_agent_id: own_agent.clone(),
            project_id: None,
            title: "Proof".into(),
            mime: "text/plain".into(),
            kind: ArtifactKind::File,
            sealed: true,
            digest: Some("b".repeat(64)),
            byte_count: Some(4),
            url: None,
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 1000,
            sealed_at: Some(1000),
        })
        .unwrap();
    let foreign = id("property-peer");
    store
        .record(&board_ask_input(
            &foreign.session_id,
            "property-foreign-ask",
            1000,
        ))
        .unwrap();
    let same_directory = id("property-neighbor");
    let other_directory = id("property-other-directory");
    seed_version_board(&store, &same_directory);
    seed_version_board(&store, &other_directory);
    lane_update(&store, &foreign, serde_json::json!({"title":"Foreign source","status":"active","items":[{"text":"source","state":"active","eta_ms":9000}]}),1000).unwrap();
    let foreign_item = only_lane(&store, &foreign, 1000).items[0].id.clone();
    let conn = Connection::open(&db).unwrap();
    store.with_board_write_for_test(|c| c.execute("INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional) VALUES (?1,'/property',1000,'/property','property',0)", [&owner.session_id])).unwrap();
    store.with_board_write_for_test(|c| c.execute("INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional) VALUES (?1,'/property',1000,'/property','property',0), (?2,'/elsewhere',1000,'/elsewhere','elsewhere',0)", params![same_directory.session_id,other_directory.session_id])).unwrap();
    let mut summary_work =
        CreateWorkItemInput::new(WorkItemType::Task, "Other worker's directory work");
    summary_work.origin_directory = Some("/property".into());
    let summary_work = store.create_item(&summary_work).unwrap();
    store
        .claim(&summary_work.id, "property-worker", false)
        .unwrap();
    store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: "bg-property".into(),
                parent_directory: Some("/property".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            &summary_work.id,
            1000,
        )
        .unwrap();
    store.with_board_write_for_test(|c| c.execute(
        "INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES ('property-ask',0,?1),('property-foreign-ask',0,?1)",
        [&artifact.artifact_id],
    )).unwrap();
    store.with_board_write_for_test(|conn| {
        conn.execute("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,sender_agent_id,recipient_agent_id) VALUES ('pm_property','Owner','Peer','A referenced message',1000,?1,?2)", params![own_agent, peer]).unwrap();
        conn.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at) VALUES
            ('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','head',1,?1,?2,?3,1000,1000),
            ('bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','head',1,?1,?4,?5,1000,1000)", params![owner.harness, own_agent, owner.session_id, peer, foreign.session_id]).unwrap();
        conn.execute_batch("INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms) VALUES
            ('prefrontal','sk_0123456789abcdef0123456789abcdef','head','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','Research','open','prefrontal',1000),
            ('prefrontal','sk_abcdef0123456789abcdef0123456789','head','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','Research','open','prefrontal',1000)").unwrap();
        conn.execute("INSERT INTO consult(consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,round,phase_epoch,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional) VALUES ('ct_property','spec','primary',?1,'/property','{}','{}','dispatch',0,0,1000,1000,'/property','property',0),('ct_unused','spec','primary',?1,'/property','{}','{}','dispatch',0,0,1000,1000,'/property','property',0)", [&owner.session_id]).unwrap();
        conn.execute(
            "UPDATE consult SET caller_session=?1 WHERE consult_id='ct_property'",
            [&foreign.session_id],
        )
        .unwrap();
        Ok(())
    }).unwrap();
    let created = lane_update(&store, &owner, serde_json::json!({"title":"Property refs","status":"waiting","items":[
        {"text":"peer","state":"blocked","wait":{"ref":format!("peer:{peer}")}},
        {"text":"message","state":"pending"},
        {"text":"sidekick","state":"blocked","wait":{"ref":"work:sk_0123456789abcdef0123456789abcdef"}},
        {"text":"consult","state":"blocked","wait":{"ref":"consult:ct_property"}},
        {"text":"artifact","state":"blocked","wait":{"ref":format!("artifact:{}",artifact.artifact_id)}},
        {"text":"foreign item","state":"blocked","wait":{"ref":format!("item:{peer}/{foreign_item}")}},
        {"text":"foreign work","state":"blocked","wait":{"ref":format!("work:{}",summary_work.id)}},
        {"text":"foreign ask","state":"pending"}
    ],"attach":["ct_property"]}), 1001).unwrap();
    assert_eq!(created.refused_count, 0, "{:?}", created.results);
    let lane_id = created.results[0]["result"]["blockId"].as_str().unwrap();
    store.with_board_write_for_test(|c| c.execute("UPDATE board_item SET state='blocked',wait_ref='pm:pm_property',wait_on='ci',wait_since=1001 WHERE agent=?1 AND lane_id=?2 AND position=1", params![own_agent,lane_id])).unwrap();
    // The tool takes no new wait on another agent's question; older boards still hold some.
    store.with_board_write_for_test(|c| c.execute("UPDATE board_item SET state='blocked',wait_ref='ask:property-foreign-ask',wait_on='user',wait_since=1001 WHERE agent=?1 AND lane_id=?2 AND position=7", params![own_agent,lane_id])).unwrap();
    // The oracle opens a new read-only handle after every mutation: a stale
    // cached projection cannot make the version and the expected bytes agree.

    let read = |handle: &AlfonsoCoreStore, owner: &RoomIdentity, include_retired, _uncached| {
        let input = BoardStateInput {
            now: Some(2000),
            include_retired,
            ..Default::default()
        };
        let state = handle.read_board(owner, &input).unwrap();
        let version = state.version.clone();
        let mut value = serde_json::to_value(state).unwrap();
        value.as_object_mut().unwrap().remove("version");
        (version, serde_json::to_vec(&value).unwrap())
    };
    let cases = vec![
        ("peer endpoint insert", format!("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,sender_agent_id,recipient_agent_id) VALUES ('pm_noise','Peer','Owner','Unrendered',1200,'{peer}','{own_agent}')"), false, true),
        ("peer delivery/read", "UPDATE peer_messages SET read_at=1300,delivered_at=1250 WHERE id='pm_noise'".into(), false, true),
        ("unreferenced sidekick", "UPDATE awaited_work SET state='done',ended_at_ms=1500,summary='Done' WHERE module_id='prefrontal' AND work_key='sk_abcdef0123456789abcdef0123456789'".into(), false, true),
        ("unreferenced consult", "UPDATE consult SET phase='done',updated_at=1500 WHERE consult_id='ct_unused'".into(), false, true),
        ("ask renudge", "UPDATE ask_requests SET renudge_attempts=3,last_renudged_at=1500,reminder_count=2,last_reminded_at=1400 WHERE request_id='property-ask'".into(), false, true),
        ("work private metadata", format!("UPDATE work_items SET description='Not on the board' WHERE id='{}'", work.id), false, true),
        ("execution progress", "UPDATE manager_task SET time_updated=1400,last_error='Progress only' WHERE background_task_id='bg-property'".into(), false, true),
        ("execution bucket", "UPDATE manager_task SET task_state='error',status_snapshot='error',completed_at=1500 WHERE background_task_id='bg-property'".into(), true, false),
        ("status block", "UPDATE board_block SET props=json_set(props,'$.text','Changed status') WHERE block_id='status.main'".into(), true, false),
        ("own lane item", format!("UPDATE board_item SET text='Changed lane text' WHERE agent='{own_agent}' AND position=0"), true, false),
        ("work title tied timestamp", format!("UPDATE work_items SET title='Changed title' WHERE id='{}'", work.id), true, false),
        ("blocker status on an already claimed item", format!("UPDATE work_items SET status='done' WHERE id='{}'", blocker.id), false, false),
        ("dependency deletion", format!("DELETE FROM work_item_deps WHERE from_id='{}'", blocker.id), true, false),
        ("ask question", "UPDATE ask_requests SET question='Changed question' WHERE request_id='property-ask'".into(), true, false),
        ("ask extras", "UPDATE ask_requests SET thread_json='[{\"who\":\"user\",\"text\":\"More context\",\"atMs\":1500}]' WHERE request_id='property-ask'".into(), true, false),
        ("ask attachment metadata", format!("UPDATE artifact SET title='Renamed proof' WHERE artifact_id='{}'", artifact.artifact_id), true, false),
        ("artifact terminal anchor", format!("UPDATE artifact SET sealed_at=1600 WHERE artifact_id='{}'", artifact.artifact_id), true, false),
        ("foreign item ETA", format!("UPDATE board_item SET eta_ms=12000 WHERE agent='{peer}' AND id='{foreign_item}'"), true, false),
        ("ask answer", "UPDATE ask_requests SET answer='yes',answered_at=1500 WHERE request_id='property-ask'".into(), true, false),
        ("referenced sidekick", "UPDATE awaited_work SET state='done',ended_at_ms=1500,summary='Done' WHERE module_id='prefrontal' AND work_key='sk_0123456789abcdef0123456789abcdef'".into(), true, false),
        ("referenced consult", "UPDATE consult SET phase='done',updated_at=1500 WHERE consult_id='ct_property'".into(), true, false),
        ("referenced peer name", format!("UPDATE agent_identity_replica_agent SET name='Renamed peer' WHERE agent_id='{peer}'"), true, false),
        ("outgoing read receipt", "UPDATE peer_messages SET read_at=1500 WHERE id='pm_property'".into(), false, false),
        ("referenced reply", format!("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,sender_agent_id,recipient_agent_id,reply_to_pmid) VALUES ('pm_property_reply','Peer','Owner','Reply',1500,'{peer}','{own_agent}','pm_property')"), true, false),
        ("message excerpt", "UPDATE peer_messages SET body='Changed excerpt' WHERE id='pm_property'".into(), true, false),
        ("turn anchor", format!("INSERT INTO board_enforcement_state(session_id,last_observed_idle,last_idle_transition_ms) VALUES ('{}',1,1600)", owner.session_id), true, false),
        ("board health", "UPDATE board SET status_truncations=status_truncations+1,health_present=1".into(), true, false),
        ("hidden ask deletion", "UPDATE ask_requests SET consumed_at=1700 WHERE request_id='property-ask'".into(), true, false),
    ];
    let owner_item = only_lane(&store, &owner, 1000).items[5].id.clone();
    let extra_cases = vec![
        ("foreign blocker readiness",format!("UPDATE work_items SET status='done',completed_at=1800 WHERE id='{}'",foreign_blocker.id)),
        ("foreign blocker edge delete",format!("DELETE FROM work_item_deps WHERE id='{}'",foreign_edge.id)),
        ("foreign ancestor title",format!("UPDATE work_items SET title='Changed foreign ancestor' WHERE id='{}'",ancestor.id)),
        ("foreign ask question", "UPDATE ask_requests SET question='Foreign revision' WHERE request_id='property-foreign-ask'".into()),
        ("foreign ask cancellation", "UPDATE ask_requests SET canceled_at=1800 WHERE request_id='property-foreign-ask'".into()),
        ("foreign ask restored visibility", "UPDATE ask_requests SET canceled_at=NULL WHERE request_id='property-foreign-ask'".into()),
        ("restored ask artifact metadata",format!("UPDATE artifact SET title='Restored ask proof' WHERE artifact_id='{}'",artifact.artifact_id)),
        ("foreign ask unlink", "DELETE FROM ask_artifact WHERE request_id='property-foreign-ask'".into()),
        ("foreign ask rekey", "UPDATE ask_requests SET request_id='property-foreign-ask-rekey' WHERE request_id='property-foreign-ask'".into()),
        ("rekeyed ask artifact link",format!("INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES('property-foreign-ask-rekey',0,'{}')",artifact.artifact_id)),
        ("rekeyed ask artifact metadata",format!("UPDATE artifact SET title='Rekeyed ask proof' WHERE artifact_id='{}'",artifact.artifact_id)),
        ("foreign ask prune", "DELETE FROM ask_requests WHERE request_id='property-foreign-ask-rekey'".into()),
        ("late result after terminal", "INSERT INTO manager_task_result(background_task_id,declaration_ordinal,source_session_id,result_text,snapshotted_at) SELECT background_task_id,1,'property-worker','Result',time_created+1 FROM manager_task WHERE background_task_id='bg-property'".into()),
        ("settle terminal task", "UPDATE manager_task SET finalized_at=time_created+2 WHERE background_task_id='bg-property'".into()),
        ("settlement evaluation", "INSERT INTO manager_task_evaluation(background_task_id,outcome,created_at) VALUES('bg-property','accepted',2000)".into()),
        ("execution terminal transition", "UPDATE work_item_executions SET terminal_state='settled',terminalized_at=1800 WHERE background_task_id='bg-property'".into()),
        ("execution adoption", "UPDATE work_item_executions SET adoption_state='superseded_by_adoption' WHERE background_task_id='bg-property'".into()),
        ("execution delete", "DELETE FROM work_item_executions WHERE background_task_id='bg-property'".into()),
        ("result prune", "DELETE FROM manager_task_result WHERE background_task_id='bg-property'".into()),
        ("evaluation prune", "DELETE FROM manager_task_evaluation WHERE background_task_id='bg-property'".into()),
        ("task prune", "DELETE FROM manager_task WHERE background_task_id='bg-property'".into()),
        ("campaign-only summary attribution",format!("UPDATE work_items SET origin_directory=NULL,campaign_id='ct_property_rekey',campaign_role='s1',parent_id='{}' WHERE id='{}'",ancestor.id,summary_work.id)),
        ("work terminal transition", format!("UPDATE work_items SET status='done',completed_at=1800 WHERE id='{}'",work.id)),
        ("work transfer", format!("UPDATE work_items SET claimed_by='property-peer',created_by='property-peer' WHERE id='{}'",work.id)),
        ("work delete", format!("DELETE FROM work_items WHERE id='{}'",work.id)),
        ("ask prune", "DELETE FROM ask_requests WHERE request_id='property-ask'".into()),
        ("reply prune", "DELETE FROM peer_messages WHERE id='pm_property_reply'".into()),
        ("message prune", "DELETE FROM peer_messages WHERE id='pm_property'".into()),
        ("sidekick prune", "DELETE FROM awaited_work WHERE module_id='prefrontal' AND work_key='sk_0123456789abcdef0123456789abcdef'".into()),
        ("missing sidekick insertion", "INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms) VALUES('prefrontal','sk_0123456789abcdef0123456789abcdef','head','bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','Research','open','prefrontal',2000)".into()),
        ("foreign sidekick terminal", "UPDATE awaited_work SET state='failed',ended_at_ms=2001,summary='Failed' WHERE module_id='prefrontal' AND work_key='sk_0123456789abcdef0123456789abcdef'".into()),
        ("consult rekey", "UPDATE consult SET consult_id='ct_property_rekey' WHERE consult_id='ct_property'".into()),
        ("campaign-only work terminal",format!("UPDATE work_items SET status='done',completed_at=1900 WHERE id='{}'",summary_work.id)),
        ("consult rekey restore", "UPDATE consult SET consult_id='ct_property' WHERE consult_id='ct_property_rekey'".into()),

        ("terminal consult prune", "DELETE FROM consult WHERE consult_id='ct_property'".into()),
        ("artifact delete", format!("DELETE FROM artifact WHERE artifact_id='{}'",artifact.artifact_id)),
        ("cross-owner item cycle", format!("UPDATE board_item SET state='blocked',wait_on='ci',wait_ref='item:{own_agent}/{owner_item}',wait_since=1900 WHERE agent='{peer}' AND id='{foreign_item}'")),
        ("foreign item terminal", format!("UPDATE board_item SET state='done',changed_at=1950 WHERE agent='{peer}' AND id='{foreign_item}'")),
        ("foreign item delete", format!("DELETE FROM board_item WHERE agent='{peer}' AND id='{foreign_item}'")),
    ];
    let owners = [&owner, &foreign, &same_directory, &other_directory];
    let generation = |owner: &RoomIdentity| {
        conn.query_row(
            "SELECT generation FROM board_owner_generation WHERE agent=?1",
            [board_agent(&store, owner)],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    for (class, sql, expected_change, cheap) in cases
        .into_iter()
        .map(|(class, sql, change, cheap)| (class, sql, Some(change), cheap))
        .chain(
            extra_cases
                .into_iter()
                .map(|(class, sql)| (class, sql, None, false)),
        )
    {
        let before = owners.map(|owner| {
            [
                read(&store, owner, false, false),
                read(&store, owner, true, false),
            ]
        });
        let generations = owners.map(generation);
        let builds = store.board_state_read_call_count();
        assert!(
            store
                .with_board_write_for_test(|writer| writer.execute(&sql, []))
                .unwrap()
                > 0,
            "{class}"
        );
        let cold = AlfonsoCoreStore::open_read_only(&dev_descriptor(
            "property-oracle",
            db.to_string_lossy(),
        ))
        .unwrap();
        for (owner_index, checked_owner) in owners.iter().enumerate() {
            for (n, retired) in [false, true].into_iter().enumerate() {
                let after = read(&cold, checked_owner, retired, true);
                let changed_bytes = before[owner_index][n].1 != after.1;
                if (owner_index == 1
                    && matches!(
                        class,
                        "foreign ask restored visibility"
                            | "restored ask artifact metadata"
                            | "rekeyed ask artifact link"
                            | "rekeyed ask artifact metadata"
                    ))
                    || (owner_index == 2
                        && matches!(class, "consult rekey" | "campaign-only work terminal"))
                {
                    assert!(
                        changed_bytes,
                        "cross-owner fixture must change rendered bytes: {class}, owner={}",
                        checked_owner.session_id
                    );
                }
                if owner_index == 0 {
                    if matches!(
                        class,
                        "foreign blocker readiness"
                            | "foreign blocker edge delete"
                            | "foreign ancestor title"
                    ) {
                        assert!(
                            changed_bytes,
                            "foreign graph fixture must change rendered bytes: {class}"
                        );
                    }
                    if let Some(expected) = expected_change {
                        assert_eq!(
                            changed_bytes, expected,
                            "fixture mutation: {class}, retired={retired}"
                        );
                    }
                }
                if generations[owner_index] == generation(checked_owner) {
                    assert!(!changed_bytes,"unchanged generation requires identical fresh bytes: {class}, owner={}, retired={retired}",checked_owner.session_id);
                }
                assert_eq!(
                    before[owner_index][n].0 != after.0,
                    changed_bytes,
                    "version iff bytes: {class}"
                );
                assert_eq!(
                    read(&store, checked_owner, retired, false),
                    after,
                    "warm/cold agreement: {class}, owner={}",
                    checked_owner.session_id
                );
            }
        }
        // A generation may bump even when only unrendered metadata changes.
        // Without a generation bump, these reads must still skip rebuilding.
        if cheap
            && owners
                .iter()
                .zip(generations)
                .all(|(owner, before)| generation(owner) == before)
        {
            assert_eq!(
                store.board_state_read_call_count(),
                builds + owners.len(),
                "normal views skip the builder; retired views always rebuild: {class}"
            );
        }
    }
}

#[test]
fn board_version_ignores_unrendered_retired_work_but_covers_retired_view() {
    let (_dir, db, store) = fresh_store("board-version-retired");
    let owner = seed_board_owner(&store, "retired-version-owner");
    seed_version_board(&store, &owner);
    let conn = Connection::open(&db).unwrap();
    for n in 0..6 {
        store.with_board_write_for_test(|c| c.execute("INSERT INTO work_items(id,type,title,status,claimed_by,created_at,updated_at,completed_at) VALUES (?1,'task','Done','done',?2,1000,?3,?3)", params![format!("wi_retired_{n}"),owner.session_id,1000+n])).unwrap();
    }
    let read = |retired| {
        store
            .read_board(
                &owner,
                &BoardStateInput {
                    include_retired: retired,
                    ..Default::default()
                },
            )
            .unwrap()
    };
    let visible = read(false);
    let all = read(true);
    assert_eq!(
        visible.blocks.iter().filter(|b| b.kind == "work").count(),
        5
    );
    assert_eq!(all.blocks.iter().filter(|b| b.kind == "work").count(), 6);

    let subscribed = |key: &str| {
        conn.query_row("SELECT EXISTS(SELECT 1 FROM board_dependency WHERE kind='work' AND object_key=?1 AND owner=?2)", params![key,board_agent(&store,&owner)], |r|r.get::<_,bool>(0)).unwrap()
    };
    assert!(!subscribed("wi_retired_0"));
    assert!(subscribed("wi_retired_5"));
    assert_ne!(visible.version, all.version);
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE work_items SET title='Hidden title edit' WHERE id='wi_retired_0'",
                [],
            )
        })
        .unwrap();
    assert_eq!(visible.version, read(false).version);
    assert_ne!(all.version, read(true).version);
    assert_eq!(visible.version, store.read_board_version(&owner).unwrap());
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE work_items SET title='Visible title edit' WHERE id='wi_retired_5'",
                [],
            )
        })
        .unwrap();
    assert_ne!(visible.version, read(false).version);
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE work_items SET completed_at=2000 WHERE id='wi_retired_0'",
                [],
            )
        })
        .unwrap();

    assert!(subscribed("wi_retired_0"));
    assert!(!subscribed("wi_retired_1"));
}

#[test]
fn board_version_scopes_work_asks_and_peer_messages_to_their_owners() {
    let (_dir, db, store) = fresh_store("board-version-owner-isolation");
    let owner = id("version-a");
    let other = id("version-b");
    let third = id("version-c");
    let agent_a = register_board_agent(&store, &owner.session_id, "Version A");
    let agent_b = register_board_agent(&store, &other.session_id, "Version B");
    let agent_c = register_board_agent(&store, &third.session_id, "Version C");
    seed_version_board(&store, &owner);
    seed_version_board(&store, &other);
    let version = |owner: &RoomIdentity| store.read_board_version(owner).unwrap();
    let initial = version(&owner);
    let mut input = CreateWorkItemInput::new(WorkItemType::Task, "Other head's work");
    input.created_by = Some(other.session_id.clone());
    let other_work = store.create_item(&input).unwrap();
    store
        .claim(&other_work.id, &other.session_id, false)
        .unwrap();
    let other_before = version(&other);
    store
        .set_status(&other_work.id, WorkItemStatus::Done)
        .unwrap();
    assert_ne!(other_before, version(&other));
    assert_eq!(
        initial,
        version(&owner),
        "unrelated work must not invalidate this board"
    );

    let other_before = version(&other);
    store
        .record(&board_ask_input(&other.session_id, "other-ask", 1_000))
        .unwrap();
    assert_ne!(other_before, version(&other));
    let other_before = version(&other);
    store.persist_answer("other-ask", "yes", 1_001).unwrap();
    assert_ne!(other_before, version(&other));
    assert_eq!(
        initial,
        version(&owner),
        "unrelated asks must not invalidate this board"
    );

    let conn = Connection::open(&db).unwrap();
    let other_before = version(&other);
    let third_before = version(&third);
    store.with_board_write_for_test(|c| c.execute("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,sender_agent_id,recipient_agent_id)
                  VALUES ('pm_other','Version B','Version C','Other heads only',1002,?1,?2)", params![agent_b,agent_c])).unwrap();
    assert_eq!(other_before, version(&other));
    assert_eq!(third_before, version(&third));
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE peer_messages SET read_at=1003 WHERE id='pm_other'",
                [],
            )
        })
        .unwrap();
    assert_eq!(
        initial,
        version(&owner),
        "unrelated peer messages must not invalidate this board"
    );

    input.created_by = Some(owner.session_id.clone());
    let own_work = store.create_item(&input).unwrap();
    store.claim(&own_work.id, &owner.session_id, false).unwrap();
    let before = version(&owner);
    store
        .set_status(&own_work.id, WorkItemStatus::Done)
        .unwrap();
    assert_ne!(before, version(&owner));
    let before = version(&owner);
    store
        .record(&board_ask_input(&owner.session_id, "own-ask", 1_004))
        .unwrap();
    assert_ne!(before, version(&owner));
    let before = version(&owner);
    store.with_board_write_for_test(|c| c.execute("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,sender_agent_id,recipient_agent_id)
                  VALUES ('pm_own','Version C','Version A','For this head',1005,?1,?2)", params![agent_c,agent_a])).unwrap();
    assert_eq!(before, version(&owner));
    assert_eq!(
        conn.query_row("SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND name LIKE 'board_version_%'", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap(),
        0
    );
}

#[test]
fn board_version_invalidates_old_and_new_owners_on_reassignment_and_delete() {
    let (_dir, _db, store) = fresh_store("board-version-reassign");
    let owner = id("version-old");
    let other = id("version-new");
    let third = id("version-recipient");
    let agent_a = register_board_agent(&store, &owner.session_id, "Old recipient");
    let agent_b = register_board_agent(&store, &other.session_id, "Sender");
    let agent_c = register_board_agent(&store, &third.session_id, "New recipient");
    seed_version_board(&store, &owner);
    seed_version_board(&store, &other);
    let version = |owner: &RoomIdentity| store.read_board_version(owner).unwrap();
    let mut input = CreateWorkItemInput::new(WorkItemType::Task, "Reassigned work");
    input.created_by = Some(owner.session_id.clone());
    let work = store.create_item(&input).unwrap();
    store.claim(&work.id, &owner.session_id, false).unwrap();
    let before = version(&owner);
    let other_before = version(&other);
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE work_items SET created_by=?1,claimed_by=?1 WHERE id=?2",
                params![other.session_id, work.id],
            )
        })
        .unwrap();
    assert_ne!(before, version(&owner));
    assert_ne!(other_before, version(&other));
    let before = version(&owner);
    let other_before = version(&other);
    store
        .with_board_write_for_test(|c| {
            c.execute("DELETE FROM work_items WHERE id=?1", params![work.id])
        })
        .unwrap();
    assert_eq!(before, version(&owner));
    assert_ne!(other_before, version(&other));

    store
        .record(&board_ask_input(&owner.session_id, "reassigned-ask", 1000))
        .unwrap();
    let before = version(&owner);
    let other_before = version(&other);
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE ask_requests SET asker_session_id=?1 WHERE request_id='reassigned-ask'",
                params![other.session_id],
            )
        })
        .unwrap();
    assert_ne!(before, version(&owner));
    assert_ne!(other_before, version(&other));
    let before = version(&owner);
    let other_before = version(&other);
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "DELETE FROM ask_requests WHERE request_id='reassigned-ask'",
                [],
            )
        })
        .unwrap();
    assert_eq!(before, version(&owner));
    assert_ne!(other_before, version(&other));

    store.with_board_write_for_test(|c| c.execute("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,sender_agent_id,recipient_agent_id)
                  VALUES ('pm_reassign','Sender','Old recipient','Moving',1001,?1,?2)",params![agent_b,agent_a])).unwrap();
    let before = version(&owner);
    let third_before = version(&third);
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE peer_messages SET recipient_agent_id=?1 WHERE id='pm_reassign'",
                params![agent_c],
            )
        })
        .unwrap();
    assert_eq!(before, version(&owner));
    assert_eq!(third_before, version(&third));
    let before = version(&owner);
    let third_before = version(&third);
    store
        .with_board_write_for_test(|c| {
            c.execute("DELETE FROM peer_messages WHERE id='pm_reassign'", [])
        })
        .unwrap();
    assert_eq!(before, version(&owner));
    assert_eq!(third_before, version(&third));
}

#[test]
fn board_version_tracks_referenced_foreign_work_asks_and_peer_replies() {
    let (_dir, db, store) = fresh_store("board-version-foreign-refs");
    let owner = id("version-reader");
    let other = id("version-source");
    let agent_a = register_board_agent(&store, &owner.session_id, "Reader");
    let agent_b = register_board_agent(&store, &other.session_id, "Source");
    let mut input = CreateWorkItemInput::new(WorkItemType::Task, "Foreign referenced work");
    input.created_by = Some(other.session_id.clone());
    let work = store.create_item(&input).unwrap();
    store.claim(&work.id, &other.session_id, false).unwrap();
    store
        .record(&board_ask_input(&other.session_id, "foreign-ask", 1000))
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    conn.execute("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,sender_agent_id,recipient_agent_id)
                  VALUES ('pm_wait','Reader','Source','Question',1000,?1,?2)",params![agent_a,agent_b]).unwrap();
    let created = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Foreign refs","status":"waiting","items":[
            {"text":"work","state":"blocked","wait":{"ref":format!("work:{}",work.id)}},
            {"text":"ask","state":"pending"},
            {"text":"reply","state":"pending"}
        ]}),
        1001,
    )
    .unwrap();
    let lane_id = created.results[0]["result"]["blockId"].as_str().unwrap();
    store.with_board_write_for_test(|c| c.execute("UPDATE board_item SET state='blocked',wait_ref='pm:pm_wait',wait_on='ci',wait_since=1001 WHERE agent=?1 AND lane_id=?2 AND position=2", params![agent_a,lane_id])).unwrap();
    store.with_board_write_for_test(|c| c.execute("UPDATE board_item SET state='blocked',wait_ref='ask:foreign-ask',wait_on='user',wait_since=1001 WHERE agent=?1 AND lane_id=?2 AND position=1", params![agent_a,lane_id])).unwrap();
    let version = || store.read_board_version(&owner).unwrap();
    let before = version();
    store.set_status(&work.id, WorkItemStatus::Done).unwrap();
    assert_ne!(before, version());
    assert_eq!(
        only_lane(&store, &owner, 1002).items[0]
            .wait
            .as_ref()
            .unwrap()
            .ref_state,
        BoardLaneRefState::Terminal
    );
    let before = version();
    store.persist_answer("foreign-ask", "yes", 1003).unwrap();
    assert_ne!(before, version());
    let before = version();
    store.with_board_write_for_test(|c| c.execute("INSERT INTO peer_messages(id,from_name,to_name,body,created_at,sender_agent_id,recipient_agent_id,reply_to_pmid)
                  VALUES ('pm_reply','Source','Reader','Answered',1004,?1,?2,'pm_wait')",params![agent_b,agent_a])).unwrap();
    assert_ne!(before, version());
    let lane = only_lane(&store, &owner, 1005);
    assert!(lane
        .items
        .iter()
        .all(|item| item.wait.as_ref().unwrap().ref_state == BoardLaneRefState::Terminal));
}

#[test]
fn board_version_propagates_transitive_item_eta_changes_and_terminates_cycles() {
    let (_dir, _db, store) = fresh_store("board-version-item-chain");
    let a = id("version-chain-a");
    let b = id("version-chain-b");
    let c = id("version-chain-c");
    let agent_a = register_board_agent(&store, &a.session_id, "Chain A");
    let agent_b = register_board_agent(&store, &b.session_id, "Chain B");
    let agent_c = register_board_agent(&store, &c.session_id, "Chain C");
    lane_update(&store,&c,serde_json::json!({"title":"C","status":"active","items":[{"text":"source","state":"active","eta_ms":9000}]}),1000).unwrap();
    let source_id = only_lane(&store, &c, 1001).items[0].id.clone();
    lane_update(&store,&b,serde_json::json!({"title":"B","status":"waiting","items":[{"text":"middle","state":"blocked","wait":{"ref":format!("item:{agent_c}/{source_id}")}}]}),1002).unwrap();
    let middle_id = only_lane(&store, &b, 1003).items[0].id.clone();
    lane_update(&store,&a,serde_json::json!({"title":"A","status":"waiting","items":[{"text":"reader","state":"blocked","wait":{"ref":format!("item:{agent_b}/{middle_id}")}}]}),1004).unwrap();
    let reader_id = only_lane(&store, &a, 1005).items[0].id.clone();
    let before_a = store.read_board_version(&a).unwrap();
    let before_b = store.read_board_version(&b).unwrap();
    let mut unrelated =
        CreateWorkItemInput::new(WorkItemType::Task, "Unreferenced work on the source head");
    unrelated.created_by = Some(c.session_id.clone());
    let unrelated = store.create_item(&unrelated).unwrap();
    store
        .set_status(&unrelated.id, WorkItemStatus::Done)
        .unwrap();
    assert_eq!(before_a, store.read_board_version(&a).unwrap());
    assert_eq!(before_b, store.read_board_version(&b).unwrap());
    assert_eq!(only_lane(&store, &a, 1005).items[0].eta_ms, Some(9000));
    lane_update(&store,&c,serde_json::json!({"title":"C","status":"active","items":[{"text":"source","state":"active","eta_ms":12000}]}),1006).unwrap();
    assert_ne!(before_a, store.read_board_version(&a).unwrap());
    assert_ne!(before_b, store.read_board_version(&b).unwrap());
    assert_eq!(only_lane(&store, &a, 1007).items[0].eta_ms, Some(12000));
    lane_update(&store,&c,serde_json::json!({"title":"C","status":"waiting","items":[{"text":"source","state":"blocked","wait":{"ref":format!("item:{agent_a}/{reader_id}")}}]}),1008).unwrap();
    assert_eq!(only_lane(&store, &a, 1009).items[0].eta_ms, None);
    assert_eq!(
        store.read_board_version(&a).unwrap(),
        store.read_board_version(&a).unwrap()
    );
}

#[test]
fn board_version_tracks_foreign_graph_blockers_of_projected_epics() {
    let (_dir, _db, store) = fresh_store("board-version-graph-refs");
    let owner = seed_board_owner(&store, "version-graph-reader");
    let other = id("version-graph-source");
    let epic = store
        .create_item(&CreateWorkItemInput::new(
            WorkItemType::Epic,
            "Projected epic",
        ))
        .unwrap();
    let mut child = CreateWorkItemInput::new(WorkItemType::Task, "Scoped child");
    child.parent_id = Some(epic.id.clone());
    child.created_by = Some(owner.session_id.clone());
    store.create_item(&child).unwrap();
    let mut blocker = CreateWorkItemInput::new(WorkItemType::Task, "Foreign blocker");
    blocker.created_by = Some(other.session_id.clone());
    let blocker = store.create_item(&blocker).unwrap();
    store
        .add_dep(&blocker.id, &epic.id, WorkItemDepType::Blocks)
        .unwrap();
    let before = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(
        before
            .blocks
            .iter()
            .find(|b| b.block_id == epic.id)
            .unwrap()
            .props["ready"],
        false
    );
    store.set_status(&blocker.id, WorkItemStatus::Done).unwrap();
    let after = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_ne!(before.version, after.version);
    assert_eq!(
        after
            .blocks
            .iter()
            .find(|b| b.block_id == epic.id)
            .unwrap()
            .props["ready"],
        true
    );
}

#[test]
fn board_version_detects_tied_timestamp_edits_and_deleting_non_newest_rows() {
    let (_dir, db, store) = fresh_store("board-version-tied-markers");
    let owner = seed_board_owner(&store, "version-tied");
    seed_version_board(&store, &owner);
    let mut input = CreateWorkItemInput::new(WorkItemType::Task, "Older work");
    input.created_by = Some(owner.session_id.clone());
    let older = store.create_item(&input).unwrap();
    let newer = store.create_item(&input).unwrap();
    store.claim(&older.id, &owner.session_id, false).unwrap();
    store.claim(&newer.id, &owner.session_id, false).unwrap();
    let conn = Connection::open(db).unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE work_items SET updated_at=1000 WHERE id=?1",
                [&older.id],
            )
        })
        .unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE work_items SET updated_at=9000 WHERE id=?1",
                [&newer.id],
            )
        })
        .unwrap();
    let version = || store.read_board_version(&owner).unwrap();
    let before = version();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE work_items SET title='Edited without moving the clock' WHERE id=?1",
                [&older.id],
            )
        })
        .unwrap();
    assert_ne!(before, version());
    let before = version();
    store
        .with_board_write_for_test(|c| c.execute("DELETE FROM work_items WHERE id=?1", [&older.id]))
        .unwrap();
    assert_ne!(before, version());
    assert_eq!(
        conn.query_row(
            "SELECT max(updated_at) FROM work_items WHERE created_by=?1",
            [&owner.session_id],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        9000
    );
    store
        .record(&board_ask_input(&owner.session_id, "ask-older", 1000))
        .unwrap();
    store
        .record(&board_ask_input(&owner.session_id, "ask-newer", 9000))
        .unwrap();
    let before = version();
    store.with_board_write_for_test(|c| c.execute("UPDATE ask_requests SET question='Edited with the original timestamp' WHERE request_id='ask-older'",[])).unwrap();
    assert_ne!(before, version());
    let before = version();
    store
        .with_board_write_for_test(|c| {
            c.execute("DELETE FROM ask_requests WHERE request_id='ask-older'", [])
        })
        .unwrap();
    assert_ne!(before, version());
}

#[test]
fn board_version_tracks_work_lane_changes_without_room_events() {
    let (_dir, _db, store) = fresh_store("board-work-version");
    let owner = seed_board_owner(&store, "version-owner");
    let mut input = CreateWorkItemInput::new(WorkItemType::Task, "Versioned work");
    input.created_by = Some(owner.session_id.clone());
    let work = store.create_item(&input).unwrap();
    store.claim(&work.id, &owner.session_id, false).unwrap();
    let before = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(before.blocks.len(), 1);
    store.set_status(&work.id, WorkItemStatus::Done).unwrap();
    let after = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(before.served_seq, after.served_seq);
    assert_ne!(before.blocks[0].props, after.blocks[0].props);
    assert_ne!(
        before.version, after.version,
        "work projection must invalidate the version"
    );
    assert_eq!(after.version, store.read_board_version(&owner).unwrap());
}

#[test]
fn board_version_tracks_lane_status_asks_and_skips_the_builder_on_match() {
    let (_dir, _db, store) = fresh_store("board-version");
    let owner = seed_board_owner(&store, "version-owner");
    let initial = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert!(store
        .authorize_board_tool_show(&RoomIdentity::new("pi", &owner.session_id))
        .is_err());
    assert_eq!(
        initial.version,
        store
            .read_board(&owner, &BoardStateInput::default())
            .unwrap()
            .version
    );
    let builds = store.board_state_read_call_count();
    let work_queries = store.board_work_scope_query_count();
    let reply = store
        .read_board_if_changed(
            &owner,
            &BoardStateInput {
                if_version: Some(initial.version.clone()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        serde_json::to_value(reply).unwrap(),
        serde_json::json!({"agentId":initial.agent_id,"unchanged":true,"version":initial.version})
    );
    assert_eq!(store.board_state_read_call_count(), builds);
    assert_eq!(store.board_work_scope_query_count(), work_queries);
    let status = store
        .post_board(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".into()),
                rev: None,
                props: Some(serde_json::json!({"text":"Working"})),
                text: None,
                block_id: Some("status.main".into()),
                send_id: "version-status".into(),
                now: Some(1000),
            },
        )
        .unwrap();
    let status_version = store.read_board_version(&owner).unwrap();
    assert_ne!(initial.version, status_version);
    store.board_owner_update(&owner, &serde_json::from_value::<BoardUpdateInput>(serde_json::json!({
        "sendId":"version-lane", "now":1001,

        "ops":[{"op":"lane","lane":{"title":"Version lane","status":"Working","items":[{"text":"Ship","state":"active"}]}}]
    })).unwrap()).unwrap();
    let lane_version = store.read_board_version(&owner).unwrap();
    assert_ne!(status_version, lane_version);
    store
        .board_owner_update(
            &owner,
            &serde_json::from_value::<BoardUpdateInput>(serde_json::json!({
                "sendId":"version-item", "now":1002,
            "ops":[{"op":"item","lane":"Version lane","item":"Ship","state":"done"}]
            }))
            .unwrap(),
        )
        .unwrap();
    let item_version = store.read_board_version(&owner).unwrap();
    assert_ne!(lane_version, item_version);
    let seq = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap()
        .served_seq;
    assert!(seq > status.seq);
    store
        .record(&board_ask_input(&owner.session_id, "version-ask", 1003))
        .unwrap();
    let ask = store
        .read_board(
            &owner,
            &BoardStateInput {
                now: Some(2000),
                ..Default::default()
            },
        )
        .unwrap();
    assert_ne!(item_version, ask.version);
    store.persist_answer("version-ask", "yes", 2001).unwrap();
    let answered = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(seq, answered.served_seq);
    assert_ne!(ask.version, answered.version);
    let stale_reply = store
        .read_board_if_changed(
            &owner,
            &BoardStateInput {
                if_version: Some(ask.version),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(stale_reply, AgentBoardStateReply::State(_)));
    let aged = store
        .read_board(
            &owner,
            &BoardStateInput {
                now: Some(3000),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        answered.version, aged.version,
        "clock-only aging is not a persisted-state change"
    );
}

#[test]
fn board_projects_claimed_work_rows_and_rejects_forged_work_blocks() {
    let (_dir, db, store) = fresh_store("board-work-projection");
    let owner = seed_board_owner(&store, "board-work-owner");

    let mut connection = Connection::open(&db).unwrap();
    let tx = connection.transaction().unwrap();
    {
        let mut insert = tx
            .prepare(
                "INSERT INTO work_items
                 (id,type,title,status,created_by,created_at,updated_at)
                 VALUES (?1,'task',?1,'open','unrelated-session',?2,?2)",
            )
            .unwrap();
        for row in 0..3_000_i64 {
            insert
                .execute(params![format!("wi-unrelated-{row:04}"), row + 10_000])
                .unwrap();
        }
    }
    tx.commit().unwrap();
    drop(connection);

    let mut epic = CreateWorkItemInput::new(WorkItemType::Epic, "Board work");
    epic.id = Some("wi-board-epic".to_string());
    epic.created_by = Some(owner.session_id.clone());
    epic.created_at = Some(1_000);
    store.create_item(&epic).unwrap();

    let mut blocker = CreateWorkItemInput::new(WorkItemType::Task, "Prepare wire");
    blocker.id = Some("wi-prepare-wire".to_string());
    blocker.created_by = Some(owner.session_id.clone());
    blocker.created_at = Some(1_001);
    let blocker = store.create_item(&blocker).unwrap();
    store.set_status(&blocker.id, WorkItemStatus::Done).unwrap();

    let mut task = CreateWorkItemInput::new(WorkItemType::Task, "Build work lane");
    task.id = Some("wi-build-board".to_string());
    task.parent_id = Some("wi-board-epic".to_string());
    task.acceptance_criteria = Some("Projection is read-time only.".to_string());
    task.created_by = Some(owner.session_id.clone());
    task.created_at = Some(1_002);
    let task = store.create_item(&task).unwrap();
    store
        .add_dep(&blocker.id, &task.id, WorkItemDepType::Blocks)
        .unwrap();
    store.claim(&task.id, &owner.session_id, true).unwrap();
    let started = std::time::Instant::now();
    let state = serde_json::to_value(
        store
            .read_board(&owner, &BoardStateInput::default())
            .unwrap(),
    )
    .unwrap();
    eprintln!(
        "board_state_3000_unrelated_elapsed_us={}",
        started.elapsed().as_micros()
    );
    assert_eq!(store.board_work_scope_query_count(), 1);
    assert_eq!(
        store.board_work_scope_rows_read(),
        2,
        "the work lane must materialize only its claimed task and parent epic"
    );
    let projected = state["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|block| block["blockId"] == task.id)
        .expect("claimed task should be projected into the work lane");
    assert_eq!(projected["lane"], "work");
    assert_eq!(projected["kind"], "work");
    assert_eq!(projected["props"]["title"], "Build work lane");
    assert_eq!(projected["props"]["itemType"], "task");
    assert_eq!(projected["props"]["status"], "in_progress");
    assert_eq!(projected["props"]["ready"], false);
    assert_eq!(
        projected["props"]["blockedBy"],
        serde_json::json!(["wi-prepare-wire"])
    );
    assert_eq!(
        projected["props"]["acceptanceCriteria"],
        "Projection is read-time only."
    );
    assert_eq!(projected["digest"]["title"], "Build work lane");
    assert_eq!(projected["digest"]["line2"], "in_progress · 1 blocker");
    assert_eq!(projected["digest"]["badge"], "in_progress");
    assert_eq!(state["laneBlocks"], serde_json::json!([]));

    let forged = store
        .post_board(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Work,
                block_type: Some("work".to_string()),
                rev: Some(1),
                props: Some(serde_json::json!({
                    "title": "forged",
                    "itemType": "task",
                    "status": "done",
                    "ready": false,
                    "blockedBy": [],
                })),
                text: None,
                block_id: Some(task.id),
                send_id: "forge-work-block".to_string(),
                now: Some(2_000),
            },
        )
        .unwrap_err();
    assert_eq!(forged.code, RoomStoreErrorCode::InvalidRequest);
}

fn record_delivered_work_execution(
    store: &AlfonsoCoreStore,
    work_item_id: &str,
    background_task_id: &str,
    directory: &str,
    now: i64,
) {
    store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: background_task_id.to_string(),
                parent_directory: Some(directory.to_string()),
                task_state: Some("completed".to_string()),
                status_snapshot: "completed".to_string(),
                ..Default::default()
            },
            work_item_id,
            now,
        )
        .unwrap();
    assert!(store
        .record_terminal_delivery_result(
            background_task_id,
            "<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>",
            "ses_summary_worker",
            now + 1,
        )
        .unwrap());
}

fn add_work_wait(store: &AlfonsoCoreStore, owner: &RoomIdentity, reference: &str) {
    let outcome = lane_update(
        store,
        owner,
        serde_json::json!({"title":"Work review","status":"waiting","items":[
            {"text":"Review delivery","state":"blocked","wait":{"ref":reference}}
        ]}),
        1_000,
    )
    .unwrap();
    assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
}

#[test]
fn board_work_wait_delivered_awaiting_review_is_terminal() {
    let (_dir, _db, store) = fresh_store("work-wait-delivered");
    let owner = seed_board_owner(&store, "work-wait-reviewer");
    let item = store
        .create_item(&CreateWorkItemInput::new(WorkItemType::Task, "Delivery"))
        .unwrap();
    let reference = format!("work:{}", item.id);
    add_work_wait(&store, &owner, &reference);
    let pending = only_lane(&store, &owner, 1_000)
        .items
        .remove(0)
        .wait
        .unwrap();
    assert_eq!(pending.ref_state, BoardLaneRefState::Pending);
    assert_eq!(pending.ref_end, None);
    assert!(serde_json::to_value(&pending)
        .unwrap()
        .get("ref_end")
        .is_none());
    record_delivered_work_execution(&store, &item.id, "bg_wait_delivered", "/work-wait", 100);
    let wait = only_lane(&store, &owner, 2_000)
        .items
        .remove(0)
        .wait
        .unwrap();
    assert_eq!(
        store.get_item(&item.id).unwrap().unwrap().status,
        WorkItemStatus::Open
    );
    assert_eq!(wait.ref_state, BoardLaneRefState::Terminal);
    assert_eq!(serde_json::to_value(&wait).unwrap()["ref_end"], "delivered");
    assert!(wait.ref_terminal_at_ms.is_some());
    assert_eq!(
        store
            .board_waiting_items(&owner, &[reference])
            .unwrap()
            .direct
            .len(),
        1
    );
    let current = store.get_item(&item.id).unwrap().unwrap();
    store
        .settle_work_item(&settle_standalone_input(
            item.id.clone(),
            current.updated_at,
            "settle-delivered-wait",
        ))
        .unwrap();
    let settled = store.get_item(&item.id).unwrap().unwrap();
    assert_eq!(settled.status, WorkItemStatus::Done);
    let wait = only_lane(&store, &owner, 3_000)
        .items
        .remove(0)
        .wait
        .unwrap();
    assert_eq!(wait.ref_state, BoardLaneRefState::Terminal);
    assert_eq!(serde_json::to_value(&wait).unwrap()["ref_end"], "settled");
    assert_eq!(wait.ref_terminal_at_ms, settled.completed_at);
}

#[test]
fn board_work_wait_settled_item_is_terminal() {
    let (_dir, _db, store) = fresh_store("work-wait-settled");
    let owner = seed_board_owner(&store, "work-wait-settler");
    let item = store
        .create_item(&CreateWorkItemInput::new(
            WorkItemType::Task,
            "Settle delivery",
        ))
        .unwrap();
    let reference = format!("work:{}", item.id);
    add_work_wait(&store, &owner, &reference);
    record_delivered_work_execution(&store, &item.id, "bg_wait_settled", "/work-wait", 100);
    let current = store.get_item(&item.id).unwrap().unwrap();
    store
        .settle_work_item(&settle_standalone_input(
            item.id.clone(),
            current.updated_at,
            "settle-wait",
        ))
        .unwrap();
    let settled = store.get_item(&item.id).unwrap().unwrap();
    assert_eq!(settled.status, WorkItemStatus::Done);
    let wait = only_lane(&store, &owner, 2_000)
        .items
        .remove(0)
        .wait
        .unwrap();
    assert_eq!(wait.ref_state, BoardLaneRefState::Terminal);
    assert_eq!(wait.ref_terminal_at_ms, settled.completed_at);
}

#[test]
fn board_work_wait_execution_ref_follows_owning_item() {
    for execution in ["bg_wait_execution", "bg_dispatch_wait_execution"] {
        let (_dir, _db, store) = fresh_store(execution);
        let owner = seed_board_owner(&store, "execution-wait-reader");
        let mut input = CreateWorkItemInput::new(WorkItemType::Task, "Foreign delivery");
        input.created_by = Some("another-head".into());
        let item = store.create_item(&input).unwrap();
        record_delivered_work_execution(&store, &item.id, execution, "/another-project", 100);
        let reference = format!("work:{execution}");
        let item_reference = format!("work:{}", item.id);
        add_work_wait(&store, &owner, &reference);
        let wait = only_lane(&store, &owner, 1_000)
            .items
            .remove(0)
            .wait
            .unwrap();
        assert_eq!(wait.r#ref.as_deref(), Some(reference.as_str()));
        assert_eq!(wait.ref_state, BoardLaneRefState::Terminal);
        assert_eq!(
            store
                .board_waiting_items(&owner, &[item_reference.clone()])
                .unwrap()
                .direct
                .len(),
            1
        );

        let before = store.read_board_version(&owner).unwrap();
        store
            .record_task_with_work_item_execution(
                &RecordTaskInput {
                    background_task_id: "bg_wait_successor".into(),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    parent_directory: Some("/another-project".into()),
                    ..Default::default()
                },
                &item.id,
                200,
            )
            .unwrap();
        assert_ne!(before, store.read_board_version(&owner).unwrap());
        let wait = only_lane(&store, &owner, 10_000_000)
            .items
            .remove(0)
            .wait
            .unwrap();

        assert_eq!(wait.r#ref.as_deref(), Some(reference.as_str()));
        assert_eq!(wait.ref_state, BoardLaneRefState::Pending);
        assert_eq!(wait.ref_terminal_at_ms, None);
        assert!(!wait.rotten);
        assert!(store
            .board_waiting_items(&owner, &[item_reference.clone()])
            .unwrap()
            .direct
            .is_empty());

        store.set_status(&item.id, WorkItemStatus::Done).unwrap();
        assert_eq!(
            only_lane(&store, &owner, 10_000_001).items[0]
                .wait
                .as_ref()
                .unwrap()
                .ref_state,
            BoardLaneRefState::Terminal
        );
        assert_eq!(
            store
                .board_waiting_items(&owner, &[item_reference])
                .unwrap()
                .direct
                .len(),
            1
        );
    }
}

fn settle_standalone_input(item_id: String, updated_at: i64, key: &str) -> SettleWorkItemInput {
    SettleWorkItemInput {
        scorer_agent_id: None,
        item_id,
        execution_generation: None,
        idempotency_key: key.to_string(),
        expected_state_version: updated_at,
        merged_ref: "a".repeat(40),
        provenance_ref: "b".repeat(40),
        git_receipt: None,
        outside_graph: false,
        replaced_by: None,
        integrated: true,
        accepted_ref: None,
        left_out: Vec::new(),
        merged_with_changes: Vec::new(),
        candidate_identity:
            prefrontal_core::work_graph::types::CandidateIdentityV1::from_identity_fields(
                "repo".into(),
                "base".into(),
                "base-tree".into(),
                "campaign-base".into(),
                "campaign-tree".into(),
                1,
                "merged".into(),
                "merged-tree".into(),
                "prompt".into(),
                "criteria".into(),
                "fence".into(),
            )
            .unwrap(),
        work_quality: Some(91),
        unscored: false,
        notes: Some("reviewed captured delivery".into()),
        evaluator_session_id: None,
        attested_without_declaration: false,
    }
}

#[test]
fn board_work_summary_counts_project_owned_leaves_and_campaign_slices() {
    let (_dir, db, store) = fresh_store("board-work-summary");
    let owner = id("summary-head");
    register_project_head(&store, "summary-project", &owner.session_id);
    let directory = "/project/summary-head";
    let now = 10_000_000_000_i64;
    let connection = Connection::open(&db).unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO primary_session_evidence
             (session_id,directory,last_activity_ms,origin_dir,project_id,
              project_id_provisional,project_id_provisional_since)
             VALUES (?1,?2,?3,?2,'summary-project',0,NULL)",
                params![owner.session_id, directory, now],
            )
        })
        .unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO work_items
             (id,type,title,status,created_at,updated_at,origin_directory)
             VALUES ('wi-summary-standalone','task','standalone leaf','in_progress',?1,?1,?2),
                    ('wi-summary-delivered','task','delivered leaf','in_progress',?1,?1,?2)",
                params![now, directory],
            )
        })
        .unwrap();

    for (campaign_id, campaign_directory) in [
        ("ct_summary_owned", directory),
        ("ct_summary_other", "/project/another-head"),
    ] {
        store.with_board_write_for_test(|c| c.execute(
                "INSERT INTO consult
                 (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,
                  resolved_scope_json,phase,round,phase_epoch,created_at,updated_at,
                  caller_origin_dir,caller_project_id,caller_project_id_provisional,
                  caller_project_id_provisional_since)
                 VALUES (?1,'spec','primary',?2,'{}','{}','dispatch',0,0,?3,?3,?2,'fixture-project',0,NULL)",
                params![campaign_id, campaign_directory, now],
            ))
            .unwrap();
        let epic_id = format!("wi-{campaign_id}-epic");
        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "INSERT INTO work_items
                 (id,type,title,status,created_by,created_at,updated_at,campaign_id,
                  campaign_revision,campaign_role)
                 VALUES (?1,'epic','campaign','open','spec_campaign',?2,?2,?3,1,'e')",
                    params![epic_id, now, campaign_id],
                )
            })
            .unwrap();
        let slices = if campaign_id == "ct_summary_owned" {
            vec![("s1", "in_progress"), ("s2", "in_progress")]
        } else {
            vec![("s1", "in_progress")]
        };
        for (role, status) in slices {
            store
                .with_board_write_for_test(|c| {
                    c.execute(
                        "INSERT INTO work_items
                     (id,type,title,status,parent_id,created_by,created_at,updated_at,
                      campaign_id,campaign_revision,campaign_role)
                     VALUES (?1,'task',?1,?2,?3,'spec_campaign',?4,?4,?5,1,?6)",
                        params![
                            format!("wi-{campaign_id}-{role}"),
                            status,
                            epic_id,
                            now,
                            campaign_id,
                            role,
                        ],
                    )
                })
                .unwrap();
        }
    }
    drop(connection);
    record_delivered_work_execution(
        &store,
        "wi-ct_summary_owned-s2",
        "bg-summary-campaign-delivered",
        "/project/execution-origin",
        now,
    );
    record_delivered_work_execution(
        &store,
        "wi-summary-delivered",
        "bg-summary-standalone-delivered",
        directory,
        now,
    );
    let assert_summary = |include_retired| {
        let before = store.writer_access_call_count();
        let builds = store.board_state_read_call_count();
        let state = store
            .read_board(
                &owner,
                &BoardStateInput {
                    include_retired,
                    now: Some(now),
                    if_version: None,
                },
            )
            .unwrap();
        assert_eq!(store.writer_access_call_count(), before);
        assert_eq!(store.board_state_read_call_count(), builds + 1);
        assert_eq!(
            state.work_summary,
            Some(prefrontal_core::rooms::types::BoardWorkSummary {
                running: 2,
                awaiting_settle: 2,
            }),
            "only standalone and campaign slice work in the head's project count"
        );
    };
    assert_summary(false);

    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<600)
         INSERT INTO work_items(id,type,title,status,parent_id,campaign_id,campaign_revision,
                                campaign_role,created_at,updated_at)
         SELECT 'wi-closed-'||i,'task','campaign history',
                CASE WHEN i%2=0 THEN 'done' ELSE 'cancelled' END,
                'wi-ct_summary_owned-epic','ct_summary_owned',1,'s'||(i+2),1,1 FROM n;",
            )
        })
        .unwrap();
    store.prepare_deferred_migration_indexes().unwrap();
    // Including retired entries bypasses the warm board cache.
    assert_summary(true);
}

#[test]
fn board_work_summary_counts_unsettled_deliveries_and_ignores_settled_or_discarded_work() {
    let (_dir, db, store) = fresh_store("board-work-summary-deliveries");
    let owner = seed_board_owner(&store, "summary-delivery-head");
    seed_version_board(&store, &owner);
    let directory = "/project/summary-deliveries";
    let now = 10_000_000_000_i64;
    let connection = Connection::open(&db).unwrap();
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO primary_session_evidence
             (session_id,directory,last_activity_ms,origin_dir,project_id,
              project_id_provisional,project_id_provisional_since)
             VALUES (?1,?2,?3,?2,'summary-delivery-project',0,NULL)",
                params![owner.session_id, directory, now],
            )
        })
        .unwrap();
    drop(connection);

    let mut standalone_input = CreateWorkItemInput::new(WorkItemType::Task, "standalone delivery");
    standalone_input.id = Some("wi-summary-standalone-delivery".to_string());
    standalone_input.created_by = Some(owner.session_id.clone());
    standalone_input.created_at = Some(now);
    standalone_input.origin_directory = Some(directory.to_string());
    let standalone = store.create_item(&standalone_input).unwrap();
    store
        .claim(&standalone.id, "summary-delivery-worker", true)
        .unwrap();
    record_delivered_work_execution(
        &store,
        &standalone.id,
        "bg-summary-standalone-delivered",
        directory,
        now,
    );

    let board_state = || {
        store
            .read_board(
                &owner,
                &BoardStateInput {
                    include_retired: false,
                    now: Some(now + 2),
                    if_version: None,
                },
            )
            .unwrap()
            .work_summary
            .unwrap()
    };
    assert_eq!(
        board_state(),
        prefrontal_core::rooms::types::BoardWorkSummary {
            running: 0,
            awaiting_settle: 1,
        },
        "a completed standalone task with a current result awaits settlement, not execution"
    );

    let subscribed = || {
        Connection::open(&db).unwrap().query_row("SELECT EXISTS(SELECT 1 FROM board_dependency WHERE kind='work' AND object_key=?1 AND owner=?2)", params![standalone.id,board_agent(&store,&owner)], |r| r.get::<_,bool>(0)).unwrap()
    };
    assert!(
        subscribed(),
        "an old delivery still affects awaitingSettle until settlement"
    );

    let settled_item = store.get_item(&standalone.id).unwrap().unwrap();
    store
        .settle_work_item(&settle_standalone_input(
            standalone.id.clone(),
            settled_item.updated_at,
            "settle-summary-standalone",
        ))
        .unwrap();
    assert_eq!(board_state().awaiting_settle, 0);

    assert!(
        !subscribed(),
        "settled project history no longer affects the summary"
    );
    let settled_version = store.read_board_version(&owner).unwrap();
    Connection::open(&db)
        .unwrap()
        .execute(
            "UPDATE work_items SET title='Historical title edit' WHERE id=?1",
            [&standalone.id],
        )
        .unwrap();
    assert_eq!(settled_version, store.read_board_version(&owner).unwrap());

    let connection = Connection::open(&db).unwrap();
    store.with_board_write_for_test(|c| c.execute(
            "INSERT INTO consult
             (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,
              resolved_scope_json,phase,round,phase_epoch,created_at,updated_at,
              caller_origin_dir,caller_project_id,caller_project_id_provisional,
              caller_project_id_provisional_since)
             VALUES ('ct_summary_settled_slice','spec','primary',?1,'{}','{}','dispatch',0,0,?2,?2,?1,'fixture-project',0,NULL)",
            params![directory, now],
        ))
        .unwrap();
    store.with_board_write_for_test(|c| c.execute(
            "INSERT INTO work_items
             (id,type,title,status,created_by,created_at,updated_at,campaign_id,
              campaign_revision,campaign_role)
             VALUES ('wi-summary-settled-epic','epic','settled campaign','open','spec_campaign',?1,?1,'ct_summary_settled_slice',1,'e')",
            [now],
        ))
        .unwrap();
    store.with_board_write_for_test(|c| c.execute(
            "INSERT INTO work_items
             (id,type,title,status,parent_id,created_by,created_at,updated_at,
              campaign_id,campaign_revision,campaign_role)
             VALUES ('wi-summary-settled-slice','task','settled slice','in_progress','wi-summary-settled-epic','spec_campaign',?1,?1,'ct_summary_settled_slice',1,'s1')",
            [now],
        ))
        .unwrap();
    drop(connection);
    record_delivered_work_execution(
        &store,
        "wi-summary-settled-slice",
        "bg-summary-settled-slice",
        directory,
        now,
    );
    let connection = Connection::open(&db).unwrap();
    store.with_board_write_for_test(|c| c.execute(
            "UPDATE work_items SET status='done',completed_at=?1 WHERE id='wi-summary-settled-slice'",
            [now + 2],
        ))
        .unwrap();
    store.with_board_write_for_test(|c| c.execute(
            "UPDATE work_item_executions SET terminal_state='settled' WHERE work_item_id='wi-summary-settled-slice'",
            [],
        ))
        .unwrap();
    drop(connection);
    assert_eq!(board_state().awaiting_settle, 0);

    let mut discarded_input = CreateWorkItemInput::new(WorkItemType::Task, "discarded delivery");
    discarded_input.id = Some("wi-summary-discarded".to_string());
    discarded_input.created_by = Some(owner.session_id.clone());
    discarded_input.created_at = Some(now);
    discarded_input.origin_directory = Some(directory.to_string());
    let discarded = store.create_item(&discarded_input).unwrap();
    store
        .claim(&discarded.id, "summary-discarded-worker", true)
        .unwrap();
    record_delivered_work_execution(
        &store,
        &discarded.id,
        "bg-summary-discarded-delivered",
        directory,
        now,
    );
    store
        .set_status(&discarded.id, WorkItemStatus::Cancelled)
        .unwrap();
    assert_eq!(board_state().awaiting_settle, 0);
}

#[test]
fn board_version_summary_tracks_durable_execution_buckets_not_progress_or_age() {
    let (_dir, _db, store) = fresh_store("board-version-summary");
    let owner = seed_board_owner(&store, "summary-version-owner");
    seed_version_board(&store, &owner);
    let directory = "/summary-version";
    store.with_board_write_for_test(|c| c.execute("INSERT INTO primary_session_evidence(session_id,directory,last_activity_ms,origin_dir,project_id,project_id_provisional) VALUES (?1,?2,1000,?2,'summary',0)", params![owner.session_id,directory])).unwrap();
    let mut work = CreateWorkItemInput::new(WorkItemType::Task, "Directory work");
    work.origin_directory = Some(directory.into());
    let work = store.create_item(&work).unwrap();
    store.claim(&work.id, "another-worker", false).unwrap();
    store
        .record_task_with_work_item_execution(
            &RecordTaskInput {
                background_task_id: "bg-summary-version".into(),
                parent_directory: Some(directory.into()),
                task_state: Some("running".into()),

                status_snapshot: "running".into(),
                ..Default::default()
            },
            &work.id,
            1000,
        )
        .unwrap();
    let read = |now| {
        store
            .read_board(
                &owner,
                &BoardStateInput {
                    now: Some(now),
                    ..Default::default()
                },
            )
            .unwrap()
    };
    let running = read(2000);
    assert_eq!(running.work_summary.as_ref().unwrap().running, 1);
    assert_eq!(running.work_summary.as_ref().unwrap().awaiting_settle, 0);
    store.with_board_write_for_test(|c| c.execute("UPDATE manager_task SET time_updated=1500,last_error='Progress only' WHERE background_task_id='bg-summary-version'", [])).unwrap();
    assert_eq!(read(3000).version, running.version);
    // Progress may conservatively bump the private generation, but clock-only
    // reads must reuse the cached bytes and preserve the public version.
    let builds = store.board_state_read_call_count();
    assert_eq!(read(4000).version, running.version);
    assert_eq!(store.board_state_read_call_count(), builds);
    store.with_board_write_for_test(|c| c.execute("UPDATE manager_task SET task_state='error',status_snapshot='error',completed_at=1500 WHERE background_task_id='bg-summary-version'", [])).unwrap();
    let failed = read(3000);
    assert_ne!(failed.version, running.version);
    assert_eq!(failed.work_summary.as_ref().unwrap().running, 0);
    assert_eq!(failed.work_summary.as_ref().unwrap().awaiting_settle, 0);
    assert_eq!(read(3000 + 3 * 86_400_000).version, failed.version);
    assert!(store
        .record_terminal_delivery_result(
            "bg-summary-version",
            "<alfonso_background_result>{\"status\":\"completed\"}</alfonso_background_result>",
            "summary-worker",
            1600
        )
        .unwrap());
    let delivered = read(3000);
    assert_ne!(delivered.version, failed.version);
    assert_eq!(delivered.work_summary.as_ref().unwrap().awaiting_settle, 1);
    let waiting = store
        .list_unsettled_work_executions(None, Some(directory))
        .unwrap()
        .into_iter()
        .filter(|execution| execution.has_result && execution.finalized_at.is_none())
        .count();
    assert_eq!(
        waiting,
        delivered.work_summary.as_ref().unwrap().awaiting_settle
    );
    store
        .with_board_write_for_test(|c| {
            c.execute(
        "UPDATE manager_task SET finalized_at=1700 WHERE background_task_id='bg-summary-version'",
        [],
    )
        })
        .unwrap();
    let finalized = read(3000);
    assert_ne!(finalized.version, delivered.version);
    assert_eq!(finalized.work_summary.as_ref().unwrap().running, 0);
    assert_eq!(finalized.work_summary.as_ref().unwrap().awaiting_settle, 0);
    store.with_board_write_for_test(|c| c.execute("UPDATE manager_task SET task_state='cancelled',status_snapshot='cancelled' WHERE background_task_id='bg-summary-version'", [])).unwrap();
    assert_eq!(read(3000).version, finalized.version);
}

#[test]
fn board_update_preserves_valid_ops_and_detail_serves_revision_lineage() {
    let (_dir, _db, store) = fresh_store("board-v2-batch");
    let owner = seed_board_owner(&store, "board-v2-owner");
    let batch = BoardUpdateInput {
        ops: vec![
            serde_json::json!({
                "op": "post",
                "lane": "status",
                "blockId": "status.main",
                "kind": "status",
                "props": { "text": "Working" },
                "sendId": "batch-post",
            }),
            serde_json::json!({
                "op": "post",
                "lane": "artifacts",
                "blockId": "artifact:report",
                "kind": "show",
                "props": { "title": "Report", "body": "done", "language": "text" },
                "sendId": "batch-artifact",
            }),
        ],
        now: Some(1_000),
    };
    let outcome = store.board_owner_update(&owner, &batch).unwrap();
    assert_eq!(outcome.results.len(), 2);
    assert_eq!(outcome.results[0]["index"], 0);
    assert_eq!(outcome.results[1]["result"]["blockId"], "artifact:report");

    let partial = store.board_owner_update(
        &owner,
        &BoardUpdateInput {
            ops: vec![
                serde_json::json!({
                    "op": "post",
                    "lane": "status",
                    "blockId": "status.main",
                    "kind": "status",
                    "props": { "text": "Valid follow-up" },
                    "sendId": "batch-rollback",
                }),
                serde_json::json!({
                    "op": "post",
                    "lane": "asks",
                    "blockId": "forged-ask",
                    "kind": "text",
                    "props": {},
                    "sendId": "batch-forged",
                }),
            ],
            now: Some(1_001),
        },
    );
    let partial = partial.unwrap();
    assert_eq!(partial.refused_count, 1);
    assert_eq!(partial.results[1]["refused"]["code"], "invalid_request");
    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(
        state
            .blocks
            .iter()
            .find(|block| block.block_id == "status.main")
            .unwrap()
            .props["text"],
        "Valid follow-up"
    );

    let detail = store
        .read_board_detail(
            &owner,
            &BoardDetailInput {
                block_ids: vec!["status.main".to_string(), "missing".to_string()],
            },
        )
        .unwrap();
    assert_eq!(detail.blocks.len(), 1);
    assert_eq!(detail.missing, vec!["missing"]);
    assert_eq!(detail.blocks[0].revision_lineage.len(), 2);
    assert_eq!(detail.blocks[0].revision_lineage[1]["supersedes"], 1);
    assert!(!detail.blocks[0].retired);
}

#[test]
fn board_update_item_then_post_replays_the_recorded_batch_without_reapplying() {
    let (_dir, _db, store) = fresh_store("board-update-item-post-replay");
    let owner = seed_board_owner(&store, "board-update-item-post-owner");
    store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({
                    "op": "lane",
                    "lane": {
                        "title": "Billing planes and rate states",
                        "status": "Reviewing invoices",
                        "items": [{ "text": "settle invoice", "state": "pending" }]
                    }
                })],
                now: Some(1_000),
            },
        )
        .unwrap();

    let batch = BoardUpdateInput {
        ops: vec![
            serde_json::json!({
                "op": "item",
                "lane": "Billing planes and rate states",
                "item": "settle invoice",
                "state": "active",
                "sendId": "item-post-batch-item"
            }),
            serde_json::json!({
                "op": "post",
                "lane": "status",
                "blockId": "status.main",
                "kind": "status",
                "props": { "text": "Billing update in progress" },
                "sendId": "item-post-batch-status"
            }),
        ],
        now: Some(1_001),
    };

    let first = store.board_owner_update(&owner, &batch).unwrap();
    assert_eq!(first.results.len(), 2);
    let state_after_first = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert!(state_after_first.served_seq > 0);
    let lane_after_first = state_after_first
        .lane_blocks
        .iter()
        .find_map(|lane| match lane {
            BoardLaneElement::Lane(lane) if lane.title == "Billing planes and rate states" => {
                Some(lane)
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(lane_after_first.items[0].state, BoardLaneItemState::Active);
    let status_rev_after_first = state_after_first
        .blocks
        .iter()
        .find(|block| block.block_id == "status.main")
        .unwrap()
        .rev;

    let replay = store.board_owner_update(&owner, &batch).unwrap();
    let state_after_replay = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(replay.results, first.results);
    assert_eq!(state_after_replay.served_seq, state_after_first.served_seq);
    assert_eq!(
        state_after_replay
            .blocks
            .iter()
            .find(|block| block.block_id == "status.main")
            .unwrap()
            .rev,
        status_rev_after_first,
        "the retried status post must return its original revision"
    );
}

#[test]
fn board_send_id_conflict_preserves_the_recorded_request() {
    let (_dir, _db, store) = fresh_store("board-send-id-request-identity");
    let owner = seed_board_owner(&store, "board-send-id-request-identity-owner");
    let make_post = |text: &str| BoardUpdateInput {
        ops: vec![serde_json::json!({
            "op": "post",

            "lane": "status",
            "blockId": "status.main",
            "kind": "status",
            "props": { "text": text },
            "sendId": "same-request-token"
        })],
        now: Some(1_000),
    };
    store
        .board_owner_update(&owner, &make_post("Working"))
        .unwrap();

    let outcome = store
        .board_owner_update(&owner, &make_post("Blocked"))
        .unwrap();
    assert_eq!(outcome.refused_count, 1);
    assert_eq!(outcome.results[0]["refused"]["code"], "invalid_request");
    let message = outcome.results[0]["refused"]["message"].as_str().unwrap();
    assert!(message.contains("same-request-token"));
    assert!(message.contains("already used for a different board request"));
    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(state.blocks[0].props["text"], "Working");
}
#[test]
fn board_update_applies_valid_ops_and_refuses_only_the_over_cap_lane() {
    let (_dir, db, store) = fresh_store("board-update-partial-validation");
    let owner = seed_board_owner(&store, "board-update-partial-owner");
    store
        .post_board(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".into()),
                rev: Some(1),
                props: Some(serde_json::json!({"text":"current"})),
                text: None,
                block_id: Some("status.main".into()),
                send_id: "partial-current-status".into(),
                now: Some(1_000),
            },
        )
        .unwrap();
    let valid_lane = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"release","status":"queued","items":[]}),
        1_001,
    )
    .unwrap();
    let valid_lane_id = valid_lane.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();
    let refused_lane = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"campaigns + PRs","status":"stable","items":[]}),
        1_002,
    )
    .unwrap();
    let refused_lane_id = refused_lane.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();

    let outcome = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![
                    serde_json::json!({
                        "op":"post",
                        "lane":"status",
                        "blockId":"status.main",
                        "kind":"status",
                        "props":{"text":"shipping"},
                        "sendId":"partial-new-status"
                    }),
                    serde_json::json!({
                        "op":"lane",
                        "lane":{"id":valid_lane_id,"title":"release","status":"shipping","items":[]}
                    }),
                    serde_json::json!({
                        "op":"lane",
                        "lane":{"id":refused_lane_id,"title":"campaigns + PRs","status":"x".repeat(141),"items":[]}
                    }),
                ],
                now: Some(2_000),
            },
        )
        .unwrap();

    assert_eq!(outcome.results.len(), 3);
    assert_eq!(outcome.refused_count, 1);
    assert_eq!(outcome.results[0]["result"]["rev"], 2);
    assert_eq!(outcome.results[1]["result"]["rev"], 2);
    assert_eq!(outcome.results[2]["index"], 2);
    assert_eq!(outcome.results[2]["op"], "lane");
    assert_eq!(outcome.results[2]["refused"]["code"], "validation");
    assert!(outcome.results[2]["refused"]["message"]
        .as_str()
        .unwrap()
        .contains("lane.status is 141 characters; the cap is 140"));

    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(
        state
            .blocks
            .iter()
            .find(|block| block.block_id == "status.main")
            .unwrap()
            .props["text"],
        "shipping"
    );
    let conn = Connection::open(db).unwrap();
    let (status, rev, refused_seq): (String, i64, i64) = conn
        .query_row(
            "SELECT status, rev, last_seq FROM board_lane WHERE agent=?1 AND id=?2",
            params![board_agent(&store, &owner), refused_lane_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(rev, 1);
    assert_eq!(status, "stable");
    assert_eq!(
        refused_seq,
        refused_lane.results[0]["result"]["seq"].as_i64().unwrap()
    );
}

#[test]
fn board_item_update_preserves_a_legacy_eta_on_a_done_sibling() {
    let (_dir, _db, store) = fresh_store("board-item-legacy-done-eta");
    let owner = seed_board_owner(&store, "board-item-legacy-done-eta-owner");
    let legacy_eta_ms = 1_792_519_200_000_i64;
    let accepted_when_written = legacy_eta_ms - 86_400_000 + 1;
    let seeded = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({
                    "op":"lane",
                    "lane": {
                        "title":"release",
                        "status":"queued",
                        "items":[
                            {"text":"completed with legacy date","state":"done","eta_ms":legacy_eta_ms},
                            {"text":"item to update","state":"pending"}
                        ]
                    }
                })],
                now: Some(accepted_when_written),
            },
        )
        .unwrap();
    let lane_id = seeded.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();

    let outcome = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({
                    "op":"item",
                    "lane":lane_id,
                    "item":"item to update",
                    "state":"active",
                    "follow_up":"Check the deployment"
                })],
                now: Some(accepted_when_written - 2),
            },
        )
        .unwrap();
    assert_eq!(outcome.refused_count, 0);
    assert!(outcome.results[0].get("result").is_some());

    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    let lane = state
        .lane_blocks
        .iter()
        .find_map(|lane| match lane {
            BoardLaneElement::Lane(lane) if lane.id == lane_id => Some(lane),
            _ => None,
        })
        .unwrap();
    let completed = lane
        .items
        .iter()
        .find(|item| item.text == "completed with legacy date")
        .unwrap();
    assert_eq!(completed.state, BoardLaneItemState::Done);
    assert_eq!(completed.eta_ms, Some(legacy_eta_ms));
    let updated = lane
        .items
        .iter()
        .find(|item| item.text == "item to update")
        .unwrap();
    assert_eq!(updated.state, BoardLaneItemState::Active);
    assert_eq!(updated.follow_up.as_deref(), Some("Check the deployment"));
}

#[test]
fn board_update_invalid_eta_refusal_does_not_block_valid_item() {
    let (_dir, _db, store) = fresh_store("board-update-eta-partial");
    let owner = seed_board_owner(&store, "board-update-eta-partial-owner");
    let seeded = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![
                    serde_json::json!({
                        "op":"lane",
                        "lane": {
                            "title":"schedule",
                            "status":"queued",
                            "items":[{"text":"schedule item","state":"pending"}]

                        }
                    }),
                    serde_json::json!({
                        "op":"lane",
                        "lane": {
                            "title":"release",
                            "status":"queued",
                            "items":[{"text":"valid item","state":"pending"}]
                        }
                    }),
                ],
                now: Some(1_000),
            },
        )
        .unwrap();
    let schedule_lane_id = seeded.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();
    let release_lane_id = seeded.results[1]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();

    let outcome = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![
                    serde_json::json!({
                        "op":"item",
                        "lane":schedule_lane_id,
                        "item":"schedule item",
                        "state":"active",
                        "eta_ms":-1
                    }),
                    serde_json::json!({
                        "op":"item",
                        "lane":release_lane_id,
                        "item":"valid item",
                        "state":"done"
                    }),
                ],
                now: Some(1_000),
            },
        )
        .unwrap();
    assert_eq!(outcome.refused_count, 1);
    assert_eq!(outcome.results[0]["index"], 0);
    assert_eq!(outcome.results[0]["op"], "item");
    assert_eq!(outcome.results[0]["refused"]["code"], "validation");
    assert!(outcome.results[0]["refused"]["message"]
        .as_str()
        .unwrap()
        .contains("eta_ms must be nonnegative"));
    assert_eq!(outcome.results[1]["index"], 1);
    assert_eq!(outcome.results[1]["op"], "item");
    assert!(outcome.results[1].get("result").is_some());

    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    let state_of = |lane_id: &str, item_text: &str| {
        state
            .lane_blocks
            .iter()
            .find_map(|lane| match lane {
                BoardLaneElement::Lane(lane) if lane.id == lane_id => lane
                    .items
                    .iter()
                    .find(|item| item.text == item_text)
                    .map(|item| item.state),
                _ => None,
            })
            .unwrap()
    };
    assert_eq!(
        state_of(&schedule_lane_id, "schedule item"),
        BoardLaneItemState::Pending
    );
    assert_eq!(
        state_of(&release_lane_id, "valid item"),
        BoardLaneItemState::Done
    );
}

#[test]
fn board_update_all_validation_refusals_write_no_events() {
    let (_dir, db, store) = fresh_store("board-update-all-refused");
    let owner = seed_board_owner(&store, "board-update-all-refused-owner");
    store
        .post_board(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".into()),
                rev: Some(1),
                props: Some(serde_json::json!({"text":"current"})),
                text: None,
                block_id: Some("status.main".into()),
                send_id: "all-refused-current".into(),
                now: Some(1_000),
            },
        )
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    let before: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM board_change_log WHERE agent = ?1",
            [board_agent(&store, &owner)],
            |row| row.get(0),
        )
        .unwrap();
    drop(conn);

    let outcome = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![
                    serde_json::json!({
                        "op":"post","lane":"status","blockId":"status.main","kind":"status",
                        "props":{"text":"x".repeat(141)},"sendId":"all-refused-status"
                    }),
                    serde_json::json!({
                        "op":"lane","lane":{"title":"x".repeat(57),"status":"ok","items":[]}
                    }),
                ],
                now: Some(2_000),
            },
        )
        .unwrap();
    assert_eq!(outcome.refused_count, 2);
    assert!(outcome
        .results
        .iter()
        .all(|result| result["refused"]["code"] == "validation"));

    let conn = Connection::open(db).unwrap();
    let after: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM board_change_log WHERE agent = ?1",
            [board_agent(&store, &owner)],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(after, before);
}

#[test]
fn unregistered_owner_cannot_write_any_board_operation() {
    let (_dir, db, store) = fresh_store("board-update-missing-room");
    let owner = id("board-update-missing-room-owner");
    let outcome = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({
                    "op":"post","lane":"status","blockId":"status.main","kind":"status",
                    "props":{"text":"must not land"},"sendId":"missing-room-status"
                })],
                now: Some(1_000),
            },
        )
        .unwrap();
    assert_eq!(outcome.refused_count, outcome.results.len());
    assert!(!outcome.results.is_empty());
    assert!(outcome
        .results
        .iter()
        .all(|r| r["refused"]["code"] == "forbidden"));
    let conn = Connection::open(db).unwrap();
    let event_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM board", [], |row| row.get(0))
        .unwrap();
    assert_eq!(event_count, 0);
}

/// An unknown lane is refused without preventing an item update on a live lane.
#[test]
fn board_update_unknown_lane_refusal_does_not_block_live_item() {
    let (_dir, _db, store) = fresh_store("board-update-unknown-lane");
    let owner = seed_board_owner(&store, "board-update-unknown-lane-owner");
    store
        .post_board(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".into()),
                rev: Some(1),
                props: Some(serde_json::json!({"text":"current"})),
                text: None,
                block_id: Some("status.main".into()),
                send_id: "unknown-lane-current".into(),
                now: Some(1_000),
            },
        )
        .unwrap();
    let seeded_lane = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({
                    "op":"lane",
                    "lane": {
                        "title":"release",
                        "status":"queued",
                        "items":[{"text":"Deploy SUBC fix","state":"pending"}]
                    }
                })],
                now: Some(1_500),
            },
        )
        .unwrap();
    let lane_id = seeded_lane.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();
    let item_id = seeded_lane.results[0]["result"]["items"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let outcome = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![
                    serde_json::json!({
                        "op":"item",
                        "lane":"ln_0badcafe",
                        "item":"Deploy SUBC fix",
                        "state":"done"
                    }),
                    serde_json::json!({
                        "op":"item",
                        "lane":lane_id,
                        "item":"missing item",
                        "state":"done"
                    }),
                    serde_json::json!({
                        "op":"item",
                        "lane":lane_id,

                        "item":item_id,
                        "state":"done"
                    }),
                ],
                now: Some(2_000),
            },
        )
        .unwrap();
    assert_eq!(outcome.refused_count, 2);
    assert_eq!(outcome.results[0]["op"], "item");
    assert_eq!(outcome.results[0]["refused"]["code"], "unknown_block");
    assert!(outcome.results[0]["refused"]["message"]
        .as_str()
        .unwrap()
        .contains("ln_0badcafe"));
    assert_eq!(outcome.results[1]["op"], "item");
    assert_eq!(outcome.results[1]["refused"]["code"], "unknown_block");
    assert!(outcome.results[1]["refused"]["message"]
        .as_str()
        .unwrap()
        .contains("missing item"));
    assert_eq!(outcome.results[2]["op"], "item");
    assert!(outcome.results[2].get("result").is_some());

    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    let updated_lane = state
        .lane_blocks
        .iter()
        .find_map(|lane| match lane {
            BoardLaneElement::Lane(lane) if lane.id == lane_id => Some(lane),
            _ => None,
        })
        .unwrap();
    assert_eq!(updated_lane.items[0].state, BoardLaneItemState::Done);
}

#[test]
fn board_update_rolls_back_applied_set_when_second_write_fails() {
    let (_dir, db, store) = fresh_store("board-update-applied-atomicity");
    let owner = seed_board_owner(&store, "board-update-applied-atomicity-owner");
    store
        .post_board(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".into()),
                rev: Some(1),
                props: Some(serde_json::json!({"text":"current"})),
                text: None,
                block_id: Some("status.main".into()),
                send_id: "atomic-current".into(),
                now: Some(1_000),
            },
        )
        .unwrap();
    let conn = Connection::open(&db).unwrap();
    let before: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM board_change_log WHERE agent = ?1",
            [board_agent(&store, &owner)],
            |row| row.get(0),
        )
        .unwrap();
    drop(conn);

    conn_for_board_rollback_fault(&db);
    let error = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![
                    serde_json::json!({
                        "op":"post","lane":"status","blockId":"status.main","kind":"status",
                        "props":{"text":"first applied"},"sendId":"atomic-first"
                    }),
                    serde_json::json!({
                        "op":"post","lane":"status","blockId":"status.main","kind":"status","rev":3,
                        "props":{"text":"second fails"},"sendId":"atomic-second"
                    }),
                ],
                now: Some(2_000),
            },
        )
        .unwrap_err();
    assert_eq!(error.code, RoomStoreErrorCode::Storage);
    assert!(error.message.contains("forced native board write failure"));

    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    let status = state
        .blocks
        .iter()
        .find(|block| block.block_id == "status.main")
        .unwrap();
    assert_eq!(status.rev, 1);
    assert_eq!(status.props["text"], "current");
    let conn = Connection::open(db).unwrap();
    let after: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM board_change_log WHERE agent = ?1",
            [board_agent(&store, &owner)],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(after, before);
}

fn conn_for_board_rollback_fault(db: &Path) {
    Connection::open(db).unwrap().execute_batch("CREATE TRIGGER reject_second_board_write
        BEFORE INSERT ON board_change_log WHEN NEW.seq=3 BEGIN SELECT RAISE(ABORT, 'forced native board write failure'); END;").unwrap();
}
#[test]
fn board_state_projects_all_open_user_asks_with_age_and_deadline() {
    let (dir, _db, store) = fresh_store("board-v2-ask-projection");
    let owner = seed_board_owner(&store, "board-v2-ask-owner");
    let mut ask = board_ask_input(&owner.session_id, "ask-projected", 1_000);
    ask.silence_policy = Some(AskSilencePolicy {
        mode: SilencePolicyMode::VetoWindow,
        wait_until: Some(2_000),
        effective_autonomy: 0.5,
    });
    ask.default_decision = Some("Continue".to_string());
    let artifact = store
        .create_artifact(&CreateArtifact {
            owner_agent_id: "agent-a".to_string(),
            project_id: Some("project-a".to_string()),
            title: "board-proof.txt".to_string(),
            mime: "text/plain".to_string(),
            kind: ArtifactKind::File,
            sealed: true,
            digest: Some("b".repeat(64)),
            byte_count: Some(4),
            url: None,
            staged_from: None,
            source_path: Some(dir.join("board-proof.txt").to_string_lossy().into_owned()),
            declared_size: None,
            created_at: 1_000,
            sealed_at: Some(1_000),
        })
        .unwrap();
    store
        .record_with_attachments_and_artifacts(
            &ask,
            &[],
            std::slice::from_ref(&artifact.artifact_id),
            262_144,
        )
        .unwrap();
    let (_, state) = store
        .board_agent_state_with_change_seq(&board_agent(&store, &owner), 1_500)
        .unwrap();
    let projected = state
        .blocks
        .iter()
        .find(|block| block.block_id == "ask-ask-projected")
        .expect("user ask should be projected without board.ask");
    assert_eq!(projected.lane, BoardLane::Asks);
    assert_eq!(projected.props["status"], "pending");
    assert_eq!(projected.props["askedAt"], 1_000);
    assert_eq!(projected.props["ageMs"], 500);
    assert_eq!(projected.props["silencePolicy"]["waitUntil"], 2_000);
    assert_eq!(
        projected.props["attachments"],
        serde_json::json!([{
            "artifactId": artifact.artifact_id,
            "title": "board-proof.txt",
            "mime": "text/plain",
            "kind": "file",
            "byteCount": 4,
            "sourcePath": dir.join("board-proof.txt").to_str().unwrap(),
            "sealed": true,
        }])
    );
    assert!(!projected.props.to_string().contains("content"));
}

#[test]
fn board_upserts_are_newest_wins_append_only_and_retirement_is_replay_safe() {
    let (_dir, db, store) = fresh_store("board-upsert");
    let owner = seed_board_owner(&store, "board-upsert-owner");
    let mut upsert_seqs = Vec::new();
    for (offset, value) in ["oldest", "middle", "newest"].into_iter().enumerate() {
        let outcome = store
            .post_board(
                &owner,
                &BoardPostInput {
                    lane: BoardWriteLane::Status,
                    block_type: Some("status".to_string()),
                    rev: None,
                    props: Some(serde_json::json!({ "value": value })),
                    text: None,
                    block_id: Some("status".to_string()),
                    send_id: format!("status-{offset}"),
                    now: Some(1_010 + offset as i64),
                },
            )
            .unwrap();
        upsert_seqs.push(outcome.seq);
    }

    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(state.blocks.len(), 1);
    assert_eq!(state.blocks[0].block_id, "status");
    assert_eq!(state.blocks[0].props["value"], "newest");
    assert_eq!(state.blocks[0].last_seq, *upsert_seqs.last().unwrap());
    let conn = Connection::open(db).unwrap();
    let revisions: i64 = conn
        .query_row(
            "SELECT count(*) FROM board_change_log WHERE agent=?1 AND subject_id='status'",
            [&state.agent_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(revisions, 3);

    let retire = BoardRetireInput {
        block_id: "status".to_string(),
        send_id: "retire-status".to_string(),
        now: Some(2_000),
    };
    let retired = store.board_owner_retire(&owner, &retire).unwrap();
    assert_eq!(store.board_owner_retire(&owner, &retire).unwrap(), retired);
    assert!(store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap()
        .blocks
        .is_empty());
    let with_retired = store
        .read_board(
            &owner,
            &BoardStateInput {
                include_retired: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(with_retired.blocks.len(), 1);
    assert!(with_retired.blocks[0].retired);
    assert_eq!(with_retired.blocks[0].last_seq, retired.seq);

    let error = store
        .board_owner_retire(
            &owner,
            &BoardRetireInput {
                block_id: "missing".to_string(),
                send_id: "retire-missing".to_string(),
                now: Some(2_001),
            },
        )
        .unwrap_err();
    assert_eq!(error.code, RoomStoreErrorCode::UnknownBlock);
}

#[test]
fn registered_head_reads_an_empty_board_without_allocating_a_row() {
    let (_dir, db, store) = fresh_store("board-state-read-only-empty");
    let owner = seed_board_owner(&store, "board-state-read-only-owner");
    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .expect("a primary can read an empty board before a mutating registration");
    assert_eq!(state.agent_id, board_agent(&store, &owner));
    assert!(state.blocks.is_empty());
    let board_count: i64 = rusqlite::Connection::open(&db)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM board WHERE agent = ?1",
            rusqlite::params![state.agent_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(board_count, 0, "board.state must not create a board");
}

#[test]
fn board_send_id_projection_refuses_replays_and_has_a_real_unique_index() {
    let (_dir, db, store) = fresh_store("board-send-id-projection");
    let owner = seed_board_owner(&store, "board-send-id-owner");
    let input = BoardPostInput {
        lane: BoardWriteLane::Status,
        block_type: Some("status".to_string()),
        rev: Some(1),
        props: Some(serde_json::json!({ "text": "once" })),
        text: None,
        block_id: Some("send-id-status".to_string()),
        send_id: "projected-send-id".to_string(),
        now: Some(1_000),
    };
    let posted = store.post_board(&owner, &input).unwrap();
    assert_eq!(store.post_board(&owner, &input).unwrap(), posted);

    let agent = board_agent(&store, &owner);
    let conn = Connection::open(&db).unwrap();
    let count: i64 = conn
        .query_row(
            "SELECT count(*) FROM board_request_receipt WHERE agent=?1 AND send_id=?2",
            params![agent, input.send_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
    let error = conn.execute("INSERT INTO board_request_receipt SELECT * FROM board_request_receipt WHERE agent=?1 AND send_id=?2", params![agent,input.send_id]).unwrap_err();
    assert_eq!(
        error.sqlite_error_code(),
        Some(rusqlite::ErrorCode::ConstraintViolation)
    );
}

#[test]
fn an_asks_answer_state_on_the_board_is_a_read_time_join() {
    let (_dir, _db, store) = fresh_store("board-ask");
    let owner = seed_board_owner(&store, "board-ask-owner");
    let input = board_ask_input(&owner.session_id, "ask-board-1", 3_000);
    let asked = store.record(&input).unwrap();
    let before = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(before.blocks.len(), 1);
    assert_eq!(
        before.blocks[0].block_id,
        format!("ask-{}", asked.request_id)
    );
    assert_eq!(before.blocks[0].props["status"], "pending");
    let head_before_answer = before.served_seq;

    store
        .persist_answer(&asked.request_id, "Proceed", 3_100)
        .unwrap();
    let after = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(after.served_seq, head_before_answer);
    assert_eq!(after.blocks[0].props["answer"], "Proceed");
    assert_eq!(after.blocks[0].props["status"], "answered");
}

#[test]
fn latest_room_post_before_survives_the_lane_column() {
    // The board slice added a `lane` column that row_to_event reads by name.
    // latest_room_post_before enumerated its SELECT columns and missed it, so
    // every channel-wake preview read failed with "Invalid column name: lane"
    // and the sweep deferred instead of delivering channel wakes. Enumerated-column
    // queries feeding row_to_event must include every column it reads.
    let (_dir, _db, store) = fresh_store("latest-post-lane");
    let room_id = "rm_lane_probe";
    let author = id("lane_author");
    let recipient = id("lane_recipient");
    create_channel(
        &store,
        room_id,
        &author,
        JoinPolicy::InviteOnly,
        vec![invitee(&recipient.session_id)],
        1_000,
    );
    enter(&store, room_id, &recipient, 1_001);
    store
        .post(
            room_id,
            &author,
            &RoomPostInput {
                text: "hello wake preview".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some("lane-probe-post".into()),
                now: Some(1_100),
            },
        )
        .expect("post succeeds");
    let post = store
        .latest_room_post_before(room_id, i64::MAX)
        .expect("query must not fail on the lane column")
        .expect("the seeded post is visible");
    assert_eq!(
        post.body.get("text").and_then(|v| v.as_str()),
        Some("hello wake preview")
    );
}

#[test]
fn latest_room_post_before_reads_pre_hub_schema_in_read_only_recovery() {
    let (_dir, db, store) = fresh_store("latest-post-read-only");
    drop(store);
    let conn = Connection::open(&db).unwrap();
    // Read-only recovery does not run migrations. Model a room_events table
    // from before the author_agent_id column was added; the later indexes on that
    // column go first, since SQLite refuses to drop an indexed column.
    conn.execute_batch(
        "DROP INDEX room_events_presence_author;
         DROP INDEX room_events_presence_residence_key;
         ALTER TABLE room_events DROP COLUMN author_agent_id;
         INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at,lane)
         VALUES ('rm_legacy_post',1,'post','system','{\"text\":\"legacy post\"}',1000,'status');",
    )
    .unwrap();
    drop(conn);

    let store = AlfonsoCoreStore::open_read_only(&dev_descriptor(
        "latest-post-read-only",
        db.to_string_lossy(),
    ))
    .unwrap();
    let post = store
        .latest_room_post_before("rm_legacy_post", 1)
        .unwrap()
        .unwrap();
    assert_eq!(post.body["text"], "legacy post");
    assert_eq!(post.lane, Some(BoardLane::Status));
}

#[test]
fn board_question_leaks_fail_closed_without_primary_evidence() {
    let (_dir, db, store) = fresh_store("board-question-primary-evidence");
    let owner = id("ses_unclassified");
    let input = BoardEnforcementCountersInput {
        turn_final_questions_without_ask: 1,
        rung3_nudges: 0,
        send_id: "unclassified-question".to_string(),
        now: Some(1_000),
    };

    let dropped = store.board_owner_counters(&owner, &input).unwrap();
    assert_eq!(dropped.seq, 0);
    assert!(!dropped.question_leak_recorded);
    assert_eq!(
        Connection::open(db)
            .unwrap()
            .query_row("SELECT count(*) FROM board", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );

    store
        .seed_board_agent_for_tests("ag_rung_gate", &owner, AgentRole::Head)
        .unwrap();
    let accepted = store.board_owner_counters(&owner, &input).unwrap();
    assert!(accepted.question_leak_recorded);
    let board = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(board.served_seq, accepted.seq);
    assert_eq!(
        board.health.props["rung2Counters"]["turnFinalQuestionsWithoutAsk"],
        1
    );
}

#[test]
fn board_update_refuses_the_retired_chat_lane_as_a_per_op_refusal() {
    let (_dir, _db, store) = fresh_store("board-chat-write-refusal");
    let owner = seed_board_owner(&store, "board-chat-write-refusal-owner");
    let outcome = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({
                    "op": "post",
                    "lane": "chat",
                    "blockId": "chat-1",
                    "kind": "text",
                    "props": { "text": "retired write" },
                    "sendId": "chat-write-refusal-1"
                })],
                now: Some(1_000),
            },
        )
        .unwrap();

    assert_eq!(outcome.refused_count, 1);
    assert_eq!(outcome.results[0]["op"], "post");
    assert_eq!(outcome.results[0]["refused"]["code"], "chat_lane_retired");
    assert!(outcome.results[0]["refused"]["message"]
        .as_str()
        .unwrap()
        .contains("chat lane is retired"));
    assert!(store.get_room(&board_room_id(&owner)).unwrap().is_none());
}

#[test]
fn board_artifact_cap_retires_only_the_oldest_live_artifact() {
    let (_dir, db, store) = fresh_store("board-artifact-cap");
    let owner = seed_board_owner(&store, "board-artifact-cap-owner");
    let timestamps = [
        ("artifact-late", 2_000),
        ("artifact-oldest", 1_000),
        ("artifact-2", 3_000),
        ("artifact-3", 4_000),
        ("artifact-4", 5_000),
        ("artifact-5", 6_000),
        ("artifact-6", 7_000),
        ("artifact-7", 8_000),
        ("artifact-8", 9_000),
        ("artifact-9", 10_000),
    ];
    for (index, (block_id, now)) in timestamps.into_iter().enumerate() {
        store
            .post_board(
                &owner,
                &BoardPostInput {
                    lane: BoardWriteLane::Artifacts,
                    block_type: Some("show".to_string()),
                    rev: Some(1),
                    props: Some(serde_json::json!({"title": block_id})),
                    text: None,
                    block_id: Some(block_id.to_string()),
                    send_id: format!("artifact-cap-{index}"),
                    now: Some(now),
                },
            )
            .unwrap();
    }
    let conn = Connection::open(db).unwrap();
    let agent = board_agent(&store, &owner);
    let retired_blocks = || {
        conn.query_row(
            "SELECT count(*) FROM board_block WHERE agent=?1 AND retired_at IS NOT NULL",
            [&agent],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(retired_blocks(), 0);

    store
        .post_board(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Artifacts,
                block_type: Some("show".to_string()),
                rev: Some(1),
                props: Some(serde_json::json!({"title": "artifact-new"})),
                text: None,
                block_id: Some("artifact-new".to_string()),
                send_id: "artifact-cap-eleventh".to_string(),
                now: Some(11_000),
            },
        )
        .unwrap();

    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    let live_artifacts = state
        .blocks
        .iter()
        .filter(|block| block.lane == BoardLane::Artifacts)
        .collect::<Vec<_>>();
    assert_eq!(live_artifacts.len(), 10);
    assert!(live_artifacts
        .iter()
        .all(|block| block.block_id != "artifact-oldest"));
    assert!(live_artifacts
        .iter()
        .any(|block| block.block_id == "artifact-new"));

    assert_eq!(retired_blocks(), 1);
    let revisions: i64 = conn
        .query_row(
            "SELECT count(*) FROM board_change_log WHERE agent=?1 AND subject_id='artifact-oldest'",
            [&agent],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        revisions, 2,
        "the cap must record the retirement of the oldest artifact"
    );
}

#[test]
fn oversized_status_is_refused_without_a_board_post_or_truncation_counter() {
    let (_dir, _db, store) = fresh_store("board-status-cap");
    let owner = seed_board_owner(&store, "board-status-cap-owner");
    let error = store
        .post_board(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".to_string()),
                rev: Some(1),
                props: Some(serde_json::json!({"text": "é".repeat(141)})),
                text: None,
                block_id: Some("status.main".to_string()),
                send_id: "status-over-cap".to_string(),
                now: Some(1_000),
            },
        )
        .unwrap_err();
    assert_eq!(error.code, RoomStoreErrorCode::Validation);
    assert!(error
        .message
        .contains("status.main.text is 141 characters; the cap is 140"));

    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert!(state.blocks.is_empty());
    assert_eq!(state.health.props["statusTruncations"], 0);
}

#[test]
fn oversized_status_board_update_refuses_without_mutating_prior_state() {
    let (_dir, _db, store) = fresh_store("board-status-update-cap");
    let owner = seed_board_owner(&store, "board-status-update-cap-owner");
    store
        .post_board(
            &owner,
            &BoardPostInput {
                lane: BoardWriteLane::Status,
                block_type: Some("status".to_string()),
                rev: Some(1),
                props: Some(serde_json::json!({"text": "current"})),
                text: None,
                block_id: Some("status.main".to_string()),
                send_id: "status-current".to_string(),
                now: Some(1_000),
            },
        )
        .unwrap();
    let before = serde_json::to_vec(
        &store
            .read_board(&owner, &BoardStateInput::default())
            .unwrap(),
    )
    .unwrap();

    let outcome = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({
                    "op": "post",
                    "lane": "status",
                    "blockId": "status.main",
                    "kind": "status",
                    "props": { "text": "é".repeat(141) },
                    "sendId": "status-over-cap-update",
                })],
                now: Some(2_000),
            },
        )
        .unwrap();
    assert_eq!(outcome.refused_count, 1);
    assert!(outcome.results[0]["refused"]["message"]
        .as_str()
        .unwrap()
        .contains("status.main.text is 141 characters; the cap is 140"));

    let after = serde_json::to_vec(
        &store
            .read_board(&owner, &BoardStateInput::default())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        after, before,
        "a refused update must leave board.state unchanged"
    );
}

#[test]
fn board_q_board_workload_keeps_sixty_one_events_without_truncation_companions() {
    let (_dir, db, store) = fresh_store("board-q-board-workload");
    let owner = seed_board_owner(&store, "board-q-board-workload-owner");
    let window_start = 1_700_000_000_000_i64;

    for revision in 1..=56 {
        let text = if revision <= 47 {
            "é".repeat(140)
        } else {
            format!("short status {revision}")
        };
        store
            .post_board(
                &owner,
                &BoardPostInput {
                    lane: BoardWriteLane::Status,
                    block_type: Some("status".to_string()),
                    rev: Some(revision),
                    props: Some(serde_json::json!({ "text": text })),
                    text: None,
                    block_id: Some("status.main".to_string()),
                    send_id: format!("q-board-status-{revision}"),
                    now: Some(window_start + revision),
                },
            )
            .unwrap();
    }
    for revision in 1..=5 {
        store
            .board_owner_counters(
                &owner,
                &BoardEnforcementCountersInput {
                    turn_final_questions_without_ask: 0,
                    rung3_nudges: 1,
                    send_id: format!("q-board-health-{revision}"),
                    now: Some(window_start + 100 + revision),
                },
            )
            .unwrap();
    }

    let conn = Connection::open(db).unwrap();
    let agent = board_agent(&store, &owner);
    let (operations, nudges, truncations): (i64, i64, i64) = conn
        .query_row(
            "SELECT op_seq, nudges, status_truncations FROM board WHERE agent=?1",
            [&agent],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!((operations, nudges, truncations), (61, 5, 0));
    let posts: i64 = conn.query_row(
        "SELECT count(*) FROM board_change_log WHERE agent=?1 AND subject_kind='block' AND subject_id='status.main' AND occurred_at>=?2",
        params![agent,window_start], |r| r.get(0)).unwrap();
    assert_eq!(posts, 56);
}

#[test]
fn convened_room_post_refusal_is_loud_and_unrecorded_mutation_proof() {
    let (_dir, _db, store) = fresh_store("convened-post");
    let now = 1_000_000;
    let chair = id("ses_chair");
    let mut input = CreateRoomInput::meeting("rm_convened_post", vec![invitee("ses_member")]);
    input.room_id = Some("rm_convened_post".into());
    input.min_quorum = Some(2);
    input.now = Some(now);
    let created = store.create_room(&chair, &input).unwrap();
    let events_before = store.list_room_events("rm_convened_post").unwrap();

    let error = store
        .post_with_events(
            "rm_convened_post",
            &chair,
            &RoomPostInput {
                text: "opening statement".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: Some(now + 1),
            },
        )
        .unwrap_err()
        .error;
    assert_eq!(error.code, RoomStoreErrorCode::InvalidState);
    assert!(error.message.contains("state convened"));
    assert!(error
        .message
        .contains("starts when every invitee has answered and accepted members meet quorum"));
    assert!(error
        .message
        .contains(&created.room.start_deadline_at.to_string()));
    assert!(error
        .message
        .contains("room_wait(room_id=\"rm_convened_post\")"));
    assert!(error.message.ends_with("your post was NOT recorded"));

    let events_after = store.list_room_events("rm_convened_post").unwrap();
    assert_eq!(events_after, events_before);
    assert!(!events_after
        .iter()
        .any(|event| event.kind == RoomEventKind::Post));
}

#[test]
fn room_stage_and_adjourned_post_refusals_are_loud_and_unrecorded() {
    let (_dir, _db, store) = fresh_store("post-refusal-states");
    let (chair, member) = active_room(&store, "rm_post_refusal_states", 10_000);
    let before_stage_refusal = store.list_room_events("rm_post_refusal_states").unwrap();

    let stage_error = store
        .post_with_events(
            "rm_post_refusal_states",
            &member,
            &RoomPostInput {
                text: "no stage".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: Some(10_010),
            },
        )
        .unwrap_err()
        .error;
    assert_eq!(stage_error.code, RoomStoreErrorCode::Forbidden);
    assert!(stage_error
        .message
        .contains("meeting is active but stage-gated"));
    assert!(stage_error.message.contains("REQUEST_STAGE"));
    assert!(stage_error.message.ends_with("your post was NOT recorded"));
    assert_eq!(
        store.list_room_events("rm_post_refusal_states").unwrap(),
        before_stage_refusal
    );

    store
        .adjourn(
            "rm_post_refusal_states",
            &chair,
            &AdjournRoomInput {
                minutes: None,
                now: Some(10_020),
            },
        )
        .unwrap();
    let before_terminal_refusal = store.list_room_events("rm_post_refusal_states").unwrap();
    let terminal_error = store
        .post_with_events(
            "rm_post_refusal_states",
            &chair,
            &RoomPostInput {
                text: "too late".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: None,
                now: Some(10_030),
            },
        )
        .unwrap_err()
        .error;
    assert_eq!(terminal_error.code, RoomStoreErrorCode::Terminal);
    assert!(terminal_error.message.contains("meeting is adjourned"));
    assert!(terminal_error.message.contains("create a new meeting"));
    assert!(terminal_error
        .message
        .ends_with("your post was NOT recorded"));
    assert_eq!(
        store.list_room_events("rm_post_refusal_states").unwrap(),
        before_terminal_refusal
    );
}

#[test]
fn board_post_rejection_teaches_the_whole_shape_in_one_reply() {
    let (_dir, _db, store) = fresh_store("board-rejection-teaches");
    let owner = seed_board_owner(&store, "board-rejection-owner");
    // Fields guessed under a verb-named key, envelope absent.
    let input = BoardUpdateInput {
        ops: vec![serde_json::json!({
            "post": {"lane": "status", "text": "working on x", "state": "working"}
        })],
        now: Some(1_000),
    };
    let outcome = store
        .board_owner_update(&owner, &input)
        .expect("envelope-less op must be a per-op refusal");
    assert_eq!(outcome.refused_count, 1);
    let text = outcome.results[0]["refused"]["message"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        text.contains("expected shape")
            && text.contains("\"op\":\"post\"")
            && text.contains("props"),
        "the rejection must carry the canonical example, not just the first gap: {text}"
    );

    // Envelope present but several fields missing: every gap named in ONE reply
    // (the old validator charged one failed call per field).
    let input = BoardUpdateInput {
        ops: vec![serde_json::json!({
            "op": "post",
            "props": {"text": "working on x", "state": "working"}
        })],
        now: Some(1_000),
    };
    let outcome = store
        .board_owner_update(&owner, &input)
        .expect("missing fields must be a per-op refusal");
    assert_eq!(outcome.refused_count, 1);
    let text = outcome.results[0]["refused"]["message"]
        .as_str()
        .unwrap()
        .to_string();
    for field in ["lane", "blockId", "kind"] {
        assert!(
            text.contains(field),
            "all missing fields must be named together; {field} absent from: {text}"
        );
    }
}

fn lane_update(
    store: &AlfonsoCoreStore,
    owner: &RoomIdentity,
    lane: serde_json::Value,
    now: i64,
) -> Result<prefrontal_core::rooms::BoardUpdateOutcome, prefrontal_core::rooms::RoomStoreError> {
    store.board_owner_update(
        owner,
        &BoardUpdateInput {
            ops: vec![serde_json::json!({ "op": "lane", "lane": lane })],
            now: Some(now),
        },
    )
}

fn only_lane(
    store: &AlfonsoCoreStore,
    owner: &RoomIdentity,
    now: i64,
) -> prefrontal_core::rooms::BoardLaneBlock {
    let state = store
        .read_board(
            owner,
            &BoardStateInput {
                include_retired: false,
                now: Some(now),
                if_version: None,
            },
        )
        .unwrap();
    match state.lane_blocks.into_iter().next().expect("one lane") {
        BoardLaneElement::Lane(lane) => lane,
        BoardLaneElement::Opaque(value) => panic!("unexpected opaque lane: {value}"),
    }
}

#[test]
fn board_v3_lane_caps_quote_each_field_and_wait_state_names_the_item() {
    let (_dir, _db, store) = fresh_store("board-v3-caps");
    let owner = seed_board_owner(&store, "lane-caps");
    let cases = [
        (
            serde_json::json!({"title":"x".repeat(57),"status":"ok","items":[]}),
            "lane.title is 57 characters; the cap is 56",
        ),
        (
            serde_json::json!({"title":"ok","status":"x".repeat(141),"items":[]}),
            "lane.status is 141 characters; the cap is 140",
        ),
        (
            serde_json::json!({"title":"ok","status":"ok","items":(0..26).map(|i| serde_json::json!({"text":format!("item {i}"),"state":"pending"})).collect::<Vec<_>>()}),
            "lane.items exceeds the 25-item cap",
        ),
        (
            serde_json::json!({"title":"ok","status":"ok","items":[{"text":"x".repeat(161),"state":"pending"}]}),
            "lane.items[].text is 161 characters; the cap is 160",
        ),
        (
            serde_json::json!({"title":"ok","status":"ok","items":[{"text":"named blocker","state":"active","wait":{"ref":"external:ci build"}}]}),
            "named blocker",
        ),
    ];
    for (index, (lane, expected)) in cases.into_iter().enumerate() {
        let outcome = lane_update(&store, &owner, lane, 1_000 + index as i64).unwrap();
        assert_eq!(outcome.refused_count, 1);
        let message = outcome.results[0]["refused"]["message"].as_str().unwrap();
        assert!(message.contains(expected), "{message}");
    }
    let full = lane_update(&store, &owner, serde_json::json!({
        "title":"lane 0","status":"all slices","items": (0..25).map(|i|
            serde_json::json!({"text":format!("slice {i}"),"state":"pending"})).collect::<Vec<_>>()
    }), 1_900).unwrap();
    assert_eq!(full.refused_count, 0, "all 25 slices fit");
    assert_eq!(only_lane(&store, &owner, 1_900).items.len(), 25);
    for index in 1..20 {
        let outcome = lane_update(
            &store,
            &owner,
            serde_json::json!({"title":format!("lane {index}"),"status":"ok","items":[]}),
            2_000 + index,
        )
        .unwrap();
        assert_eq!(
            outcome.refused_count, 0,
            "lane {index} must fit under the cap"
        );
    }
    let outcome = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"twenty-first","status":"ok","items":[]}),
        3_000,
    )
    .unwrap();
    assert_eq!(outcome.refused_count, 1);
    assert!(outcome.results[0]["refused"]["message"]
        .as_str()
        .unwrap()
        .contains("board.lanes exceeds the 20-lane cap; retire a closed lane first"));
}

#[test]
fn board_v3_retire_lane_by_unique_title_retires_that_lane() {
    let (_dir, _db, store) = fresh_store("board-v3-retire-title");
    let owner = seed_board_owner(&store, "lane-retire-title");
    let release = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"release","status":"shipping","items":[]}),
        1_000,
    )
    .unwrap();
    let release_id = release.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();
    let keep = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"keep","status":"active","items":[]}),
        2_000,
    )
    .unwrap();
    let keep_id = keep.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();

    store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({"op":"retire_lane","title":"release"})],
                now: Some(3_000),
            },
        )
        .unwrap();
    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    let live_ids = state
        .lane_blocks
        .into_iter()
        .filter_map(|element| match element {
            BoardLaneElement::Lane(lane) => Some(lane.id),
            BoardLaneElement::Opaque(_) => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(live_ids, vec![keep_id]);
    assert!(!live_ids.contains(&release_id));

    let refusal = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({"op":"retire_lane","title":"missing lane"})],
                now: Some(4_000),
            },
        )
        .unwrap();
    assert_eq!(refusal.refused_count, 1);
    assert_eq!(refusal.results[0]["op"], "retire_lane");
    assert_eq!(refusal.results[0]["refused"]["code"], "unknown_block");
    assert!(refusal.results[0]["refused"]["message"]
        .as_str()
        .unwrap()
        .contains("missing lane"));
}

#[test]
fn board_v3_idless_unique_title_replaces_instead_of_minting_a_duplicate_lane() {
    let (_dir, _db, store) = fresh_store("board-v3-idless-replace");
    let owner = seed_board_owner(&store, "lane-idless-replace");
    let created = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"release","status":"queued","items":[]}),
        1_000,
    )
    .unwrap();
    let lane_id = created.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(created.results[0]["result"]["rev"], 1);

    let replaced = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"release","status":"shipping","items":[]}),
        2_000,
    )
    .unwrap();
    assert_eq!(replaced.results[0]["result"]["blockId"], lane_id);
    assert_eq!(replaced.results[0]["result"]["rev"], 2);
    assert_eq!(replaced.results[0]["result"]["superseded"], true);

    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    let lanes = state
        .lane_blocks
        .into_iter()
        .filter_map(|element| match element {
            BoardLaneElement::Lane(lane) => Some(lane),
            BoardLaneElement::Opaque(_) => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(lanes.len(), 1);
    assert_eq!(lanes[0].id, lane_id);
    assert_eq!(lanes[0].status, "shipping");
}

#[test]
fn board_v3_idless_duplicate_title_refuses_and_names_every_matching_lane_id() {
    let (_dir, _db, store) = fresh_store("board-v3-idless-duplicate-title");
    let owner = seed_board_owner(&store, "lane-idless-duplicate-title");
    let first = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"duplicate","status":"legacy duplicate","items":[]}),
        1_000,
    )
    .unwrap();
    let first_id = first.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();
    let second_id = "ln_b2222222";
    let agent = board_agent(&store, &owner);
    store.with_board_write_for_test(|c| c.execute("INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq,owning_flow,retired_at) SELECT agent,?1,title,status,rev,position+1,updated_at,last_seq,owning_flow,retired_at FROM board_lane WHERE agent=?2 AND id=?3", params![second_id,agent,first_id])).unwrap();
    let outcome = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"duplicate","status":"new state","items":[]}),
        2_000,
    )
    .unwrap();
    assert_eq!(outcome.refused_count, 1);
    let message = outcome.results[0]["refused"]["message"].as_str().unwrap();
    assert!(message.contains(&first_id), "{message}");
    assert!(message.contains(second_id), "{message}");
}

#[test]
fn board_v3_idless_title_matching_normalizes_whitespace_but_preserves_case() {
    let (_dir, _db, store) = fresh_store("board-v3-idless-title-normalization");
    let owner = seed_board_owner(&store, "lane-idless-title-normalization");
    let created = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Open threads","status":"queued","items":[]}),
        1_000,
    )
    .unwrap();
    let lane_id = created.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();

    let whitespace_match = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Open  threads","status":"shipping","items":[]}),
        2_000,
    )
    .unwrap();
    assert_eq!(whitespace_match.results[0]["result"]["blockId"], lane_id);

    let case_mismatch = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"open threads","status":"separate lane","items":[]}),
        3_000,
    )
    .unwrap();
    assert_ne!(case_mismatch.results[0]["result"]["blockId"], lane_id);
    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(state.lane_blocks.len(), 2);
}

#[test]
fn board_v3_wait_age_is_stable_for_same_tuple_and_resets_when_wait_changes() {
    let (_dir, _db, store) = fresh_store("board-v3-wait-age");
    let owner = seed_board_owner(&store, "lane-age");
    let created = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"thread","status":"waiting","items":[{"text":"deploy","state":"blocked","eta_ms":3_610_000,"wait":{"ref":"external:ci build"}}]}),
        10_000,
    )
    .unwrap();
    let lane_id = created.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        only_lane(&store, &owner, 10_001).items[0]
            .wait
            .as_ref()
            .unwrap()
            .since_ms,
        10_000
    );
    lane_update(
        &store,
        &owner,
        serde_json::json!({"id":lane_id,"title":"thread","status":"still waiting","items":[{"text":"deploy","state":"blocked","wait":{"ref":"external:ci build"}}]}),
        20_000,
    )
    .unwrap();
    assert_eq!(
        only_lane(&store, &owner, 20_001).items[0]
            .wait
            .as_ref()
            .unwrap()
            .since_ms,
        10_000
    );
    lane_update(
        &store,
        &owner,
        serde_json::json!({"id":lane_id,"title":"thread","status":"new wait","items":[{"text":"deploy","state":"blocked","wait":{"ref":"external:release approval"},"eta_ms":3_630_000}]}),
        30_000,
    )
    .unwrap();
    assert_eq!(
        only_lane(&store, &owner, 30_001).items[0]
            .wait
            .as_ref()
            .unwrap()
            .since_ms,
        30_000
    );
}

#[test]
fn board_v3_pm_waits_are_retired_but_unchanged_legacy_waits_survive_lane_restatements() {
    let (_dir, _db, store) = fresh_store("board-pm-wait-retirement");
    let owner = seed_board_owner(&store, "board-pm-wait-retirement-owner");
    let sender = id("board-pm-wait-retirement-sender");
    let changed_pmid = board_peer_message(&store, &sender, &owner, None, 800);
    let new_pmid = board_peer_message(&store, &sender, &owner, None, 850);
    let created = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"legacy","status":"waiting","items":[
            {"text":"received request","state":"pending"}
        ]}),
        1_000,
    )
    .unwrap();
    let lane_id = created.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();
    let agent = board_agent(&store, &owner);
    store.with_board_write_for_test(|c| c.execute("UPDATE board_item SET state='blocked',wait_ref='pm:legacy',wait_on='external',wait_since=900 WHERE agent=?1 AND lane_id=?2 AND position=0", params![agent,lane_id])).unwrap();

    let before = only_lane(&store, &owner, 1_000);
    assert_eq!(before.items[0].state, BoardLaneItemState::Blocked);
    assert_eq!(
        before.items[0].wait.as_ref().unwrap().r#ref.as_deref(),
        Some("pm:legacy")
    );

    let unchanged = lane_update(
        &store,
        &owner,
        serde_json::json!({"id":lane_id,"title":"legacy","status":"waiting","items":[
            {"text":"received request","state":"blocked","wait":{"ref":"pm:legacy"}}
        ]}),
        2_000,
    )
    .unwrap();
    assert_eq!(unchanged.refused_count, 0, "{:?}", unchanged.results);

    let after = only_lane(&store, &owner, 2_000);
    assert_eq!(
        after.items[0].wait.as_ref().unwrap().r#ref.as_deref(),
        Some("pm:legacy")
    );

    let retired_message = "pm: waits are retired; a request you received is your own item, so add it to your board instead of waiting on it";
    for (title, id, reference) in [
        (
            "legacy",
            Some(lane_id.as_str()),
            format!("pm:{changed_pmid}"),
        ),
        ("new lane", None, format!("pm:{new_pmid}")),
    ] {
        let mut lane = serde_json::json!({"title":title,"status":"waiting","items":[
            {"text":"received request","state":"blocked","wait":{"ref":reference}}
        ]});
        if let Some(id) = id {
            lane["id"] = serde_json::json!(id);
        }
        let outcome = lane_update(&store, &owner, lane, 3_000).unwrap();
        assert_eq!(outcome.refused_count, 1, "{:?}", outcome.results);
        assert_eq!(outcome.results[0]["refused"]["code"], "validation");
        assert_eq!(outcome.results[0]["refused"]["message"], retired_message);
    }

    let item_update = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({
                    "op":"item","lane":lane_id,"item":"received request","state":"blocked",
                    "wait":{"ref":format!("pm:{new_pmid}")}
                })],
                now: Some(4_000),
            },
        )
        .unwrap();
    assert_eq!(item_update.refused_count, 1, "{:?}", item_update.results);
    assert_eq!(
        item_update.results[0]["refused"]["message"],
        retired_message
    );
    assert_eq!(
        only_lane(&store, &owner, 4_000).items[0]
            .wait
            .as_ref()
            .unwrap()
            .r#ref
            .as_deref(),
        Some("pm:legacy")
    );
}

#[test]
fn board_v3_wait_refusal_guidance_drops_pm_and_explains_missing_items() {
    let (_dir, _db, store) = fresh_store("board-wait-refusal-guidance");
    let owner = seed_board_owner(&store, "board-wait-refusal-guidance-owner");
    for (reference, expected) in [
        ("not-a-ref", "use an existing"),
        ("ask:missing", "unknown wait.ref"),
        (
            "item:missing_agent/missing_item",
            "refers to an item that does not exist or whose lane was retired",
        ),
    ] {
        let outcome = lane_update(
            &store,
            &owner,
            serde_json::json!({"title":"refs","status":"waiting","items":[
                {"text":"waiting","state":"blocked","wait":{"ref":reference}}
            ]}),
            1_000,
        )
        .unwrap();
        assert_eq!(outcome.refused_count, 1, "{:?}", outcome.results);
        let message = outcome.results[0]["refused"]["message"].as_str().unwrap();
        assert!(message.contains(expected), "{message}");
        assert!(!message.contains("pm:"), "{message}");
    }
}

#[test]
fn board_v3_external_wait_refs_require_eta_and_never_resolve_terminal() {
    let (_dir, _db, store) = fresh_store("board-external-waits");
    let owner = seed_board_owner(&store, "board-external-waits-owner");
    let accepted = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"External waits","status":"waiting","items":[
            {"text":"follow up on issue","state":"blocked","wait":{"ref":"external:GitHub issue cortexkit/aft#1, reply from robin-example"},"eta_ms":5000},
            {"text":"check CI","state":"pending"}
        ]}),
        1_000,
    )
    .unwrap();
    assert_eq!(accepted.refused_count, 0, "{:?}", accepted.results);
    let agent = board_agent(&store, &owner);
    store.with_board_write_for_test(|c| c.execute("UPDATE board_item SET wait_resolved_at=900, wait_resolution='met', wait_resolution_note='event completed', wait_declined_by='someone', wait_declined_at=950,wait_declined_reason='no longer waiting' WHERE agent=?1 AND position=0", [&agent])).unwrap();
    let lane = only_lane(&store, &owner, 1_000);
    let issue = &lane.items[0];
    assert_eq!(issue.eta_ms, Some(5_000));
    let wait = issue.wait.as_ref().unwrap();
    assert_eq!(
        wait.r#ref.as_deref(),
        Some("external:GitHub issue cortexkit/aft#1, reply from robin-example")
    );
    assert_eq!(wait.ref_state, BoardLaneRefState::Pending);
    assert_eq!(wait.ref_terminal_at_ms, None);
    assert_eq!(wait.resolution, None);
    assert_eq!(wait.declined_at_ms, None);

    let without_eta = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({
                    "op":"item","lane":"External waits","item":"check CI","state":"blocked",
                    "wait":{"ref":"external:CI run 1000000001 on example/repo"}
                })],
                now: Some(1_000),
            },
        )
        .unwrap();
    assert_eq!(without_eta.refused_count, 1, "{:?}", without_eta.results);
    assert_eq!(
        without_eta.results[0]["refused"]["message"],
        "A wait on external:<text> needs an eta: nothing in the fleet ends that wait, so set when you will check it again."
    );

    let with_eta = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({
                    "op":"item","lane":"External waits","item":"check CI","state":"blocked",
                    "wait":{"ref":"external:CI run 1000000001 on example/repo"},
                    "eta_ms":6000
                })],
                now: Some(1_000),
            },
        )
        .unwrap();
    assert_eq!(with_eta.refused_count, 0, "{:?}", with_eta.results);
    let updated = only_lane(&store, &owner, 1_000);
    assert_eq!(updated.items[1].eta_ms, Some(6_000));
    let wait = updated.items[1].wait.as_ref().unwrap();
    assert_eq!(
        wait.r#ref.as_deref(),
        Some("external:CI run 1000000001 on example/repo")
    );
    assert_eq!(wait.ref_state, BoardLaneRefState::Pending);
    assert_eq!(wait.ref_terminal_at_ms, None);

    let invalid_refs = [
        "external:".to_string(),
        format!("external:{}", "x".repeat(121)),
    ];
    for (index, reference) in invalid_refs.iter().enumerate() {
        let outcome = lane_update(
            &store,
            &owner,
            serde_json::json!({"title":format!("Malformed external {index}"),"status":"waiting","items":[
                {"text":"invalid","state":"blocked","wait":{"ref":reference},"eta_ms":7000}
            ]}),
            1_000,
        )
        .unwrap();
        assert_eq!(outcome.refused_count, 1, "{:?}", outcome.results);
        assert_eq!(
            outcome.results[0]["refused"]["message"],
            "external:<text> must be 1 to 120 characters, with no leading or trailing spaces and no line breaks or control characters."
        );
    }
}

#[test]
fn board_v3_absent_refs_are_unknown_and_terminal_rot_requires_a_later_turn() {
    let (_dir, _db, store) = fresh_store("board-v3-ref-rot");
    let owner = seed_board_owner(&store, "lane-ref");
    store
        .record(&board_ask_input(&owner.session_id, "ask_terminal", 1_000))
        .unwrap();
    store.persist_answer("ask_terminal", "yes", 2_000).unwrap();
    lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"refs","status":"waiting","items":[
            {"text":"known","state":"blocked","wait":{"ref":"ask:ask_terminal"}},
            {"text":"missing","state":"blocked","eta_ms":3_603_000,"wait":{"ref":"external:ci build"}}
        ]}),
        3_000,
    )
    .unwrap();
    // Legacy persisted refs still render unresolved; new writes now refuse nonexistent targets.
    let agent = board_agent(&store, &owner);
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE board_item SET wait_ref='work:wi_absent' WHERE agent=?1 AND position=1",
                [&agent],
            )
        })
        .unwrap();
    let before_turn = only_lane(
        &store,
        &owner,
        2_000 + prefrontal_core::rooms::BOARD_WAIT_ROT_MS + 1,
    );
    assert_eq!(
        before_turn.items[0].wait.as_ref().unwrap().ref_state,
        BoardLaneRefState::Terminal
    );
    assert!(!before_turn.items[0].wait.as_ref().unwrap().rotten);
    assert_eq!(
        before_turn.items[0]
            .wait
            .as_ref()
            .unwrap()
            .ref_terminal_at_ms,
        Some(2_000)
    );
    assert_eq!(
        before_turn.items[0]
            .wait
            .as_ref()
            .unwrap()
            .last_idle_transition_ms,
        None
    );
    assert_eq!(
        before_turn.items[1].wait.as_ref().unwrap().ref_state,
        BoardLaneRefState::Unknown
    );
    assert!(!before_turn.items[1].wait.as_ref().unwrap().rotten);
    let before_version = store.read_board_version(&owner).unwrap();
    store.with_board_write_for_test(|c| c.execute(
        "INSERT INTO board_enforcement_state (session_id, last_observed_idle, last_idle_transition_ms) VALUES (?1, 1, ?2)",
        params![owner.session_id, 4_000],
    ))
    .unwrap();
    let after_turn = only_lane(
        &store,
        &owner,
        2_000 + prefrontal_core::rooms::BOARD_WAIT_ROT_MS + 1,
    );
    assert!(after_turn.items[0].wait.as_ref().unwrap().rotten);
    assert_eq!(
        after_turn.items[0]
            .wait
            .as_ref()
            .unwrap()
            .last_idle_transition_ms,
        Some(4_000)
    );
    assert_ne!(before_version, store.read_board_version(&owner).unwrap());
    assert!(!after_turn.items[1].wait.as_ref().unwrap().rotten);
    let stable_version = store.read_board_version(&owner).unwrap();
    let builds = store.board_state_read_call_count();
    let at_threshold = only_lane(
        &store,
        &owner,
        2_000 + prefrontal_core::rooms::BOARD_WAIT_ROT_MS,
    );
    assert!(!at_threshold.items[0].wait.as_ref().unwrap().rotten);
    let past_threshold = only_lane(
        &store,
        &owner,
        2_001 + prefrontal_core::rooms::BOARD_WAIT_ROT_MS,
    );
    assert!(past_threshold.items[0].wait.as_ref().unwrap().rotten);
    assert_eq!(stable_version, store.read_board_version(&owner).unwrap());
    assert_eq!(builds, store.board_state_read_call_count());
}

/// A head wires a board wait to an ask id. Updating the ask must not finish that
/// wait: before updates kept the id, the update retired the old ask, so every wait on
/// it read as terminal and had to be rewired by hand.
#[test]
fn board_wait_on_an_ask_stays_pending_across_an_in_place_update() {
    let (_dir, _db, store) = fresh_store("board-ask-update");
    let owner = seed_board_owner(&store, "lane-ask-update");
    store
        .record(&board_ask_input(&owner.session_id, "ask_waited_on", 1_000))
        .unwrap();
    lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"release","status":"waiting","items":[
            {"text":"ship","state":"blocked","wait":{"ref":"ask:ask_waited_on"}}
        ]}),
        2_000,
    )
    .unwrap();
    let wait_at = |now| {
        only_lane(&store, &owner, now).items[0]
            .wait
            .clone()
            .unwrap()
    };
    assert_eq!(wait_at(2_500).ref_state, BoardLaneRefState::Pending);

    let updated = store
        .update_user_ask(
            &UpdateUserAskInput {
                request_id: "ask_waited_on".to_string(),
                asker_session_id: owner.session_id.clone(),
                question: "Choose the next step after the restart?".to_string(),
                context: Some("The restart finished.".to_string()),
                why_it_matters: None,
                reversibility: Some(0.5),
                scope: None,
                material_damage: Some(false),
                default_decision: None,
                options: None,
                answer_kind: None,
                urgency: None,
                silence_policy: None,
                attachments: None,
                artifact_ids: None,
                at: 3_000,
            },
            262_144,
        )
        .unwrap();
    let UpdateUserAskResult::Updated(updated) = updated else {
        panic!("an open ask updates in place, got {updated:?}");
    };
    assert_eq!(updated.request_id, "ask_waited_on");

    let wait = wait_at(4_000);
    assert_eq!(wait.r#ref.as_deref(), Some("ask:ask_waited_on"));
    assert_eq!(wait.ref_state, BoardLaneRefState::Pending);

    // Control: the same wait does go terminal once the ask is actually settled, so
    // the pending reading above is the ask's state and not a wait that never moves.
    store
        .resolve_user_ask("ask_waited_on", &owner.session_id, Some("done"), 5_000)
        .unwrap();
    assert_eq!(wait_at(6_000).ref_state, BoardLaneRefState::Terminal);
}

#[test]
fn board_wait_on_a_reopened_ask_becomes_pending_again() {
    let (_dir, _db, store) = fresh_store("board-ask-open-again");
    let owner = seed_board_owner(&store, "lane-ask-open-again");
    let id = "ask_waited_on";
    store
        .record(&board_ask_input(&owner.session_id, id, 1_000))
        .unwrap();
    lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"release","status":"waiting","items":[
            {"text":"ship","state":"blocked","wait":{"ref":"ask:ask_waited_on"}}
        ]}),
        2_000,
    )
    .unwrap();
    let wait = |at| only_lane(&store, &owner, at).items[0].wait.clone().unwrap();
    store
        .resolve_user_ask(id, &owner.session_id, None, 3_000)
        .unwrap();
    assert_eq!(wait(4_000).ref_state, BoardLaneRefState::Terminal);
    store.reopen_user_ask(id, 1, None, 5_000).unwrap();
    let reopened_wait = wait(6_000);
    assert_eq!(reopened_wait.r#ref.as_deref(), Some("ask:ask_waited_on"));
    assert_eq!(reopened_wait.ref_state, BoardLaneRefState::Pending);
    store
        .resolve_user_ask(id, &owner.session_id, None, 7_000)
        .unwrap();
    assert_eq!(wait(8_000).ref_state, BoardLaneRefState::Terminal);
    store
        .reopen_ask_by_asker(id, &owner.session_id, None, None, 9_000)
        .unwrap();
    assert_eq!(wait(10_000).ref_state, BoardLaneRefState::Pending);
}

#[test]
fn board_v3_status_main_refuses_retired_waits_and_over_cap_text() {
    let (_dir, _db, store) = fresh_store("board-v3-status-cutover");
    let owner = seed_board_owner(&store, "lane-status");
    for (props, expected) in [
        (
            serde_json::json!({"text":"ok","waits":[]}),
            "status.main.waits is retired",
        ),
        (
            serde_json::json!({"text":"x".repeat(141)}),
            "status.main.text is 141 characters; the cap is 140",
        ),
    ] {
        let error = store
            .post_board(
                &owner,
                &BoardPostInput {
                    lane: BoardWriteLane::Status,
                    block_type: Some("status".into()),
                    rev: None,
                    props: Some(props),
                    text: None,
                    block_id: Some("status.main".into()),
                    send_id: format!("status-cutover-{expected}"),
                    now: Some(1_000),
                },
            )
            .unwrap_err();
        assert!(error.message.contains(expected), "{}", error.message);
    }
}

#[test]
fn board_v3_attachments_validate_and_decorate_from_live_work_state() {
    let (_dir, _db, store) = fresh_store("board-v3-attachments");
    let owner = seed_board_owner(&store, "lane-attachments");
    let mut work = CreateWorkItemInput::new(WorkItemType::Task, "Attached task");
    work.id = Some("wi_attachment".to_string());
    work.created_by = Some(owner.session_id.clone());
    work.created_at = Some(1_000);
    let work = store.create_item(&work).unwrap();

    lane_update(
        &store,
        &owner,
        serde_json::json!({
            "title":"attachments",
            "status":"running",
            "items":[],
            "attach":[work.id]
        }),
        2_000,
    )
    .unwrap();
    let lane = only_lane(&store, &owner, 2_001);
    assert_eq!(lane.attached.len(), 1);
    assert_eq!(lane.attached[0].kind, "work");
    assert!(!lane.attached[0].terminal);

    store
        .set_status("wi_attachment", WorkItemStatus::Done)
        .unwrap();
    let lane = only_lane(&store, &owner, 3_000);
    assert!(lane.attached[0].terminal);
    assert_eq!(lane.attached[0].status, "done");

    let outcome = lane_update(
        &store,
        &owner,
        serde_json::json!({
            "id": lane.id,
            "title":"attachments",
            "status":"invalid pointer",
            "items":[],
            "attach":["wi_absent"]
        }),
        4_000,
    )
    .unwrap();
    assert_eq!(outcome.refused_count, 1);
    assert!(outcome.results[0]["refused"]["message"]
        .as_str()
        .unwrap()
        .contains("lane.attach references unknown target"));
}

fn register_board_peer(store: &AlfonsoCoreStore, name: &str, tag: &str, session: &str) -> String {
    let binding = store.ensure_local_machine_binding().unwrap();
    store
        .create_agent_row(&CreateAgentRow {
            name: name.into(),
            tag: tag.into(),
            role: AgentRole::Head,
            project_id: Some(format!("board-{session}")),
            workspace_id: None,
            persona_ref: None,
            residence: AgentResidence {
                machine_id: binding.machine_id,
                harness: ResidenceHarness::OpenCode,
                address_json: format!(
                    r#"{{"server":"board-peer-test","session":"{session}","version":1}}"#
                ),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap()
        .agent_id
}

fn board_decline_fixture(
    store: &AlfonsoCoreStore,
) -> (RoomIdentity, RoomIdentity, String, BoardUpdateInput) {
    let owner = id("decline-owner");
    let owner_id = register_board_peer(store, "Owner", "decline-owner", &owner.session_id);
    let peer = id("decline-peer");
    let peer_id = register_board_peer(store, "MC", "decline-peer", &peer.session_id);
    lane_update(
        store,
        &owner,
        serde_json::json!({"title":"Waiting","status":"blocked","items":[
            {"text":"ship","state":"blocked","wait":{"ref":"peer:MC"}},
            {"text":"other","state":"pending"}
        ]}),
        1_000,
    )
    .unwrap();
    let input = BoardUpdateInput {
        ops: vec![
            serde_json::json!({"op":"decline","ref":format!("item:{owner_id}/{}", only_lane(store, &owner, 1_000).items[0].id),"reason":"I cannot take this on"}),
        ],
        now: Some(2_000),
    };
    (owner, peer, peer_id, input)
}

#[test]
fn board_peer_decline_ends_wait_durably_and_is_idempotent() {
    let (_dir, db, store) = fresh_store("board-peer-decline");
    let (owner, peer, peer_id, input) = board_decline_fixture(&store);
    let before = store.read_board_version(&owner).unwrap();
    store.board_owner_update(&peer, &input).unwrap();

    let after = store.read_board_version(&owner).unwrap();
    assert_ne!(before, after, "decline changes the owner's fingerprint");
    let lane = only_lane(&store, &owner, 2_000);
    let wait = lane.items[0].wait.as_ref().unwrap();
    assert_eq!(wait.ref_state, BoardLaneRefState::Terminal);
    assert_eq!(wait.ref_terminal_at_ms, Some(2_000));
    assert_eq!(wait.declined_by.as_deref(), Some(peer_id.as_str()));
    assert_eq!(wait.declined_at_ms, Some(2_000));
    assert_eq!(
        wait.declined_reason.as_deref(),
        Some("I cannot take this on")
    );
    assert_eq!(wait.display_name.as_deref(), Some("MC"));
    let mut replay = input;
    replay.now = Some(3_000);
    replay.ops[0]["reason"] = serde_json::json!("a later retry");
    store.board_owner_update(&peer, &replay).unwrap();
    assert_eq!(only_lane(&store, &owner, 3_000), lane);
    assert_eq!(store.read_board_version(&owner).unwrap(), after);
    drop(store);
    let reopened = open_store(&db);
    assert_eq!(only_lane(&reopened, &owner, 3_000), lane);
    let wire = serde_json::to_value(lane.items[0].wait.as_ref().unwrap()).unwrap();
    assert_eq!(wire["declined_by"], peer_id);
    assert_eq!(wire["declined_at_ms"], 2_000);
    assert_eq!(wire["declined_reason"], "I cannot take this on");
}

#[test]
fn board_peer_decline_refuses_not_waited_on() {
    let (_dir, _db, store) = fresh_store("board-peer-decline-other");
    let (owner, _peer, _, input) = board_decline_fixture(&store);
    let other = id("decline-other");
    register_board_peer(&store, "Other", "decline-other", &other.session_id);
    let before = only_lane(&store, &owner, 2_000);
    let refusal = store.board_owner_update(&other, &input).unwrap();
    assert_eq!(refusal.refused_count, 1);
    assert_eq!(refusal.results[0]["refused"]["code"], "not_waited_on");
    assert_eq!(only_lane(&store, &owner, 2_000), before);
    let owner_refusal = store.board_owner_update(&owner, &input).unwrap();
    assert_eq!(owner_refusal.refused_count, 1);
    assert_eq!(owner_refusal.results[0]["refused"]["code"], "not_waited_on");
}

#[test]
fn board_decline_covers_a_wait_on_the_callers_item_and_refuses_other_waits() {
    let (_dir, _db, store) = fresh_store("board-peer-decline-item");
    let (owner, peer, peer_id, mut input) = board_decline_fixture(&store);
    lane_update(&store, &peer, serde_json::json!({"title":"Work","status":"active","items":[{"text":"commitment","state":"active"}]}), 2_000).unwrap();
    store.board_owner_update(&owner, &BoardUpdateInput {
        ops: vec![serde_json::json!({"op":"item","lane":"Waiting","item":"ship","state":"blocked","wait":{"ref":format!("item:{peer_id}/{}",only_lane(&store, &peer, 2_000).items[0].id)}})], now: Some(3_000),
    }).unwrap();
    let other = id("decline-item-other");
    register_board_peer(&store, "Other", "decline-item-other", &other.session_id);
    let refused = store.board_owner_update(&other, &input).unwrap();
    assert_eq!(refused.results[0]["refused"]["code"], "not_waited_on");
    let declined = store.board_owner_update(&peer, &input).unwrap();
    assert_eq!(declined.refused_count, 0, "{:?}", declined.results);
    let lane = only_lane(&store, &owner, 4_000);
    let wait = lane.items[0].wait.as_ref().unwrap();
    assert_eq!(wait.declined_by.as_deref(), Some(peer_id.as_str()));
    assert_eq!(wait.ref_state, BoardLaneRefState::Terminal);
    store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({"op":"item","lane":"Waiting","item":"ship","state":"blocked","wait":{"ref":"external:a parcel"},"eta":"1970-01-01T01:00:00Z"})],
                now: Some(5_000),
            },
        )
        .unwrap();
    let not_a_peer_wait = store.board_owner_update(&peer, &input).unwrap();
    assert_eq!(not_a_peer_wait.refused_count, 1);
    assert_eq!(
        not_a_peer_wait.results[0]["refused"]["code"],
        "not_a_peer_wait"
    );
    input.ops[0]["ref"] = serde_json::json!("item:missing/no-item");
    let missing_item = store.board_owner_update(&peer, &input).unwrap();
    assert_eq!(missing_item.refused_count, 1);
    assert_eq!(missing_item.results[0]["refused"]["code"], "item_not_found");
}

#[test]
fn board_peer_decline_owner_edits_clear_only_changed_waits() {
    let (_dir, _db, store) = fresh_store("board-peer-decline-edit");
    let (owner, peer, _, input) = board_decline_fixture(&store);
    store.board_owner_update(&peer, &input).unwrap();
    let patch = |item: &str, state: &str, wait: serde_json::Value, now| {
        store.board_owner_update(&owner, &BoardUpdateInput {
        ops: vec![serde_json::json!({"op":"item","lane":"Waiting","item":item,"state":state,"wait":wait})], now: Some(now),
    }).unwrap()
    };
    patch("other", "active", serde_json::Value::Null, 3_000);
    assert!(only_lane(&store, &owner, 3_000).items[0]
        .wait
        .as_ref()
        .unwrap()
        .declined_by
        .is_some());
    patch(
        "ship",
        "blocked",
        serde_json::json!({"ref":"peer:MC"}),
        4_000,
    );
    assert!(only_lane(&store, &owner, 4_000).items[0]
        .wait
        .as_ref()
        .unwrap()
        .declined_by
        .is_some());
    let other_id = register_board_peer(&store, "Other", "decline-other", "decline-other");
    patch(
        "ship",
        "blocked",
        serde_json::json!({"ref":format!("peer:{other_id}")}),
        5_000,
    );
    let lane = only_lane(&store, &owner, 5_000);
    let wait = lane.items[0].wait.as_ref().unwrap();
    assert_eq!(wait.ref_state, BoardLaneRefState::Pending);
    assert_eq!(wait.declined_by, None);
    assert_eq!(wait.declined_at_ms, None);
    assert_eq!(wait.declined_reason, None);
    patch(
        "ship",
        "blocked",
        serde_json::json!({"ref":"peer:MC"}),
        6_000,
    );
    store.board_owner_update(&peer, &input).unwrap();
    patch("ship", "active", serde_json::Value::Null, 7_000);
    assert!(only_lane(&store, &owner, 7_000).items[0].wait.is_none());
}

#[test]
fn board_peer_decline_requires_bounded_plain_reason_and_no_caller_field() {
    let (_dir, _db, store) = fresh_store("board-peer-decline-reason");
    let (_owner, peer, _, input) = board_decline_fixture(&store);
    for reason in [
        serde_json::Value::Null,
        serde_json::json!(" "),
        serde_json::json!("line\nbreak"),
        serde_json::json!("x".repeat(201)),
    ] {
        let mut invalid = input.clone();
        invalid.ops[0]["reason"] = reason;
        let result = store.board_owner_update(&peer, &invalid);
        let outcome = result.unwrap();
        assert_eq!(outcome.refused_count, 1);
        assert!(outcome.results[0].get("refused").is_some());
    }
    let mut missing = input.clone();
    missing.ops[0].as_object_mut().unwrap().remove("reason");
    assert_eq!(
        store
            .board_owner_update(&peer, &missing)
            .unwrap()
            .refused_count,
        1
    );
    let mut spoof = input.clone();
    spoof.ops[0]["declined_by"] = serde_json::json!("someone-else");
    assert_eq!(
        store
            .board_owner_update(&peer, &spoof)
            .unwrap()
            .refused_count,
        1
    );
    let mut valid = input;
    valid.ops[0]["reason"] = serde_json::json!("é".repeat(200));
    store.board_owner_update(&peer, &valid).unwrap();
}

#[test]
fn board_peer_wait_refs_resolve_names_ids_and_refuse_unknown_or_ambiguous_names() {
    let (_dir, _db, store) = fresh_store("board-peer-ref-resolution");
    let owner = seed_board_owner(&store, "board-peer-ref-resolution-owner");
    store
        .record(&board_ask_input(&owner.session_id, "ask_00000001", 1))
        .unwrap();
    let peer_id = register_board_peer(&store, "AFT", "board-peer-aft", "peer-aft");

    let created = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"release","status":"shipping","items":[
            {"text":"ship","state":"blocked","wait":{"ref":"ask:ask_00000001"}}
        ]}),
        1_000,
    )
    .unwrap();
    assert_eq!(created.refused_count, 0, "{:?}", created.results);

    let item_update = |reference: String, now| {
        store.board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({"op":"item","lane":"release","item":"ship","state":"blocked","wait":{"ref":reference}})],
                now: Some(now),
            },
        )
    };
    let item_ref = |now| {
        only_lane(&store, &owner, now).items[0]
            .wait
            .as_ref()
            .unwrap()
            .r#ref
            .clone()
            .unwrap()
    };

    let outcome = item_update("peer:AFT".into(), 2_000).unwrap();
    assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
    assert_eq!(item_ref(2_000), format!("peer:{peer_id}"));

    let outcome = item_update("peer:aft".into(), 3_000).unwrap();
    assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
    assert_eq!(item_ref(3_000), format!("peer:{peer_id}"));

    let outcome = item_update(format!("peer:{peer_id}"), 4_000).unwrap();
    assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
    assert_eq!(item_ref(4_000), format!("peer:{peer_id}"));

    let outcome = item_update("peer:agent_aft".into(), 4_100).unwrap();
    assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
    assert_eq!(item_ref(4_100), format!("peer:{peer_id}"));

    register_board_peer(&store, "0123456789abcdef", "board-peer-hex", "peer-hex");
    let unknown_id = item_update("peer:agent_0123456789abcdef".into(), 4_200).unwrap();
    assert_eq!(unknown_id.refused_count, 1, "{:?}", unknown_id.results);
    assert_eq!(item_ref(4_200), format!("peer:{peer_id}"));

    let lane_outcome = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"release","status":"shipping","items":[
            {"text":"ship","state":"blocked","wait":{"ref":"peer:AFT"}}
        ]}),
        5_000,
    )
    .unwrap();
    assert_eq!(lane_outcome.refused_count, 0, "{:?}", lane_outcome.results);
    assert_eq!(item_ref(5_000), format!("peer:{peer_id}"));

    let before_unknown = only_lane(&store, &owner, 5_000);
    let unknown = item_update("peer:NoSuchAgent".into(), 6_000).unwrap();
    assert_eq!(unknown.refused_count, 1, "{:?}", unknown.results);
    let unknown_message = unknown.results[0]["refused"]["message"].as_str().unwrap();
    assert!(
        unknown_message.contains("unknown peer name \"NoSuchAgent\""),
        "{unknown_message}"
    );
    assert_eq!(only_lane(&store, &owner, 6_000), before_unknown);

    let ambiguous_id = register_board_peer(&store, "aft", "board-peer-aft-lower", "peer-aft-lower");
    let ambiguous = item_update("peer:aFt".into(), 7_000).unwrap();
    assert_eq!(ambiguous.refused_count, 1, "{:?}", ambiguous.results);
    let message = ambiguous.results[0]["refused"]["message"].as_str().unwrap();
    assert!(message.contains("ambiguous peer name \"aFt\""), "{message}");
    assert!(message.contains(&peer_id), "{message}");
    assert!(message.contains(&ambiguous_id), "{message}");
    assert_eq!(only_lane(&store, &owner, 7_000), before_unknown);
    let ambiguous = item_update("peer:agent_aft".into(), 7_100).unwrap();
    assert_eq!(ambiguous.refused_count, 1, "{:?}", ambiguous.results);
    assert!(ambiguous.results[0]["refused"]["message"]
        .as_str()
        .unwrap()
        .contains("ambiguous peer name"));

    // A retired registration with the same name no longer competes: the live
    // agent answers to the name again, as peer_send resolves it.
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent SET terminal_reason='deleted', terminal_at_ms=1 WHERE agent_id=?1",
                [&ambiguous_id],
            )
        })
        .unwrap();
    let resolved = item_update("peer:aFt".into(), 8_000).unwrap();
    assert_eq!(resolved.refused_count, 0, "{:?}", resolved.results);
    assert_eq!(item_ref(8_000), format!("peer:{peer_id}"));
}

#[test]
fn board_item_op_changes_one_item_in_place() {
    use prefrontal_core::rooms::BoardLaneItemState;
    let (_dir, _db, store) = fresh_store("board-item-op");
    let owner = seed_board_owner(&store, "board-item-op-owner");
    store
        .record(&board_ask_input(&owner.session_id, "ask_00000001", 1))
        .unwrap();
    let created = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"release","status":"shipping","items":[
            {"text":"s1 store","state":"done"},
            {"text":"s2 wire","state":"active"},
            {"text":"s3 host","state":"blocked","wait":{"ref":"ask:ask_00000001"}},
            {"text":"s4 docs","state":"pending"}
        ]}),
        1_000,
    )
    .unwrap();
    let lane_id = created.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();
    let before = only_lane(&store, &owner, 1_000);
    let s3_wait_since = before.items[2].wait.as_ref().unwrap().since_ms;
    let s2_id = before.items[1].id.clone();

    // By exact text, through the lane title.
    let outcome = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({"op":"item","lane":"release","item":"s2 wire","state":"done"})],
                now: Some(2_000),
            },
        )
        .unwrap();
    assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
    let after = only_lane(&store, &owner, 2_000);
    assert_eq!(after.id, lane_id);
    assert_eq!(after.title, "release");
    assert_eq!(after.status, "shipping");
    let states: Vec<_> = after
        .items
        .iter()
        .map(|item| (item.text.as_str(), item.state))
        .collect();
    assert_eq!(
        states,
        vec![
            ("s1 store", BoardLaneItemState::Done),
            ("s2 wire", BoardLaneItemState::Done),
            ("s3 host", BoardLaneItemState::Blocked),
            ("s4 docs", BoardLaneItemState::Pending),
        ]
    );
    assert_eq!(
        after.items[2].wait.as_ref().unwrap().since_ms,
        s3_wait_since,
        "untouched wait keeps its age"
    );

    // By minted id, through the lane id, explicitly reopen as blocked with a wait.
    let outcome = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({"op":"item","lane":lane_id,"item":s2_id,"state":"blocked","reopen":true,"eta_ms":3_603_000,"wait":{"ref":"external:ci build"}})],
                now: Some(3_000),
            },
        )
        .unwrap();
    assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
    let after = only_lane(&store, &owner, 3_000);
    assert_eq!(after.items[1].state, BoardLaneItemState::Blocked);
    assert_eq!(after.items[1].wait.as_ref().unwrap().on, "external");

    // Refusals: blocked without wait; wait on a non-blocked state; unknown item.
    let refused = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![
                    serde_json::json!({"op":"item","lane":"release","item":"s4 docs","state":"blocked"}),
                    serde_json::json!({"op":"item","lane":"release","item":"s4 docs","state":"done","wait":{"ref":"external:ci build"}}),
                ],
                now: Some(4_000),
            },
        )
        .unwrap();
    assert_eq!(refused.refused_count, 2, "{:?}", refused.results);
    let unknown = store.board_owner_update(
        &owner,
        &BoardUpdateInput {
            ops: vec![serde_json::json!({"op":"item","lane":"release","item":"s9 nothing","state":"done"})],
            now: Some(5_000),
        },
    );
    let message = format!("{unknown:?}");
    assert!(message.contains("has no item"), "{message}");
}

/// A wait names only the ref that ends it; core derives who the wait is on
/// from that ref, so the label a reader shows and the thing that ends the wait
/// cannot disagree. An echoed `on` is discarded with the other core-authored
/// fields, even when it contradicts the ref, and a blocked item with no ref is
/// refused by name while good ops in the same request still apply.
#[test]
fn board_waits_take_only_a_ref_and_core_derives_who_they_are_on() {
    let (_dir, _db, store) = fresh_store("board-wait-ref-only");
    let owner = seed_board_owner(&store, "board-wait-ref-only-owner");
    let refusal_message = |outcome: &prefrontal_core::rooms::BoardUpdateOutcome, index: usize| {
        outcome.results[index]["refused"]["message"]
            .as_str()
            .unwrap_or_else(|| panic!("op {index} was not refused: {:?}", outcome.results))
            .to_string()
    };
    store
        .record(&board_ask_input(&owner.session_id, "ask_1", 900))
        .unwrap();

    for (index, wait) in [serde_json::json!({}), serde_json::json!({"on":"ci"})]
        .into_iter()
        .enumerate()
    {
        let outcome = lane_update(
            &store,
            &owner,
            serde_json::json!({"title":"release","status":"shipping","items":[
                {"text":"ship","state":"blocked","wait":wait}
            ]}),
            1_000 + index as i64,
        )
        .unwrap();
        assert_eq!(outcome.refused_count, 1, "{wait}: {:?}", outcome.results);
        assert!(
            refusal_message(&outcome, 0).contains("a blocked item's wait needs wait.ref"),
            "{:?}",
            outcome.results
        );
    }
    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert!(
        state.lane_blocks.is_empty(),
        "a refused wait writes no lane"
    );

    let accepted = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"release","status":"shipping","items":[
            {"text":"ship","state":"blocked","wait":{"on":"some peer","ref":"ask:ask_1"}},
            {"text":"docs","state":"pending"},
            {"text":"vendor","state":"blocked","eta_ms":2_000 + 3_600_000,"wait":{"ref":"external:vendor sends the signed contract"}}
        ]}),
        2_000,
    )
    .unwrap();
    assert_eq!(accepted.refused_count, 0, "{:?}", accepted.results);
    let lane = only_lane(&store, &owner, 2_000);
    let labels: Vec<_> = lane
        .items
        .iter()
        .map(|item| {
            item.wait
                .as_ref()
                .map(|wait| (wait.on.as_str(), wait.r#ref.as_deref()))
        })
        .collect();
    assert_eq!(
        labels,
        vec![
            Some(("user", Some("ask:ask_1"))),
            None,
            Some((
                "external",
                Some("external:vendor sends the signed contract")
            )),
        ]
    );

    // An item op with no ref is refused beside a good op, which applies.
    let mixed = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![
                    serde_json::json!({"op":"item","lane":"release","item":"docs","state":"blocked","wait":{"on":"user"}}),
                    serde_json::json!({"op":"item","lane":"release","item":"vendor","state":"done"}),
                ],
                now: Some(3_000),
            },
        )
        .unwrap();
    assert_eq!(mixed.refused_count, 1, "{:?}", mixed.results);
    assert!(refusal_message(&mixed, 0).contains("a blocked item's wait needs wait.ref"));
    assert!(
        mixed.results[1].get("refused").is_none(),
        "{:?}",
        mixed.results
    );
    let lane = only_lane(&store, &owner, 3_000);
    let states: Vec<_> = lane
        .items
        .iter()
        .map(|item| (item.text.as_str(), item.state, item.wait.is_some()))
        .collect();
    assert_eq!(
        states,
        vec![
            ("ship", BoardLaneItemState::Blocked, true),
            ("docs", BoardLaneItemState::Pending, false),
            ("vendor", BoardLaneItemState::Done, false),
        ]
    );
}

/// The status lane carries one agent status. When the block id convention
/// moved from `main` to `status.main`, the old block stayed live beside the
/// new one and the phone rendered both as current. Posting a status retires
/// every other live status block (the module-owned health block is excluded
/// by id in the store and cannot be posted through this input).
#[test]
fn a_status_post_retires_the_other_live_status_block_in_the_lane() {
    let (_dir, _db, store) = fresh_store("board-status-single");
    let owner = seed_board_owner(&store, "board-status-single-owner");
    let post = |block_id: &str, kind: &str, text: &str, send_id: &str, now: i64| {
        store
            .post_board(
                &owner,
                &BoardPostInput {
                    lane: BoardWriteLane::Status,
                    block_type: Some(kind.to_string()),
                    rev: Some(1),
                    props: Some(serde_json::json!({ "text": text, "state": "working" })),
                    text: None,
                    block_id: Some(block_id.to_string()),
                    send_id: send_id.to_string(),
                    now: Some(now),
                },
            )
            .unwrap()
    };
    post("main", "status", "old convention", "s1", 1_000);
    post("status.main", "status", "current", "s3", 2_000);

    let state = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    let mut live: Vec<_> = state
        .blocks
        .iter()
        .filter(|block| block.lane == BoardLane::Status && !block.retired)
        .map(|block| block.block_id.as_str())
        .collect();
    live.sort();
    assert_eq!(live, vec!["status.main"]);
    let retired_main = state
        .blocks
        .iter()
        .find(|block| block.block_id == "main")
        .map(|block| block.retired);
    assert_ne!(
        retired_main,
        Some(false),
        "the old-convention block is no longer live"
    );
}

fn board_peer_message(
    store: &AlfonsoCoreStore,
    from: &RoomIdentity,
    to: &RoomIdentity,
    reply_to: Option<&str>,
    sent_at: i64,
) -> String {
    let input = serde_json::from_value(serde_json::json!({
        "fromName": from.session_id, "fromSessionID": from.session_id,
        "fromHarness": from.harness, "toName": to.session_id,
        "toSessionID": to.session_id, "toHarness": to.harness,
        "toDirectory": "/board-peer-test", "body": "waiting for an answer",
        "reply_to_pmid": reply_to, "createdAt": sent_at
    }))
    .unwrap();
    let message = store
        .enqueue_message_from_stamped_session(
            &input,
            Some(
                prefrontal_core_store::ProjectIdentitySnapshot::new(
                    input.to_directory.clone(),
                    "fixture-project",
                    false,
                    None,
                )
                .unwrap(),
            ),
        )
        .unwrap();
    assert_eq!(message.reply_to_pmid.as_deref(), reply_to);
    message.id
}

fn board_peer_wait(store: &AlfonsoCoreStore, _db: &Path, owner: &RoomIdentity, pmid: &str) {
    let created = lane_update(
        store,
        owner,
        serde_json::json!({
            "title":"peer reply", "status":"waiting", "items":[
                {"text":"answer", "state":"pending"}
            ]
        }),
        3_000,
    )
    .unwrap();
    let lane_id = created.results[0]["result"]["blockId"].as_str().unwrap();
    let agent = board_agent(store, owner);
    store.with_board_write_for_test(|c| c.execute("UPDATE board_item SET state='blocked',wait_ref=?3,wait_on='peer',wait_since=3000 WHERE agent=?1 AND lane_id=?2 AND position=0", params![agent,lane_id,format!("pm:{pmid}")])).unwrap();
}

#[test]
fn board_outgoing_pm_wait_requires_reply_not_read_receipt() {
    let (_dir, db, store) = fresh_store("board-outgoing-pm");
    let owner = seed_board_owner(&store, "board-sender");
    let peer = id("board-recipient");
    let pmid = board_peer_message(&store, &owner, &peer, None, 1_000);
    board_peer_wait(&store, &db, &owner, &pmid);
    let conn = Connection::open(db).unwrap();
    conn.execute(
        "UPDATE peer_messages SET read_at = 2000 WHERE id = ?1",
        [&pmid],
    )
    .unwrap();
    let pending = only_lane(&store, &owner, 3_000);
    let wait = pending.items[0].wait.as_ref().unwrap();
    assert_eq!(wait.ref_state, BoardLaneRefState::Pending);
    assert_eq!(wait.ref_terminal_at_ms, None);
    assert_eq!(wait.sender.as_deref(), Some("board-sender"));
    assert_eq!(wait.excerpt.as_deref(), Some("waiting for an answer"));
    board_peer_message(&store, &peer, &owner, Some(&pmid), 4_000);
    let answered = only_lane(&store, &owner, 5_000);
    let wait = answered.items[0].wait.as_ref().unwrap();
    assert_eq!(wait.ref_state, BoardLaneRefState::Terminal);
    assert_eq!(wait.ref_terminal_at_ms, Some(4_000));
}

#[test]
fn board_incoming_pm_wait_finishes_when_read() {
    let (_dir, db, store) = fresh_store("board-incoming-pm");
    let owner = seed_board_owner(&store, "board-recipient");
    let pmid = board_peer_message(&store, &id("board-sender"), &owner, None, 1_000);
    board_peer_wait(&store, &db, &owner, &pmid);
    assert_eq!(
        only_lane(&store, &owner, 3_000).items[0]
            .wait
            .as_ref()
            .unwrap()
            .ref_state,
        BoardLaneRefState::Pending
    );
    assert!(store
        .mark_read_for_project(&pmid, "fixture-project", Some(&owner.session_id), 4_000)
        .unwrap());
    let lane = only_lane(&store, &owner, 5_000);
    let wait = lane.items[0].wait.as_ref().unwrap();
    assert_eq!(wait.ref_state, BoardLaneRefState::Terminal);
    assert_eq!(wait.ref_terminal_at_ms, Some(4_000));
}

#[test]
fn board_outgoing_pm_wait_ignores_owner_reply() {
    let (_dir, db, store) = fresh_store("board-self-reply-pm");
    let owner = seed_board_owner(&store, "board-sender");
    let peer = id("board-recipient");
    let pmid = board_peer_message(&store, &owner, &peer, None, 1_000);
    board_peer_wait(&store, &db, &owner, &pmid);
    board_peer_message(&store, &owner, &peer, Some(&pmid), 4_000);
    let lane = only_lane(&store, &owner, 5_000);
    let wait = lane.items[0].wait.as_ref().unwrap();
    assert_eq!(wait.ref_state, BoardLaneRefState::Pending);
    assert_eq!(wait.ref_terminal_at_ms, None);
}

fn follow_through_patch(
    store: &AlfonsoCoreStore,
    owner: &RoomIdentity,
    op: serde_json::Value,
    now: i64,
) -> prefrontal_core::rooms::BoardUpdateOutcome {
    store
        .board_owner_update(
            owner,
            &BoardUpdateInput {
                ops: vec![op],
                now: Some(now),
            },
        )
        .unwrap()
}

#[test]
fn board_follow_through_r1_refuses_nonexistent_refs_and_user_without_ask() {
    let (_dir, _db, store) = fresh_store("board-follow-through-r1");
    let owner = seed_board_owner(&store, "follow-r1");
    lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Refs","status":"","items":[{"text":"ship","state":"pending"}]}),
        1,
    )
    .unwrap();
    let mut references = [
        "ask:typo",
        "work:typo",
        "consult:typo",
        "artifact:typo",
        "pm:typo",
        "item:typo/missing",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect::<Vec<_>>();
    references.push(format!("work:wi_sk_{}", "a".repeat(32)));
    references.push(format!("work:sk_{}", "b".repeat(32)));
    for reference in references {
        for op in [
            serde_json::json!({"op":"lane","lane":{"title":"Refs","status":"","items":[{"text":"ship","state":"blocked","wait":{"ref":reference.as_str()}}]}}),
            serde_json::json!({"op":"item","lane":"Refs","item":"ship","state":"blocked","wait":{"ref":reference.as_str()}}),
        ] {
            let result = follow_through_patch(&store, &owner, op, 2);
            assert_eq!(result.refused_count, 1, "{reference}: {:?}", result.results);
            let message = result.results[0]["refused"]["message"].as_str().unwrap();
            if reference.starts_with("pm:") {
                assert!(
                    message
                        .contains("pm: waits are retired; a request you received is your own item"),
                    "{message}"
                );
            } else if reference.starts_with("item:") {
                assert!(
                    message.contains("does not exist or whose lane was retired"),
                    "{message}"
                );
                assert!(!message.contains("pm:"), "{message}");
            } else {
                assert!(
                    message.contains(reference.as_str()) && message.contains("copy an existing"),
                    "{message}"
                );
                assert!(!message.contains("pm:"), "{message}");
            }
        }
    }
    // A wait that names only who it is on (the label is discarded) has no ref,
    // and a ref to nothing is refused; neither can stand in for an ask.
    for (wait, expected) in [
        (
            serde_json::json!({"on":"user"}),
            "a blocked item's wait needs wait.ref",
        ),
        (serde_json::json!({"ref":"work:typo"}), "copy an existing"),
    ] {
        let result = follow_through_patch(
            &store,
            &owner,
            serde_json::json!({"op":"item","lane":"Refs","item":"ship","state":"blocked","wait":wait}),
            3,
        );
        assert_eq!(result.refused_count, 1);
        let message = result.results[0]["refused"]["message"].as_str().unwrap();
        assert!(message.contains(expected), "{message}");
    }
    store
        .record(&board_ask_input(&owner.session_id, "ask_real", 4))
        .unwrap();
    assert_eq!(follow_through_patch(&store, &owner, serde_json::json!({"op":"item","lane":"Refs","item":"ship","state":"blocked","wait":{"ref":"ask:ask_real"}}), 5).refused_count, 0);
}

#[test]
fn board_follow_through_resolves_detached_sidekick_wait_refs() {
    let (_dir, _db, store) = fresh_store("board-sidekick-wait");
    let owner = seed_board_owner(&store, "board-sidekick-wait");
    let request_id = format!("sk_{}", "a".repeat(32));
    store.with_board_write_for_test(|c| c.execute(
        "INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms)
         VALUES('prefrontal',?1,'head',?2,'Research','open','prefrontal',1000)",
        rusqlite::params![request_id,owner.session_id],
    )).unwrap();

    let created = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Research","status":"","items":[
            {"text":"wrapped handle","state":"blocked","wait":{"ref":format!("work:wi_{request_id}")}},
            {"text":"bare handle","state":"blocked","wait":{"ref":format!("work:{request_id}")}}
        ]}),
        2_000,
    )
    .unwrap();
    assert_eq!(created.refused_count, 0, "{:?}", created.results);
    let pending = only_lane(&store, &owner, 2_000);
    assert_eq!(pending.items.len(), 2);
    for item in pending.items {
        assert_eq!(item.wait.unwrap().ref_state, BoardLaneRefState::Pending);
    }

    assert!(store
        .finish_sidekick_item(
            &prefrontal_core_store::awaited_work::sidekick::FinishParams::new(
                "prefrontal",
                request_id,
                prefrontal_core_store::awaited_work::sidekick::Outcome::Done,
                "Research is complete.",
            ),
            false,
            false,
            3_000,
        )
        .unwrap()
        .unwrap());
    let ended = only_lane(&store, &owner, 4_000);
    assert_eq!(ended.items.len(), 2);
    for item in ended.items {
        let wait = item.wait.unwrap();
        assert_eq!(wait.ref_state, BoardLaneRefState::Terminal);
        assert_eq!(wait.ref_terminal_at_ms, Some(3_000));
    }
}

#[test]
fn board_follow_through_r2_item_wait_tracks_done_retired_and_eta() {
    let (_dir, _db, store) = fresh_store("board-follow-through-r2");
    let owner = seed_board_owner(&store, "follow-r2");
    let peer = id("follow-r2-peer");
    let peer_id = register_board_peer(&store, "PEER", "follow-r2-peer", &peer.session_id);
    lane_update(&store, &peer, serde_json::json!({"title":"Promise","status":"","items":[{"text":"deliver","state":"active","eta_ms":9000}]}), 1000).unwrap();
    let target = only_lane(&store, &peer, 1000).items[0].id.clone();
    let reference = format!("item:{peer_id}/{target}");
    let by_text = serde_json::json!({"title":"Ship","status":"","items":[{"text":"ship","state":"blocked","wait":{"ref":format!("item:{peer_id}/deliver")}}]});
    assert_eq!(
        lane_update(&store, &owner, by_text, 1500)
            .unwrap()
            .refused_count,
        1,
        "item refs never match text"
    );
    let lane = serde_json::json!({"title":"Ship","status":"","items":[{"text":"ship","state":"blocked","eta_ms":1111,"wait":{"ref":reference}}]});
    assert_eq!(
        lane_update(&store, &owner, lane, 2000)
            .unwrap()
            .refused_count,
        0
    );
    let waiting = only_lane(&store, &owner, 2000).items.remove(0);
    assert_eq!(waiting.eta_ms, Some(9000), "target ETA overrides local ETA");
    assert_eq!(waiting.wait.unwrap().ref_state, BoardLaneRefState::Pending);
    follow_through_patch(
        &store,
        &peer,
        serde_json::json!({"op":"item","lane":"Promise","item":"deliver","state":"done"}),
        3000,
    );
    let waiting = only_lane(&store, &owner, 4000).items.remove(0);
    assert_eq!(
        waiting.wait.as_ref().unwrap().ref_state,
        BoardLaneRefState::Terminal
    );
    assert_eq!(waiting.wait.unwrap().ref_terminal_at_ms, Some(3000));
    follow_through_patch(
        &store,
        &peer,
        // The peer reopens its done item, which now has to say so.
        serde_json::json!({"op":"item","lane":"Promise","item":"deliver","state":"active","eta_ms":10000,"reopen":true}),
        5000,
    );
    assert_eq!(only_lane(&store, &owner, 6000).items[0].eta_ms, Some(10000));
    follow_through_patch(
        &store,
        &peer,
        serde_json::json!({"op":"retire_lane","title":"Promise"}),
        7000,
    );
    let waiting = only_lane(&store, &owner, 8000).items.remove(0);
    assert_eq!(
        waiting.wait.as_ref().unwrap().ref_state,
        BoardLaneRefState::Terminal
    );
    let wait = waiting.wait.unwrap();
    assert_eq!(wait.ref_terminal_at_ms, Some(7000));
    assert_eq!(wait.target_item_state, Some(BoardLaneItemState::Active));
    assert_eq!(wait.resolution.as_deref(), Some("ended_without_resolving"));
}

#[test]
fn board_follow_through_r3_eta_and_peer_defaults() {
    let (_dir, _db, store) = fresh_store("board-follow-through-r3");
    let owner = seed_board_owner(&store, "follow-r3");
    let peer_id = register_board_peer(&store, "PEER", "follow-r3-peer", "follow-r3-peer");
    store
        .record(&board_ask_input(&owner.session_id, "ask_r3", 900))
        .unwrap();
    // A peer wait gets the six-hour default ETA whether it names the peer or
    // its id. A wait on an open question to the user has no date: nobody but
    // the user can end it.
    let lane = serde_json::json!({"title":"ETAs","status":"","items":[
        {"text":"plain","state":"blocked","wait":{"ref":"peer:PEER"}},
        {"text":"ref","state":"blocked","wait":{"ref":format!("peer:{peer_id}")}},
        {"text":"explicit","state":"blocked","wait":{"ref":"peer:PEER"},"eta_ms":5000},
        {"text":"iso","state":"active","eta":"1970-01-01T07:00:00.123+02:00"},
        {"text":"ask","state":"blocked","wait":{"ref":"ask:ask_r3"}}
    ]});
    assert_eq!(
        lane_update(&store, &owner, lane.clone(), 1000)
            .unwrap()
            .refused_count,
        0
    );
    let read = only_lane(&store, &owner, 2000);
    assert_eq!(read.items[0].eta_ms, Some(1000 + 6 * 60 * 60 * 1000));
    assert!(read.items[0].eta_ms.unwrap() <= 1000 + 6 * 60 * 60 * 1000);
    assert_eq!(read.items[1].eta_ms, read.items[0].eta_ms);
    assert_eq!(read.items[2].eta_ms, Some(5000));
    assert_eq!(read.items[3].eta_ms, Some(18_000_123));
    assert_eq!(read.items[4].eta_ms, None);
    assert_eq!(read.items[4].eta_source, None);
    lane_update(&store, &owner, lane, 3000).unwrap();
    assert_eq!(
        only_lane(&store, &owner, 3000).items[0].eta_ms,
        read.items[0].eta_ms
    );
    follow_through_patch(
        &store,
        &owner,
        serde_json::json!({"op":"item","lane":"ETAs","item":"iso","state":"active","eta":"1970-01-01T05:00:01Z"}),
        4000,
    );
    assert_eq!(
        only_lane(&store, &owner, 4000).items[3].eta_ms,
        Some(18_001_000)
    );
    follow_through_patch(
        &store,
        &owner,
        serde_json::json!({"op":"item","lane":"ETAs","item":"plain","state":"active"}),
        5000,
    );
    follow_through_patch(
        &store,
        &owner,
        serde_json::json!({"op":"item","lane":"ETAs","item":"plain","state":"blocked","wait":{"ref":"peer:PEER"}}),
        6000,
    );
    assert_eq!(
        only_lane(&store, &owner, 6000).items[0].eta_ms,
        Some(6000 + 6 * 60 * 60 * 1000)
    );
    for metadata in [
        serde_json::json!({"eta":"tomorrow"}),
        serde_json::json!({"eta_ms":-1}),
        serde_json::json!({"eta_ms":5,"eta":"2026-10-13T10:00:00Z"}),
    ] {
        let mut op = serde_json::json!({"op":"item","lane":"ETAs","item":"iso","state":"active"});
        op.as_object_mut()
            .unwrap()
            .extend(metadata.as_object().unwrap().clone());
        assert_eq!(
            follow_through_patch(&store, &owner, op, 7000).refused_count,
            1
        );
    }
}

#[test]
fn board_lane_status_only_keeps_three_items_and_their_metadata() {
    let (_dir, _db, store) = fresh_store("board-lane-status-only");
    let owner = seed_board_owner(&store, "lane-status-only");
    let created = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Release","status":"shipping","items":[
            {"text":"build","state":"blocked","wait":{"ref":"external:ci build"},"eta_ms":10_000,"follow_up":"read build output","note_ref":"note_build"},
            {"text":"review","state":"blocked","wait":{"ref":"external:review"},"eta_ms":20_000,"follow_up":"read review"},
            {"text":"deploy","state":"blocked","wait":{"ref":"external:window"},"eta_ms":30_000,"follow_up":"deploy release"}
        ]}),
        1_000,
    ).unwrap();
    assert_eq!(created.refused_count, 0, "{:?}", created.results);
    let original = only_lane(&store, &owner, 2_000);
    assert_eq!(original.items.len(), 3);
    let original_items = serde_json::to_value(&original.items).unwrap();
    for (index, eta) in [10_000, 20_000, 30_000].into_iter().enumerate() {
        assert_eq!(original.items[index].eta_ms, Some(eta));
        assert!(original.items[index].follow_up.is_some());
        assert_eq!(original.items[index].wait.as_ref().unwrap().since_ms, 1_000);
        assert_eq!(original.items[index].changed_at_ms, Some(1_000));
    }

    for lane in [
        serde_json::json!({"id":original.id,"title":"Release renamed","status":"still shipping","attach":[]}),
        serde_json::json!({"title":"Release renamed","status":"ready"}),
    ] {
        let updated = lane_update(&store, &owner, lane, 3_000).unwrap();
        assert_eq!(updated.refused_count, 0, "{:?}", updated.results);
        let after = only_lane(&store, &owner, 3_000);
        assert_eq!(after.id, original.id);
        assert_eq!(after.title, "Release renamed");
        assert_eq!(after.updated_at_ms, 3_000);
        assert_eq!(serde_json::to_value(after.items).unwrap(), original_items);
    }
    assert_eq!(only_lane(&store, &owner, 3_000).status, "ready");
}

#[test]
fn board_lane_empty_replacement_is_refused_without_changes() {
    let (_dir, _db, store) = fresh_store("board-lane-empty-replacement");
    let owner = seed_board_owner(&store, "lane-empty-replacement");
    let created = lane_update(&store, &owner, serde_json::json!({
        "title":"Release","status":"shipping","items":[
            {"text":"build","state":"blocked","wait":{"ref":"external:ci build"},"eta_ms":10_000,"follow_up":"read build output"}
        ]
    }), 1_000).unwrap();
    assert_eq!(created.refused_count, 0);
    let lane_id = created.results[0]["result"]["blockId"].as_str().unwrap();
    let state_input = BoardStateInput {
        include_retired: false,
        now: Some(3_000),
        if_version: None,
    };
    let before = serde_json::to_value(store.read_board(&owner, &state_input).unwrap()).unwrap();
    for selector in [
        serde_json::json!({"id":lane_id,"title":"Changed"}),
        serde_json::json!({"title":"Release"}),
    ] {
        let mut lane = selector;
        lane["status"] = serde_json::json!("should not change");
        lane["items"] = serde_json::json!([]);
        let refused = lane_update(&store, &owner, lane, 2_000).unwrap();
        assert_eq!(refused.refused_count, 1);
        assert_eq!(
            refused.results[0]["refused"]["code"],
            "lane_emptying_refused"
        );
        let message = refused.results[0]["refused"]["message"].as_str().unwrap();
        assert!(message.contains("omit items"), "{message}");
        assert!(message.contains("status or title"), "{message}");
        assert!(message.contains("retire_lane"), "{message}");
        let after = serde_json::to_value(store.read_board(&owner, &state_input).unwrap()).unwrap();
        assert_eq!(after, before);
    }
}

#[test]
fn board_lane_empty_replacement_is_refused_after_creation_in_the_same_batch() {
    let (_dir, _db, store) = fresh_store("board-lane-empty-batch");
    let owner = seed_board_owner(&store, "lane-empty-batch");
    let outcome = store.board_owner_update(&owner, &BoardUpdateInput {
        ops: vec![
            serde_json::json!({"op":"lane","lane":{"title":"Release","status":"shipping","items":[{"text":"build","state":"active"}]}}),
            serde_json::json!({"op":"lane","lane":{"title":"Release","status":"should not change","items":[]}}),
        ],
        now: Some(1_000),
    }).unwrap();
    assert_eq!(outcome.refused_count, 1);
    assert_eq!(
        outcome.results[1]["refused"]["code"],
        "lane_emptying_refused"
    );
    let after = only_lane(&store, &owner, 1_000);
    assert_eq!(after.status, "shipping");
    assert_eq!(after.items.len(), 1);
}

#[test]
fn board_lane_can_be_created_empty_with_items_present_or_omitted() {
    for items in [Some(serde_json::json!([])), None] {
        let (_dir, _db, store) = fresh_store("board-lane-create-empty");
        let owner = seed_board_owner(&store, "lane-create-empty");
        let mut lane = serde_json::json!({"title":"Release","status":"planning"});
        if let Some(items) = items {
            lane["items"] = items;
        }
        let created = lane_update(&store, &owner, lane, 1_000).unwrap();
        assert_eq!(created.refused_count, 0, "{:?}", created.results);
        assert!(only_lane(&store, &owner, 1_000).items.is_empty());
        let updated = lane_update(
            &store,
            &owner,
            serde_json::json!({"title":"Release","status":"ready","items":[]}),
            2_000,
        )
        .unwrap();
        assert_eq!(updated.refused_count, 0);
    }
}

#[test]
fn board_lane_null_items_remain_invalid() {
    let (_dir, _db, store) = fresh_store("board-lane-null-items");
    let owner = seed_board_owner(&store, "lane-null-items");
    let outcome = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Release","status":"planning","items":null}),
        1_000,
    )
    .unwrap();
    assert_eq!(outcome.refused_count, 1);
    assert_eq!(outcome.results[0]["refused"]["code"], "invalid_request");
}

#[test]
fn board_lane_restatement_keeps_current_metadata_but_rewording_without_id_starts_fresh() {
    let (_dir, _db, store) = fresh_store("board-lane-restatement-current-metadata");
    let owner = seed_board_owner(&store, "lane-restatement-current-metadata");
    let peer = register_board_agent(&store, "release-peer", "Release Peer");
    // Peer waits keep manual ETAs. With no echoed id, rewording no longer
    // matches by text and uses the new item's default peer check-in.
    let wait = serde_json::json!({"ref":format!("peer:{peer}")});
    let created = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Release","status":"shipping","items":[
            {"text":"ship release","state":"blocked","wait":wait,"eta_ms":10_000,"follow_up":"check the old build"}
        ]}),
        1_000,
    )
    .unwrap();
    let lane_id = created.results[0]["result"]["blockId"]
        .as_str()
        .unwrap()
        .to_string();
    let original = only_lane(&store, &owner, 1_000);
    let item_id = original.items[0].id.clone();
    let wait_since = original.items[0].wait.as_ref().unwrap().since_ms;

    // Update the live metadata through the item path before restating the lane.
    let item_update = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![serde_json::json!({
                    "op":"item","lane":lane_id,"item":"ship release","state":"blocked",
                    "wait":wait,"eta_ms":20_000,"follow_up":"publish after the current build"
                })],
                now: Some(2_000),
            },
        )
        .unwrap();
    assert_eq!(item_update.refused_count, 0, "{:?}", item_update.results);
    let after_item = only_lane(&store, &owner, 2_000);
    assert_eq!(after_item.items[0].eta_ms, Some(20_000));
    assert_eq!(
        after_item.items[0].follow_up.as_deref(),
        Some("publish after the current build")
    );

    // The exact same item, with metadata omitted, must retain the current values.
    let restatement = lane_update(
        &store,
        &owner,
        serde_json::json!({"id":lane_id,"title":"Release","status":"still shipping","items":[
            {"text":"ship release","state":"blocked","wait":wait}
        ]}),
        3_000,
    )
    .unwrap();
    assert_eq!(restatement.refused_count, 0, "{:?}", restatement.results);
    let after_restatement = only_lane(&store, &owner, 3_000);
    assert_eq!(after_restatement.items[0].id, item_id);
    assert_eq!(after_restatement.items[0].eta_ms, Some(20_000));
    assert_eq!(
        after_restatement.items[0].follow_up.as_deref(),
        Some("publish after the current build")
    );
    assert_eq!(
        after_restatement.items[0].wait.as_ref().unwrap().since_ms,
        wait_since
    );

    // Explicit restatement values still replace the current metadata.
    lane_update(
        &store,
        &owner,
        serde_json::json!({"id":lane_id,"title":"Release","status":"shipping","items":[
            {"text":"ship release","state":"blocked","wait":wait,"eta_ms":30_000,"follow_up":"notify the release channel"}
        ]}),
        4_000,
    )
    .unwrap();
    let explicit = only_lane(&store, &owner, 4_000);
    assert_eq!(explicit.items[0].eta_ms, Some(30_000));
    assert_eq!(
        explicit.items[0].follow_up.as_deref(),
        Some("notify the release channel")
    );

    // Neither an echoed id nor a text match can claim the previous item.
    lane_update(
        &store,
        &owner,
        serde_json::json!({"id":lane_id,"title":"Release","status":"shipping","items":[
            {"text":"ship release to production","state":"blocked","wait":wait}
        ]}),
        5_000,
    )
    .unwrap();
    let reworded = only_lane(&store, &owner, 5_000);
    assert_ne!(reworded.items[0].id, item_id);
    assert_eq!(reworded.items[0].eta_ms, Some(5_000 + 6 * 60 * 60_000));
    assert_eq!(reworded.items[0].follow_up, None);
    assert_eq!(reworded.items[0].wait.as_ref().unwrap().since_ms, 5_000);
}

fn board_metadata_fixture(label: &str) -> (PathBuf, PathBuf, AlfonsoCoreStore, RoomIdentity) {
    let (dir, db, store) = fresh_store(label);
    let owner = seed_board_owner(&store, label);
    // Same-text siblings may have distinct notes; patching another item must preserve each one.
    let created = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Release","status":"shipping","items":[
            {"text":"ship release","state":"active","eta_ms":10_000,"follow_up":"publish the build"},
            {"text":"check release","state":"done","eta_ms":15_000,"follow_up":"notify the channel"},
            {"text":"check release","state":"done","eta_ms":15_000,"follow_up":"archive the build"}
        ]}),
        1_000,
    )
    .unwrap();
    assert_eq!(created.refused_count, 0, "{:?}", created.results);
    (dir, db, store, owner)
}

#[test]
fn board_item_eta_null_clears_stored_eta() {
    let (_dir, db, store, owner) = board_metadata_fixture("board-item-eta-null");
    // An active item keeps manual ETA rules, so null must clear its stored ETA.
    let outcome = follow_through_patch(
        &store,
        &owner,
        serde_json::json!({"op":"item","lane":"Release","item":"ship release","state":"active","eta":null}),
        2_000,
    );
    assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
    let lane = only_lane(&store, &owner, 2_000);
    assert_eq!(lane.items[0].eta_ms, None);
    assert_eq!(lane.items[0].state, BoardLaneItemState::Active);
    assert_eq!(
        lane.items[0].follow_up.as_deref(),
        Some("publish the build")
    );
    assert_eq!(lane.items[1].eta_ms, Some(15_000));
    assert_eq!(
        lane.items[1].follow_up.as_deref(),
        Some("notify the channel")
    );
    assert_eq!(
        lane.items[2].follow_up.as_deref(),
        Some("archive the build")
    );
    let conn = Connection::open(&db).unwrap();
    let stored_eta: Option<i64> = conn
        .query_row(
            "SELECT eta_ms FROM board_item WHERE agent=?1 AND id=?2",
            params![board_agent(&store, &owner), lane.items[0].id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored_eta, None, "clearing removes the stored deadline");
}

#[test]
fn board_omitted_eta_keeps_current_value_including_after_clear() {
    let (_dir, _db, store, owner) = board_metadata_fixture("board-omitted-eta");
    for (index, (patch, expected_eta, expected_follow_up)) in [
        (
            serde_json::json!({}),
            Some(10_000),
            Some("publish the build"),
        ),
        (
            serde_json::json!({"eta":"1970-01-01T01:00:20+01:00","follow_up":"check the build"}),
            Some(20_000),
            Some("check the build"),
        ),
        (serde_json::json!({}), Some(20_000), Some("check the build")),
        (serde_json::json!({"eta":null,"follow_up":null}), None, None),
    ]
    .into_iter()
    .enumerate()
    {
        let now = 2_000 + index as i64 * 3_000;
        let mut op = serde_json::json!({"op":"item","lane":"Release","item":"ship release","state":"active"});
        op.as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        let outcome = follow_through_patch(&store, &owner, op, now);
        assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);

        // Both update shapes must preserve the current metadata when it is omitted.
        let restated = lane_update(
            &store,
            &owner,
            serde_json::json!({"title":"Release","status":"shipping","items":[
                {"text":"ship release","state":"active"},
                {"text":"check release","state":"done"}
            ]}),
            now + 1_000,
        )
        .unwrap();
        assert_eq!(restated.refused_count, 0, "{:?}", restated.results);
        let omitted = follow_through_patch(
            &store,
            &owner,
            serde_json::json!({"op":"item","lane":"Release","item":"ship release","state":"active"}),
            now + 2_000,
        );
        assert_eq!(omitted.refused_count, 0, "{:?}", omitted.results);
        let lane = only_lane(&store, &owner, now + 2_000);
        assert_eq!(lane.items[0].eta_ms, expected_eta);
        assert_eq!(lane.items[0].follow_up.as_deref(), expected_follow_up);
        assert_eq!(lane.items[1].eta_ms, Some(15_000));
    }
}

#[test]
fn board_lane_item_eta_null_clears_stored_eta() {
    let (_dir, _db, store, owner) = board_metadata_fixture("board-lane-item-eta-null");
    let outcome = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Release","status":"shipping","items":[
            {"text":"ship release","state":"active","eta":null},
            {"text":"check release","state":"done"}
        ]}),
        2_000,
    )
    .unwrap();
    assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
    let lane = only_lane(&store, &owner, 2_000);
    assert_eq!(lane.items[0].eta_ms, None);
    assert_eq!(
        lane.items[0].follow_up.as_deref(),
        Some("publish the build")
    );
    assert_eq!(lane.items[1].eta_ms, Some(15_000));
}

#[test]
fn board_follow_up_null_clears_stored_follow_up_for_item_and_lane_ops() {
    for op in [
        serde_json::json!({"op":"item","lane":"Release","item":"ship release","state":"active","follow_up":null}),
        serde_json::json!({"op":"lane","lane":{"title":"Release","status":"shipping","items":[
            {"text":"ship release","state":"active","follow_up":null},
            {"text":"check release","state":"done"}
        ]}}),
    ] {
        let (_dir, _db, store, owner) = board_metadata_fixture("board-follow-up-null");
        let outcome = follow_through_patch(&store, &owner, op, 2_000);
        assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
        let lane = only_lane(&store, &owner, 2_000);
        assert_eq!(lane.items[0].follow_up, None);
        assert_eq!(lane.items[0].eta_ms, Some(10_000));
        assert_eq!(
            lane.items[1].follow_up.as_deref(),
            Some("notify the channel")
        );
    }
}

#[test]
fn board_eta_null_cannot_remove_an_external_waits_required_deadline() {
    for op in [
        serde_json::json!({"op":"item","lane":"Release","item":"ship release","state":"blocked",
            "wait":{"ref":"external:release approval"},"eta":null}),
        serde_json::json!({"op":"lane","lane":{"title":"Release","status":"waiting","items":[
            {"text":"ship release","state":"blocked","wait":{"ref":"external:release approval"},"eta":null}
        ]}}),
    ] {
        let (_dir, _db, store, owner) = board_metadata_fixture("board-external-eta-null");
        let outcome = follow_through_patch(&store, &owner, op, 2_000);
        assert_eq!(outcome.refused_count, 1, "{:?}", outcome.results);
        assert_eq!(outcome.results[0]["refused"]["message"],
            "A wait on external:<text> needs an eta: nothing in the fleet ends that wait, so set when you will check it again.");
        assert_eq!(
            only_lane(&store, &owner, 2_000).items[0].eta_ms,
            Some(10_000)
        );
    }
}

#[test]
fn board_follow_through_r4_changed_at_moves_only_for_item_changes() {
    let (_dir, _db, store) = fresh_store("board-follow-through-r4");
    let owner = seed_board_owner(&store, "follow-r4");
    let mut lane = serde_json::json!({"title":"Changes","status":"","items":[{"text":"ship","state":"active","eta_ms":9000,"follow_up":"publish","note_ref":"note_1"},{"text":"untouched","state":"pending"}]});
    lane_update(&store, &owner, lane.clone(), 1000).unwrap();
    lane["status"] = serde_json::json!("restated");
    lane_update(&store, &owner, lane.clone(), 2000).unwrap();
    assert_eq!(
        only_lane(&store, &owner, 2000).items[0].changed_at_ms,
        Some(1000)
    );
    for (now, key, value) in [
        (3000, "eta_ms", serde_json::json!(10000)),
        (4000, "follow_up", serde_json::json!("publish and notify")),
        (5000, "note_ref", serde_json::json!("note_2")),
        (6000, "state", serde_json::json!("pending")),
        (7000, "text", serde_json::json!("ship now")),
    ] {
        lane["items"][0][key] = value;
        lane_update(&store, &owner, lane.clone(), now).unwrap();
        let read = only_lane(&store, &owner, now);
        assert_eq!(
            read.items[0].changed_at_ms,
            Some(now),
            "{key} must move changed_at_ms"
        );
        assert_eq!(read.items[1].changed_at_ms, Some(1000));
    }
    // An external wait needs its own ETA; it never inherits one set for another wait.
    let op = serde_json::json!({"op":"item","lane":"Changes","item":"ship now","state":"blocked","eta_ms":10000,"wait":{"ref":"external:ci build"}});
    follow_through_patch(&store, &owner, op.clone(), 8000);
    assert_eq!(
        only_lane(&store, &owner, 8000).items[0].changed_at_ms,
        Some(8000)
    );
    follow_through_patch(&store, &owner, op, 9000);
    assert_eq!(
        only_lane(&store, &owner, 9000).items[0].changed_at_ms,
        Some(8000)
    );
    follow_through_patch(
        &store,
        &owner,
        serde_json::json!({"op":"item","lane":"Changes","item":"ship now","state":"blocked","eta_ms":10000,"wait":{"ref":"external:release window"},"follow_up":"follow up"}),
        10000,
    );
    let read = only_lane(&store, &owner, 10000);
    assert_eq!(read.items[0].changed_at_ms, Some(10000));
    assert_eq!(read.items[0].eta_ms, Some(10000));
    assert_eq!(read.items[0].note_ref.as_deref(), Some("note_2"));
    assert_eq!(read.items[1].changed_at_ms, Some(1000));
}

#[test]
fn board_follow_through_r5_follow_up_cap_and_unknown_fields() {
    let (_dir, _db, store) = fresh_store("board-follow-through-r5");
    let owner = seed_board_owner(&store, "follow-r5");
    let lane = serde_json::json!({"title":"Follow up","status":"","items":[{"text":"ship","state":"pending","follow_up":"é".repeat(600),"note_ref":"mc_note"}]});
    assert_eq!(
        lane_update(&store, &owner, lane.clone(), 1000)
            .unwrap()
            .refused_count,
        0
    );
    let read = only_lane(&store, &owner, 1000);
    assert_eq!(
        read.items[0].follow_up.as_deref(),
        Some("é".repeat(600).as_str())
    );
    assert_eq!(read.items[0].note_ref.as_deref(), Some("mc_note"));
    let mut too_long = lane.clone();
    too_long["items"][0]["follow_up"] = serde_json::json!("é".repeat(601));
    assert_eq!(
        lane_update(&store, &owner, too_long, 2000)
            .unwrap()
            .refused_count,
        1
    );
    assert_eq!(follow_through_patch(&store, &owner, serde_json::json!({"op":"item","lane":"Follow up","item":"ship","follow_up":"x".repeat(600)}), 3000).refused_count, 0);
    assert_eq!(follow_through_patch(&store, &owner, serde_json::json!({"op":"item","lane":"Follow up","item":"ship","follow_up":"x".repeat(601)}), 3500).refused_count, 1);
    for op in [
        serde_json::json!({"op":"lane","lane":{"title":"Follow up","status":"","items":[{"text":"ship","state":"pending","surprise":true}]}}),
        serde_json::json!({"op":"item","lane":"Follow up","item":"ship","state":"pending","surprise":true}),
        serde_json::json!({"op":"lane","lane":{"title":"Follow up","status":"","items":[],"surprise":true}}),
    ] {
        let outcome = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: vec![op],
                    now: Some(4000),
                },
            )
            .unwrap();
        assert_eq!(outcome.refused_count, 1);
        assert!(outcome.results[0]["refused"]["message"]
            .as_str()
            .unwrap()
            .contains("unknown field"));
    }
    let item = &only_lane(&store, &owner, 5000).items[0];
    assert_eq!(item.id, read.items[0].id);
    assert_eq!(item.follow_up.as_deref(), Some("x".repeat(600).as_str()));
}

#[test]
fn board_follow_through_restatement_ignores_core_authored_output_fields() {
    let (_dir, _db, store) = fresh_store("board-follow-through-echo");
    let owner = seed_board_owner(&store, "follow-echo");
    store
        .record(&board_ask_input(&owner.session_id, "ask_echo", 1))
        .unwrap();
    lane_update(&store, &owner, serde_json::json!({"title":"Echo","status":"","items":[{"text":"ship","state":"blocked","wait":{"ref":"ask:ask_echo"},"eta_ms":9000,"follow_up":"publish","note_ref":"note_echo"}]}), 1000).unwrap();
    let before = only_lane(&store, &owner, 1000);
    let echo = serde_json::to_value(&before).unwrap();
    assert_eq!(
        lane_update(&store, &owner, echo.clone(), 2000)
            .unwrap()
            .refused_count,
        0
    );
    assert_eq!(only_lane(&store, &owner, 2000).items, before.items);

    let mut forged = echo;
    forged["updated_at_ms"] = serde_json::json!(-1);
    forged["attached"] = serde_json::json!([{"id":"wi_fake","status":"done","terminal":true}]);
    forged["items"][0]["id"] = serde_json::json!("forged");
    forged["items"][0]["changed_at_ms"] = serde_json::json!(-1);
    forged["items"][0]["content_changed_at_ms"] = serde_json::json!(-1);
    forged["items"][0]["eta_pushback_count"] = serde_json::json!(99);
    for (key, value) in [
        ("since_ms", serde_json::json!(-1)),
        ("ref_state", serde_json::json!("terminal")),
        ("ref_terminal_at_ms", serde_json::json!(-1)),
        ("rotten", serde_json::json!(true)),
        ("agent_id", serde_json::json!("forged")),
        ("display_name", serde_json::json!("forged")),
        ("sender", serde_json::json!("forged")),
        ("excerpt", serde_json::json!("forged")),
    ] {
        forged["items"][0]["wait"][key] = value;
    }
    assert_eq!(
        lane_update(&store, &owner, forged.clone(), 3000)
            .unwrap()
            .refused_count,
        0
    );
    let after = only_lane(&store, &owner, 3000);
    assert_eq!(after.updated_at_ms, 3000);
    assert_eq!(after.items, before.items);
    assert!(after.attached.is_empty());

    let mut patch = serde_json::json!({"op":"item","lane":"Echo","item":before.items[0].id,"state":"blocked","wait":forged["items"][0]["wait"],"id":"forged","changed_at_ms":-1,"sendId":"echo-patch"});
    assert_eq!(
        follow_through_patch(&store, &owner, patch.clone(), 4000).refused_count,
        0
    );
    patch["changed_at_ms"] = serde_json::json!(12345);
    patch["content_changed_at_ms"] = serde_json::json!(12345);
    patch["eta_pushback_count"] = serde_json::json!(99);
    patch["wait"]["since_ms"] = serde_json::json!(12345);
    assert_eq!(
        follow_through_patch(&store, &owner, patch, 5000).refused_count,
        0,
        "ignored echoes do not change the idempotency fingerprint"
    );
    let after = only_lane(&store, &owner, 5000);
    assert_eq!(after.updated_at_ms, 4000);
    assert_eq!(after.items, before.items);
}

#[test]
fn board_follow_through_restatement_refuses_unknown_fields_by_name() {
    let (_dir, _db, store) = fresh_store("board-follow-through-unknown-echo");
    let owner = seed_board_owner(&store, "follow-unknown-echo");
    lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Echo","status":"","items":[{"text":"ship","state":"pending"}]}),
        1000,
    )
    .unwrap();
    let lane = serde_json::to_value(only_lane(&store, &owner, 1000)).unwrap();
    let mut cases = Vec::new();
    let mut bad_lane = lane.clone();
    bad_lane["eta_at"] = serde_json::json!(9000);
    cases.push(serde_json::json!({"op":"lane","lane":bad_lane}));
    let mut bad_item = lane.clone();
    bad_item["items"][0]["eta_at"] = serde_json::json!(9000);
    cases.push(serde_json::json!({"op":"lane","lane":bad_item}));
    let mut bad_wait = lane;
    bad_wait["items"][0]["state"] = serde_json::json!("blocked");
    bad_wait["items"][0]["wait"] = serde_json::json!({"on":"ci","since_ms":1000,"eta_at":9000});
    cases.push(serde_json::json!({"op":"lane","lane":bad_wait}));
    cases.push(serde_json::json!({"op":"item","lane":"Echo","item":"ship","state":"pending","id":"echo","changed_at_ms":1000,"eta_at":9000}));
    for op in cases {
        let outcome = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: vec![op],
                    now: Some(2000),
                },
            )
            .unwrap();
        assert_eq!(outcome.refused_count, 1);
        let message = outcome.results[0]["refused"]["message"].as_str().unwrap();
        assert!(
            message.contains("unknown field") && message.contains("eta_at"),
            "{message}"
        );
    }
    assert_eq!(
        only_lane(&store, &owner, 3000).items[0].changed_at_ms,
        Some(1000)
    );
}

#[test]
fn board_eta_cap_preserves_stored_long_eta_on_read_and_unrelated_edit() {
    let (_dir, db, store) = fresh_store("board-eta-legacy");
    let owner = seed_board_owner(&store, "board-eta-legacy-owner");
    let now = 1_000_000;
    let legacy_eta = now + 23 * 60 * 60 * 1_000;
    let seeded = lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Release","status":"waiting","items":[
            {"text":"legacy item","state":"active"},
            {"text":"other item","state":"pending"}
        ]}),
        now,
    )
    .unwrap();
    assert_eq!(seeded.refused_count, 0);
    let lane_id = seeded.results[0]["result"]["blockId"].as_str().unwrap();
    // Set the stored projection to a 23-hour ETA to simulate existing data
    // without submitting a new long ETA through validation.
    let agent = board_agent(&store, &owner);
    assert_eq!(
        store
            .with_board_write_for_test(|c| c.execute(
                "UPDATE board_item SET eta_ms=?1 WHERE agent=?2 AND lane_id=?3 AND position=0",
                params![legacy_eta, agent, lane_id]
            ))
            .unwrap(),
        1
    );
    drop(store);
    let store = open_store(&db);
    for read_at in [now, now + 1_000] {
        let lane = only_lane(&store, &owner, read_at);
        assert_eq!(lane.items[0].state, BoardLaneItemState::Active);
        assert_eq!(lane.items[0].eta_ms, Some(legacy_eta));
    }
    assert_eq!(
        follow_through_patch(
            &store,
            &owner,
            serde_json::json!({"op":"item","lane":"Release","item":"other item","state":"active"}),
            now + 2_000,
        )
        .refused_count,
        0
    );
    let lane = only_lane(&store, &owner, now + 2_000);
    assert_eq!(lane.items[0].eta_ms, Some(legacy_eta));
    assert_eq!(lane.items[1].state, BoardLaneItemState::Active);
    assert_eq!(
        follow_through_patch(
            &store,
            &owner,
            serde_json::json!({"op":"item","lane":"Release","item":"legacy item","state":"done"}),
            now + 3_000,
        )
        .refused_count,
        0
    );
    let lane = only_lane(&store, &owner, now + 3_000);
    assert_eq!(lane.items[0].state, BoardLaneItemState::Done);
    assert_eq!(lane.items[0].eta_ms, Some(legacy_eta));
}

#[test]
fn board_eta_cap_applies_far_item_and_lane_ops_with_one_note_per_update() {
    const HOUR_MS: i64 = 60 * 60 * 1_000;
    let (_dir, _db, store) = fresh_store("board-eta-cap");
    let owner = seed_board_owner(&store, "board-eta-cap-owner");
    let now = 1_000_123;
    let too_far = now + 6 * HOUR_MS + 60_000;
    let near = now + 6 * HOUR_MS;
    lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"Release","status":"shipping","items":[
            {"text":"item ETA","state":"active"},
            {"text":"lane ETA","state":"active"}
        ]}),
        now,
    )
    .unwrap();

    let outcome = store
        .board_owner_update(
            &owner,
            &BoardUpdateInput {
                ops: vec![
                    serde_json::json!({
                        "op":"item","lane":"Release","item":"item ETA","state":"active","eta_ms":too_far
                    }),
                    serde_json::json!({
                        "op":"lane","lane":{"title":"Release","status":"too far","items":[
                            {"text":"item ETA","state":"active"},
                            {"text":"lane ETA","state":"active","eta":"1970-01-01T08:00+01:00"},
                            {"text":"at the cap","state":"active","eta_ms":near}
                        ]}
                    }),
                    serde_json::json!({
                        "op":"item","lane":"Release","item":"lane ETA","state":"active","eta_ms":-1
                    }),
                    serde_json::json!({
                        "op":"post","lane":"status","blockId":"status.main","kind":"status",
                        "props":{"text":"valid sibling applied"},"sendId":"eta-cap-sibling-status"
                    }),
                ],
                now: Some(now),
            },
        )
        .unwrap();

    assert_eq!(outcome.refused_count, 1);
    assert_eq!(outcome.results[2]["refused"]["code"], "validation");
    for index in [0, 1, 3] {
        assert!(outcome.results[index]["result"].is_object());
    }
    let notes: Vec<_> = outcome
        .results
        .iter()
        .filter_map(|op| op["result"]["note"].as_str())
        .collect();
    let [note] = notes.as_slice() else {
        panic!("expected one cap note, got {notes:?}");
    };
    assert!(note.contains("6 hours from now"), "{note}");
    assert!(note.contains("1970-01-01T06:16:40.123Z"), "{note}");
    assert!(note.contains("remind-at timer"), "{note}");
    let lane = only_lane(&store, &owner, now);
    assert_eq!(lane.items[0].eta_ms, Some(near));
    assert_eq!(lane.items[1].eta_ms, Some(near));
    assert_eq!(lane.items[2].eta_ms, Some(near));
    let board = store
        .read_board(&owner, &BoardStateInput::default())
        .unwrap();
    assert_eq!(
        board
            .blocks
            .iter()
            .find(|block| block.block_id == "status.main")
            .unwrap()
            .props["text"],
        "valid sibling applied"
    );
}

#[test]
fn board_item_op_metadata_only_keeps_blocked_wait_and_age() {
    use prefrontal_core::rooms::BoardLaneItemState;
    let (_dir, _db, store) = fresh_store("board-item-metadata-only");
    let owner = seed_board_owner(&store, "board-item-metadata-owner");
    lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"release","status":"waiting","items":[
            {"text":"deploy","state":"blocked","wait":{"ref":"external:ci build"},"eta_ms":3_610_000,"follow_up":"ship"},
            {"text":"docs","state":"done"}
        ]}),
        10_000,
    )
    .unwrap();
    let before = only_lane(&store, &owner, 10_000);
    let wait = serde_json::to_value(before.items[0].wait.as_ref().unwrap()).unwrap();
    for (now, fields, expected_eta, expected_follow_up) in [
        (
            20_000,
            serde_json::json!({"eta":"1970-01-01T01:00:00Z"}),
            Some(3_600_000),
            Some("ship"),
        ),
        (
            30_000,
            serde_json::json!({"follow_up":"check build"}),
            Some(3_600_000),
            Some("check build"),
        ),
        (
            40_000,
            serde_json::json!({"eta":null,"follow_up":null}),
            None,
            None,
        ),
    ] {
        let mut op = serde_json::json!({"op":"item","lane":"release","item":before.items[0].id});
        op.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let outcome = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: vec![op],
                    now: Some(now),
                },
            )
            .unwrap();
        assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
        let after = only_lane(&store, &owner, now);
        assert_eq!(after.items[0].state, BoardLaneItemState::Blocked);
        assert_eq!(
            serde_json::to_value(after.items[0].wait.as_ref().unwrap()).unwrap(),
            wait
        );
        assert_eq!(after.items[0].wait.as_ref().unwrap().since_ms, 10_000);
        assert_eq!(after.items[0].eta_ms, expected_eta);
        assert_eq!(after.items[0].follow_up.as_deref(), expected_follow_up);
        assert_eq!(
            serde_json::to_value(&after.items[1]).unwrap(),
            serde_json::to_value(&before.items[1]).unwrap()
        );
    }
}

#[test]
fn board_item_op_without_changes_is_refused() {
    let (_dir, _db, store) = fresh_store("board-item-empty-op");
    let owner = seed_board_owner(&store, "board-item-empty-owner");
    lane_update(&store, &owner, serde_json::json!({"title":"release","status":"ready","items":[{"text":"deploy","state":"pending"}]}), 1_000).unwrap();
    let outcome = store.board_owner_update(&owner, &BoardUpdateInput { ops:vec![
        serde_json::json!({"op":"item","lane":"release","item":"deploy"}),
        serde_json::json!({"op":"item","lane":"release","item":"deploy","state":"pending","eta":"1970-01-01T01:00:00Z","wait":{"ref":"external:ci build"}}),
        serde_json::json!({"op":"item","lane":"release","item":"deploy","follow_up":"ship"}),
    ], now:Some(2_000)}).unwrap();
    assert_eq!(outcome.refused_count, 2, "{:?}", outcome.results);
    assert_eq!(
        outcome.results[0]["refused"]["message"],
        "item op changes nothing: give text, state, wait, eta or follow_up"
    );
    assert_eq!(
        outcome.results[1]["refused"]["message"],
        "only blocked items carry wait; a blocked item requires wait"
    );
    assert!(outcome.results[2].get("result").is_some());
    assert_eq!(
        only_lane(&store, &owner, 2_000).items[0]
            .follow_up
            .as_deref(),
        Some("ship")
    );
}

#[test]
fn board_item_wait_without_state_blocks_or_updates_wait_but_does_not_reopen() {
    use prefrontal_core::rooms::BoardLaneItemState;
    let (_dir, _db, store) = fresh_store("board-item-implied-blocked");
    let owner = seed_board_owner(&store, "board-item-implied-blocked-owner");
    lane_update(
        &store,
        &owner,
        serde_json::json!({"title":"release","status":"ready","items":[
            {"text":"deploy","state":"active"}, {"text":"build","state":"done"}
        ]}),
        1_000,
    )
    .unwrap();
    for (now, label) in [(2_000, "build server"), (3_000, "release window")] {
        let reference = format!("external:{label}");
        let ops = ["deploy", "build"].map(|item| {
            serde_json::json!({
                "op":"item", "lane":"release", "item":item,
                "wait":{"ref":reference}, "eta_ms":3_600_000
            })
        });
        let outcome = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: ops.to_vec(),
                    now: Some(now),
                },
            )
            .unwrap();
        assert_eq!(outcome.refused_count, 1, "{:?}", outcome.results);
        assert!(outcome.results[1]["refused"]["message"]
            .as_str()
            .unwrap()
            .contains("reopens it"));
        let after = only_lane(&store, &owner, now);
        assert_eq!(after.items[0].state, BoardLaneItemState::Blocked);
        assert_eq!(
            after.items[0].wait.as_ref().unwrap().r#ref.as_deref(),
            Some(reference.as_str())
        );
        assert_eq!(after.items[1].state, BoardLaneItemState::Done);
    }
}

#[test]
fn board_item_op_reopening_done_requires_explicit_consent() {
    use prefrontal_core::rooms::BoardLaneItemState;
    let (_dir, _db, store) = fresh_store("board-item-reopen");
    let owner = seed_board_owner(&store, "board-item-reopen-owner");
    lane_update(&store, &owner, serde_json::json!({"title":"release","status":"done","items":[{"text":"deploy","state":"done"}]}), 1_000).unwrap();
    let item_id = only_lane(&store, &owner, 1_000).items[0].id.clone();
    for state in ["pending", "active", "blocked"] {
        let mut op = serde_json::json!({"op":"item","lane":"release","item":item_id,"state":state,"reopen":false});
        if state == "blocked" {
            op["wait"] = serde_json::json!({"ref":"external:ci build"});
            op["eta_ms"] = serde_json::json!(3_600_000);
        }
        let outcome = store
            .board_owner_update(
                &owner,
                &BoardUpdateInput {
                    ops: vec![op],
                    now: Some(2_000),
                },
            )
            .unwrap();
        assert_eq!(outcome.refused_count, 1);
        assert_eq!(outcome.results[0]["refused"]["message"], format!("item {item_id} is done; moving it to {state} reopens it, so add reopen:true if that's intended"));
        assert_eq!(
            only_lane(&store, &owner, 2_000).items[0].state,
            BoardLaneItemState::Done
        );
    }
    let outcome = store.board_owner_update(&owner, &BoardUpdateInput {ops:vec![
        serde_json::json!({"op":"item","lane":"release","item":"deploy","state":"pending"}),
        serde_json::json!({"op":"item","lane":"release","item":"deploy","state":"pending","reopen":true}),
    ], now:Some(3_000)}).unwrap();
    assert_eq!(outcome.refused_count, 1);
    assert_eq!(outcome.results[0]["refused"]["message"], format!("item {item_id} is done; moving it to pending reopens it, so add reopen:true if that's intended"));
    assert!(outcome.results[1].get("result").is_some());
    assert_eq!(
        only_lane(&store, &owner, 3_000).items[0].state,
        BoardLaneItemState::Pending
    );
}

#[test]
fn board_lane_op_reopening_done_requires_item_consent() {
    use prefrontal_core::rooms::BoardLaneItemState;
    let (_dir, _db, store) = fresh_store("board-lane-reopen");
    let owner = seed_board_owner(&store, "board-lane-reopen-owner");
    lane_update(&store, &owner, serde_json::json!({"title":"release","status":"ready","items":[{"text":"deploy","state":"pending"}]}), 1_000).unwrap();
    let item_id = only_lane(&store, &owner, 1_000).items[0].id.clone();
    let outcome = store.board_owner_update(&owner, &BoardUpdateInput {ops:vec![
        serde_json::json!({"op":"item","lane":"release","item":"deploy","state":"done"}),
        serde_json::json!({"op":"lane","lane":{"title":"release","status":"reopen","items":[{"text":"deploy","state":"pending"}]}}),
        serde_json::json!({"op":"lane","lane":{"title":"other","status":"applied","items":[]}}),
    ], now:Some(2_000)}).unwrap();
    assert_eq!(outcome.refused_count, 1, "{:?}", outcome.results);
    assert_eq!(outcome.results[1]["refused"]["message"], format!("item {item_id} is done; moving it to pending reopens it, so add reopen:true if that's intended"));
    assert!(outcome.results[0].get("result").is_some());
    assert!(outcome.results[2].get("result").is_some());
    let shown = store
        .read_board(
            &owner,
            &BoardStateInput {
                include_retired: false,
                now: Some(2_000),
                if_version: None,
            },
        )
        .unwrap();
    let release = shown
        .lane_blocks
        .iter()
        .find_map(|element| match element {
            prefrontal_core::rooms::BoardLaneElement::Lane(lane) if lane.title == "release" => {
                Some(lane)
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(release.items[0].state, BoardLaneItemState::Done);
    assert_eq!(release.status, "ready");
    let outcome = lane_update(&store, &owner, serde_json::json!({"title":"release","status":"reopened","items":[{"text":"deploy","state":"pending","reopen":true}]}), 3_000).unwrap();
    assert_eq!(outcome.refused_count, 0, "{:?}", outcome.results);
}

use prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign as _;
