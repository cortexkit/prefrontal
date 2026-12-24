//! Rooms with members, posts and the inbox items they produce.

use super::*;
use chrono::{TimeZone, Utc};
use prefrontal_core::rooms::store::RoomStore;
use prefrontal_core::rooms::{
    CreateRoomInput, EnterRoomInput, JoinPolicy, RoomInviteeInput, RoomKind, RoomPostInput,
};
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use prefrontal_core_store::inbox::{
    ActivityObservation, ClaimReply, ClaimTrigger, ClaimedInbox, InboxClaim, InboxItem, InboxTarget,
};
use serde_json::json;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

pub static NEXT_STORE: AtomicU64 = AtomicU64::new(0);

pub struct TestStore {
    pub store: std::sync::Arc<AlfonsoCoreStore>,
    pub root: PathBuf,
    pub machine_id: String,
}

impl Drop for TestStore {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

pub fn test_store(label: &str) -> TestStore {
    let serial = NEXT_STORE.fetch_add(1, Ordering::Relaxed);
    let root = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-room-posts-{label}-{}-{serial}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let descriptor = prefrontal_core_store::dev_descriptor(
        &format!("room-posts-{label}-{serial}"),
        root.join("core.sqlite").to_string_lossy().to_string(),
    );
    let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
    let machine_id = store.ensure_local_machine_binding().unwrap().machine_id;
    TestStore {
        store,
        root,
        machine_id,
    }
}

pub fn add_agent(test: &TestStore, name: &str, session: &str, now: i64) -> AgentRow {
    let row = test
        .store
        .create_agent_row(&CreateAgentRow {
            name: name.to_owned(),
            tag: name.to_ascii_lowercase(),
            role: AgentRole::Head,
            project_id: Some(format!("project-{}", name.to_ascii_lowercase())),
            workspace_id: Some("workspace-room-tests".to_owned()),
            persona_ref: None,
            residence: AgentResidence {
                machine_id: test.machine_id.clone(),
                harness: ResidenceHarness::OpenCode,
                address_json: format!(
                    r#"{{"server":"room-tests","session":"{session}","version":1}}"#
                ),
                epoch: 0,
                state: ResidenceState::Live,
            },
            created_at_ms: now,
        })
        .unwrap();
    test.store.get_agent_row(&row.agent_id).unwrap().unwrap()
}

pub fn create_channel(
    test: &TestStore,
    room_id: &str,
    chair: (&AgentRow, &str),
    members: &[(&AgentRow, &str)],
    now: i64,
) -> RoomSnapshot {
    let mut input = CreateRoomInput::meeting(
        room_id,
        members
            .iter()
            .map(|(agent, session)| invitee(agent, session))
            .collect(),
    );
    input.room_id = Some(room_id.to_owned());
    input.mode = RoomKind::Channel;
    input.join_policy = JoinPolicy::InviteOnly;
    input.chair_display_name = Some(chair.0.name.clone());
    input.chair_agent_id = Some(chair.0.agent_id.clone());
    input.now = Some(now);
    let mut snapshot =
        prefrontal_core_store::bus_outbox::with_room_caller(&identity(chair.1), || {
            test.store.create_room(&identity(chair.1), &input)
        })
        .unwrap();
    for (offset, (_, session)) in members.iter().enumerate() {
        snapshot = test
            .store
            .enter(
                room_id,
                &identity(session),
                &EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: Some(now + 1 + offset as i64),
                },
            )
            .unwrap();
    }
    snapshot
}

pub fn audit_fixture(label: &str) -> (TestStore, AgentRow, AgentRow) {
    let test = test_store(label);
    let base = at(10, 0);
    let chair = add_agent(&test, "CHAIR", "chair", base - 10);
    let member = add_agent(&test, "MEMBER", "member", base - 9);
    create_channel(
        &test,
        "audit-room",
        (&chair, "chair"),
        &[(&member, "member")],
        base - 8,
    );
    (test, chair, member)
}

pub fn at(hour: u32, minute: u32) -> i64 {
    Utc.with_ymd_and_hms(2026, 1, 2, hour, minute, 0)
        .single()
        .unwrap()
        .timestamp_millis()
}

pub fn post(
    test: &TestStore,
    room_id: &str,
    author: &str,
    text: &str,
    reply_to_seq: Option<i64>,
    urgent: bool,
    now: i64,
) -> RoomEventRecord {
    let outcome = test
        .store
        .post_with_events_with_urgent(
            room_id,
            &identity(author),
            &RoomPostInput {
                text: text.to_owned(),
                reply_to_seq,
                lease_generation: None,
                send_id: Some(format!("send-{room_id}-{now}")),
                now: Some(now),
            },
            urgent,
        )
        .unwrap();
    let event = outcome
        .events
        .iter()
        .find(|event| event.kind == RoomEventKind::Post)
        .unwrap()
        .clone();
    produce_room_posts(&test.store, &outcome.snapshot).unwrap();
    event
}

/// Pending room inbox items for one recipient, in insert order.
pub fn inbox_items(test: &TestStore, agent_id: &str) -> Vec<InboxItem> {
    test.store
        .inbox_pending_items(&InboxTarget::Head(agent_id.to_owned()))
        .unwrap()
}

/// Claim one room-fold delivery for an idle head, as the scheduler would.
/// Returns the claim; use its fold snapshots for the posts it carries.
pub fn claim_inbox(test: &TestStore, agent_id: &str, now: i64) -> Option<ClaimedInbox> {
    let target = InboxTarget::Head(agent_id.to_owned());
    let ids: Vec<String> = test
        .store
        .inbox_pending_items(&target)
        .unwrap()
        .into_iter()
        .map(|item| item.item_id)
        .collect();
    if ids.is_empty() {
        return None;
    }
    match test
        .store
        .inbox_claim(&InboxClaim {
            target,
            candidate_ids: ids,
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 0,
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: now,
        })
        .unwrap()
    {
        ClaimReply::Claimed(claimed) => Some(claimed),
        _ => None,
    }
}

/// The post seqs in a claimed fold snapshot, in post order.
pub fn snapshot_seqs(claim: &ClaimedInbox) -> Vec<i64> {
    let mut seqs: Vec<i64> = claim
        .folds
        .iter()
        .flat_map(|fold| fold.posts.iter().map(|post| post.seq))
        .collect();
    seqs.sort_unstable();
    seqs
}

pub fn identity(session: &str) -> RoomIdentity {
    RoomIdentity::new("opencode", session)
}

pub fn invitee(agent: &AgentRow, session: &str) -> RoomInviteeInput {
    RoomInviteeInput {
        identity: identity(session),
        agent_id: Some(agent.agent_id.clone()),
        display_name: Some(agent.name.clone()),
        role: prefrontal_core::rooms::RoomMemberRole::Member,
        last_route: None,
    }
}
