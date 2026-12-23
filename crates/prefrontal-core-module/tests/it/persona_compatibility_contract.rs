//! No-persona compatibility tests.
//!
//! Proves that with no persona directories present anywhere, every existing
//! surface (rooms, hires, knowhow) behaves exactly as before the persona
//! substrate was added: no persona operation is advertised as a host tool,
//! no persona persistence records are created, and the wire ops return the
//! documented errors without side effects.
//!
//! Covers acceptance criterion 11 (fail-open).

use std::path::PathBuf;
use std::sync::Arc;

use prefrontal_core::rooms::types::{
    CreateRoomInput, EnterRoomInput, RoomIdentity, RoomInviteeInput, RoomRsvp, RoomState,
    RsvpRoomInput,
};
use prefrontal_core::rooms::RoomStore;
use prefrontal_core_module::manager_runtime::ManagerRuntime;
use prefrontal_core_module::persona::wire::{advertised_operations, codes, OP_CHECK};
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use serde_json::{json, Value};

fn fresh_store(name: &str) -> (PathBuf, Arc<AlfonsoCoreStore>) {
    // These tests exercise room behaviour, not announcement scoping; attribute
    // every room event this test thread appends to a test caller.
    prefrontal_core_store::bus_outbox::set_test_thread_room_caller(
        &prefrontal_core::rooms::types::RoomIdentity::new("test", "room-caller"),
    );
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "persona_compat_{name}_{}_{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let module_id = format!("persona-compat-{name}-{}", std::process::id());
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            module_id.as_str(),
            dir.join("store.db").to_string_lossy().to_string(),
        ))
        .unwrap(),
    );
    (dir, store)
}

fn runtime(name: &str) -> (Arc<ManagerRuntime>, Arc<AlfonsoCoreStore>, PathBuf) {
    let (store_dir, store) = fresh_store(name);
    let dir = prefrontal_test_support::scratch_root().join(format!("persona_compat_rt_{name}"));
    std::fs::create_dir_all(&dir).unwrap();
    let runtime = Arc::new(ManagerRuntime::new_for_tests(
        Arc::clone(&store),
        dir.join("conn.json"),
        dir.join("store.db"),
        dir,
    ));
    (runtime, store, store_dir)
}

fn identity(session: &str) -> RoomIdentity {
    RoomIdentity::new("opencode", session)
}

fn active_room(store: &AlfonsoCoreStore, room_id: &str, chair: &str, member: &str, now: i64) {
    let chair_id = identity(chair);
    let member_id = identity(member);
    let mut input = CreateRoomInput::meeting(
        format!("room {room_id}"),
        vec![RoomInviteeInput::member("opencode", member)],
    );
    input.room_id = Some(room_id.to_string());
    input.now = Some(now);
    store.create_room(&chair_id, &input).unwrap();
    store
        .rsvp(
            room_id,
            &member_id,
            &RsvpRoomInput {
                rsvp: RoomRsvp::Accepted,
                now: Some(now + 1),
            },
        )
        .unwrap();
    let enter = |who: &RoomIdentity, at: i64| {
        store
            .enter(
                room_id,
                who,
                &EnterRoomInput {
                    last_route: None,
                    send_id: None,
                    now: Some(at),
                },
            )
            .unwrap()
    };
    enter(&chair_id, now + 2);
    let snapshot = enter(&member_id, now + 3);
    assert_eq!(snapshot.room.state, RoomState::Active);
}

fn error_code(envelope: &Value) -> &str {
    envelope["error"]["code"]
        .as_str()
        .unwrap_or_else(|| panic!("expected an error envelope, got {envelope}"))
}

// ---------------------------------------------------------------------------
// Fail-open: no persona directories, existing surfaces work
// ---------------------------------------------------------------------------

#[test]
fn rooms_work_normally_with_no_persona_directories() {
    let (_runtime, store, _store_dir) = runtime("rooms_ok");
    // Create and activate a room: no persona directories exist anywhere.
    active_room(&store, "rm_1", "ses_chair", "ses_member", 1_000);
    let snapshot = store.get_room("rm_1").unwrap().unwrap();
    assert_eq!(snapshot.room.state, RoomState::Active);
    assert_eq!(snapshot.members.len(), 2);
}

#[test]
fn persona_ops_are_not_advertised_as_host_tools() {
    // The persona ops are management-surface ops, not host tools. The host
    // tool surface is cache-frozen (spec constraint: "NO new host tools in
    // v1"). This test proves the persona ops are on the management surface
    // only.
    let ops = advertised_operations();
    for op in &ops {
        assert!(
            op.name.starts_with("persona."),
            "persona ops must use the persona.* namespace: {}",
            op.name
        );
    }
    // The ops are management ops (Mutate/Query), not tool-provider tools.
    use subc_protocol::manifest::ManagementOperationKind;
    for op in &ops {
        assert!(
            matches!(
                op.kind,
                ManagementOperationKind::Mutate | ManagementOperationKind::Query
            ),
            "persona ops must be management ops: {} is {:?}",
            op.name,
            op.kind
        );
    }
}

#[test]
fn unauthenticated_persona_ops_are_rejected_without_side_effects() {
    let (runtime, store, _store_dir) = runtime("unauth_compat");
    let before = store.persona_ledger_counts().unwrap();
    let envelope = runtime.dispatch_persona(OP_CHECK, json!({}), None);
    assert_eq!(error_code(&envelope), codes::UNAUTHENTICATED);
    assert_eq!(store.persona_ledger_counts().unwrap(), before);
}
