use prefrontal_core_store::agent_registry::LocalMachineIdSource;
use prefrontal_core_store::room_hub::{
    hub_room_subject, HubIntake, HubRoomCommand, HubRoomDelivery, HubRoomOpen, HubRoomPayload,
    HubRoomRecord,
};
use prefrontal_core_store::AlfonsoCoreStore;
use std::path::Path;

pub fn attach(store: &AlfonsoCoreStore) {
    attach_daemon_id(store);
    store.set_room_hub_unavailable(None);
}

pub fn attach_daemon_id(store: &AlfonsoCoreStore) {
    if !matches!(
        store.local_machine_id_source(),
        LocalMachineIdSource::Daemon(_)
    ) {
        store
            .adopt_daemon_machine_id("0123456789abcdef0123456789abcdef", 1)
            .unwrap();
    }
}

pub fn echo(store: &AlfonsoCoreStore, path: &Path) -> HubIntake {
    echo_at_with(store, path, prefrontal_base::bus::time::now_ms(), |_| {})
}

pub fn echo_to_replica(origin: &AlfonsoCoreStore, path: &Path, replica: &AlfonsoCoreStore) {
    let now = prefrontal_base::bus::time::now_ms();
    let previous = origin.hub_room_checkpoint().unwrap();
    assert_eq!(replica.hub_room_checkpoint().unwrap(), previous);
    let mut record = None;
    assert_eq!(
        echo_at_with(origin, path, now, |entry| record = Some(entry.clone())),
        HubIntake::Applied
    );
    let record = record.unwrap();
    let delivery = HubRoomDelivery {
        stream_seq: previous + 1,
        subject: hub_room_subject(&record.room_id).unwrap(),
        wire: vec![],
    };
    let opened = HubRoomOpen::Opened(record.clear(1, previous), Box::new(record));
    assert_eq!(
        replica.hub_room_intake(&delivery, &opened, now).unwrap(),
        HubIntake::Applied
    );
}

pub fn echo_at_with(
    store: &AlfonsoCoreStore,
    path: &Path,
    now: i64,
    alter: impl FnOnce(&mut HubRoomRecord),
) -> HubIntake {
    let entry = store.hub_room_outbox_head(now).unwrap().unwrap();
    let seq = store.hub_room_checkpoint().unwrap() + 1;
    let previous =
        prefrontal_core_store::room_hub_fixtures::received_through(path, &entry.record.room_id);
    let delivery = HubRoomDelivery {
        stream_seq: seq,
        subject: hub_room_subject(&entry.record.room_id).unwrap(),
        wire: vec![],
    };
    store.hub_room_stamp(&entry, seq, now).unwrap();
    let mut record = entry.record;
    alter(&mut record);
    let opened = HubRoomOpen::Opened(record.clear(1, previous), Box::new(record));
    store.hub_room_intake(&delivery, &opened, now).unwrap()
}

/// Date the post that still waits for the hub as a version did that didn't keep an
/// author's posts apart, so that the room's checks refuse it on arrival.
pub fn date_waiting_post(path: &Path, at: i64) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    for waiting in [
        "room_hub_pending SET payload_json=json_set(payload_json,'$.created_at',?1) WHERE rejected=0",
        "bus_outbox SET payload_json=json_set(payload_json,'$.created_at',?1)
         WHERE family='hub_room' AND published_at IS NULL",
    ] {
        assert_eq!(conn.execute(&format!("UPDATE {waiting}"), [at]).unwrap(), 1);
    }
}

pub fn duplicate_create_chair(record: &mut HubRoomRecord) {
    let HubRoomPayload::State { command } = &mut record.payload else {
        panic!("expected state command")
    };
    let HubRoomCommand::Create { chair, input, .. } = command.as_mut() else {
        panic!("expected create command")
    };
    input
        .invitees
        .push(prefrontal_core::rooms::RoomInviteeInput::member(
            &chair.harness,
            &chair.session_id,
        ));
}

/// Tests for local waits, wake delivery and room-seat admission also check the
/// create echo, then use the retained local mode for the rest of the fixture.
pub fn make_local_fixture(store: &AlfonsoCoreStore, path: &Path, room: &str) {
    assert_eq!(echo(store, path), HubIntake::Applied);
    keep_fixture_local(path, room);
}

pub fn keep_fixture_local(path: &Path, room: &str) {
    assert_eq!(
        prefrontal_core_store::room_hub_fixtures::keep_room_local(path, room),
        1
    );
}
