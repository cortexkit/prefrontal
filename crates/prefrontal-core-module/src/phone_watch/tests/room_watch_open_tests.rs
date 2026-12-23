//! Room posts watch: its first notice replaces what the app's own read said.

use super::*;

/// A hub gap between the app's read and the watch's first read makes the
/// room read-only with no room event. The watch's first notice must carry
/// the new `canPost`/`canAck`, replacing the values from the app's read.
#[tokio::test]
async fn posts_watch_reports_a_room_gap_between_read_and_subscribe() {
    use prefrontal_core_store::room_hub::{
        hub_room_subject, HubIntake, HubRoomDelivery, HubRoomOpen,
    };

    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(242).await;
    let room_id = "rm_gap_before_watch";
    seed_room(&state, room_id);
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE rooms SET hub_mode='hub' WHERE room_id=?1",
                [room_id],
            )
        })
        .unwrap();
    let before = rig
        .read(
            phone,
            "rooms.read_for_user",
            json!({"roomId": room_id, "sinceSeq": 0}),
        )
        .await
        .unwrap();
    assert_eq!(before["canPost"], true);
    assert_eq!(before["canAck"], true);
    let params = json!({"roomId": room_id, "sinceSeq": before["servedSeq"]});

    assert_eq!(
        state
            .store
            .hub_room_intake(
                &HubRoomDelivery {
                    stream_seq: 1,
                    subject: hub_room_subject(room_id).unwrap(),
                    wire: Vec::new(),
                },
                &HubRoomOpen::OpenFailed {
                    room_id: room_id.into(),
                },
                now_ms(),
            )
            .unwrap(),
        HubIntake::Gapped
    );
    let after = rig
        .read(phone, "rooms.read_for_user", params.clone())
        .await
        .unwrap();
    assert_eq!(after["events"], json!([]));
    assert_eq!(after["canPost"], false);
    assert_eq!(after["canAck"], false);

    let watch = rig.send(phone, "rooms.posts_watch", params).await;
    let notice = rig
        .next_within(phone, watch, Duration::from_secs(3))
        .await
        .expect("watch must replace permissions from the earlier room read")
        .notice();
    assert_eq!(notice["events"], json!([]));
    assert_eq!(notice["servedSeq"], before["servedSeq"]);
    assert_eq!(notice["canPost"], false);
    assert_eq!(notice["canAck"], false);
    rig.cancel(phone, watch).await;
}

/// The app reads a room, then opens its posts watch from the read's
/// servedSeq. The room adjourns in between, with no room event. The
/// watch's first notice must carry `canPost: false`, replacing the value
/// from the app's read, or the app keeps a composer for a room it can no
/// longer post in.
#[tokio::test]
async fn posts_watch_reports_a_permission_change_between_read_and_subscribe() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(243).await;
    seed_room(&state, "rm_adjourn_before_watch");
    let read = rig
        .read(
            phone,
            "rooms.read_for_user",
            json!({"roomId": "rm_adjourn_before_watch", "sinceSeq": 0}),
        )
        .await
        .unwrap();
    assert_eq!(read["canPost"], true);
    let served = read["servedSeq"].as_i64().unwrap();
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE rooms SET state = 'adjourned' WHERE room_id = 'rm_adjourn_before_watch'",
                [],
            )
        })
        .unwrap();
    let params = json!({"roomId": "rm_adjourn_before_watch", "sinceSeq": served});
    let after = rig
        .read(phone, "rooms.read_for_user", params.clone())
        .await
        .unwrap();
    assert_eq!(after["events"], json!([]), "no event was appended");
    assert_eq!(after["canPost"], false);

    let posts = rig.send(phone, "rooms.posts_watch", params).await;
    let notice = rig
        .next_within(phone, posts, Duration::from_secs(3))
        .await
        .expect("the watch must tell the app its earlier read's canPost is stale")
        .notice();
    assert_eq!(notice["servedSeq"], served);
    assert_eq!(notice["canPost"], false);
    rig.cancel(phone, posts).await;
}

#[tokio::test]
async fn revoking_post_permission_without_an_event_updates_both_room_watches() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(241).await;
    seed_room(&state, "rm_revoke");
    let read = rig
        .read(
            phone,
            "rooms.read_for_user",
            json!({"roomId": "rm_revoke", "sinceSeq": 0}),
        )
        .await
        .unwrap();
    assert_eq!(read["canPost"], true);
    let served = read["servedSeq"].as_i64().unwrap();
    let posts = rig
        .send(
            phone,
            "rooms.posts_watch",
            json!({"roomId": "rm_revoke", "sinceSeq": served}),
        )
        .await;
    let list = rig.send(phone, "rooms.watch_for_user", json!({})).await;
    assert_eq!(rig.next(phone, list).await.notice()["kind"], "resync");
    // The posts watch opens with the room's current state and no events,
    // then stays quiet until something changes.
    assert_eq!(
        rig.next(phone, posts).await.notice(),
        json!({"kind": "changes", "events": [], "servedSeq": served, "canPost": true, "canAck": true})
    );
    rig.quiet(phone, posts, Duration::from_millis(1000)).await;
    let events_before = state.store.change_feed().current_seq();
    // The channel closes without a room event: no row is appended.
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE rooms SET state = 'adjourned' WHERE room_id = 'rm_revoke'",
                [],
            )
        })
        .unwrap();
    assert!(state.store.change_feed().current_seq() > events_before);
    let revoked = rig.next(phone, posts).await.notice();
    assert_eq!(
        revoked,
        json!({"kind": "changes", "events": [], "servedSeq": served, "canPost": false, "canAck": true})
    );
    // The room list no longer serves the room as postable.
    let mut row = None;
    while row.is_none() {
        let notice = rig.next(phone, list).await.notice();
        row = notice["changed"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["row"]["room"]["roomId"] == "rm_revoke")
            .cloned();
    }
    assert_eq!(row.unwrap()["row"]["canPost"], false);
    let after = rig
        .read(
            phone,
            "rooms.read_for_user",
            json!({"roomId": "rm_revoke", "sinceSeq": served}),
        )
        .await
        .unwrap();
    assert_eq!(after["events"], json!([]), "no event was appended");
    rig.module.shutdown().await;
}
