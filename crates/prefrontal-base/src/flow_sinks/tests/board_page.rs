use super::*;
use crate::flow_sinks::basal_authority::BoardAudience;

async fn read_page(store: &AlfonsoCoreStore, params: Value) -> Result<Value, SinkError> {
    basal_authority::read_board(
        store,
        params,
        Some(&BoardAudience::All),
        test_authority(),
        20,
    )
}

#[tokio::test]
async fn board_page_change_cursor_filters_and_recovers_changes_behind_page_cursor_after_restart() {
    use prefrontal_core::rooms::types::{BoardUpdateInput, RoomIdentity};
    let (dir, store, conn, _holder) = board_fixture();
    let first = read_page(
        &store,
        json!({"stamp":board_stamp(),"changed_since_seq":0,"limit":1}),
    )
    .await
    .unwrap();
    assert_eq!(first["boards"][0]["agent_id"], "ag_other");
    assert_eq!(first["next_cursor"], "ag_other");
    let watermark = first["seq"].as_i64().unwrap();
    let update = store.board_owner_update(&RoomIdentity::new("opencode", "ses_other"), &BoardUpdateInput {
        ops: vec![json!({"op":"lane","lane":{"title":"Later","status":"Working","items":[{"text":"changed behind cursor","state":"active"}]}})],
        now: Some(30),
    }).unwrap();
    assert_eq!(update.refused_count, 0, "{update:?}");
    let second = read_page(&store, json!({"stamp":board_stamp(),"changed_since_seq":0,"limit":1,"cursor":first["next_cursor"]})).await.unwrap();
    assert_eq!(second["boards"][0]["agent_id"], "ag_test");
    assert_eq!(second["next_cursor"], Value::Null);
    assert!(second["seq"].as_i64().unwrap() > watermark);
    let (_, before_restart) = store.board_change_snapshot().unwrap();
    assert!(before_restart["ag_other"] > watermark);
    assert!(before_restart["ag_test"] <= watermark);
    drop(conn);
    drop(store);
    let reopened = AlfonsoCoreStore::open(&dev_descriptor(
        "flow-sink",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let (_, after_restart) = reopened.board_change_snapshot().unwrap();
    assert_eq!(
        after_restart, before_restart,
        "reopening does not mutate the boards"
    );
    let next = read_page(
        &reopened,
        json!({"stamp":board_stamp(),"changed_since_seq":watermark}),
    )
    .await
    .unwrap();
    assert_eq!(next["boards"].as_array().unwrap().len(), 1);
    assert_eq!(next["boards"][0]["agent_id"], "ag_other");
    let empty = read_page(
        &reopened,
        json!({"stamp":board_stamp(),"changed_since_seq":next["seq"]}),
    )
    .await
    .unwrap();
    assert_eq!(empty["boards"], json!([]));
    assert_eq!(empty["seq"], next["seq"]);
    // As after a restore of an older store: the caller's number is ahead.
    let ahead = read_page(
        &reopened,
        json!({"stamp":board_stamp(),"changed_since_seq":next["seq"].as_i64().unwrap() + 1}),
    )
    .await
    .unwrap();
    assert_eq!(ahead["boards"].as_array().unwrap().len(), 2);
    assert_eq!(ahead["seq"], next["seq"]);
    let full = read_page(&reopened, json!({"stamp":board_stamp()}))
        .await
        .unwrap();
    assert_eq!(full["boards"].as_array().unwrap().len(), 2);
    assert_eq!(full["seq"], next["seq"]);
}

#[tokio::test]
async fn board_page_change_cursor_preserves_authority_and_rejects_single_agent_and_negative_seq() {
    let (_dir, store, _conn, _holder) = board_fixture();
    for params in [
        json!({"stamp":board_stamp(),"agent":"ag_test","changed_since_seq":0}),
        json!({"stamp":board_stamp(),"changed_since_seq":-1}),
    ] {
        let request: BoardReadRequest = decode(params).unwrap();
        assert_eq!(request.validate().unwrap_err().code, "sink_item_invalid");
    }
    let audience = BoardAudience::Agents(["ag_test".into()].into_iter().collect());
    let reply = basal_authority::read_board(
        &store,
        json!({"stamp":board_stamp(),"agents":["ag_other"],"changed_since_seq":0}),
        Some(&audience),
        test_authority(),
        20,
    )
    .unwrap();
    assert_eq!(reply["boards"].as_array().unwrap().len(), 1);
    assert_eq!(reply["boards"][0]["agent_id"], "ag_test");
}
