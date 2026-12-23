use super::{operator_room_call, CoreHandler, RouteContext};
use serde_json::{json, Value};

pub(super) fn receipt_event<'a>(read: &'a Value, receipt: &Value) -> &'a Value {
    read["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["eventId"] == receipt["eventId"])
        .unwrap_or_else(|| panic!("receipt event not found: {receipt}"))
}

pub(super) fn read_operator_receipt(
    handler: &CoreHandler,
    route: &RouteContext,
    receipt: &Value,
    kind: &str,
) -> Value {
    let id = receipt["eventId"].as_str().expect("receipt event ID");
    let room = receipt["roomId"].as_str().expect("receipt room ID");
    assert!(!id.is_empty());
    assert_eq!(
        *receipt,
        json!({"roomId":room,"eventId":id,"state":"committed"})
    );
    let read = operator_room_call(
        handler,
        route,
        "rooms.read_for_user",
        json!({"roomId":room,"sinceSeq":0}),
    )
    .unwrap();
    assert_eq!(receipt_event(&read, receipt)["kind"], kind);
    read
}
