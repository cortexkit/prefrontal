use crate::render_examples;
use prefrontal_core_module::rooms_render;

use std::fs;
use std::path::Path;

use serde_json::{json, Value};
use subc_protocol::manifest::ManagementOperationKind;

#[test]
fn room_examples_render_byte_for_byte() {
    for example in render_examples::examples(
        "rooms",
        &[
            "deadline_present",
            "deadline_absent",
            "actionable_present",
            "actionable_empty",
            "auto_enter_taken",
            "auto_enter_suppressed",
            "starting_suppressed",
            "ack_chair_selected",
            "ack_member_selected",
            "ack_stale_suppressed",
            "ack_absent",
        ],
        &[],
    ) {
        let reply = rooms_render::dispatch(rooms_render::OP_TOOL_VIEW, &example.input)
            .unwrap_or_else(|error| panic!("{} failed to render: {error:?}", example.id));
        example.check_text(reply["rendered_text"].as_str().unwrap());
    }
}

#[test]
fn room_renderer_owns_its_wire_operations() {
    assert!(rooms_render::handles(rooms_render::OP_TOOL));
    assert!(rooms_render::handles(rooms_render::OP_TOOL_VIEW));
    assert!(rooms_render::handles(rooms_render::OP_WAIT_STEP));
    assert!(!rooms_render::handles("rooms.read"));
    let operations = rooms_render::operations();
    assert_eq!(operations.len(), 3);
    assert_eq!(operations[0].kind, ManagementOperationKind::Mutate);
    assert_eq!(operations[1].kind, ManagementOperationKind::Query);
    assert_eq!(operations[2].kind, ManagementOperationKind::Query);
}

#[test]
fn room_registration_and_host_wait_boundary_hold() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let dispatch = fs::read_to_string(root.join("crates/prefrontal-core-module/src/dispatch.rs"))
        .expect("dispatch.rs must be readable");
    assert!(dispatch.contains("rooms_render::handles(method)"));
    let manifest =
        fs::read_to_string(root.join("crates/prefrontal-core-module/src/dispatch/manifest.rs"))
            .expect("dispatch/manifest.rs must be readable");
    assert!(manifest.contains("ops.extend(rooms_render::operations())"));

    let manager =
        fs::read_to_string(root.join("crates/prefrontal-core-module/src/manager_runtime.rs"))
            .expect("manager_runtime.rs must be readable");
    for operation in [
        rooms_render::OP_TOOL,
        rooms_render::OP_TOOL_VIEW,
        rooms_render::OP_WAIT_STEP,
    ] {
        assert!(
            !manager.contains(operation),
            "room render operation {operation} must not enter ManagerRuntime::handles()"
        );
    }

    let module = fs::read_to_string(root.join("crates/prefrontal-ground/src/render/rooms/mod.rs"))
        .expect("room renderer must be readable");
    assert!(!module.contains("hasUserMessageSince"));
    assert!(!module.contains("AbortSignal"));
}

/// The served view states how far the cursor still sits behind head once the
/// offered acknowledgement lands. Every recorded example ends at the head, where
/// no distance is stated, so this moves the head of one past its events.
#[test]
fn served_view_states_distance_behind_head_after_the_offered_ack() {
    let mut input = render_examples::example("rooms", "actionable_present").input;
    let at_head =
        rooms_render::dispatch(rooms_render::OP_TOOL_VIEW, &input).expect("render at head");
    let at_head_text = at_head["rendered_text"].as_str().expect("rendered_text");
    assert!(
        at_head_text.contains("ack_through=6"),
        "the fixture offers an ack at the rendered head: {at_head_text}"
    );
    assert!(
        !at_head_text.contains("behind head by"),
        "an ack that reaches head states no distance: {at_head_text}"
    );

    input["view"]["snapshot"]["headSeq"] = json!(20);
    input["view"]["more_available"] = json!(true);
    input["view"]["posts_behind"] = json!(13);
    let behind =
        rooms_render::dispatch(rooms_render::OP_TOOL_VIEW, &input).expect("render behind head");
    let behind_text = behind["rendered_text"].as_str().expect("rendered_text");
    assert!(
        behind_text.contains("ack_through=6"),
        "the offered ack is still the rendered head: {behind_text}"
    );
    assert!(
        behind_text.contains("behind head by 13 posts after ack 6"),
        "the distance from the offered ack to head is stated: {behind_text}"
    );
}

/// A recorded view rewritten into an immediate read of posts `first..=last` by
/// the peer, with the reader (the chair) acknowledged through `first - 1`.
fn backlog_view(first: i64, last: i64, text: impl Fn(i64) -> String) -> Value {
    let mut input = render_examples::example("rooms", "actionable_present").input;
    let events = (first..=last)
        .map(|seq| {
            json!({
                "roomId": "rm_demo", "seq": seq, "kind": "post", "actionable": true,
                "author": {"kind": "member", "harness": "opencode", "sessionId": "peer"},
                "body": {"text": text(seq)}, "createdAt": 1000 + seq
            })
        })
        .collect::<Vec<_>>();
    let view = &mut input["view"];
    view["events"] = json!(events);
    view["immediate"] = json!(true);
    view["served_seq"] = json!(last);
    view["member"]["ackCursor"] = json!(first - 1);
    view["member"]["servedSeq"] = json!(last);
    view["snapshot"]["headSeq"] = json!(last);
    input
}

fn rendered(input: &Value) -> String {
    rooms_render::dispatch(rooms_render::OP_TOOL_VIEW, input).expect("render")["rendered_text"]
        .as_str()
        .expect("rendered_text")
        .to_string()
}

/// A leave the operator caused reads differently from one the member chose,
/// so a reader of the transcript can tell them apart.
#[test]
fn an_operator_removal_reads_apart_from_a_voluntary_leave() {
    let mut input = backlog_view(10, 10, |seq| format!("post {seq}"));
    let leave = |seq: i64, body: Value| {
        json!({
            "roomId": "rm_demo", "seq": seq, "kind": "leave", "actionable": true,
            "author": {"kind": "member", "harness": "opencode", "sessionId": "peer"},
            "body": body, "createdAt": 1000 + seq
        })
    };
    input["view"]["events"] = json!([
        leave(10, json!({})),
        leave(
            11,
            json!({"reason": prefrontal_core_store::REMOVED_BY_OPERATOR_REASON})
        ),
    ]);
    input["view"]["served_seq"] = json!(11);
    input["view"]["member"]["servedSeq"] = json!(11);
    input["view"]["snapshot"]["headSeq"] = json!(11);
    let text = rendered(&input);
    let line = |seq: i64| {
        text.lines()
            .find(|line| line.starts_with(&format!("[{seq}] ")))
            .unwrap_or_else(|| panic!("no line for {seq}:\n{text}"))
            .to_string()
    };
    assert!(line(10).ends_with("left"), "{text}");
    assert!(line(11).ends_with("was removed by the user"), "{text}");
}

fn long_text(seq: i64) -> String {
    format!("post {seq} {}", "lorem ipsum dolor sit amet ".repeat(20))
}

/// 83 unread posts: the newest 20 in full, the older addressed post as one
/// marked line, and the remaining 62 folded into a paging line.
#[test]
fn a_large_unread_backlog_is_bounded_and_summarizes_older_addressed_posts() {
    let mut input = backlog_view(656, 738, |seq| {
        if seq == 660 {
            format!("@Chair please look at this {}", long_text(seq))
        } else {
            long_text(seq)
        }
    });
    // The wait step decides addressing with the wake-path cadence rules and
    // hands the renderer the result.
    input["view"]["addressed_seqs"] = json!([660]);
    let text = rendered(&input);
    let full = text
        .lines()
        .filter(|line| line.starts_with('[') && line.contains("] post Peer: "))
        .collect::<Vec<_>>();
    let one_liners = text
        .lines()
        .filter(|line| line.starts_with('[') && line.contains("] Peer: "))
        .collect::<Vec<_>>();
    let summaries = text
        .lines()
        .filter(|line| line.contains("older unread post"))
        .collect::<Vec<_>>();
    assert_eq!(full.len(), 20, "only the newest twenty posts:\n{text}");
    assert!(full[0].starts_with("[719] "), "{text}");
    assert_eq!(one_liners.len(), 1, "{text}");
    assert!(one_liners[0].starts_with("[660] Peer: @Chair please look"));
    let summary = one_liners[0].split_once(": ").unwrap().1;
    let first_line = summary.strip_suffix(" [addresses you]").expect(&text);
    assert!(
        first_line.ends_with('…') && first_line.chars().count() == 81,
        "{text}"
    );
    assert_eq!(
        summaries,
        vec![
            "62 older unread posts (seq 656-718) not shown; room_wait(room_id=\"rm_demo\", since_seq=656) pages them."
        ],
        "{text}"
    );
    assert!(
        text.contains("ack_through=738"),
        "the ack still covers everything served: {text}"
    );
    assert!(!text.contains("[657]"), "{text}");
}

/// When every post addresses the reader, both windows stay bounded and the
/// folded range ends before the oldest one-line row, not before full text.
#[test]
fn older_addressed_rows_are_capped_and_the_fold_excludes_them() {
    let mut input = backlog_view(656, 855, |seq| {
        format!("@all first line {seq}\nprivate body {seq}")
    });
    input["view"]["addressed_seqs"] = json!((656..=855).collect::<Vec<_>>());
    let text = rendered(&input);
    let full = text
        .lines()
        .filter(|line| line.contains("] post Peer: "))
        .collect::<Vec<_>>();
    assert_eq!(full.len(), 20, "{text}");
    assert!(
        full[0].starts_with("[836] ") && full[19].starts_with("[855] "),
        "{text}"
    );
    let rows = text
        .lines()
        .filter(|line| line.contains("] Peer: "))
        .collect::<Vec<_>>();
    let expected = (816..=835)
        .map(|seq| format!("[{seq}] Peer: @all first line {seq} [addresses you]"))
        .collect::<Vec<_>>();
    assert_eq!(rows, expected, "{text}");
    for seq in 656..=835 {
        assert!(!text.contains(&format!("private body {seq}")), "{text}");
    }
    assert!(text.contains("160 older unread posts (seq 656-815) not shown; room_wait(room_id=\"rm_demo\", since_seq=656) pages them."), "{text}");
    assert!(text.contains("ack_through=855"), "{text}");
}

#[test]
fn an_unaddressed_backlog_folds_every_older_post() {
    let text = rendered(&backlog_view(656, 855, long_text));
    assert_eq!(
        text.lines()
            .filter(|line| line.contains("] post Peer: "))
            .count(),
        20,
        "{text}"
    );
    assert!(
        !text.contains("] Peer: ") && !text.contains("[addresses you]"),
        "{text}"
    );
    assert!(text.contains("180 older unread posts (seq 656-835) not shown; room_wait(room_id=\"rm_demo\", since_seq=656) pages them."), "{text}");
}

/// A paged read of an older range shows its posts in full and names where
/// the page continues.
#[test]
fn a_paged_read_serves_the_older_range_in_full() {
    let mut input = backlog_view(656, 675, long_text);
    input["view"]["page_from"] = json!(656);
    input["view"]["more_available"] = json!(true);
    input["view"]["snapshot"]["headSeq"] = json!(738);
    let text = rendered(&input);
    let full = text
        .lines()
        .filter(|line| line.contains("] post Peer: "))
        .count();
    assert_eq!(full, 20, "{text}");
    assert!(
        text.contains(&long_text(656)),
        "the oldest post is whole: {text}"
    );
    assert!(!text.contains("older unread post"), "{text}");
    assert!(
        text.contains("page continues: room_wait(room_id=\"rm_demo\", since_seq=676)"),
        "{text}"
    );
}

/// An immediate read of the unread tail marks earlier posts as already read,
/// and a caught-up reader gets one line instead of a transcript.
#[test]
fn immediate_reads_show_context_and_say_when_caught_up() {
    let mut input = backlog_view(10, 11, |seq| format!("new {seq}"));
    input["view"]["caught_up_after"] = json!(9);
    input["view"]["context_events"] = json!([{
        "roomId": "rm_demo", "seq": 9, "kind": "post", "actionable": true,
        "author": {"kind": "member", "harness": "opencode", "sessionId": "peer"},
        "body": {"text": "old 9"}, "createdAt": 1009
    }]);
    let text = rendered(&input);
    let context_at = text.find("context (already read").expect(&text);
    let old_at = text.find("[9] post Peer: old 9").expect(&text);
    let transcript_at = text.find("transcript:\n[10]").expect(&text);
    assert!(context_at < old_at && old_at < transcript_at, "{text}");

    let mut caught_up = backlog_view(12, 12, |_| String::new());
    caught_up["view"]["events"] = json!([]);
    caught_up["view"]["caught_up_after"] = json!(11);
    caught_up["view"]["context_events"] = input["view"]["context_events"].clone();
    let text = rendered(&caught_up);
    assert!(text.contains("\nno new posts since seq 11\n"), "{text}");
    assert!(
        !text.contains("transcript") && !text.contains("old 9"),
        "{text}"
    );
}

// Inviting agents to a room reports one plain line per invitee: whether they
// were seated and whether the invite notice reached them, never a JSON object.
#[test]
fn invitee_outcomes_and_refusals_read_as_one_line_per_invitee() {
    let text = rendered(&json!({
        "operation": "invite_refusal",
        "invitees": [
            { "ref": "ava@opus-4-8", "seated": { "seated": "seated" }, "notice": { "notice": "delivered" } },
            { "ref": "bo@gpt-5", "seated": { "seated": "already_member" }, "notice": { "notice": "queued" } },
            { "ref": "cy@sonnet-4-6", "seated": { "seated": "seated" }, "notice": { "notice": "refused", "refusal": { "code": "delivery_error", "deliveryCode": "timeout" } } },
            { "ref": "fusi@sonnet-4-6", "seated": { "seated": "refused", "refusal": { "code": "delivery_error", "deliveryCode": "offline" } }, "notice": { "notice": "skipped" } },
            { "ref": "dee", "seated": { "seated": "refused", "refusal": { "code": "name_unknown", "message": "no live agent named dee" } }, "notice": { "notice": "skipped" } }
        ]
    }));
    assert_eq!(
        text,
        [
            "ava@opus-4-8: seated, notice delivered",
            "bo@gpt-5: already a member, notice queued",
            "cy@sonnet-4-6: seated, notice not delivered (delivery_error: timeout)",
            "fusi@sonnet-4-6: not seated (delivery_error: offline)",
            "dee: not seated (name_unknown: no live agent named dee)",
        ]
        .join("\n")
    );
    assert!(!text.contains("{\""), "invitee lines hold JSON: {text}");
}
