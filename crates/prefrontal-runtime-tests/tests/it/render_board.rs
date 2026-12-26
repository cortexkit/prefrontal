use crate::render_examples;
use prefrontal_core_module::board_render;

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{json, Value};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[test]
fn board_examples_render_byte_for_byte() {
    for example in render_examples::examples(
        "board",
        &[
            "empty_lane",
            "populated_lane",
            "lane_not_found",
            "opaque_lane",
            "digest",
            "summary_truncation",
            "age_minutes",
            "age_hours",
            "age_days",
            "glyph_done",
            "glyph_active",
            "glyph_pending",
            "glyph_blocked",
            "terminal_answered",
            "terminal_settled",
            "terminal_done",
            "update_refusal",
            "update_all_refused",
            "update_staleness",
        ],
        &[],
    ) {
        let reply = board_render::dispatch(board_render::OP_RENDER, &example.input)
            .unwrap_or_else(|error| panic!("{} failed to render: {error:?}", example.id));
        example.check_text(reply["rendered_text"].as_str().unwrap());
    }
}

#[test]
fn board_wire_v3_fixture_still_matches_its_golden_through_the_module() {
    let root = repo_root();
    let fixture: Value = serde_json::from_slice(
        &fs::read(root.join("crates/prefrontal-core-module/tests/fixtures/board-wire-v3.json"))
            .expect("board wire fixture must be readable"),
    )
    .expect("board wire fixture must be JSON");
    let input = serde_json::json!({
        "args": { "verb": "show" },
        "reply": {
            "state": {
                "roomId": "rm_fixture",
                "sessionId": "ses_fixture",
                "vocabulary": "board-wire-v1",
                "servedSeq": 0,
                "lanes": ["asks", "status", "artifacts", "work"],
                "laneBlocks": fixture["laneBlocks"].clone(),
                "blocks": [],
                "health": {
                    "kind": "health",
                    "props": {
                        "rung2Counters": { "turnFinalQuestionsWithoutAsk": 0 },
                        "rung3Counters": { "nudges": 0, "staleChipShown": false }
                    }
                }
            }
        },
        "now_ms": 1_700_000_600_000_i64
    });
    let reply = board_render::dispatch(board_render::OP_RENDER, &input)
        .expect("module must render the board wire fixture");
    let actual = format!("{}\n", reply["rendered_text"].as_str().unwrap());
    let expected = fs::read_to_string(
        root.join("crates/prefrontal-core-module/tests/fixtures/board-show-v3.txt"),
    )
    .expect("board show golden must be readable");
    assert_eq!(actual, expected);
}

#[test]
fn board_wire_v3_own_item_chain_renders_real_blocker_and_via() {
    let sample: Value = serde_json::from_slice(
        &fs::read(repo_root().join(
            "crates/prefrontal-core-module/tests/fixtures/board-wire-v3-own-item-chain.json",
        ))
        .unwrap(),
    )
    .unwrap();
    let reply = board_render::dispatch(
        board_render::OP_RENDER,
        &json!({
            "args":{"verb":"show"},
            "reply":{"state":{"laneBlocks":sample["laneBlocks"],"blocks":[]}},
            "now_ms":1_700_000_000_000_i64
        }),
    )
    .unwrap();
    let rendered = reply["rendered_text"].as_str().unwrap();
    let line = rendered
        .lines()
        .find(|line| line.contains("Ship auth"))
        .unwrap();
    assert!(
        line.contains("wait: Gardener peer:agent_chain_peer"),
        "{line}"
    );
    assert!(
        line.ends_with(" · through your item \"Finish auth integration\""),
        "{line}"
    );
    assert_eq!(rendered.matches("through your item \"").count(), 2);
}

fn terminal_work_wait_suffix(ref_end: Option<&str>, terminal_at_ms: Option<i64>) -> String {
    let mut wait = json!({
        "on":"worker", "ref":"work:wi_render", "since_ms":0, "ref_state":"terminal"
    });
    if let Some(ref_end) = ref_end {
        wait["ref_end"] = json!(ref_end);
    }
    if let Some(terminal_at_ms) = terminal_at_ms {
        wait["ref_terminal_at_ms"] = json!(terminal_at_ms);
    }
    let reply = board_render::dispatch(
        board_render::OP_RENDER,
        &json!({
            "args":{"verb":"show"},
            "reply":{"state":{"laneBlocks":[{
                "id":"lane", "title":"Shipping", "status":"Waiting", "updated_at_ms":0,
                "items":[{"text":"Ship", "state":"blocked", "wait":wait}]
            }],"blocks":[]}},
            "now_ms":120_000
        }),
    )
    .unwrap();
    reply["rendered_text"]
        .as_str()
        .unwrap()
        .lines()
        .find(|line| line.contains("work:wi_render"))
        .unwrap()
        .to_owned()
}

#[test]
fn terminal_work_wait_renders_settled() {
    assert!(terminal_work_wait_suffix(Some("settled"), Some(60_000)).ends_with("(SETTLED 1m ago)"));
    assert!(terminal_work_wait_suffix(Some("settled"), None).ends_with("(SETTLED)"));
}

#[test]
fn terminal_work_wait_renders_delivered() {
    assert!(
        terminal_work_wait_suffix(Some("delivered"), Some(60_000)).ends_with("(DELIVERED 1m ago)")
    );
    assert!(terminal_work_wait_suffix(Some("delivered"), None).ends_with("(DELIVERED)"));
}

#[test]
fn terminal_work_wait_renders_cancelled() {
    assert!(
        terminal_work_wait_suffix(Some("cancelled"), Some(60_000)).ends_with("(CANCELLED 1m ago)")
    );
    assert!(terminal_work_wait_suffix(Some("cancelled"), None).ends_with("(CANCELLED)"));
}

#[test]
fn terminal_work_wait_without_end_kind_renders_ended() {
    assert!(terminal_work_wait_suffix(None, Some(60_000)).ends_with("(ENDED 1m ago)"));
    assert!(terminal_work_wait_suffix(None, None).ends_with("(ENDED)"));
}

#[test]
fn board_render_dispatcher_owns_exactly_its_wire_operation() {
    assert!(board_render::handles(board_render::OP_RENDER));
    assert!(!board_render::handles("board.state"));
    assert!(!board_render::handles("manager.board_render"));
    let operations = board_render::operations();
    assert_eq!(operations.len(), 1);
    assert_eq!(operations[0].name, board_render::OP_RENDER);
}

fn empty_health() -> Value {
    json!({
        "kind": "health",
        "props": {
            "rung2Counters": { "turnFinalQuestionsWithoutAsk": 0 },
            "rung3Counters": { "nudges": 0, "staleChipShown": false }
        }
    })
}

fn render_digest(state: Value, now_ms: i64) -> String {
    let reply = board_render::dispatch(
        board_render::OP_RENDER,
        &json!({
            "args": { "verb": "show", "digest": true },
            "reply": { "state": state },
            "now_ms": now_ms
        }),
    )
    .expect("digest render must succeed");
    reply["rendered_text"]
        .as_str()
        .expect("board.render reply must contain rendered_text")
        .to_string()
}

fn two_agent_lane_state() -> Value {
    json!({
        "roomId": "rm_digest",
        "sessionId": "ses_digest",
        "vocabulary": "board-wire-v1",
        "servedSeq": 9,
        "lanes": ["asks", "status", "artifacts", "work"],
        "laneBlocks": [
            {
                "id": "ln_alpha",
                "title": "alpha",
                "status": "running",
                "updated_at_ms": 4_102_444_800_000_i64,
                "items": [{
                    "id": "it_done",
                    "text": "landed parser",
                    "state": "done"
                }]
            },
            {
                "id": "ln_beta",
                "title": "beta",
                "status": "waiting on CI",
                "updated_at_ms": 4_102_444_800_000_i64,
                "items": [
                    {
                        "id": "it_open",
                        "text": "keep building",
                        "state": "active"
                    },
                    {
                        "id": "it_blocked",
                        "text": "pipeline green",
                        "state": "blocked",
                        "wait": {
                            "on": "ci",
                            "ref": "work:wi_9",
                            "since_ms": 4_102_444_440_000_i64,
                            "ref_state": "pending"
                        }
                    }
                ]
            }
        ],
        "blocks": [{
            "blockId": "status.main",
            "lane": "status",
            "kind": "status",
            "rev": 1,
            "props": { "text": "Building." },
            "digest": { "title": "Building" }
        }],
        "health": empty_health(),
        "servedBlocks": 1,
        "totalBlocks": 1
    })
}

#[test]
fn digest_includes_agent_lanes_waits_and_full_block_count() {
    let rendered = render_digest(two_agent_lane_state(), 4_102_444_800_000);
    assert!(
        rendered.contains("ln_alpha alpha · running · items: 1/1"),
        "alpha lane missing from digest: {rendered}"
    );
    assert!(
        rendered.contains("ln_beta beta · waiting on CI · items: 0/2 · 1 blocked: ci work:wi_9"),
        "beta lane or wait on/ref missing from digest: {rendered}"
    );
    assert!(
        rendered.contains("3 live blocks (served 3 of 3)"),
        "count must include both projection blocks and agent lanes: {rendered}"
    );
    // One line per lane: no item text, so the digest stays small on long boards.
    for text in ["landed parser", "keep building", "pipeline green"] {
        assert!(
            !rendered.contains(text),
            "digest must not list items: {rendered}"
        );
    }
}

#[test]
fn show_and_digest_annotate_eta_from_the_second_pushback() {
    let now = 4_102_444_800_000_i64;
    let mut state = two_agent_lane_state();
    let render = |state: &Value, args: Value| {
        board_render::dispatch(
            board_render::OP_RENDER,
            &json!({"args": args, "reply": {"state": state}, "now_ms": now}),
        )
        .unwrap()["rendered_text"]
            .as_str()
            .unwrap()
            .to_string()
    };
    for count in 0..=2 {
        let item = &mut state["laneBlocks"][1]["items"][0];
        item["eta_ms"] = json!(now + 3_600_000);
        item["eta_pushback_count"] = json!(count);
        let board = render(&state, json!({"verb": "show"}));
        let lane = render(&state, json!({"verb": "show", "lane": "beta"}));
        let digest = render_digest(state.clone(), now);
        if count == 2 {
            for shown in [board, lane] {
                assert!(
                    shown.contains("eta 2100-01-01T01:00Z (in 1h) · date pushed back 2 times"),
                    "{shown}"
                );
            }
            assert!(
                digest.contains("[it_open] eta 2100-01-01T01:00Z · date pushed back 2 times"),
                "{digest}"
            );
        } else {
            for shown in [board, lane, digest] {
                assert!(!shown.contains("pushed back"), "{shown}");
            }
        }
    }
}

#[test]
fn whole_board_show_folds_done_items_and_lane_show_lists_them() {
    let now = 4_102_444_800_000_i64;
    let mut state = two_agent_lane_state();
    state["laneBlocks"][0]["items"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "id": "it_follow_up",
            "text": "check parser logs",
            "state": "active",
            "follow_up": "send parser notes"
        }));
    state["laneBlocks"][1]["items"][0]["eta_ms"] = json!(now - 3 * 3_600_000);
    let render = |args: Value| {
        board_render::dispatch(
            board_render::OP_RENDER,
            &json!({"args": args, "reply": {"state": state.clone()}, "now_ms": now}),
        )
        .unwrap()["rendered_text"]
            .as_str()
            .unwrap()
            .to_string()
    };
    let board = render(json!({"verb": "show"}));
    assert!(!board.contains("landed parser"), "{board}");
    assert!(board.contains("  ✓ 1 done\n"), "{board}");
    assert!(
        board.contains(
            "board(show, lane=\"<lane id>\") lists a lane's done items and follow-ups.\nSTATUS:"
        ),
        "{board}"
    );
    assert_eq!(board.matches("board(show, lane=").count(), 1, "{board}");
    assert!(!board.contains("  attached: -"), "{board}");
    assert!(
        board.contains("check parser logs [it_follow_up]"),
        "{board}"
    );
    assert!(!board.contains("follow_up:"), "{board}");
    assert!(!board.contains("send parser notes"), "{board}");
    assert!(
        board.contains("keep building [it_open] · eta 2099-12-31T21:00Z (overdue 3h)"),
        "{board}"
    );
    let lane = render(json!({"verb": "show", "lane": "alpha"}));
    assert!(lane.contains("✓ landed parser [it_done]"), "{lane}");
    assert!(
        lane.contains("check parser logs [it_follow_up] · follow_up: send parser notes"),
        "{lane}"
    );
    assert!(!lane.contains("  attached: -"), "{lane}");
    assert!(render_digest(state, now).contains("1 overdue"));
}

fn render_update(ops: Value, update: Value) -> String {
    board_render::dispatch(
        board_render::OP_RENDER,
        &json!({
            "args": { "verb": "update", "ops": ops },
            "reply": { "update": update },
            "now_ms": 4_102_444_800_000_i64
        }),
    )
    .expect("update render must succeed")["rendered_text"]
        .as_str()
        .expect("board.render reply must contain rendered_text")
        .to_string()
}

#[test]
fn board_declined_peer_wait_renders_peer_and_reason() {
    let state = json!({"lanes":[],"blocks":[],"laneBlocks":[{
        "id":"ln_waiting","title":"Waiting","status":"blocked","updated_at_ms":2_000,
        "items":[{"id":"0123abcd","text":"ship","state":"blocked","wait":{
            "ref":"peer:agent_mc","since_ms":1_000,"ref_state":"terminal",
            "ref_terminal_at_ms":2_000,"display_name":"MC","agent_id":"agent_mc",
            "declined_by":"agent_mc","declined_at_ms":2_000,"declined_reason":"I cannot take this on"
        }}]
    }]});
    let rendered = board_render::dispatch(
        board_render::OP_RENDER,
        &json!({"args":{"verb":"show"},"reply":{"state":state},"now_ms":3_000}),
    )
    .unwrap();
    let text = rendered["rendered_text"].as_str().unwrap();
    assert!(
        text.contains("MC declined: I cannot take this on"),
        "{text}"
    );
}

// An agent calls board update almost every turn; the reply says what each op
// did in one line, with none of the store's seq/rev/superseded bookkeeping.
#[test]
fn update_reply_is_one_readable_line_per_op() {
    let rendered = render_update(
        json!([
            { "op": "post", "lane": "status", "blockId": "status.main", "kind": "status", "props": { "text": "Working" } },
            { "op": "lane", "lane": { "title": "restart window", "status": "running", "items": [] } },
            { "op": "item", "lane": "restart window", "item": "x", "state": "done" },
            { "op": "retire_lane", "title": "old" }
        ]),
        json!({
            "results": [
                { "index": 0, "op": "post", "result": { "seq": 3, "rev": 1, "blockId": "status.main", "superseded": false } },
                { "index": 1, "op": "lane", "result": { "seq": 4, "rev": 1, "blockId": "ln_35bf0011", "superseded": false } },
                { "index": 2, "op": "item", "refused": { "code": "validation", "message": "item.text is 140 characters; the cap is 120" } },
                { "index": 3, "op": "retire_lane", "result": { "seq": 5, "rev": 2, "blockId": "ln_old", "superseded": false } }
            ],
            "refused_count": 1
        }),
    );
    assert_eq!(
        rendered,
        [
            "ok: post status.main",
            "ok: lane \"restart window\" (ln_35bf0011)",
            "op 2 refused: item \"x\" in lane \"restart window\" set to done (item.text 140 chars, cap 120)",
            "ok: retire_lane ln_old",
        ]
        .join("\n")
    );
    assert!(
        !rendered.contains("{\""),
        "update reply holds JSON: {rendered}"
    );
    for plumbing in ["seq", "rev ", "superseded"] {
        assert!(
            !rendered.contains(plumbing),
            "update reply names {plumbing}: {rendered}"
        );
    }
}

#[test]
fn update_reply_acknowledges_each_item_without_listing_the_lane() {
    let ops = (1..=7)
        .map(|index| {
            json!({
                "op": "item",
                "lane": "ln_release",
                "item": format!("Task {index}"),
                "state": "done"
            })
        })
        .collect::<Vec<_>>();
    let results = (1..=7)
        .map(|index| {
            let items = (1..=7)
                .map(|item_index| {
                    json!({
                        "id": format!("item-{item_index}"),
                        "text": format!("Task {item_index}")
                    })
                })
                .collect::<Vec<_>>();
            json!({
                "index": index - 1,
                "op": "item",
                "result": { "blockId": "ln_release", "items": items }
            })
        })
        .collect::<Vec<_>>();

    let rendered = render_update(json!(ops), json!({ "results": results }));
    let lines = rendered.lines().collect::<Vec<_>>();
    // An item op names an item the caller already knows, so only the acks come back.
    assert_eq!(lines.len(), 7, "item ops listed a lane: {rendered}");
    for index in 1..=7 {
        assert_eq!(
            lines[index - 1],
            format!("ok: item item-{index} in lane ln_release set to done")
        );
    }
}

#[test]
fn update_reply_lists_each_touched_lane_once_in_first_touch_order() {
    let rendered = render_update(
        json!([
            { "op": "lane", "lane": { "id": "ln_first", "title": "First", "status": "", "items": [] } },
            { "op": "lane", "lane": { "id": "ln_second", "title": "Second", "status": "", "items": [] } },
            { "op": "lane", "lane": { "id": "ln_first", "title": "First", "status": "", "items": [] } }
        ]),
        json!({
            "results": [
                { "index": 0, "op": "lane", "result": { "blockId": "ln_first", "items": [
                    { "id": "first", "text": "First task" },
                    { "id": "another", "text": "Another task" }
                ] } },
                { "index": 1, "op": "lane", "result": { "blockId": "ln_second", "items": [
                    { "id": "second", "text": "Second task" }
                ] } },
                { "index": 2, "op": "lane", "result": { "blockId": "ln_first", "items": [
                    { "id": "first", "text": "First task" },
                    { "id": "another", "text": "Another task" }
                ] } }
            ]
        }),
    );
    let lines = rendered.lines().collect::<Vec<_>>();
    assert_eq!(
        lines
            .iter()
            .filter(|line| **line == "lane ln_first items:")
            .count(),
        1,
        "first lane was repeated: {rendered}"
    );
    assert_eq!(
        lines
            .iter()
            .filter(|line| **line == "lane ln_second items:")
            .count(),
        1,
        "second lane was repeated: {rendered}"
    );
    assert!(
        lines
            .iter()
            .position(|line| *line == "lane ln_first items:")
            < lines
                .iter()
                .position(|line| *line == "lane ln_second items:"),
        "lanes were not listed in first-touch order: {rendered}"
    );
    assert_eq!(rendered.matches("[first]").count(), 1);
    assert_eq!(rendered.matches("[another]").count(), 1);
    assert_eq!(rendered.matches("[second]").count(), 1);
}

#[test]
fn update_reply_lists_replaced_lane_items_once() {
    let rendered = render_update(
        json!([{ "op": "lane", "lane": { "title": "Release", "items": [] } }]),
        json!({
            "results": [{
                "index": 0,
                "op": "lane",
                "result": {
                    "blockId": "ln_release",
                    "items": [{ "id": "ship-it", "text": "Ship it" }]
                }
            }]
        }),
    );
    assert_eq!(
        rendered,
        "ok: lane \"Release\" (ln_release)\nlane ln_release items:\n  Ship it [ship-it]"
    );
    assert_eq!(rendered.matches("[ship-it]").count(), 1);
}

#[test]
fn update_reply_keeps_unrecognised_refusal_messages_and_the_all_refused_header() {
    let rendered = render_update(
        json!([{ "op": "lane", "lane": { "title": "a", "status": "b", "items": [] } }]),
        json!({
            "results": [
                { "index": 0, "op": "lane", "refused": { "code": "validation", "message": "too many live lanes (20)" } }
            ],
            "refused_count": 1
        }),
    );
    assert_eq!(
        rendered,
        "no ops applied\nop 0 refused: lane \"a\" (too many live lanes (20))"
    );
}

// board(show, ops=[{op:"detail"}]) reads as a block of lines, not a JSON tree.
#[test]
fn show_detail_renders_blocks_as_readable_lines() {
    let now = 4_102_444_800_000_i64;
    let reply = board_render::dispatch(
        board_render::OP_RENDER,
        &json!({
            "args": { "verb": "show", "ops": [{ "op": "detail", "blockId": "status.main" }] },
            "reply": { "detail": {
                "blocks": [{
                    "blockId": "status.main",
                    "lane": "status",
                    "kind": "status",
                    "rev": 2,
                    "props": {
                        "state": "active",
                        "text": "Investigating issue",
                        "waits": [{ "label": "operator answer", "on": "user" }]
                    },
                    "updated_at_ms": now - 5 * 60_000,
                    "digest": { "title": "Investigating issue", "badge": "active" },
                    "lastSeq": 7,
                    "retired": false,
                    "revisionLineage": [
                        { "seq": 3, "rev": 1, "retired": false, "supersedes": null },
                        { "seq": 7, "rev": 2, "retired": false, "supersedes": 3 }
                    ]
                }],
                "missing": ["artifact:gone"]
            } },
            "now_ms": now
        }),
    )
    .expect("detail render must succeed");
    let rendered = reply["rendered_text"].as_str().unwrap();
    assert_eq!(
        rendered,
        [
            "block status.main · kind status · lane status · rev 2",
            "  updated: 5m ago",
            "  digest: Investigating issue · active",
            "  props:",
            "    state: active",
            "    text: Investigating issue",
            "    waits:",
            "      - label: operator answer",
            "        on: user",
            "  history: rev 1-2 (2 revisions)",
            "no live block: artifact:gone",
        ]
        .join("\n")
    );
    assert!(!rendered.contains("{\""), "detail holds JSON: {rendered}");
}

// A block edited hundreds of times must not list every revision: consecutive
// numbers fold into one range, and gaps fold into merged runs.
#[test]
fn show_detail_history_folds_revisions_into_ranges() {
    let now = 4_102_444_800_000_i64;
    let lineage = |revs: &[i64]| {
        revs.iter()
            .map(|rev| json!({ "seq": rev, "rev": rev, "retired": false, "supersedes": null }))
            .collect::<Vec<_>>()
    };
    let consecutive: Vec<Value> = (1..=168)
        .map(|rev| json!({ "seq": rev, "rev": rev, "retired": false, "supersedes": null }))
        .collect();
    let reply = board_render::dispatch(
        board_render::OP_RENDER,
        &json!({
            "args": { "verb": "show", "ops": [{ "op": "detail", "blockId": "ln_long" }] },
            "reply": { "detail": {
                "blocks": [
                    {
                        "blockId": "ln_long",
                        "lane": "lanes",
                        "kind": "lane",
                        "rev": 168,
                        "props": {},
                        "lastSeq": 168,
                        "retired": false,
                        "revisionLineage": consecutive
                    },
                    {
                        "blockId": "ln_gappy",
                        "lane": "lanes",
                        "kind": "lane",
                        "rev": 10,
                        "props": {},
                        "lastSeq": 10,
                        "retired": false,
                        "revisionLineage": lineage(&[1, 2, 3, 5, 8, 9, 10])
                    },
                    {
                        "blockId": "ln_mixed",
                        "lane": "lanes",
                        "kind": "lane",
                        "rev": 7,
                        "props": {},
                        "lastSeq": 7,
                        "retired": false,
                        "revisionLineage": [
                            { "seq": 1, "rev": 1, "retired": false, "supersedes": null },
                            { "seq": 2, "rev": 2, "retired": false, "supersedes": 1 },
                            { "seq": 3, "rev": 3, "retired": false, "supersedes": 2 },
                            { "seq": 5, "rev": 5, "retired": false, "supersedes": 3 },
                            { "seq": 6, "retired": false, "supersedes": 5 },
                            { "seq": 7, "rev": 7, "retired": true, "supersedes": 5 }
                        ]
                    },
                    {
                        "blockId": "ln_single",
                        "lane": "lanes",
                        "kind": "lane",
                        "rev": 5,
                        "props": {},
                        "lastSeq": 5,
                        "retired": false,
                        "revisionLineage": [
                            { "seq": 5, "rev": 5, "retired": false, "supersedes": null }
                        ]
                    }
                ],
                "missing": []
            } },
            "now_ms": now
        }),
    )
    .expect("detail render must succeed");
    let rendered = reply["rendered_text"].as_str().unwrap();
    for expected in [
        "  history: rev 1-168 (168 revisions)",
        "  history: rev 1-3, 5, 8-10 (7 revisions)",
        "  history: rev 1-3, 5, post, rev 7 (retired) (6 revisions)",
        "  history: rev 5 (1 revision)",
    ] {
        assert!(
            rendered.lines().any(|line| line == expected),
            "missing {expected:?} in:\n{rendered}"
        );
    }
    assert!(
        !rendered.contains("rev 1, rev 2"),
        "history lists revisions: {rendered}"
    );
}

#[test]
fn digest_is_readable_lines_without_json() {
    let rendered = render_digest(two_agent_lane_state(), 4_102_444_800_000);
    assert!(!rendered.contains("{\""), "digest holds JSON: {rendered}");
    assert!(
        !rendered.contains("servedSeq"),
        "digest names wire fields: {rendered}"
    );
    assert!(
        rendered.starts_with("status: status.main status rev 1: Building.\n"),
        "projection blocks lead, one line each with their lane: {rendered}"
    );
}
