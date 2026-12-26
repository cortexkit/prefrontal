use std::fs;

use prefrontal_core::rooms::{
    BoardLaneAttachment, BoardLaneBlock, BoardLaneElement, BoardLaneItem, BoardLaneItemState,
    BoardLaneRefState, BoardLaneWait,
};
use prefrontal_core_store::lane_item_id;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const FIXTURE: &str = "../prefrontal-core-module/tests/fixtures/board-wire-v3.json";
const FIXTURE_SHA256: &str = "752408d6df3068de5a8d6b9fdd3d3b5d730b90f9c8f42a03f442ae90f3b77a3a";
const EXTERNAL_WAIT_VECTOR: &str = "../../test-vectors/board-external-waits-v1/board-state.json";
const OWN_ITEM_CHAIN_FIXTURE: &str =
    "../prefrontal-core-module/tests/fixtures/board-wire-v3-own-item-chain.json";

#[test]
fn board_wire_v3_timer_wait_sample_decodes_and_matches_checksum() {
    let bytes = fs::read("../prefrontal-core-module/tests/fixtures/board-wire-v3-timer-waits.json")
        .unwrap();
    assert_eq!(
        fs::read_to_string(
            "../prefrontal-core-module/tests/fixtures/board-wire-v3-timer-waits.SHA256SUMS"
        )
        .unwrap(),
        format!(
            "{:x}  board-wire-v3-timer-waits.json\n",
            Sha256::digest(&bytes)
        )
    );
    let sample: Value = serde_json::from_slice(&bytes).unwrap();
    let lanes: Vec<BoardLaneElement> =
        serde_json::from_value(sample["laneBlocks"].clone()).unwrap();
    let [BoardLaneElement::Lane(far), BoardLaneElement::Lane(near)] = lanes.as_slice() else {
        panic!("expected two typed lanes")
    };
    assert_eq!(far.items.len(), 3);
    assert_eq!(far.items[0].eta_ms, Some(1_700_172_800_000));
    assert_eq!(far.items[1].eta_ms, Some(1_700_259_200_000));
    assert!(far.items[..2]
        .iter()
        .all(|item| item.eta_source == Some(prefrontal_core::rooms::BoardEtaSource::Wait)));
    assert_eq!(far.items[2].state, BoardLaneItemState::Done);
    assert_eq!(near.items[0].eta_ms, Some(1_700_003_600_000));
    assert_eq!(
        near.items[0].eta_source,
        Some(prefrontal_core::rooms::BoardEtaSource::Wait)
    );
    assert_eq!(
        near.items[1].eta_source,
        Some(prefrontal_core::rooms::BoardEtaSource::Manual)
    );
}

fn wait(
    on: &str,
    reference: &str,
    state: BoardLaneRefState,
    terminal_at: Option<i64>,
) -> BoardLaneWait {
    BoardLaneWait {
        root: None,
        via: None,
        declined_by: None,
        declined_at_ms: None,
        declined_reason: None,
        on: on.to_string(),
        r#ref: Some(reference.to_string()),
        since_ms: 1_700_000_000_000,
        ref_state: state,
        ref_end: None,
        target_item_state: None,
        target_item: None,
        ref_terminal_at_ms: terminal_at,
        resolution: None,
        resolution_note: None,
        last_idle_transition_ms: None,
        rotten: terminal_at.is_some_and(|at| at == 1_699_990_000_000),
        ref_unreadable: false,
        agent_id: (reference == "peer:agent_moss").then(|| "agent_moss".to_string()),
        display_name: (reference == "peer:agent_moss").then(|| "MOSS".to_string()),
        sender: (reference == "pm:pm_0123abcd").then(|| "MOSS".to_string()),
        excerpt: (reference == "pm:pm_0123abcd")
            .then(|| "The payload is pinned; consumer re-pin can proceed.".to_string()),
    }
}

fn item(text: &str, state: BoardLaneItemState, wait: Option<BoardLaneWait>) -> BoardLaneItem {
    BoardLaneItem {
        id: lane_item_id(text),
        eta_ms: None,
        eta_source: None,
        changed_at_ms: None,
        content_changed_at_ms: None,
        eta_pushback_count: None,
        follow_up: None,
        note_ref: None,
        text: text.to_string(),
        state,
        wait,
    }
}

fn minted_fixture() -> Value {
    let lanes = vec![
        BoardLaneElement::Lane(BoardLaneBlock {
            id: "ln_11111111".to_string(),
            title: "release".to_string(),
            status: "Shipping Board V3.".to_string(),
            updated_at_ms: 1_700_000_400_000,
            items: vec![
                item("queued follow-up", BoardLaneItemState::Pending, None),
                item("implement store", BoardLaneItemState::Active, None),
                item("pin schema", BoardLaneItemState::Done, None),
                item(
                    "read operator answer",
                    BoardLaneItemState::Blocked,
                    Some(wait(
                        "user",
                        "ask:ask_0123abcd",
                        BoardLaneRefState::Terminal,
                        Some(1_699_990_000_000),
                    )),
                ),
                item(
                    "seal fixture",
                    BoardLaneItemState::Blocked,
                    Some(wait(
                        "external",
                        "artifact:art_0123abcd",
                        BoardLaneRefState::Pending,
                        None,
                    )),
                ),
            ],
            attached: vec![BoardLaneAttachment {
                id: "wi_terminal".to_string(),
                kind: "work".to_string(),
                status: "done".to_string(),
                terminal: true,
                updated_at_ms: 1_700_000_300_000,
            }],
        }),
        BoardLaneElement::Lane(BoardLaneBlock {
            id: "ln_22222222".to_string(),
            title: "delegations".to_string(),
            status: "Waiting on module work.".to_string(),
            updated_at_ms: 1_700_000_300_000,
            items: vec![
                item(
                    "collect panel result",
                    BoardLaneItemState::Blocked,
                    Some(wait(
                        "external",
                        "consult:ct_0123abcd",
                        BoardLaneRefState::Terminal,
                        Some(1_700_000_200_000),
                    )),
                ),
                item(
                    "settle worker",
                    BoardLaneItemState::Blocked,
                    Some(wait(
                        "ci",
                        "work:wi_0123abcd",
                        BoardLaneRefState::Pending,
                        None,
                    )),
                ),
                item(
                    "receive peer delta",
                    BoardLaneItemState::Blocked,
                    Some(wait(
                        "agent_moss",
                        "peer:agent_moss",
                        BoardLaneRefState::Pending,
                        None,
                    )),
                ),
            ],
            attached: vec![BoardLaneAttachment {
                id: "ct_active".to_string(),
                kind: "consult".to_string(),
                status: "fanout".to_string(),
                terminal: false,
                updated_at_ms: 1_700_000_250_000,
            }],
        }),
        BoardLaneElement::Lane(BoardLaneBlock {
            id: "ln_33333333".to_string(),
            title: "wire edges".to_string(),
            status: "Showing pending and unknown distinctly.".to_string(),
            updated_at_ms: 1_700_000_200_000,
            items: vec![
                item(
                    "read peer message",
                    BoardLaneItemState::Blocked,
                    Some(wait(
                        "agent_moss",
                        "pm:pm_0123abcd",
                        BoardLaneRefState::Terminal,
                        Some(1_700_000_100_000),
                    )),
                ),
                item(
                    "resolve absent target",
                    BoardLaneItemState::Blocked,
                    Some(wait(
                        "external",
                        "work:wi_absent",
                        BoardLaneRefState::Unknown,
                        None,
                    )),
                ),
            ],
            attached: vec![],
        }),
        BoardLaneElement::Opaque(json!({
            "id": "ln_bad00000",
            "title": "opaque malformed lane",
            "items": []
        })),
    ];
    json!({
        "version": "3.0",
        "laneBlocks": lanes,
        "golden": {
            "rule": "reword-is-new",
            "before": { "text": "ship fixture", "id": lane_item_id("ship fixture") },
            "after": { "text": "ship the fixture", "id": lane_item_id("ship the fixture") }
        }
    })
}

#[test]
fn board_wire_v3_work_wait_end_kind_is_optional_and_round_trips() {
    let legacy = serde_json::to_value(wait(
        "worker",
        "work:wi_terminal",
        BoardLaneRefState::Terminal,
        Some(1_700_000_100_000),
    ))
    .unwrap();
    assert!(legacy.get("ref_end").is_none());
    let decoded: BoardLaneWait = serde_json::from_value(legacy.clone()).unwrap();
    assert_eq!(decoded.ref_end, None);
    for ref_end in ["settled", "delivered", "cancelled"] {
        let mut wire = legacy.clone();
        wire["ref_end"] = json!(ref_end);
        let decoded: BoardLaneWait = serde_json::from_value(wire.clone()).unwrap();
        assert!(decoded.ref_end.is_some());
        assert_eq!(serde_json::to_value(decoded).unwrap(), wire);
    }
}

#[test]
fn board_wire_v3_fixture_is_producer_minted_and_decodes_lanes_leniently() {
    let bytes = fs::read(FIXTURE).expect("board wire v3 fixture");
    let disk: Value = serde_json::from_slice(&bytes).expect("fixture json");
    assert_eq!(
        disk,
        minted_fixture(),
        "re-mint the fixture from this producer"
    );
    let lanes = disk["laneBlocks"].as_array().unwrap();
    assert_eq!(lanes.len(), 4);
    let decoded = lanes
        .iter()
        .cloned()
        .map(serde_json::from_value::<BoardLaneElement>)
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        decoded
            .iter()
            .filter(|lane| matches!(lane, BoardLaneElement::Lane(_)))
            .count(),
        3
    );
    assert!(matches!(decoded[3], BoardLaneElement::Opaque(_)));
}

#[test]
fn board_wire_v3_own_item_chain_sample_decodes_via_and_matches_checksum() {
    let bytes = fs::read(OWN_ITEM_CHAIN_FIXTURE).unwrap();
    let sums = fs::read_to_string(
        "../prefrontal-core-module/tests/fixtures/board-wire-v3-own-item-chain.SHA256SUMS",
    )
    .unwrap();
    assert_eq!(
        sums,
        format!(
            "{:x}  board-wire-v3-own-item-chain.json\n",
            Sha256::digest(&bytes)
        )
    );
    let sample: Value = serde_json::from_slice(&bytes).unwrap();
    let BoardLaneElement::Lane(lane) =
        serde_json::from_value(sample["laneBlocks"][0].clone()).unwrap()
    else {
        panic!("expected typed lane")
    };
    let wait = lane.items[0].wait.as_ref().unwrap();
    assert_eq!(wait.on, "Gardener");
    assert_eq!(wait.via.as_ref().unwrap().text, "Finish auth integration");
    assert_eq!(
        wait.via.as_ref().unwrap().item_id,
        lane_item_id("Finish auth integration")
    );
    assert_eq!(
        lane.items[0].eta_source,
        Some(prefrontal_core::rooms::BoardEtaSource::Wait)
    );
    assert_eq!(
        lane.items[2].eta_source,
        Some(prefrontal_core::rooms::BoardEtaSource::Manual)
    );
}

#[test]
fn board_wire_v3_fixture_digest_reads_the_minted_file() {
    let bytes = fs::read(FIXTURE).expect("board wire v3 fixture");
    assert_eq!(format!("{:x}", Sha256::digest(bytes)), FIXTURE_SHA256);
}

#[test]
fn board_external_wait_vector_decodes_as_a_pending_free_text_wait() {
    let bytes = fs::read(EXTERNAL_WAIT_VECTOR).expect("external wait board vector");
    let state: Value = serde_json::from_slice(&bytes).expect("vector JSON");
    let lane = serde_json::from_value::<BoardLaneElement>(state["laneBlocks"][0].clone())
        .expect("external wait lane");
    let BoardLaneElement::Lane(lane) = lane else {
        panic!("external wait lane decoded as opaque");
    };
    assert_eq!(lane.items.len(), 2);
    for (item, expected_ref, expected_on) in [
        (
            &lane.items[0],
            "external:GitHub issue cortexkit/aft#1, reply from robin-example",
            "robin-example",
        ),
        (
            &lane.items[1],
            "external:CI run 1000000001 on example/repo",
            "CI",
        ),
    ] {
        assert_eq!(item.eta_ms, Some(1_791_940_129_206));
        assert_eq!(
            item.eta_source,
            Some(prefrontal_core::rooms::BoardEtaSource::Manual)
        );
        let wait = item.wait.as_ref().expect("blocked sample wait");
        assert_eq!(wait.on, expected_on);
        assert_eq!(wait.r#ref.as_deref(), Some(expected_ref));
        assert_eq!(wait.ref_state, BoardLaneRefState::Pending);
        assert_eq!(wait.ref_terminal_at_ms, None);
    }
}

#[test]
#[ignore = "producer command: MINT_BOARD_WIRE_V3=1 cargo test -p prefrontal-runtime-tests --test it board_wire_v3::mint_board_wire_v3_fixture"]
fn mint_board_wire_v3_fixture() {
    assert_eq!(std::env::var("MINT_BOARD_WIRE_V3").as_deref(), Ok("1"));
    let bytes = serde_json::to_vec_pretty(&minted_fixture()).unwrap();
    fs::write(FIXTURE, [bytes, b"\n".to_vec()].concat()).unwrap();
}
