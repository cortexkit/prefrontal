use super::*;

const ASKED_AT: i64 = 1000;
const NOW: i64 = ASKED_AT + 10 * 86_400_000;

fn record_open_ask(store: &AlfonsoCoreStore) {
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
         VALUES('ask_due','user','reader-owner','Which release window?',?1)",
        [ASKED_AT],
    )
        })
        .unwrap();
}

#[test]
fn board_open_user_ask_has_no_due_with_or_without_a_manual_eta() {
    let (_dir, store, owner) = fixture();
    record_open_ask(&store);
    let plain = json!({"id":"plain","text":"Wait","state":"blocked","wait":{"on":"user","ref":"ask:ask_due"}});
    let mut dated = plain.clone();
    dated["id"] = json!("dated");
    dated["eta_ms"] = json!(2000);
    post_own_wait_items(&store, &owner, vec![plain.clone(), dated.clone()], ASKED_AT);

    let assert_due = |expected: [Option<i64>; 2]| {
        let board = store.board_agent_show(&owner, NOW).unwrap();
        let BoardLaneElement::Lane(lane) = &board.lane_blocks[0] else {
            panic!("expected a lane");
        };
        assert_eq!(lane.items.len(), 2);
        store
            .with_read(|conn| {
                for ((item, raw), eta) in lane.items.iter().zip([&plain, &dated]).zip(expected) {
                    assert_eq!(item.eta_ms, eta, "{}", item.id);
                    assert_eq!(item.eta_source, eta.map(|_| BoardEtaSource::Manual));
                    assert_eq!(
                        item.wait.as_ref().unwrap().r#ref.as_deref(),
                        Some("ask:ask_due")
                    );
                    assert_eq!(
                        board_item_eta(conn, raw, false, &mut BoardItemResolver::default())?,
                        eta.map(|eta| (eta, BoardEtaSource::Manual)),
                    );
                }
                Ok(())
            })
            .unwrap();
    };

    assert_due([None, None]);
    store
        .with_board_write_for_test(|conn| {
            conn.execute("DELETE FROM ask_requests WHERE request_id='ask_due'", [])
        })
        .unwrap();
    assert_due([None, Some(2000)]);
}

#[test]
fn board_eta_note_explains_why_an_open_user_ask_hides_a_valid_eta() {
    let (_dir, store, owner) = fixture();
    record_open_ask(&store);
    let outcome = store.board_owner_update(&owner, &BoardUpdateInput {
        now: Some(ASKED_AT),
        ops: vec![json!({"op":"lane","lane":{"title":"Release","status":"waiting","items":[
            {"text":"Wait for release window","state":"blocked","wait":{"ref":"ask:ask_due"},"eta_ms":2000}
        ]}})],
    }).unwrap();
    assert_eq!(outcome.refused_count, 0, "{outcome:?}");
    assert_eq!(outcome.results[0]["result"]["note"], concat!(
        "The board takes this item's date from its wait, not from the eta you sent. ",
        "An open question to the user has no date. Any other ask is due when its reminder goes out, ",
        "work or a consult when the stall monitor would flag it, and an item when the item it waits on is due. ",
        "Your eta is kept, and it counts again when the wait no longer sets the date."
    ));
    let lane = outcome.results[0]["result"]["blockId"].as_str().unwrap();
    store
        .with_read(|conn| {
            let items = records::list_live_items(conn, "reader-agent", lane)?;
            assert_eq!(items[0].eta_ms, Some(2000));
            Ok(())
        })
        .unwrap();
    assert_eq!(due_item(&store, &owner).eta_ms, None);
}
