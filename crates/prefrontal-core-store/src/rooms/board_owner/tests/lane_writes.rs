use super::*;
use records::{Item, ItemAspect, Lane, LaneAspect};

fn op(store: &AlfonsoCoreStore, caller: &RoomIdentity, now: i64, request: Value) -> Value {
    store
        .board_owner_update(
            caller,
            &BoardUpdateInput {
                ops: vec![request],
                now: Some(now),
            },
        )
        .unwrap()
        .results
        .remove(0)
}

fn applied(response: Value) -> Value {
    assert!(response.get("result").is_some(), "{response}");
    response["result"].clone()
}

fn replace(store: &AlfonsoCoreStore, caller: &RoomIdentity, now: i64, lane: Value) -> Value {
    applied(op(store, caller, now, json!({"op":"lane", "lane":lane})))
}

fn lane_id(result: &Value) -> &str {
    result["blockId"].as_str().unwrap()
}
fn item_id(result: &Value, index: usize) -> &str {
    result["items"][index]["id"].as_str().unwrap()
}

fn items(store: &AlfonsoCoreStore, agent: &str, lane: &str) -> Vec<Item> {
    store
        .with_read(|c| records::list_live_items(c, agent, lane))
        .unwrap()
}

fn lane(store: &AlfonsoCoreStore, agent: &str, id: &str) -> Lane {
    store
        .with_read(|c| records::get_lane(c, agent, id))
        .unwrap()
        .unwrap()
}

fn op_changes(store: &AlfonsoCoreStore, agent: &str, seq: i64) -> Vec<Change> {
    store
        .with_read(|c| records::read_changes(c, agent))
        .unwrap()
        .into_iter()
        .filter(|entry| entry.seq == seq)
        .map(|entry| entry.change)
        .collect()
}

#[test]
fn native_lane_claims_explicit_ids_before_same_text_and_ignores_cross_lane_and_repeated_ids() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let first = replace(
        &store,
        &head,
        1_000,
        json!({"title":"First","status":"","items":[
            {"text":"T","state":"active"}, {"text":"D","state":"done"}
        ]}),
    );
    let first_lane = lane_id(&first);
    let x = item_id(&first, 0);
    let done = item_id(&first, 1);
    let second = replace(
        &store,
        &head,
        1_100,
        json!({"title":"Second","status":"","items":[{"text":"elsewhere","state":"active"}]}),
    );
    let other_lane = lane(&store, &id, lane_id(&second));
    let other_items = items(&store, &id, lane_id(&second));
    let foreign = item_id(&second, 0);
    let refused = op(
        &store,
        &head,
        1_200,
        json!({"op":"lane","lane":{"id":first_lane,"title":"First","status":"","items":[
            {"id":done,"text":"new wording","state":"active"}
        ]}}),
    );
    assert_eq!(refused["refused"]["code"], "validation");
    assert_eq!(lane(&store, &id, first_lane).rev, 1);
    let next = replace(
        &store,
        &head,
        1_300,
        json!({"id":first_lane,"title":"First","status":"","items":[
            {"id":foreign,"text":"T","state":"active"}, {"id":x,"text":"U","state":"active"},
            {"id":x,"text":"V","state":"active"}, {"id":"unknown","text":"W","state":"active"}
        ]}),
    );
    assert_eq!(
        items(&store, &id, first_lane)
            .iter()
            .map(|item| item.text.as_str())
            .collect::<Vec<_>>(),
        ["T", "U", "V", "W"]
    );
    assert_eq!(item_id(&next, 1), x);
    for index in [0, 2, 3] {
        let minted = item_id(&next, index);
        assert!(minted.starts_with("it_"));
        assert_ne!(minted, x);
        assert_ne!(minted, foreign);
    }
    assert_ne!(item_id(&next, 0), item_id(&next, 2));
    assert_eq!(lane(&store, &id, lane_id(&second)), other_lane);
    assert_eq!(items(&store, &id, lane_id(&second)), other_items);
    assert_eq!(
        next["seq"], 3,
        "the refused reopen must not advance the board"
    );
}

#[test]
fn native_title_only_leaves_items_untouched_empty_list_refuses_and_reorder_logs_position() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let first = replace(
        &store,
        &head,
        1_000,
        json!({"title":"First","status":"","items":[
            {"text":"one","state":"active"}, {"text":"two","state":"pending"}
        ]}),
    );
    let lane_id = lane_id(&first);
    let original = items(&store, &id, lane_id);
    let renamed = replace(
        &store,
        &head,
        1_200,
        json!({"id":lane_id,"title":"New title","status":""}),
    );
    assert_eq!(renamed["items"], first["items"]);
    assert_eq!(items(&store, &id, lane_id), original);
    assert!(
        matches!(op_changes(&store, &id, 2).as_slice(), [Change::Lane { aspects, after, .. }]
        if *aspects == [LaneAspect::Title].into() && after.supersedes == Some(1))
    );
    let refused = op(
        &store,
        &head,
        1_300,
        json!({"op":"lane","lane":{"id":lane_id,"title":"Empty","status":"","items":[]}}),
    );
    assert_eq!(refused["refused"]["code"], "lane_emptying_refused");
    let reordered = replace(
        &store,
        &head,
        1_400,
        json!({"id":lane_id,"title":"New title","status":"","items":[
            {"text":"two","state":"pending"}, {"text":"one","state":"active"}
        ]}),
    );
    assert_eq!(reordered["rev"], 3);
    assert_eq!(reordered["seq"], 3);
    assert_eq!(reordered["superseded"], true);
    let current = lane(&store, &id, lane_id);
    assert_eq!(
        (current.rev, current.last_seq, current.updated_at),
        (3, 3, 1_400)
    );
    assert!(
        matches!(op_changes(&store, &id, 3).as_slice(), [Change::Lane { aspects, .. }, Change::Item { aspects: first, after: Some(two), .. }, Change::Item { aspects: second, after: Some(one), .. }]
        if *aspects == [LaneAspect::Revised].into() && *first == [ItemAspect::Position].into()
            && first == second && two.id == original[1].id && one.id == original[0].id)
    );
    assert!(items(&store, &id, lane_id)
        .iter()
        .all(|item| item.changed_at == 1_000));
}

#[test]
fn native_eta_pushbacks_count_only_later_writes_and_survive_reopen() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let first = replace(
        &store,
        &head,
        1_000,
        json!({"title":"First","status":"","items":[{"text":"Other","state":"pending"}]}),
    );
    let lane = lane_id(&first);
    let added = applied(op(
        &store,
        &head,
        1_100,
        json!({"op":"add_item","lane":lane,"item":{"text":"Target","state":"pending","eta_ms":20_000}}),
    ));
    let target = added["item"]["id"].as_str().unwrap();
    let read = || {
        items(&store, &id, lane)
            .into_iter()
            .find(|i| i.id == target)
            .unwrap()
    };
    let patch = |now, fields: Value| {
        let mut request = json!({"op":"item","lane":lane,"item":target});
        request
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        applied(op(&store, &head, now, request));
    };
    let restate = |eta, text| {
        json!({"id":lane,"title":"First","status":"","items":[
            {"id":target,"text":text,"state":"pending","eta_ms":eta},
            {"id":item_id(&first, 0),"text":"Other","state":"pending"}
        ]})
    };

    assert_eq!(read().eta_pushback_count, 0, "initial add with ETA");
    patch(1_200, json!({"eta_ms":10_000}));
    assert_eq!(read().eta_pushback_count, 0, "earlier");
    patch(1_300, json!({"eta":null}));
    assert_eq!((read().eta_ms, read().eta_pushback_count), (None, 0));
    patch(1_400, json!({"eta_ms":11_000}));
    assert_eq!(read().eta_pushback_count, 0, "first set after clearing");
    replace(&store, &head, 1_500, restate(11_000, "Target"));
    assert_eq!(read().position, 0, "lane really reordered");
    assert_eq!(read().eta_pushback_count, 0, "same ETA during reorder");

    patch(1_600, json!({"eta_ms":12_000}));
    assert_eq!(read().eta_pushback_count, 1);
    replace(&store, &head, 1_700, restate(13_000, "Target"));
    assert_eq!(read().eta_pushback_count, 2);
    patch(1_800, json!({"follow_up":"Check status later"}));
    let item = read();
    assert_eq!(item.changed_at, 1_800);
    assert_eq!(item.content_changed_at, Some(1_100));

    replace(&store, &head, 1_900, restate(13_000, "New wording"));
    assert_eq!(read().content_changed_at, Some(1_900));
    patch(2_000, json!({"state":"done"}));
    let item = read();
    assert_eq!(item.state, BoardLaneItemState::Done);
    assert_eq!(
        (item.eta_pushback_count, item.content_changed_at),
        (2, Some(2_000))
    );
    patch(2_100, json!({"state":"pending","reopen":true}));
    let item = read();
    assert_eq!(item.state, BoardLaneItemState::Pending);
    assert_eq!(
        (item.eta_pushback_count, item.content_changed_at),
        (2, Some(2_100))
    );

    // Both requests ask for a later date, but only the first changes the stored, capped ETA.
    patch(2_200, json!({"eta_ms":100_000_000}));
    let capped = read();
    assert_eq!(capped.eta_ms, Some(2_200 + 6 * 3_600_000));
    assert_eq!(capped.eta_pushback_count, 3);
    patch(2_200, json!({"eta_ms":101_000_000}));
    assert_eq!(read(), capped);
}

#[test]
fn native_wait_derived_eta_can_move_without_changing_the_waiting_item() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let target = replace(
        &store,
        &head,
        1_000,
        json!({"title":"Target","status":"","items":[{"text":"Target","state":"pending","eta_ms":20_000}]}),
    );
    let waiting = replace(
        &store,
        &head,
        1_100,
        json!({"title":"Waiting","status":"","items":[{
            "text":"Waiting","state":"blocked","wait":{"ref":format!("item:{id}/{}", item_id(&target, 0))}
        }]}),
    );
    let shown = |now| {
        let board = serde_json::to_value(store.board_agent_show(&head, now).unwrap()).unwrap();
        board["laneBlocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|lane| lane["id"] == lane_id(&waiting))
            .unwrap()["items"][0]
            .clone()
    };
    let before = shown(1_100);
    assert_eq!(before["eta_source"], "wait");
    applied(op(
        &store,
        &head,
        1_200,
        json!({
            "op":"item","lane":lane_id(&target),"item":item_id(&target, 0),"eta_ms":30_000
        }),
    ));
    let after = shown(1_200);
    assert!(after["eta_ms"].as_i64().unwrap() > before["eta_ms"].as_i64().unwrap());
    assert!(after.get("eta_pushback_count").is_none());
    assert_eq!(after["content_changed_at_ms"], 1_100);
    assert_eq!(after["changed_at_ms"], 1_100);
}

#[test]
fn native_reworded_item_keeps_echoed_id_wait_decline_eta_and_follow_up() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let peer = agent(&store, "peer", "peer", AgentRole::Head);
    let other = agent(&store, "other", "other", AgentRole::Head);
    let head = owner("owner");
    let first = replace(
        &store,
        &head,
        1_000,
        json!({"title":"First","status":"","items":[{
        "text":"First draft","state":"blocked","wait":{"ref":format!("peer:{peer}")},"eta_ms":8_000,"follow_up":"phone"}]}),
    );
    let item_id = item_id(&first, 0);
    let lane_id = lane_id(&first);
    applied(op(
        &store,
        &owner("peer"),
        2_000,
        json!({"op":"decline","ref":format!("item:{id}/{item_id}"),"reason":"Busy"}),
    ));
    let old = items(&store, &id, lane_id).remove(0);
    let restate = |text: &str, peer: &str| {
        json!({"id":lane_id,"title":"First","status":"","items":[
            {"id":item_id,"text":text,"state":"blocked","wait":{"ref":format!("peer:{peer}")}}
        ]})
    };
    let next = replace(&store, &head, 3_000, restate("New wording", &peer));
    assert_eq!(next["items"], json!([{"id":item_id,"text":"New wording"}]));
    let changed = items(&store, &id, lane_id).remove(0);
    assert!(old.wait.as_ref().unwrap().declined_by.is_some());
    assert_eq!(old.content_changed_at, Some(2_000));
    assert_eq!(changed.wait, old.wait);
    assert_eq!(changed.eta_ms, Some(8_000));
    assert_eq!(changed.follow_up.as_deref(), Some("phone"));
    assert_eq!(changed.changed_at, 3_000);
    replace(&store, &head, 4_000, restate("Another wording", &other));
    let changed = items(&store, &id, lane_id).remove(0);
    assert_eq!(changed.id, item_id);
    assert_eq!(changed.eta_ms, None);
    let wait = changed.wait.unwrap();
    assert_eq!(wait.since, 4_000);
    assert_eq!(
        (wait.declined_by, wait.declined_at, wait.declined_reason),
        (None, None, None)
    );
}

#[test]
fn native_patch_writes_only_target_and_lane_with_state_and_eta_in_one_entry() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let first = replace(
        &store,
        &head,
        1_000,
        json!({"title":"First","status":"","items":[
            {"text":"Target","state":"pending"}, {"text":"Untouched","state":"active"}
        ]}),
    );
    let lane_id = lane_id(&first);
    let original = items(&store, &id, lane_id);
    write(&store, |tx| {
        tx.execute_batch(
            "CREATE TRIGGER refuse_sibling_write BEFORE UPDATE ON board_item
        WHEN OLD.text = 'Untouched' BEGIN SELECT RAISE(ABORT, 'patched a sibling'); END;",
        )
    });
    let result = applied(op(
        &store,
        &head,
        2_000,
        json!({"op":"item","lane":" First ","item":" Target ","state":"active","eta_ms":15_000}),
    ));
    assert_eq!(
        (result["seq"].as_i64(), result["rev"].as_i64()),
        (Some(2), Some(2))
    );
    let updated = items(&store, &id, lane_id);
    assert_eq!(updated[1], original[1]);
    assert_eq!(updated[0].state, BoardLaneItemState::Active);
    assert_eq!(updated[0].eta_ms, Some(15_000));
    let lane = lane(&store, &id, lane_id);
    assert_eq!((lane.rev, lane.last_seq, lane.updated_at), (2, 2, 2_000));
    assert!(
        matches!(op_changes(&store, &id, 2).as_slice(), [Change::Lane { aspects, .. }, Change::Item { aspects: item, after: Some(after), .. }]
        if *aspects == [LaneAspect::Revised].into() && *item == [ItemAspect::State, ItemAspect::Eta].into() && after == &updated[0])
    );
}

#[test]
fn native_item_text_patch_records_the_change_and_fences_replay() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let first = replace(
        &store,
        &head,
        1_000,
        json!({"title":"First","status":"","items":[{"text":"Draft","state":"active"}]}),
    );
    let lane_id = lane_id(&first);
    let target = item_id(&first, 0);
    let text = "é".repeat(160);
    let request = json!({"op":"item","sendId":"reword","lane":lane_id,"item":target,"text":text});
    let updated = applied(op(&store, &head, 2_000, request.clone()));
    let item = &items(&store, &id, lane_id)[0];
    assert_eq!(item.id, target);
    assert_eq!(item.text, text);
    assert_eq!(item.content_changed_at, Some(2_000));
    assert_eq!(lane(&store, &id, lane_id).rev, 2);
    assert!(matches!(op_changes(&store, &id, 2).as_slice(),
        [_, Change::Item { aspects, before: Some(before), after: Some(after) }]
        if *aspects == [ItemAspect::Text].into() && before.text == "Draft" && after == item));

    assert_eq!(applied(op(&store, &head, 3_000, request.clone())), updated);
    let mut conflicting = request;
    conflicting["text"] = json!("Another draft");
    assert_eq!(
        op(&store, &head, 4_000, conflicting)["refused"]["code"],
        "invalid_request"
    );
    let too_long = json!({"op":"item","lane":lane_id,"item":target,"text":"é".repeat(161)});
    assert!(op(&store, &head, 5_000, too_long)["refused"]["message"]
        .as_str()
        .unwrap()
        .contains("160"));
    assert_eq!(items(&store, &id, lane_id)[0], *item);
    assert_eq!(lane(&store, &id, lane_id).rev, 2);
}

#[test]
fn native_item_patch_replays_first_items_and_eta_note_after_the_target_is_dropped() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let peer = agent(&store, "peer", "peer", AgentRole::Head);
    let head = owner("owner");
    let peer_lane = replace(
        &store,
        &owner("peer"),
        1_000,
        json!({"title":"Peer","status":"","items":[
            {"text":"Deliver","state":"active","eta_ms":10_000}
        ]}),
    );
    let first = replace(
        &store,
        &head,
        1_000,
        json!({"title":"First","status":"","items":[
            {"text":"Target","state":"pending"}, {"text":"Keep","state":"active"}
        ]}),
    );
    let lane_id = lane_id(&first);
    let target = item_id(&first, 0);
    let request = json!({"op":"item","sendId":"patch","lane":lane_id,"item":target,"state":"blocked",
        "wait":{"ref":format!("item:{peer}/{}",item_id(&peer_lane,0))},"eta_ms":9_000});
    let original = applied(op(&store, &head, 2_000, request.clone()));
    assert_eq!(original["items"], first["items"]);
    assert_eq!(
        original["note"],
        crate::rooms::board_eta::BOARD_ETA_FROM_WAIT_NOTE
    );
    replace(
        &store,
        &head,
        3_000,
        json!({"id":lane_id,"title":"First","status":"","items":[{"text":"Keep","state":"active"}]}),
    );
    assert_eq!(items(&store, &id, lane_id).len(), 1);
    let change_before = store.board_change_snapshot().unwrap();
    assert_eq!(applied(op(&store, &head, 4_000, request.clone())), original);
    assert_eq!(store.board_change_snapshot().unwrap(), change_before);
    let mut conflict = request;
    conflict["eta_ms"] = json!(9_001);
    assert_eq!(
        op(&store, &head, 5_000, conflict)["refused"]["code"],
        "invalid_request"
    );
    assert_eq!(lane(&store, &id, lane_id).rev, 3);
}

#[test]
fn native_decline_checks_live_peer_and_current_wait_then_repeats_without_writes() {
    let store = boot();
    let id = agent(&store, "waiting", "waiting", AgentRole::Head);
    let peer = agent(&store, "peer", "old-peer", AgentRole::Head);
    let stranger = agent(&store, "stranger", "stranger", AgentRole::Head);
    let waiting = owner("waiting");
    let prior = store
        .get_agent_row(&peer)
        .unwrap()
        .unwrap()
        .residence
        .unwrap();
    let current = AgentResidence {
        address_json: json!({"server":"server","session":"peer","version":1}).to_string(),
        epoch: prior.epoch + 1,
        ..prior.clone()
    };
    store
        .set_runner_head_residence(&peer, Some(&prior), &current, 900)
        .unwrap();
    let first = replace(
        &store,
        &waiting,
        1_000,
        json!({"title":"First","status":"","items":[
            {"text":"Waiting","state":"blocked","wait":{"ref":format!("peer:{peer}")}}
        ]}),
    );
    let lane_id = lane_id(&first);
    let item = item_id(&first, 0);
    let request = json!({"op":"decline","ref":format!("item:{id}/{item}"),"reason":"No capacity"});
    for session in ["old-peer", "stranger"] {
        assert_eq!(
            op(&store, &owner(session), 2_000, request.clone())["refused"]["code"],
            "not_waited_on"
        );
    }
    let fresh = applied(op(&store, &owner("peer"), 2_000, request.clone()));
    assert_eq!(
        fresh,
        json!({"seq":2,"blockId":lane_id,"rev":2,"superseded":true})
    );
    let item = items(&store, &id, lane_id).remove(0);
    assert_eq!(item.changed_at, 2_000);
    assert_eq!(
        item.wait.unwrap().declined_by.as_deref(),
        Some(peer.as_str())
    );
    let entries = store.with_read(|c| records::read_changes(c, &id)).unwrap();
    assert!(entries
        .iter()
        .filter(|entry| entry.seq == 2)
        .all(|entry| entry.actor
            == Actor::Agent {
                agent: peer.clone(),
                session: "peer".to_string(),
            }));
    assert!(
        matches!(op_changes(&store, &id, 2).as_slice(), [Change::Lane { aspects, .. }, Change::Item { aspects: item, .. }]
        if *aspects == [LaneAspect::Revised].into() && *item == [ItemAspect::Decline].into())
    );
    let before = store.board_change_snapshot().unwrap();
    let repeated = applied(op(&store, &owner("peer"), 2_100, request.clone()));
    assert_eq!(
        repeated,
        json!({"seq":2,"blockId":lane_id,"rev":2,"superseded":false})
    );
    assert_eq!(store.board_change_snapshot().unwrap(), before);
    assert_eq!(
        store
            .with_read(|c| records::read_changes(c, &id))
            .unwrap()
            .len(),
        entries.len()
    );
    assert_eq!(
        scalar(&store, "SELECT COUNT(*) FROM board"),
        1,
        "declines write the waiting agent's board"
    );
    replace(
        &store,
        &waiting,
        3_000,
        json!({"id":lane_id,"title":"First","status":"","items":[
            {"text":"Waiting","state":"blocked","wait":{"ref":format!("peer:{stranger}")}}
        ]}),
    );
    assert_eq!(
        op(&store, &owner("peer"), 4_000, request)["refused"]["code"],
        "not_waited_on"
    );
    assert_eq!(lane(&store, &id, lane_id).rev, 3);
}

#[test]
fn native_decline_after_the_owner_ended_the_wait_says_nothing_waits() {
    let store = boot();
    let id = agent(&store, "waiting", "waiting", AgentRole::Head);
    let peer = agent(&store, "peer", "peer", AgentRole::Head);
    let waiting = owner("waiting");
    let first = replace(
        &store,
        &waiting,
        1_000,
        json!({"title":"First","status":"","items":[
            {"text":"Waiting","state":"blocked","wait":{"ref":format!("peer:{peer}")}}
        ]}),
    );
    let lane_id = lane_id(&first);
    let item = item_id(&first, 0);
    replace(
        &store,
        &waiting,
        2_000,
        json!({"id":lane_id,"title":"First","status":"","items":[
            {"id":item,"text":"Waiting","state":"done"}
        ]}),
    );
    let refused = op(
        &store,
        &owner("peer"),
        3_000,
        json!({"op":"decline","ref":format!("item:{id}/{item}"),"reason":"Already delivered"}),
    );
    assert_eq!(refused["refused"]["code"], "not_a_peer_wait", "{refused}");
    assert!(
        refused["refused"]["message"]
            .as_str()
            .unwrap()
            .contains("no longer waits on anyone"),
        "{refused}"
    );
}

#[test]
fn an_item_is_named_by_its_id_alone_or_with_its_fonsos_name() {
    let store = boot();
    let waiting = agent(&store, "waiting", "waiting", AgentRole::Head);
    let peer = agent(&store, "peer", "peer", AgentRole::Head);
    let promise = replace(
        &store,
        &owner("peer"),
        1_000,
        json!({"title":"Promise","status":"","items":[{"text":"Deliver","state":"active"}]}),
    );
    let delivery = item_id(&promise, 0);
    let wait_on = |reference: String| {
        op(
            &store,
            &owner("waiting"),
            2_000,
            json!({"op":"lane","lane":{"title":"Ship","status":"","items":[
                {"text":"Ship","state":"blocked","wait":{"ref":reference}}
            ]}}),
        )
    };
    let mut waits = Vec::new();
    for reference in [
        format!("item:{delivery}"),
        format!("item:AG_Peer/{delivery}"),
    ] {
        let lane = applied(wait_on(reference));
        let item = items(&store, &waiting, lane_id(&lane)).remove(0);
        assert_eq!(
            item.wait.unwrap().reference,
            Some(format!("item:{peer}/{delivery}"))
        );
        waits.push(item.id);
    }
    let refused = wait_on("item:it_unknown".into());
    assert!(
        refused["refused"]["message"]
            .as_str()
            .unwrap()
            .contains("no board on this computer has the item"),
        "{refused}"
    );

    let decline = |item: &str| {
        op(
            &store,
            &owner("peer"),
            3_000,
            json!({"op":"decline","ref":format!("item:{item}"),"reason":"No capacity"}),
        )
    };
    applied(decline(waits.last().unwrap()));
    assert_eq!(decline("it_unknown")["refused"]["code"], "item_not_found");
}

fn resolve(store: &AlfonsoCoreStore, target: &str) -> Option<Item> {
    store
        .with_read(|c| records::resolve_item(c, target))
        .unwrap()
}

#[test]
fn native_item_wait_does_not_resolve_a_board_on_another_computer() {
    let store = boot();
    let id = agent(&store, "peer", "peer", AgentRole::Head);
    let result = replace(
        &store,
        &owner("peer"),
        1_000,
        json!({"title":"Promise","status":"","items":[{"text":"Deliver","state":"active"}]}),
    );
    let item_id = item_id(&result, 0);
    let target = format!("{id}/{item_id}");
    assert!(resolve(&store, &target).is_some());
    write(&store, |tx| {
        tx.execute(
            "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('remote','remote','paired')",
            [],
        )?;
        tx.execute(
            "UPDATE agent_residence SET residence_machine_id='remote', residence_epoch=residence_epoch+1 WHERE agent_id=?1",
            [&id],
        )?;
        Ok(())
    });
    assert!(resolve(&store, &target).is_none());
    assert!(store
        .with_read(|c| records::get_item(c, &id, item_id))
        .unwrap()
        .is_some());
}

#[test]
fn native_peer_item_wait_stays_unresolved_when_dropped_text_is_readded() {
    let store = boot();
    let agent = agent(&store, "peer", "peer", AgentRole::Head);
    super::agent(&store, "waiting", "waiting", AgentRole::Head);
    let peer = owner("peer");
    let first = replace(
        &store,
        &peer,
        1_000,
        json!({"title":"Promise","status":"","items":[
            {"text":"Deliver","state":"active"},{"text":"Other","state":"active"}
        ]}),
    );
    let lane_id = lane_id(&first);
    let dropped = item_id(&first, 0);
    let target = format!("{agent}/{dropped}");
    let reference = format!("item:{target}");
    let wait_lane = json!({"title":"Waiting","status":"","items":[{"text":"Ship","state":"blocked","wait":{"ref":reference}}]});
    replace(&store, &owner("waiting"), 1_500, wait_lane.clone());
    assert_eq!(resolve(&store, &target).unwrap().id, dropped);
    replace(
        &store,
        &peer,
        2_000,
        json!({"id":lane_id,"title":"Promise","status":"","items":[{"text":"Other","state":"active"}]}),
    );
    assert!(resolve(&store, &target).is_none());
    assert!(
        matches!(op_changes(&store, &agent, 2).as_slice(), [Change::Lane { .. }, Change::Item { aspects: moved, .. }, Change::Item { aspects, before: Some(item), after: None }]
        if *moved == [ItemAspect::Position].into() && *aspects == [ItemAspect::Dropped].into() && item.id == dropped)
    );
    assert_eq!(scalar(&store, "SELECT COUNT(*) FROM board_reserved_id"), 1);
    let restored = replace(
        &store,
        &peer,
        3_000,
        json!({"id":lane_id,"title":"Promise","status":"","items":[
            {"text":"Other","state":"active"}, {"id":dropped,"text":"Deliver","state":"active"}
        ]}),
    );
    let new_id = item_id(&restored, 1);
    assert!(new_id.starts_with("it_"));
    assert_ne!(new_id, dropped);
    assert!(resolve(&store, &target).is_none());
    assert_eq!(
        op(
            &store,
            &owner("waiting"),
            3_100,
            json!({"op":"lane","lane":wait_lane})
        )["refused"]["code"],
        "validation"
    );
}

#[test]
fn native_peer_item_wait_does_not_fall_back_to_same_text_in_a_retired_lane() {
    let store = boot();
    let id = agent(&store, "peer", "peer", AgentRole::Head);
    agent(&store, "waiting", "waiting", AgentRole::Head);
    let peer = owner("peer");
    let waiting = owner("waiting");
    let archived = replace(
        &store,
        &peer,
        1_000,
        json!({"title":"Archived","status":"","items":[{"text":"Deliver","state":"active"}]}),
    );
    applied(op(
        &store,
        &peer,
        2_000,
        json!({"op":"retire_lane","id":lane_id(&archived)}),
    ));
    let live = replace(
        &store,
        &peer,
        3_000,
        json!({"title":"Current","status":"","items":[
            {"text":"Deliver","state":"active"},{"text":"Other","state":"active"}
        ]}),
    );
    let target = format!("{id}/{}", item_id(&live, 0));
    let wait = json!({"title":"Waiting","status":"","items":[
        {"text":"Ship","state":"blocked","wait":{"ref":format!("item:{target}")}}
    ]});
    replace(&store, &waiting, 4_000, wait.clone());
    assert_eq!(resolve(&store, &target).unwrap().lane_id, lane_id(&live));

    let remaining = replace(
        &store,
        &peer,
        5_000,
        json!({"id":lane_id(&live),"title":"Current","status":"","items":[
            {"id":item_id(&archived, 0),"text":"Other","state":"active"}
        ]}),
    );
    assert_eq!(item_id(&remaining, 0), item_id(&live, 1));
    assert!(resolve(&store, &target).is_none());
    assert_eq!(
        op(&store, &waiting, 6_000, json!({"op":"lane","lane":wait}))["refused"]["code"],
        "validation"
    );
}

#[test]
fn native_flow_eta_pushbacks_do_not_count_or_change_content_time() {
    let store = boot();
    let id = agent(&store, "head", "head", AgentRole::Head);
    let stamp = crate::flow_install::FlowBoardStamp {
        flow_id: "alpha".into(),
        flow_version: 1,
        code_hash: "0".repeat(64),
    };
    let now = now_ms();
    let commit = |key: &str, digest: &str, operation: &FlowBoardOperation, now| {
        store
            .commit_flow_board_with_authority(
                &stamp,
                &id,
                key,
                &digest.repeat(64),
                operation,
                now,
                crate::flow_install::test_basal_authority(None, None),
            )
            .unwrap()
    };
    let added = commit(
        "append",
        "a",
        &FlowBoardOperation::Append {
            text: "Generated".into(),
        },
        now,
    );
    let lane = added["lane_id"].as_str().unwrap();
    let item_id = added["item_id"].as_str().unwrap();
    for (n, digest) in [(1_i64, "b"), (2, "c")] {
        let eta = now + n * 60_000;
        commit(
            &format!("eta-{n}"),
            digest,
            &FlowBoardOperation::SetState {
                item_id: item_id.into(),
                state: BoardLaneItemState::Pending,
                wait: None,
                eta_ms: Some(eta),
            },
            now + n,
        );
        let item = items(&store, &id, lane).remove(0);
        assert_eq!((item.eta_ms, item.eta_pushback_count), (Some(eta), 0));
        assert_eq!(
            (item.changed_at, item.content_changed_at),
            (now + n, Some(now))
        );
    }
}

#[test]
fn native_flow_enforces_item_and_lane_ownership_through_retirement_and_reopen() {
    use crate::flow_install::{test_basal_authority, FlowBoardStamp};

    let store = boot();
    let id = agent(&store, "head", "head", AgentRole::Head);
    let head = owner("head");
    let alpha = FlowBoardStamp {
        flow_id: "alpha".into(),
        flow_version: 1,
        code_hash: "0".repeat(64),
    };
    let beta = FlowBoardStamp {
        flow_id: "beta".into(),
        ..alpha.clone()
    };
    let now = now_ms();
    let commit =
        |stamp: &FlowBoardStamp, key, digest: &str, operation: &FlowBoardOperation, now| {
            store.commit_flow_board_with_authority(
                stamp,
                &id,
                key,
                &digest.repeat(64),
                operation,
                now,
                test_basal_authority(None, None),
            )
        };
    let append = FlowBoardOperation::Append {
        text: "Generated".into(),
    };
    let added = commit(&alpha, "alpha-append", "a", &append, now).unwrap();
    let alpha_lane = added["lane_id"].as_str().unwrap();
    let alpha_item = added["item_id"].as_str().unwrap();
    assert_eq!(alpha_lane, "virtual:flow:alpha");
    assert_eq!(
        lane(&store, &id, alpha_lane).owning_flow.as_deref(),
        Some("alpha")
    );
    let alpha_items = items(&store, &id, alpha_lane);
    assert_eq!(alpha_items[0].owning_flow.as_deref(), Some("alpha"));

    let added = commit(&beta, "beta-append", "a", &append, now + 1).unwrap();
    let beta_lane = added["lane_id"].as_str().unwrap();
    let beta_items = items(&store, &id, beta_lane);
    let sequence = added["seq"].as_i64().unwrap();
    let done = |item: &str| FlowBoardOperation::SetState {
        item_id: item.into(),
        state: BoardLaneItemState::Done,
        wait: None,
        eta_ms: None,
    };
    assert_eq!(
        commit(&beta, "wrong-flow", "b", &done(alpha_item), now + 2)
            .unwrap_err()
            .code(),
        "sink_board_item_not_owned"
    );
    assert_eq!(items(&store, &id, alpha_lane), alpha_items);
    assert_eq!(items(&store, &id, beta_lane), beta_items);

    let changed = commit(&alpha, "own-flow", "b", &done(alpha_item), now + 3).unwrap();
    assert_eq!(
        changed,
        json!({"disposition":"state_changed","lane_id":alpha_lane,"item_id":alpha_item,"seq":sequence + 1,"rev":2,"replayed":false})
    );
    let done_items = items(&store, &id, alpha_lane);
    assert_eq!(done_items[0].state, BoardLaneItemState::Done);
    for request in [
        json!({"op":"retire_lane","id":alpha_lane}),
        json!({"op":"retire","blockId":alpha_lane,"sendId":"head-retire"}),
    ] {
        assert_eq!(
            op(&store, &head, now + 4, request)["refused"]["code"],
            "forbidden"
        );
        assert_eq!(lane(&store, &id, alpha_lane).rev, 2);
        assert_eq!(items(&store, &id, alpha_lane), done_items);
    }

    let changed = replace(
        &store,
        &head,
        now + 5,
        json!({"id":alpha_lane,"title":"alpha","status":"Working","items":[
            {"id":alpha_item,"text":"Not the flow's item","state":"pending"}
        ]}),
    );
    let replacement = item_id(&changed, 0);
    assert!(replacement.starts_with("it_"));
    assert_ne!(replacement, alpha_item);
    let alpha_target = format!("{id}/{alpha_item}");
    assert!(resolve(&store, &alpha_target).is_none());
    let replacement_items = items(&store, &id, alpha_lane);
    assert!(replacement_items[0].owning_flow.is_none());
    let reserved: bool = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM board_reserved_id WHERE agent = ?1 AND id = ?2)",
                params![id, alpha_item],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert!(reserved, "the dropped flow item id must not be reused");
    for (key, target) in [
        ("dropped-item", alpha_item),
        ("agent-owned-item", replacement),
    ] {
        assert_eq!(
            commit(&alpha, key, "b", &done(target), now + 6)
                .unwrap_err()
                .code(),
            "sink_board_item_not_owned"
        );
        assert_eq!(items(&store, &id, alpha_lane), replacement_items);
    }

    let retired = commit(
        &alpha,
        "retire",
        "c",
        &FlowBoardOperation::Retire {},
        now + 7,
    )
    .unwrap();
    assert_eq!(
        retired,
        json!({"disposition":"retired","lane_id":alpha_lane,"item_id":null,"seq":sequence + 3,"rev":4,"replayed":false})
    );
    assert_eq!(lane(&store, &id, alpha_lane).retired_at, Some(now + 7));
    let replacement_target = format!("{id}/{replacement}");
    assert_eq!(
        resolve(&store, &replacement_target).unwrap().retired_at,
        Some(now + 7)
    );
    assert_eq!(items(&store, &id, beta_lane), beta_items);

    let reopened = commit(&alpha, "reopen", "a", &append, now + 8).unwrap();
    assert_eq!(reopened["lane_id"], alpha_lane);
    assert_eq!(reopened["rev"], 5);
    assert_eq!(reopened["seq"], sequence + 4);
    assert!(lane(&store, &id, alpha_lane).retired_at.is_none());
    let live = items(&store, &id, alpha_lane);
    assert_eq!(live.len(), 1, "reopening does not bring old items back");
    assert_eq!(reopened["item_id"], live[0].id);
    assert_eq!(live[0].owning_flow.as_deref(), Some("alpha"));
    assert!(resolve(&store, &alpha_target).is_none());

    let entries = store
        .with_read(|conn| records::read_changes(conn, &id))
        .unwrap();
    for seq in [sequence + 3, sequence + 4] {
        let actors: Vec<_> = entries
            .iter()
            .filter(|entry| entry.seq == seq)
            .map(|entry| &entry.actor)
            .collect();
        let actor = Actor::Flow {
            flow_id: "alpha".into(),
        };
        assert_eq!(actors, vec![&actor, &actor]);
    }
}

#[test]
fn native_flow_lanes_count_toward_the_same_twenty_lane_cap() {
    let store = boot();
    let id = agent(&store, "head", "head", AgentRole::Head);
    let head = owner("head");
    let alpha = crate::flow_install::FlowBoardStamp {
        flow_id: "alpha".into(),
        flow_version: 1,
        code_hash: "0".repeat(64),
    };
    let beta = crate::flow_install::FlowBoardStamp {
        flow_id: "beta".into(),
        ..alpha.clone()
    };
    let append = FlowBoardOperation::Append {
        text: "Generated".into(),
    };
    store
        .commit_flow_board_with_authority(
            &alpha,
            &id,
            "first",
            &"a".repeat(64),
            &append,
            1_000,
            crate::flow_install::test_basal_authority(None, None),
        )
        .unwrap();
    for i in 1..20 {
        replace(
            &store,
            &head,
            1_000 + i,
            json!({"title":format!("Own {i}"),"status":""}),
        );
    }
    let refused = op(
        &store,
        &head,
        2_000,
        json!({"op":"lane","lane":{"title":"Overflow","status":""}}),
    );
    assert_eq!(refused["refused"]["code"], "validation");
    let refused = store
        .commit_flow_board_with_authority(
            &beta,
            &id,
            "overflow",
            &"a".repeat(64),
            &append,
            2_000,
            crate::flow_install::test_basal_authority(None, None),
        )
        .unwrap_err();
    assert!(format!("{refused:?}").contains("sink_board_lane_cap"));
    assert_eq!(
        scalar(
            &store,
            "SELECT COUNT(*) FROM board_lane WHERE retired_at IS NULL"
        ),
        20
    );
    assert_eq!(scalar(&store, "SELECT op_seq FROM board"), 20);
}

fn tool_op(store: &AlfonsoCoreStore, caller: &RoomIdentity, now: i64, request: Value) -> Value {
    store
        .board_owner_tool_update(
            caller,
            &BoardUpdateInput {
                ops: vec![request],
                now: Some(now),
            },
        )
        .unwrap()
        .results
        .remove(0)
}

fn refusal(response: &Value) -> (&str, &str) {
    let refused = &response["refused"];
    assert!(refused.is_object(), "expected a refusal: {response}");
    (
        refused["code"].as_str().unwrap(),
        refused["message"].as_str().unwrap(),
    )
}

/// A lane with an active, a blocked (peer wait with eta and follow_up), a done
/// and a pending item, written through the agent tool path.
fn four_item_lane(store: &AlfonsoCoreStore, head: &RoomIdentity, peer: &str) -> Value {
    applied(tool_op(
        store,
        head,
        1_000,
        json!({"op":"lane","lane":{"title":"Threads","status":"","items":[
            {"text":"Open","state":"active"},
            {"text":"Waiting","state":"blocked","wait":{"ref":format!("peer:{peer}")},"eta_ms":8_000,"follow_up":"ping"},
            {"text":"Finished","state":"done"},
            {"text":"Later","state":"pending"}
        ]}}),
    ))
}

#[test]
fn tool_add_item_appends_one_item_and_keeps_every_other_item() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let peer = agent(&store, "peer", "peer", AgentRole::Head);
    let head = owner("owner");
    let created = four_item_lane(&store, &head, &peer);
    let lane_id = lane_id(&created).to_owned();
    let before = items(&store, &id, &lane_id);
    let rev = lane(&store, &id, &lane_id).rev;

    let added = applied(tool_op(
        &store,
        &head,
        5_000,
        json!({"op":"add_item","lane":"Threads","item":{"text":"Fresh","state":"pending","follow_up":"tell the user"}}),
    ));
    let after = items(&store, &id, &lane_id);
    assert_eq!(after.len(), 5);
    // Every existing item keeps its id, state, wait (with its since, the wait
    // age) and changed_at exactly as it was.
    assert_eq!(after[..4], before[..]);
    let fresh = &after[4];
    assert_eq!(fresh.text, "Fresh");
    assert_eq!(fresh.state, BoardLaneItemState::Pending);
    assert_eq!(fresh.follow_up.as_deref(), Some("tell the user"));
    assert_eq!(fresh.changed_at, 5_000);
    assert!(fresh.id.starts_with("it_"));
    assert!(before.iter().all(|item| item.id != fresh.id));
    assert_eq!(added["item"], json!({"id":fresh.id,"text":"Fresh"}));
    assert_eq!(added["blockId"], lane_id.as_str());
    assert_eq!(added["items"].as_array().unwrap().len(), 5);
    assert_eq!(lane(&store, &id, &lane_id).rev, rev + 1);

    // The lane may also be named by id, and a blocked item takes its wait.
    applied(tool_op(
        &store,
        &head,
        6_000,
        json!({"op":"add_item","lane":lane_id,"item":{"text":"Second wait","state":"blocked","wait":{"ref":format!("peer:{peer}")}}}),
    ));
    let after_second = items(&store, &id, &lane_id);
    assert_eq!(after_second[..5], after[..]);
    let wait = after_second[5].wait.as_ref().unwrap();
    assert_eq!(
        wait.reference.as_deref(),
        Some(format!("peer:{peer}").as_str())
    );
    assert_eq!(wait.since, 6_000);
}

#[test]
fn tool_add_item_refuses_same_text_cap_and_invalid_items_without_writing() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let peer = agent(&store, "peer", "peer", AgentRole::Head);
    let head = owner("owner");
    let created = four_item_lane(&store, &head, &peer);
    let lane_id = lane_id(&created).to_owned();
    let waiting_id = item_id(&created, 1).to_owned();
    let before = items(&store, &id, &lane_id);
    let seq = scalar(&store, "SELECT op_seq FROM board");
    let add = |item: Value| json!({"op":"add_item","lane":"Threads","item":item});

    let same = tool_op(
        &store,
        &head,
        2_000,
        add(json!({"text":"Waiting","state":"active"})),
    );
    let (code, message) = refusal(&same);
    assert_eq!(code, "validation");
    assert!(message.contains(&waiting_id), "{message}");

    for (item, expected) in [
        (
            json!({"text":"t".repeat(161),"state":"pending"}),
            "lane.items[].text is 161 characters",
        ),
        (
            json!({"text":"Long follow-up","state":"pending","follow_up":"f".repeat(601)}),
            "item.follow_up is 601 characters",
        ),
        (
            json!({"text":"Wait without block","state":"active","wait":{"ref":format!("peer:{peer}")}}),
            "carries wait but state is not blocked",
        ),
        (
            json!({"text":"Block without wait","state":"blocked"}),
            "a blocked item requires wait",
        ),
        (
            json!({"text":"Bad eta","state":"pending","eta":"tomorrow"}),
            "",
        ),
    ] {
        let response = tool_op(&store, &head, 2_000, add(item));
        let (code, message) = refusal(&response);
        assert_eq!(code, "validation", "{message}");
        assert!(message.contains(expected), "{message}");
    }
    for request in [
        add(json!({"text":"Bad state","state":"waiting"})),
        add(json!({"text":"Extra","state":"pending","colour":"red"})),
        json!({"op":"add_item","lane":"Threads"}),
        json!({"op":"add_item","lane":"Threads","item":{"text":"x","state":"pending"},"items":[]}),
    ] {
        let response = tool_op(&store, &head, 2_000, request);
        assert_eq!(refusal(&response).0, "invalid_request", "{response}");
    }
    let unknown = tool_op(
        &store,
        &head,
        2_000,
        json!({"op":"add_item","lane":"Nowhere","item":{"text":"x","state":"pending"}}),
    );
    assert!(refusal(&unknown).1.contains("Nowhere"), "{unknown}");
    assert_eq!(items(&store, &id, &lane_id), before);
    assert_eq!(scalar(&store, "SELECT op_seq FROM board"), seq);

    // Fill the lane to the 25-item cap; one more can displace a done item.
    for index in before.len()..BOARD_LANE_ITEM_CAP {
        applied(tool_op(
            &store,
            &head,
            3_000,
            add(json!({"text":format!("Filler {index}"),"state":"pending"})),
        ));
    }
    let full = items(&store, &id, &lane_id);
    assert_eq!(full.len(), BOARD_LANE_ITEM_CAP);
    applied(tool_op(
        &store,
        &head,
        3_500,
        add(json!({"text":"Use the done item's slot","state":"pending"})),
    ));
    let full = items(&store, &id, &lane_id);
    assert_eq!(full.len(), BOARD_LANE_ITEM_CAP);
    let over = tool_op(
        &store,
        &head,
        4_000,
        add(json!({"text":"One too many","state":"pending"})),
    );
    let (code, message) = refusal(&over);
    assert_eq!(code, "validation");
    assert!(
        message.contains("26 open items; the cap is 25"),
        "{message}"
    );
    assert_eq!(items(&store, &id, &lane_id), full);
}

#[test]
fn tool_lane_op_keeps_an_id_only_item() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let created = replace(
        &store,
        &head,
        1_000,
        json!({"title":"Threads","status":"","items":[
            {"text":"Open","state":"active","eta_ms":8000,"follow_up":"ping"}
        ]}),
    );
    let lane_id = lane_id(&created);
    let before = items(&store, &id, lane_id);
    let result = applied(tool_op(
        &store,
        &head,
        2_000,
        json!({"op":"lane","lane":{
            "id":lane_id,"title":"Threads","status":"changed","items":[{"id":before[0].id}]
        }}),
    ));
    assert_eq!(result["items"], created["items"]);
    assert_eq!(items(&store, &id, lane_id), before);
    assert_eq!(lane(&store, &id, lane_id).status, "changed");

    applied(tool_op(
        &store,
        &head,
        3_000,
        json!({"op":"lane","lane":{
            "id":lane_id,"title":"Threads","status":"changed","items":[{"id":before[0].id,"eta_ms":null}]
        }}),
    ));
    let after = items(&store, &id, lane_id);
    assert_eq!(after[0].eta_ms, None);
    assert_eq!(after[0].follow_up, before[0].follow_up);
}

#[test]
fn tool_lane_op_merges_blocked_item_fields_before_validation() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let created = replace(
        &store,
        &head,
        1_000,
        json!({"title":"Threads","status":"","items":[
            {"text":"Waiting","state":"blocked","wait":{"ref":"external:delivery"},"eta_ms":8000,"follow_up":"ping"}
        ]}),
    );
    let lane_id = lane_id(&created);
    let before = items(&store, &id, lane_id);
    let edit = |item: Value| {
        json!({"op":"lane","lane":{
            "id":lane_id,"title":"Threads","status":"","items":[item]
        }})
    };
    applied(tool_op(
        &store,
        &head,
        2_000,
        edit(json!({
            "id":before[0].id,"text":"Still waiting","state":"blocked","follow_up":null
        })),
    ));
    let after = items(&store, &id, lane_id);
    assert_eq!(after[0].id, before[0].id);
    assert_eq!(after[0].text, "Still waiting");
    assert_eq!(after[0].wait, before[0].wait);
    assert_eq!(after[0].eta_ms, before[0].eta_ms);
    assert_eq!(after[0].follow_up, None);

    applied(tool_op(
        &store,
        &head,
        3_000,
        edit(json!({
            "id":before[0].id,"wait":{"ref":"external:rescheduled delivery"}
        })),
    ));
    let rescheduled = items(&store, &id, lane_id);
    assert_eq!(rescheduled[0].eta_ms, before[0].eta_ms);
    let cleared_wait = tool_op(
        &store,
        &head,
        4_000,
        edit(json!({"id":before[0].id,"wait":null})),
    );
    assert!(refusal(&cleared_wait)
        .1
        .contains("a blocked item requires wait"));
    assert_eq!(items(&store, &id, lane_id), rescheduled);
}

#[test]
fn tool_lane_op_refuses_an_id_from_another_lane() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let make_lane = |title| {
        replace(
            &store,
            &head,
            1_000,
            json!({"title":title,"status":"","items":[
                {"text":"Open","state":"active"}
            ]}),
        )
    };
    let created = make_lane("Threads");
    let other = make_lane("Other");
    let lane_id = lane_id(&created);
    let foreign = item_id(&other, 0);
    let before = items(&store, &id, lane_id);
    let result = tool_op(
        &store,
        &head,
        2_000,
        json!({"op":"lane","lane":{
            "id":lane_id,"title":"Threads","status":"","items":[{"id":foreign,"text":"Open","state":"active"}]
        }}),
    );
    let (code, message) = refusal(&result);
    assert_eq!(code, "validation");
    assert!(message.contains(foreign), "{message}");
    assert_eq!(items(&store, &id, lane_id), before);
}

#[test]
fn tool_add_item_evicts_the_oldest_done_item() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let initial: Vec<_> = (0..25)
        .map(|i| {
            json!({
                "text":format!("Item {i}"),"state":if i < 5 { "active" } else { "done" }
            })
        })
        .collect();
    let created = replace(
        &store,
        &head,
        1_000,
        json!({"title":"Threads","status":"","items":initial}),
    );
    let lane_id = lane_id(&created);
    // The first done item was discussed most recently, even though its position is first.
    applied(tool_op(
        &store,
        &head,
        2_000,
        json!({"op":"item","lane":lane_id,
        "item":item_id(&created,5),"follow_up":"Keep this context"}),
    ));
    let before = items(&store, &id, lane_id);
    let added = applied(tool_op(
        &store,
        &head,
        3_000,
        json!({"op":"add_item","lane":lane_id,
        "item":{"text":"Fresh","state":"pending"}}),
    ));
    let dropped = &before[6];
    let note = added["note"].as_str().unwrap();
    assert!(note.contains(&dropped.id), "{note}");
    let after = items(&store, &id, lane_id);
    assert_eq!(after.len(), 25);
    assert_eq!(after.last().unwrap().text, "Fresh");
    assert_eq!(
        after[..24],
        before
            .iter()
            .filter(|item| item.id != dropped.id)
            .cloned()
            .collect::<Vec<_>>()
    );
    let changes = op_changes(&store, &id, added["seq"].as_i64().unwrap());
    assert!(changes.iter().any(|change| matches!(change,
        Change::Item { aspects, before: Some(item), after: None }
        if *aspects == [ItemAspect::Dropped].into() && item == dropped
    )));
}

#[test]
fn tool_lane_op_evicts_done_items_and_refuses_only_if_open_items_exceed_the_cap() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let mut list: Vec<_> = (0..25)
        .map(|i| {
            json!({
                "text":format!("Item {i}"),"state":if i < 24 { "pending" } else { "done" }
            })
        })
        .collect();
    let created = replace(
        &store,
        &head,
        1_000,
        json!({"title":"Threads","status":"","items":list}),
    );
    let lane_id = lane_id(&created);
    let newly_done = items(&store, &id, lane_id)[23].clone();
    list[23]["state"] = json!("done");
    let edit = |list: &[Value]| {
        json!({"op":"lane","lane":{
            "id":lane_id,"title":"Threads","status":"","items":list
        }})
    };
    list.extend([
        json!({"text":"New pending 1","state":"pending"}),
        json!({"text":"New pending 2","state":"pending"}),
        json!({"text":"New done","state":"done"}),
    ]);
    let replaced = applied(tool_op(&store, &head, 2_000, edit(&list)));
    let note = replaced["note"].as_str().unwrap();
    let old_done = note.find(item_id(&created, 24)).unwrap();
    let just_finished = note.find(&newly_done.id).unwrap();
    assert!(old_done < just_finished, "{note}");
    assert_eq!(note.matches("it_").count(), 3, "{note}");
    let changes = op_changes(&store, &id, replaced["seq"].as_i64().unwrap());
    assert!(changes.iter().any(|change| matches!(change,
        Change::Item { aspects, before: Some(item), after: None }
        if *aspects == [ItemAspect::Dropped].into() && item == &newly_done
    )));
    let before = items(&store, &id, lane_id);
    assert_eq!(before.len(), 25);
    assert!(before
        .iter()
        .all(|item| item.state == BoardLaneItemState::Pending));
    list.retain(|item| item["state"] != "done");
    list.push(json!({"text":"One too many","state":"active"}));
    let refused = tool_op(&store, &head, 3_000, edit(&list));
    let (code, message) = refusal(&refused);
    assert_eq!(code, "validation");
    assert!(
        message.contains("26 open items; the cap is 25"),
        "{message}"
    );
    assert_eq!(items(&store, &id, lane_id), before);
}

#[test]
fn tool_lane_op_refuses_leaving_out_open_items_unless_drop_names_them() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let peer = agent(&store, "peer", "peer", AgentRole::Head);
    let head = owner("owner");
    let created = four_item_lane(&store, &head, &peer);
    let lane_id = lane_id(&created).to_owned();
    let open = item_id(&created, 0).to_owned();
    let waiting = item_id(&created, 1).to_owned();
    let done = item_id(&created, 2).to_owned();
    let later = item_id(&created, 3).to_owned();
    let before = items(&store, &id, &lane_id);
    let before_lane = lane(&store, &id, &lane_id);
    let seq = scalar(&store, "SELECT op_seq FROM board");
    let only_open = |drop: Value| {
        json!({"op":"lane","lane":{"id":lane_id,"title":"Threads","status":"changed",
            "items":[{"id":open,"text":"Open","state":"active"}],"drop":drop}})
    };

    let refused = tool_op(&store, &head, 2_000, only_open(json!([])));
    let (code, message) = refusal(&refused);
    assert_eq!(code, "validation");
    for named in [waiting.as_str(), "\"Waiting\"", later.as_str(), "\"Later\""] {
        assert!(message.contains(named), "{message}");
    }
    assert!(
        !message.contains(&done),
        "a done item may be left out: {message}"
    );
    assert!(
        !message.contains(&open),
        "a restated item is kept: {message}"
    );

    let partly = tool_op(&store, &head, 2_000, only_open(json!([waiting])));
    let message = refusal(&partly).1;
    assert!(
        message.contains(&later) && !message.contains(&waiting),
        "{message}"
    );

    let unknown = tool_op(
        &store,
        &head,
        2_000,
        only_open(json!([waiting, later, "it_missing"])),
    );
    let message = refusal(&unknown).1;
    assert!(message.contains("it_missing"), "{message}");

    // Emptying a lane keeps its own refusal.
    let emptied = tool_op(
        &store,
        &head,
        2_000,
        json!({"op":"lane","lane":{"id":lane_id,"title":"Threads","status":"","items":[]}}),
    );
    assert_eq!(refusal(&emptied).0, "lane_emptying_refused");

    // None of the refused ops changed anything.
    assert_eq!(items(&store, &id, &lane_id), before);
    assert_eq!(lane(&store, &id, &lane_id), before_lane);
    assert_eq!(scalar(&store, "SELECT op_seq FROM board"), seq);

    // Naming both open items in drop lets the op through; the done item goes silently.
    let replaced = applied(tool_op(
        &store,
        &head,
        3_000,
        only_open(json!([waiting, later])),
    ));
    assert_eq!(replaced["items"], json!([{"id":open,"text":"Open"}]));
    let after = items(&store, &id, &lane_id);
    assert_eq!(after.len(), 1);
    assert_eq!(after[0], before[0]);
    assert_eq!(lane(&store, &id, &lane_id).status, "changed");
}

#[test]
fn tool_lane_op_drops_only_named_items_when_items_is_omitted() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let peer = agent(&store, "peer", "peer", AgentRole::Head);
    let head = owner("owner");
    let created = four_item_lane(&store, &head, &peer);
    let lane_id = lane_id(&created);
    let before = items(&store, &id, lane_id);
    let open = &before[0];

    let result = applied(tool_op(
        &store,
        &head,
        5_000,
        json!({"op":"lane","lane":{"id":lane_id,"title":"Threads","status":"changed","drop":[open.id]}}),
    ));

    // The full records include item state, timestamps, and the wait and its age.
    assert_eq!(items(&store, &id, lane_id), before[1..]);
    let expected_summaries: Vec<_> = before[1..]
        .iter()
        .map(|item| json!({"id":item.id,"text":item.text}))
        .collect();
    assert_eq!(result["items"], json!(expected_summaries));
    assert_eq!(lane(&store, &id, lane_id).status, "changed");
    let changes = op_changes(&store, &id, result["seq"].as_i64().unwrap());
    assert!(matches!(
        changes.as_slice(),
        [Change::Lane { .. }, Change::Item { aspects, before: Some(item), after: None }]
        if *aspects == [ItemAspect::Dropped].into() && item == open
    ));
}

#[test]
fn tool_lane_op_refuses_unknown_drop_ids_when_items_is_omitted() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let peer = agent(&store, "peer", "peer", AgentRole::Head);
    let head = owner("owner");
    let created = four_item_lane(&store, &head, &peer);
    let lane_id = lane_id(&created);
    let before = items(&store, &id, lane_id);
    let before_lane = lane(&store, &id, lane_id);
    let seq = scalar(&store, "SELECT op_seq FROM board");

    let result = tool_op(
        &store,
        &head,
        5_000,
        json!({"op":"lane","lane":{"id":lane_id,"title":"Threads","status":"changed",
            "drop":[before[0].id,"it_missing"]}}),
    );

    let (code, message) = refusal(&result);
    assert_eq!(code, "validation");
    assert!(message.contains("it_missing"), "{message}");
    assert_eq!(items(&store, &id, lane_id), before);
    assert_eq!(lane(&store, &id, lane_id), before_lane);
    assert_eq!(scalar(&store, "SELECT op_seq FROM board"), seq);
}

#[test]
fn tool_lane_op_may_leave_out_done_items_and_restate_open_ones() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let peer = agent(&store, "peer", "peer", AgentRole::Head);
    let head = owner("owner");
    let created = four_item_lane(&store, &head, &peer);
    let lane_id = lane_id(&created).to_owned();
    let before = items(&store, &id, &lane_id);
    // Restating the open items by id or by text keeps them; only the done item
    // is left out, and nothing needs a drop.
    let replaced = applied(tool_op(
        &store,
        &head,
        2_000,
        json!({"op":"lane","lane":{"id":lane_id,"title":"Threads","status":"","items":[
            {"id":item_id(&created, 0),"text":"Open","state":"active"},
            {"text":"Waiting","state":"blocked","wait":{"ref":format!("peer:{peer}")}},
            {"text":"Later","state":"pending"}
        ]}}),
    ));
    assert_eq!(replaced["items"].as_array().unwrap().len(), 3);
    let after = items(&store, &id, &lane_id);
    assert_eq!(
        after
            .iter()
            .map(|item| item.id.as_str())
            .collect::<Vec<_>>(),
        [&before[0].id, &before[1].id, &before[3].id]
    );
    assert_eq!(after[1].wait, before[1].wait);
}

#[test]
fn owner_update_keeps_the_plain_replace_for_callers_other_than_the_agent_tool() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let peer = agent(&store, "peer", "peer", AgentRole::Head);
    let head = owner("owner");
    let created = four_item_lane(&store, &head, &peer);
    let lane_id = lane_id(&created).to_owned();
    let open = item_id(&created, 0).to_owned();
    // board_owner_update serves every caller except the agent's board tool:
    // leaving out open items there still drops them without a drop list.
    let replaced = replace(
        &store,
        &head,
        2_000,
        json!({"id":lane_id,"title":"Threads","status":"","items":[{"id":open,"text":"Open","state":"active"}]}),
    );
    assert_eq!(replaced["items"], json!([{"id":open,"text":"Open"}]));
    assert_eq!(items(&store, &id, &lane_id).len(), 1);
}

/// The agent tool's lane op merges an entry sent with an id over the stored item.
/// over the stored item. Closing a blocked item by id (`{id, state: "done"}`)
/// keeps the stored wait, so validation refuses the whole lane op with
/// "carries wait but state is not blocked". The item op drops the wait for any
/// state other than blocked, so the same change succeeds there.
#[test]
fn tool_lane_op_closes_a_blocked_item_by_id() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let created = replace(
        &store,
        &head,
        1_000,
        json!({"title":"Threads","status":"","items":[
            {"text":"Waiting","state":"blocked","wait":{"ref":"external:delivery"},"eta_ms":8000},
            {"text":"Next","state":"pending"}
        ]}),
    );
    let lane_id = lane_id(&created).to_owned();
    let before = items(&store, &id, &lane_id);
    let response = tool_op(
        &store,
        &head,
        2_000,
        json!({"op":"lane","lane":{"id":lane_id,"title":"Threads","status":"",
            "items":[{"id":before[0].id,"state":"done"},{"id":before[1].id}]}}),
    );
    assert!(
        response.get("result").is_some(),
        "closing a blocked item by id was refused: {response}"
    );
    let after = items(&store, &id, &lane_id);
    assert_eq!(after[0].state, BoardLaneItemState::Done);
    assert_eq!(after[0].wait, None);
}

/// Control for the repro above: the item op closes the same blocked item.
#[test]
fn item_op_closes_a_blocked_item() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let created = replace(
        &store,
        &head,
        1_000,
        json!({"title":"Threads","status":"","items":[
            {"text":"Waiting","state":"blocked","wait":{"ref":"external:delivery"},"eta_ms":8000}
        ]}),
    );
    let lane_id = lane_id(&created).to_owned();
    let before = items(&store, &id, &lane_id);
    applied(tool_op(
        &store,
        &head,
        2_000,
        json!({"op":"item","lane":lane_id,"item":before[0].id,"state":"done"}),
    ));
    let after = items(&store, &id, &lane_id);
    assert_eq!(after[0].state, BoardLaneItemState::Done);
    assert_eq!(after[0].wait, None);
}

#[test]
fn item_op_that_repeats_blocked_keeps_the_wait() {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let created = replace(
        &store,
        &head,
        1_000,
        json!({"title":"Threads","status":"","items":[
            {"text":"Waiting","state":"blocked","wait":{"ref":"external:delivery"},"eta_ms":8000},
            {"text":"Working","state":"active"}
        ]}),
    );
    let lane_id = lane_id(&created).to_owned();
    let before = items(&store, &id, &lane_id);
    applied(tool_op(
        &store,
        &head,
        2_000,
        json!({"op":"item","lane":lane_id,"item":before[0].id,"state":"blocked","eta_ms":9000}),
    ));
    let after = items(&store, &id, &lane_id);
    assert_eq!(after[0].state, BoardLaneItemState::Blocked);
    assert_eq!(after[0].wait, before[0].wait);
    assert_eq!(after[0].eta_ms, Some(9000));
    for (item, fields) in [
        // It has no wait to keep.
        (&before[1].id, json!({"state":"blocked"})),
        // Taking the wait away contradicts the state.
        (&before[0].id, json!({"state":"blocked","wait":null})),
    ] {
        let mut request = json!({"op":"item","lane":lane_id,"item":item});
        for (name, value) in fields.as_object().unwrap() {
            request[name] = value.clone();
        }
        let refused = tool_op(&store, &head, 3_000, request);
        assert!(refusal(&refused).1.contains("a blocked item"), "{refused}");
    }
    assert_eq!(items(&store, &id, &lane_id), after);
}

/// A board with the lane an item op names, a second live lane, and a retired
/// lane, each holding one open item. Returns the head and the three lane
/// results as the lane op replied them.
fn three_lane_board(store: &AlfonsoCoreStore) -> (RoomIdentity, Value, Value, Value) {
    agent(store, "owner", "owner", AgentRole::Head);
    let head = owner("owner");
    let named = replace(
        store,
        &head,
        1_000,
        json!({"title":"Named","status":"","items":[{"text":"Here","state":"active"}]}),
    );
    let other = replace(
        store,
        &head,
        1_100,
        json!({"title":"Other","status":"","items":[{"text":"There","state":"active"}]}),
    );
    let retired = replace(
        store,
        &head,
        1_200,
        json!({"title":"Codemode","status":"","items":[{"text":"Gone","state":"active"}]}),
    );
    applied(op(
        store,
        &head,
        1_300,
        json!({"op":"retire_lane","id":lane_id(&retired)}),
    ));
    (head, named, other, retired)
}

fn refusal_message(response: &Value) -> &str {
    assert_eq!(response["refused"]["code"], "unknown_block", "{response}");
    response["refused"]["message"].as_str().unwrap()
}

/// An item's id is enough: it changes that item, whichever lane the op names, if any.
#[test]
fn item_op_with_an_items_id_finds_it_in_any_live_lane() {
    let store = boot();
    let (head, named, other, _) = three_lane_board(&store);
    let id = item_id(&other, 0);
    for (at, lane, state) in [
        (2_000, Some(lane_id(&named)), "done"),
        (2_100, Some("ln_0000000000000000"), "pending"),
        (2_200, None, "active"),
    ] {
        let mut request = json!({"op":"item","item":id,"state":state,"reopen":true});
        if let Some(lane) = lane {
            request["lane"] = json!(lane);
        }
        applied(op(&store, &head, at, request));
        let there = items(&store, "ag_owner", lane_id(&other));
        assert_eq!(json!(there[0].state), state);
        let here = items(&store, "ag_owner", lane_id(&named));
        assert_eq!(
            json!(here[0].state),
            "active",
            "the named lane stays as it is"
        );
    }
    let refused = op(
        &store,
        &head,
        2_300,
        json!({"op":"item","item":"There","state":"done"}),
    );
    let message = refusal_message(&refused);
    assert!(
        message.contains("named by its text also needs its lane"),
        "{message}"
    );
}

#[test]
fn item_op_naming_an_item_in_a_retired_lane_says_the_lane_is_retired() {
    let store = boot();
    let (head, named, _, retired) = three_lane_board(&store);
    let refused = op(
        &store,
        &head,
        2_000,
        json!({"op":"item","lane":lane_id(&named),"item":item_id(&retired, 0),"state":"done"}),
    );
    let message = refusal_message(&refused);
    assert!(message.contains("has no item"), "{message}");
    assert!(message.contains("retired lane \"Codemode\""), "{message}");
    assert!(message.contains(lane_id(&retired)), "{message}");
    assert!(message.contains("add_item"), "{message}");
}

#[test]
fn item_op_naming_a_retired_lane_title_points_at_the_item_there() {
    let store = boot();
    let (head, _, _, retired) = three_lane_board(&store);
    let refused = op(
        &store,
        &head,
        2_000,
        json!({"op":"item","lane":"Codemode","item":item_id(&retired, 0),"state":"done"}),
    );
    let message = refusal_message(&refused);
    assert!(message.contains("no live lane matches"), "{message}");
    assert!(message.contains("retired lane \"Codemode\""), "{message}");
    assert!(message.contains(lane_id(&retired)), "{message}");
}

#[test]
fn item_op_naming_an_id_off_the_board_says_no_lane_holds_it() {
    let store = boot();
    let (head, named, _, _) = three_lane_board(&store);
    let refused = op(
        &store,
        &head,
        2_000,
        json!({"op":"item","lane":lane_id(&named),"item":"it_0000000000000000","state":"done"}),
    );
    let message = refusal_message(&refused);
    assert!(message.contains("has no item"), "{message}");
    assert!(
        message.contains("no lane on your board, retired lanes included"),
        "{message}"
    );
}

const EXTERNAL_FLOW: &str = "installed-directly";

fn external_flow_lane() -> Value {
    json!({"title": "Waits", "status": "", "items": [
        {"text": "Ship it", "state": "blocked",
         "wait": {"on": "the daily flow", "ref": format!("flow:{EXTERNAL_FLOW}")}},
        {"text": "Write notes", "state": "active"},
    ]})
}

fn external_status_wait() -> (AlfonsoCoreStore, String, Value, i64) {
    let store = boot();
    let id = agent(&store, "owner", "owner", AgentRole::Head);
    store
        .commit_flow_status_with_authority(
            EXTERNAL_FLOW,
            &id,
            &json!(["sink.status", EXTERNAL_FLOW, id, 2]).to_string(),
            &"0".repeat(64),
            2,
            9,
            || Ok(json!({"disposition": "published", "accepted_revision": 2})),
            crate::flow_install::FlowSinkAuthority::Basal {
                agent_id: Some(&id),
                code_hash: None,
                basal_owned_scope: true,
            },
        )
        .unwrap();
    let receipt_at = scalar(&store, "SELECT created_at FROM flow_sink_receipt");
    let created = replace(&store, &owner("owner"), 10, external_flow_lane());
    (store, id, created, receipt_at)
}

fn age_out_status_receipt(store: &AlfonsoCoreStore, receipt_at: i64) {
    store
        .prune_reply_receipts(
            receipt_at + crate::reply_receipt_retention::FLOW_SINK_RECEIPT_REPLAY_WINDOW_MS + 1,
        )
        .unwrap();
    assert_eq!(
        scalar(store, "SELECT count(*) FROM flow_sink_receipt"),
        0,
        "the status receipt is past its replay window"
    );
}

fn wait_ref_state(store: &AlfonsoCoreStore, agent: &str) -> Value {
    let (_, board) = store.board_agent_state_with_change_seq(agent, 100).unwrap();
    let board = serde_json::to_value(board).unwrap();
    board["laneBlocks"][0]["items"][0]["wait"]["ref_state"].clone()
}

#[test]
fn unchanged_external_flow_wait_survives_status_receipt_retention() {
    let (store, id, _, receipt_at) = external_status_wait();
    let caller = owner("owner");
    assert_eq!(wait_ref_state(&store, &id), json!("pending"));
    // Control: the same restatement applies while the receipt is kept.
    replace(&store, &caller, 11, external_flow_lane());

    age_out_status_receipt(&store, receipt_at);
    let state = wait_ref_state(&store, &id);
    let mut finish = external_flow_lane();
    finish["items"][1]["state"] = json!("done");
    let reply = op(&store, &caller, 12, json!({"op": "lane", "lane": finish}));
    assert!(
        reply.get("result").is_some() && state == json!("pending"),
        "unchanged external flow wait after receipt retention: ref_state={state} reply={reply}"
    );
}

#[test]
fn agent_tool_lane_op_inherits_external_flow_wait_after_status_receipt_retention() {
    let (store, id, created, receipt_at) = external_status_wait();
    let caller = owner("owner");
    let lane = lane_id(&created).to_owned();
    let (waiting, other) = (
        item_id(&created, 0).to_owned(),
        item_id(&created, 1).to_owned(),
    );
    // Control: an id-only restatement through the agent's own board tool applies
    // while the receipt is kept. The blocked item inherits its stored wait.
    applied(tool_op(
        &store,
        &caller,
        11,
        json!({"op": "lane", "lane": {"id": lane, "title": "Waits", "status": "",
            "items": [{"id": waiting}, {"id": other}]}}),
    ));

    age_out_status_receipt(&store, receipt_at);
    // The agent only marks the other item done; the blocked item is named by id.
    let reply = tool_op(
        &store,
        &caller,
        12,
        json!({"op": "lane", "lane": {"id": lane, "title": "Waits", "status": "",
            "items": [{"id": waiting}, {"id": other, "state": "done"}]}}),
    );
    assert!(
        reply.get("result").is_some(),
        "agent tool lane op after receipt retention: {reply}"
    );
    assert_eq!(wait_ref_state(&store, &id), json!("pending"));
}

/// Another Fonso's open question to the person can't end a wait here. The refusal names
/// what can; a wait that is already on the board isn't in the way of a later write.
#[test]
fn a_new_wait_on_a_question_that_another_fonso_filed_names_its_item_instead() {
    let store = boot();
    let me = agent(&store, "me", "ses-me", AgentRole::Head);
    let filer = agent(&store, "filer", "ses-filer", AgentRole::Head);
    let head = owner("ses-me");
    store
        .with_board_write_for_test(|c| {
            for (id, session, asker) in [("ask_mine", "ses-me", &me), ("ask_theirs", "ses-filer", &filer)] {
                c.execute(
                    "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,asked_at)
                     VALUES(?1,'user',?2,?3,'Which one?',1000)",
                    params![id, session, asker],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let wait =
        |ask: &str| json!({"text":ask, "state":"blocked", "wait":{"ref":format!("ask:{ask}")}});
    let refused = |response: Value| {
        let message = response["refused"]["message"].as_str();
        message.unwrap_or_else(|| panic!("{response}")).to_owned()
    };

    let lane = replace(
        &store,
        &head,
        1_000,
        json!({"title":"Mine","status":"","items":[wait("ask_mine")]}),
    );
    let add = json!({"op":"add_item", "lane":lane_id(&lane), "item":wait("ask_theirs")});
    let message = refused(op(&store, &head, 1_001, add.clone()));
    assert!(message.contains(&format!("peer:{filer}")), "{message}");

    let theirs = replace(
        &store,
        &owner("ses-filer"),
        1_002,
        json!({"title":"Theirs","status":"","items":[wait("ask_theirs")]}),
    );
    let message = refused(op(&store, &head, 1_003, add));
    assert!(
        message.contains(&format!("item:{filer}/{}", item_id(&theirs, 0))),
        "{message}"
    );

    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE board_item SET wait_ref='ask:ask_theirs' WHERE agent=?1",
                [&me],
            )
        })
        .unwrap();
    let kept = json!({"id":lane_id(&lane), "title":"Mine", "status":"on it", "items":[wait("ask_theirs")],
        "drop":[item_id(&lane, 0)]});
    replace(&store, &head, 1_004, kept);
}

/// The board knows an automation that a Fonso wrote itself only once it delivered, or once
/// Automations named its author. Another Fonso still can't wait on it.
#[test]
fn a_wait_on_an_own_automation_is_taken_once_its_author_is_known() {
    let store = boot();
    let me = agent(&store, "me", "ses-me", AgentRole::Head);
    agent(&store, "other", "ses-other", AgentRole::Head);
    let lane = json!({"title":"Garden","status":"","items":[
        {"text":"Seeds arrive", "state":"blocked", "wait":{"ref":"flow:seed-watch"}}]});
    let write = |session: &str, now: i64| {
        let input = json!({"ops":[{"op":"lane", "lane":lane.clone()}], "now":now});
        let input: BoardUpdateInput = serde_json::from_value(input).unwrap();
        store.board_owner_update(&owner(session), &input).unwrap()
    };
    let unknown = || {
        let flows = vec!["seed-watch".to_owned()];
        store.flows_unknown_to_board(&me, flows).unwrap()
    };

    let refused = write("ses-me", 1_000);
    assert_eq!(
        refused.results[0]["refused"]["code"], "board_wait_flow_not_owned",
        "{refused:?}"
    );
    assert_eq!(unknown(), ["seed-watch"]);

    store.note_own_flow(&me, "seed-watch").unwrap();
    assert!(unknown().is_empty());
    assert_eq!(write("ses-me", 1_001).refused_count, 0);
    assert_eq!(write("ses-other", 1_002).refused_count, 1);
}
