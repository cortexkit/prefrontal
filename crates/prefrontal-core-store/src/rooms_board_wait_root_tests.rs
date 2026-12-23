use super::*;
use prefrontal_core::rooms::BoardLaneWaitRootKind as Kind;

fn cross_owner_fixture() -> (ScratchDir, AlfonsoCoreStore, RoomIdentity, RoomIdentity) {
    let (dir, store, owner) = fixture();
    let peer = RoomIdentity::new("opencode", "wait-peer-session");
    store
        .seed_board_agent_for_tests("wait-peer", &peer, AgentRole::Head)
        .unwrap();
    post_own_wait_items(
        &store,
        &owner,
        vec![own_wait_item("source", "item:wait-peer/first")],
        1_000,
    );
    (dir, store, owner, peer)
}

#[test]
fn board_wait_root_distinguishes_stops_after_the_first_hop() {
    let (_dir, store, owner, peer) = cross_owner_fixture();
    for (state, kind) in [
        ("pending", Kind::Peer),
        ("done", Kind::Ended),
        ("absent", Kind::Unresolved),
    ] {
        let mut items = vec![own_wait_item("first", "item:wait-peer/last")];
        if state != "absent" {
            items.push(json!({"id":"last","text":"Terminal item","state":state}));
        }
        post_own_wait_items(&store, &peer, items, 2_000);
        let item = due_item(&store, &owner);
        // Only a chain that ends at a pending item without an ETA inherits the
        // six-hour no-ETA due time; a done or missing end gives no default.
        let expected_eta = (state == "pending").then_some(21_601_000);
        assert_eq!(item.eta_ms, expected_eta, "{state}");
        let wait = item.wait.unwrap();
        assert_eq!(wait.ref_state, BoardLaneRefState::Pending);
        let root = wait.root.unwrap();
        assert_eq!(root.kind, kind);
        assert_eq!(root.r#ref, "item:wait-peer/last");
        assert_eq!(root.agent_id.as_deref(), Some("wait-peer"));
        assert_eq!(root.since_ms, 1_000);
    }
}

#[test]
fn board_unknown_item_wait_manual_eta_still_wins() {
    let (_dir, store, owner, _peer) = cross_owner_fixture();
    let mut unknown = own_wait_item("source", "item:wait-peer/first");
    unknown["eta_ms"] = json!(2_500);
    post_own_wait_items(&store, &owner, vec![unknown], 2_000);
    let item = due_item(&store, &owner);
    assert_eq!(item.eta_ms, Some(2_500));
    assert_eq!(item.eta_source, Some(BoardEtaSource::Manual));
    assert_eq!(item.wait.unwrap().ref_state, BoardLaneRefState::Unknown);
}

#[test]
fn board_wait_root_obeys_cross_owner_cycle_and_depth_guards() {
    let (_dir, store, owner, peer) = cross_owner_fixture();
    let cycle = own_wait_item("first", "item:reader-agent/source");
    post_own_wait_items(&store, &peer, vec![cycle], 2_000);
    let item = due_item(&store, &owner);
    assert!(item.wait.unwrap().root.is_none());
    assert_eq!(item.eta_ms, None);

    for (target_count, reaches_leaf) in [(64, true), (65, false)] {
        let id = |position| {
            if position == 0 {
                "first".into()
            } else {
                format!("link-{position}")
            }
        };
        let mut items = (0..target_count - 1)
            .map(|position| {
                own_wait_item(
                    &id(position),
                    &format!("item:wait-peer/{}", id(position + 1)),
                )
            })
            .collect::<Vec<_>>();
        items.push(own_wait_item(
            &id(target_count - 1),
            "external:Release notice",
        ));
        post_own_wait_items(&store, &peer, items, 3_000);
        let root = due_item(&store, &owner).wait.unwrap().root;
        assert_eq!(
            root.map(|root| root.kind),
            reaches_leaf.then_some(Kind::External)
        );
    }
}
