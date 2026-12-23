use super::*;

fn post(text: &str) -> RoomBoardPost {
    RoomBoardPost {
        room: "room".into(),
        seq: 1,
        text: text.into(),
        has_hash: matching::has_hash(text),
        author_agent: None,
        recipients: vec!["a-seated-agent".into()],
    }
}

#[test]
fn room_board_proposals_without_id_shaped_tokens_never_look_up_a_board() {
    let post = post(
        "KEEP build 1234567 abcdefa _a1234567 caféa123456 xA123456 123456a_z 12345a \
                     a1234567890123456789012345678901234567890",
    );
    assert!(!post.needs_module_catalog());
    let proposals = post
        .proposals::<std::convert::Infallible>(&[], |_| panic!("a board read was attempted"))
        .unwrap();
    assert!(proposals.is_empty());
}

fn item(text: &str, follow_up: Option<&str>) -> Item {
    Item {
        id: "item".into(),
        lane: "lane".into(),
        text: text.into(),
        follow_up: follow_up.map(Into::into),
    }
}

/// The module, new build and old build of a `Match::Newer`.
fn newer(post: &PostBuilds<'_>, item: &Item) -> Option<[String; 3]> {
    match post.compare(item, true)? {
        Match::Newer { module, id, old } => Some([module.into(), id.into(), old]),
        Match::Same { id } => panic!("expected no shared hash, got `{id}`"),
    }
}

#[test]
fn room_board_proposals_only_repoint_to_an_unambiguous_build() {
    let older = item("routing build c123456", None);
    assert_eq!(
        newer(
            &PostBuilds::new("KEEP routing `a123456`, routing `A123456bcd`", &[]),
            &older
        ),
        Some(["striatum".into(), "a123456bcd".into(), "c123456".into()])
    );
    let ambiguous = PostBuilds::new("KEEP routing `a123456`, routing `b123456`", &[]);
    assert_eq!(newer(&ambiguous, &older), None);
    assert!(matches!(
        ambiguous.compare(&item("routing build b123456", None), true),
        Some(Match::Same { id: "b123456" })
    ));
    assert_eq!(
        newer(
            &PostBuilds::new("KEEP routing `a123456`, and `b123456`", &[]),
            &item("routing build b123456", None)
        ),
        Some(["striatum".into(), "a123456".into(), "b123456".into()]),
        "the bare second hash cannot match or make the named build ambiguous"
    );
}

#[test]
fn room_board_proposals_ignore_a_module_the_post_only_mentions() {
    // The post is addressed to AFT and also talks about AFT's tools, but its
    // build belongs to prefrontal, not to AFT.
    let text = "@AFT prefrontal hotfix `a111111111` is placed. AFT's readers can now set \
                `color: \"green\"`, so the AFT weather card shows leaves.";
    let post = post(text);
    assert!(post.needs_module_catalog());
    let post_builds = PostBuilds::new(text, &["aft", "prefrontal-core"]);
    assert_eq!(
        newer(&post_builds, &item("prefrontal-core `a123456`", None)),
        Some(["prefrontal".into(), "a111111111".into(), "a123456".into()])
    );
    for item in [
        item("AFT weather card shows rain twice, see b2222222", None),
        item("AFT `b2222222` waters the wrong garden bed", None),
        item(
            "Chat Views hides AFT's picture",
            Some("Recheck on aft at d4444444"),
        ),
    ] {
        assert_eq!(newer(&post_builds, &item), None, "{}", item.text);
    }
}

#[test]
fn room_board_proposals_repoint_an_item_tied_to_the_same_module() {
    let text = "AFT `c3333333` is placed";
    let post_builds = PostBuilds::new(text, &["aft"]);
    let expected = Some(["aft".into(), "c3333333".into(), "b2222222".into()]);
    assert_eq!(
        newer(&post_builds, &item("Wait for AFT `b2222222`", None)),
        expected
    );
    assert_eq!(
        newer(
            &post_builds,
            &item("Weather card colors", Some("Ships in AFT card b2222222"))
        ),
        expected
    );
    // The item names AFT and a hash, but not AFT's build.
    assert_eq!(
        newer(&post_builds, &item("AFT weather card; see b2222222", None)),
        None
    );
}

#[test]
fn room_board_proposals_give_each_module_only_its_own_build() {
    let text = "Placed: AFT `c3333333` and Voice and Media **`e555555`**, \
                Spending Tracker card `f6666666`, Agent Coordination `a111111111`.";
    let post_builds = PostBuilds::new(text, &["aft", "colliculus", "prefrontal-core"]);
    for (text, module, build, old) in [
        (
            "Voice and Media `a7777777` trims photos",
            "colliculus",
            "e555555",
            "a7777777",
        ),
        ("Check AFT build b2222222", "aft", "c3333333", "b2222222"),
        (
            "spending tracker is `b8888888`",
            "astrocyte",
            "f6666666",
            "b8888888",
        ),
        (
            "ck-prefrontal-core build `a123456`",
            "prefrontal",
            "a111111111",
            "a123456",
        ),
    ] {
        assert_eq!(
            newer(&post_builds, &item(text, None)),
            Some([module.into(), build.into(), old.into()]),
            "{text}"
        );
    }
}

#[test]
fn room_board_proposals_never_read_an_addressee_as_a_build_subject() {
    for text in [
        "@AFT `c3333333` is placed",
        "@**AFT** `c3333333` is placed",
        "@AFT build `c3333333` is placed",
    ] {
        assert!(PostBuilds::new(text, &["aft"]).is_empty(), "{text}");
    }
}

#[test]
fn room_board_proposals_infer_only_the_explicit_build_field_of_a_card() {
    for heading in ["Placement card: **ck-aft**", "KEEP AFT (`ck-aft`)"] {
        let text = format!("{heading}\nBuild: `c3333333`\nPrecondition: `b2222222`");
        assert_eq!(
            newer(
                &PostBuilds::new(&text, &["aft"]),
                &item("Check AFT `b2222222`", None)
            ),
            Some(["aft".into(), "c3333333".into(), "b2222222".into()])
        );
    }
    for text in [
        "Placement card: AFT\nPrecondition: `b2222222`",
        "Placement card: AFT. Precondition: `b2222222`",
        "Placement card: AFT; `b2222222`",
    ] {
        assert!(PostBuilds::new(text, &["aft"]).is_empty(), "{text}");
    }
}

#[test]
fn room_board_proposals_resolve_item_names_against_the_full_catalog() {
    let post = PostBuilds::new("Placed tracker `c9999999`", &["tracker"]);
    assert_eq!(
        newer(&post, &item("Check Spending Tracker `d1111111`", None)),
        None,
        "the catalog ID tracker can't claim the product name Spending Tracker"
    );
}

#[test]
fn room_board_proposals_match_an_attributed_hash_outside_placement_posts() {
    let post = post("Verified `ck-aft` build `c3333333`");
    assert!(post.needs_module_catalog());
    let proposals = post
        .proposals::<std::convert::Infallible>(&["aft"], |_| {
            Ok(vec![item("Check AFT `c333333`", None)])
        })
        .unwrap();
    assert!(proposals["a-seated-agent"][0].1.contains("as your item"));
}

#[test]
fn room_board_proposals_open_item_query_seeks_live_lanes_and_their_items() {
    let dir = crate::ScratchDir::new("room-board-query-plan");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "room-board-query-plan",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let plan = store
        .with_read(|c| {
            let mut query = c.prepare(&format!("EXPLAIN QUERY PLAN {OPEN_ITEMS}"))?;
            let rows = query.query_map(["an-agent"], |r| r.get::<_, String>(3))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert!(
        plan.iter()
            .any(|row| row.contains("SEARCH l USING INDEX board_live_lane_position (agent=?)")),
        "{plan:?}"
    );
    assert!(
        plan.iter().any(|row| row
            .contains("SEARCH i USING INDEX board_item_lane_position (agent=? AND lane_id=?)")),
        "{plan:?}"
    );
    assert!(!plan.iter().any(|row| row.contains("SCAN")), "{plan:?}");
}
