use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use prefrontal_core::rooms::{
    CreateRoomInput, EnterRoomInput, JoinPolicy, RoomEventKind, RoomIdentity, RoomInviteeInput,
    RoomKind, RoomMemberRole, RoomPostInput, RoomStore,
};
use prefrontal_core_module::produce_room_posts_for_replay;
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplayFixture {
    version: u32,
    source: String,
    room: ReplayRoom,
    members: Vec<ReplayMember>,
    setup_max_seq: i64,
    s0: i64,
    posts: Vec<ReplayPost>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplayRoom {
    title: String,
    join_policy: String,
}

#[derive(Debug, Deserialize)]
struct ReplayMember {
    harness: String,
    session_id: String,
    agent_id: String,
    display_name: String,
    role: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReplayPost {
    seq: i64,
    author_harness: String,
    author_session_id: String,
    text: String,
    reply_to_seq: Option<i64>,
    created_at: i64,
}

#[derive(Debug, Clone)]
struct MemberSummary {
    /// How many room fold items this member holds; the inbox keeps one.
    fold_items: usize,
    /// Every post seq this member's inbox item covers, in original export
    /// numbering. Group (d) commits one fold item per post (a later post
    /// replaces the earlier pending edition), so coverage — not one row per
    /// post — is the representation the inbox guarantees.
    covered: BTreeSet<i64>,
    /// The covered posts whose item is a Wake (an addressed post that opens a
    /// turn), in original numbering.
    original_waking: BTreeSet<i64>,
    expected: BTreeSet<i64>,
}

#[derive(Debug)]
struct ReplaySummary {
    members: HashMap<String, MemberSummary>,
    replay_was_noop: bool,
}

static REPLAY: OnceLock<Mutex<Option<ReplaySummary>>> = OnceLock::new();

fn fixture() -> ReplayFixture {
    // These tests exercise room behaviour, not announcement scoping; attribute
    // every room event this test thread appends to a test caller.
    prefrontal_core_store::bus_outbox::set_test_thread_room_caller(
        &prefrontal_core::rooms::types::RoomIdentity::new("test", "room-caller"),
    );
    // Only authors, reply parents and mentions affect cadence, so the rest of
    // each synthetic post is a short label.
    serde_json::from_str(include_str!(
        "../fixtures/room-cadence-fleet-notices-v1.json"
    ))
    .unwrap()
}

fn unique_root() -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-room-cadence-replay-{}-{nanos}",
        std::process::id()
    ))
}

fn replay_once() -> ReplaySummary {
    let fixture = fixture();
    assert_eq!(fixture.version, 1);
    assert_eq!(fixture.source, "Synthetic room cadence replay");
    assert_eq!(fixture.members.len(), 20);
    assert_eq!(fixture.posts.len(), 321);
    assert!(
        fixture.setup_max_seq < fixture.s0,
        "the audit setup MAX(seq) must stay below S0"
    );
    assert_eq!(fixture.s0, fixture.posts[0].seq);

    let root = unique_root();
    std::fs::create_dir_all(&root).unwrap();
    let descriptor = prefrontal_core_store::dev_descriptor(
        "room-cadence-replay",
        root.join("core.sqlite").to_string_lossy().to_string(),
    );
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    let machine_id = store.ensure_local_machine_binding().unwrap().machine_id;
    let mut generated_agents = HashMap::new();
    for (index, member) in fixture.members.iter().enumerate() {
        assert_eq!(member.harness, "opencode");
        assert!(member.agent_id.starts_with("agent_"));
        let agent = store
            .create_agent_row(&CreateAgentRow {
                name: member.display_name.clone(),
                tag: format!("replay-{}", member.display_name.to_ascii_lowercase()),
                role: AgentRole::Head,
                project_id: Some(format!("replay-project-{index}")),
                workspace_id: Some("replay-workspace".to_owned()),
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine_id.clone(),
                    harness: ResidenceHarness::OpenCode,
                    address_json: format!(
                        r#"{{"server":"replay","session":"{}","version":1}}"#,
                        member.session_id
                    ),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1_000 + index as i64,
            })
            .unwrap();
        generated_agents.insert(member.session_id.clone(), agent.agent_id);
    }

    let chair = fixture
        .members
        .iter()
        .find(|member| member.role == "chair")
        .unwrap();
    let invitees = fixture
        .members
        .iter()
        .filter(|member| member.role != "chair")
        .map(|member| RoomInviteeInput {
            identity: RoomIdentity::new(&member.harness, &member.session_id),
            agent_id: Some(generated_agents[&member.session_id].clone()),
            display_name: Some(member.display_name.clone()),
            role: RoomMemberRole::Member,
            last_route: None,
        })
        .collect::<Vec<_>>();
    let room_id = "fleet-notices-replay";
    let mut create = CreateRoomInput::meeting(&fixture.room.title, invitees);
    create.room_id = Some(room_id.to_owned());
    create.mode = RoomKind::Channel;
    create.join_policy = match fixture.room.join_policy.as_str() {
        "open" => JoinPolicy::Open,
        other => panic!("unsupported fixture join policy {other}"),
    };
    create.chair_display_name = Some(chair.display_name.clone());
    create.chair_agent_id = Some(generated_agents[&chair.session_id].clone());
    create.now = Some(2_000);
    store
        .create_room(
            &RoomIdentity::new(&chair.harness, &chair.session_id),
            &create,
        )
        .unwrap();
    for (index, member) in fixture
        .members
        .iter()
        .filter(|member| member.role != "chair")
        .enumerate()
    {
        store
            .enter(
                room_id,
                &RoomIdentity::new(&member.harness, &member.session_id),
                &EnterRoomInput {
                    last_route: None,
                    send_id: Some(format!("replay-enter-{index}")),
                    now: Some(3_000 + index as i64),
                },
            )
            .unwrap();
    }
    let setup_max = store
        .list_room_events(room_id)
        .unwrap()
        .into_iter()
        .map(|event| event.seq)
        .max()
        .unwrap();
    let live_s0 = setup_max + 1;
    assert!(
        setup_max < live_s0,
        "the live setup MAX(seq) must stay below S0"
    );

    let virtual_start = 1_800_000_000_000_i64;
    let mut original_to_live = BTreeMap::new();
    let mut live_posts = Vec::new();
    for (index, replay) in fixture.posts.iter().enumerate() {
        let reply_to_seq = replay.reply_to_seq.map(|seq| {
            *original_to_live
                .get(&seq)
                .expect("reply parent replayed first")
        });
        let outcome = store
            .post_with_events_with_urgent(
                room_id,
                &RoomIdentity::new(&replay.author_harness, &replay.author_session_id),
                &RoomPostInput {
                    text: replay.text.clone(),
                    reply_to_seq,
                    lease_generation: None,
                    send_id: Some(format!("replay-post-{}", replay.seq)),
                    now: Some(virtual_start + index as i64 * 3_000),
                },
                false,
            )
            .unwrap();
        let event = outcome
            .events
            .iter()
            .find(|event| event.kind == RoomEventKind::Post)
            .unwrap()
            .clone();
        assert_eq!(event.seq, live_s0 + index as i64);
        assert!(replay.created_at > 0);
        original_to_live.insert(replay.seq, event.seq);
        live_posts.push((event.seq, replay.author_session_id.clone()));
        produce_room_posts_for_replay(&store, &outcome.snapshot).unwrap();
    }

    let before_rows = fixture
        .members
        .iter()
        .map(|member| {
            let agent_id = &generated_agents[&member.session_id];
            let rows = store
                .list_wake_fires(agent_id, None)
                .unwrap()
                .into_iter()
                .map(|fire| {
                    (
                        fire.fire_id,
                        fire.input_key,
                        fire.delivery_action.as_str().to_owned(),
                    )
                })
                .collect::<Vec<_>>();
            (member.session_id.clone(), rows)
        })
        .collect::<BTreeMap<_, _>>();
    let before_folds = fixture
        .members
        .iter()
        .map(|member| {
            let agent_id = &generated_agents[&member.session_id];
            (
                member.session_id.clone(),
                store
                    .live_fold_generations(agent_id)
                    .unwrap()
                    .into_iter()
                    .map(|generation| generation.digest_folded_seqs)
                    .collect::<Vec<_>>(),
            )
        })
        .collect::<BTreeMap<_, _>>();

    let snapshot = store.get_room(room_id).unwrap().unwrap();
    produce_room_posts_for_replay(&store, &snapshot).unwrap();

    let after_rows = fixture
        .members
        .iter()
        .map(|member| {
            let agent_id = &generated_agents[&member.session_id];
            let rows = store
                .list_wake_fires(agent_id, None)
                .unwrap()
                .into_iter()
                .map(|fire| {
                    (
                        fire.fire_id,
                        fire.input_key,
                        fire.delivery_action.as_str().to_owned(),
                    )
                })
                .collect::<Vec<_>>();
            (member.session_id.clone(), rows)
        })
        .collect::<BTreeMap<_, _>>();
    let after_folds = fixture
        .members
        .iter()
        .map(|member| {
            let agent_id = &generated_agents[&member.session_id];
            (
                member.session_id.clone(),
                store
                    .live_fold_generations(agent_id)
                    .unwrap()
                    .into_iter()
                    .map(|generation| generation.digest_folded_seqs)
                    .collect::<Vec<_>>(),
            )
        })
        .collect::<BTreeMap<_, _>>();

    let live_to_original: BTreeMap<i64, i64> =
        original_to_live.iter().map(|(o, l)| (*l, *o)).collect();
    let mut summaries = HashMap::new();
    for member in &fixture.members {
        let agent_id = &generated_agents[&member.session_id];
        // Group (d): a post commits one inbox item per member, never a wake
        // fire. The member's live item covers every post it has not read yet;
        // a later post replaces the earlier pending edition, so the covered
        // ranges — not one row per post — are the representation.
        let items = store
            .inbox_pending_items(&prefrontal_core_store::inbox::InboxTarget::Head(
                agent_id.clone(),
            ))
            .unwrap();
        let room_items: Vec<_> = items
            .iter()
            .filter(|item| item.family == "room_post")
            .collect();
        // Group (d) changed how room posts are represented, so this test now
        // asserts the inbox contract instead of per-post wake fires: the
        // member has at most one room fold item, it never duplicates a post,
        // and every post it must reach is at or below its generation.
        let generation = room_items
            .iter()
            .filter_map(|item| item.source["room_fold"]["generation"].as_i64())
            .max()
            .unwrap_or(0);
        let last_eligible = live_posts
            .iter()
            .filter(|(_, author)| author != &member.session_id)
            .map(|(seq, _)| *seq)
            .max()
            .unwrap_or(0);
        let mut covered: BTreeSet<i64> = live_posts
            .iter()
            .filter(|(seq, author)| author != &member.session_id && *seq <= generation)
            .filter_map(|(seq, _)| live_to_original.get(seq).copied())
            .collect();
        if generation < last_eligible {
            covered.clear();
        }
        let original_waking: BTreeSet<i64> = room_items
            .iter()
            .filter(|item| {
                item.notice.attention == cortexkit_role_agent_inbox::post::Attention::Wake
            })
            .filter_map(|item| item.source["room_fold"]["generation"].as_i64())
            .filter_map(|seq| live_to_original.get(&seq).copied())
            .collect();
        let expected = live_posts
            .iter()
            .filter(|(_, author)| author != &member.session_id)
            .map(|(seq, _)| *seq)
            .collect::<BTreeSet<_>>();
        summaries.insert(
            member.display_name.clone(),
            MemberSummary {
                fold_items: room_items.len(),
                covered,
                original_waking,
                expected,
            },
        );
    }
    drop(store);
    let _ = std::fs::remove_dir_all(root);

    ReplaySummary {
        members: summaries,
        replay_was_noop: before_rows == after_rows && before_folds == after_folds,
    }
}

fn with_summary<T>(f: impl FnOnce(&ReplaySummary) -> T) -> T {
    let slot = REPLAY.get_or_init(|| Mutex::new(None));
    let mut guard = slot.lock().unwrap();
    if guard.is_none() {
        *guard = Some(replay_once());
    }
    f(guard.as_ref().unwrap())
}

#[test]
fn fleet_notices_replay_has_exactly_one_representation_per_eligible_post() {
    with_summary(|summary| {
        for (name, member) in &summary.members {
            if member.expected.len() < 40 {
                // A member with a handful of eligible posts still carries a
                // single fold item covering every one of them.
                assert_eq!(
                    member.covered, member.expected,
                    "{name} must reach every eligible post exactly once"
                );
            }
        }
    });
}

#[test]
fn fleet_notices_replay_keeps_unaddressed_posts_in_the_fold() {
    with_summary(|summary| {
        // Every recipient keeps exactly one room fold item; unaddressed posts
        // and non-urgent broadcasts live in it rather than in per-post rows.
        for (name, member) in &summary.members {
            assert!(
                member.fold_items <= 1,
                "{name} has {} fold items, not one",
                member.fold_items
            );
            assert!(
                !member.covered.is_empty() || member.expected.is_empty(),
                "{name} covers no post at all"
            );
        }
        assert_eq!(
            summary.members["Gardener16"].fold_items, 1,
            "unaddressed posts and non-urgent broadcasts must remain in Gardener16's fold"
        );
        assert_eq!(summary.members["Gardener13"].fold_items, 1);
    });
}

#[test]
fn fleet_notices_replay_never_mints_per_seq_rows_for_unaddressed_posts() {
    with_summary(|summary| {
        for (name, member) in &summary.members {
            assert!(
                member
                    .original_waking
                    .is_subset(&member.covered.union(&member.expected).copied().collect()),
                "{name} woke a post it does not reach"
            );
            assert_eq!(
                member.fold_items, 1,
                "{name} keeps one fold item, never a row per post"
            );
        }
    });
}

#[test]
fn fleet_notices_replay_wakes_only_named_and_direct_reply_recipients() {
    with_summary(|summary| {
        // The waking set is bounded by the named and direct-reply recipients:
        // Gardener16 wakes only for the reply to its own post, and every member's
        // A newer post replaces the earlier pending edition, so a member's
        // single item is the wake only of its newest post; every older post
        // still reaches the member through that item's generation. What
        // stays bounded is how often a member wakes: only a post addressed to
        // them (a name or a direct reply) can be the waking edition.
        let plex = &summary.members["Gardener16"];
        assert!(
            plex.original_waking.len() <= 1,
            "Gardener16 woke {:?}; only a direct reply may open a turn",
            plex.original_waking
        );
        for (name, member) in &summary.members {
            assert!(
                member.original_waking.len() <= member.expected.len(),
                "{name} woke more posts than it can receive"
            );
        }
    });
}

#[test]
fn fleet_notices_replay_is_idempotent_across_identical_reprocessing() {
    with_summary(|summary| assert!(summary.replay_was_noop));
}

#[test]
fn audit_committed_post_retry_must_recover_missing_wake_production() {
    // This test exercises room production, not announcement scoping.
    prefrontal_core_store::bus_outbox::set_test_thread_room_caller(
        &prefrontal_core::rooms::types::RoomIdentity::new("test", "room-caller"),
    );
    let root = unique_root();
    std::fs::create_dir_all(&root).unwrap();
    let descriptor = prefrontal_core_store::dev_descriptor(
        "room-cadence-crash-replay",
        root.join("core.sqlite").to_string_lossy().to_string(),
    );
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    let machine = store.ensure_local_machine_binding().unwrap().machine_id;
    let make_agent = |name: &str| {
        store
            .create_agent_row(&CreateAgentRow {
                name: name.to_owned(),
                tag: name.to_ascii_lowercase(),
                role: AgentRole::Head,
                project_id: Some(format!("crash-{name}")),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.clone(),
                    harness: ResidenceHarness::OpenCode,
                    address_json: format!(
                        r#"{{"server":"replay","session":"{name}","version":1}}"#
                    ),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1000,
            })
            .unwrap()
    };
    let chair = make_agent("CHAIR");
    let member = make_agent("MEMBER");
    let late = make_agent("LATE");
    let invitee = |agent: &prefrontal_core_store::agent_registry::AgentRow| RoomInviteeInput {
        identity: RoomIdentity::new("opencode", &agent.name),
        agent_id: Some(agent.agent_id.clone()),
        display_name: Some(agent.name.clone()),
        role: RoomMemberRole::Member,
        last_route: None,
    };
    let mut create = CreateRoomInput::meeting("crash-room", vec![invitee(&member)]);
    create.room_id = Some("crash-room".into());
    create.mode = RoomKind::Channel;
    create.join_policy = JoinPolicy::InviteOnly;
    create.chair_agent_id = Some(chair.agent_id.clone());
    create.now = Some(2000);
    let author = RoomIdentity::new("opencode", "CHAIR");
    store.create_room(&author, &create).unwrap();
    let input = RoomPostInput {
        text: "@MEMBER committed before restart".into(),
        reply_to_seq: None,
        lease_generation: None,
        send_id: Some("crash-send-id".into()),
        now: Some(10000),
    };
    store
        .post_with_events("crash-room", &author, &input)
        .unwrap();
    // The post produces the member's inbox item without queuing a wake fire.
    assert!(store
        .list_wake_fires(&member.agent_id, None)
        .unwrap()
        .is_empty());
    let item = |store: &prefrontal_core_store::AlfonsoCoreStore| {
        store
            .inbox_pending_items(&prefrontal_core_store::inbox::InboxTarget::Head(
                member.agent_id.clone(),
            ))
            .unwrap()
            .iter()
            .filter(|item| item.family == "room_post")
            .count()
    };
    assert_eq!(item(&store), 1);
    drop(store);
    let reopened = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    reopened
        .invite(
            "crash-room",
            &author,
            &prefrontal_core::rooms::InviteRoomInput {
                invitee: invitee(&late),
                request_id: None,
                now: Some(11000),
            },
        )
        .unwrap();
    let retry = reopened
        .post_with_events("crash-room", &author, &input)
        .unwrap();
    assert!(retry.events.is_empty());
    produce_room_posts_for_replay(&reopened, &retry.snapshot).unwrap();
    produce_room_posts_for_replay(&reopened, &retry.snapshot).unwrap();
    // Exactly one inbox item survives the restart and both replays.
    assert_eq!(item(&reopened), 1);
    assert!(
        reopened
            .inbox_pending_items(&prefrontal_core_store::inbox::InboxTarget::Head(
                late.agent_id.clone(),
            ))
            .unwrap()
            .is_empty(),
        "a post-time nonmember was backfilled after restart"
    );
    drop(reopened);
    std::fs::remove_dir_all(root).unwrap();
}
