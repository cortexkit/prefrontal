use super::super::{tests::header, MoveBindingPlan, MoveCollision, MoveContent};
use crate::{
    agent_move::{membership, MoveHeader},
    dev_descriptor, open_cut_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};

const NOW: i64 = 1_000;

fn open(dir: &ScratchDir, name: &str) -> AlfonsoCoreStore {
    open_cut_migrated_for_tests(&dev_descriptor(
        name,
        dir.join(format!("{name}.sqlite")).to_string_lossy(),
    ))
    .unwrap()
}

/// What an export of `head` carries from a store that `seed` filled.
fn carried(
    dir: &ScratchDir,
    seed: impl FnOnce(&Connection) -> rusqlite::Result<()>,
) -> MoveContent {
    let origin = open(dir, "origin");
    let mut header = MoveHeader {
        inbox_cutoff: i64::MAX,
        ..header()
    };
    header.counts.clear();
    origin
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,
                    project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
                 VALUES ('head','runner','broca','session','/origin','{}','{}','plan',1,1);",
            )?;
            seed(conn)?;
            let mut frames = Vec::new();
            for (name, key) in membership::select(conn, &header)?.unwrap() {
                let row = membership::project(conn, membership::table(name)?, &key)?;
                frames.push(membership::encode_row(name, row)?);
                *header.counts.entry(name.into()).or_insert(0) += 1;
            }
            MoveContent::decode(&header, frames.iter().map(Vec::as_slice))
        })
        .unwrap()
}

fn import(store: &AlfonsoCoreStore, content: &MoveContent) {
    store
        .with_conn(|conn| {
            assert_eq!(content.check_collisions(conn)?, None);
            let tx = conn.unchecked_transaction()?;
            let plan = MoveBindingPlan {
                project_root: "/destination",
                plan_json: "{}",
                plan_identity: "plan",
            };
            content.apply(&tx, &plan, NOW)?.unwrap();
            tx.commit()
        })
        .unwrap();
}

fn list(store: &AlfonsoCoreStore, sql: &str) -> Vec<String> {
    store
        .with_conn(|conn| {
            let mut rows = conn.prepare(sql)?;
            let rows = rows.query_map([], |r| r.get(0))?;
            rows.collect()
        })
        .unwrap()
}

fn delivery(
    conn: &Connection,
    agent: &str,
    id: &str,
    order: i64,
    state: &str,
    hash: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,canonical_body_bytes,
            urgency,state,accepted_disposition,committed_order,queued_at_ms,expires_at_ms)
         VALUES(?1,?2,?3,x'7b7d','normal',?4,substr(?4,10),?5,3,2000)",
        params![agent, id, hash.repeat(64), state, order],
    )?;
    Ok(())
}

const QUEUED: &str = "accepted_queued";
const DELIVERED: &str = "accepted_delivered";

/// Both computers number the messages for a Fonso from zero, also one on which
/// it never lived.
#[test]
fn messages_accepted_here_follow_the_carried_ones() {
    let dir = ScratchDir::new("known-deliveries");
    let content = carried(&dir, |conn| {
        delivery(conn, "head", "home-0", 0, DELIVERED, "a")?;
        delivery(conn, "head", "both", 1, QUEUED, "b")?;
        delivery(conn, "head", "home-5", 5, DELIVERED, "c")
    });
    let here = open(&dir, "here");
    here.with_conn(|conn| {
        delivery(conn, "head", "here-0", 0, QUEUED, "d")?;
        delivery(conn, "head", "both", 1, QUEUED, "b")?;
        delivery(conn, "head", "here-2", 2, DELIVERED, "e")?;
        delivery(conn, "other", "others", 0, QUEUED, "f")
    })
    .unwrap();
    import(&here, &content);
    assert_eq!(
        list(
            &here,
            "SELECT delivery_id||' '||state FROM agent_delivery WHERE agent_id='head' ORDER BY committed_order"
        ),
        [
            "home-0 accepted_delivered",
            "both accepted_queued",
            "home-5 accepted_delivered",
            "here-0 accepted_queued",
            "here-2 accepted_delivered",
        ]
    );
    assert_eq!(
        list(
            &here,
            "SELECT delivery_id||' '||committed_order FROM agent_delivery
             WHERE delivery_id IN ('home-0','both','home-5','others') ORDER BY delivery_id"
        ),
        ["both 1", "home-0 0", "home-5 5", "others 0"],
        "the carried numbers are in receipts that senders have"
    );
    assert_eq!(
        list(
            &here,
            "SELECT object_key2 FROM bus_outbox WHERE family='peer' ORDER BY object_key2"
        ),
        ["both", "here-0", "others"],
        "each waiting message is announced once"
    );
}

/// A sender that got no reply repeats its message, here after the Fonso already
/// got it at home.
#[test]
fn a_message_the_fonso_got_at_home_does_not_wait_here() {
    let dir = ScratchDir::new("known-delivered");
    let content = carried(&dir, |conn| {
        delivery(conn, "head", "known", 0, DELIVERED, "a")
    });
    let here = open(&dir, "here");
    here.with_conn(|conn| {
        for (order, id, messages, hash) in [
            (0, "known", r#"["known"]"#, "a"),
            (1, "new", r#"["new"]"#, "b"),
            (2, "bundled", r#"["known","bundled"]"#, "c"),
        ] {
            delivery(conn, "head", id, order, QUEUED, hash)?;
            conn.execute(
                "INSERT INTO peer_messages(id,from_name,to_name,body,created_at,recipient_agent_id)
                 VALUES(?1,'Other','Head','words',3,'head')",
                [id],
            )?;
            conn.execute(
                "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                    idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms,source_json)
                 VALUES(?1,'other','peer','head','head','peer_message','peer_message:'||?1,'{}','wake',0,
                    'pending',3,json_object('recipient_agent_id','head','message_ids',json(?2)))",
                params![id, messages],
            )?;
        }
        Ok(())
    })
    .unwrap();
    import(&here, &content);
    assert_eq!(
        list(
            &here,
            "SELECT item_id FROM inbox_item WHERE state='pending' ORDER BY item_id"
        ),
        ["bundled", "new"]
    );
    assert_eq!(
        list(
            &here,
            "SELECT id FROM peer_messages WHERE delivered_at IS NOT NULL"
        ),
        ["known"]
    );
}

#[test]
fn another_message_under_the_same_id_still_refuses_the_move() {
    let dir = ScratchDir::new("known-delivery-conflict");
    let content = carried(&dir, |conn| delivery(conn, "head", "both", 0, QUEUED, "a"));
    let here = open(&dir, "here");
    here.with_conn(|conn| delivery(conn, "head", "both", 0, QUEUED, "b"))
        .unwrap();
    assert_eq!(
        here.with_conn(|conn| content.check_collisions(conn))
            .unwrap(),
        Some(MoveCollision {
            table: "agent_delivery",
            key: r#"["head","both"]"#.into(),
        })
    );
}

/// The configuration an older version wrote for every Fonso of the registry.
const CONVERTED: &str = r#"INSERT INTO agent_configuration(agent_id,persona_id,revision,
        updated_at_ms,updated_by,options_json)
    VALUES('head','swe-head',1,5,'system','{"reply_style":"end_of_turn"}');"#;

#[test]
fn a_configuration_nobody_chose_gives_way_to_the_carried_one() {
    let persona = "SELECT agent_id||' '||persona_id||' '||revision||' '||updated_by||' '||coalesce(options_json,'-')
        FROM agent_configuration ORDER BY agent_id";
    for (configured, expected) in [
        (
            true,
            &[
                "head @example/persona 7 person -",
                "other swe-head 1 system -",
            ][..],
        ),
        // The Fonso has no configuration at home, so it has none here either.
        (false, &["other swe-head 1 system -"]),
    ] {
        let dir = ScratchDir::new("known-converted");
        let content = carried(&dir, |conn| {
            if configured {
                conn.execute_batch(
                    "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by)
                        VALUES('head','@example/persona',7,6,'person');
                     INSERT INTO agent_configuration_item(agent_id,kind,item_id,checked)
                        VALUES('head','skill','notes',1);",
                )?;
            }
            Ok(())
        });
        let here = open(&dir, "here");
        here.with_conn(|conn| {
            conn.execute_batch(CONVERTED)?;
            conn.execute_batch(
                "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by)
                 VALUES('other','swe-head',1,5,'system');",
            )
        })
        .unwrap();
        import(&here, &content);
        assert_eq!(list(&here, persona), expected);
        assert_eq!(
            list(&here, "SELECT item_id FROM agent_configuration_item").len(),
            usize::from(configured)
        );
    }
}

#[test]
fn a_configuration_somebody_chose_or_a_flow_hangs_on_still_refuses_the_move() {
    for used in [
        "UPDATE agent_configuration SET updated_by='person'",
        "INSERT INTO agent_catalog_flow_desired(agent_id,package,desired,generation,answered)
         VALUES('head','@example/flow','on',1,0)",
        "INSERT INTO agent_catalog_flow_outcome VALUES('head','request','{}')",
        "INSERT INTO agent_configuration_item(agent_id,kind,item_id,checked)
         VALUES('head','skill','notes',1)",
    ] {
        let dir = ScratchDir::new("known-chosen");
        let content = carried(&dir, |conn| {
            conn.execute_batch(
                "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by)
                 VALUES('head','@example/persona',7,6,'person');",
            )
        });
        let here = open(&dir, "here");
        here.with_conn(|conn| {
            conn.execute_batch(CONVERTED)?;
            conn.execute_batch(used)
        })
        .unwrap();
        assert_eq!(
            here.with_conn(|conn| content.check_collisions(conn))
                .unwrap(),
            Some(MoveCollision {
                table: "agent_configuration",
                key: r#"["head"]"#.into(),
            }),
            "{used}"
        );
    }
}

struct Post<'a> {
    id: &'a str,
    family: &'a str,
    replace: Option<&'a str>,
    state: &'a str,
    created: i64,
    hash: &'a str,
}

/// Every post here uses the same idempotency key.
fn post(conn: &Connection, post: &Post<'_>) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
            idempotency_key,replace_key,notice_json,attention,deliver_after_ms,state,created_at_ms)
         VALUES(?1,'module','source','head','head',?2,'key',?3,'{}','wake',0,?4,?5)",
        params![post.id, post.family, post.replace, post.state, post.created],
    )?;
    conn.execute(
        "INSERT INTO inbox_receipt VALUES('module','source','head','head','key',?2,?1,'{}')",
        params![post.id, post.hash],
    )?;
    Ok(())
}

/// The Fonso gets a post it hasn't read, exactly once, and the receipt then
/// belongs to the item that waits.
#[test]
fn a_repeated_post_reaches_the_fonso_once() {
    const HOME: &str = "home";
    const HERE: &str = "here";
    for (family, same, state, waiting, receipt) in [
        ("notice", true, "landed", &[][..], HERE),
        ("notice", true, "pending", &[HOME], HOME),
        ("notice", true, "delivered_remote", &[HOME], HOME),
        ("notice", true, "retired", &[HOME], HOME),
        // The same key for something else is another message.
        ("notice", false, "landed", &[HOME], HOME),
        ("notice", false, "pending", &[HERE, HOME], HOME),
        // A peer message is known by its key alone.
        ("peer_message", false, "landed", &[], HERE),
        ("peer_message", false, "pending", &[HOME], HOME),
    ] {
        let dir = ScratchDir::new("known-posts");
        let content = carried(&dir, |conn| {
            post(
                conn,
                &Post {
                    id: HOME,
                    family,
                    replace: None,
                    state: "pending",
                    created: 5,
                    hash: "a",
                },
            )
        });
        let here = open(&dir, "here");
        here.with_conn(|conn| {
            post(
                conn,
                &Post {
                    id: HERE,
                    family,
                    replace: None,
                    state,
                    created: 7,
                    hash: if same { "a" } else { "b" },
                },
            )
        })
        .unwrap();
        import(&here, &content);
        let case = format!("{family} {same} {state}");
        assert_eq!(
            list(
                &here,
                "SELECT item_id FROM inbox_item WHERE state='pending' ORDER BY item_id"
            ),
            waiting,
            "{case}"
        );
        assert_eq!(
            list(&here, "SELECT item_id FROM inbox_receipt"),
            [receipt],
            "{case}"
        );
    }
}

/// Posts with one replace key replace each other, whichever computer took them.
#[test]
fn of_two_waiting_editions_only_the_newer_one_stays() {
    for (created_here, waiting) in [(4, "home"), (5, "home"), (6, "here")] {
        let dir = ScratchDir::new("known-editions");
        let edition = |id, created| Post {
            id,
            family: "notice",
            replace: Some("edition"),
            state: "pending",
            created,
            hash: id,
        };
        let content = carried(&dir, |conn| post(conn, &edition("home", 5)));
        let here = open(&dir, "here");
        here.with_conn(|conn| post(conn, &edition("here", created_here)))
            .unwrap();
        import(&here, &content);
        assert_eq!(
            list(
                &here,
                "SELECT item_id FROM inbox_item WHERE state='pending'"
            ),
            [waiting]
        );
        assert_eq!(
            list(
                &here,
                "SELECT retired_reason||' '||terminal_at_ms FROM inbox_item WHERE state='retired'"
            ),
            ["replaced 1000"]
        );
    }
}

/// The person can set all of these on a computer on which the Fonso doesn't
/// live, and "do not disturb for everyone" covers it there too.
#[test]
fn settings_made_here_give_way_to_those_of_the_fonsos_home() {
    let settings = |until: i64, started: i64, action: &str| {
        format!(
            "INSERT INTO inbox_dnd_layer VALUES('user_agent','head',{until},{started},{started});
             INSERT INTO inbox_move_hold_claim(agent_id,claim,until_ms,created_at_ms)
                VALUES('head','person',{until},{started});
             INSERT INTO inbox_dnd_interval(agent_id,started_at_ms) VALUES('head',{started});
             INSERT INTO wake_policy(policy_id,scope_kind,scope_key,source_kind,source_key,
                urgency_action,created_by,created_at,updated_at)
                VALUES('wp_000000000000{until}','agent','head','peer_message','','{action}','person',1,1);"
        )
    };
    for (home, here_since) in [(200, 100), (200, 300)] {
        let dir = ScratchDir::new("known-settings");
        let content = carried(&dir, |conn| {
            conn.execute_batch(&settings(9_000, home, "wake"))
        });
        let here = open(&dir, "here");
        here.with_conn(|conn| {
            conn.execute_batch(&settings(8_000, here_since, "silent"))?;
            conn.execute_batch(
                "INSERT INTO inbox_dnd_layer VALUES('user_fleet','',7000,1,1),('user_agent','other',7000,1,1);
                 INSERT INTO inbox_dnd_interval(agent_id,started_at_ms) VALUES('other',1);",
            )
        })
        .unwrap();
        import(&here, &content);
        assert_eq!(
            list(
                &here,
                "SELECT layer||' '||agent_id||' '||until_ms FROM inbox_dnd_layer
                 WHERE layer<>'move_hold' ORDER BY 1"
            ),
            [
                "user_agent head 9000",
                "user_agent other 7000",
                "user_fleet  7000"
            ]
        );
        assert_eq!(
            list(
                &here,
                "SELECT claim||' '||until_ms FROM inbox_move_hold_claim"
            ),
            ["person 9000"]
        );
        assert_eq!(
            list(
                &here,
                "SELECT policy_id||' '||urgency_action FROM wake_policy WHERE scope_kind='agent'"
            ),
            ["wp_0000000000009000 wake"]
        );
        assert_eq!(
            list(
                &here,
                "SELECT agent_id||' '||started_at_ms FROM inbox_dnd_interval
                 WHERE ended_at_ms IS NULL ORDER BY 1"
            ),
            [format!("head {}", home.min(here_since)), "other 1".into()]
        );
    }
}
