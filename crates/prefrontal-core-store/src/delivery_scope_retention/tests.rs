use super::*;
use crate::agent_registry::BeginDelivery;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

const CUTOFF: i64 = 10_000;
const OLD: i64 = CUTOFF - 1;
const AGENT: &str = "agent_00000001";
const BODY: &[u8] = br#"{"kind":"peer_message","from_agent":"sender","from_session_id":"sender-session","from_harness":"opencode","content":"message"}"#;
const HASH: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new("delivery-scope-retention");
    let store = open_migrated_for_tests(&dev_descriptor(
        "delivery-scope-retention",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .register_inbox_test_head(AGENT, "opencode", "recipient")
        .unwrap();
    (scratch, store)
}

fn queue(store: &AlfonsoCoreStore, id: &str) -> BeginDelivery {
    store
        .queue_agent_delivery(
            AGENT,
            Some(id),
            HASH,
            BODY,
            "normal",
            None,
            None,
            None,
            false,
        )
        .unwrap()
}

#[test]
fn old_settled_bodies_are_cleared_in_pages_without_recreating_mirrors_on_replay() {
    let (_scratch, store) = fixture();
    let old_delivered = "pm_old_delivered";
    let old_bounced = "pm_old_bounced";
    let recent_bounced = "pm_recent_bounced";
    let old_with_mirror = "pm_old_queue_recent_delivery";
    let old_queued = "pm_old_queued";
    let clockless = "pm_clockless";
    let recent_delivered = "pm_recent_delivery";
    for id in [
        old_delivered,
        old_bounced,
        recent_bounced,
        old_with_mirror,
        old_queued,
        clockless,
        recent_delivered,
    ] {
        assert!(matches!(queue(&store, id), BeginDelivery::Queued { .. }));
    }
    let committed = store.accept_agent_delivery(AGENT, old_delivered).unwrap();
    store.accept_agent_delivery(AGENT, old_with_mirror).unwrap();
    store.accept_agent_delivery(AGENT, clockless).unwrap();
    store
        .accept_agent_delivery(AGENT, recent_delivered)
        .unwrap();
    store.with_board_input(|c| {
        c.execute("UPDATE agent_delivery SET queued_at_ms = ?1", [OLD])?;
        c.execute("UPDATE agent_delivery SET queued_at_ms = ?2 WHERE delivery_id=?1", params![recent_delivered, CUTOFF])?;
        c.execute("DELETE FROM peer_messages WHERE id=?1", [recent_delivered])?;
        c.execute("UPDATE agent_delivery SET queued_at_ms = NULL, expires_at_ms = NULL WHERE delivery_id=?1", [clockless])?;
        c.execute("UPDATE agent_delivery SET bounced_at_ms=?2, failure_reason='delivery_ttl_expired' WHERE delivery_id=?1",
                  params![old_bounced, OLD])?;
        c.execute("UPDATE agent_delivery SET bounced_at_ms=?2, failure_reason='delivery_ttl_expired' WHERE delivery_id=?1",
                  params![recent_bounced, CUTOFF])?;
        c.execute("UPDATE peer_messages SET delivered_at=?1 WHERE id IN (?2,?3)", params![OLD, old_delivered, clockless])?;
        c.execute("UPDATE peer_messages SET delivered_at=?1 WHERE id=?2", params![CUTOFF, old_with_mirror])?;
        Ok(())
    }).unwrap();

    assert_eq!(
        store
            .clear_settled_agent_delivery_bodies(CUTOFF, 1)
            .unwrap(),
        0,
        "skip until the index is ready"
    );
    store.prepare_deferred_migration_indexes().unwrap();
    assert_eq!(store.prune_settled_peer_messages(CUTOFF, 128).unwrap(), 3);

    store.with_conn(|c| c.execute_batch(
        "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms) VALUES('cut','agent_00000001','[]','none',1);
         INSERT INTO agent_move_freeze VALUES('agent_00000001','cut',1,1);"
    )).unwrap();
    assert_eq!(
        store
            .clear_settled_agent_delivery_bodies(CUTOFF, 128)
            .unwrap(),
        0,
        "do not change frozen move rows"
    );
    store.with_conn(|c| c.execute_batch(
        "DELETE FROM agent_move_freeze;
         INSERT INTO agent_move_incoming(cut_id,agent_id,phase,plan_json,plan_identity,project_root,staged_name)
         VALUES('cut','agent_00000001','adopting','{}','plan','/fixture','fixture');"
    )).unwrap();
    assert_eq!(
        store
            .clear_settled_agent_delivery_bodies(CUTOFF, 128)
            .unwrap(),
        0,
        "do not change incoming move rows"
    );
    store
        .with_conn(|c| c.execute_batch("UPDATE agent_move_incoming SET phase = 'done'"))
        .unwrap();

    assert_eq!(
        store
            .clear_settled_agent_delivery_bodies(CUTOFF, 1)
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .clear_settled_agent_delivery_bodies(CUTOFF, 1)
            .unwrap(),
        1
    );
    let body = |id| {
        store
            .get_agent_delivery(AGENT, id)
            .unwrap()
            .unwrap()
            .canonical_body_bytes
    };
    assert!(body(old_delivered).is_empty());
    assert!(body(old_bounced).is_empty());
    for id in [
        recent_bounced,
        recent_delivered,
        old_with_mirror,
        old_queued,
        clockless,
    ] {
        assert_eq!(
            body(id),
            BODY,
            "{id} still needs its body or has not aged out"
        );
    }
    for replay in [
        queue(&store, old_delivered),
        store
            .begin_agent_delivery(AGENT, old_delivered, HASH, BODY, "normal", None, None)
            .unwrap(),
    ] {
        assert!(
            matches!(replay, BeginDelivery::Recorded { disposition, committed_order }
            if disposition == "delivered" && committed_order == committed)
        );
    }
    assert_eq!(store.count_peer_inbox_for_agent(AGENT, "all").unwrap(), 2);
    assert!(store
        .begin_agent_delivery(
            AGENT,
            old_delivered,
            &"b".repeat(64),
            BODY,
            "normal",
            None,
            None
        )
        .is_err());
}

#[test]
fn peer_message_seen_before_its_wake_does_not_bounce_at_its_ttl() {
    let (_scratch, store) = fixture();
    let sender = "agent_00000002";
    store
        .register_inbox_test_head(sender, "opencode", "sender-session")
        .unwrap();
    let read = "pm_read_before_wake";
    let listed = "pm_listed_before_wake";
    let never_seen = "pm_never_seen";
    let delivery = |id| store.get_agent_delivery(AGENT, id).unwrap().unwrap();
    let mut expires = 0;
    for id in [read, listed, never_seen] {
        let body = serde_json::json!({
            "kind": "peer_message", "from_agent": "sender", "from_session_id": "sender-session",
            "from_harness": "opencode", "content": id,
        });
        assert!(matches!(
            store
                .queue_agent_delivery(
                    AGENT,
                    Some(id),
                    HASH,
                    body.to_string().as_bytes(),
                    "normal",
                    None,
                    Some(sender),
                    None,
                    false,
                )
                .unwrap(),
            BeginDelivery::Queued { .. }
        ));
        store.bus_produce_peer(AGENT, id).unwrap();
        expires = expires.max(delivery(id).expires_at_ms.unwrap());
    }

    let seen_at = crate::now_ms();
    assert!(store
        .mark_peer_message_for_agent(read, AGENT, seen_at, false)
        .unwrap());
    store
        .retire_listed_peer_wakes("recipient", &[listed], seen_at)
        .unwrap();
    for (id, expected) in [
        (read, "retired:read_in_peer_inbox"),
        (listed, "retired:read_in_peer_inbox"),
        (never_seen, "pending:"),
    ] {
        let wake = store
            .with_read(|c| {
                c.query_row(
                    "SELECT i.state || ':' || COALESCE(i.retired_reason, '')
             FROM inbox_item i JOIN inbox_peer_message l USING (item_id)
             WHERE l.recipient_agent_id=?1 AND l.message_id=?2",
                    params![AGENT, id],
                    |r| r.get::<_, String>(0),
                )
            })
            .unwrap();
        assert_eq!(wake, expected, "{id}");
    }

    let notices = store.expire_agent_deliveries(expires).unwrap();
    for (id, read_at) in [(read, Some(seen_at)), (listed, None)] {
        let receipt = delivery(id);
        assert!(receipt.bounced_at_ms.is_none(), "{id} was seen before TTL");
        assert_eq!(receipt.state, "accepted_delivered", "{id}");
        assert_eq!(receipt.accepted_disposition.as_deref(), Some("delivered"));
        let message = store
            .get_peer_message_for_agent(id, AGENT, false)
            .unwrap()
            .unwrap();
        assert_eq!(message.body, id);
        assert_eq!(message.delivered_at, Some(seen_at));
        assert_eq!(
            message.read_at, read_at,
            "listing must not mark a message read"
        );
    }

    let unseen = delivery(never_seen);
    assert_eq!(
        unseen.failure_reason.as_deref(),
        Some("delivery_ttl_expired")
    );
    assert_eq!(unseen.bounced_at_ms, Some(expires));
    assert!(store
        .get_peer_message_for_agent(never_seen, AGENT, false)
        .unwrap()
        .is_none());
    let [notice_id] = notices.as_slice() else {
        panic!("expected one notice, got {notices:?}")
    };
    let notice = store
        .get_agent_delivery(sender, notice_id)
        .unwrap()
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&notice.canonical_body_bytes).unwrap();
    assert_eq!(body["delivery_failure"]["delivery_id"], never_seen);
    assert_eq!(body["delivery_failure"]["reason"], "delivery_ttl_expired");
}

#[test]
fn peer_read_before_wake_ages_from_the_receipt_without_losing_unabsorbed_reads() {
    let (_scratch, store) = fixture();
    store.prepare_deferred_migration_indexes().unwrap();
    for (id, read_at) in [
        ("pm_old_read", OLD),
        ("pm_recent_read", CUTOFF),
        ("pm_read_pending_registry", OLD),
    ] {
        queue(&store, id);
        // Older stores may have a read timestamp without a delivery receipt.
        store
            .with_board_input(|c| {
                c.execute(
                    "UPDATE peer_messages SET read_at=?1 WHERE id=?2 AND recipient_agent_id=?3",
                    params![read_at, id, AGENT],
                )
            })
            .unwrap();
        if id != "pm_read_pending_registry" {
            assert!(store.bus_close_settled_peer(AGENT, id, read_at).unwrap());
        }
    }
    queue(&store, "pm_unread");
    store.with_read(|c| {
        assert!(c.query_row("SELECT delivered_at IS NULL AND discarded_at IS NULL FROM peer_messages WHERE id='pm_old_read'", [], |r| r.get::<_, bool>(0))?);
        Ok(())
    }).unwrap();
    assert_eq!(store.prune_settled_peer_messages(CUTOFF, 128).unwrap(), 1);
    let ids = |c: &Connection| {
        c.prepare("SELECT id FROM peer_messages ORDER BY id")?
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()
    };
    assert_eq!(
        store.with_read(ids).unwrap(),
        ["pm_read_pending_registry", "pm_recent_read", "pm_unread"]
    );
    assert!(store
        .bus_close_settled_peer(AGENT, "pm_read_pending_registry", CUTOFF)
        .unwrap());
    assert_eq!(store.prune_settled_peer_messages(CUTOFF, 128).unwrap(), 1);
}

fn scope(n: i64) -> String {
    format!("{n:032x}")
}

#[test]
fn removed_scope_pages_skip_live_references_and_delete_the_binding_with_the_scope() {
    let (_scratch, store) = fixture();
    let old_relay = 1;
    let old_held = 2;
    let old_published = 3;
    let old_parent = 4;
    let old_revive = 5;
    let old_run = 6;
    let old_unsettled_run = 7;
    let old_permission = 8;
    let old_running_sidekick = 9;
    let old_awaited_sidekick = 10;
    let old_inbox = 11;
    let old_awaited_worker = 12;
    let old_open_work = 13;
    let old_worker = 14;
    let old_sidekick = 15;
    let recent = 16;
    let live_child = 17;
    let removed_head = 18;
    let other_worker_kind = 19;
    let has_binding = |n| {
        [
            old_permission,
            old_running_sidekick,
            old_awaited_sidekick,
            old_sidekick,
        ]
        .contains(&n)
    };
    store.with_board_input(|c| {
        for n in 1..=old_sidekick {
            let sidekick = has_binding(n);
            let task = (!sidekick).then(|| format!("task-{n}"));
            let session = sidekick.then(|| format!("sidekick-{n}"));
            c.execute("INSERT INTO session_scope(scope_ref,kind,harness,scope_epoch,task_id,sidekick_session,removed_at,created_at,updated_at)
                       VALUES(?1,'worker','opencode',3,?2,?3,?4,1,?4)", params![scope(n),task,session,OLD])?;
            if let Some(session) = session {
                c.execute("INSERT INTO sidekick_session_binding(scope_ref,session,request_id,task_position,binding_root,tools_json)
                           VALUES(?1,?2,?2,1,'/fixture','[]')", params![scope(n),session])?;
            }
        }
        c.execute("INSERT INTO session_scope(scope_ref,kind,harness,scope_epoch,task_id,parent_ref,removed_at,created_at,updated_at)
                   VALUES (?1,'worker','opencode',1,'recent',NULL,?4,1,?4),
                          (?2,'worker','opencode',1,'child',?3,NULL,1,1)",
                  params![scope(recent),scope(live_child),scope(old_parent),CUTOFF])?;
        c.execute("INSERT INTO session_scope(scope_ref,kind,harness,scope_epoch,agent_id,removed_at,created_at,updated_at)
                   VALUES (?1,'head','opencode',1,'removed-head',?2,1,?2)", params![scope(removed_head), OLD])?;
        c.execute("INSERT INTO session_scope(scope_ref,kind,harness,scope_epoch,v2_session,removed_at,created_at,updated_at)
                   VALUES (?1,'worker','opencode',1,'spec-v2-reader',?2,1,?2)", params![scope(other_worker_kind), OLD])?;
        for (n, open) in [(old_relay, true), (old_worker, false)] {
            c.execute("INSERT INTO relay_record(provider,tool,scope_ref,scope_epoch,context_json,request_json,open,created_at)
                       VALUES('fixture','tool',?1,1,'{}','{}',?2,1)", params![scope(n),open])?;
        }
        for (n,state) in [(old_held,"held"),(old_published,"published"),(old_worker,"acked")] {
            c.execute("INSERT INTO held_worker_ask(carrier,call_key,request_id,task_id,owner,scope_ref,scope_epoch,metadata_json,state)
                       VALUES('fixture',?1,?1,'fixture-task','owner',?1,1,'{}',?2)", params![scope(n),state])?;
        }
        for (n,lifecycle,settled) in [(old_run,"running",false),(old_unsettled_run,"terminal",false),(old_worker,"terminal",true)] {
            c.execute("INSERT INTO codemode_run_scope(run_id,agent_id,invoking_ref,invoking_epoch,scope_ref,scope_epoch,
                         expires_at_ms,catalog_json,lifecycle,end_settled,outer_call_key)
                       VALUES(?1,?2,?1,1,'run:'||?1,1,2,'[]',?3,?4,?1)", params![scope(n),AGENT,lifecycle,settled])?;
        }
        for n in [old_revive,old_inbox,old_open_work,old_awaited_worker,old_worker] {
            c.execute("INSERT INTO manager_task(background_task_id,status_snapshot,task_state,finalized_at,time_created,time_updated)
                       VALUES(?1,'completed','completed',?2,1,1)",
                      params![format!("task-{n}"),(n != old_revive).then_some(2)])?;
        }
        c.execute("INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,idempotency_key,
                        notice_json,attention,deliver_after_ms,state,terminal_at_ms,created_at_ms)
                   VALUES('item','fixture','fixture','worker',?1,'fixture','item','{}','silent',1,'landed',2,1)",
                  [format!("task-{old_inbox}")])?;
        c.execute_batch("INSERT INTO work_items(id,type,title,status,created_at,updated_at) VALUES('wi_open','task','fixture','open',1,1)")?;
        c.execute("INSERT INTO work_item_executions(id,work_item_id,background_task_id,created_at) VALUES('exec','wi_open',?1,1)",
                  [format!("task-{old_open_work}")])?;
        c.execute("INSERT INTO module_config(key,value_json,updated_at) VALUES
                   ('seat_permission_open/fixture',json_object('asker',json_object('scope_ref',?1)),1)", [scope(old_permission)])?;
        c.execute("INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms)
                   VALUES(?1,?2,'fixture','running',1)", params![format!("sidekick-{old_running_sidekick}"),AGENT])?;
        c.execute("INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms)
                   VALUES('prefrontal',?1,'head',?2,'fixture','open','instance',1),
                         ('fixture','worker-ask','worker',?3,'fixture','open','instance',1)",
                  params![format!("sidekick-{old_awaited_sidekick}"),scope(removed_head),format!("task-{old_awaited_worker}")])?;
        Ok(())
    }).unwrap();
    assert_eq!(
        store.prune_removed_session_scopes(CUTOFF, 128).unwrap(),
        0,
        "skip without the deferred indexes"
    );
    store.prepare_deferred_migration_indexes().unwrap();

    let scopes_present = |n: i64| {
        store
            .with_read(|c| {
                c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM session_scope WHERE scope_ref=?1),
                EXISTS(SELECT 1 FROM sidekick_session_binding WHERE scope_ref=?1)",
                    [scope(n)],
                    |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)),
                )
            })
            .unwrap()
    };
    for _ in old_relay..=old_open_work {
        assert_eq!(store.prune_removed_session_scopes(CUTOFF, 1).unwrap(), 0);
    }
    assert_eq!(store.prune_removed_session_scopes(CUTOFF, 1).unwrap(), 1);
    assert_eq!(scopes_present(old_worker), (false, false));
    assert_eq!(scopes_present(old_sidekick), (true, true));
    assert_eq!(
        store.prune_removed_session_scopes(CUTOFF, 128).unwrap(),
        0,
        "sidekick permission tracking has not finished its backfill"
    );
    store
        .with_conn(|c| {
            c.execute_batch(
                "INSERT INTO module_config(key,value_json,updated_at) VALUES
        ('seat_permission_backfill/v1','{\"after\":\"done\"}',1)",
            )
        })
        .unwrap();
    assert_eq!(store.prune_removed_session_scopes(CUTOFF, 128).unwrap(), 1);
    assert_eq!(scopes_present(old_sidekick), (false, false));
    for n in old_relay..=old_open_work {
        assert_eq!(
            scopes_present(n),
            (true, has_binding(n)),
            "live reference for scope {n}"
        );
    }
    for n in recent..=other_worker_kind {
        assert_eq!(scopes_present(n), (true, false));
    }
}

#[test]
fn delivery_scope_retention_pages_seek_candidates_and_live_references() {
    let (_scratch, store) = fixture();
    store.prepare_deferred_migration_indexes().unwrap();
    let plan = |sql| {
        store
            .with_read(|c| {
                c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(params![5_i64, 9_i64, CUTOFF, 128_i64], |r| {
                        r.get::<_, String>(3)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    for (statements, indexes) in [
        (
            DELIVERY_PAGE,
            &[
                "agent_delivery_body_retention_idx",
                "sqlite_autoindex_peer_messages_1",
                "sqlite_autoindex_agent_move_freeze_1",
                "agent_move_one_incoming",
            ][..],
        ),
        (
            SCOPE_PAGE,
            &[
                "session_scope_removed_retention_idx",
                "inbox_item_due",
                "awaited_work_owner",
                "work_item_executions_background_task_id_idx",
                "session_scope_live_parent_idx",
                "relay_record_open_scope_idx",
                "held_worker_ask_live_scope_idx",
                "codemode_run_scope_unsettled_invoking_idx",
                "module_config_open_seat_scope_idx",
            ],
        ),
    ] {
        for (i, sql) in statements.into_iter().enumerate() {
            let details = plan(sql);
            for index in indexes {
                assert!(
                    details
                        .iter()
                        .any(|d| d.starts_with("SEARCH ") && d.contains(index)),
                    "missing seek on {index}: {details:?}"
                );
            }
            if i == 0 {
                assert!(
                    details.iter().any(|d| d.starts_with("SEARCH ")
                        && d.contains(indexes[0])
                        && d.contains("rowid>?")),
                    "resuming at the same timestamp must seek past the cursor: {details:?}"
                );
            }
            assert!(
                !details
                    .iter()
                    .any(|d| d.starts_with("SCAN ") || d.contains("USE TEMP B-TREE")),
                "unexpected scan or sort: {details:?}"
            );
        }
    }
}
