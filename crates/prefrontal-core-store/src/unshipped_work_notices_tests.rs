use super::*;
use crate::inbox::load_item;

const AGENT: &str = "agent_a";
const NOW: i64 = 1_800_000_000_000;
const DAY: i64 = NOTICE_INTERVAL_MS;

fn store(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new(label);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        label,
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .register_inbox_test_head(AGENT, "pi", "ses_a")
        .unwrap();
    (scratch, store)
}

fn case(item: &str) -> UnshippedCase {
    UnshippedCase {
        item: item.into(),
        commit: format!("commit-of-{item}"),
        title: item.into(),
        repo_path: "/work/core".into(),
        settled_at_ms: NOW - DAY,
    }
}

fn settle(store: &AlfonsoCoreStore, case: &UnshippedCase) {
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                 VALUES(?1,'task',?1,'done',1,1)",
                [&case.item],
            )?;
            c.execute(
                "INSERT INTO work_settlement_saga(operation_id,idempotency_key,item_id,
                    expected_state_version,state_version,phase,outcome,resolved_merged_ref,
                    provenance_ref,affected_items_json,created_at,updated_at,integrated)
                 VALUES(?1,?1,?1,1,1,'store_completed','settled',?2,?2,'[]',1,1,1)",
                [&case.item, &case.commit],
            )?;
            c.execute(
                "INSERT INTO work_owner(kind,id,agent_id,created_at) VALUES('item',?1,?2,1)",
                [case.item.as_str(), AGENT],
            )
        })
        .unwrap();
}

fn tell(store: &AlfonsoCoreStore, cases: &[UnshippedCase], now: i64) -> UnshippedTold {
    let left =
        |item: &str, commit: &str| !cases.iter().any(|c| c.item == item && c.commit == commit);
    store
        .tell_unshipped_work(
            &UnshippedSweep {
                cases,
                left: &left,
                complete: true,
            },
            now,
        )
        .unwrap()
}

fn sql(store: &AlfonsoCoreStore, sql: &str) {
    store.with_conn(|c| c.execute_batch(sql)).unwrap();
}

fn notices(store: &AlfonsoCoreStore) -> Vec<InboxItem> {
    store
        .with_read(|c| {
            c.prepare("SELECT item_id FROM inbox_item WHERE family=?1 ORDER BY insert_seq")?
                .query_map([INBOX_FAMILY], |row| row.get::<_, String>(0))?
                .map(|id| Ok(load_item(c, &id?)?.unwrap()))
                .collect()
        })
        .unwrap()
}

#[test]
fn a_failed_notice_leaves_work_visible_until_the_notice_is_written() {
    let (_scratch, store) = store("unshipped-work-notice-failure");
    let first = case("wi_first");
    settle(&store, &first);
    sql(
        &store,
        "CREATE TRIGGER refuse_notice BEFORE INSERT ON inbox_item
         WHEN NEW.family='unshipped_work' BEGIN SELECT RAISE(ABORT, 'notice refused'); END;",
    );
    let told = tell(&store, std::slice::from_ref(&first), NOW);
    assert_eq!(told.failed.len(), 1);
    assert!(!told.owned.contains(&first.item));
    assert!(notices(&store).is_empty());

    sql(&store, "DROP TRIGGER refuse_notice");
    let told = tell(&store, std::slice::from_ref(&first), NOW + 1);
    assert!(told.failed.is_empty());
    assert!(told.owned.contains(&first.item));
    assert_eq!(notices(&store).len(), 1);
}

#[test]
fn a_notice_being_delivered_is_left_alone_until_its_outcome_is_known() {
    let (_scratch, store) = store("unshipped-work-in-flight");
    let (first, second) = (case("wi_first"), case("wi_second"));
    settle(&store, &first);
    settle(&store, &second);
    tell(&store, &[first.clone()], NOW);
    sql(&store, "UPDATE inbox_item SET state='in_flight'");
    // A second notice here would replace the first one if it came back unsent.
    tell(&store, &[first.clone(), second.clone()], NOW + 2 * DAY);
    assert_eq!(notices(&store).len(), 1);
    sql(&store, "UPDATE inbox_item SET state='pending'");
    tell(&store, &[first, second], NOW + 2 * DAY);
    let cases = notices(&store).pop().unwrap().source["cases"].clone();
    assert_eq!(cases.as_array().unwrap().len(), 2);
}

#[test]
fn a_moving_or_departed_agents_notice_stays_as_the_move_recorded_it() {
    for (label, moved) in [
        (
            "unshipped-work-moving",
            "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
                VALUES('cut','agent_a','[]','none',1);
             INSERT INTO agent_move_freeze(agent_id,cut_id,inbox_cutoff,entorhinal_epoch)
                VALUES('agent_a','cut',0,1);",
        ),
        (
            "unshipped-work-departed",
            "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms)
                VALUES('agent_a','held_elsewhere',1,1);",
        ),
    ] {
        let (_scratch, store) = store(label);
        let first = case("wi_first");
        settle(&store, &first);
        tell(&store, &[first], NOW);
        sql(&store, moved);
        let before = notices(&store);
        let told = tell(&store, &[], NOW + 1);
        assert!(told.failed.is_empty(), "{:?}", told.failed);
        assert_eq!(notices(&store), before, "{label}");
    }
}

/// The git check reads settlements in pages, so its list can be older than a
/// correction of the settled commit or a new owner.
#[test]
fn a_restamp_or_new_owner_the_check_has_not_read_yet_counts() {
    let (_scratch, store) = store("unshipped-work-stale-list");
    store
        .register_inbox_test_head("agent_b", "pi", "ses_b")
        .unwrap();
    let all = ["wi_dropped", "wi_given", "wi_stays", "wi_never_told"].map(case);
    for case in &all {
        settle(&store, case);
    }
    let drop_item = |item: &str| {
        sql(
            &store,
            &format!(
                "INSERT INTO work_stamp_correction(item_id,old_ref,new_ref,reason,restamped_at)
                 VALUES('{item}','old',NULL,'dropped',2)"
            ),
        )
    };
    drop_item("wi_never_told");
    tell(&store, &all, NOW);
    let items = |notice: &InboxItem| {
        let mut items = notice.source["cases"]
            .as_array()
            .unwrap()
            .iter()
            .map(|case| case["item"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        items.sort();
        items
    };
    let written = notices(&store);
    assert_eq!(written.len(), 1);
    assert_eq!(items(&written[0]), ["wi_dropped", "wi_given", "wi_stays"]);

    drop_item("wi_dropped");
    sql(
        &store,
        "UPDATE work_owner SET agent_id='agent_b' WHERE id='wi_given'",
    );
    tell(&store, &all, NOW + 1);
    let waiting = |agent: &str| {
        let notices = store
            .inbox_pending_items(&InboxTarget::Head(agent.into()))
            .unwrap();
        assert_eq!(notices.len(), 1, "{agent}");
        items(&notices[0])
    };
    assert_eq!(waiting(AGENT), ["wi_stays"]);
    assert_eq!(waiting("agent_b"), ["wi_given"]);
}

#[test]
fn a_pass_that_changes_nothing_never_takes_the_writer() {
    let (_scratch, store) = store("unshipped-work-idle");
    let first = case("wi_first");
    settle(&store, &first);
    tell(&store, &[first.clone()], NOW);
    let count = |store: &AlfonsoCoreStore| {
        store
            .with_read(|c| c.query_row("SELECT total_changes()", [], |row| row.get::<_, i64>(0)))
            .unwrap()
    };
    let before = (notices(&store), count(&store));
    let told = tell(&store, &[first], NOW + 2 * DAY);
    assert!(told.owned.contains("wi_first"));
    assert_eq!((notices(&store), count(&store)), before);
}
