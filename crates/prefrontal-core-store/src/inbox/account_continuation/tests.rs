use std::collections::BTreeMap;

use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use serde_json::{json, Value};

use super::*;
use crate::inbox::{InboxContext, InboxTarget};

mod inert;

const HEAD: &str = "fixture-head";
const OTHER: &str = "other-head";
const SESSION: &str = "alfonso:head:fixture-head";
const CURRENT: &str = "a-current";
const ATTEMPT: &str = "inbox-attempt";

fn fixture(session: &str) -> AlfonsoCoreStore {
    let dir = crate::ScratchDir::new("account-continuation");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "account-continuation",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    store.with_conn(|c| {
        for (agent, session) in [(HEAD, session), (OTHER, "other-session")] {
            c.execute(
                "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
                    model_json,plan_json,plan_identity,created_at_ms,updated_at_ms)
                 VALUES(?1,'runner','fixture',?2,'/fixture','{}','{}','plan',0,0)",
                params![agent, session],
            )?;
        }
        c.execute(
            "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
                    residence_epoch,delivery_mode,phase,created_at_ms)
             VALUES(?1,?1,'head',?2,'wake','runner_head','{}',1,'plain','claimed',0)",
            params![ATTEMPT, HEAD],
        )?;
        Ok(())
    }).unwrap();
    store
}

fn observe(store: &AlfonsoCoreStore, head: &str, observation: &str) {
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO runner_head_observation(agent_id,observation_json) VALUES(?1,?2)
         ON CONFLICT(agent_id) DO UPDATE SET observation_json=excluded.observation_json",
                params![head, observation],
            )
        })
        .unwrap();
}

fn wait(run: &str) -> Value {
    json!({
        "latest_started_run": run,
        "last_account_wait_run": run,
        "account_wait_continuation": {"run_id": run, "due_at_ms": 10, "provider_code": "account_limit_exhausted"},
    })
}

fn post(
    store: &AlfonsoCoreStore,
    head: &str,
    context: InboxContext,
    key: &str,
    run: &str,
) -> String {
    store
        .inbox_insert(
            &context.with_source(json!({"run_id": run}), false),
            &InboxTarget::Head(head.into()),
            &Notice::new(key, Content::text("Fixture"), Attention::Wake),
            &[],
            1,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap()
}

fn continuation(store: &AlfonsoCoreStore, head: &str, key: &str, run: &str) -> String {
    post(
        store,
        head,
        InboxContext::core(FAMILY, Attention::Wake),
        key,
        run,
    )
}

fn classifications(store: &AlfonsoCoreStore) -> BTreeMap<String, PendingContinuation> {
    store
        .with_read(|c| {
            Ok(AccountContinuations::load(c, HEAD)?
                .pending_classifications(c)?
                .into_iter()
                .collect())
        })
        .unwrap()
}

fn set_state(store: &AlfonsoCoreStore, item: &str, state: &str, attempt: Option<&str>) {
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET state=?2,attempt_id=?3,
            terminal_at_ms=CASE WHEN ?2='landed' THEN 20 END WHERE item_id=?1",
                params![item, state, attempt],
            )
        })
        .unwrap();
}

#[test]
fn head_wake_skips_observation_pages_without_a_pending_continuation() {
    use crate::inbox::scan::{head_wake_sequences, wake_sequences_for_continuation};

    let store = fixture(SESSION);
    store.prepare_deferred_migration_indexes().unwrap();
    let mut observation = wait(CURRENT);
    observation["retained_observation"] = json!("p".repeat(80_000));
    observe(&store, HEAD, &observation.to_string());
    let ordinary = post(
        &store,
        HEAD,
        InboxContext::core("peer", Attention::Wake),
        "peer",
        CURRENT,
    );
    let item = continuation(&store, HEAD, &key(SESSION, CURRENT), CURRENT);
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE inbox_item SET runner_next_step=1 WHERE item_id IN (?1,?2)",
                params![ordinary, item],
            )?;
            Ok(())
        })
        .unwrap();

    let sequences = |cold: bool, optimized: bool| {
        store
            .with_read(|c| {
                let read = || {
                    if optimized {
                        head_wake_sequences(c, HEAD)
                    } else {
                        let continuation = AccountContinuations::load(c, HEAD)?;
                        wake_sequences_for_continuation(c, HEAD, continuation.pending_claimable())
                    }
                };
                if cold {
                    let (result, pages) = crate::cold_read_test::count(c, read);
                    Ok((result?, pages))
                } else {
                    Ok((read()?, 0))
                }
            })
            .unwrap()
    };
    let (active, _) = sequences(false, true);
    assert_eq!(active, sequences(false, false).0);
    assert_eq!(active, (Some(2), Some(2)));

    set_state(&store, &item, "landed", None);
    let (before, old_pages) = sequences(true, false);
    let (after, new_pages) = sequences(true, true);
    assert_eq!(before, after);
    assert_eq!(after, (Some(1), Some(1)));
    eprintln!("head wake sequences: {old_pages} -> {new_pages} cold pages");
    assert!(new_pages * 2 < old_pages);
}

#[test]
fn account_continuation_currentness_is_owner_session_state_and_attempt_specific() {
    use PendingContinuation::*;

    for session in [SESSION, "plain-session"] {
        let store = fixture(session);
        observe(&store, HEAD, &wait(CURRENT).to_string());
        observe(&store, OTHER, &wait(CURRENT).to_string());
        let current = continuation(&store, HEAD, &key(session, CURRENT), CURRENT);
        let other = continuation(&store, OTHER, &key("other-session", CURRENT), CURRENT);
        let peer = post(
            &store,
            HEAD,
            InboxContext::core("peer", Attention::Wake),
            "peer",
            CURRENT,
        );
        let old: Vec<_> = (0..11)
            .map(|n| {
                let run = format!("z-old-{n}");
                continuation(&store, HEAD, &key(session, &run), &run)
            })
            .collect();
        let inert = [
            continuation(&store, HEAD, "not-an-account-key", CURRENT),
            continuation(&store, HEAD, &key("prior-session", CURRENT), CURRENT),
            continuation(
                &store,
                HEAD,
                &key(session, "z-reserved"),
                "contradictory-source",
            ),
            post(
                &store,
                HEAD,
                InboxContext::namespaced("not-core", FAMILY, FAMILY, Attention::Wake, false),
                &key(session, CURRENT),
                CURRENT,
            ),
        ];
        let statuses = classifications(&store);
        assert_eq!(statuses.len(), 16);
        assert_eq!(statuses[&current], Current);
        for id in &old {
            assert_eq!(statuses[id], ProvenSuperseded);
        }
        for id in &inert {
            assert_eq!(statuses[id], Inert);
        }
        assert!(!statuses.contains_key(&other));
        assert!(!statuses.contains_key(&peer));

        let evidence = || store.inbox_account_continuations(HEAD).unwrap();
        assert_eq!(evidence().pending_claimable(), Some(current.as_str()));
        assert_eq!(evidence().outstanding(), None);
        assert!(!evidence().owned_for_send(&current, ATTEMPT));
        set_state(&store, &old[0], "in_flight", Some(ATTEMPT));
        assert_eq!(evidence().outstanding(), None);
        assert!(!evidence().owned_for_send(&old[0], ATTEMPT));
        set_state(&store, &current, "in_flight", Some(ATTEMPT));
        let owned = evidence();
        assert_eq!(owned.pending_claimable(), None);
        assert_eq!(owned.outstanding(), Some(current.as_str()));
        assert!(owned.owned_for_send(&current, ATTEMPT));
        assert!(!owned.owned_for_send(&current, "other-attempt"));
        for id in old.iter().chain(&inert).chain([&other, &peer]) {
            assert!(!owned.owned_for_send(id, ATTEMPT));
        }
        set_state(&store, &current, "unconfirmed", Some(ATTEMPT));
        assert_eq!(evidence().outstanding(), Some(current.as_str()));
        assert_eq!(evidence().pending_claimable(), None);
        assert!(!evidence().owned_for_send(&current, ATTEMPT));
        set_state(&store, &current, "landed", None);
        assert!(evidence().reservation_receipt_exists());
        assert_eq!(evidence().pending_claimable(), None);
        assert_eq!(evidence().outstanding(), None);
        assert!(!evidence().owned_for_send(&current, ATTEMPT));
    }
}

#[test]
fn supersession_requires_positive_run_evidence() {
    use PendingContinuation::*;

    let store = fixture(SESSION);
    let recorded = "z-recorded-wait";
    let old = continuation(&store, HEAD, &key(SESSION, recorded), recorded);
    let unknown = continuation(&store, HEAD, &key(SESSION, "unknown"), "unknown");
    let unrelated = continuation(&store, HEAD, &key("previous-session", recorded), recorded);
    let latest = "a-newer-start";

    let assert_all_inert = || {
        assert_eq!(
            classifications(&store),
            BTreeMap::from([
                (old.clone(), Inert),
                (unknown.clone(), Inert),
                (unrelated.clone(), Inert),
            ])
        );
        let evidence = store.inbox_account_continuations(HEAD).unwrap();
        assert_eq!(evidence.pending_claimable(), None);
        assert_eq!(evidence.outstanding(), None);
        assert!(!evidence.owned_for_send(&old, ATTEMPT));
    };
    assert_all_inert(); // Missing observation.
    for observation in [
        "not-json".into(),
        json!({"latest_started_run": 42}).to_string(),
        json!({"last_account_wait_run": recorded}).to_string(),
        json!({"latest_started_run": latest, "recent_finished_runs": [recorded]}).to_string(),
        json!({"latest_started_run": recorded, "last_account_wait_run": recorded}).to_string(),
        json!({"latest_started_run": latest, "last_account_wait_run": recorded,
            "account_wait_continuation": wait(recorded)["account_wait_continuation"]})
        .to_string(),
        json!({"latest_started_run": recorded, "last_account_wait_run": latest,
            "account_wait_continuation": wait(recorded)["account_wait_continuation"]})
        .to_string(),
    ] {
        observe(&store, HEAD, &observation);
        assert_all_inert();
    }

    let superseded = json!({"latest_started_run": latest, "last_account_wait_run": recorded});
    observe(&store, HEAD, &superseded.to_string());
    assert_eq!(
        classifications(&store),
        BTreeMap::from([
            (old.clone(), ProvenSuperseded),
            (unknown.clone(), Inert),
            (unrelated.clone(), Inert),
        ])
    );
    store
        .with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            assert_eq!(withdraw_superseded(&tx, HEAD, 30)?, 1);
            tx.commit()
        })
        .unwrap();
    let withdrawn = store.inbox_get(&old).unwrap().unwrap();
    assert_eq!(withdrawn.state, ItemState::Retired);
    assert_eq!(withdrawn.retired_reason.as_deref(), Some("withdrawn"));
    assert_eq!(withdrawn.terminal_at_ms, Some(30));
    assert_eq!(
        store.inbox_get(&unknown).unwrap().unwrap().state,
        ItemState::Pending
    );
    assert_eq!(
        store.inbox_get(&unrelated).unwrap().unwrap().state,
        ItemState::Pending
    );
}

#[test]
fn keyed_withdrawal_checks_identity_even_when_receipt_exists() {
    let store = fixture(SESSION);
    let reserve_key = "account-wait:alfonso:head:fixture-head:a-current";
    let contradictory = continuation(&store, HEAD, reserve_key, "wrong-source-run");
    let matching = continuation(&store, HEAD, &key(SESSION, "another-run"), "another-run");
    let peer = continuation(
        &store,
        OTHER,
        &key("other-session", "another-run"),
        "another-run",
    );
    observe(&store, HEAD, &wait(CURRENT).to_string());
    let evidence = store.inbox_account_continuations(HEAD).unwrap();
    assert_eq!(evidence.reservation().unwrap().run_id, CURRENT);
    assert!(evidence.reservation_receipt_exists());
    assert_eq!(evidence.pending_claimable(), None);
    assert_eq!(
        classifications(&store)[&contradictory],
        PendingContinuation::Inert
    );
    assert!(!store
        .inbox_withdraw_account_continuation(HEAD, SESSION, CURRENT, 35)
        .unwrap());
    assert!(!store
        .inbox_withdraw_account_continuation(OTHER, SESSION, "another-run", 35)
        .unwrap());
    set_state(&store, &matching, "in_flight", Some(ATTEMPT));
    assert!(!store
        .inbox_withdraw_account_continuation(HEAD, SESSION, "another-run", 35)
        .unwrap());
    set_state(&store, &matching, "pending", None);
    assert!(store
        .inbox_withdraw_account_continuation(HEAD, SESSION, "another-run", 35)
        .unwrap());
    assert!(!store
        .inbox_withdraw_account_continuation(HEAD, SESSION, "another-run", 36)
        .unwrap());
    let withdrawn = store.inbox_get(&matching).unwrap().unwrap();
    assert_eq!(withdrawn.state, ItemState::Retired);
    assert_eq!(withdrawn.retired_reason.as_deref(), Some("withdrawn"));
    assert_eq!(withdrawn.terminal_at_ms, Some(35));
    for id in [&contradictory, &peer] {
        assert_eq!(
            store.inbox_get(id).unwrap().unwrap().state,
            ItemState::Pending
        );
    }
    assert_eq!(
        continuation(&store, HEAD, &key(SESSION, "another-run"), "another-run"),
        matching
    );
}

#[test]
fn account_continuation_sql_seeks_the_head_receipt_and_item_indexes() {
    let store = fixture(SESSION);
    store
        .with_read(|c| {
            for (sql, args, expected) in [
                (
                    OBSERVATION_SQL,
                    vec![HEAD],
                    vec!["SEARCH b USING INDEX", "SEARCH o USING INDEX"],
                ),
                (
                    RESERVED_SQL,
                    vec![
                        HEAD,
                        SESSION,
                        "account-wait:alfonso:head:fixture-head:a-current",
                        FAMILY,
                    ],
                    vec![
                        "SEARCH r USING INDEX sqlite_autoindex_inbox_receipt_1",
                        "SEARCH i USING INDEX sqlite_autoindex_inbox_item_1",
                        "SEARCH b USING INDEX",
                    ],
                ),
                (
                    PENDING_SQL,
                    vec![HEAD, FAMILY],
                    vec!["SEARCH inbox_item USING INDEX"],
                ),
                (
                    WITHDRAW_SQL,
                    vec!["item", "20"],
                    vec!["SEARCH inbox_item USING INDEX sqlite_autoindex_inbox_item_1"],
                ),
            ] {
                let details = c
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(rusqlite::params_from_iter(args), |r| r.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for seek in expected {
                    assert!(
                        details.iter().any(|line| line.starts_with(seek)),
                        "missing {seek}: {details:?}"
                    );
                }
                assert!(
                    details.iter().all(|line| !line.starts_with("SCAN ")),
                    "{details:?}"
                );
            }
            Ok(())
        })
        .unwrap();
}
