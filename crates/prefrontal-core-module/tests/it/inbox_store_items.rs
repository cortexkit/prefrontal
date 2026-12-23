use cortexkit_role_agent_inbox::{
    errors::{self, Code},
    post::{Attention, Content, Notice, PostReply, PostRequest, MAX_NOTICE_BYTES},
    read::ItemState,
    withdraw::WithdrawRequest,
};
use prefrontal_core_store::{
    dev_descriptor,
    flow_install::FlowBoardStamp,
    inbox::{InboxContext, InboxItem, InboxTarget, InboxTemplate, INBOX_RECEIPT_RETENTION_MS},
    open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::{json, Map};

struct Fixture {
    store: AlfonsoCoreStore,
    conn: Connection,
    dir: ScratchDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-store-items");
        let path = dir.join("store.sqlite");
        let store =
            open_migrated_for_tests(&dev_descriptor("inbox-store-items", path.to_string_lossy()))
                .unwrap();
        let conn = Connection::open(path).unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        Self { store, conn, dir }
    }

    fn insert(
        &self,
        ctx: &InboxContext,
        target: &InboxTarget,
        notice: &Notice,
        now: i64,
    ) -> PostReply {
        self.store
            .inbox_insert(ctx, target, notice, &[], now)
            .unwrap()
            .unwrap()
    }

    fn get(&self, reply: &PostReply) -> InboxItem {
        self.store
            .inbox_get(reply.item_id.as_ref().unwrap())
            .unwrap()
            .unwrap()
    }

    fn own(&self, reply: &PostReply, state: &str) {
        let attempt = format!("inbox-{}", reply.item_id.as_ref().unwrap());
        self.conn
            .execute(
                "INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,
            adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms)
            VALUES(?1,?1,'head','head-a','wake','head','{}',1,'now','sending',10)",
                [&attempt],
            )
            .unwrap();
        self.conn
            .execute(
                "UPDATE inbox_item SET state=?2,attempt_id=?3 WHERE item_id=?1",
                params![reply.item_id, state, attempt],
            )
            .unwrap();
    }

    fn worker(
        &self,
        state: &str,
        reason: Option<&str>,
        session: Option<&str>,
        finalized: Option<i64>,
    ) {
        self.conn.execute("INSERT OR REPLACE INTO manager_task(background_task_id,parent_session_id,
            parent_directory,description,task_state,status_snapshot,terminal_reason,session_id,
            finalized_at,time_created,time_updated) VALUES('task-a','parent','/test','test',?1,?1,?2,?3,?4,1,1)",
            params![state, reason, session, finalized]).unwrap();
    }
}

fn head() -> InboxTarget {
    InboxTarget::Head("head-a".into())
}
fn core() -> InboxContext {
    InboxContext::core("completion", Attention::Wake)
}
fn flow(id: &str) -> InboxContext {
    InboxContext::flow_sink(
        "reserved:basal",
        &FlowBoardStamp {
            flow_id: id.into(),
            flow_version: 1,
            code_hash: "0".repeat(64),
        },
        Attention::Wake,
    )
}
fn notice(key: &str) -> Notice {
    Notice::new(key, Content::text("hello"), Attention::Wake)
}
fn withdraw(f: &Fixture, ctx: &InboxContext, request: WithdrawRequest) -> String {
    f.store
        .inbox_withdraw(ctx, &head(), &request, 100)
        .unwrap()
        .state
        .as_str()
        .into()
}

#[test]
fn inbox_schema_contains_the_entire_claim_read_set_and_foreign_keys() {
    let f = Fixture::new();
    for table in [
        "inbox_item",
        "inbox_receipt",
        "inbox_attempt",
        "inbox_attempt_member",
        "inbox_attempt_notice",
        "inbox_claim_block",
        "inbox_release",
        "inbox_release_member",
        "inbox_dnd_layer",
        "inbox_dnd_interval",
        "inbox_follow_up_cutoff",
        "inbox_target_refusal",
    ] {
        f.conn.prepare(&format!("SELECT * FROM {table}")).unwrap();
    }
    let errors: Vec<String> = f
        .conn
        .prepare("PRAGMA foreign_key_check")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(errors.is_empty(), "{errors:?}");
}

#[test]
fn replay_returns_the_first_acceptance_even_after_withdrawal_and_restart() {
    let f = Fixture::new();
    let original = notice("first");
    let first = f.insert(&core(), &head(), &original, 10);
    assert_eq!(
        withdraw(&f, &core(), WithdrawRequest::idempotency("first")),
        "withdrawn"
    );
    let path = f.dir.join("store.sqlite");
    drop(f.store);
    let store =
        open_migrated_for_tests(&dev_descriptor("inbox-store-items", path.to_string_lossy()))
            .unwrap();
    assert_eq!(
        store
            .inbox_insert(&core(), &head(), &original, &[], 1000)
            .unwrap()
            .unwrap(),
        first
    );
    assert_eq!(
        store
            .inbox_get(first.item_id.as_ref().unwrap())
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("withdrawn")
    );
}

#[test]
fn equality_is_jcs_over_every_specified_field_not_object_order() {
    let f = Fixture::new();
    let mut original = notice("jcs");
    original.data = Some(serde_json::from_str(r#"{"z":1.0,"a":{"b":2,"a":3}}"#).unwrap());
    let first = f.insert(&core(), &head(), &original, 10);
    let mut reordered = original.clone();
    reordered.data = Some(serde_json::from_str(r#"{"a":{"a":3,"b":2},"z":1}"#).unwrap());
    assert_eq!(f.insert(&core(), &head(), &reordered, 20), first);
    let mut changes = Vec::new();
    let mut changed = original.clone();
    changed.content = Content::text("different");
    changes.push(changed);
    let mut changed = original.clone();
    changed.attention = Attention::Ride;
    changes.push(changed);
    let mut changed = original.clone();
    changed.replace_key = Some("replace".into());
    changes.push(changed);
    let mut changed = original.clone();
    changed.deliver_after_ms = Some(30);
    changes.push(changed);
    let mut changed = original.clone();
    changed.expires_at_ms = Some(40);
    changes.push(changed);
    let mut changed = original.clone();
    changed.links = Some(vec![]);
    changes.push(changed);
    let mut changed = original.clone();
    changed.data = Some(Map::new());
    changes.push(changed);
    for changed in changes {
        let refusal = f
            .store
            .inbox_insert(&core(), &head(), &changed, &[], 50)
            .unwrap()
            .unwrap_err();
        assert_eq!(refusal.code, Code::IdempotencyConflict);
    }
    assert_eq!(
        f.conn
            .query_row("SELECT count(*) FROM inbox_item", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn namespace_comes_from_attested_flow_sink_not_caller_flow_id() {
    let f = Fixture::new();
    let mut request = PostRequest::owner_notice(
        "forged-other-flow",
        notice("same-key").with_replace_key("same-edition"),
    );
    request.notice.data = Some(
        serde_json::from_value(json!({"principal":"core","flow_id":"forged-other-flow"})).unwrap(),
    );
    let a = f
        .store
        .inbox_post(&flow("flow-a"), &head(), &request, &[], 10)
        .unwrap()
        .unwrap();
    let b = f
        .store
        .inbox_post(&flow("flow-b"), &head(), &request, &[], 11)
        .unwrap()
        .unwrap();
    assert_ne!(a.item_id, b.item_id);
    assert_eq!(f.get(&a).principal, "reserved:basal");
    assert_eq!(f.get(&a).delegated_source, "flow-a");
    assert_eq!(f.get(&b).delegated_source, "flow-b");
    request.flow_id = Some("yet-another-forgery".into());
    assert_eq!(
        f.store
            .inbox_post(&flow("flow-a"), &head(), &request, &[], 12)
            .unwrap()
            .unwrap(),
        a
    );
    request.notice.idempotency_key = "next".into();
    f.store
        .inbox_post(&flow("flow-a"), &head(), &request, &[], 13)
        .unwrap()
        .unwrap();
    assert_eq!(f.get(&a).retired_reason.as_deref(), Some("replaced"));
    assert_eq!(f.get(&b).state, ItemState::Pending);
    assert_eq!(
        withdraw(
            &f,
            &flow("flow-c"),
            WithdrawRequest::replace("same-edition")
        ),
        "not_found"
    );
}

#[test]
fn principal_target_kind_target_id_and_core_family_isolate_keys() {
    let f = Fixture::new();
    f.worker("running", None, Some("session"), None);
    let stamped = FlowBoardStamp {
        flow_id: "flow".into(),
        flow_version: 1,
        code_hash: "0".repeat(64),
    };
    let n = notice("shared").with_replace_key("shared");
    let contexts = [
        flow("flow"),
        InboxContext::flow_sink("other-carrier", &stamped, Attention::Wake),
        core(),
        InboxContext::core("ask", Attention::Wake),
    ];
    let mut ids = std::collections::HashSet::new();
    for ctx in contexts {
        for target in [
            head(),
            InboxTarget::Head("task-a".into()),
            InboxTarget::Worker("task-a".into()),
        ] {
            assert!(ids.insert(f.insert(&ctx, &target, &n, 10).item_id));
        }
    }
    assert_eq!(ids.len(), 12);
}

#[test]
fn replacement_preserves_stronger_attention_clamps_and_takes_newest_timing() {
    let f = Fixture::new();
    let a = f.insert(
        &core(),
        &head(),
        &notice("a")
            .with_replace_key("r")
            .with_deliver_after_ms(20)
            .with_expires_at_ms(90),
        10,
    );
    let clamped = InboxContext::core("completion", Attention::Ride);
    let mut next = notice("b")
        .with_replace_key("r")
        .with_deliver_after_ms(80)
        .with_expires_at_ms(100);
    next.attention = Attention::Silent;
    let b = f.insert(&clamped, &head(), &next, 11);
    assert_eq!(f.get(&a).retired_reason.as_deref(), Some("replaced"));
    assert_eq!(f.get(&b).notice.attention, Attention::Ride);
    assert_eq!(f.get(&b).notice.deliver_after_ms, Some(80));
    assert_eq!(f.get(&b).notice.expires_at_ms, Some(100));
    let mut newest = notice("c").with_replace_key("r");
    newest.attention = Attention::Silent;
    let c = f.insert(&core(), &head(), &newest, 12);
    assert_eq!(f.get(&c).notice.attention, Attention::Ride);
    assert_eq!(f.get(&c).notice.deliver_after_ms, None);
    assert_eq!(f.get(&c).notice.expires_at_ms, None);
    assert!(
        f.get(&a).insert_seq < f.get(&b).insert_seq && f.get(&b).insert_seq < f.get(&c).insert_seq
    );
}

#[test]
fn replacement_never_rewrites_in_flight_or_unconfirmed_editions() {
    for state in ["in_flight", "unconfirmed"] {
        let f = Fixture::new();
        let old = f.insert(&core(), &head(), &notice("old").with_replace_key("r"), 10);
        f.own(&old, state);
        let snapshot = f.get(&old);
        let mut next = notice("new").with_replace_key("r");
        next.attention = Attention::Silent;
        let new = f.insert(&core(), &head(), &next, 20);
        assert_eq!(f.get(&old), snapshot);
        assert_eq!(f.get(&new).state, ItemState::Pending);
        assert_eq!(f.get(&new).notice.attention, Attention::Silent);
    }
}

#[test]
fn expired_pending_editions_do_not_lend_attention_to_replacements() {
    let f = Fixture::new();
    let old = f.insert(
        &core(),
        &head(),
        &notice("old").with_replace_key("r").with_expires_at_ms(20),
        10,
    );
    let mut next = notice("new").with_replace_key("r");
    next.attention = Attention::Silent;
    let new = f.insert(&core(), &head(), &next, 20);
    assert_eq!(f.get(&old).retired_reason.as_deref(), Some("expired"));
    assert_eq!(f.get(&new).notice.attention, Attention::Silent);
}

#[test]
fn expired_items_are_not_withdrawable_and_do_not_consume_pending_capacity() {
    let f = Fixture::new();
    for i in 0..64 {
        f.insert(
            &flow("a"),
            &head(),
            &notice(&i.to_string()).with_expires_at_ms(20),
            10,
        );
    }
    assert_eq!(
        withdraw(&f, &flow("a"), WithdrawRequest::idempotency("0")),
        "not_found"
    );
    f.insert(&flow("a"), &head(), &notice("fresh"), 100);
    assert_eq!(
        f.conn
            .query_row(
                "SELECT count(*) FROM inbox_item WHERE state='pending'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
}

#[test]
fn concurrent_retries_share_one_durable_acceptance() {
    let f = Fixture::new();
    let store = &f.store;
    let barrier = std::sync::Barrier::new(8);
    let replies = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|_| {
                scope.spawn(|| {
                    barrier.wait();
                    store
                        .inbox_insert(&core(), &head(), &notice("concurrent"), &[], 10)
                        .unwrap()
                        .unwrap()
                })
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert!(replies.iter().all(|reply| reply == &replies[0]));
    assert_eq!(
        f.conn
            .query_row("SELECT count(*) FROM inbox_item", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn withdraw_by_idempotency_key_targets_one_edition_and_replace_prefers_pending() {
    let f = Fixture::new();
    let old = f.insert(&core(), &head(), &notice("old").with_replace_key("r"), 10);
    f.own(&old, "in_flight");
    let new = f.insert(&core(), &head(), &notice("new").with_replace_key("r"), 20);
    assert_eq!(
        withdraw(&f, &core(), WithdrawRequest::idempotency("old")),
        "in_flight"
    );
    assert_eq!(f.get(&new).state, ItemState::Pending);
    assert_eq!(
        withdraw(&f, &core(), WithdrawRequest::replace("r")),
        "withdrawn"
    );
    assert_eq!(f.get(&new).retired_reason.as_deref(), Some("withdrawn"));
    assert_eq!(f.get(&old).state, ItemState::InFlight);
    assert_eq!(
        withdraw(&f, &core(), WithdrawRequest::idempotency("old")),
        "in_flight"
    );
    assert_eq!(
        withdraw(&f, &core(), WithdrawRequest::idempotency("new")),
        "not_found"
    );
}

#[test]
fn withdraw_without_pending_reports_each_newest_edition_state_without_mutation() {
    for (state, landing_kind, expected) in [
        ("in_flight", None, "in_flight"),
        ("unconfirmed", None, "unconfirmed"),
        ("landed", Some("body"), "already_delivered"),
        ("landed", Some("summary"), "already_delivered"),
        ("retired", None, "not_found"),
    ] {
        let f = Fixture::new();
        let reply = f.insert(&core(), &head(), &notice("k").with_replace_key("r"), 10);
        f.conn
            .execute(
                "UPDATE inbox_item SET state=?2,landing_kind=?3 WHERE item_id=?1",
                params![reply.item_id, state, landing_kind],
            )
            .unwrap();
        let before = f.get(&reply);
        for request in [
            WithdrawRequest::idempotency("k"),
            WithdrawRequest::replace("r"),
        ] {
            assert_eq!(
                withdraw(&f, &core(), request),
                expected,
                "{state}/{landing_kind:?}"
            );
            assert_eq!(f.get(&reply), before);
        }
    }
    let f = Fixture::new();
    assert_eq!(
        withdraw(&f, &core(), WithdrawRequest::replace("missing")),
        "not_found"
    );
}

#[test]
fn sixty_fifth_pending_item_is_retryable_and_replacement_at_capacity_is_allowed() {
    let f = Fixture::new();
    for i in 0..64 {
        f.insert(
            &flow("a"),
            &head(),
            &notice(&format!("key-{i}")).with_replace_key(format!("r-{i}")),
            10,
        );
    }
    let extra = notice("extra");
    let refusal = f
        .store
        .inbox_insert(&flow("a"), &head(), &extra, &[], 20)
        .unwrap()
        .unwrap_err();
    assert_eq!(refusal.code, Code::InboxFull);
    assert!(!refusal.is_terminal());
    f.insert(&flow("b"), &head(), &extra, 20);
    f.insert(&flow("a"), &InboxTarget::Head("other".into()), &extra, 20);
    f.insert(
        &flow("a"),
        &head(),
        &notice("replacement").with_replace_key("r-0"),
        20,
    );
    assert_eq!(
        withdraw(&f, &flow("a"), WithdrawRequest::idempotency("key-1")),
        "withdrawn"
    );
    f.insert(&flow("a"), &head(), &extra, 30);
    for code in errors::CODES
        .iter()
        .copied()
        .chain(["target_terminal", "future-refusal"])
    {
        assert_eq!(errors::is_terminal(code), code != "inbox_full", "{code}");
    }
}

#[test]
fn core_internal_families_do_not_drop_the_sixty_fifth_pending_item() {
    let f = Fixture::new();
    for i in 0..65 {
        f.insert(&core(), &head(), &notice(&i.to_string()), 10);
    }
    assert_eq!(
        f.conn
            .query_row(
                "SELECT count(*) FROM inbox_item WHERE state='pending'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        65
    );
}

#[test]
fn whole_compact_json_notice_cap_includes_metadata_and_exact_boundary() {
    let f = Fixture::new();
    let mut exact = Notice::new("exact", Content::text(""), Attention::Wake)
        .with_data(serde_json::from_value(json!({"metadata":"payload"})).unwrap());
    let overhead = serde_json::to_vec(&exact).unwrap().len();
    exact.content = Content::text("x".repeat(MAX_NOTICE_BYTES - overhead));
    assert_eq!(serde_json::to_vec(&exact).unwrap().len(), 16_384);
    f.insert(&core(), &head(), &exact, 10);
    let mut too_big = exact.clone();
    too_big.content = Content::text("x".repeat(MAX_NOTICE_BYTES - overhead + 1));
    assert_eq!(serde_json::to_vec(&too_big).unwrap().len(), 16_385);
    // An existing key conflicts before fresh size validation.
    assert_eq!(
        f.store
            .inbox_insert(&core(), &head(), &too_big, &[], 20)
            .unwrap()
            .unwrap_err()
            .code,
        Code::IdempotencyConflict
    );
    too_big.idempotency_key = "fresh".into();
    assert_eq!(
        f.store
            .inbox_insert(&core(), &head(), &too_big, &[], 20)
            .unwrap()
            .unwrap_err()
            .code,
        Code::ContentTooLarge
    );
    let huge_data =
        notice("data").with_data(serde_json::from_value(json!({"big":"é".repeat(9000)})).unwrap());
    assert_eq!(
        f.store
            .inbox_insert(&core(), &head(), &huge_data, &[], 20)
            .unwrap()
            .unwrap_err()
            .code,
        Code::ContentTooLarge
    );
    assert_eq!(
        f.conn
            .query_row("SELECT count(*) FROM inbox_item", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn unknown_template_and_disallowed_principal_are_refused_after_receipt_lookup() {
    let f = Fixture::new();
    let n = Notice::new(
        "template",
        Content::template("completion/v1", Map::new()),
        Attention::Wake,
    );
    assert_eq!(
        f.store
            .inbox_insert(&core(), &head(), &n, &[], 10)
            .unwrap()
            .unwrap_err()
            .code,
        Code::TemplateUnknown
    );
    let catalog = [InboxTemplate {
        id: "completion/v1",
        principals: &["core"],
    }];
    assert_eq!(
        f.store
            .inbox_insert(&flow("a"), &head(), &n, &catalog, 10)
            .unwrap()
            .unwrap_err()
            .code,
        Code::TemplateNotAllowed
    );
    let first = f
        .store
        .inbox_insert(&core(), &head(), &n, &catalog, 10)
        .unwrap()
        .unwrap();
    assert_eq!(
        f.store
            .inbox_insert(&core(), &head(), &n, &[], 20)
            .unwrap()
            .unwrap(),
        first
    );
}

#[test]
fn non_resumable_terminal_workers_refuse_but_acceptance_replay_survives_terminality() {
    let f = Fixture::new();
    let target = InboxTarget::Worker("task-a".into());
    f.worker("running", None, Some("session"), None);
    let first = f.insert(&core(), &target, &notice("first"), 10);
    f.conn.execute("UPDATE manager_task SET task_state='cancelled',status_snapshot='cancelled',terminal_reason='user_cancelled'", []).unwrap();
    assert_eq!(f.insert(&core(), &target, &notice("first"), 20), first);
    assert_eq!(
        f.store
            .inbox_insert(&core(), &target, &notice("fresh"), &[], 20)
            .unwrap()
            .unwrap_err()
            .code
            .as_str(),
        "target_terminal"
    );
}

#[test]
fn worker_admission_matches_terminal_follow_up_policy() {
    use prefrontal_core::manager::store::ManagerTaskStore;
    let f = Fixture::new();
    // A parent's answer may revive a resumable terminal worker, so it is the
    // family that tracks `can_follow_up`. A notice that only reports on the
    // worker never revives it: it is refused for every finished state.
    let answer = || InboxContext::core("parent_answer_to_worker", Attention::Wake);
    for state in ["running", "completed", "error", "cancelled", "interrupt"] {
        for reason in [
            None,
            Some("user_cancelled"),
            Some("circuit_breaker"),
            Some("host_interrupted"),
            Some("broca_interrupted"),
            Some("shutdown"),
        ] {
            for session in [None, Some(""), Some("session")] {
                for finalized in [None, Some(1)] {
                    f.worker(state, reason, session, finalized);
                    let task = f.store.get_task("task-a").unwrap().unwrap();
                    for (family, context, should_admit) in [
                        (
                            "parent_answer_to_worker",
                            answer(),
                            state == "running" || task.can_follow_up(),
                        ),
                        // Only a finished worker refuses the reporting notice;
                        // a running one still admits it.
                        ("completion", core(), state == "running"),
                    ] {
                        let key = format!("{family}/{state}/{reason:?}/{session:?}/{finalized:?}");
                        let result = f
                            .store
                            .inbox_insert(
                                &context,
                                &InboxTarget::Worker("task-a".into()),
                                &notice(&key),
                                &[],
                                10,
                            )
                            .unwrap();
                        assert_eq!(
                            result.is_ok(),
                            should_admit,
                            "{family}/{state}/{reason:?}/{session:?}/{finalized:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn receipts_remain_seven_days_after_terminal_and_never_age_out_in_flight_or_unconfirmed() {
    let f = Fixture::new();
    let pending = f.insert(&core(), &head(), &notice("pending"), 1);
    let unconfirmed = f.insert(&core(), &head(), &notice("unknown"), 1);
    let in_flight = f.insert(&core(), &head(), &notice("inflight"), 1);
    f.own(&unconfirmed, "unconfirmed");
    f.own(&in_flight, "in_flight");
    let retired = f.insert(&core(), &head(), &notice("retired"), 1);
    assert_eq!(
        withdraw(&f, &core(), WithdrawRequest::idempotency("retired")),
        "withdrawn"
    );
    let landed = f.insert(&core(), &head(), &notice("landed"), 1);
    f.conn
        .execute(
            "UPDATE inbox_item SET state='landed',terminal_at_ms=100 WHERE item_id=?1",
            params![landed.item_id],
        )
        .unwrap();
    assert_eq!(
        f.store
            .prune_inbox_receipts(100 + INBOX_RECEIPT_RETENTION_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(
        f.insert(
            &core(),
            &head(),
            &notice("retired"),
            100 + INBOX_RECEIPT_RETENTION_MS - 1
        ),
        retired
    );
    assert_eq!(
        f.store
            .prune_inbox_receipts(100 + INBOX_RECEIPT_RETENTION_MS)
            .unwrap(),
        2
    );
    for reply in [pending, unconfirmed, in_flight] {
        let n = f.get(&reply).notice;
        assert_eq!(
            f.insert(&core(), &head(), &n, 10 * INBOX_RECEIPT_RETENTION_MS),
            reply
        );
    }
}

#[test]
fn failed_receipt_write_rolls_back_both_replacement_and_new_item() {
    let f = Fixture::new();
    let old = f.insert(&core(), &head(), &notice("old").with_replace_key("r"), 10);
    f.conn
        .execute_batch(
            "CREATE TRIGGER deny_inbox_receipt BEFORE INSERT ON inbox_receipt
        BEGIN SELECT RAISE(ABORT, 'receipt write refused'); END;",
        )
        .unwrap();
    assert!(f
        .store
        .inbox_insert(
            &core(),
            &head(),
            &notice("new").with_replace_key("r"),
            &[],
            20
        )
        .is_err());
    assert_eq!(f.get(&old).state, ItemState::Pending);
    assert_eq!(
        f.conn
            .query_row("SELECT count(*) FROM inbox_item", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn insert_sequence_is_store_wide_and_survives_deletion() {
    let f = Fixture::new();
    let a = f.insert(&core(), &head(), &notice("a"), 10);
    let b = f.insert(
        &flow("b"),
        &InboxTarget::Head("different".into()),
        &notice("b"),
        10,
    );
    let last_seq = f.get(&b).insert_seq;
    assert!(last_seq > f.get(&a).insert_seq);
    f.conn
        .execute(
            "DELETE FROM inbox_receipt WHERE item_id=?1",
            params![b.item_id],
        )
        .unwrap();
    f.conn
        .execute(
            "DELETE FROM inbox_item WHERE item_id=?1",
            params![b.item_id],
        )
        .unwrap();
    let c = f.insert(&core(), &head(), &notice("c"), 10);
    assert!(f.get(&c).insert_seq > last_seq);
}
