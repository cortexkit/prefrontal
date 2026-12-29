//! A head's inbox and DND tools: who may list and read which items, what a
//! read changes, how a user DND layer hides held bodies,
//! and the agent's own DND layer. Calls go through `InboxTools` with a route
//! context the test constructs (standing in for the daemon-bound route);
//! items and DND layers are real store rows. Some fixtures set the item's
//! starting delivery state directly.

use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use prefrontal_core_module::inbox::render::EmptyTemplateCatalog;
use prefrontal_core_module::inbox::tools::{
    definitions, render_reply, InboxToolRoute, InboxTools, DND_END, DND_SET, INBOX,
    LIST as INBOX_LIST, READ as INBOX_READ, TOOL_NAMES,
};

/// The single `inbox` tool takes its action as an argument; tests name the
/// action and this adds it to the call's arguments.
fn with_action(action: &str, arguments: Value) -> Value {
    let mut object = match arguments {
        Value::Object(map) => map,
        Value::Null => serde_json::Map::new(),
        other => return other,
    };
    object.insert("action".into(), json!(action));
    Value::Object(object)
}
use prefrontal_core_module::persona::tool_gate::{
    HEAD_PROVIDER_CAPABILITIES, PRIMARY_ONLY_AGENT_SURFACE_TOOLS,
};
use prefrontal_core_store::{
    dev_descriptor, inbox::*, open_migrated_for_tests, sql_for_deferred_indexes, AlfonsoCoreStore,
    ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};

const T0: i64 = 1_000_000;
const MINUTE: i64 = 60 * 1000;
const FAMILIES: &[&str] = &["completion", "peer", "room", "user_message"];

#[test]
fn cleared_held_result_read_refuses_by_name_instead_of_rendering_a_stub() {
    use prefrontal_core_module::inbox::render::{render_item, RenderError, RenderMode};
    use prefrontal_core_store::relay_record::RELAY_RESULT_REPLAY_WINDOW_MS;
    for state in ["landed", "retired"] {
        let f = Fixture::new();
        let id = f.post("external_event", head("head-a"), "private-screen", Attention::Wake, false,
            json!({"kind":"result","result":{"body_cleared":true,"text":"private-screen"},"full_text":"private-screen"}));
        f.shape(&id, state, Some("body"), None);
        assert!(
            !f.item(&id).body_cleared,
            "provider JSON cannot forge retention"
        );
        let before = f
            .call("session-a", INBOX_READ, json!({"item_id":id}), T0)
            .unwrap();
        assert!(before["body"].as_str().unwrap().contains("private-screen"));
        f.store
            .sweep_relay_results(T0 + RELAY_RESULT_REPLAY_WINDOW_MS - 1)
            .unwrap();
        assert!(!f.item(&id).body_cleared);
        f.store
            .sweep_relay_results(T0 + RELAY_RESULT_REPLAY_WINDOW_MS)
            .unwrap();
        assert!(f.item(&id).body_cleared);
        assert_eq!(
            f.call(
                "session-a",
                INBOX_READ,
                json!({"item_id":id}),
                T0 + RELAY_RESULT_REPLAY_WINDOW_MS
            ),
            Err("result_no_longer_held".into())
        );
        assert_eq!(
            render_item(&f.item(&id), None, RenderMode::Idle, &EmptyTemplateCatalog),
            Err(RenderError::ResultNoLongerHeld)
        );
    }
}

struct Fixture {
    store: AlfonsoCoreStore,
    conn: Connection,
    _dir: ScratchDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-tools");
        let path = dir.join("store.sqlite");
        let store = open_migrated_for_tests(&dev_descriptor("inbox-tools", path.to_string_lossy()))
            .unwrap();
        let conn = Connection::open(path).unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        conn.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('test-machine','local','local')", []).unwrap();
        let f = Self {
            store,
            conn,
            _dir: dir,
        };
        f.add_agent("head-a", "head", "pi", "session-a");
        f.add_agent("head-b", "head", "opencode", "session-b");
        // A Broca-bound worker and a worker bound to another residence, both
        // launched by head-a, and one worker launched by head-b. Each worker
        // scope names its head, as a launch records it.
        f.add_task("task-a1", "session-a", Some(("broca", "head-a")));
        f.add_task("task-a2", "session-a", Some(("opencode", "head-a")));
        f.add_task("task-b1", "session-b", Some(("broca", "head-b")));
        f
    }

    /// A live agent at `session`; a head also gets its head scope row, whose
    /// ref is the agent's for life.
    fn add_agent(&self, id: &str, role: &str, harness: &str, session: &str) {
        self.conn.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
            VALUES(?1,?1,'fixture',?2,CASE WHEN ?2 IN ('head','hiree') THEN 'project-'||?1 END,'test-machine',?3,?4,1,'live',1,1)",
            params![id, role, harness, residence_address(harness, session)]).unwrap();
        if role == "head" {
            self.conn.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
                VALUES(lower(hex(randomblob(16))),'head',1,?2,?1,?3,1,1)", params![id, harness, session]).unwrap();
        }
    }

    /// A running worker task launched from `parent_session`. `scope` is its
    /// worker scope row's harness and the head its `parent_ref` names; `None`
    /// leaves the task without a scope row.
    fn add_task(&self, id: &str, parent_session: &str, scope: Option<(&str, &str)>) {
        let session = format!("{id}-session");
        self.conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,task_state,status_snapshot,session_id,time_created,time_updated)
            VALUES(?1,?2,'/test','test','running','running',?3,1,1)", params![id, parent_session, session]).unwrap();
        if let Some((harness, head)) = scope {
            self.conn.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,parent_ref,created_at,updated_at)
                VALUES(lower(hex(randomblob(16))),'worker',7,?2,?1,?3,(SELECT scope_ref FROM session_scope WHERE agent_id=?4),1,1)",
                params![id, harness, session, head]).unwrap();
        }
    }

    fn tools(&self) -> InboxTools<'_> {
        InboxTools::new(&self.store, &EmptyTemplateCatalog, FAMILIES)
    }

    fn call(&self, session: &str, name: &str, arguments: Value, now: i64) -> Result<Value, String> {
        self.call_on(head_route(session), name, arguments, now)
    }

    fn call_on(
        &self,
        route: InboxToolRoute<'_>,
        name: &str,
        arguments: Value,
        now: i64,
    ) -> Result<Value, String> {
        self.tools()
            .call(&route, INBOX, &with_action(name, arguments), now)
            .map_err(|refusal| {
                // No test expects a store failure; show it instead of a code.
                assert_ne!(refusal.code, "store_error", "{}", refusal.message);
                refusal.code.to_string()
            })
    }

    fn post(
        &self,
        family: &str,
        target: InboxTarget,
        key: &str,
        attention: Attention,
        exempt: bool,
        source: Value,
    ) -> String {
        let context = InboxContext::core(family, Attention::Wake).with_source(source, exempt);
        let notice = Notice::new(key, Content::text(format!("body of {key}")), attention);
        self.store
            .inbox_insert(&context, &target, &notice, &[], T0)
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    fn post_head(&self, family: &str, key: &str) -> String {
        self.post(
            family,
            head("head-a"),
            key,
            Attention::Wake,
            false,
            json!({}),
        )
    }

    /// Shapes an item's state directly; see the module comment.
    fn shape(&self, id: &str, state: &str, landing: Option<&str>, read_at: Option<i64>) {
        self.conn
            .execute(
                "UPDATE inbox_item SET state=?2,landing_kind=?3,read_at_ms=?4,
                 retired_reason=CASE WHEN ?2='retired' THEN 'withdrawn' END,
                 terminal_at_ms=CASE WHEN ?2 IN ('landed','retired') THEN ?5 END WHERE item_id=?1",
                params![id, state, landing, read_at, T0],
            )
            .unwrap();
    }

    fn item(&self, id: &str) -> InboxItem {
        self.store.inbox_get(id).unwrap().unwrap()
    }

    /// The whole stored row except `read_at_ms`, as text.
    fn row_without_read_at(&self, id: &str) -> Vec<String> {
        let mut statement = self
            .conn
            .prepare("SELECT * FROM inbox_item WHERE item_id=?1")
            .unwrap();
        let names = statement
            .column_names()
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>();
        statement
            .query_row([id], |r| {
                Ok(names
                    .iter()
                    .enumerate()
                    .filter(|(_, name)| name.as_str() != "read_at_ms")
                    .map(|(index, name)| format!("{name}={:?}", r.get_ref(index).unwrap()))
                    .collect())
            })
            .unwrap()
    }

    fn count(&self, sql: &str) -> i64 {
        self.conn.query_row(sql, [], |r| r.get(0)).unwrap()
    }

    fn listed(&self, session: &str, arguments: Value) -> Vec<Value> {
        self.call(session, INBOX_LIST, arguments, T0 + 10).unwrap()["items"]
            .as_array()
            .unwrap()
            .clone()
    }

    fn listed_ids(&self, session: &str, arguments: Value) -> Vec<String> {
        let mut ids = self
            .listed(session, arguments)
            .iter()
            .map(|entry| entry["item_id"].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        ids.sort();
        ids
    }

    fn layers(&self, agent: &str) -> Vec<(DndLayerKey, i64)> {
        self.store
            .inbox_dnd_layers_for(agent)
            .unwrap()
            .into_iter()
            .map(|layer| {
                (
                    layer.key,
                    layer.until_ms.expect("fixture uses timed layers"),
                )
            })
            .collect()
    }

    fn room_post(&self, seq: i64, text: &str) {
        self.conn
            .execute(
                "INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at)
                 VALUES('room-a',?1,'post','agent',?2,1)",
                params![seq, json!({ "text": text }).to_string()],
            )
            .unwrap();
    }

    fn room_fold(&self, key: &str, generation: i64) -> String {
        use prefrontal_base::inbox::family_d::ROOM_POST_FOLD_TEMPLATE;
        self.store
            .inbox_insert(
                &InboxContext::core("room_post", Attention::Wake).with_source(
                    json!({"room_fold":{"room_id":"room-a","agent_id":"head-a","generation":generation}}),
                    false,
                ),
                &head("head-a"),
                &Notice::new(
                    key,
                    Content::template(ROOM_POST_FOLD_TEMPLATE, Default::default()),
                    Attention::Wake,
                ),
                &[InboxTemplate {
                    id: ROOM_POST_FOLD_TEMPLATE,
                    principals: &["core"],
                }],
                T0,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    fn read_room_fold(&self, item_id: &str, now: i64) -> Value {
        use prefrontal_base::inbox::family_a::CoreTemplates;

        InboxTools::new(&self.store, &CoreTemplates::without_store(), &["room_post"])
            .call(
                &head_route("session-a"),
                INBOX,
                &with_action(INBOX_READ, json!({"item_id": item_id})),
                now,
            )
            .unwrap()
    }

    fn claim(&self, ids: &[String], now: i64) -> ClaimReply {
        self.store
            .inbox_claim(&InboxClaim {
                target: head("head-a"),
                candidate_ids: ids.to_vec(),
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: now,
            })
            .unwrap()
    }

    fn freeze(&self, claim: &ClaimedInbox, now: i64) {
        self.freeze_with(claim, b"delivery".to_vec(), now);
    }

    fn freeze_with(&self, claim: &ClaimedInbox, bytes: Vec<u8>, now: i64) {
        assert_eq!(
            self.store
                .inbox_commit_bytes(&BytesCommit {
                    attempt_id: claim.attempt.attempt_id.clone(),
                    members: claim
                        .items
                        .iter()
                        .map(|item| RenderedMember {
                            item_id: item.item_id.clone(),
                            kept: true,
                            render_failed: false,
                            counted_only: false,
                        })
                        .collect(),
                    bytes,
                    bytes_hash: "hash".into(),
                    wire_request: json!({}),
                    named_unconfirmed: vec![],
                    ride_only_ids: vec![],
                    now_ms: now,
                })
                .unwrap(),
            BytesReply::Ready
        );
    }

    fn land(&self, claim: &ClaimedInbox, now: i64) {
        self.freeze(claim, now);
        assert!(self
            .store
            .inbox_mark_sending(&claim.attempt.attempt_id, now + 1)
            .unwrap());
        self.store
            .inbox_receipt(&claim.attempt.attempt_id, &ReceiptOutcome::Landed, now + 2)
            .unwrap();
    }
}

fn head(id: &str) -> InboxTarget {
    InboxTarget::Head(id.into())
}

fn worker(id: &str) -> InboxTarget {
    InboxTarget::Worker(id.into())
}

fn head_route(session: &str) -> InboxToolRoute<'_> {
    InboxToolRoute {
        session,
        worker_route: false,
    }
}

fn sorted(mut ids: Vec<String>) -> Vec<String> {
    ids.sort();
    ids
}

#[test]
fn inbox_list_shows_the_callers_and_its_child_tasks_listable_items_as_metadata_only() {
    let f = Fixture::new();
    let pending = f.post_head("completion", "pending");
    let in_flight = f.post_head("completion", "in-flight");
    let unconfirmed = f.post_head("peer", "unconfirmed");
    let summary = f.post_head("peer", "summary-unread");
    let summary_read = f.post_head("peer", "summary-read");
    let landed = f.post_head("peer", "landed-body");
    let retired = f.post_head("peer", "retired");
    f.shape(&in_flight, "in_flight", None, None);
    f.shape(&unconfirmed, "unconfirmed", None, None);
    f.shape(&summary, "landed", Some("summary"), None);
    f.shape(&summary_read, "landed", Some("summary"), Some(T0 + 1));
    f.shape(&landed, "landed", Some("body"), None);
    f.shape(&retired, "retired", None, None);
    let broca_worker = f.post(
        "completion",
        worker("task-a1"),
        "w1",
        Attention::Wake,
        false,
        json!({}),
    );
    let other_residence = f.post(
        "completion",
        worker("task-a2"),
        "w2",
        Attention::Ride,
        false,
        json!({}),
    );
    f.shape(&other_residence, "unconfirmed", None, None);
    let foreign_head = f.post(
        "peer",
        head("head-b"),
        "b",
        Attention::Wake,
        false,
        json!({}),
    );
    let foreign_worker = f.post(
        "peer",
        worker("task-b1"),
        "b1",
        Attention::Wake,
        false,
        json!({}),
    );

    let entries = f.listed("session-a", json!({}));
    let ids = sorted(
        entries
            .iter()
            .map(|e| e["item_id"].as_str().unwrap().into())
            .collect(),
    );
    assert_eq!(
        ids,
        sorted(vec![
            pending.clone(),
            in_flight.clone(),
            unconfirmed.clone(),
            summary.clone(),
            broca_worker.clone(),
            other_residence.clone(),
        ])
    );
    let state_of = |id: &str| {
        entries
            .iter()
            .find(|e| e["item_id"] == id)
            .map(|e| (e["state"].as_str().unwrap().to_string(), e["held"].clone()))
            .unwrap()
    };
    assert_eq!(state_of(&pending), ("pending".into(), json!(false)));
    assert_eq!(state_of(&in_flight), ("in_flight".into(), json!(false)));
    assert_eq!(state_of(&unconfirmed), ("unconfirmed".into(), json!(false)));
    assert_eq!(state_of(&summary), ("landed_summary".into(), json!(false)));
    for entry in &entries {
        assert!(entry.get("body").is_none(), "list carries no body: {entry}");
        assert!(entry["read_at_ms"].is_null());
    }
    let worker_entry = entries
        .iter()
        .find(|e| e["item_id"] == other_residence)
        .unwrap();
    assert_eq!(
        worker_entry["target"],
        json!({"kind":"worker","task_id":"task-a2"})
    );
    assert_eq!(worker_entry["family"], "completion");
    assert_eq!(worker_entry["attention"], "ride");

    // head-b sees only its own item and its own worker's, never head-a's.
    assert_eq!(
        f.listed_ids("session-b", json!({})),
        sorted(vec![foreign_head, foreign_worker])
    );
}

#[test]
fn list_filters_only_narrow_and_foreign_unknown_or_extra_arguments_are_refused() {
    let f = Fixture::new();
    let completion = f.post_head("completion", "c");
    let peer = f.post_head("peer", "p");
    f.shape(&peer, "unconfirmed", None, None);
    let child = f.post(
        "peer",
        worker("task-a1"),
        "w",
        Attention::Wake,
        false,
        json!({}),
    );
    let all = f.listed_ids("session-a", json!({}));
    assert_eq!(
        all,
        sorted(vec![completion.clone(), peer.clone(), child.clone()])
    );

    let narrowed = [
        (json!({"family": "peer"}), vec![peer.clone(), child.clone()]),
        (json!({"family": "room"}), vec![]),
        (json!({"state": "unconfirmed"}), vec![peer.clone()]),
        (
            json!({"state": "pending"}),
            vec![completion.clone(), child.clone()],
        ),
        (json!({"task_id": "task-a1"}), vec![child.clone()]),
        (json!({"task_id": "task-a2"}), vec![]),
        (
            json!({"family": "peer", "state": "pending"}),
            vec![child.clone()],
        ),
        (json!(null), all.clone()),
    ];
    for (arguments, expected) in narrowed {
        let ids = f.listed_ids("session-a", arguments.clone());
        assert_eq!(ids, sorted(expected), "{arguments}");
        assert!(
            ids.iter().all(|id| all.contains(id)),
            "{arguments} widened the list"
        );
    }

    let refused = [
        (json!({"task_id": "task-b1"}), "task_not_parented"),
        (json!({"task_id": "no-such-task"}), "task_not_parented"),
        (json!({"task_id": "head-a"}), "task_not_parented"),
        (json!({"family": "not-a-family"}), "unknown_family"),
        (json!({"state": "landed"}), "unknown_state"),
        (json!({"state": "retired"}), "unknown_state"),
        (json!({"agent_id": "head-b"}), "invalid_arguments"),
        (json!({"page": 2}), "invalid_arguments"),
        (json!({"limit": 0}), "invalid_arguments"),
        (json!({"limit": 1.5}), "invalid_arguments"),
        (json!({"offset": -1}), "invalid_arguments"),
        (json!({"offset": "2"}), "invalid_arguments"),
        (json!({"family": 7}), "invalid_arguments"),
        (json!(["family"]), "invalid_arguments"),
    ];
    for (arguments, code) in refused {
        assert_eq!(
            f.call("session-a", INBOX_LIST, arguments.clone(), T0 + 10),
            Err(code.to_string()),
            "{arguments}"
        );
    }
}

#[test]
fn list_limit_pages_matching_rows_newest_first() {
    let f = Fixture::new();
    let post_worker =
        |family, key, task| f.post(family, worker(task), key, Attention::Wake, false, json!({}));
    let oldest = post_worker("peer", "oldest", "task-a1");
    let middle = post_worker("peer", "middle", "task-a1");
    let newest = post_worker("peer", "newest", "task-a1");
    let other_family = post_worker("completion", "another-family", "task-a1");
    let other_state = post_worker("peer", "another-state", "task-a1");
    f.shape(&other_state, "unconfirmed", None, None);
    let other_task = post_worker("peer", "another-task", "task-a2");
    f.post_head("peer", "own-head");

    let list = |arguments: &Value| {
        let reply = f
            .tools()
            .call(&head_route("session-a"), INBOX, arguments, T0 + 10)
            .unwrap_or_else(|err| panic!("{arguments}: {err:?}"));
        render_reply(arguments, &reply)
    };
    let ids = |text: &str| {
        text.lines()
            .filter_map(|line| line.split_once(" · "))
            .map(|(id, _)| id.to_owned())
            .collect::<Vec<_>>()
    };
    let mut args = json!({"action":"list", "state":"pending", "limit":2});
    let first = list(&args);
    assert_eq!(ids(&first).len(), 2, "{first}");

    args["family"] = json!("peer");
    args["task_id"] = json!("task-a1");
    let first = list(&args);
    assert_eq!(ids(&first), [newest, middle], "{first}");
    let next: Value = serde_json::from_str(first.lines().last().unwrap()).unwrap();
    args["offset"] = json!(2);
    assert_eq!(next, args);
    let last = list(&next);
    assert_eq!(ids(&last), [oldest], "{last}");
    assert!(!last.contains("\"offset\""), "{last}");
    for excluded in [other_family, other_state, other_task] {
        assert!(!first.contains(&excluded) && !last.contains(&excluded));
    }

    for n in 0..25 {
        f.post_head("peer", &format!("extra-{n}"));
    }
    for args in [
        json!({"action":"list"}),
        json!({"action":"list", "limit":100}),
    ] {
        let text = list(&args);
        assert_eq!(ids(&text).len(), 25, "{text}");
        let next: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
        assert_eq!(next["offset"], 25);
        assert_eq!(next["limit"], args["limit"]);
        assert_eq!(ids(&list(&next)).len(), 7);
    }
}

#[test]
fn inbox_read_retires_own_pending_item_and_keeps_its_body() {
    let f = Fixture::new();
    let read = f.post_head("peer", "read");
    let unread = f.post_head("peer", "unread");
    for now in [T0 + 1, T0 + 2] {
        let reply = f
            .call("session-a", INBOX_READ, json!({"item_id": read}), now)
            .unwrap();
        assert_eq!(reply["state"], "retired");
        assert_eq!(reply["read_at_ms"], T0 + 1);
        assert!(reply["body"].as_str().unwrap().contains("body of read"));
    }
    let ClaimReply::Claimed(claim) = f.claim(&[read, unread.clone()], T0 + 3) else {
        panic!("the unread wake is still claimable");
    };
    assert_eq!(claim.items.len(), 1);
    assert_eq!(claim.items[0].item_id, unread);
}

#[test]
fn inbox_read_of_an_awaited_result_closes_its_pending_notice_without_a_push_receipt() {
    let f = Fixture::new();
    let item = f.post(
        "awaited_work_result",
        head("head-a"),
        "awaited",
        Attention::Wake,
        true,
        json!({"module":"test", "work_key":"review", "progress_seq":null}),
    );
    f.conn
        .execute(
            "INSERT INTO awaited_work (module_id, work_key, owner_kind, owner_id, label, state,
             instance, opened_at_ms, ended_at_ms, notice_inbox_id)
         VALUES ('test','review','head','head-a','Review','done','test',1,2,?1)",
            [&item],
        )
        .unwrap();
    let reply = f
        .call("session-a", INBOX_READ, json!({"item_id":item}), T0 + 1)
        .unwrap();
    assert_eq!(reply["state"], "retired");
    assert!(reply["body"].as_str().unwrap().contains("body of awaited"));
    assert_eq!(f.count("SELECT count(*) FROM inbox_attempt"), 0);
    let (notice, delivered): (Option<String>, Option<i64>) = f
        .conn
        .query_row(
            "SELECT notice_inbox_id, delivered_at_ms FROM awaited_work WHERE work_key='review'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!((notice, delivered), (None, Some(T0 + 1)));
}

#[test]
fn inbox_claim_retires_historic_reads_instead_of_starting_a_wake() {
    let f = Fixture::new();
    let read = f.post_head("peer", "read");
    f.shape(&read, "pending", None, Some(T0 + 1));
    assert_eq!(
        f.claim(std::slice::from_ref(&read), T0 + 2),
        ClaimReply::NothingClaimable
    );
    assert_eq!(f.item(&read).state, ItemState::Retired);
}

#[test]
fn inbox_read_prevents_a_frozen_attempt_from_sending_and_releases_unread_siblings() {
    let f = Fixture::new();
    let read = f.post_head("peer", "read");
    let unread = f.post_head("peer", "unread");
    let ClaimReply::Claimed(claim) = f.claim(&[read.clone(), unread.clone()], T0 + 1) else {
        panic!("the two wakes are claimable");
    };
    f.freeze(&claim, T0 + 2);
    f.call("session-a", INBOX_READ, json!({"item_id": read}), T0 + 3)
        .unwrap();
    assert!(!f
        .store
        .inbox_mark_sending(&claim.attempt.attempt_id, T0 + 4)
        .unwrap());
    assert_eq!(f.item(&read).state, ItemState::Retired);
    assert_eq!(f.item(&unread).state, ItemState::Pending);
}

#[test]
fn inbox_read_does_not_cancel_a_send_but_prevents_retry_after_proven_unsent() {
    let f = Fixture::new();
    let read = f.post_head("peer", "read");
    let ClaimReply::Claimed(claim) = f.claim(std::slice::from_ref(&read), T0 + 1) else {
        panic!("the wake is claimable");
    };
    f.freeze(&claim, T0 + 2);
    let attempt = &claim.attempt.attempt_id;
    assert!(f.store.inbox_mark_sending(attempt, T0 + 3).unwrap());
    let reply = f
        .call("session-a", INBOX_READ, json!({"item_id": read}), T0 + 4)
        .unwrap();
    assert_eq!(reply["state"], "in_flight");

    f.store
        .inbox_receipt(
            attempt,
            &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
            T0 + 5,
        )
        .unwrap();
    assert_eq!(f.item(&read).state, ItemState::Retired);
    assert_eq!(f.claim(&[read], T0 + 6), ClaimReply::NothingClaimable);
}

#[test]
fn list_counts_a_pulled_worker_item_as_read_without_settling_its_push() {
    let f = Fixture::new();
    let read = f.post(
        "completion",
        worker("task-a1"),
        "read",
        Attention::Wake,
        false,
        json!({}),
    );
    let unread = f.post_head("completion", "unread");
    let body = f
        .call("session-a", INBOX_READ, json!({"item_id": read}), T0 + 1)
        .unwrap();
    assert!(body["body"].as_str().unwrap().contains("body of read"));

    let args = json!({"action":"list", "state":"pending"});
    let reply = f
        .tools()
        .call(&head_route("session-a"), INBOX, &args, T0 + 2)
        .unwrap();
    let text = render_reply(&args, &reply);
    let heading = text.lines().next().unwrap();
    assert!(heading.contains("1 unread"), "{text}");
    assert!(heading.contains("1 already read"), "{text}");
    assert!(
        text.lines().any(|line| line.starts_with(&read)
            && line.contains("waiting to be delivered · already read")),
        "{text}"
    );
    assert!(
        text.lines().any(|line| line.starts_with(&unread)
            && line.contains("waiting to be delivered")
            && !line.contains("already read")),
        "{text}"
    );
    assert_eq!(f.item(&read).state, ItemState::Pending);
}

#[test]
fn inbox_read_serves_the_callers_and_child_task_items_and_refuses_another_heads() {
    let f = Fixture::new();
    let own = f.post_head("completion", "own");
    let broca_child = f.post(
        "completion",
        worker("task-a1"),
        "a1",
        Attention::Wake,
        false,
        json!({}),
    );
    let other_residence_child = f.post(
        "completion",
        worker("task-a2"),
        "a2",
        Attention::Wake,
        false,
        json!({}),
    );
    let foreign = f.post(
        "peer",
        head("head-b"),
        "b",
        Attention::Wake,
        false,
        json!({}),
    );
    let foreign_child = f.post(
        "peer",
        worker("task-b1"),
        "b1",
        Attention::Wake,
        false,
        json!({}),
    );

    for (id, key) in [
        (&own, "own"),
        (&broca_child, "a1"),
        (&other_residence_child, "a2"),
    ] {
        let reply = f
            .call("session-a", INBOX_READ, json!({"item_id": id}), T0 + 20)
            .unwrap();
        assert_eq!(reply["item_id"], id.as_str());
        let body = reply["body"].as_str().unwrap();
        assert!(body.contains(&format!("body of {key}")), "{body}");
        assert!(body.starts_with("<system-reminder>"), "{body}");
        assert_eq!(f.item(id).read_at_ms, Some(T0 + 20));
    }
    for id in [&foreign, &foreign_child] {
        assert_eq!(
            f.call("session-a", INBOX_READ, json!({"item_id": id}), T0 + 20),
            Err("not_found".into())
        );
        assert_eq!(f.item(id).read_at_ms, None, "a refused read writes nothing");
    }
    assert_eq!(
        f.call(
            "session-b",
            INBOX_READ,
            json!({"item_id": other_residence_child}),
            T0 + 30
        ),
        Err("not_found".into())
    );
    assert_eq!(
        f.call("session-b", INBOX_READ, json!({"item_id": own}), T0 + 30),
        Err("not_found".into())
    );
    assert_eq!(f.item(&own).read_at_ms, Some(T0 + 20));
    for arguments in [
        json!({"item_id": "inbox-item-missing"}),
        json!({}),
        json!({"item_id": ""}),
        json!({"item_id": 3}),
        json!({"item_id": own, "agent_id": "head-b"}),
    ] {
        assert!(
            f.call("session-a", INBOX_READ, arguments.clone(), T0 + 40)
                .is_err(),
            "{arguments}"
        );
    }
}

#[test]
fn a_read_of_a_landed_summary_sets_only_read_at_ms_once() {
    let f = Fixture::new();
    let unread = f.post_head("completion", "unread");
    let summary = f.post_head("peer", "summary");
    f.shape(&summary, "landed", Some("summary"), None);
    let before = f.row_without_read_at(&summary);
    let side_tables = "SELECT (SELECT count(*) FROM inbox_attempt)+(SELECT count(*) FROM inbox_claim_block)
        +(SELECT count(*) FROM inbox_fold_post)+(SELECT count(*) FROM inbox_release)+(SELECT count(*) FROM inbox_alarm)";
    assert_eq!(f.count(side_tables), 0);

    for now in [T0 + 50, T0 + 90] {
        f.call("session-a", INBOX_READ, json!({"item_id": summary}), now)
            .unwrap();
        assert_eq!(
            f.item(&summary).read_at_ms,
            Some(T0 + 50),
            "the first read time is kept"
        );
    }
    assert_eq!(f.row_without_read_at(&summary), before);
    assert_eq!(
        f.count(side_tables),
        0,
        "a read reserves, blocks and alarms nothing"
    );
    // A read summary leaves the list without changing its landing evidence.
    let listed = f.listed_ids("session-a", json!({}));
    assert_eq!(listed, vec![unread]);
}

#[test]
fn a_fold_read_in_agent_dnd_delivers_its_posts_and_the_release_carries_only_newer_ones() {
    let f = Fixture::new();
    f.conn.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
        VALUES('room-a','pi','session-a','head-a','member','accepted',1,1,'agent:6:head-a')", []).unwrap();
    f.room_post(1, "first post");
    f.room_post(2, "second post");
    let fold = f.post(
        "room_post",
        head("head-a"),
        "fold",
        Attention::Wake,
        false,
        json!({"room_fold": {"room_id": "room-a", "agent_id": "head-a", "generation": 1}}),
    );
    f.call("session-a", DND_SET, json!({"minutes": 30}), T0 + 1)
        .unwrap();

    let reply = f
        .call("session-a", INBOX_READ, json!({"item_id": fold}), T0 + 2)
        .unwrap();
    let body = reply["body"].as_str().unwrap();
    assert!(
        body.contains("first post") && body.contains("second post"),
        "{body}"
    );
    assert_eq!(reply["further_unread_posts"], 0);
    assert_eq!(
        f.count("SELECT count(*) FROM inbox_fold_post"),
        0,
        "a complete read needs no row for each post"
    );
    assert_eq!(f.count("SELECT count(*) FROM inbox_attempt"), 0);
    assert_eq!(
        f.count("SELECT count(*) FROM room_members WHERE inbox_claimed_attempt_id IS NOT NULL"),
        0
    );
    assert_eq!(
        f.count("SELECT inbox_delivered_seq FROM room_members WHERE agent_id='head-a'"),
        2
    );
    assert_eq!(f.item(&fold).state, ItemState::Retired);

    f.room_post(3, "third post");
    let fold = f.post(
        "room_post",
        head("head-a"),
        "fold-after-read",
        Attention::Wake,
        false,
        json!({"room_fold": {"room_id": "room-a", "agent_id": "head-a", "generation": 3}}),
    );
    assert_eq!(
        f.call("session-a", DND_END, json!({}), T0 + 3).unwrap(),
        json!({"ended": true})
    );
    let releases = f.store.inbox_releases("head-a").unwrap();
    assert_eq!(releases.len(), 1);
    assert_eq!(releases[0].members, vec![fold.clone()]);

    let ReleaseClaimReply::Claimed(claimed) = f
        .store
        .inbox_release_claim(&ReleaseClaim {
            release_id: releases[0].release_id.clone(),
            expected_residence_epoch: 1,
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            now_ms: T0 + 4,
        })
        .unwrap()
    else {
        panic!("the release is claimable");
    };
    let seqs = claimed.folds[0]
        .posts
        .iter()
        .map(|p| p.seq)
        .collect::<Vec<_>>();
    assert_eq!(seqs, vec![3], "the posts already read aren't sent again");
    let attempt = claimed.attempt.attempt_id.clone();
    let commit = f
        .store
        .inbox_commit_bytes(&BytesCommit {
            attempt_id: attempt.clone(),
            members: vec![RenderedMember {
                item_id: fold.clone(),
                kept: true,
                render_failed: false,
                counted_only: false,
            }],
            bytes: b"release".to_vec(),
            bytes_hash: "hash".into(),
            wire_request: json!({}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: T0 + 5,
        })
        .unwrap();
    assert_eq!(commit, BytesReply::Ready);
    assert!(f.store.inbox_mark_sending(&attempt, T0 + 6).unwrap());
    f.store
        .inbox_receipt(&attempt, &ReceiptOutcome::Landed, T0 + 7)
        .unwrap();
    assert_eq!(f.item(&fold).state, ItemState::Landed);
    assert_eq!(
        f.count("SELECT inbox_delivered_seq FROM room_members WHERE agent_id='head-a'"),
        3
    );
    assert_eq!(f.count("SELECT count(*) FROM inbox_fold_post"), 0);
    assert_eq!(
        f.count("SELECT count(*) FROM room_members WHERE inbox_claimed_attempt_id IS NOT NULL"),
        0
    );
    assert_eq!(
        f.count("SELECT count(*) FROM inbox_item WHERE state='pending'"),
        0,
        "no remainder edition: nothing is left to deliver again"
    );
}

#[test]
fn a_user_layer_hides_held_and_ride_bodies_while_exempt_and_agent_layer_bodies_stay_readable() {
    for user_layer in [
        DndLayerKey::UserFleet,
        DndLayerKey::UserAgent("head-a".into()),
    ] {
        let f = Fixture::new();
        let wake = f.post_head("completion", "wake");
        let ride = f.post(
            "peer",
            head("head-a"),
            "ride",
            Attention::Ride,
            false,
            json!({}),
        );
        let exempt = f.post(
            "user_message",
            head("head-a"),
            "user",
            Attention::Wake,
            true,
            json!({}),
        );
        let in_flight = f.post_head("completion", "in-flight");
        f.shape(&in_flight, "in_flight", None, None);
        let child = f.post(
            "completion",
            worker("task-a1"),
            "child",
            Attention::Wake,
            false,
            json!({}),
        );
        f.store
            .inbox_dnd_set(&user_layer, T0 + 30 * MINUTE, T0)
            .unwrap()
            .unwrap();

        let entries = f.listed("session-a", json!({}));
        let held = |id: &str| entries.iter().find(|e| e["item_id"] == id).unwrap()["held"].clone();
        assert_eq!(entries.len(), 5, "held items stay listed: {entries:?}");
        assert_eq!(held(&wake), json!(true));
        assert_eq!(held(&ride), json!(true));
        assert_eq!(held(&exempt), json!(false));
        assert_eq!(held(&in_flight), json!(false));
        assert_eq!(held(&child), json!(false), "worker items are never held");
        for id in [&wake, &ride] {
            assert_eq!(
                f.call("session-a", INBOX_READ, json!({"item_id": id}), T0 + 10),
                Err("held_by_user_dnd".into()),
                "{user_layer:?}"
            );
            assert_eq!(f.item(id).read_at_ms, None);
        }
        for id in [&exempt, &in_flight, &child] {
            f.call("session-a", INBOX_READ, json!({"item_id": id}), T0 + 10)
                .unwrap();
        }

        // The agent's own layer on top changes nothing; once only it is left,
        // every body is readable.
        f.call("session-a", DND_SET, json!({"minutes": 40}), T0 + 11)
            .unwrap();
        assert_eq!(
            f.call("session-a", INBOX_READ, json!({"item_id": wake}), T0 + 12),
            Err("held_by_user_dnd".into())
        );
        f.store.inbox_dnd_clear(&user_layer, T0 + 13).unwrap();
        let entries = f.listed("session-a", json!({}));
        assert!(entries
            .iter()
            .filter(|e| e["item_id"] == wake)
            .all(|e| e["held"] == true));
        for id in [&wake, &ride] {
            let reply = f
                .call("session-a", INBOX_READ, json!({"item_id": id}), T0 + 14)
                .unwrap();
            assert!(reply["body"].as_str().unwrap().contains("body of"));
        }
    }
}

#[test]
fn dnd_set_decoder_refuses_until_ms_without_changing_the_layer() {
    let f = Fixture::new();
    f.call("session-a", DND_SET, json!({"minutes": 30}), T0)
        .unwrap();
    for arguments in [
        json!({"until_ms": T0 + 45 * MINUTE}),
        json!({"minutes": 2, "until_ms": T0 + 45 * MINUTE}),
    ] {
        let error = f
            .tools()
            .call(
                &head_route("session-a"),
                INBOX,
                &with_action(DND_SET, arguments.clone()),
                T0 + 1,
            )
            .unwrap_err();
        assert_eq!(error.code, "invalid_arguments", "{arguments}");
        assert_eq!(
            error.message,
            "The arguments don't match this action. inbox action dnd_set requires minutes.",
            "{arguments}"
        );
        assert_eq!(
            f.layers("head-a"),
            vec![(DndLayerKey::AgentSelf("head-a".into()), T0 + 30 * MINUTE)],
            "{arguments}"
        );
    }
}

#[test]
fn dnd_set_and_dnd_end_act_on_the_callers_own_layer_within_one_hour() {
    let f = Fixture::new();
    let own = DndLayerKey::AgentSelf("head-a".into());
    let utc = |ms: i64| {
        chrono::DateTime::from_timestamp_millis(ms)
            .unwrap()
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string()
    };
    assert_eq!(
        f.call("session-a", DND_SET, json!({"minutes": 30}), T0)
            .unwrap(),
        json!({"until": utc(T0 + 30 * MINUTE), "replaced_until": null})
    );
    assert_eq!(f.layers("head-a"), vec![(own.clone(), T0 + 30 * MINUTE)]);
    assert!(
        f.layers("head-b").is_empty(),
        "another head's layers are untouched"
    );

    for (arguments, code) in [
        (json!({"minutes": 61}), "minutes_out_of_range"),
        (json!({"minutes": 0}), "minutes_out_of_range"),
        (json!({"minutes": -5}), "minutes_out_of_range"),
        (json!({}), "invalid_arguments"),
        (json!({"minutes": "soon"}), "invalid_arguments"),
        (
            json!({"minutes": 1, "agent_id": "head-b"}),
            "invalid_arguments",
        ),
        (
            json!({"minutes": 1, "layer": "user_fleet"}),
            "invalid_arguments",
        ),
    ] {
        assert_eq!(
            f.call("session-a", DND_SET, arguments.clone(), T0 + 1),
            Err(code.into()),
            "{arguments}"
        );
        assert_eq!(
            f.layers("head-a"),
            vec![(own.clone(), T0 + 30 * MINUTE)],
            "{arguments}"
        );
    }
    // Sixty minutes is allowed, and a reset replaces the end.
    assert_eq!(
        f.call("session-a", DND_SET, json!({"minutes": 60}), T0 + 2)
            .unwrap()["replaced_until"],
        json!(utc(T0 + 30 * MINUTE))
    );
    assert_eq!(
        f.layers("head-a"),
        vec![(own.clone(), T0 + 2 + 60 * MINUTE)]
    );

    // dnd_end ends only the caller's own layer, never a user layer.
    let user = DndLayerKey::UserAgent("head-a".into());
    f.store
        .inbox_dnd_set(&user, T0 + 50 * MINUTE, T0 + 3)
        .unwrap()
        .unwrap();
    f.store
        .inbox_dnd_set(
            &DndLayerKey::AgentSelf("head-b".into()),
            T0 + 50 * MINUTE,
            T0 + 3,
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        f.call("session-a", DND_END, json!({"layer": "user_agent"}), T0 + 4),
        Err("invalid_arguments".into())
    );
    assert_eq!(
        f.call("session-a", DND_END, json!(null), T0 + 4).unwrap(),
        json!({"ended": true})
    );
    assert_eq!(f.layers("head-a"), vec![(user.clone(), T0 + 50 * MINUTE)]);
    assert_eq!(
        f.layers("head-b"),
        vec![(DndLayerKey::AgentSelf("head-b".into()), T0 + 50 * MINUTE)]
    );
    assert_eq!(
        f.call("session-a", DND_END, json!({}), T0 + 5).unwrap(),
        json!({"ended": false})
    );
}

#[test]
fn only_a_route_resolving_to_one_live_head_may_call_and_refusals_change_no_layer() {
    let f = Fixture::new();
    f.add_agent("hiree", "hiree", "pi", "session-hiree");
    f.add_agent("twin-pi", "head", "pi", "shared-session");
    f.add_agent("twin-opencode", "head", "opencode", "shared-session");
    let item = f.post_head("completion", "x");
    let cases = [
        (
            // A worker route is refused even when its session names a head.
            InboxToolRoute {
                session: "session-a",
                worker_route: true,
            },
            "worker_route",
        ),
        (head_route("task-a1-session"), "caller_not_found"),
        (head_route("no-such-session"), "caller_not_found"),
        (head_route(""), "caller_not_found"),
        (head_route("shared-session"), "caller_ambiguous"),
    ];
    for (route, code) in cases {
        for (tool, arguments) in [
            (INBOX_LIST, json!({})),
            (INBOX_READ, json!({"item_id": item})),
            (DND_SET, json!({"minutes": 1})),
            (DND_END, json!({})),
        ] {
            assert_eq!(
                f.call_on(route, tool, arguments, T0),
                Err(code.to_string()),
                "{tool} on {route:?}"
            );
        }
    }
    assert!(
        f.store.inbox_dnd_layers().unwrap().is_empty(),
        "no refused call set a layer"
    );
    assert_eq!(f.item(&item).read_at_ms, None);
    // The same tools succeed on the head's own route.
    f.call("session-a", DND_SET, json!({"minutes": 1}), T0)
        .unwrap();
    f.call("session-hiree", DND_SET, json!({"minutes": 1}), T0)
        .unwrap();
    assert_eq!(
        f.layers("hiree"),
        vec![(DndLayerKey::AgentSelf("hiree".into()), T0 + MINUTE)]
    );
}

#[test]
fn the_inbox_tool_is_granted_to_heads_only_without_a_config_flag() {
    let names = definitions()
        .iter()
        .map(|definition| definition["name"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    assert_eq!(names, TOOL_NAMES.map(str::to_string).to_vec());
    assert!(HEAD_PROVIDER_CAPABILITIES.contains(&prefrontal_core_module::inbox::tools::CAPABILITY));
    assert!(
        prefrontal_core_module::persona::tool_gate::head_provider_grants(&json!({}))
            .contains(&prefrontal_core_module::inbox::tools::CAPABILITY)
    );
    for name in TOOL_NAMES {
        assert!(PRIMARY_ONLY_AGENT_SURFACE_TOOLS.contains(&name), "{name}");
        assert!(!prefrontal_core_module::persona::tool_gate::module_tool_granted(name, true));
    }
}

#[test]
fn the_list_query_seeks_its_index_and_reads_no_task_row() {
    let f = Fixture::new();
    let plan = |sql: &str, params: &[&dyn rusqlite::ToSql]| {
        let mut statement = f
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap();
        statement
            .query_map(params, |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
            .join("\n")
    };
    // The listable index is built after the store starts serving. Until then
    // the query falls back to the due index.
    let fallback =
        sql_for_deferred_indexes(&f.conn, inbox_listable_items_sql().to_owned()).unwrap();
    let listable = plan(&fallback, &[&"head-a"]);
    eprintln!("listable item plan before the startup index:\n{listable}");
    assert!(
        listable.contains("USING INDEX inbox_item_due"),
        "{listable}"
    );
    f.conn
        .execute_batch(include_str!(
            "../../../prefrontal-core-store/src/startup_indexes/868_inbox_listable_target_index.sql"
        ))
        .unwrap();
    let built = plan(inbox_listable_items_sql(), &[&"head-a"]);
    eprintln!("listable item plan with the startup index:\n{built}");
    assert!(
        built.contains("USING INDEX inbox_item_listable_target_idx"),
        "{built}"
    );
    assert!(!built.contains("SCAN"), "{built}");
    // Every table is reached through an index. Task rows are wide, so the
    // only task access is the fallback lineage branch's index seek.
    assert!(!listable.contains("SCAN"), "{listable}");
    for line in listable
        .lines()
        .filter(|line| line.contains("manager_task") || line.contains(" t "))
    {
        assert!(
            line.contains("manager_task_child_session_idx"),
            "unexpected task read {line:?} in\n{listable}"
        );
    }
}

#[test]
fn refusal_texts_name_what_the_schema_accepts() {
    let f = Fixture::new();
    let message = |tool: &str, arguments: Value| {
        f.tools()
            .call(
                &head_route("session-a"),
                INBOX,
                &with_action(tool, arguments),
                T0,
            )
            .unwrap_err()
            .message
    };
    let invalid = "The arguments don't match this action.";
    assert_eq!(
        message(INBOX_LIST, json!({"page": 1})),
        format!("{invalid} inbox action list takes family, limit, offset, state and task_id, all optional.")
    );
    assert_eq!(
        message(INBOX_READ, json!({})),
        format!("{invalid} inbox action read requires item_id and also takes offset, optional.")
    );
    assert_eq!(
        message(DND_SET, json!({"minutes": "soon"})),
        format!("{invalid} inbox action dnd_set requires minutes.")
    );
    assert_eq!(
        message(DND_END, json!({"x": 1})),
        format!("{invalid} inbox action dnd_end takes no arguments.")
    );
    assert_eq!(
        message(INBOX_LIST, json!({"state": "landed"})),
        "state must be one of pending, in_flight, unconfirmed, landed_summary."
    );
    assert_eq!(
        message(DND_SET, json!({"minutes": 120})),
        "minutes must be a whole number from 1 to 60."
    );
}

#[test]
fn room_fold_read_names_the_digest_that_already_claimed_its_posts() {
    let f = Fixture::new();
    f.conn.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
        VALUES('room-a','pi','session-a','head-a','member','accepted',1,1,'agent:6:head-a')", []).unwrap();
    f.room_post(1, "post already in the digest");
    let digest = f.room_fold("digest", 1);
    let pending = f.room_fold("pending-fold", 1);
    let ClaimReply::Claimed(claim) = f.claim(&[digest], T0 + 1) else {
        panic!("the digest must claim the post");
    };
    assert_eq!(claim.folds[0].posts[0].seq, 1);
    let reply = f.read_room_fold(&pending, T0 + 2);
    let body = reply["body"].as_str().unwrap();
    assert_eq!(
        body,
        "These posts are already in a room digest on its way to you. Read them there."
    );
    assert_eq!(f.item(&pending).state, ItemState::Pending);
    f.land(&claim, T0 + 3);
}

const SPEND_REPORT: &str = "Daily fleet spend: $12.34";
const SPEND_REPORT_SEQ: i64 = 4;
const SPEND_REPORT_POSTED: i64 = 1_800_000_000_000;
const SPEND_REPORT_READ: i64 = 1_800_000_060_000;

fn flow_spend_report_fold(f: &Fixture) -> String {
    use prefrontal_core_store::flow_install::{FlowBoardStamp, FlowSinkAuthority};
    use prefrontal_core_store::FlowRoomPost;

    f.conn.execute("INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
        min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
        max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at)
        VALUES('room-a','channel','fleet-notices','opencode','session-b','active',1,0,0,0,0,7200000,'start_without',1,1,1)", []).unwrap();
    f.conn.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key,
        ack_cursor,served_seq,inbox_delivered_seq,folded_through_seq,signal_watermark,inbox_claimed_through_seq,muted_until)
        VALUES('room-a','pi','session-a','head-a','member','accepted',1,1,'agent:6:head-a',2,3,3,1,0,0,1700000000000)", []).unwrap();
    f.conn.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
        VALUES('room-a','opencode','session-b','head-b','member','accepted',1,1,'agent:6:head-b')", []).unwrap();
    f.conn.execute("INSERT INTO room_events(room_id,seq,kind,author_kind,author_harness,author_session_id,body_json,created_at)
        VALUES('room-a',3,'post','member','pi','previous-author',?1,?2)",
        params![json!({"text":"Previous post already delivered"}).to_string(), SPEND_REPORT_POSTED - 1]).unwrap();

    let stamp = FlowBoardStamp {
        flow_id: "daily-spend".into(),
        flow_version: 1,
        code_hash: "0".repeat(64),
    };
    let post = f
        .store
        .commit_flow_room_post_with_authority(
            &stamp,
            "room-a",
            SPEND_REPORT,
            &[],
            "spend-report",
            &"1".repeat(64),
            SPEND_REPORT_POSTED,
            FlowSinkAuthority::Basal {
                agent_id: Some("head-b"),
                code_hash: Some(&stamp.code_hash),
                basal_owned_scope: true,
            },
        )
        .unwrap();
    let FlowRoomPost::Answered(post) = post else {
        panic!("a local room answers at once: {post:?}");
    };
    assert_eq!(post["seq"], SPEND_REPORT_SEQ);
    f.conn
        .query_row(
            "SELECT item_id FROM inbox_item WHERE idempotency_key='room_fold:room-a:head-a:4'",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

#[test]
fn room_fold_read_shows_the_flow_post_before_room_wait_serves_it() {
    let f = Fixture::new();
    let item_id = flow_spend_report_fold(&f);
    let reply = f.read_room_fold(&item_id, SPEND_REPORT_READ);
    assert_eq!(reply["attention"], "ride");
    let text = render_reply(&with_action(INBOX_READ, json!({"item_id":item_id})), &reply);
    assert!(text.contains(SPEND_REPORT), "{text}");
    assert!(!text.contains("Previous post already delivered"), "{text}");
    assert_eq!(f.item(&item_id).read_at_ms, Some(SPEND_REPORT_READ));
    assert_eq!(
        f.store
            .inbox_sweep_stranded(SPEND_REPORT_READ)
            .unwrap()
            .total(),
        0
    );
}

#[test]
fn room_fold_read_shows_one_status_line_after_room_wait_and_the_sweep_retires_it() {
    use prefrontal_core::rooms::RoomIdentity;

    let f = Fixture::new();
    let item_id = flow_spend_report_fold(&f);
    let page = f
        .store
        .read_room_wait_page(
            "room-a",
            &RoomIdentity::new("pi", "session-a"),
            SPEND_REPORT_SEQ,
            1,
        )
        .unwrap();
    assert_eq!(page.read.served_seq, SPEND_REPORT_SEQ);
    assert_eq!(page.read.events[0].body["text"], SPEND_REPORT);

    let reply = f.read_room_fold(&item_id, SPEND_REPORT_READ);
    let text = render_reply(&with_action(INBOX_READ, json!({"item_id":item_id})), &reply);
    assert_eq!(
        text.split_once("\n\n").unwrap().1,
        "No posts are left to show for this item. They were already delivered to you or acknowledged."
    );
    assert_eq!(
        f.store
            .inbox_sweep_stranded(SPEND_REPORT_READ)
            .unwrap()
            .read_in_room,
        1
    );
    let retired = f.item(&item_id);
    assert_eq!(retired.state, ItemState::Retired);
    assert_eq!(retired.retired_reason.as_deref(), Some("read_in_room"));
}

#[test]
fn room_fold_read_shows_no_posts_available_if_acknowledged_or_already_delivered() {
    for (ack, delivered) in [(1, 0), (0, 1)] {
        let f = Fixture::new();
        f.conn.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key,ack_cursor,inbox_delivered_seq)
            VALUES('room-a','pi','session-a','head-a','member','accepted',1,1,'agent:6:head-a',?1,?2)", params![ack, delivered]).unwrap();
        f.room_post(1, "post already seen");
        let pending = f.room_fold("pending-fold", 1);

        let reply = f.read_room_fold(&pending, T0 + 1);
        assert_eq!(reply["body"], "No posts are left to show for this item. They were already delivered to you or acknowledged.");
        assert_eq!(f.item(&pending).state, ItemState::Pending);
        assert_eq!(f.item(&pending).read_at_ms, Some(T0 + 1));
    }
}

#[test]
fn room_fold_read_delivers_new_posts_without_changing_the_in_flight_digest() {
    let f = Fixture::new();
    f.conn.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
        VALUES('room-a','pi','session-a','head-a','member','accepted',1,1,'agent:6:head-a')", []).unwrap();
    f.room_post(1, "first post");
    f.room_post(2, "second post");
    let claimed = f.room_fold("fold-1", 2);
    let ClaimReply::Claimed(first) = f.claim(std::slice::from_ref(&claimed), T0 + 1) else {
        panic!("older posts must claim");
    };
    let older = f.read_room_fold(&claimed, T0 + 2);
    let frozen_body = older["body"].as_str().unwrap();
    assert!(frozen_body.contains("first post") && frozen_body.contains("second post"));
    let attempt = &first.attempt.attempt_id;
    f.freeze_with(&first, frozen_body.as_bytes().to_vec(), T0 + 3);
    assert!(f.store.inbox_mark_sending(attempt, T0 + 4).unwrap());

    f.room_post(3, "third post");
    let pending = f.room_fold("fold-2", 3);

    // The push claim waits to protect the older digest, but a read can deliver
    // posts beyond that reservation without modifying the running attempt.
    let newer = f.read_room_fold(&pending, T0 + 5);
    let body = newer["body"].as_str().unwrap();
    assert!(body.contains("third post"), "{body}");
    assert!(
        !body.contains("first post") && !body.contains("second post"),
        "{body}"
    );
    assert_eq!(
        f.claim(std::slice::from_ref(&pending), T0 + 5),
        ClaimReply::NothingClaimable
    );
    // Both the sending bytes and the claimed edition's snapshot stay frozen.
    assert_eq!(f.read_room_fold(&claimed, T0 + 6)["body"], frozen_body);
    assert_eq!(
        f.store
            .inbox_attempt(attempt)
            .unwrap()
            .unwrap()
            .bytes
            .as_deref(),
        Some(frozen_body.as_bytes())
    );
    f.store
        .inbox_receipt(attempt, &ReceiptOutcome::Landed, T0 + 7)
        .unwrap();
    assert_eq!(f.item(&claimed).state, ItemState::Landed);
    assert_eq!(f.read_room_fold(&claimed, T0 + 8)["body"], frozen_body);
    assert_eq!(
        f.count("SELECT inbox_delivered_seq FROM room_members WHERE agent_id='head-a'"),
        2
    );
    assert_eq!(
        f.claim(std::slice::from_ref(&pending), T0 + 8),
        ClaimReply::NothingClaimable
    );

    f.room_post(4, "fourth post");
    let ClaimReply::Claimed(next) = f.claim(std::slice::from_ref(&pending), T0 + 9) else {
        panic!("newer post must now claim");
    };
    assert_eq!(
        next.folds[0]
            .posts
            .iter()
            .map(|post| post.seq)
            .collect::<Vec<_>>(),
        vec![4]
    );
}

#[test]
fn a_replaced_digest_settles_the_posts_that_its_read_shows() {
    let f = Fixture::new();
    f.conn.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
        VALUES('room-a','pi','session-a','head-a','member','accepted',1,1,'agent:6:head-a')", []).unwrap();
    f.room_post(1, "first post");
    f.room_post(2, "second post");
    let digest = |key: &str, generation: i64| {
        f.post(
            "room_post",
            head("head-a"),
            key,
            Attention::Wake,
            false,
            json!({"room_fold":{"room_id":"room-a","agent_id":"head-a","generation":generation}}),
        )
    };
    let replaced = digest("older", 1);
    let newer = digest("newer", 2);
    f.conn
        .execute(
            "UPDATE inbox_item SET state='retired' WHERE item_id=?1",
            [&replaced],
        )
        .unwrap();

    let read = |id: &str, now| {
        f.call("session-a", INBOX_READ, json!({"item_id": id}), now)
            .unwrap()["body"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let shown = read(&replaced, T0 + 1);
    assert!(shown.contains("first post") && shown.contains("second post"));
    let again = read(&newer, T0 + 2);
    assert!(
        !again.contains("first post") && !again.contains("second post"),
        "{again}"
    );
}

#[test]
fn bounded_fold_read_matches_claim_bodies_mandatory_posts_and_omitted_range() {
    let bounded = || {
        let f = Fixture::new();
        f.conn.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
            VALUES('room-a','pi','session-a','head-a','member','accepted',1,1,'agent:6:head-a')", []).unwrap();
        f.room_post(
            1,
            &format!("Sample old addressed body {}", "a".repeat(9 * 1024)),
        );
        f.room_post(
            2,
            &format!("Sample omitted ordinary body {}", "b".repeat(9 * 1024)),
        );
        f.room_post(
            3,
            &format!("Sample newest ordinary body {}", "c".repeat(9 * 1024)),
        );
        f.conn.execute("INSERT INTO inbox_room_mandatory_post(room_id,agent_id,post_seq) VALUES('room-a','head-a',1)", []).unwrap();
        let id = f.post(
            "room_post",
            head("head-a"),
            "bounded-fold",
            Attention::Wake,
            false,
            json!({"room_fold":{"room_id":"room-a","agent_id":"head-a","generation":3}}),
        );
        (f, id)
    };
    let (f, id) = bounded();
    let before = f
        .call("session-a", INBOX_READ, json!({"item_id": id}), T0 + 1)
        .unwrap();
    let body = before["body"].as_str().unwrap();
    assert!(
        body.contains("old addressed body"),
        "mandatory history must remain verbatim"
    );
    assert!(
        body.contains("newest ordinary body"),
        "reads must show the newest bounded bodies, not an oldest prefix"
    );
    assert!(!body.contains("omitted ordinary body"));
    assert_eq!(before["further_unread_posts"], 1);
    assert_eq!(f.count("SELECT count(*) FROM inbox_attempt"), 0);
    assert_eq!(
        f.count("SELECT count(*) FROM room_members WHERE inbox_claimed_attempt_id IS NOT NULL"),
        0
    );
    let ClaimReply::Claimed(claim) = f.claim(std::slice::from_ref(&id), T0 + 2) else {
        panic!("the post that the read left out must claim");
    };
    assert_eq!(
        claim.folds[0]
            .posts
            .iter()
            .map(|post| post.seq)
            .collect::<Vec<_>>(),
        vec![2]
    );

    let (f, id) = bounded();
    let ClaimReply::Claimed(claim) = f.claim(std::slice::from_ref(&id), T0 + 2) else {
        panic!("fold must claim");
    };
    let snapshot = &claim.folds[0];
    assert_eq!(
        snapshot
            .posts
            .iter()
            .map(|post| post.seq)
            .collect::<Vec<_>>(),
        vec![1, 3]
    );
    assert_eq!(
        (snapshot.omitted_from_seq, snapshot.omitted_through_seq),
        (2, 2)
    );
    assert_eq!(
        (snapshot.covered_from_seq, snapshot.covered_through_seq),
        (1, 3)
    );
    let after = f
        .call("session-a", INBOX_READ, json!({"item_id": id}), T0 + 3)
        .unwrap();
    assert_eq!(
        before["body"], after["body"],
        "read and claim must render the same mandatory bodies and omitted range"
    );
}

#[test]
fn a_never_claimed_fold_read_after_membership_ends_has_no_live_history() {
    let f = Fixture::new();
    f.conn.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
        VALUES('room-a','pi','session-a','head-a','member','accepted',1,1,'agent:6:head-a')", []).unwrap();
    f.room_post(1, "Sample former room body");
    let id = f.post(
        "room",
        head("head-a"),
        "former-fold",
        Attention::Wake,
        false,
        json!({"room_fold":{"room_id":"room-a","agent_id":"head-a","generation":1}}),
    );
    f.conn
        .execute("DELETE FROM room_members WHERE agent_id='head-a'", [])
        .unwrap();
    let reply = f
        .call("session-a", INBOX_READ, json!({"item_id": id}), T0 + 1)
        .unwrap();
    assert!(!reply["body"].as_str().unwrap().contains("former room body"));
    assert_eq!(reply["further_unread_posts"], 0);
    assert_eq!(f.count("SELECT count(*) FROM inbox_attempt"), 0);
}

#[test]
fn a_heads_lineage_survives_its_session_change_and_includes_its_workers_workers() {
    let f = Fixture::new();
    // Launched from head-a's previous session; the launch recorded head-a's
    // scope ref, which head-a keeps in its new session.
    f.add_task(
        "task-a-old",
        "session-a-before-restart",
        Some(("broca", "head-a")),
    );
    // Launched by head-a's worker task-a1.
    f.add_task(
        "task-a1-child",
        "task-a1-session",
        Some(("broca", "head-a")),
    );
    // Launched by head-b's worker.
    f.add_task(
        "task-b1-child",
        "task-b1-session",
        Some(("broca", "head-b")),
    );
    // No worker scope row: only its direct parent, by current session, reads it.
    f.add_task("task-a-unscoped", "session-a", None);
    f.add_task("task-a-unscoped-old", "session-a-before-restart", None);
    let post = |task: &str| {
        f.post(
            "completion",
            worker(task),
            task,
            Attention::Wake,
            false,
            json!({}),
        )
    };
    let old = post("task-a-old");
    let grandchild = post("task-a1-child");
    let foreign_grandchild = post("task-b1-child");
    let unscoped = post("task-a-unscoped");
    let unscoped_old = post("task-a-unscoped-old");

    let entries = f.listed("session-a", json!({}));
    let task_of = |id: &str| {
        entries
            .iter()
            .find(|entry| entry["item_id"] == id)
            .map(|entry| entry["target"]["task_id"].as_str().unwrap().to_string())
    };
    assert_eq!(task_of(&old).as_deref(), Some("task-a-old"));
    assert_eq!(task_of(&grandchild).as_deref(), Some("task-a1-child"));
    assert_eq!(task_of(&unscoped).as_deref(), Some("task-a-unscoped"));
    assert_eq!(task_of(&foreign_grandchild), None);
    assert_eq!(
        task_of(&unscoped_old),
        None,
        "no record names head-a for it"
    );
    for (task, id) in [("task-a-old", &old), ("task-a1-child", &grandchild)] {
        assert_eq!(
            f.listed_ids("session-a", json!({"task_id": task})),
            vec![id.clone()]
        );
        let reply = f
            .call("session-a", INBOX_READ, json!({"item_id": id}), T0 + 5)
            .unwrap();
        assert!(reply["body"]
            .as_str()
            .unwrap()
            .contains(&format!("body of {task}")));
    }
    assert_eq!(
        f.call(
            "session-a",
            INBOX_READ,
            json!({"item_id": foreign_grandchild}),
            T0 + 5
        ),
        Err("not_found".into())
    );
    assert_eq!(
        f.call(
            "session-a",
            INBOX_LIST,
            json!({"task_id": "task-b1-child"}),
            T0 + 5
        ),
        Err("task_not_parented".into())
    );
    f.call(
        "session-b",
        INBOX_READ,
        json!({"item_id": foreign_grandchild}),
        T0 + 6,
    )
    .unwrap();
    assert_eq!(
        f.call("session-b", INBOX_READ, json!({"item_id": old}), T0 + 6),
        Err("not_found".into())
    );
}

/// The stored residence address a real head of `harness` would have. Inbox
/// claims read only valid, canonical addresses, so a loose `{"session": ..}`
/// fixture would be skipped as unreadable.
fn residence_address(harness: &str, session: &str) -> String {
    match harness {
        "pi" => format!(
            r#"{{"connection_epoch":1,"generation":1,"project_root":"/tmp/fixture","registration_id":"runner:thalamus-harness:{session}","route":"runner","session":"{session}","v":1}}"#
        ),
        _ => json!({ "session": session }).to_string(),
    }
}
