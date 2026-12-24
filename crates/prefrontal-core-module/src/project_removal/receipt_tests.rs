//! Receipt-driven deletion and `project.removal_status`, through the serving
//! handler with a fake runner and a fake Agents and Projects.

use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicBool, AtomicI64, Ordering::Relaxed},
    Mutex,
};

use super::super::receipts::{self, Release, RemovalPort, Removals};
use super::*;
use crate::app_operation::quick_sessions;

const STATUS: &str = "project.removal_status";
const OTHER_COMPUTER: &str = "22222222222222222222222222222222";
const RACED: &str = "quick-raced";

#[path = "receipt_tests/deleted_chats.rs"]
mod deleted_chats;

/// A runner that keeps each chat's head and checks `expect` on release the way
/// llm-runner \u{a7}9.14 describes, plus Agents and Projects' receipt list and
/// Magic Context's `chat.erase`.
struct Fleet {
    now: AtomicI64,
    reviews: std::sync::atomic::AtomicUsize,
    heads: Mutex<HashMap<String, (u64, &'static str)>>,
    receipts: Mutex<Vec<Value>>,
    released: Mutex<Vec<String>>,
    erased: Mutex<Vec<String>>,
    cleaned: Mutex<Vec<String>>,
    runner_offline: AtomicBool,
    worker_offline: AtomicBool,
}

impl Fleet {
    fn new(heads: &[(&str, u64, &'static str)]) -> Arc<Self> {
        Arc::new(Self {
            now: NOW.into(),
            reviews: 0.into(),
            heads: Mutex::new(
                heads
                    .iter()
                    .map(|(session, ordinal, state)| ((*session).into(), (*ordinal, *state)))
                    .collect(),
            ),
            receipts: Mutex::default(),
            released: Mutex::default(),
            erased: Mutex::default(),
            cleaned: Mutex::default(),
            runner_offline: false.into(),
            worker_offline: false.into(),
        })
    }

    fn head(&self, session: &str) -> Value {
        let (ordinal, state) = self.heads.lock().unwrap()[session];
        json!({"incarnation":"example-incarnation", "history_version":0, "last_ordinal":ordinal,
               "last_run_state":{"run_id":"example-run", "state":state}})
    }

    /// The runner's side of `session.release {expect}`: compare all three
    /// revision members and refuse while work is active, under one lock.
    fn release(&self, session: &str, expect: &Revision) -> Release {
        if self.runner_offline.load(Relaxed) {
            return Release::Failed;
        }
        let mut released = self.released.lock().unwrap();
        if released.iter().any(|done| done == session)
            || !self.heads.lock().unwrap().contains_key(session)
        {
            return Release::quick_answer(&json!({"result":{"state":"absent"}}));
        }
        let head: Revision = serde_json::from_value(self.head(session)).unwrap();
        if head != *expect {
            return Release::refused("revision_changed");
        }
        if matches!(
            self.heads.lock().unwrap()[session].1,
            "active" | "paused" | "queued"
        ) {
            return Release::refused("run_active");
        }
        released.push(session.into());
        Release::Released
    }
}

#[subc_client_rs::async_trait]
impl ReviewPort for Fleet {
    fn now_ms(&self) -> i64 {
        self.now.load(Relaxed)
    }
    fn review_id(&self) -> Result<String, ErrorBody> {
        Ok(format!("{:032x}", self.reviews.fetch_add(1, Relaxed) + 1))
    }
    async fn worker_erase_supported(&self) -> bool {
        true
    }
    async fn description(&self, _candidate: &Candidate) -> Option<Value> {
        Some(json!({
            "majors":[{"version":"llm-runner/v1","ops":["session.head","session.release"]}],
            "capabilities":["session_retention"],
            "session_retention":{"max_days":30, "release_expect":true},
        }))
    }
    async fn head(&self, candidate: &Candidate) -> Option<Value> {
        Some(Fleet::head(self, &candidate.chat.session_id))
    }
}

#[subc_client_rs::async_trait]
impl RemovalPort for Fleet {
    fn now_ms(&self) -> i64 {
        self.now.load(Relaxed)
    }
    async fn receipts(&self) -> Result<Vec<receipts::Receipt>, ErrorBody> {
        Ok(self
            .receipts
            .lock()
            .unwrap()
            .iter()
            .map(|receipt| serde_json::from_value(receipt.clone()).unwrap())
            .collect())
    }
    async fn worker_erase_supported(&self) -> bool {
        true
    }
    async fn release_quick(&self, row: &StoredSession, expect: &Revision) -> Release {
        self.release(&row.session, expect)
    }
    async fn release_worker(&self, chat: &ChatRef, _workdir: &str, expect: &Revision) -> Release {
        if self.worker_offline.load(Relaxed) {
            return Release::Failed;
        }
        self.release(&chat.session_id, expect)
    }
    async fn erase_worker(&self, chat: &ChatRef) -> Result<(), ErrorBody> {
        self.erased.lock().unwrap().push(chat.session_id.clone());
        Ok(())
    }
    fn cleanup_quick(&self, id: String) {
        self.cleaned.lock().unwrap().push(id);
    }
}

fn receipt(removal_id: &str, project_id: &str, owners: Value) -> Value {
    json!({"removal_id": removal_id, "project_id": project_id, "removed_at_ms": NOW + 1, "owners": owners})
}

fn ours(digest: &str, selected: &[&str]) -> Value {
    json!({"computer": COMPUTER, "module": "prefrontal", "scope": "this_computer",
           "review_digest": digest, "selected": selected})
}

fn removal_id(n: u8) -> String {
    format!("{n:02x}").repeat(16)
}

#[tokio::test]
async fn project_removal_receipts_delete_only_unchanged_reviewed_chats() {
    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    state.store.adopt_daemon_machine_id(COMPUTER, NOW).unwrap();
    let fleet = Fleet::new(&[
        ("quick-idle", 2, "completed"),
        (RACED, 3, "completed"),
        ("alfonso:bg_review_done", 4, "completed"),
        ("alfonso:bg_started_again", 5, "completed"),
    ]);
    state
        ._background_tasks
        .project_removal_fixture
        .set(fleet.clone())
        .ok()
        .unwrap();
    add_quick(&state, "quick-idle");
    add_quick(&state, RACED);
    add_quick_with_project(&state, "quick-projectless", "broca", "broca", None);
    let broca = json!({"module":"broca","harness":"broca"});
    add_mason(&state, "bg_review_done", "completed", true, broca.clone());
    add_mason(&state, "bg_started_again", "completed", true, broca);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = bind(&mut module, 1111, Principal::Direct).await;
    let reader = bind(
        &mut module,
        1112,
        Principal::Reserved {
            module_id: "astrocyte".into(),
        },
    )
    .await;
    let operator = json!({"principal":"direct","surface":"management","harness":"ck-desktop"});
    let external =
        json!({"principal":"reserved:astrocyte","surface":"management","harness":"ck-desktop"});
    let review = exchange(
        &mut module,
        desktop,
        &operator,
        REVIEW,
        json!({"project_id":PROJECT}),
    )
    .await;
    let digest = review["reply"]["result"]["review_digest"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        review["reply"]["result"]["held"],
        json!({"quick_sessions":0,"worker_chats":0})
    );
    let empty = exchange(
        &mut module,
        desktop,
        &operator,
        REVIEW,
        json!({"project_id":EMPTY}),
    )
    .await;
    let empty_digest = empty["reply"]["result"]["review_digest"]
        .as_str()
        .unwrap()
        .to_owned();

    // After the review read its heads: a message lands in one quick session,
    // and one worker chat starts running again.
    fleet.heads.lock().unwrap().get_mut(RACED).unwrap().0 += 1;
    fleet
        .heads
        .lock()
        .unwrap()
        .get_mut("alfonso:bg_started_again")
        .unwrap()
        .1 = "active";

    let both = ["quick_sessions", "worker_chats"];
    *fleet.receipts.lock().unwrap() = vec![
        receipt(
            &removal_id(1),
            PROJECT,
            json!([ours(&digest, &both),
                   {"computer": OTHER_COMPUTER, "module": "prefrontal", "scope": "this_computer",
                    "review_digest": "e".repeat(64), "selected": ["worker_chats"]}]),
        ),
        receipt(
            &removal_id(2),
            PROJECT,
            json!([{"computer": OTHER_COMPUTER, "module": "prefrontal", "scope": "this_computer",
                    "review_digest": digest, "selected": both}]),
        ),
        receipt(
            &removal_id(3),
            PROJECT,
            json!([ours(&"f".repeat(64), &both)]),
        ),
        receipt(
            &removal_id(4),
            PROJECT,
            json!([ours(&digest, &["quick_sessions", "memories_local"])]),
        ),
        // The receipt's project must be the reviewed project.
        receipt(&removal_id(5), EMPTY, json!([ours(&digest, &both)])),
    ];
    let removals = Removals {
        store: Arc::clone(&state.store),
        quick: Arc::clone(quick_sessions::service(&state)),
        port: fleet.clone(),
    };

    // The runner can't be reached: the removal is recorded and stays pending.
    fleet.runner_offline.store(true, Relaxed);
    assert!(removals.pass().await);
    macro_rules! status {
        ($id:expr) => {
            exchange(
                &mut module,
                desktop,
                &operator,
                STATUS,
                json!({"removal_id": $id}),
            )
            .await
        };
    }
    let pending = status!(removal_id(1));
    assert_eq!(
        pending["reply"]["result"]["groups"],
        json!([{"group":"quick_sessions","scope":"this_computer","status":"pending"},
               {"group":"worker_chats","scope":"this_computer","status":"pending"}]),
        "{pending}"
    );
    assert!(fleet.released.lock().unwrap().is_empty());

    // The failed steps are retried on the next pass.
    fleet.runner_offline.store(false, Relaxed);
    assert!(!removals.pass().await);
    let done = status!(removal_id(1));
    assert_eq!(
        done["reply"]["result"],
        json!({"removal_id": removal_id(1), "computer": COMPUTER, "receipt": "known", "groups": [
            {"group":"quick_sessions","scope":"this_computer","status":"done","deleted":1,"kept_changed":1},
            {"group":"worker_chats","scope":"this_computer","status":"done","deleted":1,"kept_changed":1},
        ]})
    );
    assert_eq!(
        *fleet.released.lock().unwrap(),
        ["quick-idle", "alfonso:bg_review_done"]
    );
    assert_eq!(*fleet.erased.lock().unwrap(), ["alfonso:bg_review_done"]);
    assert_eq!(*fleet.cleaned.lock().unwrap(), ["qs_quick-idle"]);
    // The deleted quick session left the list; the raced one is still there.
    assert!(state
        .store
        .quick_session_for_chat("broca", "broca", "quick-idle")
        .unwrap()
        .is_none());
    assert!(state
        .store
        .quick_session_for_chat("broca", "broca", RACED)
        .unwrap()
        .is_some());
    let projectless = state
        .store
        .quick_session_for_chat("broca", "broca", "quick-projectless")
        .unwrap()
        .expect("removing a project leaves the projectless session open");
    assert_eq!(projectless.project_id, None);

    // A receipt read again is never acted on twice, even when the chats
    // would match now.
    fleet.heads.lock().unwrap().get_mut(RACED).unwrap().0 -= 1;
    fleet.receipts.lock().unwrap().push(receipt(
        &removal_id(1),
        PROJECT,
        json!([ours(&digest, &both)]),
    ));
    assert!(!removals.pass().await);
    assert_eq!(fleet.released.lock().unwrap().len(), 2);
    assert_eq!(status!(removal_id(1)), done);

    let other_computer = status!(removal_id(2));
    assert_eq!(other_computer["reply"]["result"]["groups"], json!([]));
    assert_eq!(other_computer["reply"]["result"]["receipt"], "known");
    let not_reviewed = status!(removal_id(3));
    assert_eq!(
        not_reviewed["reply"]["result"]["groups"][0]["status"],
        "not_reviewed_here"
    );
    let mismatch = status!(removal_id(4));
    assert_eq!(
        mismatch["reply"]["result"]["groups"],
        json!([{"group":"quick_sessions","scope":"this_computer","status":"review_mismatch"},
               {"group":"memories_local","scope":"this_computer","status":"review_mismatch"}])
    );
    assert_eq!(
        status!(removal_id(5))["reply"]["result"]["groups"][0]["status"],
        "not_reviewed_here"
    );

    // A receipt that arrives once the review expired deletes nothing.
    fleet.now.store(NOW + REVIEW_LIFETIME_MS, Relaxed);
    fleet.receipts.lock().unwrap().push(receipt(
        &removal_id(6),
        EMPTY,
        json!([ours(&empty_digest, &["quick_sessions"])]),
    ));
    assert!(!removals.pass().await);
    let expired = status!(removal_id(6));
    assert_eq!(
        expired["reply"]["result"]["groups"],
        json!([{"group":"quick_sessions","scope":"this_computer","status":"review_expired"}])
    );
    assert_eq!(fleet.released.lock().unwrap().len(), 2);

    let none = status!(removal_id(7));
    assert_eq!(
        none["reply"]["result"],
        json!({"removal_id": removal_id(7), "computer": COMPUTER, "receipt": "none", "groups": []})
    );
    let invalid = exchange(&mut module, desktop, &operator, STATUS, json!({})).await;
    assert_eq!(invalid["reply"]["code"], "invalid_params", "{invalid}");
    let unauthorized = exchange(
        &mut module,
        reader,
        &external,
        STATUS,
        json!({"removal_id": removal_id(1)}),
    )
    .await;
    assert_eq!(
        unauthorized["reply"]["code"], "operator_carrier_required",
        "{unauthorized}"
    );
    assert_samples(BTreeMap::from([
        ("status-pending.json", pending),
        ("status-done.json", done),
        ("status-other-computer.json", other_computer),
        ("status-not-reviewed-here.json", not_reviewed),
        ("status-review-mismatch.json", mismatch),
        ("status-review-expired.json", expired),
        ("status-no-receipt.json", none),
        ("status-refusals.json", json!([invalid, unauthorized])),
    ]));
}

#[tokio::test]
async fn project_removal_keeps_worker_chats_when_magic_context_cannot_erase_them() {
    struct NoWorkerErase(Arc<Fleet>);
    #[subc_client_rs::async_trait]
    impl RemovalPort for NoWorkerErase {
        fn now_ms(&self) -> i64 {
            NOW
        }
        async fn receipts(&self) -> Result<Vec<receipts::Receipt>, ErrorBody> {
            self.0.receipts().await
        }
        async fn worker_erase_supported(&self) -> bool {
            false
        }
        async fn release_quick(&self, row: &StoredSession, expect: &Revision) -> Release {
            self.0.release_quick(row, expect).await
        }
        async fn release_worker(&self, chat: &ChatRef, dir: &str, expect: &Revision) -> Release {
            self.0.release_worker(chat, dir, expect).await
        }
        async fn erase_worker(&self, chat: &ChatRef) -> Result<(), ErrorBody> {
            self.0.erase_worker(chat).await
        }
        fn cleanup_quick(&self, id: String) {
            self.0.cleanup_quick(id)
        }
    }
    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    state.store.adopt_daemon_machine_id(COMPUTER, NOW).unwrap();
    let fleet = Fleet::new(&[("alfonso:bg_review_done", 4, "completed")]);
    add_mason(
        &state,
        "bg_review_done",
        "completed",
        true,
        json!({"module":"broca","harness":"broca"}),
    );
    let review = super::review(&state, fleet.as_ref(), json!({"project_id": PROJECT}))
        .await
        .unwrap();
    *fleet.receipts.lock().unwrap() = vec![receipt(
        &removal_id(1),
        PROJECT,
        json!([ours(
            review["review_digest"].as_str().unwrap(),
            &["worker_chats"]
        )]),
    )];
    let removals = Removals {
        store: Arc::clone(&state.store),
        quick: Arc::clone(quick_sessions::service(&state)),
        port: Arc::new(NoWorkerErase(fleet.clone())),
    };
    assert!(!removals.pass().await);
    assert!(fleet.released.lock().unwrap().is_empty());
    let status = status::status(&state, json!({"removal_id": removal_id(1)})).unwrap();
    assert_eq!(
        status["groups"],
        json!([{"group":"worker_chats","scope":"this_computer","status":"done","deleted":0,"kept_changed":1}])
    );
}
