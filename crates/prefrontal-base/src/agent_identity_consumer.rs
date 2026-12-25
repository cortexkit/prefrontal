//! One supervised, cut-only pull binding. Network waits never hold a SQLite
//! transaction; the store commits payload, lifecycle work and checkpoint together.

use prefrontal_core_store::{
    agent_identity_replica::{CutoverState, IdentityPage, IdentitySnapshot},
    AlfonsoCoreStore,
};
use serde_json::{json, Value};
use std::{future::Future, path::PathBuf, pin::Pin, sync::Arc, time::Duration};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, RouteHandle, SubcConsumer};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};

pub const PAGE_LIMIT: usize = 500;
pub const POLL_TIMEOUT: Duration = Duration::from_secs(30);
type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug)]
pub enum PullError {
    Transport(String),
    Refused(ErrorBody),
    Decode(String),
    Store(String),
}
impl std::fmt::Display for PullError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
pub trait IdentityBinding: Send + Sync {
    fn call(&self, method: &'static str, params: Value) -> BoxFuture<'_, Result<Value, PullError>>;
}
pub trait IdentityConnector: Send + Sync {
    fn connect(&self) -> BoxFuture<'_, Result<Arc<dyn IdentityBinding>, PullError>>;
}

/// A route is never silently reused after reconnect. A stale handle ends the
/// binding, and its replacement starts with a snapshot even at the same head.
pub struct SubcIdentityConnector {
    pub connection_file: PathBuf,
    pub project_root: PathBuf,
}
struct SubcIdentityBinding {
    consumer: SubcConsumer,
    handle: RouteHandle,
}
impl IdentityConnector for SubcIdentityConnector {
    fn connect(&self) -> BoxFuture<'_, Result<Arc<dyn IdentityBinding>, PullError>> {
        Box::pin(async move {
            let consumer = SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                .await
                .map_err(|e| PullError::Transport(e.to_string()))?;
            let handle = crate::route_open::open_route(
                &consumer,
                RouteTarget::ManagementSurface {
                    module_id: "entorhinal".into(),
                },
                BindIdentity::new(prefrontal_core::MODULE_ID, "agent-identity-consumer"),
                CallOptions {
                    timeout: POLL_TIMEOUT,
                    ..Default::default()
                },
            )
            .await
            .map_err(call_error)?;
            Ok(Arc::new(SubcIdentityBinding { consumer, handle }) as Arc<dyn IdentityBinding>)
        })
    }
}
fn call_error(error: CallError) -> PullError {
    match error {
        CallError::Module(body) => PullError::Refused(body),
        other => PullError::Transport(other.to_string()),
    }
}
impl IdentityBinding for SubcIdentityBinding {
    fn call(&self, method: &'static str, params: Value) -> BoxFuture<'_, Result<Value, PullError>> {
        Box::pin(async move {
            let bytes = serde_json::to_vec(&json!({"method":method,"params":params}))
                .expect("request serializes");
            let reply = self
                .consumer
                .request(
                    &self.handle,
                    bytes,
                    CallOptions {
                        timeout: POLL_TIMEOUT,
                        ..Default::default()
                    },
                )
                .await
                .map_err(call_error)?;
            let envelope: Value =
                serde_json::from_slice(&reply).map_err(|e| PullError::Decode(e.to_string()))?;
            crate::agent_identity_relay::take_result_member(envelope)
                .ok_or_else(|| PullError::Decode("expected a result envelope".into()))
        })
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
type Activate = Arc<dyn Fn() -> Result<(), String> + Send + Sync>;

pub struct IdentityPull {
    pub store: Arc<AlfonsoCoreStore>,
    pub placement_changed: Arc<tokio::sync::Notify>,
    activate: Activate,
    retired: Option<Arc<tokio::sync::Notify>>,
}
impl IdentityPull {
    pub fn new(
        store: Arc<AlfonsoCoreStore>,
        placement_changed: Arc<tokio::sync::Notify>,
        activate: Activate,
    ) -> Self {
        Self {
            store,
            placement_changed,
            activate,
            retired: None,
        }
    }

    pub fn with_retirement_wake(mut self, retired: Arc<tokio::sync::Notify>) -> Self {
        self.retired = Some(retired);
        self
    }

    fn decode_failure(&self) {
        let _=self.store.with_agent_identity_read(|c, _|c.execute("UPDATE agent_identity_replica_state SET decode_failures=decode_failures+1 WHERE singleton=1",[]).map(|_|()));
    }
    pub async fn snapshot(
        &self,
        binding: &dyn IdentityBinding,
        epoch: i64,
    ) -> Result<(), PullError> {
        let raw = binding.call("agent.snapshot", json!({})).await?;
        let snapshot: IdentitySnapshot = serde_json::from_value(raw).map_err(|e| {
            self.decode_failure();
            PullError::Decode(e.to_string())
        })?;
        self.store
            .replace_agent_identity_snapshot(&snapshot, epoch, now_ms())
            .map_err(|e| PullError::Store(e.to_string()))?;
        if let Some(retired) = &self.retired {
            if snapshot
                .agents
                .iter()
                .any(|agent| agent.status == "retired")
            {
                retired.notify_one();
            }
        }
        (self.activate)().map_err(PullError::Store)?;
        self.placement_changed.notify_one();
        crate::scope_owner::scope_set_changed();
        Ok(())
    }
    /// Returns whether the scan advanced. Immediate empty replies (including an
    /// upstream ninth waiter) are healthy, but must not become a busy loop.
    pub async fn page(&self, binding: &dyn IdentityBinding, epoch: i64) -> Result<bool, PullError> {
        let pair = self
            .store
            .agent_identity_applied_pair()
            .map_err(|e| PullError::Store(e.to_string()))?
            .ok_or_else(|| PullError::Store("snapshot_required".into()))?;
        let raw=binding.call("agent.changes",json!({"incarnation":pair.incarnation,"cursor":pair.generation,"limit":PAGE_LIMIT,"wait":true})).await?;
        let page: IdentityPage = serde_json::from_value(raw).map_err(|e| {
            self.decode_failure();
            PullError::Decode(e.to_string())
        })?;
        self.store
            .apply_agent_identity_page(&page, epoch, now_ms())
            .map_err(|e| PullError::Store(e.to_string()))?;
        let advanced = page.cursor != pair.generation;
        if advanced {
            self.placement_changed.notify_one();
            crate::scope_owner::scope_set_changed();
            if let Some(retired) = &self.retired {
                if page
                    .entries
                    .iter()
                    .any(|entry| entry.row.status == "retired")
                {
                    retired.notify_one();
                }
            }
        }
        Ok(advanced)
    }
    pub async fn run(&self, connector: &dyn IdentityConnector) {
        let mut reason = "process_start".to_string();
        let mut backoff = Duration::from_millis(100);
        // Consecutive store failures at the top of a pass share one log line.
        // The next streak logs again once a pass gets past both reads.
        let mut store_failure_logged = false;
        loop {
            let state = match self.store.agent_identity_cutover_state() {
                Ok(Some(state)) => state,
                Ok(None) => return,
                // A failed read (a reader pool that timed out, a busy database) is
                // not proof the replica was un-cut. Ending here would stop identity
                // sync until the next daemon connection, so wait and read again.
                Err(e) => {
                    if !store_failure_logged {
                        eprintln!("[agent-identity] readiness failed: {e}; retrying");
                        store_failure_logged = true;
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                    continue;
                }
            };
            if state == CutoverState::AwaitingImport {
                store_failure_logged = false;
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
            if state == CutoverState::ReplicaReady {
                if let Err(e) = (self.activate)() {
                    eprintln!("[agent-identity] activation deferred: {e}");
                    store_failure_logged = false;
                    tokio::time::sleep(backoff).await;
                    continue;
                }
            }
            // Invalidate late replies before opening another route.
            let epoch = match self.store.begin_agent_identity_sync(&reason) {
                Ok(e) => e,
                Err(e) => {
                    if !store_failure_logged {
                        eprintln!("[agent-identity] epoch failed: {e}; retrying");
                        store_failure_logged = true;
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                    continue;
                }
            };
            store_failure_logged = false;
            let result = async {
                let binding = connector.connect().await?;
                self.snapshot(binding.as_ref(), epoch).await?;
                backoff = Duration::from_millis(100);
                loop {
                    if !self.page(binding.as_ref(), epoch).await? {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
                #[allow(unreachable_code)]
                Ok::<(), PullError>(())
            }
            .await;
            if let Err(error) = result {
                reason = error.to_string();
                eprintln!("[agent-identity] resnapshot: {reason}");
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(5));
        }
    }
}

pub fn spawn_identity_pull(
    pull: IdentityPull,
    connector: Arc<dyn IdentityConnector>,
    closed: impl Future<Output = ()> + Send + 'static,
) -> Option<tokio::task::JoinHandle<()>> {
    if !pull.store.is_agent_identity_cut() {
        return None;
    }
    Some(tokio::spawn(async move {
        tokio::select! { _=closed=>{}, _=pull.run(connector.as_ref())=>{} }
    }))
}

/// Status derives from durable checkpoints, not an outstanding network reply.
pub fn status(store: &AlfonsoCoreStore, now: i64) -> Result<Value, String> {
    let state = store
        .agent_identity_cutover_state()
        .map_err(|e| e.to_string())?;
    if state.is_none() {
        return Ok(Value::Null);
    }
    store.with_agent_identity_read(|c, _| {
        let mut status=c.query_row("SELECT incarnation,applied_generation,observed_generation,last_success_ms,last_reconnect_reason,decode_failures FROM agent_identity_replica_state WHERE singleton=1",[],|r| {
            let success:Option<i64>=r.get(3)?;
            Ok(json!({"cutoverState":state,"appliedIncarnation":r.get::<_,Option<String>>(0)?,"appliedGeneration":r.get::<_,Option<i64>>(1)?,"observedGeneration":r.get::<_,Option<i64>>(2)?,"lastSuccessMs":success,"lagMs":success.map(|s|now.saturating_sub(s).max(0)),"lastReconnectReason":r.get::<_,Option<String>>(4)?,"decodeFailures":r.get::<_,i64>(5)?}))
        })?;
        status["quarantinedAgents"]=json!(c.query_row("SELECT count(*) FROM agent_identity_quarantine WHERE recovered_at_ms IS NULL",[],|r|r.get::<_,i64>(0))?);
        status["continuations"]=json!(c.prepare("SELECT op,request_key,key_origin,created_at_ms FROM agent_identity_relay WHERE completed_at_ms IS NULL ORDER BY created_at_ms,request_key")?.query_map([],|r|Ok(json!({"op":r.get::<_,String>(0)?,"requestKey":r.get::<_,String>(1)?,"keyOrigin":r.get::<_,String>(2)?,"ageMs":now.saturating_sub(r.get::<_,i64>(3)?).max(0)})))?.collect::<Result<Vec<_>,_>>()?);
        Ok(status)
    }).map_err(|e|e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
    use prefrontal_test_support::ScratchDir;
    use std::{
        collections::VecDeque,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Mutex,
        },
    };

    pub fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../prefrontal-core-module/tests/fixtures/agent-identity/wire.json"
        ))
        .unwrap()
    }
    fn store(cut: bool) -> (ScratchDir, Arc<AlfonsoCoreStore>) {
        let dir = ScratchDir::new("identity-pull");
        let s = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "identity-pull",
                dir.path().join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        if cut {}
        (dir, s)
    }
    struct Script {
        replies: Mutex<VecDeque<Result<Value, PullError>>>,
        calls: Mutex<Vec<(&'static str, Value)>>,
    }
    impl Script {
        fn new(replies: Vec<Value>) -> Self {
            Self {
                replies: Mutex::new(replies.into_iter().map(Ok).collect()),
                calls: Mutex::new(vec![]),
            }
        }
    }
    impl IdentityBinding for Script {
        fn call(
            &self,
            method: &'static str,
            params: Value,
        ) -> BoxFuture<'_, Result<Value, PullError>> {
            self.calls.lock().unwrap().push((method, params));
            Box::pin(async move {
                self.replies
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| Err(PullError::Transport("disconnected".into())))
            })
        }
    }
    fn pull(store: Arc<AlfonsoCoreStore>) -> IdentityPull {
        let activate = Arc::clone(&store);
        IdentityPull::new(
            store,
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(move || {
                activate
                    .activate_agent_identity_replica(2)
                    .map_err(|e| e.to_string())
            }),
        )
    }
    #[tokio::test]
    async fn independent_wire_snapshot_and_serialized_pages_preserve_rows_claims_and_cursor() {
        let (_dir, s) = store(true);
        let p = pull(s.clone());
        let f = fixture();
        let link = Script::new(vec![f["snapshot"].clone(), f["page"].clone()]);
        let epoch = s.begin_agent_identity_sync("wire").unwrap();
        p.snapshot(&link, epoch).await.unwrap();
        assert!(p.page(&link, epoch).await.unwrap());
        let model = s.read_agent_identity_model().unwrap();
        let rows: Vec<_> = model
            .agents
            .iter()
            .map(|a| {
                json!([
                    a.agent_id,
                    a.name,
                    a.generation,
                    a.terminal.as_ref().map(|t| match t {
                        prefrontal_core_store::agent_registry::AgentTerminal::Deleted { at }
                        | prefrontal_core_store::agent_registry::AgentTerminal::Merged {
                            at, ..
                        } => *at,
                    })
                ])
            })
            .collect();
        let claims: Vec<_> = model
            .claims
            .iter()
            .map(|c| json!([c.claim_id, c.display_name, c.released_at_ms]))
            .collect();
        assert_eq!(json!(rows), f["expected"]["agents"]);
        assert_eq!(json!(claims), f["expected"]["claims"]);
        assert_eq!(
            model.pair.unwrap().generation,
            11,
            "unseen tail is not an applied checkpoint"
        );
        let calls = link.calls.lock().unwrap();
        assert_eq!(calls[0], ("agent.snapshot", json!({})));
        assert_eq!(
            calls[1],
            (
                "agent.changes",
                json!({"incarnation":"0123456789abcdef","cursor":7,"limit":500,"wait":true})
            )
        );
        assert!(POLL_TIMEOUT > Duration::from_secs(25));
        assert_eq!(
            s.agent_identity_terminal_receipt("agent_00000003")
                .unwrap()
                .unwrap()
                .terminal_at_ms,
            11
        );
    }

    #[test]
    fn snapshot_and_change_page_ignore_additive_members() {
        let f = fixture();
        let mut snapshot = f["snapshot"].clone();
        let mut page = f["page"].clone();
        prefrontal_test_support::add_unknown_members(&mut snapshot);
        prefrontal_test_support::add_unknown_members(&mut page);

        let snapshot: IdentitySnapshot = serde_json::from_value(snapshot).unwrap();
        let page: IdentityPage = serde_json::from_value(page).unwrap();
        assert_eq!(serde_json::to_value(snapshot).unwrap(), f["snapshot"]);
        assert_eq!(serde_json::to_value(page).unwrap(), f["page"]);
    }

    #[tokio::test]
    async fn unreadable_github_identity_does_not_block_replication_and_can_be_replaced() {
        let (_dir, s) = store(true);
        let p = pull(s.clone());
        let mut snapshot = fixture()["snapshot"].clone();
        let readable = json!({
            "kind":"user_token", "login":"ada", "credential_ref":"example-ref", "coauthor_line":null
        });
        let mut unreadable = readable.clone();
        prefrontal_test_support::add_unknown_members(&mut unreadable);
        let mut other = readable.clone();
        other["login"] = json!("old");
        snapshot["agents"][0]["github_identity"] = unreadable.clone();
        snapshot["agents"][1]["github_identity"] = other.clone();

        let epoch = s.begin_agent_identity_sync("wire").unwrap();
        p.snapshot(&Script::new(vec![snapshot.clone()]), epoch)
            .await
            .unwrap();
        let agent = || s.get_agent_row("agent_00000001").unwrap().unwrap();
        let other_agent = || s.get_agent_row("agent_00000002").unwrap().unwrap();
        assert_eq!(agent().name, "Ada");
        assert!(agent().github_identity.is_none());
        assert_eq!(
            serde_json::to_value(other_agent().github_identity).unwrap(),
            other
        );

        let mut row = snapshot["agents"][0].clone();
        for (seq, wire, expected) in [
            (8, readable.clone(), readable.clone()),
            (9, unreadable, Value::Null),
            (10, readable.clone(), readable),
        ] {
            let tag = format!("at-{seq}");
            row["agent_generation"] = json!(seq);
            row["tag"] = json!(tag);
            row["github_identity"] = wire;
            let page = json!({
                "incarnation":snapshot["incarnation"], "generation":seq, "cursor":seq,
                "entries":[{
                    "seq":seq, "op":"agent.set_github_identity", "agent_id":row["agent_id"],
                    "agent_generation":seq, "row":row, "claims":[], "old_display_name":null,
                    "new_display_name":null, "status":null, "merged_into":null
                }]
            });
            assert!(p.page(&Script::new(vec![page]), epoch).await.unwrap());
            let read = agent();
            assert_eq!(read.tag, tag);
            assert_eq!(
                serde_json::to_value(read.github_identity).unwrap(),
                expected
            );
        }
        assert_eq!(
            s.agent_identity_applied_pair().unwrap().unwrap().generation,
            10
        );
        assert_eq!(
            serde_json::to_value(other_agent().github_identity).unwrap(),
            other
        );
    }

    #[tokio::test]
    async fn malformed_and_late_snapshot_responses_preserve_the_committed_revision() {
        let (_dir, s) = store(true);
        let p = pull(s.clone());
        let f = fixture();
        let epoch = s.begin_agent_identity_sync("first").unwrap();
        p.snapshot(&Script::new(vec![f["snapshot"].clone()]), epoch)
            .await
            .unwrap();
        let newer = s.begin_agent_identity_sync("reconnect").unwrap();
        assert!(p
            .snapshot(
                &Script::new(vec![
                    json!({"incarnation":"ffffffffffffffff","generation":1,"agents":[],"claims":[]})
                ]),
                epoch
            )
            .await
            .is_err());
        let mut bad = f["snapshot"].clone();
        bad.as_object_mut().unwrap().remove("generation");
        assert!(matches!(
            p.snapshot(&Script::new(vec![bad]), newer).await,
            Err(PullError::Decode(_))
        ));
        assert_eq!(
            s.agent_identity_applied_pair().unwrap().unwrap().generation,
            7
        );
        assert_eq!(s.read_agent_identity_model().unwrap().agents.len(), 2);
        assert_eq!(status(&s, 10).unwrap()["decodeFailures"], 1);
    }

    #[tokio::test]
    async fn import_limit_one_and_no_change_operations_advance_only_the_applied_cursor() {
        let (_dir, s) = store(true);
        let p = pull(s.clone());
        let f = fixture();
        let epoch = s.begin_agent_identity_sync("import pages").unwrap();
        p.snapshot(
            &Script::new(vec![
                json!({"incarnation":"0123456789abcdef","generation":0,"agents":[],"claims":[]}),
            ]),
            epoch,
        )
        .await
        .unwrap();
        for (index, row) in f["snapshot"]["agents"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
        {
            let seq = index as i64 + 1;
            let claims = f["snapshot"]["claims"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|c| c["agent_id"] == row["agent_id"])
                .cloned()
                .collect::<Vec<_>>();
            let page=IdentityPage {incarnation:"0123456789abcdef".into(),generation:7,cursor:seq,entries:vec![serde_json::from_value(json!({"seq":seq,"op":"agent.import","agent_id":row["agent_id"],"agent_generation":row["agent_generation"],"row":row,"claims":claims,"old_display_name":null,"new_display_name":null,"status":null,"merged_into":null})).unwrap()]};
            // Upstream limit-one scans stop at the one returned seq, not head.
            s.apply_agent_identity_page(&page, epoch, 3).unwrap();
            assert_eq!(
                s.agent_identity_applied_pair().unwrap().unwrap().generation,
                seq
            );
        }
        let row = f["snapshot"]["agents"][0].clone();
        for (index, op) in [
            "agent.update_tag",
            "agent.set_labels",
            "agent.set_avatar",
            "agent.set_github_identity",
        ]
        .iter()
        .enumerate()
        {
            let seq = 3 + index as i64;
            let page = json!({"incarnation":"0123456789abcdef","generation":20,"cursor":seq,"entries":[{"seq":seq,"op":op,"agent_id":"agent_00000001","agent_generation":4,"row":row,"claims":[],"old_display_name":null,"new_display_name":null,"status":null,"merged_into":null}]});
            assert!(p.page(&Script::new(vec![page]), epoch).await.unwrap());
            assert_eq!(
                s.get_agent_row("agent_00000001")
                    .unwrap()
                    .unwrap()
                    .generation,
                4
            );
            assert_eq!(
                s.agent_identity_applied_pair().unwrap().unwrap().generation,
                seq
            );
        }
        let tail =
            json!({"incarnation":"0123456789abcdef","generation":20,"cursor":20,"entries":[]});
        assert!(p
            .page(&Script::new(vec![tail.clone()]), epoch)
            .await
            .unwrap());
        assert!(!p.page(&Script::new(vec![tail]), epoch).await.unwrap());
        assert_eq!(
            s.agent_identity_applied_pair().unwrap().unwrap().generation,
            20
        );
        assert_eq!(s.read_agent_identity_model().unwrap().agents.len(), 2);
    }
    struct Held {
        entered: tokio::sync::Notify,
    }
    impl IdentityBinding for Held {
        fn call(&self, _: &'static str, _: Value) -> BoxFuture<'_, Result<Value, PullError>> {
            Box::pin(async move {
                self.entered.notify_one();
                std::future::pending().await
            })
        }
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn held_snapshot_and_long_poll_never_lock_local_reads_or_writes() {
        let (_dir, s) = store(true);
        let p = Arc::new(pull(s.clone()));
        let f = fixture();
        let epoch = s.begin_agent_identity_sync("start").unwrap();
        p.snapshot(&Script::new(vec![f["snapshot"].clone()]), epoch)
            .await
            .unwrap();
        for snapshot in [true, false] {
            let held = Arc::new(Held {
                entered: tokio::sync::Notify::new(),
            });
            let h = held.clone();
            let p = p.clone();
            let task = tokio::spawn(async move {
                if snapshot {
                    p.snapshot(h.as_ref(), epoch).await.map(|_| false)
                } else {
                    p.page(h.as_ref(), epoch).await
                }
            });
            held.entered.notified().await;
            let local = s.clone();
            tokio::time::timeout(
                Duration::from_secs(2),
                tokio::task::spawn_blocking(move || {
                    local
                        .set_agent_persona_ref("agent_00000001", Some("persona://local"), 3)
                        .unwrap();
                    assert_eq!(
                        local
                            .read_agent_identity_model()
                            .unwrap()
                            .pair
                            .unwrap()
                            .generation,
                        7
                    );
                }),
            )
            .await
            .expect("held route cannot block the store")
            .unwrap();
            task.abort();
            let _ = task.await;
        }
    }
    struct Reconnects {
        bindings: Mutex<VecDeque<Arc<dyn IdentityBinding>>>,
        count: AtomicUsize,
    }
    impl IdentityConnector for Reconnects {
        fn connect(&self) -> BoxFuture<'_, Result<Arc<dyn IdentityBinding>, PullError>> {
            self.count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                self.bindings
                    .lock()
                    .unwrap()
                    .pop_front()
                    .ok_or_else(|| PullError::Transport("offline".into()))
            })
        }
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn supervised_reconnect_snapshots_same_head_and_accepts_lower_restore_then_cancels() {
        let (_dir, s) = store(true);
        let f = fixture();
        s.with_agent_identity_read(|c, _| {
            c.execute(
                "UPDATE agent_identity_cutover SET state='import_committed'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
        let first = Arc::new(Script::new(vec![f["snapshot"].clone()]));
        let same = Arc::new(Script::new(vec![f["snapshot"].clone()]));
        let mut restored = f["snapshot"].clone();
        restored["incarnation"] = json!("ffffffffffffffff");
        restored["generation"] = json!(1);
        let last = Arc::new(Script::new(vec![restored]));
        let connector = Arc::new(Reconnects {
            bindings: Mutex::new(VecDeque::from([
                first.clone() as Arc<dyn IdentityBinding>,
                same.clone(),
                last.clone(),
            ])),
            count: AtomicUsize::new(0),
        });
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let (applied_tx, applied_rx) = tokio::sync::oneshot::channel::<()>();
        let applied_tx = Arc::new(Mutex::new(Some(applied_tx)));
        let activation_store = Arc::clone(&s);
        let applied_signal = Arc::clone(&applied_tx);
        let identity_pull = IdentityPull::new(
            s.clone(),
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(move || {
                activation_store
                    .activate_agent_identity_replica(2)
                    .map_err(|e| e.to_string())?;
                if activation_store
                    .agent_identity_applied_pair()
                    .map_err(|e| e.to_string())?
                    .is_some_and(|p| p.incarnation == "ffffffffffffffff" && p.generation == 1)
                {
                    if let Some(signal) = applied_signal.lock().unwrap().take() {
                        let _ = signal.send(());
                    }
                }
                Ok(())
            }),
        );
        let task = spawn_identity_pull(identity_pull, connector.clone(), async move {
            let _ = rx.await;
        })
        .unwrap();
        applied_rx.await.unwrap();
        tx.send(()).unwrap();
        task.await.unwrap();
        for link in [first, same, last] {
            assert_eq!(link.calls.lock().unwrap()[0].0, "agent.snapshot");
        }
        assert!(connector.count.load(Ordering::SeqCst) >= 3);
        assert_eq!(
            s.agent_identity_applied_pair().unwrap().unwrap().generation,
            1
        );
    }
    /// A failed read of the cutover state is transient (a reader pool that timed out,
    /// a locked database). It must not end the pull for the rest of the daemon
    /// connection, because identity pages, hires and retirements all wait on it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_transient_cutover_read_failure_does_not_end_the_pull() {
        static DENIED: AtomicUsize = AtomicUsize::new(0);
        struct FaultOnFirstConnect {
            store: Arc<AlfonsoCoreStore>,
            snapshot: Value,
            count: AtomicUsize,
        }
        impl IdentityConnector for FaultOnFirstConnect {
            fn connect(&self) -> BoxFuture<'_, Result<Arc<dyn IdentityBinding>, PullError>> {
                Box::pin(async move {
                    if self.count.fetch_add(1, Ordering::SeqCst) == 0 {
                        // This binding's snapshot fails, so the pull goes back to
                        // read the cutover state while the fault refuses that read.
                        self.store
                            .deny_sql_table_read("agent_identity_cutover", &DENIED);
                        return Ok(Arc::new(Script::new(vec![])) as Arc<dyn IdentityBinding>);
                    }
                    Ok(Arc::new(Script::new(vec![self.snapshot.clone()]))
                        as Arc<dyn IdentityBinding>)
                })
            }
        }
        let (_dir, s) = store(true);
        s.with_agent_identity_read(|c, _| {
            c.execute(
                "UPDATE agent_identity_cutover SET state='import_committed'",
                [],
            )
            .map(|_| ())
        })
        .unwrap();
        let connector = Arc::new(FaultOnFirstConnect {
            store: s.clone(),
            snapshot: fixture()["snapshot"].clone(),
            count: AtomicUsize::new(0),
        });
        let task = spawn_identity_pull(pull(s.clone()), connector.clone(), std::future::pending())
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while DENIED.load(Ordering::SeqCst) == 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            DENIED.load(Ordering::SeqCst) > 0,
            "the pull never read the cutover state under the fault"
        );
        s.clear_sql_fault();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while connector.count.load(Ordering::SeqCst) < 2 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let reconnects = connector.count.load(Ordering::SeqCst);
        let ended = task.is_finished();
        task.abort();
        assert!(
            !ended && reconnects >= 2,
            "one failed cutover read ended the identity pull (connects={reconnects}, task ended={ended})"
        );
    }
}
