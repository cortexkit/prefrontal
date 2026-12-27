//! `inbox.post` and `inbox.withdraw` over the real wire: core's handler under the
//! in-process stand-in daemon, with each route bound under a daemon-verified
//! principal and a double answering `scope.served_by`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use prefrontal_core_module::inbox::module_post::{ServedBy, ServedByPort};
use prefrontal_core_module::inbox::render::{render_item, EmptyTemplateCatalog, RenderMode};
use prefrontal_core_store::inbox::InboxTarget;
use prefrontal_core_store::run_scope::{NewOwnedRunScope, RunScopeOwner};
use serde_json::{json, Value};
use subc_client_rs::test_support::{FrameType, ModuleHarness};
use subc_client_rs::{async_trait, RouteBindRequest, RouteHandle, ScopeCallError};
use subc_protocol::scope::{ScopeKind, ScopeStamp};
use subc_protocol::{BindIdentity, Principal, RouteTarget};

use crate::bind_identity_tests::initialized_handler_at;
use crate::CoreHandler;

/// The daemon's `scope.served_by` history: answers keyed by (scope ref,
/// epoch, module), `unknown` for anything not set, and every question asked.
#[derive(Default)]
struct Daemon {
    answers: Mutex<HashMap<(String, u64, String), ServedBy>>,
    asked: Mutex<Vec<(String, u64, String)>>,
}

impl Daemon {
    fn serve(&self, scope_ref: &str, epoch: u64, module: &str, answer: ServedBy) {
        self.answers
            .lock()
            .unwrap()
            .insert((scope_ref.into(), epoch, module.into()), answer);
    }

    fn asked(&self) -> usize {
        self.asked.lock().unwrap().len()
    }
}

#[async_trait]
impl ServedByPort for Daemon {
    async fn served_by(
        &self,
        scope_ref: &str,
        epoch: u64,
        module_id: &str,
    ) -> Result<ServedBy, ScopeCallError> {
        let key = (scope_ref.to_owned(), epoch, module_id.to_owned());
        self.asked.lock().unwrap().push(key.clone());
        Ok(self
            .answers
            .lock()
            .unwrap()
            .get(&key)
            .copied()
            .unwrap_or(ServedBy::Unknown))
    }
}

struct Rig {
    handler: CoreHandler,
    module: ModuleHarness,
    daemon: Arc<Daemon>,
    next_channel: u16,
}

impl Rig {
    async fn new() -> Self {
        let (handler, _) = initialized_handler_at();
        let daemon = Arc::new(Daemon::default());
        assert!(handler
            .inner
            .served_by
            .set(daemon.clone() as Arc<dyn ServedByPort>)
            .is_ok());
        let served = handler.clone();
        let module = ModuleHarness::start(|_| served, std::iter::empty()).await;
        Self {
            handler,
            module,
            daemon,
            next_channel: 1,
        }
    }

    fn store(&self) -> Arc<prefrontal_core_store::AlfonsoCoreStore> {
        Arc::clone(&self.handler.state().unwrap().store)
    }

    fn head(&self, scope_ref: &str, epoch: u64, agent: &str) {
        self.store()
            .work_status_test_insert_head_scope(scope_ref, epoch, agent, &format!("ses-{agent}"))
            .unwrap();
    }

    fn pending(&self, agent: &str) -> Vec<prefrontal_core_store::inbox::InboxItem> {
        self.store()
            .inbox_pending_items(&InboxTarget::Head(agent.into()))
            .unwrap()
    }

    async fn bind(&mut self, principal: Principal, scope: Option<ScopeStamp>) -> RouteHandle {
        let channel = self.next_channel;
        self.next_channel += 1;
        let mut request = RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            BindIdentity::new("module", &format!("route-{channel}")),
        )
        .with_principal(principal);
        if let Some(scope) = scope {
            request = request.with_scope(scope);
        }
        self.module.bind_route(request).await
    }

    /// A route the daemon verified as `module`.
    async fn as_module(&mut self, module: &str) -> RouteHandle {
        self.bind(
            Principal::Reserved {
                module_id: module.into(),
            },
            None,
        )
        .await
    }

    /// The result of a successful call, or the refusal's code.
    async fn call(
        &mut self,
        route: RouteHandle,
        method: &str,
        params: Value,
    ) -> Result<Value, String> {
        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        let corr = self.module.send_request(route, body).await;
        let reply = self.module.read_reply(route, corr).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        match reply.header.ty {
            FrameType::Response => Ok(body["result"].clone()),
            FrameType::Error => Err(body["code"].as_str().unwrap().to_owned()),
            other => panic!("unexpected frame {other:?}: {body}"),
        }
    }
}

/// Core's scope refs are 32 lowercase hex digits.
const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn post(scope_ref: &str, epoch: u64, key: &str, text: &str) -> Value {
    json!({
        "scope": {"scope_ref": scope_ref, "epoch": epoch},
        "notice": {"idempotency_key": key, "content": {"text": text}, "attention": "wake"},
    })
}

fn vectors(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/agent-inbox-v1")
        .join(name);
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

#[tokio::test]
async fn a_served_head_scope_post_lands_once_and_replays_or_conflicts_by_key() {
    let mut rig = Rig::new().await;
    rig.head(A, 1, "agent-a");
    rig.daemon.serve(A, 1, "aft", ServedBy::Served);
    let aft = rig.as_module("aft").await;
    // The packaged provider post, its fixture scope `head` mapped to a head
    // scope core registered.
    let mut request = vectors("posts.json")["requests"][0].clone();
    assert_eq!(request["scope"]["scope_ref"], "head");
    request["scope"]["scope_ref"] = json!(A);

    let first = rig.call(aft, "inbox.post", request.clone()).await.unwrap();
    assert_eq!(first["state"], "accepted");
    assert!(first.get("replayed").is_none(), "{first}");
    let item_id = first["item_id"].as_str().unwrap().to_owned();

    let items = rig.pending("agent-a");
    assert_eq!(items.len(), 1);
    let item = &items[0];
    assert_eq!(item.item_id, item_id);
    assert_eq!(item.principal, "reserved:aft");
    assert_eq!(item.delegated_source, "aft");
    assert_eq!(item.family, "module_notice");
    assert!(
        !item.passes_dnd(prefrontal_core_store::inbox::DndHold::AgentSelf),
        "DND holds module notices"
    );
    let rendered = render_item(item, None, RenderMode::Idle, &EmptyTemplateCatalog).unwrap();
    assert!(
        rendered.contains("## Module notices\nFrom aft\nFinished"),
        "{rendered}"
    );

    // An identical retry answers the first acceptance without asking the daemon.
    let asked = rig.daemon.asked();
    let retry = rig.call(aft, "inbox.post", request.clone()).await.unwrap();
    assert_eq!(
        retry,
        json!({"state": "accepted", "item_id": item_id, "replayed": true})
    );
    assert_eq!(rig.daemon.asked(), asked);
    assert_eq!(rig.pending("agent-a").len(), 1);

    let mut changed = request;
    changed["notice"]["content"]["text"] = json!("Finished differently");
    assert_eq!(
        rig.call(aft, "inbox.post", changed).await,
        Err("idempotency_conflict".into())
    );
    assert_eq!(rig.pending("agent-a").len(), 1);
}

#[tokio::test]
async fn a_scope_the_module_does_not_serve_is_refused_by_the_daemons_answer() {
    let mut rig = Rig::new().await;
    rig.head(A, 2, "agent-a");
    rig.daemon.serve(A, 2, "aft", ServedBy::NotServed);
    let aft = rig.as_module("aft").await;
    assert_eq!(
        rig.call(aft, "inbox.post", post(A, 2, "k1", "hi")).await,
        Err("scope_not_yours".into())
    );
    // No served history for this module at all.
    let other = rig.as_module("other").await;
    assert_eq!(
        rig.call(other, "inbox.post", post(A, 2, "k1", "hi")).await,
        Err("scope_unknown".into())
    );
    // An epoch before the scope's live one has ended; core answers that
    // without asking the daemon.
    let asked = rig.daemon.asked();
    assert_eq!(
        rig.call(aft, "inbox.post", post(A, 1, "k2", "hi")).await,
        Err("scope_ended".into())
    );
    assert_eq!(rig.daemon.asked(), asked);
    // Only a daemon-verified module route names a sender.
    let direct = rig.bind(Principal::Direct, None).await;
    assert_eq!(
        rig.call(direct, "inbox.post", post(A, 2, "k3", "hi")).await,
        Err("not_permitted".into())
    );
    assert!(rig.pending("agent-a").is_empty());
}

#[tokio::test]
async fn a_codemode_run_scope_has_no_posting_authority() {
    let mut rig = Rig::new().await;
    rig.head(A, 1, "agent-a");
    let run = rig
        .store()
        .insert_owned_run_scope(&NewOwnedRunScope {
            run_id: "run-1".into(),
            outer_call_key: None,
            owner: RunScopeOwner::Head("agent-a".into()),
            invoking_ref: A.into(),
            invoking_epoch: 1,
            expires_at_ms: i64::MAX,
            catalog_json: "[]".into(),
        })
        .unwrap();
    rig.daemon
        .serve(&run.row.scope_ref, 1, "aft", ServedBy::Served);
    let aft = rig.as_module("aft").await;
    assert_eq!(
        rig.call(aft, "inbox.post", post(&run.row.scope_ref, 1, "k", "hi"))
            .await,
        Err("scope_not_postable".into())
    );
    assert_eq!(rig.daemon.asked(), 0);
    assert!(rig.pending("agent-a").is_empty());
}

#[tokio::test]
async fn the_twenty_first_pending_notice_from_one_module_is_inbox_full() {
    let mut rig = Rig::new().await;
    rig.head(A, 1, "agent-a");
    rig.daemon.serve(A, 1, "aft", ServedBy::Served);
    rig.daemon.serve(A, 1, "other", ServedBy::Served);
    let aft = rig.as_module("aft").await;
    for index in 0..20 {
        let reply = rig
            .call(aft, "inbox.post", post(A, 1, &format!("k{index}"), "hi"))
            .await
            .unwrap();
        assert_eq!(reply["state"], "accepted");
    }
    assert_eq!(
        rig.call(aft, "inbox.post", post(A, 1, "k20", "hi")).await,
        Err("inbox_full".into())
    );
    // The cap is per sender: another module still posts.
    let other = rig.as_module("other").await;
    assert!(rig
        .call(other, "inbox.post", post(A, 1, "k20", "hi"))
        .await
        .is_ok());
    assert_eq!(rig.pending("agent-a").len(), 21);
}

#[tokio::test]
async fn withdraw_by_replace_key_retires_the_pending_notice() {
    let mut rig = Rig::new().await;
    rig.head(A, 1, "agent-a");
    rig.daemon.serve(A, 1, "aft", ServedBy::Served);
    let aft = rig.as_module("aft").await;
    let mut request = post(A, 1, "k1", "watching");
    request["notice"]["replace_key"] = json!("watch-1");
    rig.call(aft, "inbox.post", request).await.unwrap();
    assert_eq!(rig.pending("agent-a").len(), 1);

    // Another module's identical selector reaches only its own namespace.
    let other = rig.as_module("other").await;
    assert_eq!(
        rig.call(other, "inbox.withdraw", json!({"replace_key": "watch-1"}))
            .await,
        Ok(json!({"state": "not_found"}))
    );
    assert_eq!(rig.pending("agent-a").len(), 1);

    assert_eq!(
        rig.call(aft, "inbox.withdraw", json!({"replace_key": "watch-1"}))
            .await,
        Ok(json!({"state": "withdrawn"}))
    );
    assert!(rig.pending("agent-a").is_empty());
    assert_eq!(
        rig.call(aft, "inbox.withdraw", json!({"replace_key": "watch-1"}))
            .await,
        Ok(json!({"state": "not_found"}))
    );
}

#[tokio::test]
async fn withdraw_never_picks_between_two_agents_holding_the_same_key() {
    let mut rig = Rig::new().await;
    rig.head(A, 1, "agent-a");
    rig.head(B, 1, "agent-b");
    rig.daemon.serve(A, 1, "aft", ServedBy::Served);
    rig.daemon.serve(B, 1, "aft", ServedBy::Served);
    let aft = rig.as_module("aft").await;
    for scope in [A, B] {
        rig.call(aft, "inbox.post", post(scope, 1, "same", "hi"))
            .await
            .unwrap();
    }
    assert_eq!(
        rig.call(aft, "inbox.withdraw", json!({"idempotency_key": "same"}))
            .await,
        Err("invalid_params".into())
    );
    assert_eq!(rig.pending("agent-a").len(), 1);
    assert_eq!(rig.pending("agent-b").len(), 1);

    // A route scoped to one head names which agent the module means.
    let scoped = rig
        .bind(
            Principal::Reserved {
                module_id: "aft".into(),
            },
            Some(ScopeStamp::new(
                Principal::Reserved {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                A,
                1,
                ScopeKind::Head,
            )),
        )
        .await;
    assert_eq!(
        rig.call(scoped, "inbox.withdraw", json!({"idempotency_key": "same"}))
            .await,
        Ok(json!({"state": "withdrawn"}))
    );
    assert!(rig.pending("agent-a").is_empty());
    assert_eq!(rig.pending("agent-b").len(), 1);
}

#[tokio::test]
async fn packaged_contract_vectors_get_their_refusals_on_the_wire() {
    let mut rig = Rig::new().await;
    rig.head(A, 1, "agent-a");
    rig.daemon.serve(A, 1, "aft", ServedBy::Served);
    let aft = rig.as_module("aft").await;
    let basal = rig.as_module("basal").await;
    let posts = vectors("posts.json");
    for request in posts["invalid"]
        .as_array()
        .unwrap()
        .iter()
        .chain(posts["invalid_semantics"].as_array().unwrap())
    {
        for route in [aft, basal] {
            assert_eq!(
                rig.call(route, "inbox.post", request.clone()).await,
                Err("invalid_params".into()),
                "{request}"
            );
        }
    }
    // The flow path and Basal's owner-notice path are not served.
    assert_eq!(
        rig.call(basal, "inbox.post", posts["requests"][1].clone())
            .await,
        Err("unsupported_path".into())
    );
    assert_eq!(
        rig.call(basal, "inbox.post", posts["requests"][2].clone())
            .await,
        Err("unsupported_path".into())
    );
    // Any other module adding a flow_id gains no owner-notice authority.
    assert_eq!(
        rig.call(aft, "inbox.post", posts["requests"][2].clone())
            .await,
        Err("invalid_params".into())
    );
    for request in vectors("withdraw.json")["invalid"].as_array().unwrap() {
        assert_eq!(
            rig.call(aft, "inbox.withdraw", request.clone()).await,
            Err("invalid_params".into()),
            "{request}"
        );
    }
    // A module posts text only, and at most 16,384 bytes of serialized notice.
    let mut template = post(A, 1, "template", "unused");
    template["notice"]["content"] = json!({"template": {"id": "echo", "slots": {}}});
    assert_eq!(
        rig.call(aft, "inbox.post", template).await,
        Err("template_unknown".into())
    );
    assert_eq!(
        rig.call(aft, "inbox.post", post(A, 1, "big", &"x".repeat(16_384)))
            .await,
        Err("content_too_large".into())
    );
    assert!(rig.pending("agent-a").is_empty());
}

#[test]
fn packaged_contract_vectors_match_their_checksums() {
    use sha2::{Digest, Sha256};
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-inbox-v1");
    let mut listed = Vec::new();
    for line in std::fs::read_to_string(root.join("SHA256SUMS"))
        .unwrap()
        .lines()
    {
        let (digest, file) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(file)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{file}");
        listed.push(file.to_owned());
    }
    let mut on_disk: Vec<String> = std::fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name != "SHA256SUMS")
        .collect();
    on_disk.sort();
    listed.sort();
    assert_eq!(listed, on_disk);
}

#[test]
fn manifest_advertises_agent_inbox_with_both_mutating_operations() {
    let advertised = crate::manifest(
        crate::DEFAULT_MODULE_ID,
        &crate::ProjectsRegistryConfig::default(),
    );
    assert!(advertised
        .capabilities
        .unwrap()
        .provides
        .iter()
        .any(|tag| tag == "agent-inbox/v1"));
    for name in ["inbox.post", "inbox.withdraw"] {
        assert!(
            crate::served_operations().iter().any(|op| op.name == name
                && op.kind == subc_protocol::manifest::ManagementOperationKind::Mutate),
            "{name}"
        );
    }
}
