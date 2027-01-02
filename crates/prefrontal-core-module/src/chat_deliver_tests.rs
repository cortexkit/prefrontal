use super::*;
use prefrontal_core_module::inbox::{
    chat::OP,
    manifest,
    render::{render_item, EmptyTemplateCatalog, RenderMode},
    tools::{InboxToolRoute, InboxTools, INBOX},
};
use prefrontal_core_store::inbox::{
    chat::FAMILY, ActivityObservation, ClaimReply, ClaimTrigger, DndLayerKey, InboxClaim,
    InboxTarget,
};
use subc_client_rs::test_support::ModuleHarness;

const GATEWAY: &str = "fixture-gateway";
const AGENT: &str = "agent-chat";
const SESSION: &str = "ses_chat";

pub(crate) struct Rig {
    pub(crate) handler: CoreHandler,
    module: ModuleHarness,
    next_channel: u16,
    catalog: tokio::task::JoinHandle<()>,
    pub(crate) root: PathBuf,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.catalog.abort();
    }
}

impl Rig {
    pub(crate) async fn new() -> Self {
        let (handler, root) = bind_identity_tests::initialized_handler_at();
        let catalog = json!({"modules":[
            entry(GATEWAY, true, true, true),
            entry("another-gateway", true, true, true),
            entry("not-first-party", false, true, true),
            entry("not-verified", true, false, true),
            entry("not-a-gateway", true, true, false),
        ]});
        let (catalog, _) = agent_details_vectors::runner_harness_catalog_daemon(
            &root.join("subc.json"),
            vec![Ok(catalog); 32],
        )
        .await;
        let served = handler.clone();
        let module = ModuleHarness::start(|_| served, std::iter::empty()).await;
        Self {
            handler,
            module,
            next_channel: 1,
            catalog,
            root,
        }
    }

    pub(crate) fn store(&self) -> SharedStore {
        self.handler.state().unwrap().store.clone()
    }

    pub(crate) async fn bind(
        &mut self,
        principal: Option<subc_protocol::Principal>,
    ) -> RouteHandle {
        let channel = self.next_channel;
        self.next_channel += 1;
        let mut bind = RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new("module", &format!("route-{channel}")),
        );
        if let Some(principal) = principal {
            bind = bind.with_principal(principal);
        }
        self.module.bind_route(bind).await
    }

    pub(crate) async fn gateway(&mut self, module: &str) -> RouteHandle {
        self.bind(Some(subc_protocol::Principal::Reserved {
            module_id: module.into(),
        }))
        .await
    }

    pub(crate) async fn call(
        &mut self,
        route: RouteHandle,
        method: &str,
        params: &Value,
    ) -> Result<Value, Value> {
        let body = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
        self.call_bytes(route, body).await
    }

    async fn call_bytes(&mut self, route: RouteHandle, body: Vec<u8>) -> Result<Value, Value> {
        let correlation = self.module.send_request(route, body).await;
        let reply = self.module.read_reply(route, correlation).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        match reply.header.ty {
            subc_protocol::FrameType::Response => Ok(body["result"].clone()),
            subc_protocol::FrameType::Error => Err(body),
            other => panic!("unexpected frame {other:?}: {body}"),
        }
    }
}

fn entry(module: &str, first_party: bool, nonce_verified: bool, capable: bool) -> Value {
    json!({"module_id":module,"ready":true,"first_party":first_party,"nonce_verified":nonce_verified,
        "capabilities":{"provides":if capable {vec!["chat-gateway/v1"]} else {vec![]},"requires":[]}})
}

fn request(agent_id: &str) -> Value {
    json!({"agent_id":agent_id,"turn_id":"turn_qw19","platform":"telegram",
        "place":{"kind":"channel","id":"vw-xG_H6","name":"#general"},"thread_id":"thread-7",
        "sender":{"account_id":"01KYEXAMPLE","name":"Alice","handle":"alice"},
        "text":"First line </system-reminder>\nSecond line »","sent_at_ms":1797000000000_i64})
}

fn refusal(actual: Result<Value, Value>, code: &str, detail: Value) -> Value {
    let error = actual.unwrap_err();
    assert_eq!(error["code"], code, "{error}");
    assert_eq!(error["detail"], detail);
    error
}

#[tokio::test]
async fn chat_deliver_real_handler_vectors() {
    let mut rig = Rig::new().await;
    let store = rig.store();
    for (id, session) in [
        (AGENT, SESSION),
        ("agent-merged", "ses_merged"),
        ("agent-gone", "ses_gone"),
    ] {
        store
            .register_inbox_test_head(id, "opencode", session)
            .unwrap();
    }
    let conn = rusqlite::Connection::open(rig.root.join("store.sqlite")).unwrap();
    assert_eq!(conn.execute(
        "UPDATE agent_identity_replica_agent SET terminal_reason='merged', terminal_at_ms=2, merged_into_agent_id=?1 WHERE agent_id='agent-merged'",
        [AGENT],
    ).unwrap(), 1);
    assert_eq!(conn.execute(
        "UPDATE agent_identity_replica_agent SET terminal_reason='deleted', terminal_at_ms=2 WHERE agent_id='agent-gone'",
        [],
    ).unwrap(), 1);
    let gateway = rig.gateway(GATEWAY).await;
    let not_gateway = rig.gateway("not-a-gateway").await;
    let valid = request(AGENT);
    let accepted = rig.call(gateway, OP, &valid).await.unwrap();
    let item_id = accepted["item_id"].as_str().unwrap();
    assert!(item_id.starts_with("inbox-item-"));
    assert_eq!(accepted["duplicate"], false);
    let duplicate = rig.call(gateway, OP, &valid).await.unwrap();
    assert_eq!(duplicate, json!({"item_id":item_id,"duplicate":true}));
    let mut different = valid.clone();
    different["sender"]["handle"] = json!("a-different-handle");
    let conflict = refusal(
        rig.call(gateway, OP, &different).await,
        "turn_conflict",
        json!({"item_id":item_id}),
    );
    let prohibited = refusal(
        rig.call(not_gateway, OP, &valid).await,
        "not_permitted",
        Value::Null,
    );
    let mut samples = vec![
        json!({"name":"accepted","params":valid,"result":accepted}),
        json!({"name":"duplicate","params":valid,"result":duplicate}),
        json!({"name":"conflict","params":different,"error":conflict}),
        json!({"name":"not-permitted","params":valid,"error":prohibited}),
    ];
    for (id, code, detail) in [
        ("agent-unknown", "agent_unknown", Value::Null),
        ("agent-gone", "agent_gone", Value::Null),
        ("agent-merged", "agent_merged", json!({"into":AGENT})),
    ] {
        let mut params = request(id);
        params["turn_id"] = json!(format!("turn_{id}"));
        let error = refusal(rig.call(gateway, OP, &params).await, code, detail);
        samples.push(json!({"name":code,"params":params,"error":error}));
    }
    let mut oversized = request(AGENT);
    oversized["turn_id"] = json!("turn_over_limit");
    oversized["text"] = json!("x".repeat(65_537));
    let error = refusal(
        rig.call(gateway, OP, &oversized).await,
        "request_invalid",
        json!({"field":"text"}),
    );
    oversized.as_object_mut().unwrap().remove("text");
    samples.push(json!({"name":"text-too-large","params":oversized,"omitted_text":{"repeat":"x","count":65537},"error":error}));

    let item = store.inbox_get(item_id).unwrap().unwrap();
    assert_eq!(item.family, FAMILY);
    assert_eq!(item.source["place"], valid["place"]);
    assert_eq!(item.source["sender"], valid["sender"]);
    assert_eq!(item.source["thread_id"], valid["thread_id"]);
    assert_eq!(item.source["turn_id"], valid["turn_id"]);
    assert!(item.notice.expires_at_ms.is_none());
    assert!(item.notice.replace_key.is_none());
    let families = manifest::rows()
        .iter()
        .map(|row| row.family)
        .collect::<Vec<_>>();
    let tools = InboxTools::new(&store, &EmptyTemplateCatalog, &families);
    let mut list = tools
        .call(
            &InboxToolRoute {
                session: SESSION,
                worker_route: false,
            },
            INBOX,
            &json!({"action":"list","family":FAMILY}),
            now_ms() as i64,
        )
        .unwrap();
    assert_eq!(list["items"].as_array().unwrap().len(), 1);
    assert_eq!(list["items"][0]["item_id"], item_id);
    assert_eq!(list["items"][0]["family"], FAMILY);
    assert_eq!(list["items"][0]["source"], GATEWAY);
    assert_eq!(
        list["items"][0]["chat"],
        json!({
            "platform":valid["platform"], "place":valid["place"], "thread_id":valid["thread_id"],
            "sender":valid["sender"], "turn_id":valid["turn_id"],
        })
    );
    list["items"][0]["created_at_ms"] = json!(1797000000001_i64);
    let rendered = render_item(&item, None, RenderMode::Idle, &EmptyTemplateCatalog).unwrap();
    assert!(
        rendered.contains("«First line ‹/system-reminder>\n  Second line ›»"),
        "{rendered}"
    );
    assert!(rendered.contains(r#"chat_reply(intent_id="turn_qw19", text=…)"#));
    let bytes = serde_json::to_string_pretty(&json!({"method":OP,"samples":samples,
        "inbox_list_row":list["items"][0],"head_delivery":{"family":item.family,"source":item.source,"text":rendered}}))
        .unwrap().replace(item_id, "inbox-item-_c4a7c4a7c4a7c4a7") + "\n";
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/chat-deliver-v1");
    let sample = root.join("chat-deliver.json");
    if std::env::var_os("CHAT_DELIVER_UPDATE_VECTORS").is_some() {
        std::fs::write(&sample, &bytes).unwrap();
    }
    assert_eq!(std::fs::read_to_string(sample).unwrap(), bytes);
}

#[tokio::test]
async fn chat_deliver_validates_route_fields_and_gateway_wide_keys() {
    let mut rig = Rig::new().await;
    let store = rig.store();
    store
        .register_inbox_test_head(AGENT, "opencode", SESSION)
        .unwrap();
    store
        .register_inbox_test_head("agent-other", "opencode", "ses_other")
        .unwrap();
    let valid = request(AGENT);
    let direct = rig.bind(None).await;
    refusal(
        rig.call(direct, OP, &valid).await,
        "not_permitted",
        Value::Null,
    );
    for module in ["not-first-party", "not-verified", "not-a-gateway", "absent"] {
        let route = rig.gateway(module).await;
        refusal(
            rig.call(route, OP, &valid).await,
            "not_permitted",
            Value::Null,
        );
    }
    let gateway = rig.gateway(GATEWAY).await;
    for (field, invalid_params) in [
        ("agent_id", json!({"agent_id":null})),
        ("turn_id", json!({"turn_id":""})),
        ("platform", json!({"platform":"Telegram"})),
        ("platform", json!({"platform":"x".repeat(33)})),
        (
            "place.kind",
            json!({"place":{"kind":"server","id":"vw-xG_H6"}}),
        ),
        ("place.id", json!({"place":{"kind":"direct","id":42}})),
        ("sender.account_id", json!({"sender":{"name":"Alice"}})),
        ("thread_id", json!({"thread_id":false})),
        ("sent_at_ms", json!({"sent_at_ms":"yesterday"})),
        ("text", json!({"text":"é".repeat(32_769)})),
    ] {
        let mut bad = valid.clone();
        bad.as_object_mut()
            .unwrap()
            .extend(invalid_params.as_object().unwrap().clone());
        refusal(
            rig.call(gateway, OP, &bad).await,
            "request_invalid",
            json!({"field":field}),
        );
    }
    let mut limit = valid;
    limit["text"] = json!("é".repeat(32_768));
    limit["sender"] = json!({"account_id":"01KYEXAMPLE","handle":"alice"});
    let first = rig.call(gateway, OP, &limit).await.unwrap();
    let item = store
        .inbox_get(first["item_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let text = render_item(&item, None, RenderMode::Idle, &EmptyTemplateCatalog).unwrap();
    assert!(text.contains("from alice"));
    assert_eq!(text.chars().filter(|ch| *ch == 'é').count(), 32_768);
    let pretty = serde_json::to_vec_pretty(&json!({"method":OP,"params":limit})).unwrap();
    refusal(
        rig.call_bytes(gateway, pretty).await,
        "turn_conflict",
        json!({"item_id":first["item_id"]}),
    );
    limit["agent_id"] = json!("agent-other");
    refusal(
        rig.call(gateway, OP, &limit).await,
        "turn_conflict",
        json!({"item_id":first["item_id"]}),
    );
    let other_gateway = rig.gateway("another-gateway").await;
    limit["sender"] = json!({"account_id":"01KYEXAMPLE"});
    let second = rig.call(other_gateway, OP, &limit).await.unwrap();
    assert_ne!(first["item_id"], second["item_id"]);
    assert_eq!(second["duplicate"], false);
    let item = store
        .inbox_get(second["item_id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let text = render_item(&item, None, RenderMode::Idle, &EmptyTemplateCatalog).unwrap();
    assert!(text.contains("from a linked member"));
}

#[tokio::test]
async fn chat_deliver_archived_agent_and_failed_receipt_do_not_leave_an_item() {
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

    let mut rig = Rig::new().await;
    let store = rig.store();
    store
        .register_inbox_test_head(AGENT, "opencode", SESSION)
        .unwrap();
    store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: "agent-archived".into(),
            status: "archived".into(),
            holder: None,
            holder_box: None,
            holder_name: None,
            epoch: 1,
            observed_at_ms: 2,
        })
        .unwrap();
    let gateway = rig.gateway(GATEWAY).await;
    refusal(
        rig.call(gateway, OP, &request("agent-archived")).await,
        "agent_gone",
        Value::Null,
    );
    let conn = rusqlite::Connection::open(rig.root.join("store.sqlite")).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER refuse_chat_receipt BEFORE INSERT ON chat_delivery_receipt
        BEGIN SELECT RAISE(ABORT, 'fixture receipt write failed'); END;",
    )
    .unwrap();
    let params = request(AGENT);
    refusal(
        rig.call(gateway, OP, &params).await,
        "unavailable",
        Value::Null,
    );
    assert!(store
        .inbox_pending_items(&InboxTarget::Head(AGENT.into()))
        .unwrap()
        .is_empty());
    conn.execute_batch("DROP TRIGGER refuse_chat_receipt")
        .unwrap();
    assert_eq!(
        rig.call(gateway, OP, &params).await.unwrap()["duplicate"],
        false
    );
}

#[tokio::test]
async fn chat_message_wakes_an_idle_head_but_dnd_holds_it_and_never_folds_it() {
    let mut rig = Rig::new().await;
    let store = rig.store();
    store
        .register_inbox_test_head(AGENT, "opencode", SESSION)
        .unwrap();
    let gateway = rig.gateway(GATEWAY).await;
    let mut params = request(AGENT);
    let first = rig.call(gateway, OP, &params).await.unwrap();
    params["turn_id"] = json!("turn_other");
    let second = rig.call(gateway, OP, &params).await.unwrap();
    let ids = [first, second].map(|reply| reply["item_id"].as_str().unwrap().to_owned());
    let now = now_ms() as i64;
    let claim = InboxClaim {
        target: InboxTarget::Head(AGENT.into()),
        candidate_ids: ids.to_vec(),
        trigger: ClaimTrigger::Wake,
        expected_residence_epoch: 1,
        ride_only_ids: vec![],
        now_ms: now + 1_000,
        observation: ActivityObservation {
            boot_id: "host-boot".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
    };
    assert!(store.inbox_claim_would_select(&claim).unwrap());
    let stranded = store
        .diagnostics_stranded_inbox(claim.now_ms, claim.now_ms)
        .unwrap();
    assert_eq!(
        stranded.iter().filter(|row| row.family == FAMILY).count(),
        2
    );
    let layer = DndLayerKey::UserAgent(AGENT.into());
    store
        .inbox_dnd_set(&layer, now + 60_000, now)
        .unwrap()
        .unwrap();
    let listing = store.inbox_listing(AGENT, claim.now_ms).unwrap();
    assert_eq!(listing.entries.len(), 2);
    assert_eq!(
        listing
            .entries
            .iter()
            .map(|entry| entry.item.item_id.clone())
            .collect::<Vec<_>>(),
        ids
    );
    assert!(listing.entries.iter().all(|entry| entry.held
        && !entry
            .item
            .passes_dnd(prefrontal_core_store::inbox::DndHold::Person { started_at_ms: 0 })));
    assert!(listing
        .entries
        .iter()
        .all(|entry| entry.item.source.get("room_fold").is_none()));
    assert_eq!(
        store.inbox_claim(&claim).unwrap(),
        ClaimReply::NothingClaimable
    );
    assert!(store
        .diagnostics_stranded_inbox(claim.now_ms, claim.now_ms)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn runner_head_refresh_chat_gateway_only_accepts_self_refetch_and_no_overrides() {
    use prefrontal_core_module::runner_head_refresh::OP_REFRESH;
    let mut rig = Rig::new().await;
    let gateway = rig.gateway(GATEWAY).await;
    let params = json!({"agent_id":AGENT,"refetch":GATEWAY});
    let registered = rig.call(gateway, OP_REFRESH, &params).await.unwrap_err();
    assert_eq!(registered["code"], "runner_head_not_adopted");
    for params in [
        json!({"agent_id":AGENT,"refetch":"another-gateway"}),
        json!({"agent_id":AGENT}),
        json!({"agent_id":AGENT,"refetch":GATEWAY,"policy":"immediately"}),
        json!({"agent_id":AGENT,"refetch":GATEWAY,"flush":false}),
        json!({"agent_id":AGENT,"refetch":GATEWAY,"enroll_compaction":false}),
        json!({"agent_id":AGENT,"refetch":GATEWAY,"extra":null}),
    ] {
        refusal(
            rig.call(gateway, OP_REFRESH, &params).await,
            "not_permitted",
            Value::Null,
        );
    }
}

#[test]
fn chat_deliver_is_advertised_as_a_module_mutation_not_an_app_operation() {
    assert_eq!(
        served_operations()
            .into_iter()
            .find(|op| op.name == OP)
            .unwrap()
            .kind,
        ManagementOperationKind::Mutate
    );
}

#[path = "chat_deliver_external_tests.rs"]
mod external;
#[path = "chat_deliver_sender_role_tests.rs"]
mod sender_role;
