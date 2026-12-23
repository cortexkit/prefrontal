use super::*;
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::{BusResult, ContentDigest, Message, StreamCursor, StreamDelivery};
use prefrontal_base::bus::{event_cursor::core_event_filter, event_readers};

const AGENT: &str = "agent_0123456789abcdef";
const MAPPED: &str = "example--flow-watch";

macro_rules! vector {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../../../test-vectors/flow-copy-changed-v1/",
            $name,
            ".json"
        ))
    };
}

struct Cursor<'a> {
    body: &'a [u8],
    acked: bool,
}

#[async_trait::async_trait]
impl StreamCursor for Cursor<'_> {
    async fn next(&mut self) -> BusResult<Option<StreamDelivery>> {
        unreachable!("consume receives an already pulled delivery")
    }

    async fn ack(&mut self) -> BusResult<()> {
        self.acked = true;
        Ok(())
    }

    async fn nak(&mut self, _: Duration) -> BusResult<()> {
        panic!("the recorded delivery should not need retry")
    }

    async fn term(&mut self, reason: Option<&str>) -> BusResult<()> {
        panic!("the recorded delivery was rejected: {reason:?}")
    }

    async fn in_progress(&mut self) -> BusResult<()> {
        unreachable!("the reader settles within the delivery bound")
    }
}

impl event_readers::EventCursor for Cursor<'_> {
    fn payload(&self) -> Option<&[u8]> {
        Some(self.body)
    }
}

async fn event(runtime: &Arc<ManagerRuntime>, body: &[u8]) {
    let account = AccountNames::derive("reader_test").unwrap();
    let subject = account
        .event_subject("basal", "flow_copy_changed", 1)
        .unwrap();
    let filter = core_event_filter(&account).unwrap();
    assert!(filter.accepts(&subject));
    assert!(!filter.accepts(&format!("{subject}.prefrontal")));
    let digest = ContentDigest::of_bytes(body);
    let mut cursor = Cursor { body, acked: false };
    let readers = event_readers::Readers {
        handler: runtime.clone(),
        cadence: Arc::default(),
    };
    let delivery = StreamDelivery {
        message: Message {
            subject,
            id: "recorded-copy-event".into(),
            digest,
            headers: [("Ck-Content-Digest".into(), digest.to_string())]
                .into_iter()
                .collect(),
        },
        stream_seq: 10,
        delivery_count: 1,
    };
    event_readers::consume(&mut cursor, &delivery, &account, &readers)
        .await
        .expect("copy event is routed")
        .unwrap();
    assert!(cursor.acked);
}

fn seed_recorded_agent(runtime: &ManagerRuntime) {
    runtime
        .store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms)
             VALUES (?1,'Head','fixture','head','project-configured',1,1)",
                [AGENT],
            )?;
            c.execute(
                "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms)
             VALUES (?1,'held_here',1,1)",
                [AGENT],
            )?;
            Ok(())
        })
        .unwrap();
}

async fn exchange(
    runtime: &ManagerRuntime,
    basal: &Arc<Basal>,
    client: &BasalCoreClient,
    bytes: &[u8],
) {
    let sample: Value = serde_json::from_slice(bytes).unwrap();
    let request = &sample["request"];
    let generation = request["params"]["generation"].as_i64().unwrap();
    let ensure = request["method"] == "flow.instance.ensure";
    let list = [ListedFlow {
        package: PACKAGE.into(),
        need: prefrontal_core_store::catalog_flow::Need::Recommended,
    }];
    // Queue the recorded command generation, then exercise the actual claim,
    // RPC request construction, typed reply decoder and settlement.
    runtime
        .store
        .with_board_write_for_test(|c| {
            c.execute(
        "INSERT INTO agent_catalog_flow_desired(agent_id,package,desired,generation,answered)
         VALUES (?1,?2,?3,?4,0) ON CONFLICT(agent_id,package)
         DO UPDATE SET desired=excluded.desired,generation=excluded.generation,answered=0",
        (AGENT, PACKAGE, if ensure { "on" } else { "off" }, generation),
    )
        })
        .unwrap();
    let send = runtime
        .store
        .claim_catalog_flow(
            &FlowSelection {
                agent: AGENT,
                inputs: &runtime.store.catalog_plan_inputs(AGENT).unwrap(),
                projection: runtime.store.catalog_projection_version().1,
                listed: Some(if ensure { &list } else { &[] }),
                fallback_persona: "alfonso",
            },
            &BTreeMap::new(),
        )
        .unwrap()
        .expect("recorded command is ready");
    basal.reply(Reply::Result(sample["response"]["result"].clone()));
    let answer = ManagerRuntime::send_catalog_flow(client, &send)
        .await
        .unwrap();
    assert_eq!(basal.calls.lock().unwrap().pop().as_ref(), Some(request));
    assert!(runtime
        .store
        .settle_catalog_flow(&send, answer, 10)
        .unwrap());
}

fn assert_state(runtime: &ManagerRuntime, seq: i64, state: &str) {
    let actual: (i64, String) = runtime
        .store
        .with_board_write_for_test(|c| {
            c.query_row(
                "SELECT seq,state FROM agent_catalog_flow_copy WHERE agent_id=?1 AND package=?2",
                (AGENT, MAPPED),
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(actual, (seq, state.into()));
}

#[tokio::test]
async fn catalog_flow_copy_replays_recorded_events_and_replies_across_restart() {
    let root = ScratchDir::new("catalog-copy-vectors");
    let runtime = Arc::new(open(&root));
    seed_recorded_agent(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));

    event(&runtime, vector!("01-pending-event")).await;
    assert_state(&runtime, 1, "pending");
    let statuses = runtime.store.catalog_flow_status(AGENT).unwrap();
    let pending = statuses.get(PACKAGE).unwrap();
    assert_eq!(pending.state.as_deref(), Some("pending"));
    exchange(&runtime, &basal, &client, vector!("01-pending-ensure")).await;
    exchange(&runtime, &basal, &client, vector!("02-declined-ensure")).await;
    assert_state(&runtime, 2, "declined");
    event(&runtime, vector!("02-declined-event")).await;

    exchange(&runtime, &basal, &client, vector!("03-retry-ensure")).await;
    assert_state(&runtime, 3, "pending");
    event(&runtime, vector!("03-retry-event")).await;
    event(&runtime, vector!("04-ensured-event")).await;
    exchange(&runtime, &basal, &client, vector!("04-ensured-ensure")).await;
    exchange(&runtime, &basal, &client, vector!("03-retry-ensure")).await;
    event(&runtime, vector!("01-pending-event")).await;
    assert_state(&runtime, 4, "ensured");
    assert_eq!(
        runtime
            .store
            .catalog_flow_status(AGENT)
            .unwrap()
            .get(PACKAGE)
            .unwrap()
            .state
            .as_deref(),
        Some("ensured"),
    );

    exchange(&runtime, &basal, &client, vector!("05-turned-off-remove")).await;
    event(&runtime, vector!("05-turned-off-event")).await;
    assert_state(&runtime, 5, "not_installed");
    let statuses = runtime.store.catalog_flow_status(AGENT).unwrap();
    assert!(
        statuses.get(PACKAGE).unwrap().state.is_none(),
        "off is not a failed ensure"
    );
    drop(runtime);

    let runtime = Arc::new(open(&root));
    apply_read(&runtime);
    event(&runtime, vector!("04-ensured-event")).await;
    assert_state(&runtime, 5, "not_installed");
    exchange(
        &runtime,
        &basal,
        &client,
        vector!("06-after-restart-ensure"),
    )
    .await;
    assert_state(&runtime, 6, "pending");
    event(&runtime, vector!("06-after-restart-event")).await;
    event(&runtime, vector!("07-detached-event")).await;
    assert_state(&runtime, 7, "not_installed");
    exchange(&runtime, &basal, &client, vector!("07-detached-ensure")).await;
    assert_state(&runtime, 7, "not_installed");

    let mut legacy: Value = serde_json::from_slice(vector!("04-ensured-ensure")).unwrap();
    legacy["request"]["params"]["generation"] = json!(8);
    legacy["response"]["result"]["generation"] = json!(8);
    legacy["response"]["result"]
        .as_object_mut()
        .unwrap()
        .remove("seq");
    exchange(
        &runtime,
        &basal,
        &client,
        &serde_json::to_vec(&legacy).unwrap(),
    )
    .await;
    event(&runtime, vector!("06-after-restart-event")).await;
    assert_state(&runtime, 7, "ensured");

    let mut sequenced_remove: Value =
        serde_json::from_slice(vector!("05-turned-off-remove")).unwrap();
    sequenced_remove["request"]["params"]["generation"] = json!(9);
    sequenced_remove["response"]["result"]["generation"] = json!(9);
    sequenced_remove["response"]["result"]["seq"] = json!(8);
    exchange(
        &runtime,
        &basal,
        &client,
        &serde_json::to_vec(&sequenced_remove).unwrap(),
    )
    .await;
    assert_state(&runtime, 8, "not_installed");
}

macro_rules! catalog_flows_vector {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../../../test-vectors/catalog-flows-v1/",
            $name,
            ".json"
        ))
    };
}

fn catalog_event_body(bytes: &[u8]) -> Vec<u8> {
    let sample: Value = serde_json::from_slice(bytes).unwrap();
    serde_jcs::to_vec(&sample["body"]).unwrap()
}

async fn catalog_event(runtime: &Arc<ManagerRuntime>, bytes: &[u8]) {
    let body = catalog_event_body(bytes);
    event(runtime, &body).await;
}

#[tokio::test]
async fn catalog_flow_copy_catalog_install_ensured_has_no_card() {
    let root = ScratchDir::new("catalog-install-ensured");
    let runtime = Arc::new(open(&root));
    seed_recorded_agent(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));

    exchange(
        &runtime,
        &basal,
        &client,
        catalog_flows_vector!("ensure-catalog-install"),
    )
    .await;
    let status = runtime.store.catalog_flow_status(AGENT).unwrap();
    let flow = status.get(PACKAGE).unwrap();
    assert_eq!(flow.state.as_deref(), Some("ensured"));
    assert_eq!(flow.card_id, None);
    assert_eq!(flow.error, None);
    assert!(!flow.ensure_absent);
    assert_state(&runtime, 1, "ensured");

    catalog_event(
        &runtime,
        catalog_flows_vector!("flow-copy-changed-catalog-install"),
    )
    .await;
    assert_state(&runtime, 1, "ensured");
    let status = runtime.store.catalog_flow_status(AGENT).unwrap();
    let flow = status.get(PACKAGE).unwrap();
    assert_eq!(flow.state.as_deref(), Some("ensured"));
    assert_eq!(flow.card_id, None);
    assert_eq!(flow.error, None);
}

#[tokio::test]
async fn catalog_flow_copy_catalog_install_replaces_pending_card() {
    let root = ScratchDir::new("catalog-install-replaced-pending");
    let runtime = Arc::new(open(&root));
    seed_recorded_agent(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));

    let pending: Value =
        serde_json::from_slice(catalog_flows_vector!("ensure-out-of-bound-pending")).unwrap();
    let pending_card = pending["response"]["result"]["card_id"].as_str().unwrap();
    exchange(
        &runtime,
        &basal,
        &client,
        catalog_flows_vector!("ensure-out-of-bound-pending"),
    )
    .await;
    let status = runtime.store.catalog_flow_status(AGENT).unwrap();
    let flow = status.get(PACKAGE).unwrap();
    assert_eq!(flow.state.as_deref(), Some("pending"));
    assert_eq!(flow.card_id.as_deref(), Some(pending_card));
    assert_state(&runtime, 1, "pending");

    exchange(
        &runtime,
        &basal,
        &client,
        catalog_flows_vector!("ensure-catalog-install-replaced-pending"),
    )
    .await;
    let status = runtime.store.catalog_flow_status(AGENT).unwrap();
    let flow = status.get(PACKAGE).unwrap();
    assert_eq!(flow.state.as_deref(), Some("ensured"));
    assert_eq!(flow.card_id, None);
    assert_eq!(flow.error, None);
    assert_state(&runtime, 3, "ensured");

    catalog_event(
        &runtime,
        catalog_flows_vector!("flow-copy-changed-catalog-install-replaced-pending"),
    )
    .await;
    assert_state(&runtime, 3, "ensured");
    let status = runtime.store.catalog_flow_status(AGENT).unwrap();
    let flow = status.get(PACKAGE).unwrap();
    assert_eq!(flow.state.as_deref(), Some("ensured"));
    assert_eq!(flow.card_id, None);
}

#[tokio::test]
async fn catalog_flow_copy_out_of_bound_pending_still_records_card() {
    let root = ScratchDir::new("catalog-install-out-of-bound");
    let runtime = Arc::new(open(&root));
    seed_recorded_agent(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));

    let sample: Value =
        serde_json::from_slice(catalog_flows_vector!("ensure-out-of-bound-pending")).unwrap();
    let expected_card = sample["response"]["result"]["card_id"]
        .as_str()
        .unwrap()
        .to_owned();
    exchange(
        &runtime,
        &basal,
        &client,
        catalog_flows_vector!("ensure-out-of-bound-pending"),
    )
    .await;
    let status = runtime.store.catalog_flow_status(AGENT).unwrap();
    let flow = status.get(PACKAGE).unwrap();
    assert_eq!(flow.state.as_deref(), Some("pending"));
    assert_eq!(flow.card_id.as_deref(), Some(expected_card.as_str()));
    assert_state(&runtime, 1, "pending");
}

#[tokio::test]
async fn catalog_flow_copy_unknown_approval_kind_still_ensures() {
    let root = ScratchDir::new("catalog-install-future-approval");
    let runtime = Arc::new(open(&root));
    seed_recorded_agent(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));

    let mut sample: Value =
        serde_json::from_slice(catalog_flows_vector!("ensure-catalog-install")).unwrap();
    sample["response"]["result"]["approval"]["kind"] = json!("catalog_install_v99");
    exchange(
        &runtime,
        &basal,
        &client,
        &serde_json::to_vec(&sample).unwrap(),
    )
    .await;
    let status = runtime.store.catalog_flow_status(AGENT).unwrap();
    let flow = status.get(PACKAGE).unwrap();
    assert_eq!(flow.state.as_deref(), Some("ensured"));
    assert_eq!(flow.card_id, None);
    assert_eq!(flow.error, None);
    assert_state(&runtime, 1, "ensured");
}

const DEFAULTS_ENSURE: &[u8] = include_bytes!(
    "../../../../../../test-vectors/basal-reader-checks/catalog-flows-template-defaults/ensure-template-defaults.json"
);
const DEFAULTS_EVENT: &[u8] = include_bytes!(
    "../../../../../../test-vectors/basal-reader-checks/catalog-flows-template-defaults/flow-copy-changed-template-defaults.json"
);
const DEFAULTS_SUMS: &[u8] = include_bytes!(
    "../../../../../../test-vectors/basal-reader-checks/catalog-flows-template-defaults/SHA256SUMS"
);

#[test]
fn catalog_flow_template_defaults_vectors_match_producer_sha256sums() {
    use sha2::{Digest, Sha256};
    let expected = [
        ("ensure-template-defaults.json", DEFAULTS_ENSURE),
        ("flow-copy-changed-template-defaults.json", DEFAULTS_EVENT),
    ]
    .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
    .concat();
    assert_eq!(expected.as_bytes(), DEFAULTS_SUMS);
    assert_eq!(
        format!("{:x}", Sha256::digest(DEFAULTS_ENSURE)),
        "fd72d3144f8ad9aed1f443081267fcbe5ddd914ede84b2f8a6762470403cc7e6"
    );
    assert_eq!(
        format!("{:x}", Sha256::digest(DEFAULTS_EVENT)),
        "c175392bb651bef8c9ed923dd01f76b0d600566af4abe6610b096c55ae2d38cc"
    );
}

#[tokio::test]
async fn catalog_flow_template_defaults_reply_and_event_are_read() {
    let root = ScratchDir::new("catalog-template-defaults");
    let runtime = Arc::new(open(&root));
    seed_recorded_agent(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));

    let listed = [ListedFlow {
        package: PACKAGE.into(),
        need: prefrontal_core_store::catalog_flow::Need::Recommended,
    }];
    let send = runtime
        .store
        .claim_catalog_flow(
            &FlowSelection {
                agent: AGENT,
                inputs: &runtime.store.catalog_plan_inputs(AGENT).unwrap(),
                projection: runtime.store.catalog_projection_version().1,
                listed: Some(&listed),
                fallback_persona: "alfonso",
            },
            &BTreeMap::new(),
        )
        .unwrap()
        .expect("recommended catalog flow should be ensured");
    assert!(send.ensure);
    assert_eq!(send.generation, 1);

    catalog_event(&runtime, DEFAULTS_EVENT).await;
    assert_state(&runtime, 1, "ensured");
    exchange(&runtime, &basal, &client, DEFAULTS_ENSURE).await;
    assert_state(&runtime, 1, "ensured");
    let statuses = runtime.store.catalog_flow_status(AGENT).unwrap();
    let flow = statuses.get(PACKAGE).unwrap();
    assert_eq!(flow.state.as_deref(), Some("ensured"));
    assert_eq!(flow.card_id, None);
    assert_eq!(flow.error, None);

    let lists = crate::agent_configuration::PersonaLists {
        catalog_flows: vec![ListedFlow {
            package: PACKAGE.into(),
            need: prefrontal_core_store::catalog_flow::Need::Recommended,
        }],
        ..Default::default()
    };
    let mut inventory = crate::agent_configuration::model::Inventory {
        catalog_flow_status: statuses,
        ..Default::default()
    };
    let agent = runtime.store.get_agent_row(AGENT).unwrap().unwrap();
    inventory
        .read_persona_flow_inventory(&runtime.store, Some(&agent), &lists, false)
        .unwrap();
    let row = &inventory.read(&lists, &[])["flows"][0];
    assert_eq!(row["package"], PACKAGE);
    assert_eq!(row["checked"], true);
    assert_eq!(row["state"], "served");
    assert_eq!(
        row["flow_ids"],
        json!(["example--flow-watch_fa0c99df808d3088"])
    );
}
