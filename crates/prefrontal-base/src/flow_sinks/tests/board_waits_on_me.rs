use super::*;
use crate::flow_approvals::{
    fixture::{ready_cache, revoked_event},
    RevokedInstalls,
};
use crate::projects_consumer::DisabledProjectsConsumer;
use prefrontal_core::rooms::types::{BoardUpdateInput, RoomIdentity};
use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};

const METHOD: &str = "board.waits_on_me";
const NOW: u64 = 500;

struct Fixture {
    _dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    holder: Arc<StatusLineHolder>,
}

impl Fixture {
    fn new() -> Self {
        let (dir, store, _conn, holder) = board_fixture();
        Self {
            _dir: dir,
            store: Arc::new(store),
            holder: Arc::new(holder),
        }
    }

    fn update(&self, ops: Vec<Value>, now: i64) {
        self.update_board("ses_other", ops, now);
    }

    fn update_board(&self, session: &str, ops: Vec<Value>, now: i64) {
        let reply = self
            .store
            .board_owner_update(
                &RoomIdentity::new("opencode", session),
                &BoardUpdateInput {
                    ops,
                    now: Some(now),
                },
            )
            .unwrap();
        assert_eq!(reply.refused_count, 0, "{reply:?}");
    }

    fn item_wait(&self) -> String {
        let target = prefrontal_core_store::lane_item_id("Ship the release");
        self.store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE board_item SET id=?1 WHERE agent='ag_test' AND text='Ship the release'",
                    [&target],
                )
            })
            .unwrap();
        let reference = format!("item:ag_test/{target}");
        self.update(vec![lane("Rollout", json!([
            {"text":"Deploy the release","state":"blocked","wait":{"ref":reference},"eta_ms":9000},
            {"text":"Already finished","state":"done"},
            {"text":"Private unrelated work","state":"active"},
            {"text":"Waiting on someone else","state":"blocked","wait":{"ref":"peer:ag_other"}}
        ]))], 100);
        // Pin the lane ID for the wire samples. A stale wait on a done item must not leak.
        self.pin_lane("Rollout", "ln_0000000000000001");
        self.store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE board_item SET wait_ref=?1,wait_on=?1,wait_since=100
              WHERE agent='ag_other' AND text='Already finished'",
                    [&reference],
                )
            })
            .unwrap();
        reference
    }

    fn peer_wait(&self) {
        self.update(
            vec![lane(
                "Review",
                json!([
                    {"text":"Get a review","state":"blocked","wait":{"ref":"peer:ag_test"}},
                    {"text":"Confirm the handoff","state":"blocked","wait":{"ref":"peer:ag_test"}}
                ]),
            )],
            200,
        );
        // Modern board writers canonicalize peer names to IDs; older rows can still carry names.
        self.pin_lane("Review", "ln_0000000000000002");
        self.store.with_board_write_for_test(|conn| conn.execute(
            "UPDATE board_item SET wait_ref='peer:test' WHERE agent='ag_other' AND text='Get a review'", [],
        )).unwrap();
    }

    fn pin_lane(&self, title: &str, lane: &str) {
        self.pin_board_lane("ag_other", title, lane);
    }

    fn pin_board_lane(&self, agent: &str, title: &str, lane: &str) {
        self.store.with_board_write_for_test(|conn| {
            conn.pragma_update(None, "defer_foreign_keys", true)?;
            conn.execute("UPDATE board_item SET lane_id=?2 WHERE agent=?3 AND lane_id=(SELECT id FROM board_lane WHERE agent=?3 AND title=?1)", (title,lane,agent))?;
            conn.execute("UPDATE board_lane SET id=?2 WHERE agent=?3 AND title=?1", (title,lane,agent))?;
            let mut stmt = conn.prepare("SELECT text FROM board_item WHERE agent=?2 AND lane_id=?1")?;
            for text in stmt.query_map([lane,agent], |row| row.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()? {
                let id = prefrontal_core_store::lane_item_id(&text);
                conn.execute("UPDATE board_item SET id=?2 WHERE agent=?4 AND lane_id=?1 AND text=?3", (lane,id,text,agent))?;
            }
            Ok(())
        }).unwrap();
    }

    async fn dispatch(
        &self,
        principal: Option<&str>,
        request: Value,
        cache: Option<Arc<RevokedInstalls>>,
        scope: Option<&ScopeStamp>,
    ) -> Result<Value, SinkError> {
        dispatch_live_with_revocations(
            &self.store,
            &self.holder,
            &DisabledProjectsConsumer,
            principal,
            METHOD,
            request,
            NOW,
            cache,
            scope,
        )
        .await
    }
}

fn lane(title: &str, items: Value) -> Value {
    json!({"op":"lane","lane":{"title":title,"status":"Working","items":items}})
}

fn stamp(flow: &str, install: Option<&str>, agent: Option<&str>) -> ScopeStamp {
    ScopeStamp::new(
        subc_protocol::Principal::Reserved {
            module_id: "basal".into(),
        },
        "0123456789abcdef0123456789abcdef",
        1,
        ScopeKind::Head,
    )
    .with_attributes(
        ScopeAttributes::new()
            .with_flow_id(Some(flow.into()))
            .with_flow_version(Some(1))
            .with_flow_install_id(install.map(str::to_owned))
            .with_flow_code_hash(Some("0".repeat(64)))
            .with_agent_id(agent.map(str::to_owned)),
    )
    .with_owner_authorized(true)
}

fn request(flow: &str, agent: Option<&str>) -> Value {
    let mut params = json!({"stamp":{"flow_id":flow,"flow_version":1,"flow_install_id":"daily-install","code_hash":"0".repeat(64)}});
    if let Some(agent) = agent {
        params["stamp"]["agent_id"] = json!(agent);
    }
    params
}

#[tokio::test]
async fn board_waits_on_me_admission_uses_daemon_stamp_and_revocations() {
    let fixture = Fixture::new();
    let (cache, _delivery) = ready_cache().await;
    let stamp = stamp("agent-flow", Some("daily-install"), Some("ag_test"));
    let params = request("agent-flow", Some("ag_test"));
    let call = |principal, params, cache, scope| fixture.dispatch(principal, params, cache, scope);
    let basal = Some("reserved:basal");
    for (principal, cache, scope, code) in [
        (
            Some("reserved:not-basal"),
            Some(cache.clone()),
            Some(&stamp),
            "sink_principal_refused",
        ),
        (
            None,
            Some(cache.clone()),
            Some(&stamp),
            "sink_principal_refused",
        ),
        (basal, None, Some(&stamp), "sink_flow_stamp_required"),
        (basal, Some(cache.clone()), None, "sink_flow_stamp_required"),
    ] {
        assert_eq!(
            call(principal, params.clone(), cache, scope)
                .await
                .unwrap_err()
                .code,
            code
        );
    }
    let mut malformed_stamp = stamp.clone();
    malformed_stamp.attributes.flow_id = None;
    assert_eq!(
        call(
            basal,
            params.clone(),
            Some(cache.clone()),
            Some(&malformed_stamp)
        )
        .await
        .unwrap_err()
        .code,
        "sink_flow_stamp_required"
    );
    let mut missing_install = stamp.clone();
    missing_install.attributes.flow_install_id = None;
    assert_eq!(
        call(
            basal,
            params.clone(),
            Some(cache.clone()),
            Some(&missing_install)
        )
        .await
        .unwrap_err()
        .code,
        "sink_install_id_required"
    );
    for (field, value) in [
        ("agent_id", json!("ag_other")),
        ("flow_id", json!("foreign-flow")),
        ("flow_version", json!(2)),
        ("flow_install_id", json!("foreign-install")),
        ("code_hash", json!("1".repeat(64))),
    ] {
        let mut spoofed = params.clone();
        spoofed["stamp"][field] = value;
        assert_eq!(
            call(basal, spoofed, Some(cache.clone()), Some(&stamp))
                .await
                .unwrap_err()
                .code,
            "sink_flow_stamp_mismatch",
            "{field}"
        );
    }
    let mut wrong = params.clone();
    wrong["stamp"]["agent_id"] = json!(5);
    assert_eq!(
        call(basal, wrong, Some(cache.clone()), Some(&stamp))
            .await
            .unwrap_err()
            .code,
        "sink_identity_invalid"
    );
    for field in ["agent_id", "agent", "agents", "audience"] {
        let mut wrong = params.clone();
        wrong[field] = json!("ag_other");
        assert_eq!(
            call(basal, wrong, Some(cache.clone()), Some(&stamp))
                .await
                .unwrap_err()
                .code,
            "sink_item_invalid",
            "{field}"
        );
    }
    let unloaded = Arc::new(RevokedInstalls::default());
    let error = call(basal, params.clone(), Some(unloaded), Some(&stamp))
        .await
        .unwrap_err();
    assert_eq!(error.code, "sink_store_failed");
    assert_eq!(
        error.detail.unwrap()["reason"],
        "sink_revocations_unavailable"
    );
    cache.apply(&revoked_event().await);
    assert_eq!(
        call(basal, params, Some(cache), Some(&stamp))
            .await
            .unwrap_err()
            .code,
        "sink_install_revoked"
    );
}

#[tokio::test]
async fn board_waits_on_me_projects_open_waits_and_captures_live_vectors() {
    use sha2::{Digest, Sha256};

    let fixture = Fixture::new();
    let (cache, _delivery) = ready_cache().await;
    let scope = stamp("agent-flow", Some("daily-install"), Some("ag_test"));
    let read = |params: Value| {
        fixture.dispatch(
            Some("reserved:basal"),
            params,
            Some(cache.clone()),
            Some(&scope),
        )
    };
    let params = request("agent-flow", Some("ag_test"));
    let empty = read(params.clone()).await.unwrap();
    assert_eq!(empty, json!({"items":[],"next_cursor":null,"page_cap":16}));

    let reference = fixture.item_wait();
    fixture.update(
        vec![lane(
            "Retired",
            json!([{"text":"Retired private wait","state":"blocked","wait":{"ref":reference}}]),
        )],
        110,
    );
    fixture.update(vec![json!({"op":"retire_lane","title":"Retired"})], 120);
    let item_reply = read(params.clone()).await.unwrap();
    let expected_item =
        |title: &str, text: &str, wait_ref: &str, eta_ms: Option<i64>, waited_ms: i64| {
            json!({
                "agent_id":"ag_other", "name":"OTHER", "lane_title":title,
                "item_id":prefrontal_core_store::lane_item_id(text), "text":text,
                "wait_ref":wait_ref, "eta_ms":eta_ms, "waited_ms":waited_ms
            })
        };
    let mut item = expected_item(
        "Rollout",
        "Deploy the release",
        &reference,
        Some(100 + 6 * 60 * 60 * 1000),
        400,
    );
    item["eta_source"] = json!("wait_item_no_eta");
    item["lane_id"] = json!("ln_0000000000000001");
    assert_eq!(
        item_reply,
        json!({"items":[item],"next_cursor":null,"page_cap":16})
    );

    fixture.peer_wait();
    let peer_reply = read(params.clone()).await.unwrap();
    let mut peers = vec![
        expected_item("Review", "Get a review", "peer:test", Some(21_600_200), 300),
        expected_item(
            "Review",
            "Confirm the handoff",
            "peer:ag_test",
            Some(21_600_200),
            300,
        ),
    ];
    peers.sort_by(|a, b| a["item_id"].as_str().cmp(&b["item_id"].as_str()));
    assert_eq!(
        peer_reply,
        json!({"items":[item,peers[0],peers[1]],"next_cursor":null,"page_cap":16})
    );

    let mut first_request = params.clone();
    first_request["limit"] = json!(1);
    let first = read(first_request.clone()).await.unwrap();
    assert_eq!(first["items"], json!([item]));
    assert!(first["next_cursor"].is_string());
    let mut second_request = params.clone();
    second_request["limit"] = json!(2);
    second_request["cursor"] = first["next_cursor"].clone();
    let second = read(second_request.clone()).await.unwrap();
    assert_eq!(
        second,
        json!({"items":peers,"next_cursor":null,"page_cap":16})
    );
    assert!(serde_json::to_vec(&first).unwrap().len() < 256 * 1024);
    assert!(serde_json::to_vec(&second).unwrap().len() < 256 * 1024);

    for (field, value) in [
        ("limit", json!(0)),
        ("limit", json!(17)),
        ("cursor", json!("")),
        ("cursor", json!("bad cursor")),
        ("cursor", json!("x".repeat(257))),
        ("cursor", json!("\n")),
    ] {
        let mut invalid = params.clone();
        invalid[field] = value;
        let error = read(invalid).await.unwrap_err();
        assert_eq!(error.code, "sink_item_invalid", "{field}");
        assert!(
            !error.message.is_empty() && !error.message.contains("TODO"),
            "{field}"
        );
    }

    let mut samples = vec![
        ("empty.json", params.clone(), empty),
        ("item-wait.json", params.clone(), item_reply),
        ("peer-wait.json", params, peer_reply),
        ("page-1.json", first_request, first),
        ("page-2.json", second_request, second),
    ];
    for flow in ["global-flow", "workspace-flow"] {
        let params = request(flow, None);
        let scope = stamp(flow, Some("daily-install"), None);
        let refusal = fixture
            .dispatch(
                Some("reserved:basal"),
                params.clone(),
                Some(cache.clone()),
                Some(&scope),
            )
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "board_waits_on_me_agent_required");
        assert_eq!(refusal.message, "board.waits_on_me needs an agent on the daemon's flow stamp. Use an instance bound to an agent; global and workspace instances have none.");
        if flow == "workspace-flow" {
            samples.push((
                "no-agent.json",
                params,
                json!({"code":refusal.code,"message":refusal.message}),
            ));
        }
    }

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/board-waits-on-me-v1");
    let update = std::env::var_os("UPDATE_BOARD_WAITS_ON_ME_VECTORS").is_some();
    let record = |name: &str, bytes: &str| {
        let path = root.join(name);
        if update {
            std::fs::write(path, bytes).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(path).as_deref().ok(),
                Some(bytes),
                "{name}"
            );
        }
    };
    let mut sums = String::new();
    samples.sort_by_key(|(filename, _, _)| *filename);
    for (filename, params, reply) in samples {
        let sample = json!({"request":{"method":METHOD,"params":params},"reply":reply});
        let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
        record(filename, &bytes);
        sums.push_str(&format!(
            "{:x}  {filename}\n",
            Sha256::digest(bytes.as_bytes())
        ));
    }
    record("SHA256SUMS", &sums);
}

#[tokio::test]
async fn board_tidy_fixture_reads_retired_done_and_dropped_targets() {
    let fixture = Fixture::new();
    let (cache, _delivery) = ready_cache().await;
    let scope = stamp("agent-flow", Some("daily-install"), Some("ag_test"));
    let read = |method, params| {
        dispatch_live_with_revocations(
            &fixture.store,
            &fixture.holder,
            &DisabledProjectsConsumer,
            Some("reserved:basal"),
            method,
            params,
            NOW,
            Some(cache.clone()),
            Some(&scope),
        )
    };
    let params = request("agent-flow", Some("ag_test"));
    let mut board_params = params.clone();
    board_params["audience"] = json!({"agents":["ag_test"]});
    board_params["limit"] = json!(1);

    fixture.update_board(
        "ses_test",
        vec![lane(
            "Still working",
            json!([
                {"text":"Canceled delivery","state":"active"},
                {"text":"Unrelated work","state":"active"}
            ]),
        )],
        20,
    );
    fixture.pin_board_lane("ag_test", "Agent commitments", "ln_0000000000000001");
    fixture.pin_board_lane("ag_test", "Still working", "ln_0000000000000002");
    let done = prefrontal_core_store::lane_item_id("Ship the release");
    let dropped = prefrontal_core_store::lane_item_id("Canceled delivery");
    let done_ref = format!("item:ag_test/{done}");
    let dropped_ref = format!("item:ag_test/{dropped}");
    fixture.update(vec![lane("Rollout", json!([
        {"text":"Wait for release","state":"blocked","wait":{"ref":done_ref},"eta_ms":300},
        {"text":"Wait for delivery","state":"blocked","wait":{"ref":dropped_ref},"eta_ms":300}
    ]))], 100);
    fixture.pin_lane("Rollout", "ln_0000000000000003");
    fixture.update_board(
        "ses_test",
        vec![json!({
            "op":"item","lane":"Agent commitments","item":done,"state":"done"
        })],
        200,
    );
    let before = read(BOARD_READ_OP, board_params.clone()).await.unwrap();
    let commitments = before["boards"][0]["board"]["laneBlocks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|lane| lane["title"] == "Agent commitments")
        .unwrap();
    assert_eq!(commitments["items"][0]["id"], done);
    assert_eq!(commitments["items"][0]["state"], "done");
    fixture.update_board(
        "ses_test",
        vec![
            json!({"op":"retire_lane","title":"Agent commitments"}),
            lane(
                "Still working",
                json!([{"text":"Unrelated work","state":"active"}]),
            ),
        ],
        250,
    );

    let mut board = read(BOARD_READ_OP, board_params).await.unwrap();
    // The change number comes from the clock; the sample holds a fixed one.
    assert!(board["seq"].is_i64());
    board["seq"] = json!(11);
    assert_eq!(board["boards"][0]["agent_id"], "ag_test");
    let lanes = board["boards"][0]["board"]["laneBlocks"]
        .as_array()
        .unwrap();
    assert_eq!(lanes.len(), 1);
    assert_eq!(lanes[0]["title"], "Still working");
    let items = lanes[0]["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["text"], "Unrelated work");

    let waits = read(METHOD, params).await.unwrap();
    let rows = waits["items"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let row = |reference: &str| {
        rows.iter()
            .find(|row| row["wait_ref"] == reference)
            .unwrap()
    };
    assert_eq!(row(&done_ref)["eta_ms"], 300);
    assert_eq!(row(&done_ref)["ref_state"], "terminal");
    assert_eq!(row(&dropped_ref)["eta_ms"], 300);
    assert!(row(&dropped_ref).get("ref_state").is_none());

    let sample = json!({"now_ms":NOW,"board":board,"waits":waits});
    let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../prefrontal-core-module/flows/board-tidy/8/retired-target.fixture.json");
    if std::env::var_os("UPDATE_BOARD_WAITS_ON_ME_VECTORS").is_some() {
        std::fs::write(path, bytes).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
    }
}

#[tokio::test]
async fn board_waits_on_me_default_limit_continues_within_the_same_lane() {
    let fixture = Fixture::new();
    let (cache, _delivery) = ready_cache().await;
    let scope = stamp("agent-flow", Some("daily-install"), Some("ag_test"));
    let read = |params: Value| {
        fixture.dispatch(
            Some("reserved:basal"),
            params,
            Some(cache.clone()),
            Some(&scope),
        )
    };
    let items: Vec<_> = (0..18)
        .map(|i| json!({"text":format!("Task {i}"),"state":"blocked","wait":{"ref":"peer:TEST"}}))
        .collect();
    fixture.update(vec![lane("Busy", json!(items))], 600);
    let mut params = request("agent-flow", Some("ag_test"));
    let first = read(params.clone()).await.unwrap();
    assert_eq!(first["items"].as_array().unwrap().len(), 16);
    assert_eq!(first["items"][0]["waited_ms"], 0);
    params["cursor"] = first["next_cursor"].clone();
    let second = read(params).await.unwrap();
    assert!(second["next_cursor"].is_null());
    assert_eq!(second["items"].as_array().unwrap().len(), 2);
    let actual: std::collections::BTreeSet<_> = first["items"]
        .as_array()
        .unwrap()
        .iter()
        .chain(second["items"].as_array().unwrap())
        .map(|item| item["text"].as_str().unwrap())
        .collect();
    let expected: std::collections::BTreeSet<_> = items
        .iter()
        .map(|item| item["text"].as_str().unwrap())
        .collect();
    assert_eq!(actual, expected);
}

#[test]
fn board_waits_on_me_byte_limit_defers_a_last_candidate_without_losing_it() {
    use super::super::waits_on_me::render_page;

    let entries = || {
        ["one", "two"].into_iter().map(|id| {
            (
                ["ag_owner".into(), "ln_lane".into(), id.into()],
                json!({"item_id":id,"text":"\"".repeat(70 * 1024)}),
            )
        })
    };
    let first = render_page(entries(), 16).unwrap();
    assert_eq!(first["items"].as_array().unwrap().len(), 1);
    assert_eq!(first["items"][0]["item_id"], "one");
    assert_eq!(
        serde_json::from_str::<[String; 3]>(first["next_cursor"].as_str().unwrap()).unwrap(),
        ["ag_owner", "ln_lane", "one"]
    );
    assert!(serde_json::to_vec(&first).unwrap().len() < 256 * 1024);
    let second = render_page(entries().skip(1), 16).unwrap();
    assert_eq!(second["items"][0]["item_id"], "two");
    assert!(second["next_cursor"].is_null());
    assert!(serde_json::to_vec(&second).unwrap().len() < 256 * 1024);
}
