use super::*;
use prefrontal_core_module::artifacts_v2::{self, OP_APPEND, OP_CREATE, OP_GET, OP_SEAL};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use subc_protocol::{
    scope::{ScopeKind, ScopeStamp},
    BindIdentity, Principal,
};

const TAG: &str = "artifact-module-maker-v1";
const INLINE_PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNgYGQCAAAIAAQ24LCmAAAAAElFTkSuQmCC";
const STREAMED_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAQAAAAECAIAAAAmkwkpAAAAPElEQVR4nGNgYOHgERCRkFFQ0dBhYGTl5BUUlZRVVNXUZWBi4+ITEpOSU1LT0mNgZufmFxaXlldW19YHAGbIBGmxXm18AAAAAElFTkSuQmCC";

async fn bind_maker(
    module: &mut ModuleHarness,
    channel: u16,
    session: &str,
    stamp: Option<ScopeStamp>,
) -> RouteHandle {
    let request = RouteBindRequest::new(
        RouteHandle::detached(channel, 1),
        RouteTarget::ManagementSurface {
            module_id: PREFRONTAL_MODULE_ID.into(),
        },
        BindIdentity::new("colliculus", session),
    )
    .with_principal(Principal::Reserved {
        module_id: "colliculus".into(),
    });
    module
        .bind_route(match stamp {
            Some(stamp) => request.with_scope(stamp.with_owner_authorized(false)),
            None => request,
        })
        .await
}

#[tokio::test]
async fn artifact_module_maker_vectors_match_real_serving_handler() {
    let (handler, head) = crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let stamp = head.scope.unwrap();
    let owner = stamp.attributes.agent_id.clone().unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let maker = bind_maker(&mut module, 1111, "image-job", Some(stamp.clone())).await;
    let phone = bind(&mut module, 1112, "fed-phone:artifacts").await;
    let inline_params = json!({
        "kind": "file", "title": "pixel.png", "mime": "image/png", "bytes_b64": INLINE_PNG,
    });
    let mut vectors = BTreeMap::new();
    // Creation times vary per run; a fixed integer keeps the samples byte-stable
    // while staying decodable as the wire's millisecond integer.
    const CREATED_AT_MS: i64 = 1_765_400_000_000;
    let mut sample = |name: &str, method: &str, params: &Value, mut reply: Value| {
        if reply["result"].get("created_at").is_some() {
            reply["result"]["created_at"] = json!(CREATED_AT_MS);
        }
        if let Some(items) = reply
            .get_mut("result")
            .and_then(|r| r.get_mut("items"))
            .and_then(Value::as_array_mut)
        {
            for item in items {
                item["created_at"] = json!(CREATED_AT_MS);
            }
        }
        vectors.insert(
            format!("{name}.json"),
            json!({"tag": TAG, "request": {"method": method, "params": params}, "reply": reply}),
        );
    };

    let created = wire(&mut module, maker, OP_CREATE, &inline_params).await;
    assert_eq!(created["result"]["owner_agent_id"], owner, "{created}");
    assert_eq!(created["result"]["project_id"], "pj-caller", "{created}");
    assert_eq!(created["result"]["sealed"], true, "{created}");
    let inline_id = created["result"]["artifact_id"]
        .as_str()
        .unwrap()
        .to_owned();
    sample("create-inline", OP_CREATE, &inline_params, created);

    let retry = wire(&mut module, maker, OP_CREATE, &inline_params).await;
    assert_eq!(retry["result"]["artifact_id"], inline_id, "{retry}");
    assert_eq!(retry["result"]["existing"], true, "{retry}");
    let mut spoof = inline_params.clone();
    spoof["madeBy"] = json!("different-module");
    let refused = wire(&mut module, maker, OP_CREATE, &spoof).await;
    assert_eq!(refused["code"], "invalid_request", "{refused}");
    let mut spoof = inline_params.clone();
    spoof["agent_id"] = json!("different-agent");
    let refused = wire(&mut module, maker, OP_CREATE, &spoof).await;
    assert_eq!(refused["code"], "invalid_request", "{refused}");

    let get_params = json!({"artifact_id": inline_id});
    let get = wire(&mut module, phone, OP_GET, &get_params).await;
    assert_eq!(get["result"]["madeBy"], "colliculus", "{get}");
    sample("get-inline", OP_GET, &get_params, get);
    let refused = wire(&mut module, maker, OP_GET, &get_params).await;
    assert_eq!(refused["code"], "carrier_op_not_permitted", "{refused}");

    let list_op = "artifact.list_for_user";
    let listed = wire(&mut module, phone, list_op, &json!({})).await;
    assert_eq!(
        listed["result"]["items"][0]["madeBy"], "colliculus",
        "{listed}"
    );
    sample("list", list_op, &json!({}), listed);
    let direct = artifacts_v2::ArtifactCaller {
        agent_id: owner.clone(),
        project_id: Some("pj-caller".into()),
    };
    let own =
        artifacts_v2::dispatch(OP_CREATE, inline_params.clone(), &state.store, &direct).unwrap();
    assert_ne!(
        own["artifact_id"], inline_id,
        "maker must distinguish retry records"
    );
    let own_get = wire(
        &mut module,
        phone,
        OP_GET,
        &json!({"artifact_id": own["artifact_id"]}),
    )
    .await;
    assert!(
        own_get["result"].is_object() && own_get["result"].get("madeBy").is_none(),
        "{own_get}"
    );
    // The list collapses byte-identical copies, so use distinct bytes to check
    // what a row without a maker exposes.
    let own_file = artifacts_v2::dispatch(
        OP_CREATE,
        json!({"kind": "file", "title": "own.txt", "mime": "text/plain", "bytes_b64": "aGVhZC1jcmVhdGVk"}),
        &state.store,
        &direct,
    ).unwrap();
    let listed = wire(&mut module, phone, list_op, &json!({})).await;
    let own_row = listed["result"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["artifact_id"] == own_file["artifact_id"])
        .unwrap();
    assert!(own_row.get("madeBy").is_none(), "{own_row}");

    let png = base64::engine::general_purpose::STANDARD
        .decode(STREAMED_PNG)
        .unwrap();
    let params =
        json!({"kind": "file", "title": "tiles.png", "mime": "image/png", "size": png.len()});
    let created = wire(&mut module, maker, OP_CREATE, &params).await;
    let stream_id = created["result"]["artifact_id"]
        .as_str()
        .unwrap_or_else(|| panic!("{created}"))
        .to_owned();
    assert!(created["result"]["chunk_bytes"].as_u64().unwrap() >= png.len() as u64);
    sample("create-stream", OP_CREATE, &params, created);
    let params = json!({"artifact_id": stream_id, "offset": 0, "bytes_b64": STREAMED_PNG});
    let appended = wire(&mut module, maker, OP_APPEND, &params).await;
    assert_eq!(
        appended["result"],
        json!({"landed_offset": 0, "landed_count": 1}),
        "{appended}"
    );
    sample("append", OP_APPEND, &params, appended);
    let seal_params = json!({"artifact_id": stream_id});
    let seal = wire(&mut module, maker, OP_SEAL, &seal_params).await;
    assert_eq!(seal["result"]["sealed"], true, "{seal}");
    assert_eq!(seal["result"]["byte_count"], png.len(), "{seal}");
    assert_eq!(
        artifacts_v2::read_core_file(&state.store, &stream_id).unwrap(),
        png
    );
    sample("seal", OP_SEAL, &seal_params, seal);
    let get = wire(&mut module, phone, OP_GET, &seal_params).await;
    assert_eq!(get["result"]["owner_agent_id"], owner, "{get}");
    assert_eq!(get["result"]["madeBy"], "colliculus", "{get}");
    sample("get-stream", OP_GET, &seal_params, get);

    let unscoped = bind_maker(&mut module, 1113, &head.session, None).await;
    let no_scope = wire(&mut module, unscoped, OP_CREATE, &inline_params).await;
    assert_eq!(
        no_scope["code"], "artifact_head_scope_required",
        "{no_scope}"
    );
    sample("refused-unscoped", OP_CREATE, &inline_params, no_scope);

    let worker_stamp = ScopeStamp::new(stamp.owner, "artifact-worker-scope", 1, ScopeKind::Worker);
    let worker = bind_maker(&mut module, 1114, "worker-image-job", Some(worker_stamp)).await;
    let worker_scope = wire(&mut module, worker, OP_SEAL, &seal_params).await;
    assert_eq!(
        worker_scope["code"], "artifact_head_scope_required",
        "{worker_scope}"
    );
    sample("refused-worker-scope", OP_SEAL, &seal_params, worker_scope);

    // The durable scope still names this agent, but the registry no longer calls it a head.
    state
        .store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent SET role='assistant', project_id=NULL WHERE agent_id=?1",
                [&owner],
            )
        })
        .unwrap();
    let non_head = wire(&mut module, maker, OP_CREATE, &inline_params).await;
    assert_eq!(
        non_head["code"], "artifact_scope_agent_not_head",
        "{non_head}"
    );
    sample(
        "refused-non-head-agent",
        OP_CREATE,
        &inline_params,
        non_head,
    );
    module.shutdown().await;
    write_or_check(
        vectors,
        [
            (&owner, "<owner-agent>"),
            (&inline_id, "<inline-artifact>"),
            (&stream_id, "<stream-artifact>"),
        ],
    );
}

fn write_or_check(vectors: BTreeMap<String, Value>, replacements: [(&str, &str); 3]) {
    let update = std::env::var_os("UPDATE_ARTIFACT_MODULE_MAKER_VECTORS");
    let mut root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors")
        .join(TAG);
    if let Some(path) = update.as_ref().filter(|value| *value != "1") {
        root = PathBuf::from(path);
    }
    let mut files = BTreeMap::new();
    for (name, value) in vectors {
        let mut text = serde_json::to_string_pretty(&value).unwrap();
        for (value, marker) in replacements {
            text = text.replace(value, marker);
        }
        files.insert(name, format!("{text}\n"));
    }
    let sums = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())))
        .collect::<String>();
    files.insert("SHA256SUMS".into(), sums);
    if update.is_some() {
        std::fs::create_dir_all(&root).unwrap();
    }
    for (name, bytes) in files {
        let path = root.join(name);
        if update.is_some() {
            std::fs::write(&path, &bytes).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                bytes,
                "served sample drifted: {}",
                path.display()
            );
        }
    }
}
