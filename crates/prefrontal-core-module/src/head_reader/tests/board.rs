use super::*;
use prefrontal_core::rooms::{BoardRetireInput, BoardUpdateInput, RoomIdentity};

const CALL: &str = "board-call-one";

fn params(call: &str) -> Value {
    json!({"agent_id":HEAD,"call_id":call})
}

async fn grant(f: &Fixture, reader: &str, purpose: &str, call: Option<&str>) {
    f.runtime
        .head_reader_op_using(
            GRANT,
            json!({"agent_id":HEAD,"purpose":purpose,"call_id":call}),
            Some(AppRoute::Phone),
            &[json!({"module_id":reader,"capabilities":{"provides":[CAPABILITY,VOICE_FRONT_CAPABILITY]}})],
            100,
            &f.backend,
        )
        .await
        .unwrap();
}

async fn read(f: &Fixture, module: Option<&str>, call: &str, now: i64) -> Result<Value, ErrorBody> {
    f.runtime
        .head_reader_board_using(params(call), module, &(|| now))
        .await
}

fn owner() -> RoomIdentity {
    RoomIdentity::new("opencode2", SESSION)
}

fn post_lane(f: &Fixture, title: &str, items: Value, now: i64) {
    let result = f
        .backend
        .store
        .board_owner_update(
            &owner(),
            &BoardUpdateInput {
                ops: vec![
                    json!({"op":"lane","lane":{"title":title,"status":"Working","items":items}}),
                ],
                now: Some(now),
            },
        )
        .unwrap();
    assert_eq!(result.refused_count, 0, "{result:?}");
}

fn seed_board(f: &Fixture) {
    f.backend.store.with_board_write_for_test(|conn| {
        conn.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) VALUES('board-peer','BUILD','peer','head','peer-project',1,1)", [])
    }).unwrap();
    post_lane(
        f,
        "Retired work",
        json!([{"text":"Never disclose","state":"active"}]),
        200,
    );
    let (_, state) = f
        .backend
        .store
        .board_agent_state_with_change_seq(HEAD, 200)
        .unwrap();
    let prefrontal_core::rooms::BoardLaneElement::Lane(retired) = &state.lane_blocks[0] else {
        panic!("expected lane");
    };
    f.backend
        .store
        .board_owner_retire(
            &owner(),
            &BoardRetireInput {
                block_id: retired.id.clone(),
                send_id: "retire-board-work".into(),
                now: Some(201),
            },
        )
        .unwrap();
    post_lane(
        f,
        "Ship board",
        json!([
            {"text":"Plan","state":"pending"},
            {"text":"Implement","state":"active","eta":"1970-01-01T00:05:00Z"},
            {"text":"Review","state":"blocked","wait":{"ref":"peer:board-peer"}},
            {"text":"Design","state":"done"},
            {"text":"Prototype","state":"done"}
        ]),
        300,
    );
    post_lane(
        f,
        "Finished planning",
        json!([{"text":"Scope","state":"done"}]),
        301,
    );
}

#[tokio::test]
async fn head_reader_board_live_lanes_open_items_and_bus_counter() {
    let f = voice_fixture().await;
    grant(&f, "colliculus", "voice_front", Some(CALL)).await;
    seed_board(&f);
    let board = read(&f, Some("colliculus"), CALL, 400).await.unwrap();
    assert_eq!(board["agent_id"], HEAD);
    let lanes = board["lanes"].as_array().unwrap();
    assert_eq!(lanes.len(), 2);
    assert_eq!(
        lanes[0],
        json!({"title":"Finished planning","status":"Working","items":[],"done":1})
    );
    let lane = &lanes[1];
    assert_eq!(lane["title"], "Ship board");
    assert_eq!(lane["status"], "Working");
    assert_eq!(lane["done"], 2);
    assert_eq!(lane["items"].as_array().unwrap().len(), 3);
    assert_eq!(lane["items"][0], json!({"text":"Plan","state":"pending"}));
    assert_eq!(
        lane["items"][1],
        json!({"text":"Implement","state":"active","eta":"1970-01-01T00:05:00Z"})
    );
    assert_eq!(lane["items"][2]["text"], "Review");
    assert_eq!(lane["items"][2]["state"], "blocked");
    assert_eq!(lane["items"][2]["waiting_on"], "BUILD");
    assert!(!board.to_string().contains("peer:board-peer"));
    assert!(!board.to_string().contains("Never disclose"));

    let conn = rusqlite::Connection::open(f.dir.path().join("store.sqlite")).unwrap();
    let event_seq: i64 = conn.query_row(
        "SELECT json_extract(payload_json,'$.seq') FROM bus_outbox WHERE family='board' AND object_key=?1 ORDER BY outbox_seq DESC LIMIT 1",
        [HEAD], |row| row.get(0),
    ).unwrap();
    assert!(event_seq > 0);
    assert_eq!(board["board_seq"], event_seq);
    drop(conn);
    // A cached read must still pair its projection with the current bus cursor.
    post_lane(
        &f,
        "New wake",
        json!([{"text":"Follow up","state":"pending"}]),
        500,
    );
    let changed = read(&f, Some("colliculus"), CALL, 600).await.unwrap();
    assert!(changed["board_seq"].as_i64().unwrap() > event_seq);
    assert_eq!(changed["lanes"][0]["title"], "New wake");
}

#[tokio::test]
async fn head_reader_board_compact_reply_survives_native_store_reopen() {
    use prefrontal_core_store::{agent_registry::AgentRole, dev_descriptor, ScratchDir};
    let plan_fixture = voice_fixture().await;
    let mut binding = plan_fixture
        .backend
        .store
        .runner_head_binding(HEAD)
        .unwrap()
        .unwrap();
    drop(plan_fixture);
    binding.harness = "opencode".into();
    let dir = ScratchDir::new("head-reader-board-boot");
    let path = dir.join("store.sqlite");
    let descriptor = dev_descriptor("head-reader-board-boot", path.to_string_lossy());
    let initial =
        Arc::new(prefrontal_core_store::open_cut_migrated_for_tests(&descriptor).unwrap());
    initial
        .seed_board_boot_agent_for_tests(HEAD, SESSION, AgentRole::Head)
        .unwrap();
    initial.record_runner_head_plan(&binding, 1).unwrap();
    initial
        .mark_runner_head_adopted(HEAD, &binding.plan_identity, 2)
        .unwrap();
    let grant_call = |store: &AlfonsoCoreStore, call: &str| {
        store
            .head_reader_grant_for(
                HEAD,
                "colliculus",
                Purpose::VoiceFront,
                Some(call),
                AppRoute::Phone,
                100,
                &binding.runner_module,
                SESSION,
                1,
            )
            .unwrap()
            .unwrap();
    };
    grant_call(&initial, CALL);

    let lane = |title: &str| BoardUpdateInput {
        ops: vec![
            json!({"op":"lane", "lane":{"title":title, "status":"Working", "items":[
                {"text":"Implement", "state":"active", "eta":"1970-01-01T00:05:00Z"},
                {"text":"Review", "state":"blocked", "wait":{"ref":format!("peer:{HEAD}")}},
                {"text":"Design", "state":"done"}
            ]}}),
        ],
        now: Some(250),
    };
    let owner = RoomIdentity::new("opencode", SESSION);
    let update = initial
        .board_owner_update(&owner, &lane("Ship board"))
        .unwrap();
    assert_eq!(update.refused_count, 0, "{update:?}");
    let runtime = |store| {
        ManagerRuntime::new_for_tests(
            store,
            dir.join("subc.json"),
            path.clone(),
            path.parent().unwrap().to_owned(),
        )
    };
    let initial_runtime = runtime(initial.clone());
    let old = initial_runtime
        .head_reader_board_using(params(CALL), Some("colliculus"), &|| 400)
        .await
        .unwrap();
    assert_eq!(old["lanes"][0]["title"], "Ship board");
    drop(initial_runtime);
    drop(initial);

    let native = Arc::new(AlfonsoCoreStore::open_cut_release(&descriptor).unwrap());
    let new_call = "board-call-after-boot";
    grant_call(&native, new_call);
    let native_runtime = runtime(native.clone());
    assert_eq!(
        native_runtime
            .head_reader_board_using(params("wrong-call"), Some("colliculus"), &|| 400)
            .await
            .unwrap_err()
            .code,
        "head_reader_board_call_mismatch"
    );
    let new = native_runtime
        .head_reader_board_using(params(new_call), Some("colliculus"), &|| 400)
        .await
        .unwrap();
    let reopen_seq = native.board_change_snapshot().unwrap().1[HEAD];
    assert_eq!(old["board_seq"], reopen_seq);
    assert_eq!(
        serde_json::to_vec(&old).unwrap(),
        serde_json::to_vec(&new).unwrap()
    );
    let update = native
        .board_owner_update(&owner, &lane("Native work"))
        .unwrap();
    assert_eq!(update.refused_count, 0, "{update:?}");
    let changed = native_runtime
        .head_reader_board_using(params(new_call), Some("colliculus"), &|| 400)
        .await
        .unwrap();
    assert!(changed["lanes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|lane| lane["title"] == "Native work"));
    assert!(changed["board_seq"].as_i64().unwrap() > reopen_seq);
}

#[tokio::test]
async fn head_reader_board_empty_is_admitted_and_read_never_takes_writer() {
    let f = voice_fixture().await;
    grant(&f, "colliculus", "voice_front", Some(CALL)).await;
    let before = f.backend.store.writer_access_call_count();
    let board = read(&f, Some("colliculus"), CALL, 400).await.unwrap();
    let seq = f.backend.store.board_change_snapshot().unwrap().1[HEAD];
    assert_eq!(board, json!({"agent_id":HEAD,"board_seq":seq,"lanes":[]}));
    assert_eq!(f.backend.store.writer_access_call_count(), before);
    seed_board(&f);
    let before = f.backend.store.writer_access_call_count();
    assert_eq!(
        read(&f, Some("colliculus"), CALL, 400).await.unwrap()["lanes"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    read(&f, Some("colliculus"), CALL, 401).await.unwrap();
    assert_eq!(
        f.backend.store.writer_access_call_count(),
        before,
        "cold and cached board reads must use read connections only"
    );
}

#[tokio::test]
async fn head_reader_board_refuses_before_reading_board() {
    let f = voice_fixture().await;
    // A board failure would mask the admission refusal if the board were read first.
    let conn = rusqlite::Connection::open(f.dir.path().join("store.sqlite")).unwrap();
    conn.execute_batch("DROP TABLE board_change_seq").unwrap();
    drop(conn);
    for module in [None, Some("other"), Some("reserved:colliculus")] {
        let before = f.backend.store.connection_access_call_count();
        assert_eq!(
            read(&f, module, CALL, 400).await.unwrap_err().code,
            "head_reader_board_principal_required"
        );
        assert_eq!(
            f.backend.store.connection_access_call_count(),
            before,
            "principal refusal must not read even lease records"
        );
    }
    assert_eq!(
        read(&f, Some("colliculus"), CALL, 400)
            .await
            .unwrap_err()
            .code,
        "head_reader_board_lease_required"
    );
    grant(&f, "colliculus", "voice_front", Some(CALL)).await;
    assert_eq!(
        read(&f, Some("colliculus"), CALL, 120100)
            .await
            .unwrap_err()
            .code,
        "head_reader_board_lease_expired"
    );
    assert_eq!(
        read(&f, Some("colliculus"), "another-call", 400)
            .await
            .unwrap_err()
            .code,
        "head_reader_board_call_mismatch"
    );
}

#[tokio::test]
async fn head_reader_board_requires_live_voice_lease_owned_by_colliculus() {
    for (reader, purpose, call, expected) in [
        (
            "other",
            "voice_front",
            Some(CALL),
            "head_reader_board_lease_required",
        ),
        (
            "colliculus",
            "read",
            Some(CALL),
            "head_reader_board_lease_required",
        ),
        (
            "colliculus",
            "voice_front",
            None,
            "head_reader_board_call_mismatch",
        ),
    ] {
        let f = voice_fixture().await;
        grant(&f, reader, purpose, call).await;
        assert_eq!(
            read(&f, Some("colliculus"), CALL, 400)
                .await
                .unwrap_err()
                .code,
            expected
        );
    }
    let f = voice_fixture().await;
    grant(&f, "colliculus", "voice_front", Some(CALL)).await;
    let conn = rusqlite::Connection::open(f.dir.path().join("store.sqlite")).unwrap();
    conn.execute(
        "UPDATE agent SET residence_epoch=residence_epoch+1 WHERE agent_id=?1",
        [HEAD],
    )
    .unwrap();
    assert_eq!(
        read(&f, Some("colliculus"), CALL, 400)
            .await
            .unwrap_err()
            .code,
        "head_reader_board_lease_required"
    );
}

#[tokio::test]
async fn head_reader_board_rejects_invalid_params_and_route_less_dispatch() {
    let f = voice_fixture().await;
    for request in [
        json!({}),
        json!({"agent_id":HEAD}),
        params(""),
        params("call with spaces"),
        json!({"agent_id":HEAD,"call_id":CALL,"principal":"colliculus"}),
    ] {
        assert_eq!(
            f.runtime
                .head_reader_board_using(request, Some("colliculus"), &(|| 400))
                .await
                .unwrap_err()
                .code,
            "head_reader_board_invalid_params"
        );
    }
    assert!(ManagerRuntime::handles(BOARD));
    assert_eq!(
        f.runtime
            .head_reader_op(BOARD, params(CALL), Some(AppRoute::Phone))
            .await
            .unwrap_err()
            .code,
        "head_reader_board_principal_required"
    );
    let runtime = Arc::new(f.runtime);
    assert_eq!(
        runtime
            .dispatch(BOARD, params(CALL))
            .await
            .unwrap_err()
            .code,
        "head_reader_board_principal_required"
    );
}

fn capture_board(
    vectors: &mut std::collections::BTreeMap<String, Value>,
    name: &str,
    module: &str,
    call: &str,
    result: Result<Value, ErrorBody>,
) {
    capture(vectors, name, BOARD, params(call), None, result);
    let value = vectors.get_mut(&format!("{name}.json")).unwrap();
    value.as_object_mut().unwrap().remove("operator_route");
    value["module_principal"] = json!(format!("reserved:{module}"));
}

#[tokio::test]
async fn head_reader_board_vectors_match_real_handlers() {
    let mut vectors = std::collections::BTreeMap::new();
    let f = voice_fixture().await;
    capture_board(
        &mut vectors,
        "refused-no-lease",
        "colliculus",
        CALL,
        read(&f, Some("colliculus"), CALL, 200).await,
    );
    grant(&f, "colliculus", "voice_front", Some(CALL)).await;
    let empty_seq = f.backend.store.board_change_snapshot().unwrap().1[HEAD];
    capture_board(
        &mut vectors,
        "empty-board",
        "colliculus",
        CALL,
        read(&f, Some("colliculus"), CALL, 200).await,
    );
    seed_board(&f);
    let admitted_seq = f.backend.store.board_change_snapshot().unwrap().1[HEAD];
    assert!(admitted_seq > empty_seq);
    capture_board(
        &mut vectors,
        "admitted",
        "colliculus",
        CALL,
        read(&f, Some("colliculus"), CALL, 400).await,
    );
    for (name, module, call, now) in [
        ("refused-principal", "other", CALL, 400),
        ("refused-expired", "colliculus", CALL, 120100),
        ("refused-call-mismatch", "colliculus", "board-call-two", 400),
    ] {
        capture_board(
            &mut vectors,
            name,
            module,
            call,
            read(&f, Some(module), call, now).await,
        );
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/head-reader-board-v1");
    let mut sums = String::new();
    use sha2::{Digest, Sha256};
    for (name, value) in vectors {
        let bytes = std::fs::read(root.join(&name)).unwrap();
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
        let mut expected: Value = serde_json::from_slice(&bytes).unwrap();
        // Native writes publish a different number of change events; the
        // compact payload and surrounding reply otherwise stay unchanged.
        match name.as_str() {
            "admitted.json" => expected["reply"]["result"]["board_seq"] = json!(admitted_seq),
            "empty-board.json" => expected["reply"]["result"]["board_seq"] = json!(empty_seq),
            _ => {}
        }
        assert_eq!(expected, value, "{name}");
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}
