use super::*;
use prefrontal_core_store::AlfonsoCoreStore;

const READ: &str = "awaited_work.approvals";
const WATCH: &str = "awaited_work.approvals_watch";

#[tokio::test]
async fn awaited_work_approvals_admit_only_operator_apps() {
    let mut rig = Rig::new().await;
    let phone = rig.phone(1).await;
    let desktop = rig.desktop(2).await;
    let paired = rig
        .bind(
            3,
            "fed-app:fp",
            "ckdesk-paired",
            Principal::Reserved {
                module_id: "callosum".into(),
            },
            None,
        )
        .await;
    let direct = rig
        .bind(4, "alfonso", "plain-direct", Principal::Direct, None)
        .await;
    let spoofed = rig.spoofed_phone(5).await;

    for route in [phone, desktop, paired] {
        let empty = json!({"seq":1,"rows":[]});
        assert_eq!(rig.read(route, READ, json!({})).await, Ok(empty.clone()));
        let corr = rig.send(route, WATCH, json!({})).await;
        assert_eq!(rig.next(route, corr).await.notice(), empty);
        rig.cancel(route, corr).await;
    }
    for route in [direct, spoofed] {
        assert_eq!(
            rig.read(route, READ, json!({})).await.unwrap_err(),
            "operator_carrier_required"
        );
        let corr = rig.send(route, WATCH, json!({})).await;
        assert_eq!(
            rig.next(route, corr).await.error(),
            "operator_carrier_required"
        );
    }
    rig.module.shutdown().await;
}

const HEAD: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const WORKER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const UNLINKED: &str = "cccccccccccccccccccccccccccccccc";
const INSTANCE: &str = "media-instance";
const OPENED: i64 = 1_700_000_000_000;

#[tokio::test]
async fn awaited_work_approvals_watch_records_full_lists_in_order() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_with_store(
        prefrontal_core_store::open_cut_migrated_for_tests,
        |manager| manager.use_manual_fleet_view_for_test(),
    );
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let store = &state.store;
    seed(store);
    let phone = rig.phone(1).await;
    let corr = rig.send(phone, WATCH, json!({})).await;
    let mut frames = Vec::new();
    capture(&mut rig, phone, corr, &mut frames, json!([])).await;
    let empty = rig.read(phone, READ, json!({})).await.unwrap();
    assert_eq!(empty, json!({"seq":1,"rows":[]}));

    let first_chat = json!({"harness":"opencode", "session":"main-a"});
    let head_row = json!({
        "job":{"module":"media-a", "key":"z-head"}, "label":"Make an image ［media］",
        "cardId":"head-card", "agentId":"agent-a", "chat":first_chat,
        "from":{"kind":"head"}, "openedAtMs":OPENED,
    });
    open(store, "media-a", HEAD, "z-head", "head-card", OPENED);
    capture(&mut rig, phone, corr, &mut frames, json!([head_row])).await;

    // An address the residence reader cannot decode belongs to no waiting card.
    write(
        store,
        "INSERT INTO agent_residence (agent_id,residence_machine_id,residence_harness,
        residence_address_json,residence_epoch,residence_state,updated_at_ms)
        VALUES ('unrelated','sample-local','opencode',X'00',1,'live',1)",
    );
    let unchanged = rig.read(phone, READ, json!({})).await.unwrap();
    assert_eq!(unchanged, json!({"seq":1,"rows":[head_row]}));

    let progress = |card: Option<&str>| {
        let mut params = json!({"instance":INSTANCE,"key":"z-head","text":"Waiting for approval"});
        if let Some(card) = card {
            params["card_id"] = json!(card);
        }
        serde_json::from_value(params).unwrap()
    };
    store
        .progress_awaited_work("media-a", &progress(Some("head-card")))
        .unwrap()
        .unwrap();
    rig.quiet(phone, corr, Duration::from_millis(100)).await;

    store
        .progress_awaited_work("media-a", &progress(Some("new-head-card")))
        .unwrap()
        .unwrap();
    let mut reasked = head_row.clone();
    reasked["cardId"] = json!("new-head-card");
    capture(&mut rig, phone, corr, &mut frames, json!([reasked])).await;
    write(
        store,
        "DELETE FROM agent_residence WHERE agent_id='unrelated'",
    );
    store
        .progress_awaited_work("media-a", &progress(None))
        .unwrap()
        .unwrap();
    capture(&mut rig, phone, corr, &mut frames, json!([])).await;

    // Both jobs share a chat and timestamp. Their keys, not insertion order,
    // break the tie within the module.
    let mut second_head = head_row;
    second_head["job"]["key"] = json!("z-second-head");
    second_head["openedAtMs"] = json!(OPENED + 4);
    open(
        store,
        "media-a",
        HEAD,
        "z-second-head",
        "head-card",
        OPENED + 4,
    );
    capture(&mut rig, phone, corr, &mut frames, json!([second_head])).await;
    let mut worker_row = json!({
        "job":{"module":"media-a", "key":"a-worker"}, "label":"Make an image ［media］",
        "cardId":"worker-card", "agentId":"agent-a", "chat":first_chat,
        "from":{"kind":"worker", "taskId":"task-a", "workItemId":"work-a"},
        "openedAtMs":OPENED + 4,
    });
    open(
        store,
        "media-a",
        WORKER,
        "a-worker",
        "worker-card",
        OPENED + 4,
    );
    let both = json!([worker_row, second_head]);
    capture(&mut rig, phone, corr, &mut frames, both.clone()).await;
    let populated = rig.read(phone, READ, json!({})).await.unwrap();
    assert_eq!(populated, json!({"seq":1,"rows":both}));
    let another = rig.send(phone, WATCH, json!({})).await;
    assert_eq!(rig.next(phone, another).await.notice(), populated);
    rig.cancel(phone, another).await;

    store
        .finish_awaited_work(
            "media-a",
            &serde_json::from_value(json!({
                "instance":INSTANCE,"key":"z-second-head","outcome":"done","summary":"Image saved"
            }))
            .unwrap(),
            OPENED + 5,
        )
        .unwrap()
        .unwrap();
    capture(&mut rig, phone, corr, &mut frames, json!([worker_row])).await;

    write(
        store,
        r#"UPDATE agent_residence SET residence_harness='broca',
          residence_address_json='{"project_root":"/sample","session":"main-b"}', residence_epoch=2
          WHERE agent_id='agent-a';"#,
    );
    worker_row["chat"] = json!({"harness":"broca", "session":"main-b"});
    capture(&mut rig, phone, corr, &mut frames, json!([worker_row])).await;
    state.manager.fleet_view().refresh_now().await;
    let fleet = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert_eq!(fleet["agents"][0]["agentId"], "agent-a");
    for field in ["harness", "session"] {
        assert_eq!(
            fleet["agents"][0]["residence"][field],
            worker_row["chat"][field]
        );
    }

    write(
        store,
        "DELETE FROM agent_residence WHERE agent_id='agent-a';",
    );
    worker_row.as_object_mut().unwrap().remove("chat");
    capture(&mut rig, phone, corr, &mut frames, json!([worker_row])).await;

    // Equal timestamps across modules sort by module before the job key.
    open(
        store,
        "media-b",
        UNLINKED,
        "a-unlinked",
        "unlinked-card",
        OPENED + 4,
    );
    let unlinked = json!({
        "job":{"module":"media-b", "key":"a-unlinked"}, "label":"Make an image ［media］",
        "cardId":"unlinked-card", "agentId":"agent-a",
        "from":{"kind":"worker", "taskId":"task-unlinked"}, "openedAtMs":OPENED + 4,
    });
    capture(
        &mut rig,
        phone,
        corr,
        &mut frames,
        json!([worker_row, unlinked]),
    )
    .await;

    for (module, rows) in [("media-a", json!([unlinked])), ("media-b", json!([]))] {
        let probe = store.awaited_work_probe(module).unwrap().unwrap();
        assert!(!store.apply_awaited_work_gone(probe, OPENED + 6).unwrap());
        capture(&mut rig, phone, corr, &mut frames, rows).await;
    }
    rig.cancel(phone, corr).await;
    rig.module.shutdown().await;
    vector(
        "read.json",
        json!({"request":{"method":READ,"params":{}}, "replies":[empty,populated]}),
    );
    vector(
        "watch.json",
        json!({"request":{"method":WATCH,"params":{}}, "frames":frames}),
    );
}

fn seed(store: &AlfonsoCoreStore) {
    write(
        store,
        &format!(
            r#"
        INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
          VALUES ('sample-local','local','local');
        UPDATE agent_identity_cutover SET state='active' WHERE singleton=1;
        UPDATE agent_identity_replica_state SET incarnation='sample-replica',applied_generation=1
          WHERE singleton=1;
        INSERT INTO agent_identity_replica_agent
          (agent_id,name,tag,role,project_id,name_version,name_normalization_version,
           labels_json,created_at_ms,updated_at_ms,generation,row_json)
          VALUES ('agent-a','agent-a','agent-a','head','project-a',1,1,'[]',1,1,1,'{{}}');
        INSERT INTO agent_runtime (agent_id,updated_at_ms) VALUES ('agent-a',1);
        INSERT INTO agent_residence (agent_id,residence_machine_id,residence_harness,
            residence_address_json,residence_epoch,residence_state,updated_at_ms)
          VALUES ('agent-a','sample-local','opencode','{{"server":"sample-server","session":"main-a","version":1}}',1,'live',1);
        INSERT INTO manager_task (background_task_id,task_state,status_snapshot,time_created,time_updated,session_id,substrate)
          VALUES ('task-a','running','running',1,1,'worker-a','broca'),
                 ('task-unlinked','running','running',1,1,'worker-unlinked','broca');
        INSERT INTO session_scope (scope_ref,kind,harness,scope_epoch,agent_id,task_id,
            bound_session,parent_ref,created_at,updated_at)
          VALUES ('{HEAD}','head','opencode',1,'agent-a',NULL,'main-a',NULL,1,1),
                 ('{WORKER}','worker','broca',1,NULL,'task-a','broca:worker-a','{HEAD}',1,1),
                 ('{UNLINKED}','worker','broca',1,NULL,'task-unlinked','broca:worker-unlinked',NULL,1,1);
        INSERT INTO work_items (id,type,title,created_at,updated_at)
          VALUES ('work-a','task','Make the launch images',1,1);
        INSERT INTO work_item_executions (id,work_item_id,background_task_id,created_at)
          VALUES ('execution-a','work-a','task-a',1);
        INSERT INTO work_owner (kind,id,agent_id,created_at)
          VALUES ('item','work-a','agent-a',1),('task','task-a','agent-other',1),
                 ('task','task-unlinked','agent-a',1);
    "#
        ),
    );
    store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0,
                "projects":[{"project_id":"project-a", "workspace_id":null, "roots":["/sample"]}]
            }))
            .unwrap(),
        )
        .unwrap();
    for module in ["media-a", "media-b"] {
        store
            .sync_awaited_work(
                module,
                &serde_json::from_value(json!({"instance":INSTANCE,"open":[]})).unwrap(),
                OPENED,
            )
            .unwrap()
            .unwrap();
    }
}

fn write(store: &AlfonsoCoreStore, sql: &str) {
    store
        .with_board_write_for_test(|conn| conn.execute_batch(sql))
        .unwrap();
}

fn open(store: &AlfonsoCoreStore, module: &str, scope: &str, key: &str, card: &str, at: i64) {
    store
        .open_awaited_work(
            module,
            Some(scope),
            &serde_json::from_value(json!({
                "instance":INSTANCE,"key":key,"label":"Make an image [media]","card_id":card
            }))
            .unwrap(),
            at,
        )
        .unwrap()
        .unwrap();
}

async fn capture(
    rig: &mut Rig,
    route: RouteHandle,
    corr: u64,
    frames: &mut Vec<Value>,
    rows: Value,
) {
    let frame = rig.next(route, corr).await.notice();
    assert_eq!(frame, json!({"seq":frames.len()+1,"rows":rows}));
    frames.push(frame);
}

fn vector(name: &str, sample: Value) {
    let folder = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/awaited-work-approvals-v1");
    let path = folder.join(name);
    let live = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
    if std::env::var_os("UPDATE_AWAITED_WORK_APPROVAL_VECTORS").is_some() {
        std::fs::create_dir_all(folder).unwrap();
        std::fs::write(path, live).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(path).unwrap(), live, "{name}");
    }
}

const WAITING_CARD_KEY: &str = "voice-media-job";
const WAITING_CARD_LABEL: &str = "Voice and media render";
const WAITING_CARD_EL: &str = "el_sample_spending_01";

/// v1.1 waiting-card lifecycle for one Voice and Media job: waiting without a
/// card, the filed spending-approval card, then the declined final state.
/// Vectors live in `test-vectors/awaited-work-approvals-v1.1/`; the v1 files
/// stay byte-identical.
#[tokio::test]
async fn awaited_work_approvals_waiting_card_records_v1_1() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_with_store(
        prefrontal_core_store::open_cut_migrated_for_tests,
        |manager| manager.use_manual_fleet_view_for_test(),
    );
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let store = &state.store;
    seed(store);
    let phone = rig.phone(1).await;
    let corr = rig.send(phone, WATCH, json!({})).await;
    let mut frames = Vec::new();
    // Stage 1: the job waits for approval but no card is filed, so the
    // approvals list stays empty and the watch emits nothing new.
    capture(&mut rig, phone, corr, &mut frames, json!([])).await;
    store
        .open_awaited_work(
            "media-a",
            Some(HEAD),
            &serde_json::from_value(json!({
                "instance": INSTANCE,
                "key": WAITING_CARD_KEY,
                "label": WAITING_CARD_LABEL,
            }))
            .unwrap(),
            OPENED,
        )
        .unwrap()
        .unwrap();
    rig.quiet(phone, corr, Duration::from_millis(100)).await;
    let waiting = rig.read(phone, READ, json!({})).await.unwrap();
    assert_eq!(waiting, json!({"seq": 1, "rows": []}));

    // Stage 2: the spending-approval card is filed. The row carries the
    // job's module and key plus the card's elicitation id for apps to join on.
    let filed_row = json!({
        "job": {"module": "media-a", "key": WAITING_CARD_KEY},
        "label": WAITING_CARD_LABEL,
        "cardId": WAITING_CARD_EL,
        "agentId": "agent-a",
        "chat": {"harness": "opencode", "session": "main-a"},
        "from": {"kind": "head"},
        "openedAtMs": OPENED,
    });
    store
        .progress_awaited_work(
            "media-a",
            &serde_json::from_value(json!({
                "instance": INSTANCE,
                "key": WAITING_CARD_KEY,
                "text": "Waiting for spending approval",
                "card_id": WAITING_CARD_EL,
            }))
            .unwrap(),
        )
        .unwrap()
        .unwrap();
    capture(&mut rig, phone, corr, &mut frames, json!([filed_row])).await;
    let filed = rig.read(phone, READ, json!({})).await.unwrap();
    assert_eq!(filed, json!({"seq": 1, "rows": [filed_row]}));

    // Stage 3: the card is declined, so the module finishes the job as
    // failed. Finishing clears the card and the approvals list is empty.
    store
        .finish_awaited_work(
            "media-a",
            &serde_json::from_value(json!({
                "instance": INSTANCE,
                "key": WAITING_CARD_KEY,
                "outcome": "failed",
                "summary": "Spending declined",
            }))
            .unwrap(),
            OPENED + 1,
        )
        .unwrap()
        .unwrap();
    capture(&mut rig, phone, corr, &mut frames, json!([])).await;
    let declined = rig.read(phone, READ, json!({})).await.unwrap();
    assert_eq!(declined, json!({"seq": 1, "rows": []}));

    rig.cancel(phone, corr).await;
    rig.module.shutdown().await;
    vector_v1_1(
        "read.json",
        json!({"request": {"method": READ, "params": {}}, "replies": [waiting, filed, declined]}),
    );
    vector_v1_1(
        "watch.json",
        json!({"request": {"method": WATCH, "params": {}}, "frames": frames}),
    );
}

fn vector_v1_1(name: &str, sample: Value) {
    let folder = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/awaited-work-approvals-v1.1");
    let path = folder.join(name);
    let live = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
    if std::env::var_os("UPDATE_AWAITED_WORK_APPROVAL_VECTORS").is_some() {
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(path, live).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(path).unwrap(), live, "{name}");
    }
}
