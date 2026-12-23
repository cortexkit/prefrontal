use super::*;

/// Run each read operation with reads of one table refused at a time; a
/// refusal the read reached means it reads that table. Returns the tables
/// each read reaches outside `allowed`.
pub(super) async fn reads_outside(
    rig: &mut Rig,
    route: RouteHandle,
    method: &str,
    params: &Value,
    allowed: &BTreeSet<String>,
    prepare: &dyn Fn(&CoreState),
) -> Vec<String> {
    let state = rig.state();
    let tables: Vec<String> = {
        let conn = rusqlite::Connection::open(rig.root.join("store.sqlite")).unwrap();
        let mut statement = conn
            .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
            .unwrap();
        let names = statement
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        names
    };
    let mut outside = Vec::new();
    for table in tables.into_iter().filter(|table| !allowed.contains(table)) {
        static DENIED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        DENIED.store(0, std::sync::atomic::Ordering::SeqCst);
        prepare(&state);
        let leaked: &'static str = Box::leak(table.clone().into_boxed_str());
        state.store.deny_sql_table_read(leaked, &DENIED);
        let _ = rig.read(route, method, params.clone()).await;
        state.store.clear_sql_fault();
        if DENIED.load(std::sync::atomic::Ordering::SeqCst) > 0 {
            outside.push(table);
        }
    }
    outside
}

#[tokio::test]
async fn every_table_a_replaced_read_reads_is_in_its_watch_input_set() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let root = head.route_origin_path.clone();
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let agent = state
        .store
        .find_live_agent_id_by_residence_session("opencode", "ses_caller")
        .unwrap()
        .expect("the caller is registered");
    seed_room(&state, "rm_inputs");
    record_user_ask(&state, "ask-inputs", "ses_caller");
    let vector_fixture: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/agent-registry/fleet-join.json"
    )))
    .unwrap();
    state
        .store
        .replace_agent_placement(
            &serde_json::from_value(vector_fixture["placement"].clone()).unwrap(),
        )
        .unwrap();
    let phone = rig.phone(121).await;
    let cases = [
        (WatchOp::PendingAsks, json!({})),
        (WatchOp::BoardVersions, json!({"agentIds": [agent]})),
        (WatchOp::RoomList, json!({})),
        (WatchOp::RoomList, json!({"kind": "board"})),
        (WatchOp::Notices, json!({})),
        (
            WatchOp::RoomPosts,
            json!({"roomId": "rm_inputs", "sinceSeq": 0}),
        ),
    ];
    assert!(
        WatchOp::FleetStatus.input_tables().is_none(),
        "fleet watches follow the held view, not store reads"
    );
    assert!(WatchOp::BoardVersions
        .input_tables()
        .unwrap()
        .contains(&"board_owner_generation"));
    let mut failures = Vec::new();
    for (op, params) in cases {
        let mut allowed: BTreeSet<String> = op
            .input_tables()
            .unwrap()
            .into_iter()
            .map(str::to_string)
            .collect();
        if op == WatchOp::PendingAsks {
            let stable = JournalOp::PendingAsks.stable_read_tables();
            assert!(stable.iter().all(|table| !allowed.contains(*table)));
            allowed.extend(stable.iter().map(|table| (*table).to_string()));
        }
        let bump = std::sync::atomic::AtomicU64::new(0);
        let prepare: Box<dyn Fn(&CoreState)> = if op == WatchOp::BoardVersions {
            // The watch detects source writes through board_owner_generation rather than reading each source table.
            allowed.extend(
                prefrontal_core_store::board_generations::AGENT_INPUTS
                    .iter()
                    .map(|table| (*table).to_string()),
            );
            allowed.insert("board_generation_state".into());
            Box::new(move |state: &CoreState| {
                let index = bump.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                state
                    .store
                    .board_owner_post(
                        &RoomIdentity::new("opencode", "ses_caller"),
                        &serde_json::from_value(json!({"lane": "status", "kind": "status", "props": {"text": format!("probe {index}"), "state": "focused"}, "blockId": "probe-status", "sendId": format!("probe-{index}")})).unwrap(),
                    )
                    .unwrap();
            })
        } else {
            Box::new(|_: &CoreState| {})
        };
        let outside = reads_outside(
            &mut rig,
            phone,
            op.read_method(),
            &params,
            &allowed,
            &*prepare,
        )
        .await;
        if !outside.is_empty() {
            failures.push(format!("{op:?} {params}: {outside:?}"));
        }
    }
    assert!(
        failures.is_empty(),
        "reads outside the declared inputs:\n{}",
        failures.join("\n")
    );
    rig.module.shutdown().await;
}
