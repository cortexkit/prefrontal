use super::*;
use prefrontal_core_module::work_score_report::OP;
use sha2::{Digest, Sha256};
use subc_client_rs::test_support::ModuleHarness;

fn seed_scores(store: &prefrontal_core_store::AlfonsoCoreStore) {
    let scorer =
        |variant: &str| json!({"provider":"alpha","model":"reader","variant":variant}).to_string();
    let worker = |variant: &str| {
        json!({"providerID":"route","modelID":"alias","runner_model":
        {"provider":"beta","model":"mason","variant":variant}})
        .to_string()
    };
    let light = scorer("medium");
    let heavy = scorer("high");
    let quick = worker("low");
    let thorough = worker("high");
    let other = json!({"providerID":"gamma","modelID":"small"}).to_string();
    store.with_board_write_for_test(|conn| {
        for (task, at, outcome, score, scorer, worker, project, iq) in [
            ("one", 100, "finalized", Some(70), Some(&light), Some(&thorough), Some("project-1"), Some(60)),
            ("two", 200, "rejected", Some(21), Some(&heavy), Some(&quick), Some("project-1"), None),
            ("three", 210, "finalized", Some(90), Some(&light), Some(&thorough), Some("project-2"), Some(100)),
            ("other", 220, "finalized", Some(60), Some(&light), Some(&other), None, Some(9)),
            ("before", 99, "rejected", Some(10), Some(&light), Some(&thorough), Some("project-1"), Some(60)),
            ("end", 300, "finalized", Some(100), Some(&light), Some(&thorough), Some("project-1"), Some(60)),
            ("scoreless", 240, "finalized", None, Some(&light), Some(&thorough), Some("project-1"), Some(60)),
            ("discard", 260, "discarded", Some(0), Some(&light), Some(&thorough), Some("project-1"), Some(60)),
            ("legacy", 500, "rejected", Some(15), None, Some(&quick), None, None),
            ("missing-worker", 550, "finalized", Some(85), Some(&heavy), None, None, None),
        ] {
            let routing = (project.is_some() || iq.is_some()).then(|| {
                let mut routing = json!({"project_id":project});
                if let Some(iq) = iq {
                    routing["requirements"] = json!({"iq":iq});
                }
                routing.to_string()
            });
            conn.execute("INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated,routing_json)
                          VALUES(?1,'completed',1,1,?2)", rusqlite::params![task, routing])?;
            conn.execute("INSERT INTO manager_task_evaluation(background_task_id,created_at,outcome,work_quality,scorer_model_json,model_json,scorer_unresolved)
                          VALUES(?1,?2,?3,?4,?5,?6,?7)",
                          rusqlite::params![task, at, outcome, score, scorer, worker, scorer.is_none()])?;
        }
        Ok(())
    }).unwrap();
}

async fn bind(
    module: &mut ModuleHarness,
    serial: u16,
    harness: &str,
    principal: subc_protocol::Principal,
) -> RouteHandle {
    module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(serial, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(harness, "work-score-report-vector"),
            )
            .with_principal(principal),
        )
        .await
}

async fn request(module: &mut ModuleHarness, route: RouteHandle, params: Value) -> Value {
    let body = serde_json::to_vec(&json!({"method":OP,"params":params})).unwrap();
    let corr = module.send_request(route, body).await;
    let reply = module.read_reply(route, corr).await;
    serde_json::from_slice(&reply.body).unwrap()
}

#[tokio::test]
async fn work_score_report_vectors_match_real_serving_handler() {
    let (handler, _) = super::bind_identity_tests::session_state_fixture("opencode", true).await;
    seed_scores(&handler.state().unwrap().store);
    assert!(ManagerRuntime::handles(OP));
    let advertised: Vec<_> = manager_manifest_operations()
        .into_iter()
        .filter(|op| op.name == OP)
        .collect();
    assert_eq!(advertised.len(), 1);
    assert_eq!(
        advertised[0].kind,
        subc_protocol::manifest::ManagementOperationKind::Query
    );
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(crate::operator_app_authority::desktop_bind_request(
            955,
            "ck-desktop",
            "work-score-report-vector",
        ))
        .await;
    let unstamped = bind(
        &mut module,
        958,
        "ck-desktop",
        subc_protocol::Principal::Direct,
    )
    .await;
    let other_app = module
        .bind_route(
            crate::operator_app_authority::desktop_bind_request(
                959,
                "ck-desktop",
                "work-score-report-vector",
            )
            .with_peer(subc_protocol::peer::RouteBindPeer::new().with_operator_app(
                Some(subc_protocol::peer::OperatorApp::new("another-app", 42)),
            )),
        )
        .await;
    let phone = bind(
        &mut module,
        956,
        "fed-phone:score-report",
        subc_protocol::Principal::Reserved {
            module_id: "callosum".into(),
        },
    )
    .await;
    let spoof = bind(
        &mut module,
        957,
        "fed-phone:spoof",
        subc_protocol::Principal::Direct,
    )
    .await;
    let cases = [
        (
            "combined",
            desktop,
            "ck-desktop",
            "direct",
            json!({"from_ms":100,"to_ms":300,"split_effort":false}),
        ),
        (
            "split-effort",
            phone,
            "fed-phone:score-report",
            "reserved:callosum",
            json!({"from_ms":100,"to_ms":300,"split_effort":true}),
        ),
        (
            "project-filter",
            desktop,
            "ck-desktop",
            "direct",
            json!({"from_ms":100,"to_ms":300,"split_effort":false,"project_id":"project-1"}),
        ),
        (
            "iq-min-filter",
            desktop,
            "ck-desktop",
            "direct",
            json!({"from_ms":100,"to_ms":300,"split_effort":false,"iq_min":61}),
        ),
        (
            "iq-filter",
            desktop,
            "ck-desktop",
            "direct",
            json!({"from_ms":100,"to_ms":300,"split_effort":false,"iq_min":60,"iq_max":65}),
        ),
        (
            "iq-refused",
            desktop,
            "ck-desktop",
            "direct",
            json!({"from_ms":100,"to_ms":300,"split_effort":false,"iq_min":80,"iq_max":60}),
        ),
        (
            "iq-out-of-range-refused",
            desktop,
            "ck-desktop",
            "direct",
            json!({"from_ms":100,"to_ms":300,"split_effort":false,"iq_max":101}),
        ),
        (
            "unknown-models",
            desktop,
            "ck-desktop",
            "direct",
            json!({"from_ms":500,"to_ms":600,"split_effort":true}),
        ),
        (
            "empty",
            phone,
            "fed-phone:score-report",
            "reserved:callosum",
            json!({"from_ms":600,"to_ms":700,"split_effort":false}),
        ),
        (
            "window-refused",
            desktop,
            "ck-desktop",
            "direct",
            json!({"from_ms":0,"to_ms":31622400001i64,"split_effort":false}),
        ),
        (
            "route-refused",
            spoof,
            "fed-phone:spoof",
            "direct",
            json!({"from_ms":100,"to_ms":300,"split_effort":false}),
        ),
    ];
    let mut vectors = std::collections::BTreeMap::new();
    for (name, route, harness, principal, params) in cases {
        let reply = request(&mut module, route, params.clone()).await;
        assert_case(name, &reply);
        vectors.insert(format!("{name}.json"), json!({"request":{"method":OP,"params":params},"route":{"harness":harness,"principal":principal},"reply":reply}));
    }
    for route in [unstamped, other_app] {
        let reply = request(
            &mut module,
            route,
            json!({"from_ms":100,"to_ms":300,"split_effort":false}),
        )
        .await;
        assert_case("route-refused", &reply);
    }
    let max = request(
        &mut module,
        desktop,
        json!({"from_ms":-31622400000i64,"to_ms":0,"split_effort":false}),
    )
    .await;
    assert_eq!(
        max["result"]["scored_total"], 0,
        "exactly 366 days is allowed"
    );
    let reversed = request(
        &mut module,
        phone,
        json!({"from_ms":i64::MAX,"to_ms":i64::MIN,"split_effort":false}),
    )
    .await;
    assert_eq!(reversed["code"], "invalid_request");
    for bound in ["iq_min", "iq_max"] {
        for invalid in [
            json!(-1),
            json!(101),
            json!(20.0),
            json!("20"),
            json!(null),
            json!(true),
        ] {
            let mut params = json!({"from_ms":100,"to_ms":300,"split_effort":false});
            params[bound] = invalid;
            let reply = request(&mut module, desktop, params.clone()).await;
            assert_eq!(reply["code"], "invalid_request", "{params}: {reply}");
        }
    }
    module.shutdown().await;
    check_vectors(vectors);
}

fn assert_case(name: &str, reply: &Value) {
    let result = &reply["result"];
    let rows = &result["rows"];
    match name {
        "combined" => {
            assert_eq!(result["scored_total"], 4, "{reply}");
            assert_eq!(result["unknown_iq_count"], 0);
            assert_eq!(rows.as_array().unwrap().len(), 2);
            assert_eq!(
                rows[0],
                json!({
                    "scorer":{"provider":"alpha","model":"reader"},
                    "worker":{"provider":"beta","model":"mason"},
                    "count":3,"rejected":1,"min":21,"max":90,"median":70.0
                })
            );
            assert_eq!(rows[1]["count"], 1);
            assert_eq!(rows[1]["rejected"], 0);
        }
        "split-effort" => {
            assert_eq!(result["scored_total"], 4, "{reply}");
            assert_eq!(rows.as_array().unwrap().len(), 3);
            assert_eq!(rows[0]["scorer"]["variant"], "high");
            assert_eq!(rows[0]["worker"]["variant"], "low");
            assert_eq!(rows[0]["rejected"], 1);
            assert_eq!(rows[1]["scorer"]["variant"], "medium");
            assert_eq!(rows[1]["worker"]["variant"], "high");
            assert_eq!(rows[1]["rejected"], 0);
            assert_eq!(rows[1]["median"], 80.0);
        }
        "project-filter" => {
            assert_eq!(result["scored_total"], 2, "{reply}");
            assert_eq!(rows.as_array().unwrap().len(), 1);
            assert_eq!(rows[0]["median"], 45.5);
            assert_eq!(rows[0]["rejected"], 1);
        }
        "iq-filter" | "iq-min-filter" => {
            assert_eq!(result["scored_total"], 1, "{reply}");
            assert_eq!(result["unknown_iq_count"], 1);
            assert_eq!(rows.as_array().unwrap().len(), 1);
            let score = if name == "iq-filter" { 70 } else { 90 };
            assert_eq!(rows[0]["min"], score);
            assert_eq!(rows[0]["max"], score);
            assert_eq!(rows[0]["median"], score as f64);
            assert_eq!(rows[0]["rejected"], 0);
        }
        "iq-refused" | "iq-out-of-range-refused" => {
            assert_eq!(reply["code"], "invalid_request")
        }
        "unknown-models" => {
            assert_eq!(result["scored_total"], 2, "{reply}");
            assert_eq!(result["unknown_scorer_count"], 1);
            assert_eq!(result["unknown_worker_count"], 1);
            assert_eq!(rows[0]["scorer"], json!({"model":"unknown"}));
            assert_eq!(rows[0]["rejected"], 1);
            assert_eq!(rows[1]["worker"], json!({"model":"unknown"}));
        }
        "empty" => assert_eq!(
            *result,
            json!({"rows":[],"scored_total":0,"unknown_scorer_count":0,"unknown_worker_count":0,
                   "unknown_iq_count":0})
        ),
        "window-refused" => assert_eq!(reply["code"], "score_report_window_too_large"),
        "route-refused" => assert_eq!(reply["code"], "operator_carrier_required"),
        _ => panic!("unexpected case {name}"),
    }
}

fn check_vectors(vectors: std::collections::BTreeMap<String, Value>) {
    let update = std::env::var_os("UPDATE_WORK_SCORE_REPORT_VECTORS");
    let root = match update.as_deref() {
        Some(path) if path != "1" => {
            let root = std::path::PathBuf::from(path);
            std::fs::create_dir_all(&root).unwrap();
            root
        }
        _ => Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/work-score-report-v1"),
    };
    let mut sums = String::new();
    for (name, value) in vectors {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap()).into_bytes();
        if update.is_some() {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(std::fs::read(root.join(&name)).unwrap(), bytes, "{name}");
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    if update.is_some() {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}
