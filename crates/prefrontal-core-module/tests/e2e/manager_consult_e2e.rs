#![forbid(unsafe_code)]

use crate::common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use rusqlite::Connection;
use serde_json::{json, Value};

use common::host_rig::{
    spawn_llm_runner_provider, spawn_routing_provider, spawn_tool_role_provider, HostState,
    LlmRunnerState, Rig,
};
use common::{connect_consumer, wait_for_catalog};

fn universal_consult_reply() -> Value {
    let text = json!({
        "schema": 1,
        "class": "EVALUATE",
        "evidence_mode": "shared",
        "execution_mode": "vocabulary-restricted",
        "panel_spec": {
            "size": 1,
            "iq_floor": 30,
            "diversity": "none",
            "class": "mixed",
            "temperature_spread": [0.2]
        },
        "gather": true,
        "interpretation": "The caller requested a durable consult assessment.",
        "scope": ["README.md"],
        "snippets": [{ "path": "README.md", "startLine": 1, "endLine": 1 }],
        "omissions": [],
        "verdict_status": "final",
        "based_on": 0,
        "claims": [],
        "residual_gaps": [],
        "narrative": "The panel-of-one consultation completed."
    })
    .to_string();
    json!({
        "messages": [{
            "ordinal": 1,
            "message": {
                "role": "assistant",
                "content": [
                    { "type": "text", "text": text },
                    { "type": "turn_end", "stop_reason": "stop" }
                ]
            }
        }],
        "lineage_state": {
            "last_run_id": "run-consult",
            "state": "completed",
            "reason": "Completed",
            "error": null
        }
    })
}

fn late_member_verdict_reply() -> Value {
    json!({
        "messages": [{
            "ordinal": 1,
            "message": {
                "role": "assistant",
                "content": [{
                    "type": "text",
                    "text": json!({
                        "verdict_status": "final",
                        "based_on": "P0",
                        "claims": [],
                        "residual_gaps": [],
                        "narrative": "The member completed after the deadline."
                    }).to_string()
                }]
            }
        }],
        "lineage_state": {
            "last_run_id": "run-late-verdict",
            "state": "completed",
            "reason": "Completed",
            "error": null
        }
    })
}

async fn start_consult_rig(label: &str) -> (Rig, Arc<Mutex<LlmRunnerState>>) {
    // Consult routing resolves its scope's folder through Entorhinal, including
    // before any worker exists. The default rig advertises project-identity
    // support but disables registry requests, so it cannot resolve the folder.
    let rig = Rig::start_with_projects_registry(
        label,
        "provider-primary",
        HostState::default(),
        |root| {
            super::manager_llm_runner_substrate_e2e::init_git_project_at(root);
        },
    )
    .await;
    let mut llm_state = LlmRunnerState::default();
    llm_state.read_response = universal_consult_reply();
    llm_state.status_response = json!({ "state": "completed", "run_id": "run-consult" });
    // The gather reply decoder is strict (unknown fields and id-less snippets are refused), so
    // the gather round must get a contract-shaped reply, not the universal reply above.
    llm_state
        .read_text_by_prompt_fragment
        .push((GATHER_PROMPT_FRAGMENT.into(), consult_gather_text()));
    let llm = Arc::new(Mutex::new(llm_state));
    let _llm_stop = spawn_llm_runner_provider(&rig.daemon.connection_file, Arc::clone(&llm)).await;
    let _routing_stop = spawn_routing_provider(&rig.daemon.connection_file).await;
    // Gather sessions read the repository through the provider's `reader` preset,
    // so the stand-in answers tool.catalog as a tool-provider/v1 role does.
    let (_aft_stop, _) = spawn_tool_role_provider(
        &rig.daemon.connection_file,
        "aft-consult",
        &[("read", &["code.read/v1"]), ("aft_search", &[])],
    )
    .await;
    let mut consumer = connect_consumer(&rig.daemon.connection_file).await;
    for module in ["broca", "striatum", "aft-consult"] {
        wait_for_catalog(&mut consumer, module, Duration::from_secs(5)).await;
    }
    // Provider tasks are intentionally detached for the test's lifetime. The daemon teardown closes
    // their sockets, matching the other real-daemon rig helpers.
    std::mem::forget((_llm_stop, _routing_stop, _aft_stop));
    (rig, llm)
}

/// Opening words of the gather prompt the consult sends (built in `gather_evidence`).
const GATHER_PROMPT_FRAGMENT: &str = "Gather source-backed repository context";

fn consult_gather_text() -> String {
    json!({
        "interpretation": "Measure the requested repository change.",
        "snippets": [{"id": "readme", "path": "README.md", "startLine": 1, "endLine": 1}],
        "omissions": []
    })
    .to_string()
}

/// Why `consult_id` has no caller notice, for a failing assertion to print:
/// the consult's caller fields, every agent living in its caller session, the
/// worker tasks bound to that session, the inbox alarms (an unresolved or
/// refused notice is counted there), the inbox items, and the module's log
/// lines about the consult.
fn consult_notice_diagnosis(rig: &Rig, consult_id: &str) -> String {
    let connection = Connection::open(rig.core_store_path()).unwrap();
    let rows = |sql: &str, param: &str| -> Vec<String> {
        let mut statement = connection.prepare(sql).unwrap();
        let rows = statement
            .query_map([param], |row| row.get::<_, String>(0))
            .unwrap()
            .filter_map(Result::ok)
            .collect();
        rows
    };
    let session = rows(
        "SELECT COALESCE(caller_session,'') FROM consult WHERE consult_id=?1",
        consult_id,
    )
    .into_iter()
    .next()
    .unwrap_or_default();
    let caller = rows(
        "SELECT 'session='||COALESCE(caller_session,'<none>')||' kind='||caller_kind||' phase='||phase
         FROM consult WHERE consult_id=?1",
        consult_id,
    );
    let agents = rows(
        "SELECT agent_id||' role='||role||' state='||COALESCE(residence_state,'-')||' harness='||
                COALESCE(residence_harness,'-')||' terminal='||COALESCE(terminal_reason,'-')
         FROM agent WHERE json_extract(residence_address_json,'$.session')=?1",
        &session,
    );
    let tasks = rows(
        "SELECT background_task_id FROM manager_task WHERE session_id=?1",
        &session,
    );
    let alarms = rows(
        "SELECT kind FROM inbox_alarm WHERE ?1<>'' ORDER BY alarm_seq",
        "all",
    );
    let items = rows(
        "SELECT family||' '||state||' '||target_kind||':'||target_id||' '||source_json FROM inbox_item
         WHERE ?1<>'' ORDER BY insert_seq",
        "all",
    );
    format!(
        "caller={caller:?}\nagents in caller session={agents:?}\ntasks bound to it={tasks:?}\n\
         alarms={alarms:?}\nitems={items:?}\nmodule log:\n{}",
        consult_log_tail(rig, consult_id)
    )
}

/// The module's last log lines about `consult_id` or campaigns, for a timeout
/// panic to name what stopped the consult.
fn consult_log_tail(rig: &Rig, consult_id: &str) -> String {
    let log = rig.daemon.module_stderr_log();
    let lines = log
        .lines()
        .filter(|line| {
            line.contains(consult_id) || line.contains("campaign") || line.contains("WARN")
        })
        .collect::<Vec<_>>();
    lines[lines.len().saturating_sub(40)..].join("\n")
}

/// Each attempt of `consult_id` with its state and recorded error, for a timeout
/// panic to show which seat stopped and why.
fn consult_attempts(rig: &Rig, consult_id: &str) -> Vec<(String, String, Option<String>)> {
    let Ok(connection) = Connection::open(rig.core_store_path()) else {
        return Vec::new();
    };
    let Ok(mut statement) = connection.prepare(
        "SELECT attempt_id, state, error_json FROM llm_attempt WHERE consult_id=?1 ORDER BY created_at",
    ) else {
        return Vec::new();
    };
    statement
        .query_map([consult_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .map(|rows| rows.filter_map(Result::ok).collect())
        .unwrap_or_default()
}

async fn await_consult_done(rig: &Rig, consult_id: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let phase = Connection::open(rig.core_store_path())
            .ok()
            .and_then(|connection| {
                connection
                    .query_row(
                        "SELECT phase FROM consult WHERE consult_id=?1",
                        [consult_id],
                        |row| row.get::<_, String>(0),
                    )
                    .ok()
            });
        if phase.as_deref() == Some("done") {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "consult did not reach done: {phase:?}\nattempts: {:?}\nmodule log:\n{}",
            consult_attempts(rig, consult_id),
            consult_log_tail(rig, consult_id)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn consult_params(rig: &Rig) -> Value {
    json!({
        "prompt": "Assess the durable panel-of-one path.",
        "callerKind": "primary",
        "callerSession": "ses-primary",
        "callerProviderId": "provider-primary",
        "callerDirectory": rig.project_root,
        "availableModels": ["mock/classifier", "mock/member"],
        "subscriptionKeys": []
    })
}

/// Minting a consult must not depend on the routing module being reachable:
/// classify preparation (which calls route.select) is pump-owned, so the
/// caller's ack arrives even with routing entirely absent, and the not-yet-
/// classified consult renders kind "unclassified" rather than the stored mint
/// default. Reverting either arm reddens this test: re-awaiting the mint-time
/// prepare fails the ack (no routing provider exists here), and rendering the
/// stored kind verbatim reports "verdict" for a consult whose classifier
/// never ran.
#[tokio::test]
#[ignore = "real daemon e2e"]
async fn consult_mint_acks_without_routing_and_renders_unclassified() {
    // Minting resolves the consult's folder through Entorhinal even without
    // routing, so the rig serves an approved project root.
    let mut rig = Rig::start_with_projects_registry(
        "consult-mint-no-routing",
        "provider-primary",
        HostState::default(),
        |root| {
            super::manager_llm_runner_substrate_e2e::init_git_project_at(root);
        },
    )
    .await;

    let ack = rig.op("athena.consult", consult_params(&rig)).await;
    assert_eq!(ack["state"], "running", "mint ack: {ack}");
    let consult_id = ack["consultId"].as_str().expect("consult id").to_string();

    let listed = rig
        .op_as_operator("athena.list_consults", json!({ "limit": 10 }))
        .await;
    let row = listed["consults"]
        .as_array()
        .expect("consult rows")
        .iter()
        .find(|row| row["consultId"] == consult_id.as_str())
        .expect("minted consult listed")
        .clone();
    assert_eq!(
        row["kind"], "unclassified",
        "pre-classify consult must not render the mint-default kind: {row}"
    );
}

#[tokio::test]
#[ignore = "real daemon e2e"]
async fn panel_of_1_consult_end_to_end() {
    let (mut rig, llm) = start_consult_rig("panel-one-e2e").await;
    let params = consult_params(&rig);
    let ack = rig.op("athena.consult", params).await;
    assert_eq!(ack["state"], "running");
    let consult_id = ack["consultId"].as_str().unwrap().to_string();
    await_consult_done(&rig, &consult_id).await;

    let connection = Connection::open(rig.core_store_path()).unwrap();
    let counts: (i64, i64, i64, i64, i64, Option<i64>, i64) = connection
        .query_row(
            "SELECT
                (SELECT COUNT(*) FROM classify_attempt WHERE consult_id=?1),
                (SELECT COUNT(*) FROM panel_round WHERE consult_id=?1),
                (SELECT COUNT(*) FROM member_verdict WHERE consult_id=?1),
                (SELECT COUNT(*) FROM synthesis_result WHERE consult_id=?1),
                (SELECT COUNT(*) FROM consult_evidence WHERE consult_id=?1),
                gather_done_at,
                gatherer_failed
             FROM consult WHERE consult_id=?1",
            [&consult_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(counts.0, 1);
    assert_eq!(counts.1, 1);
    assert_eq!(counts.2, 1);
    assert_eq!(counts.3, 1);
    assert_eq!(counts.4, 2);
    assert!(counts.5.is_some());
    assert_eq!(counts.6, 0);
    let sends = llm.lock().unwrap().sends.clone();
    assert_eq!(sends.len(), 3);
    for send in sends {
        assert!(send.get("stop_when").is_none(), "{send}");
        assert!(send.get("budget").is_none(), "{send}");
    }
    assert!(rig
        .project_root
        .join(format!(
            ".cortexkit/prefrontal/task-outputs/consult-{consult_id}.md"
        ))
        .exists());
}

#[tokio::test]
#[ignore = "real daemon e2e"]
async fn broca_structured_terminal_error_is_preserved_in_attempt_e2e() {
    let (mut rig, llm) = start_consult_rig("structured-terminal-error-e2e").await;
    llm.lock().unwrap().read_response = json!({
        "messages": [],
        "lineage_state": {
            "last_run_id": "run-rate-limit",
            "state": "error",
            "reason": "error",
            "error": {
                "class": "provider",
                "message": "weekly cap",
                "status": 429,
                "retry_after_secs": 443324,
                "provider_code": "rate_limit_error"
            }
        }
    });
    {
        let mut state = llm.lock().unwrap();
        state.status_response = state.read_response["lineage_state"].clone();
    }
    let ack = rig.op("athena.consult", consult_params(&rig)).await;
    let consult_id = ack["consultId"].as_str().unwrap().to_string();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        let error_json = Connection::open(rig.core_store_path())
            .ok()
            .and_then(|connection| {
                connection
                    .query_row(
                        "SELECT error_json FROM llm_attempt
                         WHERE consult_id=?1 AND error_json LIKE '%rate_limit_error%'
                         ORDER BY created_at LIMIT 1",
                        [&consult_id],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .ok()
                    .flatten()
            });
        if let Some(error_json) = error_json {
            let value: Value = serde_json::from_str(&error_json).unwrap();
            assert_eq!(value["code"], "confirmed_terminal_no_output");
            assert_eq!(value["provider"]["status"], 429);
            // Float, not integer: retry_after_secs decodes as f64 per BROCA's wire
            // contract because the provider can serve fractional seconds. An i64
            // decode would reject the whole error page.
            assert_eq!(value["provider"]["retry_after_secs"], 443324.0);
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("structured terminal provider error was not harvested");
}

#[tokio::test]
#[ignore = "real daemon e2e"]
async fn athena_consult_op_wire_and_wake() {
    let (mut rig, _llm) = start_consult_rig("consult-wire-e2e").await;
    let mut denied = consult_params(&rig);
    denied["callerKind"] = json!("subagent");
    assert!(rig.try_op("athena.consult", denied).await.is_err());

    let mut campaign = consult_params(&rig);
    campaign["requestedKind"] = json!("campaign");
    let campaign_error = rig
        .try_op("athena.consult", campaign)
        .await
        .expect_err("athena.consult must reject parseable campaign params");
    assert_eq!(campaign_error["code"], "invalid_request");
    assert_eq!(campaign_error["message"], "Athena runs verdict consults only; experiment mode was removed. Send the request without requestedKind campaign.");

    let params = consult_params(&rig);
    let ack = rig.op("athena.consult", params).await;
    assert_eq!(ack["state"], "running");
    assert!(ack["consultId"].as_str().unwrap().starts_with("ct_"));
    await_consult_done(&rig, ack["consultId"].as_str().unwrap()).await;

    assert_eq!(
        rig.host_get(|host| host.notify),
        0,
        "no legacy notify_parent effect ran"
    );
}

#[tokio::test]
#[ignore = "real daemon e2e"]
async fn late_member_verdict_recovery_saves_a_file_without_reopening_terminal_consult() {
    let (mut rig, llm) = start_consult_rig("late-verdict-recovery-e2e").await;
    let ack = rig.op("athena.consult", consult_params(&rig)).await;
    let consult_id = ack["consultId"].as_str().unwrap().to_string();
    await_consult_done(&rig, &consult_id).await;

    let attempt_id: String = Connection::open(rig.core_store_path())
        .unwrap()
        .query_row(
            "SELECT attempt_id FROM llm_attempt
             WHERE consult_id=?1 AND phase='fanout' ORDER BY created_at LIMIT 1",
            [&consult_id],
            |row| row.get(0),
        )
        .unwrap();
    let output_path = rig.project_root.join(format!(
        ".cortexkit/prefrontal/task-outputs/consult-{consult_id}.md"
    ));
    std::fs::write(&output_path, "# Failed consult\n\n## Diagnostics\n").unwrap();
    {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let connection = Connection::open(rig.core_store_path()).unwrap();
        connection
            .execute(
                r#"UPDATE llm_attempt
                   SET state='dead',
                       error_json='{"code":"member_outcome_unknown"}',
                       settled_at=?2,
                       late_recovery_status=NULL
                   WHERE attempt_id=?1"#,
                rusqlite::params![attempt_id, now],
            )
            .unwrap();
        connection
            .execute(
                "UPDATE consult SET phase='failed',terminal_reason='deadline',updated_at=?2 WHERE consult_id=?1",
                rusqlite::params![consult_id, now + 1],
            )
            .unwrap();
    }
    // The recovery pass reads through a bound session identity, so return the completed fake run
    // for every session key instead of depending on how the original member send was wrapped.
    llm.lock().unwrap().read_response = late_member_verdict_reply();

    // The recovery loop runs on the 30-second slow cadence. Its immediate boot tick occurs before
    // this test rewrites the terminal row, so allow one complete subsequent cadence plus margin.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    while tokio::time::Instant::now() < deadline {
        let status = Connection::open(rig.core_store_path())
            .ok()
            .and_then(|connection| {
                connection
                    .query_row(
                        "SELECT late_recovery_status FROM llm_attempt WHERE attempt_id=?1",
                        [&attempt_id],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .ok()
                    .flatten()
            });
        if status.as_deref() == Some("recovered") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let status: Option<String> = Connection::open(rig.core_store_path())
        .unwrap()
        .query_row(
            "SELECT late_recovery_status FROM llm_attempt WHERE attempt_id=?1",
            [&attempt_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(status.as_deref(), Some("recovered"));
    let phase: String = Connection::open(rig.core_store_path())
        .unwrap()
        .query_row(
            "SELECT phase FROM consult WHERE consult_id=?1",
            [&consult_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(phase, "failed");
    assert_eq!(
        std::fs::read_to_string(&output_path).unwrap(),
        "# Failed consult\n\n## Diagnostics\n"
    );
    let prefix = format!("consult-{consult_id}-late-");
    let late = std::fs::read_dir(output_path.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with(&prefix))
        })
        .expect("the late answer has a file of its own");
    let output = std::fs::read_to_string(late).unwrap();
    assert!(output.contains("## Late verdicts (arrived after the consult finished)"));
    assert!(output.contains("The member completed after the deadline."));
}

#[tokio::test]
#[ignore = "real daemon e2e"]
async fn draft_prompt_requires_work_spec_and_creates_no_consult() {
    let (mut rig, _llm) = start_consult_rig("consult-draft-admission-e2e").await;
    let draft = rig.project_root.join("draft.md");
    std::fs::write(
        &draft,
        "## intent\n\nShip the change.\n\n## constraints\n\nKeep the contract.\n\n## acceptance sketch\n\nTests pass.\n\n## non-goals\n\nNo unrelated work.\n\n## open questions\n\n- None.\n",
    )
    .unwrap();
    for requested in [None, Some("campaign")] {
        let mut params = consult_params(&rig);
        params["prompt"] = json!(format!("Review draft: {}", draft.display()));
        if let Some(kind) = requested {
            params["requestedKind"] = json!(kind);
        }
        let error = rig.try_op("athena.consult", params).await.expect_err(
            "a draft-bearing prompt without requestedKind spec must refuse before admission",
        );
        assert_eq!(error["code"], "invalid_request");
        if requested.is_some() {
            assert_eq!(error["message"], "Athena runs verdict consults only; experiment mode was removed. Send the request without requestedKind campaign.");
        } else {
            assert!(error["message"].as_str().unwrap().contains("work spec"));
        }
        assert!(!error.to_string().contains("ct_"), "{error}");
        let count: i64 = Connection::open(rig.core_store_path())
            .unwrap()
            .query_row("SELECT COUNT(*) FROM consult", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0, "a refused draft prompt must mint no consult");
    }
}

#[tokio::test]
#[ignore = "real daemon e2e"]
async fn classifier_verdict_has_no_experiment_hint() {
    let (mut rig, _llm) = start_consult_rig("consult-verdict-no-hint-e2e").await;
    let ack = rig.op("athena.consult", consult_params(&rig)).await;
    let consult_id = ack["consultId"].as_str().unwrap();
    await_consult_done(&rig, consult_id).await;
    let report = std::fs::read_to_string(rig.project_root.join(format!(
        ".cortexkit/prefrontal/task-outputs/consult-{consult_id}.md"
    )))
    .unwrap();
    assert!(!report.contains("mode: \"experiment\""), "{report}");
}

#[tokio::test]
#[ignore = "real daemon e2e"]
async fn athena_cancel_mid_fanout_terminalizes_and_notifies() {
    let (mut rig, llm) = start_consult_rig("consult-cancel-e2e").await;
    {
        let mut state = llm.lock().unwrap();
        state.read_response = json!({
            "messages": [],
            "lineage_state": { "last_run_id": null, "state": "active", "reason": null, "error": null }
        });
        state.status_response = json!({ "state": "active" });
    }

    let ack = rig.op("athena.consult", consult_params(&rig)).await;
    let consult_id = ack["consultId"].as_str().unwrap().to_string();
    let completed_read = universal_consult_reply();
    {
        let mut state = llm.lock().unwrap();
        for phase in ["classify", "gather"] {
            let session_id = format!("alfonso:consult-{consult_id}-{phase}-a1");
            state
                .read_responses_by_session
                .insert(session_id.clone(), completed_read.clone());
            state
                .status_responses_by_session
                .insert(session_id, json!({ "state": "completed" }));
        }
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let fanout = Connection::open(rig.core_store_path())
            .ok()
            .and_then(|connection| {
                connection
                    .query_row(
                        "SELECT c.phase, a.state FROM consult c JOIN llm_attempt a ON a.consult_id=c.consult_id WHERE c.consult_id=?1 AND a.phase='fanout' ORDER BY a.attempt_id LIMIT 1",
                        [&consult_id],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                    )
                    .ok()
            });
        if fanout
            .as_ref()
            .is_some_and(|(phase, state)| phase == "fanout" && state == "sent")
        {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            let dump = Connection::open(rig.core_store_path())
                .ok()
                .and_then(|connection| {
                    connection
                        .query_row(
                            "SELECT (SELECT phase FROM consult WHERE consult_id=?1), (SELECT COUNT(*) FROM llm_attempt WHERE consult_id=?1), (SELECT group_concat(phase||':'||state) FROM llm_attempt WHERE consult_id=?1)",
                            [&consult_id],
                            |row| {
                                Ok(format!(
                                    "phase={} attempts={} detail={}",
                                    row.get::<_, String>(0)?,
                                    row.get::<_, i64>(1)?,
                                    row.get::<_, Option<String>>(2)?.unwrap_or_default()
                                ))
                            },
                        )
                        .ok()
                });
            panic!("consult did not reach live fanout: {fanout:?}; {dump:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let canceled = rig
        .op("athena.cancel", json!({ "consultId": consult_id }))
        .await;
    assert_eq!(canceled["state"], "canceled");

    let connection = Connection::open(rig.core_store_path()).unwrap();
    let terminal: (String, Option<String>) = connection
        .query_row(
            "SELECT phase,terminal_reason FROM consult WHERE consult_id=?1",
            [&consult_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        terminal,
        ("failed".to_string(), Some("canceled".to_string()))
    );
    // The terminalization fence settles the fanout attempt in the SAME transaction
    // (state -> canceled, terminal reason parent_terminal): a terminal consult can
    // never harvest the attempt, so it must not sit canceling for the grace-probe
    // lane (which probes such rows forever once the parent is gone).
    let canceled_attempts: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM llm_attempt WHERE consult_id=?1 AND phase='fanout' AND state='canceled'",
            [&consult_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(canceled_attempts, 1);
    let parent_terminal_reason: String = connection
        .query_row(
            "SELECT error_json FROM llm_attempt WHERE consult_id=?1 AND phase='fanout' AND state='canceled'",
            [&consult_id],
            |row| row.get(0),
        )
        .unwrap();
    assert!(parent_terminal_reason.contains("parent_terminal"));
    let notices: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM inbox_item
             WHERE family='consult_completion' AND json_extract(source_json,'$.consult_id')=?1",
            [&consult_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        notices,
        1,
        "one caller notice for the cancelled consult\n{}",
        consult_notice_diagnosis(&rig, &consult_id)
    );
    drop(connection);

    let replay = rig
        .op("athena.cancel", json!({ "consultId": consult_id }))
        .await;
    assert_eq!(replay["state"], "already_terminal");
    assert_eq!(replay["phase"], "failed");
    assert_eq!(replay["terminalReason"], "canceled");
}
