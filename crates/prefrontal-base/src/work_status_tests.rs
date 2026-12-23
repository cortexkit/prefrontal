//! Tests for `work.status`: owner isolation, forged params, audience refusal,
//! head reads, and the state mappings.

use super::*;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::CanonicalStatus;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

fn fresh_store(label: &str) -> Arc<AlfonsoCoreStore> {
    let dir = prefrontal_core_store::ScratchDir::new(label);
    let descriptor = dev_descriptor("work-status-tests", dir.join("store.db").to_string_lossy());
    Arc::new(
        open_migrated_for_tests(&descriptor)
            .expect("open a migrated store")
            .with_test_scratch(dir),
    )
}

fn seed_two_agents(store: &AlfonsoCoreStore) {
    prefrontal_core_store::agent_details_fixtures::seed(store).unwrap();
}

fn flow_stamp(
    flow_id: &str,
    version: u64,
    owner: Option<&str>,
) -> subc_protocol::scope::ScopeStamp {
    serde_json::from_value(json!({
        "owner": {"kind": "reserved", "module_id": "basal"},
        "ref": "0123456789abcdef0123456789abcdef",
        "scope_epoch": 1,
        "kind": "head",
        "attributes": {"flow_id": flow_id, "flow_version": version, "agent_id": owner,
            "flow_install_id": "basal-work-only", "flow_code_hash": "a".repeat(64)},
        "owner_authorized": true,
    }))
    .unwrap()
}

fn head_stamp(scope_ref: &str, epoch: u64, agent: &str) -> subc_protocol::scope::ScopeStamp {
    serde_json::from_value(json!({
        "owner": {"kind": "reserved", "module_id": prefrontal_core::MODULE_ID},
        "ref": scope_ref,
        "scope_epoch": epoch,
        "kind": "head",
        "attributes": {"agent_id": agent, "delegates": true},
        "owner_authorized": true,
    }))
    .unwrap()
}

fn empty_candidacy() -> HashMap<String, SessionCandidacy> {
    HashMap::new()
}

fn reply_for(store: &Arc<AlfonsoCoreStore>, owner: &str, now: i64) -> Value {
    let candidacy = empty_candidacy();
    reply(
        Inputs {
            store: store.as_ref(),
            candidacy: &candidacy,
            now,
        },
        owner,
        json!({}),
    )
    .expect("the owner's open work reads")
}

#[test]
fn work_status_flow_scope_reads_owner_from_stamp_without_local_install() {
    let store = fresh_store("work-status-owner-isolation");
    seed_two_agents(&store);
    let owner = resolve_owner(
        &store,
        Some(&flow_stamp("flow-a", 1, Some("agent_aaaaaaaa"))),
        &json!({}),
    )
    .unwrap();
    assert_eq!(owner, "agent_aaaaaaaa");
    let reply = reply_for(&store, &owner, 10_000);
    let ids: Vec<String> = reply["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["work_id"].as_str().unwrap().to_string())
        .collect();
    assert!(
        ids.iter()
            .any(|id| id == "wi_bg_broca" || id == "wi_bg_native"),
        "agent A's own items are listed: {ids:?}"
    );
    assert!(
        !ids.iter().any(|id| id == "wi_bg_foreign"),
        "agent B's item never leaks into A's read: {ids:?}"
    );
}

#[test]
fn a_forged_owner_param_is_ignored() {
    let store = fresh_store("work-status-forged-owner");
    seed_two_agents(&store);
    // A script that forges an owner, agent or session in params still reads the
    // stamped flow's owner: params never move the read.
    let forged =
        json!({"owner": "agent_bbbbbbbb", "agent_id": "agent_bbbbbbbb", "session": "head-b"});
    let owner = resolve_owner(
        &store,
        Some(&flow_stamp("flow-a", 1, Some("agent_aaaaaaaa"))),
        &forged,
    )
    .unwrap();
    assert_eq!(owner, "agent_aaaaaaaa");
    let reply = reply(
        Inputs {
            store: store.as_ref(),
            candidacy: &empty_candidacy(),
            now: 10_000,
        },
        &owner,
        forged,
    )
    .unwrap();
    let ids: Vec<String> = reply["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["work_id"].as_str().unwrap().to_string())
        .collect();
    assert!(!ids.contains(&"wi_bg_foreign".to_string()));
}

#[test]
fn a_workspace_audience_flow_is_refused_as_final() {
    let store = fresh_store("work-status-workspace-audience");
    seed_two_agents(&store);
    let error =
        resolve_owner(&store, Some(&flow_stamp("flow-team", 1, None)), &json!({})).unwrap_err();
    assert_eq!(error.code, FLOW_OWNER_NOT_AN_AGENT);
    assert!(
        error.message.contains("no owner's work"),
        "the refusal names the reason: {}",
        error.message
    );
}

#[test]
fn a_head_route_reads_only_its_own_agents_work() {
    let store = fresh_store("work-status-head-isolation");
    seed_two_agents(&store);
    // Register head scopes for both agents so each head route resolves.
    for (agent, session, scope_ref) in [
        (
            "agent_aaaaaaaa",
            "head-a",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        ),
        (
            "agent_bbbbbbbb",
            "head-b",
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        ),
    ] {
        store
            .work_status_test_insert_head_scope(scope_ref, 1, agent, session)
            .unwrap();
    }
    let owner_a = resolve_owner(
        &store,
        Some(&head_stamp(
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            1,
            "agent_aaaaaaaa",
        )),
        &json!({}),
    )
    .unwrap();
    assert_eq!(owner_a, "agent_aaaaaaaa");
    let reply_a = reply_for(&store, &owner_a, 10_000);
    let ids_a: Vec<String> = reply_a["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["work_id"].as_str().unwrap().to_string())
        .collect();
    assert!(ids_a.contains(&"wi_bg_broca".to_string()));
    assert!(!ids_a.contains(&"wi_bg_foreign".to_string()));
    let owner_b = resolve_owner(
        &store,
        Some(&head_stamp(
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            1,
            "agent_bbbbbbbb",
        )),
        &json!({}),
    )
    .unwrap();
    let reply_b = reply_for(&store, &owner_b, 10_000);
    let ids_b: Vec<String> = reply_b["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["work_id"].as_str().unwrap().to_string())
        .collect();
    assert!(ids_b.contains(&"wi_bg_foreign".to_string()));
    assert!(!ids_b.contains(&"wi_bg_broca".to_string()));
}

#[test]
fn everyone_else_is_refused() {
    let store = fresh_store("work-status-refused");
    seed_two_agents(&store);
    // No scope at all.
    assert!(resolve_owner(&store, None, &json!({})).is_err());
    // A worker scope, even for the same agent, is not a head.
    let worker: subc_protocol::scope::ScopeStamp = serde_json::from_value(json!({
        "owner": {"kind": "reserved", "module_id": prefrontal_core::MODULE_ID},
        "ref": "cccccccccccccccccccccccccccccccc",
        "scope_epoch": 1,
        "kind": "worker",
        "attributes": {},
        "owner_authorized": true,
    }))
    .unwrap();
    assert!(resolve_owner(&store, Some(&worker), &json!({})).is_err());
}

#[test]
fn each_state_maps_from_the_shared_predicates() {
    let store = fresh_store("work-status-states");
    store.work_status_test_seed_states().unwrap();
    let now = 1000 + 16 * 60_000;
    // Idle needs a live Idle candidacy for its session; every other state is
    // decided from durable rows alone.
    let mut candidacy = HashMap::new();
    candidacy.insert(
        "session-bg_idle".to_string(),
        SessionCandidacy::new(now, "opencode".into(), None),
    );
    candidacy.get_mut("session-bg_idle").unwrap().last_status = CanonicalStatus::Idle;
    candidacy
        .get_mut("session-bg_idle")
        .unwrap()
        .last_activity_ms = 1000;
    let reply = reply(
        Inputs {
            store: store.as_ref(),
            candidacy: &candidacy,
            now,
        },
        "agent_state",
        json!({}),
    )
    .unwrap();
    assert_eq!(reply["generated_at_ms"], now);
    let by_id = |id: &str| {
        reply["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["work_id"] == id)
            .unwrap_or_else(|| panic!("missing {id}: {}", reply["items"]))
            .clone()
    };
    assert_eq!(by_id("wi_running")["state"], "running");
    assert_eq!(by_id("wi_running")["kind"], "standalone");
    assert_eq!(by_id("wi_asking")["state"], "waiting_on_ask");
    assert_eq!(by_id("wi_asking")["pending_ask_id"], "ask_state_open");
    assert_eq!(by_id("wi_asking")["pending_ask_age_ms"], now - 1500);
    assert_eq!(by_id("wi_paused")["state"], "paused");
    assert_eq!(by_id("wi_queued")["state"], "queued");
    assert_eq!(by_id("wi_queued")["kind"], "slice");
    assert_eq!(by_id("wi_queued")["campaign_id"], "ct_state");
    assert_eq!(by_id("wi_delivered")["state"], "delivered_unsettled");
    assert_eq!(by_id("wi_delivered")["delivered_at_ms"], 2000);
    assert_eq!(by_id("wi_idle")["state"], "idle");
    assert!(by_id("wi_idle")["idle_since_ms"].as_i64().is_some());
    for item in reply["items"].as_array().unwrap() {
        for forbidden in [
            "transcript",
            "prompt",
            "brief",
            "diff",
            "file_content",
            "tool_output",
        ] {
            assert!(
                item.get(forbidden).is_none(),
                "{} carries no {forbidden}",
                item["work_id"]
            );
        }
    }
}

#[test]
fn work_status_keeps_a_worker_running_when_broca_has_an_active_run() {
    use crate::llm_runner_consumer::LlmRunnerRunState;
    use prefrontal_core::manager::ManagerTaskStore;

    let store = fresh_store("work-status-active-broca");
    store.work_status_test_seed_states().unwrap();
    let now = 1000 + 16 * 60_000;
    let mut observation = SessionCandidacy::new(now, "opencode".into(), None);
    observation.last_status = CanonicalStatus::Idle;
    observation.last_activity_ms = 1000;
    let candidacy = HashMap::from([("session-bg_idle".into(), observation)]);

    let active = LlmRunnerRunState {
        active_run_id: Some("run-live".into()),
        ..Default::default()
    };
    let queued = LlmRunnerRunState {
        queued_send_ids: vec!["send-queued".into()],
        ..Default::default()
    };
    for (run, expected) in [
        (active, "running"),
        (queued, "running"),
        (LlmRunnerRunState::default(), "idle"),
    ] {
        store
            .set_task_substrate_run_json(
                "bg_idle",
                Some(&serde_json::to_string(&run).unwrap()),
                now,
            )
            .unwrap();
        let task = store.get_task("bg_idle").unwrap().unwrap();
        let hydrated = crate::work_run_state::parse_llm_runner_run_state(&task);
        assert_eq!(hydrated.active_run_id, run.active_run_id);
        assert_eq!(hydrated.queued_send_ids, run.queued_send_ids);

        let reply = reply(
            Inputs {
                store: &store,
                candidacy: &candidacy,
                now,
            },
            "agent_state",
            json!({}),
        )
        .unwrap();
        let item = reply["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["work_id"] == "wi_idle")
            .unwrap();
        assert_eq!(
            item["state"], expected,
            "work status disagrees with the persisted run: {item}"
        );
    }
}

#[test]
fn work_status_projects_idle_flags_without_decoding_retained_runs() {
    use crate::task_lifecycle::RUN_STATE_PARSES;

    let store = fresh_store("work-status-run-flags");
    store.work_status_test_seed_states().unwrap();
    let now = 1000 + IDLE_MASON_MS + 1;
    let mut observation = SessionCandidacy::new(now, "opencode".into(), None);
    observation.last_status = CanonicalStatus::Idle;
    observation.last_activity_ms = 3000;
    let candidacy = HashMap::from([("session-bg_idle".into(), observation)]);
    let history = json!({"send-old": {
        "send_id": "send-old", "request": {"prompt": "a".repeat(256 * 1024)}
    }});
    let legacy = |active, queued| {
        json!({"active_run_id": active, "queued_send_ids": queued, "send_requests": history})
            .to_string()
    };
    let active = legacy(json!("run-old"), json!([]));
    let queued = legacy(Value::Null, json!(["send-queued"]));
    let empty = legacy(Value::Null, json!([]));
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE manager_task SET substrate_run_json=?1
             WHERE background_task_id IN ('bg_delivered','bg_paused','bg_running')",
                [&active],
            )?;
            c.execute_batch(
                "UPDATE manager_task SET completed_at=2000 WHERE background_task_id='bg_paused';
             UPDATE manager_task SET task_state='completing',completed_at=2000
              WHERE background_task_id='bg_running';",
            )
        })
        .unwrap();

    for (run, overlay, scan, flags, expected) in [
        (empty.as_str(), None, None, (false, false), "idle"),
        (&active, None, None, (true, false), "running"),
        (&active, Some("{}"), None, (false, false), "idle"),
        (&active, Some("[]"), None, (true, false), "running"),
        (
            &empty,
            Some(r#"{"active_run_id":"observed"}"#),
            None,
            (true, false),
            "running",
        ),
        (&queued, Some("{}"), None, (false, true), "running"),
        ("{", None, None, (false, false), "idle"),
        (
            r#"{"active_run_id":"run-old","queued_send_ids":[8]}"#,
            None,
            None,
            (false, false),
            "idle",
        ),
        (
            r#"{"active_run_id":8,"queued_send_ids":["send-queued"]}"#,
            None,
            None,
            (false, false),
            "idle",
        ),
        (
            &active,
            None,
            Some(r#"{"queued_send_ids":["archived-send"]}"#),
            (false, true),
            "running",
        ),
    ] {
        store.with_board_write_for_test(|c| {
            c.execute(
                "UPDATE manager_task SET substrate_run_json=?1, substrate_run_scan_json=?2,
                 substrate_run_archive_sha256=CASE WHEN ?2 IS NOT NULL THEN 'fixture-digest' END
                 WHERE background_task_id='bg_idle'",
                rusqlite::params![run, scan],
            )?;
            c.execute("DELETE FROM manager_task_run_heartbeat WHERE background_task_id='bg_idle'", [])?;
            if let Some(overlay) = overlay {
                c.execute(
                    "INSERT INTO manager_task_run_heartbeat(background_task_id,run_observation_json,time_updated)
                     VALUES('bg_idle',?1,1000)",
                    [overlay],
                )?;
            }
            Ok(())
        }).unwrap();
        for candidate in store.work_status_candidates("agent_state").unwrap() {
            let actual = (candidate.run_active, candidate.run_queued);
            match candidate.work_id.as_str() {
                "wi_idle" => assert_eq!(actual, flags, "overlay={overlay:?}, scan={scan:?}"),
                "wi_paused" | "wi_running" | "wi_delivered" => assert_eq!(actual, (false, false)),
                _ => {}
            }
        }
        let render = |params| {
            let before = RUN_STATE_PARSES.with(std::cell::Cell::get);
            let result = reply(
                Inputs {
                    store: &store,
                    candidacy: &candidacy,
                    now,
                },
                "agent_state",
                params,
            )
            .unwrap();
            assert_eq!(RUN_STATE_PARSES.with(std::cell::Cell::get) - before, 0);
            result
        };
        let full = render(Value::Null);
        let items = full["items"].as_array().unwrap();
        let states: Vec<_> = items
            .iter()
            .map(|item| {
                (
                    item["work_id"].as_str().unwrap(),
                    item["state"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            states,
            [
                ("wi_idle", expected),
                ("wi_asking", "waiting_on_ask"),
                ("wi_delivered", "delivered_unsettled"),
                ("wi_paused", "ended"),
                ("wi_queued", "queued"),
                ("wi_running", "running"),
            ]
        );
        let limited = render(json!({"limit": 1}));
        assert_eq!(limited["items"], json!([items[0]]));
        assert_eq!(limited["truncated"], true);
    }
}

#[test]
fn work_status_does_not_end_an_execution_at_its_completion_claim() {
    use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};

    let store = fresh_store("work-status-completing");
    store.work_status_test_seed_states().unwrap();
    let task = store.get_task("bg_running").unwrap().unwrap();
    assert!(matches!(
        store
            .claim_completing(
                "bg_running",
                &TaskStateUpdate {
                    task_state: Some("completing".into()),
                    status_snapshot: Some("running".into()),
                    completed_at: Some(2000),
                    ..Default::default()
                },
                task.row_version,
                1999,
                2000,
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. },
    ));
    assert!(store.get_result("bg_running").unwrap().is_none());

    let reply = reply_for(&store, "agent_state", 2100);
    let item = reply["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["work_id"] == "wi_running")
        .unwrap();
    assert_eq!(
        item["state"], "running",
        "completion is still in progress: {item}"
    );
}

/// An open item whose latest execution has ended never reads `running`, whether
/// the execution was cancelled, errored or completed. A finalized delivery may
/// read `delivered_unsettled`; the unsettled check must not require an
/// unfinalized execution.
#[test]
fn an_ended_execution_reads_ended_or_delivered_never_running() {
    let store = fresh_store("work-status-ended");
    store.work_status_test_seed_ended().unwrap();
    let now = 1_000_000;
    let reply = reply_for(&store, "agent_ended", now);
    let by_id = |id: &str| {
        reply["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["work_id"] == id)
            .unwrap_or_else(|| panic!("missing {id}: {}", reply["items"]))
            .clone()
    };

    let cancelled = by_id("wi_cancelled");
    assert_eq!(cancelled["state"], "ended", "{cancelled}");
    assert_eq!(cancelled["ended_reason"], "cancelled");
    assert_eq!(cancelled["ended_at_ms"], 1200);
    assert!(cancelled.get("delivered_at_ms").is_none());

    let error = by_id("wi_error");
    assert_eq!(error["state"], "ended", "{error}");
    assert_eq!(error["ended_reason"], "launch_unbound_timeout");
    assert_eq!(error["ended_at_ms"], 1400);

    let bare = by_id("wi_bare");
    assert_eq!(
        bare["state"], "ended",
        "completed without a declaration: {bare}"
    );
    assert_eq!(bare["ended_reason"], "completed");

    let declared = by_id("wi_declared");
    assert_eq!(declared["state"], "delivered_unsettled", "{declared}");
    assert_eq!(declared["delivered_at_ms"], 2000);
    assert!(declared.get("ended_reason").is_none());

    // A revived item reads its newest execution, which is still running; the
    // older cancelled execution does not end it.
    let revived = by_id("wi_revived");
    assert_eq!(revived["state"], "running", "{revived}");
    assert!(revived.get("ended_reason").is_none());

    for item in reply["items"].as_array().unwrap() {
        if item["work_id"] != "wi_revived" {
            assert_ne!(item["state"], "running", "{item}");
        }
    }
}

/// The pinned sample is what `work_status::reply` returns for its fixture:
/// the live reply equals the file member for member (the file's key order is
/// for readers; JSON object equality ignores it), and the file's bytes match
/// `SHA256SUMS`.
#[test]
fn work_status_sample_matches_the_live_reply() {
    let store = fresh_store("work-status-vector");
    store.work_status_test_seed_vector().unwrap();
    let live = reply_for(&store, "agent_vector", 1_700_000_000_000);
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/work-status-v1/reply.json");
    let bytes = std::fs::read(&path).expect("the pinned work.status sample exists");
    let pinned: Value = serde_json::from_slice(&bytes).expect("the sample is JSON");
    assert_eq!(
        live,
        pinned,
        "live reply:\n{}",
        serde_json::to_string_pretty(&live).unwrap()
    );
}

/// The pinned sample reply keeps its shape and hash: a reader can trust the
/// documented fields, and the hash proves the file was not edited by hand
/// without updating its checksum.
#[test]
fn work_status_sample_matches_shape_and_hash() {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/work-status-v1/reply.json");
    let bytes = std::fs::read(&root).expect("the pinned work.status sample exists");
    let reply: Value = serde_json::from_slice(&bytes).expect("the sample is JSON");
    assert!(reply["generated_at_ms"].as_i64().is_some());
    let items = reply["items"].as_array().expect("items is a list");
    assert!(!items.is_empty());
    assert!(reply.get("truncated").and_then(Value::as_bool).is_some());
    for item in items {
        for required in [
            "work_id",
            "title",
            "kind",
            "state",
            "started_at_ms",
            "last_activity_ms",
        ] {
            assert!(item.get(required).is_some(), "{item} carries {required}");
        }
        assert!(matches!(
            item["kind"].as_str(),
            Some("standalone" | "slice")
        ));
        assert!(matches!(
            item["state"].as_str(),
            Some(
                "running"
                    | "waiting_on_ask"
                    | "idle"
                    | "paused"
                    | "queued"
                    | "delivered_unsettled"
                    | "ended"
            )
        ));
        if item["state"] == "ended" {
            assert!(item["ended_reason"].as_str().is_some(), "{item}");
            assert!(item["ended_at_ms"].as_i64().is_some(), "{item}");
        }
        if item["kind"] == "slice" {
            assert!(
                item["campaign_id"].as_str().is_some(),
                "{item} names its campaign"
            );
        }
        for forbidden in [
            "transcript",
            "prompt",
            "brief",
            "diff",
            "file_content",
            "tool_output",
        ] {
            assert!(
                item.get(forbidden).is_none(),
                "{item} carries no {forbidden}"
            );
        }
    }
    let sums = std::fs::read_to_string(root.parent().unwrap().join("SHA256SUMS"))
        .expect("SHA256SUMS exists");
    let expected = format!("{}  reply.json\n", sha256_hex(&bytes));
    assert_eq!(sums, expected, "the sample hash matches its checksum file");
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}

/// The owner-filtered read must stay proportional to the owner's rows, not to
/// the ledger: the plan searches the two new owner indexes instead of
/// scanning tasks or work items.
#[test]
fn work_status_query_is_indexed_per_owner() {
    let store = fresh_store("work-status-index");
    seed_two_agents(&store);
    let plan: Vec<String> = store
        .work_status_explain_for_tests("agent_aaaaaaaa")
        .unwrap();
    let detail = plan.join("\n");
    for index in [
        "manager_task_work_status_owner_idx",
        "work_items_work_status_owner_idx",
    ] {
        assert!(
            plan.iter()
                .any(|line| line.contains("SEARCH ") && line.contains(index)),
            "missing indexed search {index}:\n{detail}"
        );
    }
    for table in ["manager_task", "work_items"] {
        assert!(
            !plan.iter().any(|line| line == &format!("SCAN {table}")),
            "full-table scan {table}:\n{detail}"
        );
    }
}

/// A scratch repository with an empty base commit and one commit after it, as a task
/// worktree whose branch has its own commit. Returns the repository and the base SHA.
fn committed_worktree(label: &str) -> (prefrontal_core_store::ScratchDir, String, i64) {
    let repo = prefrontal_core_store::ScratchDir::new(label);
    let git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(repo.path())
            .args([
                "-c",
                "user.email=work-status@example.invalid",
                "-c",
                "user.name=work-status",
                "-c",
                "commit.gpgsign=false",
            ])
            .args(args)
            .output()
            .expect("git runs");
        assert!(out.status.success(), "git {args:?}: {out:?}");
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    };
    git(&["init", "-q"]);
    git(&["commit", "-q", "--allow-empty", "-m", "base"]);
    let base = git(&["rev-parse", "HEAD"]);
    std::fs::write(repo.join("work.rs"), "fn work() {}\n").unwrap();
    git(&["add", "work.rs"]);
    git(&["commit", "-q", "-m", "work"]);
    let committed_at = git(&["log", "-1", "--format=%ct"]).parse::<i64>().unwrap() * 1_000;
    (repo, base, committed_at)
}

#[test]
fn commit_times_are_read_only_for_returned_items_and_without_a_file_scan() {
    let store = fresh_store("work-status-commit-reads");
    seed_two_agents(&store);
    let mut repos = Vec::new();
    for task in ["bg_broca", "bg_native"] {
        let (repo, base, committed_at) = committed_worktree(&format!("work-status-repo-{task}"));
        let path = repo.path().to_string_lossy().into_owned();
        let worktree =
            json!({"path": path, "branch": "main", "baseSha": base, "repoRoot": path}).to_string();
        store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE manager_task SET worktree_json=?1 WHERE background_task_id=?2",
                    [worktree.as_str(), task],
                )
            })
            .unwrap();
        repos.push((repo, committed_at));
    }
    let reads = crate::task_lifecycle::worker_visibility::git_reads_on_this_thread;
    let candidacy = empty_candidacy();
    let before = reads();
    let reply = reply(
        Inputs {
            store: store.as_ref(),
            candidacy: &candidacy,
            now: 10_000,
        },
        "agent_aaaaaaaa",
        json!({"limit": 1}),
    )
    .expect("the owner's open work reads");
    let items = reply["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{reply}");
    assert_eq!(items[0]["work_id"], "wi_bg_broca", "newest activity first");
    assert_eq!(items[0]["last_commit_at_ms"], json!(repos[0].1));
    let after = reads();
    assert_eq!(
        (after.0 - before.0, after.1 - before.1),
        (1, 0),
        "one commit read for the one returned item, and no worktree file scan"
    );
    let full = reply_for(&store, "agent_aaaaaaaa", 10_000);
    let native = full["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["work_id"] == "wi_bg_native")
        .expect("the second item is listed without a limit");
    assert_eq!(native["last_commit_at_ms"], json!(repos[1].1));
}
