//! Read-only compatibility rehearsal against an operator-provided VACUUM copy.
//! The evidence contains only counts and digests, never persisted row contents.

use prefrontal_core_module::llm_runner_consumer::LlmRunnerRunState;
use prefrontal_core_module::routing_cooldown::{PanelMember, PanelSpare};
use prefrontal_core_module::routing_wire::{BrocaUsageFacts, ProviderOutcome, RunnerModel};

use rusqlite::{Connection, OpenFlags};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Default)]
struct Reading {
    rows: u64,
    decoded: u64,
    rejected: u64,
    digest: Sha256,
}

impl Reading {
    fn typed<T: DeserializeOwned + Serialize>(&mut self, raw: &str) {
        self.rows += 1;
        match serde_json::from_str::<T>(raw) {
            Ok(value) => {
                self.decoded += 1;
                let bytes = serde_json::to_vec(&value).unwrap();
                self.digest.update((bytes.len() as u64).to_le_bytes());
                self.digest.update(bytes);
            }
            Err(error) => {
                self.rejected += 1;
                self.digest.update(b"decode error:");
                self.digest.update(error.to_string().as_bytes());
            }
        }
    }

    fn evidence(self) -> Value {
        json!({"rows":self.rows,"decoded":self.decoded,"rejected":self.rejected,
            "sha256":format!("{:x}",self.digest.finalize())})
    }
}

fn embedded(value: &Value, readings: &mut BTreeMap<String, Reading>) {
    match value {
        Value::Array(values) => {
            for value in values {
                embedded(value, readings);
            }
        }
        Value::Object(values) => {
            if let Some(runner) = values
                .get("runner")
                .filter(|runner| runner.get("provider").is_some() && runner.get("model").is_some())
            {
                readings
                    .entry("embedded.runner".into())
                    .or_default()
                    .typed::<RunnerModel>(&runner.to_string());
            }
            if let Some(provider) = values
                .get("providerOutcome")
                .filter(|provider| provider.is_object())
            {
                readings
                    .entry("embedded.providerOutcome".into())
                    .or_default()
                    .typed::<ProviderOutcome>(&provider.to_string());
            }
            for value in values.values() {
                embedded(value, readings);
            }
        }
        _ => {}
    }
}

#[test]
#[ignore = "requires a read-only VACUUM INTO copy and baseline digest evidence"]
fn prechange_live_store_forms_decode_unchanged() {
    let Some(path) = std::env::var_os("S11_CORE_STORE_COPY") else {
        eprintln!("skipping live-store compatibility: S11_CORE_STORE_COPY is not set");
        return;
    };
    let conn = Connection::open_with_flags(
        &path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .unwrap();
    conn.pragma_update(None, "query_only", true).unwrap();
    assert_eq!(
        conn.query_row("PRAGMA quick_check", [], |row| row.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
    let mut readings = BTreeMap::<String, Reading>::new();
    for (table, column, predicate) in [
        ("manager_task", "routing_json", "1"),
        ("manager_task", "model_json", "1"),
        ("manager_task", "substrate_run_json", "substrate='broca'"),
        ("llm_attempt", "usage_json", "1"),
        ("panel_round", "panel_json", "1"),
        ("panel_round", "runner_up_json", "1"),
        ("panel_round", "selection_meta_json", "1"),
        ("runner_head_binding", "model_json", "1"),
        ("runner_head_binding", "plan_json", "1"),
        ("routing_report_run", "end_json", "1"),
        ("routing_report_run", "usage_json", "1"),
    ] {
        let key = format!("{table}.{column}");
        let mut stmt = conn.prepare(&format!("SELECT {column} FROM {table} WHERE {column} IS NOT NULL AND {predicate} ORDER BY rowid")).unwrap();
        for raw in stmt.query_map([], |row| row.get::<_, String>(0)).unwrap() {
            let raw = raw.unwrap();
            let value: Value = serde_json::from_str(&raw).unwrap();
            embedded(&value, &mut readings);
            let reading = readings.entry(key.clone()).or_default();
            match (table, column) {
                ("manager_task", "substrate_run_json") => reading.typed::<LlmRunnerRunState>(&raw),
                ("llm_attempt", "usage_json") => reading.typed::<BrocaUsageFacts>(&raw),
                ("panel_round", "panel_json") => reading.typed::<Vec<Option<PanelMember>>>(&raw),
                ("panel_round", "runner_up_json") => reading.typed::<Vec<PanelSpare>>(&raw),
                _ => reading.typed::<Value>(&raw),
            }
        }
    }
    let evidence: BTreeMap<_, _> = readings
        .into_iter()
        .map(|(key, reading)| (key, reading.evidence()))
        .collect();
    assert!(
        evidence["manager_task.routing_json"]["rows"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert!(
        evidence["manager_task.substrate_run_json"]["rows"]
            .as_u64()
            .unwrap()
            > 0
    );
    let evidence =
        json!({"provenance":"read-only VACUUM INTO copy; quick_check=ok","readings":evidence});
    if let Ok(output) = std::env::var("S11_CAPTURE_DIGESTS") {
        std::fs::write(output, serde_json::to_vec_pretty(&evidence).unwrap()).unwrap();
    } else {
        let expected = std::env::var("S11_EXPECTED_DIGESTS").expect("S11_EXPECTED_DIGESTS");
        let expected: Value = serde_json::from_slice(&std::fs::read(expected).unwrap()).unwrap();
        assert_eq!(
            evidence, expected,
            "pre-change persistence decoding or serialized bytes changed"
        );
    }
    println!(
        "compatibility readings: {} forms",
        evidence["readings"].as_object().unwrap().len()
    );
}
