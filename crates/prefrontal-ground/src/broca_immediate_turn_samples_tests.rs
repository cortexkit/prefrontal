use serde_json::{json, Value};
use std::path::Path;

const ROOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/broca-reader-checks/immediate-turn-receipt-v1"
);

pub struct Sample {
    pub file: String,
    pub method: &'static str,
    pub bytes: Vec<u8>,
    pub run_id: &'static str,
    pub finished: bool,
    pub delivery: Value,
}

impl Sample {
    pub fn body(&self) -> Value {
        cortexkit_role_llm_runner::wire::read_reply(&self.bytes)
            .unwrap_or_else(|error| panic!("{}: {error:?}", self.file))
    }
}

pub fn samples() -> impl Iterator<Item = Sample> {
    [
        (
            "idle-start",
            "run-sid-yDU7RdGmyXwXuPdn8zNks2",
            json!(["steer", "idle_start"]),
        ),
        (
            "interrupt",
            "run-sid-WMKG9fPTUAOFJ3kzJtUko5",
            json!("interrupt"),
        ),
        ("plain", "run-sid-q1mWuHJ1kV2aOiJfpKyTi2", Value::Null),
    ]
    .into_iter()
    .flat_map(|(form, run_id, delivery)| {
        [
            ("initial", "session.send"),
            ("active", "session.send"),
            ("active", "session.send_status"),
            ("finished", "session.send"),
            ("finished", "session.send_status"),
            ("restarted", "session.send"),
            ("restarted", "session.send_status"),
        ]
        .into_iter()
        .map(move |(stage, method)| {
            let file = format!("{form}.{stage}.{method}.json");
            let bytes = std::fs::read(Path::new(ROOT).join(&file))
                .unwrap_or_else(|error| panic!("{file}: {error}"));
            Sample {
                file,
                method,
                bytes,
                run_id,
                finished: matches!(stage, "finished" | "restarted"),
                delivery: delivery.clone(),
            }
        })
    })
}
