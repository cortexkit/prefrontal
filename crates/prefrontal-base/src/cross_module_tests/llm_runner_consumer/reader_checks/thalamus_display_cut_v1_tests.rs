use crate::llm_runner_consumer::reader_checks::thalamus_display_cut_v1_tests::{
    envelope, manifest_entries, result_parts, sample, HISTORY,
};
use crate::runner_head::RunnerHeadPort;
use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
use cortexkit_role_llm_runner::wire::read_reply;
use serde_json::{json, Value};

struct HistoryPort(Vec<u8>);

#[async_trait::async_trait]
impl RunnerHeadPort for HistoryPort {
    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        assert_eq!(method, HISTORY);
        assert_eq!(params["form"], "display");
        assert_eq!(params["from_ordinal"], 1);
        Ok(read_reply(&self.0).unwrap())
    }
}

#[tokio::test]
async fn diagnostics_pair_each_result_with_its_call_and_keep_the_served_text() {
    let manifest = String::from_utf8(sample("SHA256SUMS")).unwrap();
    for (_, name) in manifest_entries(&manifest) {
        let body = sample(name);
        let captured: Value = serde_json::from_slice(&body).unwrap();
        let [(entry, index, result)] = result_parts(&captured)
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        let port = HistoryPort(envelope(&body));
        let scan = RunnerSource {
            session_id: name.into(),
            source_key: name.into(),
            port: &port,
            max_bytes: 64 * 1024,
        }
        .scan(json!({"next_ordinal": 1}), 16)
        .await
        .unwrap_or_else(|error| panic!("{name}: {error}"));

        assert_eq!(scan.rows.len(), 1, "{name}: diagnostics result count");
        let row = &scan.rows[0];
        let mid = entry["mid"].as_str().unwrap();
        assert_eq!(row.id, format!("{mid}:{index}"), "{name}");
        assert_eq!(row.tool, "probe_no_properties", "{name}");
        assert_eq!(row.text, result["content"].as_str().unwrap(), "{name}");
        assert_eq!(row.time_ms, entry["written_at"].as_i64().unwrap(), "{name}");
        let last = captured["messages"].as_array().unwrap().last().unwrap();
        assert_eq!(
            scan.cursor["next_ordinal"],
            last["ordinal"].as_u64().unwrap() + 1,
            "{name}"
        );
        assert_eq!(scan.cursor["calls"], json!({}), "{name}");
        assert!(!scan.reset, "{name}");
    }
}
