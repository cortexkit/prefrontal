//! Thalamus's recorded refusals of a destination host start on a reverse harness
//! move, kept byte for byte at `test-vectors/harness-move-reverse-1203/` and
//! checked against `SHA256SUMS` by the shared recorded-sample test. The refusal
//! reader is the one the app's switch uses for its host start.

use super::*;

fn sample(name: &str) -> Vec<u8> {
    std::fs::read(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/harness-move-reverse-1203")
            .join(name),
    )
    .unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn sample_json(name: &str) -> Value {
    serde_json::from_slice(&sample(name)).unwrap()
}

#[test]
fn reverse_move_plan_mismatch_refusals_are_classified_as_refused_host_starts() {
    for (file, field) in [
        ("wire/refused-model-mismatch.json", "model"),
        (
            "wire/refused-preset-mismatch.json",
            "plan.compaction_item.preset",
        ),
    ] {
        let recorded = sample_json(file);
        let failure = crate::runner_head_runtime::classify_start_call_error(
            crate::runner_head::OP_HOST_START,
            subc_client_rs::CallError::Module(serde_json::from_value(recorded.clone()).unwrap()),
        );
        // The reader keeps Thalamus's refusal whole and counts it as a refused
        // host start, so nothing started on the destination.
        assert!(failure.host_start_refused, "{file}");
        assert_eq!(failure.error.code, "harness_move_plan_mismatch", "{file}");
        assert_eq!(failure.error.message, recorded["message"], "{file}");
        assert_eq!(
            failure.error.detail,
            Some(json!({ "field": field })),
            "{file}"
        );
    }
}
