//! Exact Broca response and stream bodies shared by the run-error reader tests.

macro_rules! pair {
    ($surface:literal) => {
        &[
            (
                concat!("before.", $surface, ".json"),
                include_bytes!(concat!(
                    "../../../test-vectors/broca-run-error-cause-v1/before.",
                    $surface,
                    ".json"
                )) as &[u8],
            ),
            (
                concat!("after.", $surface, ".json"),
                include_bytes!(concat!(
                    "../../../test-vectors/broca-run-error-cause-v1/after.",
                    $surface,
                    ".json"
                )) as &[u8],
            ),
        ]
    };
}

pub const STATUS: &[(&str, &[u8])] = pair!("run.status");
pub const RESULT: &[(&str, &[u8])] = pair!("run.result");
pub const SUBSCRIBE_ERROR: &[(&str, &[u8])] = pair!("subscribe-error");

pub fn errors() -> impl Iterator<Item = (&'static str, serde_json::Value)> {
    STATUS
        .iter()
        .chain(RESULT)
        .chain(SUBSCRIBE_ERROR)
        .map(|&(name, bytes)| {
            let body: serde_json::Value = serde_json::from_slice(bytes).expect(name);
            let error = if name.contains("subscribe") {
                &body["unit"]["error"]
            } else {
                &body["result"]["error"]
            };
            assert_eq!(error["class"], "permanent", "{name}");
            assert_eq!(error["provider_code"], "request_invalid", "{name}");
            assert_eq!(error["status"], 400, "{name}");
            if name.starts_with("after.") {
                assert_eq!(error["cause"], "signed_reasoning_rejected", "{name}");
            } else {
                assert!(error.get("cause").is_none(), "{name}");
            }
            (name, error.clone())
        })
}
