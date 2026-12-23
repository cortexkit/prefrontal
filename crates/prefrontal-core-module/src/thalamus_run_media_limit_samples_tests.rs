use serde_json::Value;

pub(crate) struct Sample {
    pub harness: &'static str,
    pub status: &'static [u8],
    pub result: &'static [u8],
    pub finished: &'static [u8],
}

macro_rules! capture {
    ($harness:literal, $kind:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/run-media-limit-v1/",
            $harness,
            "-run-",
            $kind,
            ".json"
        ))
    };
}

macro_rules! sample {
    ($harness:literal) => {
        Sample {
            harness: $harness,
            status: capture!($harness, "status"),
            result: capture!($harness, "result"),
            finished: capture!($harness, "finished"),
        }
    };
}

pub(crate) const SAMPLES: &[Sample] =
    &[sample!("opencode2"), sample!("pi"), sample!("claude-code")];

pub(crate) const CODE: &str = "media_limit_exceeded";
pub(crate) const MESSAGE: &str = "the model request exceeds a media limit";

impl Sample {
    pub(crate) fn body(&self, kind: &str, bytes: &[u8]) -> Value {
        serde_json::from_slice(bytes)
            .unwrap_or_else(|e| panic!("{}-run-{kind}.json: {e}", self.harness))
    }
}

#[test]
fn thalamus_run_media_limit_typed_errors_allow_additive_detail() {
    use cortexkit_role_llm_runner::run::{RunResult, RunStatus};

    for sample in SAMPLES {
        let status: RunStatus = serde_json::from_slice(sample.status)
            .unwrap_or_else(|e| panic!("{}-run-status.json: {e}", sample.harness));
        let result: RunResult = serde_json::from_slice(sample.result)
            .unwrap_or_else(|e| panic!("{}-run-result.json: {e}", sample.harness));
        for error in [status.error.unwrap(), result.error.unwrap()] {
            assert_eq!(error.class, "permanent", "{}", sample.harness);
            assert_eq!(error.provider_code, CODE, "{}", sample.harness);
            assert_eq!(error.message, MESSAGE, "{}", sample.harness);
        }
    }
}
