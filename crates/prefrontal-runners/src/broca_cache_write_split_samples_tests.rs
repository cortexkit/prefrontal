//! Unmodified Broca serializer bodies shared by cache-write reader checks.
#![cfg(any(test, feature = "test-support"))]

use crate::llm_runner_consumer::BrocaUsage;
use serde_json::Value;

pub struct Sample {
    pub status: &'static [u8],
    pub result: &'static [u8],
}

impl Sample {
    pub fn body(bytes: &[u8]) -> Value {
        serde_json::from_slice(bytes).unwrap()
    }

    pub fn reply(bytes: &[u8]) -> Vec<u8> {
        // Captures are bare answers; the bus adds exactly one `result` envelope.
        [b"{\"result\":".as_slice(), bytes, b"}"].concat()
    }
}

pub struct Pair {
    pub name: &'static str,
    pub complete: bool,
    pub before: Sample,
    pub after: Sample,
}

impl Pair {
    pub fn bodies(&self) -> [(&'static str, &'static [u8], &'static [u8]); 2] {
        [
            ("run.status", self.before.status, self.after.status),
            ("run.result", self.before.result, self.after.result),
        ]
    }

    pub fn expected_usage(&self) -> BrocaUsage {
        BrocaUsage {
            input_tokens: if self.complete { 20 } else { 30 },
            cache_write_tokens: if self.complete { 100 } else { 130 },
            output_tokens: if self.complete { 10 } else { 15 },
            ..BrocaUsage::default()
        }
    }

    pub fn assert_raw_usage(&self, before: Option<&Value>, after: Option<&Value>) {
        let before = before.expect("before body has usage");
        let after = after.expect("after body has usage");
        let mut old_fields = after.clone();
        self.remove_split(&mut old_fields);
        for model in old_fields["by_model"].as_array_mut().unwrap() {
            self.remove_split(model);
        }
        assert_eq!(&old_fields, before, "{}: existing usage fields", self.name);
        let expected = self.expected_usage();
        for usage in std::iter::once(after).chain(after["by_model"].as_array().unwrap()) {
            assert_eq!(
                usage["input_tokens"], expected.input_tokens,
                "{}",
                self.name
            );
            assert_eq!(usage["cache_write_tokens"], expected.cache_write_tokens);
            assert_eq!(usage["output_tokens"], expected.output_tokens);
            assert_eq!(usage["steps"], if self.complete { 2 } else { 3 });
            assert_eq!(usage["unreported_steps"], 0);
        }
        assert_eq!(after["by_model"].as_array().unwrap().len(), 1);
    }

    fn remove_split(&self, usage: &mut Value) {
        let usage = usage.as_object_mut().unwrap();
        let five = usage.remove("cache_write_5m_tokens");
        let hour = usage.remove("cache_write_1h_tokens");
        assert_eq!(
            five,
            self.complete.then(|| Value::from(30)),
            "{}",
            self.name
        );
        assert_eq!(
            hour,
            self.complete.then(|| Value::from(70)),
            "{}",
            self.name
        );
    }
}

macro_rules! sample {
    ($phase:literal, $storage:literal, $case:literal) => {
        Sample {
            status: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/broca-cache-write-split-v1/",
                $phase,
                "/",
                $storage,
                "/",
                $case,
                "/run.status.json"
            )),
            result: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/broca-cache-write-split-v1/",
                $phase,
                "/",
                $storage,
                "/",
                $case,
                "/run.result.json"
            )),
        }
    };
}

macro_rules! pair {
    ($storage:literal, $case:literal, $complete:literal) => {
        Pair {
            name: concat!($storage, "/", $case),
            complete: $complete,
            before: sample!("before", $storage, $case),
            after: sample!("after", $storage, $case),
        }
    };
}

pub const PAIRS: &[Pair] = &[
    pair!("legacy", "complete", true),
    pair!("store", "complete", true),
    pair!("legacy", "incomplete", false),
    pair!("store", "incomplete", false),
];

#[test]
fn cache_write_split_samples_match_serializer_checksums() {
    use sha2::{Digest, Sha256};

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-cache-write-split-v1");
    let checksums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut checked = 0;
    for line in checksums.lines() {
        let (hash, path) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(path)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash, "{path}");
        checked += 1;
    }
    assert_eq!(checked, 25);
}
