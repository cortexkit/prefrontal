use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Pending,
    Active,
    Unknown,
    Delivered,
    NotDelivered,
    RunStatus,
    RunResult,
    RunEnded,
}

pub struct Sample {
    pub set: &'static str,
    pub file: &'static str,
    pub bytes: &'static [u8],
    pub outcome: Outcome,
}

impl Sample {
    pub fn value(&self) -> Value {
        serde_json::from_slice(self.bytes).unwrap()
    }
}

macro_rules! sample {
    ($set:literal, $file:literal, $outcome:ident) => {
        Sample {
            set: $set,
            file: $file,
            bytes: include_bytes!(concat!("../../../test-vectors/", $set, "/", $file)),
            outcome: Outcome::$outcome,
        }
    };
}

pub const SAMPLES: &[Sample] = &[
    sample!(
        "send-answers-early-v1",
        "01-opencode2-send-reply.json",
        Pending
    ),
    sample!("send-answers-early-v1", "02-pi-send-reply.json", Pending),
    sample!(
        "send-answers-early-v1",
        "03-claude-code-send-reply.json",
        Pending
    ),
    sample!("send-unknown-v3", "01-head-send-reply.json", Pending),
    sample!(
        "send-unknown-v3",
        "02-head-send-status-unknown.json",
        Unknown
    ),
    sample!(
        "send-unknown-v3",
        "03-head-send-resend-same-id.json",
        Unknown
    ),
    sample!("send-unknown-v3", "04-steer-send-reply.json", Active),
    sample!(
        "send-unknown-v3",
        "05-steer-send-status-unknown.json",
        Unknown
    ),
    sample!(
        "send-unknown-v3",
        "06-steer-send-resend-same-id.json",
        Unknown
    ),
    sample!(
        "send-unknown-v3",
        "07-head-send-status-pending.json",
        Pending
    ),
    sample!(
        "send-unknown-v3",
        "08-head-send-status-delivered.json",
        Delivered
    ),
    sample!(
        "send-not-delivered-v4",
        "01-send-reply-pending.json",
        Pending
    ),
    sample!(
        "send-not-delivered-v4",
        "02-send-status-not-delivered-handover-failed.json",
        NotDelivered
    ),
    sample!(
        "send-not-delivered-v4",
        "03-send-resend-same-id-not-delivered.json",
        NotDelivered
    ),
    sample!(
        "send-not-delivered-v4",
        "04-run-status-handover-failed.json",
        RunStatus
    ),
    sample!(
        "send-not-delivered-v4",
        "05-run-result-handover-failed.json",
        RunResult
    ),
    sample!(
        "send-not-delivered-v4",
        "06-run-ended-event-handover-failed.json",
        RunEnded
    ),
    sample!(
        "send-not-delivered-v4",
        "07-send-status-not-delivered-withdrawn.json",
        NotDelivered
    ),
];

pub fn sends() -> impl Iterator<Item = &'static Sample> {
    SAMPLES.iter().filter(|sample| {
        !matches!(
            sample.outcome,
            Outcome::RunStatus | Outcome::RunResult | Outcome::RunEnded
        )
    })
}

pub fn pending() -> impl Iterator<Item = &'static Sample> {
    sends().filter(|sample| sample.outcome == Outcome::Pending)
}

pub fn sample(set: &str, prefix: &str) -> Value {
    SAMPLES
        .iter()
        .find(|sample| sample.set == set && sample.file.starts_with(prefix))
        .unwrap()
        .value()
}

#[test]
fn runner_send_early_recorded_bytes_and_manifests_are_pinned() {
    use sha2::{Digest, Sha256};
    for (set, manifest, readme, pin) in [
        (
            "send-answers-early-v1",
            include_str!("../../../test-vectors/send-answers-early-v1/SHA256SUMS"),
            include_bytes!("../../../test-vectors/send-answers-early-v1/README.md").as_slice(),
            "338926e0b02bed7598f1649e29d42d14ad0b060b3becb54b5d97f7c29baf49e1",
        ),
        (
            "send-unknown-v3",
            include_str!("../../../test-vectors/send-unknown-v3/SHA256SUMS"),
            include_bytes!("../../../test-vectors/send-unknown-v3/README.md").as_slice(),
            "fda226827cebb4fce29433e1a52b2af626594b3e95720d17783d2021fdd4d614",
        ),
        (
            "send-not-delivered-v4",
            include_str!("../../../test-vectors/send-not-delivered-v4/SHA256SUMS"),
            include_bytes!("../../../test-vectors/send-not-delivered-v4/README.md").as_slice(),
            "291bec3a4000ab790d895df63e6f5f7f8a0077ad6a4a1d7d1afb74b1be6d97e8",
        ),
    ] {
        assert_eq!(
            format!("{:x}", Sha256::digest(manifest.as_bytes())),
            pin,
            "{set}"
        );
        let files: Vec<_> = SAMPLES
            .iter()
            .filter(|sample| sample.set == set)
            .map(|sample| (sample.file, sample.bytes))
            .chain(std::iter::once(("README.md", readme)))
            .collect();
        assert_eq!(manifest.lines().count(), files.len(), "{set}");
        for (file, bytes) in files {
            let expected = manifest
                .lines()
                .find_map(|line| {
                    let (digest, path) = line.split_once("  ")?;
                    (path == file).then_some(digest)
                })
                .unwrap_or_else(|| panic!("missing pin for {set}/{file}"));
            assert_eq!(
                format!("{:x}", Sha256::digest(bytes)),
                expected,
                "{set}/{file}"
            );
        }
    }
}
