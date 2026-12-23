//! Reader check for Model Runner's `session.head` cut replies.
//!
//! The runner now serves heads with a `cut` member (mid, digest, written_at)
//! and a moved `first_ordinal` once a compaction marker hides entries from the
//! model. Reads still serve the whole transcript from ordinal 1: `first_ordinal`
//! only limits the model's view. Every prefrontal `session.head` decoder must
//! accept the new member, and none may treat `first_ordinal` as history start.

use crate::llm_runner_consumer::{decode_head_reply, parse_envelope};
use serde_json::Value;
use std::path::Path;

macro_rules! head_cut_sample {
    ($name:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-head-cut-v1/",
            $name
        ))
    };
}

struct HeadCutSample {
    name: &'static str,
    bytes: &'static [u8],
    first_ordinal: u64,
    last_ordinal: u64,
    cut: bool,
}

const SAMPLES: &[HeadCutSample] = &[
    HeadCutSample {
        name: "no-view.json",
        bytes: head_cut_sample!("no-view.json"),
        first_ordinal: 1,
        last_ordinal: 2,
        cut: false,
    },
    HeadCutSample {
        name: "before-cut.json",
        bytes: head_cut_sample!("before-cut.json"),
        first_ordinal: 1,
        last_ordinal: 6,
        cut: false,
    },
    HeadCutSample {
        name: "after-cut.json",
        bytes: head_cut_sample!("after-cut.json"),
        first_ordinal: 3,
        last_ordinal: 6,
        cut: true,
    },
    HeadCutSample {
        name: "advanced-cut.json",
        bytes: head_cut_sample!("advanced-cut.json"),
        first_ordinal: 5,
        last_ordinal: 6,
        cut: true,
    },
    HeadCutSample {
        name: "import-without-marker.json",
        bytes: head_cut_sample!("import-without-marker.json"),
        first_ordinal: 1,
        last_ordinal: 8,
        cut: false,
    },
];

fn head_value(sample: &HeadCutSample) -> Value {
    parse_envelope("session.head", sample.bytes)
        .unwrap_or_else(|error| panic!("{}: {error}", sample.name))
}

#[test]
fn cut_bundle_matches_checksums() {
    use sha2::{Digest, Sha256};

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/broca-head-cut-v1");
    let manifest = std::fs::read(root.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "425974856ee534218eec1c2fb698c853ac09c26a7e9821cee7ced0299f33346e"
    );
    let lines = std::str::from_utf8(&manifest)
        .unwrap()
        .lines()
        .collect::<Vec<_>>();
    assert_eq!(lines.len(), SAMPLES.len());
    for line in lines {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
    }
}

#[test]
fn every_head_decoder_accepts_cut_replies() {
    use crate::entorhinal_sessions::{broca_head_finished, session_released, BrocaSessionEndState};

    for sample in SAMPLES {
        // The role crate's envelope reader: the first gate every reply passes.
        let head = head_value(sample);
        let wire: Value = cortexkit_role_llm_runner::wire::read_reply(sample.bytes)
            .unwrap_or_else(|error| panic!("{}: {error}", sample.name));
        assert_eq!(head, wire, "{}", sample.name);

        // The consumer's typed check behind `session_head` and the sidekick
        // lane fetch: it validates but keeps the whole answer, cut included.
        let decoded = decode_head_reply(head.clone())
            .unwrap_or_else(|error| panic!("{}: {error}", sample.name));
        assert_eq!(decoded, head, "{}", sample.name);

        // The typed HeadMeta decode shared by the say reply tags (say/), the
        // runner-head history read (runner_head_runtime.rs) and the residence
        // flip (residence_flip.rs): unknown members stay readable.
        let typed: cortexkit_role_llm_runner::read::HeadMeta = serde_json::from_value(head.clone())
            .unwrap_or_else(|error| panic!("decode {}: {error}", sample.name));
        assert_eq!(typed.history_version, 1, "{}", sample.name);
        assert!(!typed.incarnation.is_empty(), "{}", sample.name);
        assert_eq!(
            typed.first_ordinal,
            Some(sample.first_ordinal),
            "{}",
            sample.name
        );
        assert_eq!(
            typed.last_ordinal,
            Some(sample.last_ordinal),
            "{}",
            sample.name
        );
        assert_eq!(typed.cut.is_some(), sample.cut, "{}", sample.name);
        if sample.cut {
            let cut = typed.cut.as_ref().unwrap();
            assert!(!cut.mid.is_empty(), "{}", sample.name);
            assert!(!cut.digest.is_empty(), "{}", sample.name);
        }
        // The sidekick lane completeness rule: a from-ordinal-1 window is
        // complete against the head whatever `first_ordinal` or `cut` says.
        crate::manager_runtime::sidekick_lanes_runtime::check_contract_0085_head_completeness(
            &head,
        );

        // The entorhinal finished/release readers see completed runs through
        // the cut; no sample is a release.
        assert_eq!(
            broca_head_finished(&head).unwrap(),
            BrocaSessionEndState::Finished,
            "{}",
            sample.name
        );
        assert_eq!(session_released(&head), None, "{}", sample.name);
    }
}

#[test]
fn cut_does_not_change_history_identity() {
    // The say reply-link guard keys tags on history version plus incarnation
    // only. A cut hides entries from the model without rewriting history, so
    // the head before the cut and the head after it stamp identically.
    let before = SAMPLES
        .iter()
        .find(|sample| sample.name == "before-cut.json")
        .unwrap();
    let after = SAMPLES
        .iter()
        .find(|sample| sample.name == "after-cut.json")
        .unwrap();
    let before: cortexkit_role_llm_runner::read::HeadMeta =
        serde_json::from_value(head_value(before)).unwrap();
    let after: cortexkit_role_llm_runner::read::HeadMeta =
        serde_json::from_value(head_value(after)).unwrap();
    assert!(before.cut.is_none());
    assert!(after.cut.is_some());
    assert_eq!(before.history_version, after.history_version);
    assert_eq!(before.incarnation, after.incarnation);
    assert_eq!(before.first_ordinal, Some(1));
    assert_eq!(after.first_ordinal, Some(3));
}
