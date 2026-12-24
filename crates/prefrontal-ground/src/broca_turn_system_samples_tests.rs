//! Unmodified Broca default replies shared by the production-reader compatibility tests.

use serde_json::Value;

pub const HEADS: &[&str] = &[
    "session-head-owner",
    "session-head-granted-sender",
    "session-head-granted-starter",
    "session-head-ungranted",
    "session-head-planless-owner",
    "session-head-planless-nonowner",
    "session-head-ownerless-legacy",
];
pub const REVISIONS: &[&str] = &["before", "after"];

macro_rules! samples {
    ($($name:literal),+ $(,)?) => {
        pub const SAMPLES: &[(&str, &str, &[u8])] = &[$(
            ("before", $name, include_bytes!(concat!(
                "../../../test-vectors/broca-turn-system-v1/before/", $name, ".response.json"))),
            ("after", $name, include_bytes!(concat!(
                "../../../test-vectors/broca-turn-system-v1/after/", $name, ".response.json"))),
        )+];
    };
}

samples!(
    "role-describe",
    "session-head-owner",
    "session-head-granted-sender",
    "session-head-granted-starter",
    "session-head-ungranted",
    "session-head-planless-owner",
    "session-head-planless-nonowner",
    "session-head-ownerless-legacy",
    "session-send",
);

pub fn bytes(revision: &str, name: &str) -> &'static [u8] {
    SAMPLES
        .iter()
        .find(|(rev, stem, _)| *rev == revision && *stem == name)
        .unwrap()
        .2
}

pub fn reply(revision: &str, name: &str) -> Value {
    cortexkit_role_llm_runner::wire::read_reply(bytes(revision, name)).unwrap()
}

#[test]
fn broca_turn_system_captured_responses_match_sha256sums() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-turn-system-v1/SHA256SUMS");
    assert_eq!(sums.lines().count(), 56);
    assert_eq!(SAMPLES.len(), 18);
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-turn-system-v1");
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
    }
}

#[test]
fn broca_turn_system_pinned_llm_runner_types_accept_default_replies() {
    use cortexkit_role_llm_runner::{
        delivery_order::Mode, describe::RoleDescribe, read::HeadMeta, wire::read_reply,
    };

    for revision in REVISIONS {
        let describe: RoleDescribe = read_reply(bytes(revision, "role-describe")).unwrap();
        let expected = if *revision == "after" {
            vec!["tool_result", "turn_system", "steer", "idle_start"]
        } else {
            vec!["tool_result", "steer", "idle_start"]
        };
        assert_eq!(describe.delivery_order_modes.as_ref().unwrap(), &expected);
        let modes: Vec<Mode> = serde_json::from_value(
            reply(revision, "role-describe")["delivery_order_modes"].clone(),
        )
        .unwrap();
        assert_eq!(
            modes.iter().map(|mode| mode.as_str()).collect::<Vec<_>>(),
            expected
        );
        for name in HEADS {
            let head: HeadMeta = read_reply(bytes(revision, name)).unwrap();
            let raw = reply(revision, name);
            assert_eq!(head.last_ordinal, Some(1), "{revision}/{name}");
            if let Some(sender) = head.sender {
                assert_eq!(serde_json::to_value(&sender).unwrap(), raw["sender"]);
                let owner = matches!(
                    *name,
                    "session-head-owner"
                        | "session-head-planless-owner"
                        | "session-head-ownerless-legacy"
                );
                assert_eq!(sender.owner, owner, "{revision}/{name}");
                assert_eq!(
                    sender.interrupt,
                    *name != "session-head-granted-sender",
                    "{revision}/{name}"
                );
                let modes: Vec<Mode> =
                    serde_json::from_value(raw["sender"]["modes"].clone()).unwrap();
                assert_eq!(modes.contains(&Mode::TurnSystem), *revision == "after");
                let expected: Vec<_> = expected
                    .iter()
                    .copied()
                    .filter(|mode| *mode != "idle_start" || *name != "session-head-granted-sender")
                    .collect();
                assert_eq!(
                    modes.iter().map(|mode| mode.as_str()).collect::<Vec<_>>(),
                    expected,
                    "{revision}/{name}"
                );
            } else {
                assert!(matches!(
                    *name,
                    "session-head-ungranted" | "session-head-planless-nonowner"
                ));
            }
        }
    }
}
