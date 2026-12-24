//! Producer captures for additive rich-UI stamps on read and subscription surfaces.

use serde_json::{json, Value};

macro_rules! samples {
    ($($name:literal),+ $(,)?) => {
        pub const SAMPLES: &[(&str, &[u8])] = &[$(
            ($name, include_bytes!(concat!("../../../test-vectors/broca-rich-ui-stamp-v1/", $name))),
        )+];
    };
}

samples!(
    "run_started.json",
    "session.head.json",
    "session.history.json",
    "session.read.default.json",
    "session.read.opt-in.json"
);

pub fn bytes(name: &str) -> &'static [u8] {
    SAMPLES.iter().find(|(file, _)| *file == name).unwrap().1
}

pub fn reply(name: &str) -> Value {
    serde_json::from_slice(bytes(name)).unwrap()
}

pub fn read_answers() -> impl Iterator<Item = (&'static str, Value)> {
    ["session.read.default.json", "session.read.opt-in.json"]
        .into_iter()
        .map(|name| (name, reply(name)["result"].clone()))
}

pub fn stamp() -> Value {
    json!({"catalog_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "dialect":"1.0"})
}

pub fn assert_messages(messages: &[prefrontal_core::manager::canonical::CanonicalMessage]) {
    use prefrontal_core::manager::canonical::CanonicalPart;
    assert_eq!(messages.len(), 2);
    assert!(matches!(&messages[0].parts[..], [CanonicalPart::Text { text }] if text == "hello"));
    assert!(
        matches!(&messages[1].parts[..], [CanonicalPart::Text { text }, CanonicalPart::TurnEnd { .. }] if text == "answer")
    );
}

#[test]
fn rich_ui_stamp_captures_match_producer_digests_and_field_placement() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-rich-ui-stamp-v1/SHA256SUMS");
    assert_eq!(SAMPLES.len(), 5);
    assert_eq!(sums.lines().count(), SAMPLES.len());
    for (name, bytes) in SAMPLES {
        assert!(
            sums.lines()
                .any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))),
            "{name}"
        );
    }
    let mut opted = reply("session.read.opt-in.json");
    assert_eq!(opted["result"]["messages"][1]["rich_ui"], stamp());
    opted["result"]["messages"][1]
        .as_object_mut()
        .unwrap()
        .remove("rich_ui");
    assert_eq!(opted, reply("session.read.default.json"));
    let history = reply("session.history.json");
    assert!(history["result"]["messages"][0]["row"]
        .get("rich_ui")
        .is_none());
    assert_eq!(history["result"]["messages"][1]["row"]["rich_ui"], stamp());
    assert_eq!(
        reply("session.head.json")["result"]["last_run_rich_ui"],
        stamp()
    );
    let frame = reply("run_started.json");
    assert_eq!(frame["event"]["rich_ui"], stamp());
    assert!(frame["unit"].get("rich_ui").is_none());
}
