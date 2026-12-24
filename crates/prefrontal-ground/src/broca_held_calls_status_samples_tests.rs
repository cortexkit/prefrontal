//! Unmodified producer streams, shared across the subscription reader tests.

macro_rules! samples {
    ($($name:literal),+ $(,)?) => {
        pub const SAMPLES: &[(&str, &[u8])] = &[$(
            ($name, include_bytes!(concat!("../../../test-vectors/broca-held-calls-status-v1/", $name))),
        )+];
    };
}

samples!(
    "before/status-expired-listed-live.jsonl",
    "before/status-expired-listed-replay.jsonl",
    "before/status-expired-settled-live.jsonl",
    "before/status-expired-settled-replay.jsonl",
    "before/status-late-listed-live.jsonl",
    "before/status-late-listed-replay.jsonl",
    "before/status-late-settled-live.jsonl",
    "before/status-late-settled-replay.jsonl",
    "before/status-ordinary-settled-live.jsonl",
    "before/status-ordinary-settled-replay.jsonl",
    "after/status-expired-listed-live.jsonl",
    "after/status-expired-listed-replay.jsonl",
    "after/status-expired-settled-live.jsonl",
    "after/status-expired-settled-replay.jsonl",
    "after/status-late-listed-live.jsonl",
    "after/status-late-listed-replay.jsonl",
    "after/status-late-settled-live.jsonl",
    "after/status-late-settled-replay.jsonl",
    "after/status-ordinary-settled-live.jsonl",
    "after/status-ordinary-settled-replay.jsonl",
);

pub fn frames(bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
    bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
}

#[test]
fn held_calls_status_captures_match_sha256sums_and_wire_contract() {
    use serde_json::Value;
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-held-calls-status-v1/SHA256SUMS");
    assert_eq!(SAMPLES.len(), 20);
    assert_eq!(sums.lines().count(), SAMPLES.len());
    for (name, bytes) in SAMPLES {
        assert!(
            sums.lines()
                .any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))),
            "{name}"
        );
        let mut statuses = Vec::new();
        let mut paused = 0;
        let mut ended = 0;
        let mut last_seq = None;
        for bytes in frames(bytes) {
            let frame: Value = serde_json::from_slice(bytes).unwrap();
            if name.contains("ordinary") {
                assert!(frame.get("held_calls").is_none(), "{name}");
            }
            let seq = frame["seq"].as_u64().unwrap();
            if let Some(last) = last_seq {
                assert_eq!(seq, last + 1, "{name}");
            }
            last_seq = Some(seq);
            match frame["unit"]["type"].as_str() {
                Some("status") => {
                    assert_eq!(frame["kind"], "control", "{name}");
                    assert_eq!(frame["state"], "active", "{name}");
                    assert!(
                        frame["unit"]["run_id"]
                            .as_str()
                            .is_some_and(|id| !id.is_empty()),
                        "{name}"
                    );
                    assert!(frame["cursor"]["wal_seq"].as_u64().is_some(), "{name}");
                    assert!(frame["cursor"]["sub_index"].as_u64().is_some(), "{name}");
                    assert!(frame.get("event").is_none(), "{name}");
                    statuses.push(frame.get("held_calls").map(|calls| {
                        let calls = calls.as_array().unwrap();
                        assert!(!calls.is_empty(), "{name}");
                        calls.clone()
                    }));
                }
                Some("paused") => {
                    assert_eq!(frame["event"]["type"], "run_paused", "{name}");
                    paused += 1;
                }
                Some("run_finished") => ended += 1,
                _ => {}
            }
        }
        let held = !name.contains("ordinary");
        if name.starts_with("after/") && held {
            assert_eq!(paused, 0, "{name}");
            assert!(statuses[0].is_some(), "{name}");
            if name.contains("settled") {
                assert_eq!(statuses.len(), 2, "{name}");
                assert!(statuses[1].is_none(), "absence clears held calls: {name}");
            } else {
                assert_eq!(statuses.len(), 1, "{name}");
            }
        } else {
            assert!(statuses.is_empty(), "{name}");
            assert_eq!(paused, usize::from(held), "{name}");
        }
        assert_eq!(ended, usize::from(name.contains("settled")), "{name}");
    }
}

#[test]
fn held_calls_status_live_and_replay_control_payloads_agree() {
    use serde_json::Value;
    for (name, bytes) in SAMPLES.iter().filter(|(name, _)| name.contains("-live")) {
        let replay_name = name.replace("-live", "-replay");
        let replay = SAMPLES
            .iter()
            .find(|(name, _)| *name == replay_name)
            .unwrap()
            .1;
        let controls = |bytes: &[u8]| {
            frames(bytes)
                .filter_map(|bytes| {
                    let mut frame: Value = serde_json::from_slice(bytes).unwrap();
                    if frame["kind"] != "control" {
                        return None;
                    }
                    frame.as_object_mut().unwrap().remove("seq");
                    Some(frame)
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(controls(bytes), controls(replay), "{name}");
    }
}
