//! Replies recorded from Broca 0.8.21.

use serde_json::{json, Value};

macro_rules! captures {
    ($($name:literal),+ $(,)?) => {
        pub const CAPTURES: &[(&str, &[u8])] = &[$(
            ($name, include_bytes!(concat!(
                "../../../../../test-vectors/broca-llm-runner-0821-writer-v1/", $name
            ))),
        )+];
    };
}

captures!(
    "README.md",
    "marks-conflict.after.json",
    "marks-conflict.json",
    "marks-default-read.after.json",
    "marks-default-read.json",
    "marks-history-display.after.json",
    "marks-history-display.json",
    "marks-history-raw.after.json",
    "marks-history-raw.json",
    "marks-notice-reuse.json",
    "marks-read.after.json",
    "marks-read.json",
    "marks-send.after.json",
    "marks-send.before.json",
    "marks-send.json",
    "marks-speaks-for-reuse.json",
    "notice-delivered.after.json",
    "notice-delivered.before.json",
    "notice-read.after.json",
    "notice-read.json",
    "notice-send.after.json",
    "notice-send.json",
    "owner-cancel-flow.after.json",
    "owner-cancel-flow.before.json",
    "owner-cancel-flow.old-message.json",
    "owner-cancel-run.after.json",
    "owner-cancel-run.old-message.json",
    "owner-head-flow.after.json",
    "owner-head-flow.before.json",
    "owner-head-flow.old-message.json",
    "owner-head-run.after.json",
    "owner-head-run.old-message.json",
    "owner-retract-flow.after.json",
    "owner-retract-flow.before.json",
    "owner-retract-flow.old-message.json",
    "owner-retract-run.after.json",
    "owner-retract-run.old-message.json",
    "owner-upload-flow.after.json",
    "owner-upload-flow.before.json",
    "owner-upload-flow.old-message.json",
    "owner-upload-run.after.json",
    "owner-upload-run.old-message.json",
    "photo-media-refs.after.json",
    "photo-media-refs.before.json",
    "role-describe.after.json",
    "role-describe.before.json",
    "role-describe.json",
    "role-describe.reader.recorded-golden.after.json",
    "role-describe.reader.recorded-golden.before.json",
    "role-describe.service-tier-writer.recorded-golden.after.json",
    "role-describe.service-tier-writer.recorded-golden.before.json",
    "role-describe.writer.recorded-golden.after.json",
    "role-describe.writer.recorded-golden.before.json",
    "runner-0821-photo-media-refs.jsonl",
    "runner-0821-tool-result-inline.jsonl",
    "runner-0821-tool-result-media-refs.jsonl",
    "tools.after.json",
    "tools.before.json",
    "tools.fetch-plan-message.before.json",
    "undeclared-keep.after.json",
    "undeclared-keep.before.json",
    "undeclared-plan.senders[0].yields.after.json",
    "undeclared-plan.senders[0].yields.before.json",
    "undeclared-tag.after.json",
    "undeclared-tag.before.json",
    "undeclared-yield.after.json",
    "undeclared-yield.before.json",
    "unmarked-send.json",
);

pub fn capture(path: &str) -> &'static [u8] {
    CAPTURES.iter().find(|(name, _)| *name == path).unwrap().1
}

pub fn raw(path: &str) -> Value {
    serde_json::from_slice(capture(path)).unwrap()
}

pub fn notice_frames() -> Vec<Value> {
    [
        "notice-delivered.before.json",
        "notice-delivered.after.json",
    ]
    .into_iter()
    .map(|path| {
        // These captures are projected event payloads, not live frames. Reuse a
        // recorded control frame solely for its framing and bound cursor.
        let mut frame: Value = serde_json::from_slice(include_bytes!(
            "../../../../../test-vectors/broca-llm-runner-0811-v1/after/subscribe.11.json"
        ))
        .unwrap();
        let mut event = raw(path);
        event["type"] = json!("notice_delivered");
        frame["event"] = event;
        frame
    })
    .collect()
}
