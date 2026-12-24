//! Reader conformance against the native synthetic host-code sample.

use super::*;
use sha2::{Digest, Sha256};

const SAMPLE: &[u8] = include_bytes!(
    "../../../../test-vectors/llm-runner-synthetic-host-codes-0848/display-synthetic-host-codes.json"
);

pub fn sample() -> Value {
    serde_json::from_slice(SAMPLE).unwrap()
}

pub fn page(entry: Value) -> Value {
    json!({
        "messages": [entry],
        "incarnation": "synthetic-host-codes-0848", "history_version": 0, "lineage_state": {}
    })
}

pub fn display_parts(row: &Value) -> Vec<LlmRunnerReadPagePart> {
    row["parts"]
        .as_array()
        .unwrap()
        .iter()
        .cloned()
        .filter_map(wire_content_to_page_part)
        .collect()
}

#[cfg(test)]
#[test]
fn synthetic_host_codes_0848_exact_upstream_bytes() {
    assert_eq!(
        format!("{:x}", Sha256::digest(SAMPLE)),
        "70934cc154f0934bfb32e54eda497f55ec42ba59d936ecedb973d2534e458934"
    );
}

#[cfg(test)]
#[test]
fn synthetic_host_codes_0848_read_retains_host_text_and_code() {
    let sample = sample();
    let original = &sample["cases"][0]["read"];
    for marked in [true, false] {
        for familiar in [false, true] {
            let mut entry = original.clone();
            if familiar {
                entry["message"] = json!({"role":"synthetic", "content":[{
                    "type":"text", "part":"0", "text":original["message"]["text"]
                }]});
            }
            if !marked {
                entry.as_object_mut().unwrap().remove("host_parts");
            }
            let wire = page(entry.clone());
            let typed: cortexkit_role_llm_runner::read::ReadPage =
                serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(typed.messages[0].message, entry["message"]);

            let decoded = read_page_from_wire_value(wire.clone()).unwrap();
            assert_eq!(decoded.messages.len(), 1);
            assert_eq!(decoded.messages[0].role, "synthetic");
            assert_eq!(
                decoded.messages[0].parts,
                vec![LlmRunnerReadPagePart::Host {
                    kind: "text".into(),
                    text: original["message"]["text"].as_str().unwrap().into(),
                    host_code: marked.then(|| "continued_after_interruption".into()),
                }]
            );
            let canonical = read_snapshot_from_wire_value(wire).unwrap();
            assert_eq!(canonical.messages.len(), 1);
            assert!(canonical.messages[0].parts.is_empty());
        }
    }
}

#[cfg(test)]
#[test]
fn synthetic_host_codes_0848_other_roles_with_host_facts_skip_only_the_bad_row() {
    let sample = sample();
    for role in ["system", "tool", "developer", "future_role", ""] {
        for familiar in [false, true] {
            let mut invalid = sample["invalid_cases"][0]["read"].clone();
            invalid["role"] = json!(role);
            if familiar {
                invalid["message"] = json!({
                    "role": role,
                    "content": [{"type":"text", "part":"0", "text":"Host note."}]
                });
            }
            let mut wire = page(invalid);
            wire["messages"].as_array_mut().unwrap().push(json!({
                "ordinal": 2, "mid":"valid", "role":"assistant",
                "message":{"role":"assistant", "content":[{"type":"text", "text":"Model reply"}]}
            }));
            wire["next_from_ordinal"] = json!(3);
            let decoded = read_page_from_wire_value(wire.clone()).unwrap();
            assert_eq!(decoded.messages.len(), 1, "{role}, familiar={familiar}");
            assert_eq!(decoded.messages[0].mid.as_deref(), Some("valid"));
            assert_eq!(decoded.next_from_ordinal, Some(3));
            let canonical = read_snapshot_from_wire_value(wire).unwrap();
            assert_eq!(canonical.messages.len(), 1);
            assert_eq!(canonical.messages[0].message_id.as_deref(), Some("valid"));
        }
    }
}

#[cfg(test)]
#[test]
fn synthetic_host_codes_0848_inline_host_marks_refused_on_other_roles() {
    for role in ["system", "tool", "developer", "future_role"] {
        for mark in [
            json!({"host":true}),
            json!({"host_code":"continued_after_interruption"}),
        ] {
            let mut part = json!({"type":"text", "text":"Host note."});
            part.as_object_mut()
                .unwrap()
                .extend(mark.as_object().unwrap().clone());
            let mut entry = json!({
                "ordinal":0, "mid":"invalid", "role":role,
                "message":{"role":role, "content":[part]}
            });
            assert!(read_page_from_wire_value(page(entry.clone()))
                .unwrap()
                .messages
                .is_empty());
            // Without the host fact these roles remain ordinary opaque input.
            entry["message"]["content"] = json!([]);
            assert_eq!(
                read_page_from_wire_value(page(entry))
                    .unwrap()
                    .messages
                    .len(),
                1
            );
        }
    }
}

#[cfg(test)]
#[test]
fn synthetic_host_codes_0848_native_body_with_familiar_role_stays_host_text() {
    let mut entry = sample()["cases"][0]["read"].clone();
    entry["message"]["role"] = json!("synthetic");
    let decoded = read_page_from_wire_value(page(entry)).unwrap();
    assert!(matches!(
        decoded.messages[0].parts.as_slice(),
        [LlmRunnerReadPagePart::Host { .. }]
    ));
}

#[cfg(test)]
#[test]
fn synthetic_host_codes_0848_display_preserves_synthetic_and_drops_other_role_host_parts() {
    let sample = sample();
    for case in [&sample["cases"][0], &sample["invalid_cases"][0]] {
        let row: cortexkit_role_llm_runner::display::DisplayRow =
            serde_json::from_value(case["row"].clone()).unwrap();
        let encoded = serde_json::to_value(row).unwrap();
        assert_eq!(encoded["role"], case["row"]["role"]);
        assert_eq!(encoded["parts"], case["row"]["parts"]);
        let parts = display_parts(&encoded);
        assert_eq!(parts.len(), 1);
        assert_eq!(
            parts[0],
            LlmRunnerReadPagePart::Host {
                kind: "text".into(),
                text: case["row"]["text"].as_str().unwrap().into(),
                host_code: Some("continued_after_interruption".into()),
            }
        );
        let rendered = runner_host_display_part(
            encoded["role"].as_str().unwrap(),
            "text",
            encoded["text"].as_str().unwrap(),
            &Some("continued_after_interruption".into()),
        );
        if encoded["role"] == "synthetic" {
            let rendered = rendered.unwrap();
            assert_eq!(rendered["text"], encoded["text"]);
            assert_eq!(rendered["host"], true);
            assert_eq!(rendered["host_code"], "continued_after_interruption");
        } else {
            assert!(rendered.is_none());
        }
        assert!(parts
            .into_iter()
            .all(|part| part.into_canonical().is_none()));
    }
    for role in ["system", "tool", "developer", "future_role", ""] {
        assert!(runner_host_display_part(role, "text", "Host note.", &None).is_none());
        assert!(runner_host_display_part(
            role,
            "text",
            "Host note.",
            &Some("continued_after_interruption".into())
        )
        .is_none());
    }
}

// The v2 recordings are individual wire responses, not synthesized entries.
pub fn thalamus_host_rows_v2() -> Vec<(&'static str, Value, Value, Value)> {
    [
        (
            "continued_after_interruption",
            include_bytes!("../../../../test-vectors/thalamus-host-rows-v2/continued_after_interruption-read.json").as_slice(),
            include_bytes!("../../../../test-vectors/thalamus-host-rows-v2/continued_after_interruption-tag-read.json").as_slice(),
            include_bytes!("../../../../test-vectors/thalamus-host-rows-v2/continued_after_interruption-display.json").as_slice(),
            ["8bec83bcac58897da0b4580c664f737d2d74638d568a1a2e0f248563787b76e1", "b239145009a8ce3f62c3a3e0dfe9899939067030bb1513aa6c79bcc14ffaac51", "2ddf8fbc0c8fda0445ab9585e6aaa7680fba9ad83a232edbf0bfc7145268c18d"],
        ),
        (
            "continued_after_output_limit",
            include_bytes!("../../../../test-vectors/thalamus-host-rows-v2/continued_after_output_limit-read.json").as_slice(),
            include_bytes!("../../../../test-vectors/thalamus-host-rows-v2/continued_after_output_limit-tag-read.json").as_slice(),
            include_bytes!("../../../../test-vectors/thalamus-host-rows-v2/continued_after_output_limit-display.json").as_slice(),
            ["05d33224ebfdf178dea64938ccf937a2935e4cd1bd82e51d298eb72bdd97adf5", "c61a25adcba935375e9a59de8d877d11d188cb9db199ba7c880d1158a1497a8d", "91fdf105c0240e56ba7d6cb4b4dd545149a53375caee6c927b153231fd4069ee"],
        ),
        (
            "continued_after_restart",
            include_bytes!("../../../../test-vectors/thalamus-host-rows-v2/continued_after_restart-read.json").as_slice(),
            include_bytes!("../../../../test-vectors/thalamus-host-rows-v2/continued_after_restart-tag-read.json").as_slice(),
            include_bytes!("../../../../test-vectors/thalamus-host-rows-v2/continued_after_restart-display.json").as_slice(),
            ["cbb2231224cf655727245a6554e38ee288aa373cd5dd6988a94fc869d2f7bb2e", "fa5a443579a0809423fd315d2f8284d3aed51a382bfdf37c6f290082f596944f", "c54cd5f294920bd8d681984c7ed73e81c851d2205bdfce46e5720e36797e0b5d"],
        ),
    ]
    .into_iter()
    .map(|(code, read, tag, display, hashes)| {
        for (bytes, expected) in [read, tag, display].into_iter().zip(hashes) {
            assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{code}");
        }
        (code, serde_json::from_slice(read).unwrap(), serde_json::from_slice(tag).unwrap(), serde_json::from_slice(display).unwrap())
    })
    .collect()
}

#[cfg(test)]
#[test]
fn thalamus_host_rows_v2_read_and_display_projection() {
    for (code, entry, _, display) in thalamus_host_rows_v2() {
        let raw = page(entry.clone());
        let typed: cortexkit_role_llm_runner::read::ReadPage =
            serde_json::from_value(raw.clone()).unwrap();
        typed.messages[0]
            .check_host_parts("synthetic", &["0"])
            .unwrap();
        let decoded = read_page_from_wire_value(raw.clone()).unwrap();
        assert_eq!(decoded.messages.len(), 1, "{code}: row must not be skipped");
        let text = entry["message"]["text"].as_str().unwrap();
        let expected = LlmRunnerReadPagePart::Host {
            kind: "text".into(),
            text: text.into(),
            host_code: Some(code.into()),
        };
        assert_eq!(decoded.messages[0].parts, vec![expected.clone()], "{code}");
        let canonical = read_snapshot_from_wire_value(raw).unwrap();
        assert_eq!(canonical.messages.len(), 1, "{code}");
        assert!(canonical.messages[0].parts.is_empty(), "{code}");
        let row: cortexkit_role_llm_runner::display::DisplayRow =
            serde_json::from_value(display.clone()).unwrap();
        let encoded = serde_json::to_value(row).unwrap();
        assert_eq!(display_parts(&encoded), vec![expected], "{code}");
        let rendered = runner_host_display_part(
            encoded["role"].as_str().unwrap(),
            "text",
            text,
            &Some(code.into()),
        )
        .unwrap();
        assert_eq!(rendered["host"], true, "{code}");
        assert_eq!(rendered["host_code"], code, "{code}");
        assert_eq!(rendered["text"], text, "{code}");
    }
}
