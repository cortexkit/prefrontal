use serde_json::Value;

macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/broca-plan-notes-1124/",
            $name
        ))
        .as_slice()
    };
}

pub const DESCRIBE: &[u8] = sample!("role-describe.json");
pub const PENDING: &[u8] = sample!("baseline-pending.json");
pub const READ_AFTER_NOTES: &[u8] = sample!("read-after-notes.json");
pub const BASELINES: &[(&str, &[u8])] = &[
    ("pending", PENDING),
    ("notes delivered", sample!("baseline-notes-delivered.json")),
    ("applied", sample!("baseline-applied.json")),
];

pub fn result(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

pub fn describe_without_plan_notes() -> Value {
    let mut describe = result(DESCRIBE);
    describe["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|group| group != "plan_notes");
    describe
}

pub fn envelope(bytes: &[u8]) -> Vec<u8> {
    [b"{\"result\":".as_slice(), bytes, b"}"].concat()
}

#[cfg(test)]
pub(crate) fn plan(with_read: bool) -> Value {
    use serde_json::json;

    let tools = if with_read {
        json!([{"name":"read","capabilities":[]}])
    } else {
        json!([])
    };
    let composition = json!({
        "providers":[{"provider":"fixture","tools":tools}],
        "step_transform_items":[],
    });
    json!({
        "tool_items":[],
        "composition_digest":crate::fetch_plan::plan::jcs_digest(&composition).unwrap(),
        "composition":composition,
    })
}

#[test]
fn broca_plan_notes_sample_checksums_and_wire_invariants() {
    use sha2::{Digest, Sha256};

    let expected = std::str::from_utf8(sample!("SHA256SUMS")).unwrap();
    let [(_, pending), (_, delivered), (_, applied)] = BASELINES else {
        panic!("expected three baseline captures");
    };
    let mut sums = String::new();
    for (name, bytes) in [
        ("baseline-applied.json", *applied),
        ("baseline-notes-delivered.json", *delivered),
        ("baseline-pending.json", *pending),
        ("read-after-notes.json", READ_AFTER_NOTES),
        ("role-describe.json", DESCRIBE),
    ] {
        use std::fmt::Write;
        writeln!(&mut sums, "{:x}  {name}", Sha256::digest(bytes)).unwrap();
    }
    assert_eq!(sums, expected);
    assert_eq!(pending, delivered);
    let describe = result(DESCRIBE);
    assert!(describe["capabilities"]
        .as_array()
        .unwrap()
        .windows(2)
        .any(|pair| pair[0] == "session_change" && pair[1] == "plan_notes"));
    assert_eq!(
        result(pending)["baseline"]["pending"]["policy"],
        "notes_until_rebuild"
    );
    assert_eq!(
        result(pending)["baseline"]["rungs"],
        serde_json::json!({
            "tools":["on_prefix_rebuild","immediately"],
            "system_text":["on_prefix_rebuild","immediately"],
        })
    );
    assert_eq!(
        result(applied)["baseline"]["effective"]["applied_by"],
        "fold"
    );
    assert!(result(applied)["baseline"].get("pending").is_none());
}
