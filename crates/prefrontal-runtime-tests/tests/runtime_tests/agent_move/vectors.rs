use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::PathBuf,
};

use super::carried_content::export;
use super::incoming::{receive, two_stores, Receiver};
use super::release::{release_request, BOX_B};
use super::{request, Door, Rig, CUT, OTHER_CUT};
use cortexkit_role_agent_data::{
    describe::{DescribeReply, Formats},
    errors::RefusalCode,
    request::Request,
    REQUIRED_OPS,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const DRIVER_CAPTURES: [&str; 3] = [
    "requests/new-format.json",
    "requests/old-format.json",
    "requests/with-holder-box.json",
];
const ARCHIVE_CONTRACT: &str = "agent-data-0.4.0-archive.json";
pub(super) const ROOMS_TOLD: &str = "rooms-told.json";
pub(super) const NOTICE_MUTES: &str = "notice-mutes.json";

fn vector_root() -> PathBuf {
    if let Some(output) = std::env::var_os("PREFRONTAL_AGENT_DATA_VECTORS_OUTPUT") {
        return PathBuf::from(output);
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/prefrontal-agent-data-v1")
}

/// Check a part of an exported package against its sample.
pub(super) fn check_package_sample(name: &str, part: &Value) {
    let path = vector_root().join(name);
    let actual = format!("{}\n", serde_json::to_string_pretty(part).unwrap());
    if std::env::var_os("UPDATE_PREFRONTAL_AGENT_DATA_VECTORS").is_some() {
        fs::write(&path, &actual).unwrap();
    }
    assert_eq!(fs::read_to_string(path).unwrap(), actual, "{name}");
}

#[derive(Default)]
struct Samples(Vec<Value>);

impl Samples {
    async fn origin(&mut self, rig: &Rig, door: &Door, calls: &[(&str, &str, &Value)]) {
        for &(name, method, params) in calls {
            let result = rig.call(door, method, params).await.unwrap();
            self.result(name, "origin", method, params, result);
        }
    }

    fn result(&mut self, name: &str, node: &str, method: &str, params: &Value, result: Value) {
        self.0.push(json!({
            "name": name, "node": node,
            "request": {"method": method, "params": params},
            "reply": {"result": result},
        }));
    }
}

#[tokio::test]
async fn participant_replies_match_agent_data_v1_vectors() {
    let (origin, destination) = two_stores();
    let mut samples = Samples::default();
    let door = Door::default();
    let moving = request(CUT);
    let busy = json!({"refs": moving["refs"]});
    samples
        .origin(
            &origin,
            &door,
            &[
                ("describe", "agent_data.describe", &json!({})),
                ("busy-idle", "agent_data.busy", &busy),
                ("status-none", "agent_data.status", &moving),
                ("diverged-advanced", "agent_data.diverged", &moving),
            ],
        )
        .await;

    let answer = origin
        .store
        .begin_move_sensitive_answer("head-ask")
        .unwrap();
    samples
        .origin(
            &origin,
            &door,
            &[("busy-in-flight", "agent_data.busy", &busy)],
        )
        .await;
    let error = origin
        .call(&door, "agent_data.prepare", &moving)
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::Busy);
    samples.0.push(json!({
        "name": "prepare-busy", "node": "origin",
        "request": {"method": "agent_data.prepare", "params": moving},
        "reply": {"error": error},
    }));
    drop(answer);

    let aborted = request(OTHER_CUT);
    samples
        .origin(
            &origin,
            &Door::default(),
            &[
                ("prepare-before-abort", "agent_data.prepare", &aborted),
                ("abort", "agent_data.abort", &aborted),
                ("status-aborted", "agent_data.status", &aborted),
            ],
        )
        .await;
    samples
        .origin(
            &origin,
            &door,
            &[
                ("prepare", "agent_data.prepare", &moving),
                ("status-prepared", "agent_data.status", &moving),
                ("diverged-at-cut", "agent_data.diverged", &moving),
                ("export", "agent_data.export", &moving),
            ],
        )
        .await;

    let receiver = Receiver::new(&destination);
    for (name, method) in [
        ("import", "agent_data.import"),
        ("status-imported", "agent_data.status"),
        ("activate", "agent_data.activate"),
        ("status-activated", "agent_data.status"),
    ] {
        let result = receive(&destination, &door, &receiver, method, CUT)
            .await
            .unwrap();
        samples.result(name, "destination", method, &moving, result);
    }
    samples
        .origin(
            &origin,
            &door,
            &[
                (
                    "release",
                    "agent_data.release",
                    &release_request(CUT, BOX_B),
                ),
                ("status-released", "agent_data.status", &moving),
            ],
        )
        .await;

    let successful_methods: BTreeSet<_> = samples
        .0
        .iter()
        .filter(|sample| sample["reply"].get("result").is_some())
        .map(|sample| sample["request"]["method"].as_str().unwrap())
        .collect();
    assert_eq!(successful_methods, REQUIRED_OPS.iter().copied().collect());

    let root = vector_root();
    let path = root.join("replies.json");
    let actual = format!("{}\n", serde_json::to_string_pretty(&samples.0).unwrap());
    let mut sums = format!("{:x}  replies.json\n", Sha256::digest(actual.as_bytes()));
    for name in DRIVER_CAPTURES
        .into_iter()
        .chain([ARCHIVE_CONTRACT, ROOMS_TOLD, NOTICE_MUTES])
    {
        let bytes = fs::read(root.join(name)).unwrap();
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes)));
    }
    let sums_path = root.join("SHA256SUMS");
    if std::env::var_os("UPDATE_PREFRONTAL_AGENT_DATA_VECTORS").is_some() {
        fs::write(&path, &actual).unwrap();
        fs::write(&sums_path, &sums).unwrap();
    }
    assert_eq!(
        fs::read_to_string(path).unwrap(),
        actual,
        "served reply drifted; regenerate with UPDATE_PREFRONTAL_AGENT_DATA_VECTORS=1"
    );
    assert_eq!(fs::read_to_string(sums_path).unwrap(), sums);
}

#[test]
fn entorhinal_driver_captures_decode_as_agent_data_v1_requests() {
    for file in DRIVER_CAPTURES {
        let bytes = fs::read(vector_root().join(file)).unwrap();
        let samples: Vec<Value> = serde_json::from_slice(&bytes).unwrap();
        let mut participant_count = 0;
        for (index, sample) in samples.iter().enumerate() {
            let method = sample["request"]["method"].as_str().unwrap();
            // The first two records are registry calls, not participant requests.
            if matches!(method, "agent.register_session" | "agent.session_for_ref") {
                continue;
            }
            let params = &sample["request"]["params"];
            let request = Request::decode(method, params).unwrap_or_else(|error| {
                panic!("{file}[{index}]: {method} failed to decode: {error:?}")
            });
            assert_eq!(request.op().method(), method, "{file}[{index}]");
            assert_eq!(&request.params(), params, "{file}[{index}]");
            participant_count += 1;
        }
        assert_eq!(participant_count, 14, "{file}");
    }
}

// Entorhinal compares the declared formats across computers, so the declared
// write format must be the one the exported stream's header actually names.
#[tokio::test]
async fn describe_declares_the_stream_format_export_writes() {
    let rig = Rig::new();
    let described = rig
        .call(&Door::default(), "agent_data.describe", &json!({}))
        .await
        .unwrap();
    let described: DescribeReply = serde_json::from_value(described).unwrap();
    assert!(described
        .features
        .iter()
        .flatten()
        .any(|name| name == "prepare_receiver_reads"));
    let formats = described.formats.expect("describe declares formats");
    assert_eq!(
        formats,
        Formats::new(
            BTreeMap::from([("agent".into(), "prefrontal-agent/4".into())]),
            vec![
                "prefrontal-agent/1".into(),
                "prefrontal-agent/2".into(),
                "prefrontal-agent/3".into(),
                "prefrontal-agent/4".into(),
                "prefrontal-agent/5".into(),
            ],
        )
    );

    let (_, door) = export(&rig, CUT).await;
    let hex = door.0.lock().unwrap().clone();
    let stream: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect();
    // The first frame is an 8-byte big-endian length, then the JSON header.
    let (len, rest) = stream.split_first_chunk::<8>().unwrap();
    let header: Value = serde_json::from_slice(&rest[..u64::from_be_bytes(*len) as usize]).unwrap();
    assert_eq!(
        header["format"].as_str(),
        Some(formats.writes["agent"].as_str())
    );
}
