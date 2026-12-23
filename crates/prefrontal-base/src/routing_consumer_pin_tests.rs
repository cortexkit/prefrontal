//! Replay routing's settings-pin samples through core's selection decoder.

use super::*;
#[cfg(test)]
use sha2::{Digest, Sha256};
#[cfg(test)]
use std::collections::BTreeSet;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/route-select-consumer-pin-v1")
}

fn sample(name: &str, suffix: &str) -> Vec<u8> {
    std::fs::read(root().join(format!("{name}.{suffix}.json"))).unwrap()
}

pub fn selection(name: &str) -> Result<RouteSelectResult, String> {
    let bytes = sample(name, "reply");
    if name == "pin-unavailable" {
        // Error-frame bodies reach select_v1 as module errors, not Response envelopes.
        let refusal: Refusal = serde_json::from_slice(&bytes).unwrap();
        return Err(v1_select_refusal_error(&refusal));
    }
    let answer = cortexkit_role_routing::wire::read_reply::<SelectAnswer>(&bytes).unwrap();
    let request: Value = serde_json::from_slice(&sample(name, "request")).unwrap();
    let request = cortexkit_role_routing::select::parse_select_request_serving(
        &request["params"],
        cortexkit_role_routing::capabilities::KNOWN,
    )
    .unwrap();
    // These samples name routing's test runner, not Broca. Exercise the production
    // adapter under that runner without rewriting the captured answer; the
    // seating tests check core's own request separately.
    let request = request.with_runners(vec![answer.runner.module.clone()]);
    route_select_from_v1(&request, answer)
}

pub fn assert_chair_request(name: &str, input: &RouteSelectInput) {
    // Serialize the same public request type select_v1 sends, then check only
    // consumer and pin: routing's fixture has a different demand and runner.
    let bytes = serde_json::to_vec(&v1_select_request(input, true).unwrap()).unwrap();
    let actual: Value = serde_json::from_slice(&bytes).unwrap();
    let sample: Value = serde_json::from_slice(&sample(name, "request")).unwrap();
    assert_eq!(sample["method"], ROUTE_SELECT_OP);
    assert_eq!(
        actual["consumer"],
        prefrontal_core::module_name!(".athena.synthesizer")
    );
    let (owner, lane) = sample["params"]["consumer"]
        .as_str()
        .unwrap()
        .split_once('.')
        .unwrap();
    assert!(prefrontal_core::identity::is_self(owner));
    // The unpinned control selects general Athena rather than the synthesizer.
    assert_eq!(
        lane,
        if name == "unpinned" {
            "athena"
        } else {
            "athena.synthesizer"
        }
    );
    assert!(
        actual.get("pin").is_none(),
        "core must not supply a chair pin"
    );
    assert!(sample["params"].get("pin").is_none());
}

#[cfg(test)]
#[test]
fn consumer_pin_samples_pin_upstream_manifest_and_every_member() {
    let manifest = std::fs::read(root().join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "67c2dc2241b525d49067fd4c641d678e2e0c8e32c5385d130385f3e5749948da"
    );
    let mut expected = BTreeSet::new();
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(root().join(name)).unwrap())
            ),
            digest,
            "{name}"
        );
        assert!(expected.insert(name.to_owned()), "duplicate member {name}");
    }
    assert_eq!(expected.len(), 7);
    let actual: BTreeSet<_> = std::fs::read_dir(root())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "SHA256SUMS")
        .collect();
    assert_eq!(actual, expected);
}
