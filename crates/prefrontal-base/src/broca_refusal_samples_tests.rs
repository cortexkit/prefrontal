//! Byte-pinned refusals captured from BROCA's serializer.

use serde_json::Value;

pub struct Sample {
    pub name: &'static str,
    pub bytes: &'static [u8],
    pub retryable: bool,
}

impl Sample {
    pub fn body(&self) -> Value {
        serde_json::from_slice(self.bytes).unwrap()
    }
}

macro_rules! sample {
    ($name:literal, $retryable:literal) => {
        Sample {
            name: $name,
            bytes: include_bytes!(concat!(
                "../../../test-vectors/broca-session-converting-1115/",
                $name
            )),
            retryable: $retryable,
        }
    };
}

pub const CONVERTING: &[Sample] = &[
    sample!("before/background-converting.json", false),
    sample!("before/open-while-converting.json", false),
    sample!("before/startup-window-converting.json", false),
    sample!("before/startup-window-unconverted.json", false),
    sample!("after/background-converting.json", true),
    sample!("after/open-while-converting.json", true),
    sample!("after/startup-window-converting.json", true),
    sample!("after/startup-window-unconverted.json", false),
];

pub const CONCURRENCY: Sample = sample!("concurrency-full-0441.json", true);

#[test]
fn broca_samples_match_original_sha256_manifest() {
    use sha2::{Digest, Sha256};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/broca-session-converting-1115");
    let manifest = std::fs::read(root.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "d86fd5daf33733c181fcfeea2f98e1269e8a45646903718d2c1cf735af0b73c9"
    );
    let mut checked = 0;
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
        checked += 1;
    }
    assert_eq!(checked, 10);
    for sample in CONVERTING.iter().chain(std::iter::once(&CONCURRENCY)) {
        assert_eq!(std::fs::read(root.join(sample.name)).unwrap(), sample.bytes);
    }
}
