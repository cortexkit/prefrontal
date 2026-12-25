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
