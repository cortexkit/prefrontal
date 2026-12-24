//! Unmodified Broca serve-path bodies for the optional head error code.

use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Case {
    Billing,
    AccountLimit,
    PermanentNoCode,
    Completed,
}

pub struct Sample {
    pub name: &'static str,
    pub after: bool,
    pub case: Case,
    pub bytes: &'static [u8],
}

impl Sample {
    pub fn head(&self) -> Value {
        serde_json::from_slice::<Value>(self.bytes).unwrap()["result"].clone()
    }

    pub fn provider_code(&self) -> Option<&'static str> {
        match (self.after, self.case) {
            (true, Case::Billing) => Some("billing_exhausted"),
            (true, Case::AccountLimit) => Some("account_limit_exhausted"),
            _ => None,
        }
    }
}

macro_rules! sample {
    ($phase:literal, $after:literal, $storage:literal, $file:literal, $case:ident) => {
        Sample {
            name: concat!($phase, "/", $storage, ".", $file, ".json"),
            after: $after,
            case: Case::$case,
            bytes: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/broca-head-provider-code-v1/",
                $phase,
                "/",
                $storage,
                ".",
                $file,
                ".json"
            )),
        }
    };
}

pub const SAMPLES: &[Sample] = &[
    sample!("before", false, "legacy", "billing_exhausted", Billing),
    sample!(
        "before",
        false,
        "legacy",
        "account_limit_exhausted",
        AccountLimit
    ),
    sample!(
        "before",
        false,
        "legacy",
        "permanent_no_code",
        PermanentNoCode
    ),
    sample!("before", false, "legacy", "completed", Completed),
    sample!("before", false, "store", "billing_exhausted", Billing),
    sample!(
        "before",
        false,
        "store",
        "account_limit_exhausted",
        AccountLimit
    ),
    sample!(
        "before",
        false,
        "store",
        "permanent_no_code",
        PermanentNoCode
    ),
    sample!("before", false, "store", "completed", Completed),
    sample!("after", true, "legacy", "billing_exhausted", Billing),
    sample!(
        "after",
        true,
        "legacy",
        "account_limit_exhausted",
        AccountLimit
    ),
    sample!(
        "after",
        true,
        "legacy",
        "permanent_no_code",
        PermanentNoCode
    ),
    sample!("after", true, "legacy", "completed", Completed),
    sample!("after", true, "store", "billing_exhausted", Billing),
    sample!(
        "after",
        true,
        "store",
        "account_limit_exhausted",
        AccountLimit
    ),
    sample!("after", true, "store", "permanent_no_code", PermanentNoCode),
    sample!("after", true, "store", "completed", Completed),
];
