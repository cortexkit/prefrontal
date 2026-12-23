//! Byte-preserved serializer captures shared by provider-code reader tests.
#![cfg(any(test, feature = "test-support"))]

use serde_json::{json, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Case {
    Permanent,
    Transient,
    Auth,
}

pub struct Sample {
    pub status: &'static [u8],
    pub result: &'static [u8],
    pub head: &'static [u8],
    pub control: &'static [u8],
    pub finished: Option<&'static [u8]>,
}

impl Sample {
    pub fn status(&self) -> crate::llm_runner_consumer::LlmRunnerStatusSnapshot {
        let mut status = crate::llm_runner_consumer::decode_run_status_reply_for_test(
            serde_json::from_slice(self.status).unwrap(),
        );
        // A per-run status call supplies its requested run id when the answer omits it.
        // Match LlmRunnerConsumer::status_snapshot using the captured result's run id.
        if status.run_id.is_none() {
            status.run_id = Some(self.result().run_id);
        }
        status
    }

    pub fn result(&self) -> crate::llm_runner_consumer::LlmRunnerRunResult {
        cortexkit_role_llm_runner::wire::read_reply(&Self::reply(self.result)).unwrap()
    }

    pub fn head(&self) -> Value {
        cortexkit_role_llm_runner::wire::read_reply(&Self::reply(self.head)).unwrap()
    }

    // Captures are serializer answers, whereas RESPONSE bodies wrap the answer in `result`.
    // Add only that transport envelope; never normalize or rewrite captured members.
    pub fn reply(body: &[u8]) -> Vec<u8> {
        let body: Value = serde_json::from_slice(body).unwrap();
        serde_json::to_vec(&json!({"result": body})).unwrap()
    }
}

pub struct Pair {
    pub name: &'static str,
    pub case: Case,
    pub before: Sample,
    pub after: Sample,
}

macro_rules! body {
    ($scenario:literal, $storage:literal, $phase:literal, $surface:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-run-provider-code-v1/",
            $scenario,
            ".",
            $storage,
            ".",
            $phase,
            ".",
            $surface,
            ".json"
        ))
    };
}

macro_rules! sample {
    ($scenario:literal, $storage:literal, $phase:literal, $control:literal, $finished:expr) => {
        Sample {
            status: body!($scenario, $storage, $phase, "run.status"),
            result: body!($scenario, $storage, $phase, "run.result"),
            head: body!($scenario, $storage, $phase, "session.head"),
            control: body!($scenario, $storage, $phase, $control),
            finished: $finished,
        }
    };
}

macro_rules! terminal_pair {
    ($scenario:literal, $storage:literal, $case:ident) => {
        Pair {
            name: concat!($scenario, ".", $storage),
            case: Case::$case,
            before: sample!(
                $scenario,
                $storage,
                "before",
                "subscribe.error",
                Some(body!(
                    $scenario,
                    $storage,
                    "before",
                    "subscribe.run_finished"
                ))
            ),
            after: sample!(
                $scenario,
                $storage,
                "after",
                "subscribe.error",
                Some(body!(
                    $scenario,
                    $storage,
                    "after",
                    "subscribe.run_finished"
                ))
            ),
        }
    };
}

macro_rules! auth_pair {
    ($storage:literal) => {
        Pair {
            name: concat!("auth-required-codeless.", $storage),
            case: Case::Auth,
            before: sample!(
                "auth-required-codeless",
                $storage,
                "before",
                "subscribe.paused",
                None
            ),
            after: sample!(
                "auth-required-codeless",
                $storage,
                "after",
                "subscribe.paused",
                None
            ),
        }
    };
}

pub const PAIRS: &[Pair] = &[
    terminal_pair!("terminal-unknown-code", "legacy", Permanent),
    terminal_pair!("terminal-unknown-code", "store", Permanent),
    terminal_pair!("transient-codeless", "legacy", Transient),
    terminal_pair!("transient-codeless", "store", Transient),
    auth_pair!("legacy"),
    auth_pair!("store"),
];
