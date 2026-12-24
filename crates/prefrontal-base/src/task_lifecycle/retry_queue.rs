//! Retry requests for work items outside campaigns are journaled until Git has
//! saved the previous attempt's edits to a recovery ref and the replacement
//! launch completes, or a named failure is reported to the requesting owner.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const CONFIG_KEY: &str = "standalone-retry-launches";
pub type Reply = Result<Value, crate::op_error::ManagerOpError>;

#[derive(Clone, Serialize, Deserialize)]
pub struct Intent {
    pub previous: String,
    pub started_at: i64,
    pub params: Value,
    /// Time the owning caller explicitly reissued the pending replacement launch. Recovery may
    /// execute that launch only after the caller has authorized it since the latest host crash.
    #[serde(default)]
    pub reviewed_at: Option<i64>,
    #[serde(default)]
    pub host_crash_at: Option<i64>,
}
prefrontal_core::held_bytes!(Intent { previous, params });

#[derive(Default)]
pub struct Queue {
    pub loaded: bool,
    pub intents: BTreeMap<String, Intent>,
    pub active: BTreeMap<String, tokio::sync::watch::Receiver<Option<Reply>>>,
}

impl prefrontal_core::held_memory::HeldBytes for Queue {
    fn held_bytes(&self, meter: &mut prefrontal_core::held_memory::Meter) -> usize {
        let waiting: usize = self.active.keys().map(|id| id.held_bytes(meter)).sum();
        self.intents.held_bytes(meter) + waiting
    }
}

impl prefrontal_core::held_memory::Collection for Queue {
    fn entries(&self) -> usize {
        self.intents.len()
    }
}
