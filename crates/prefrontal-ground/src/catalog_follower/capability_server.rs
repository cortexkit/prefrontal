//! Picks the module that serves a capability, when exactly one claims it.

use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::{Mutex, OnceLock};

/// Select the sole live module advertising the requested capability in the daemon catalog.
pub fn select_capability<'a>(modules: &'a [Value], capability: &str) -> Option<&'a str> {
    let claimants: BTreeSet<&str> = modules
        .iter()
        .filter(|entry| {
            entry
                .pointer("/capabilities/provides")
                .and_then(Value::as_array)
                .is_some_and(|provides| {
                    provides
                        .iter()
                        .any(|role| role.as_str() == Some(capability))
                })
        })
        .filter_map(|entry| entry["module_id"].as_str())
        .collect();
    match claimants.len() {
        0 => None,
        1 => claimants.into_iter().next(),
        _ => {
            static LOGGED: OnceLock<Mutex<BTreeSet<String>>> = OnceLock::new();
            let set = format!(
                "{capability}: {}",
                claimants.iter().copied().collect::<Vec<_>>().join(", ")
            );
            if prefrontal_core::held_memory::once("catalog.claimant_log", &LOGGED)
                .lock()
                .expect("app server log poisoned")
                .insert(set.clone())
            {
                eprintln!("[preflight] capability server skipped: multiple claimants: {set}");
            }
            None
        }
    }
}
