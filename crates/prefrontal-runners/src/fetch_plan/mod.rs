//! Launching a Broca session from a fetch plan. Core asks each tool provider
//! what it would serve, checks the result against what the persona requires,
//! and sends the runner one plan that says where to fetch every tool and text.
//!
//! - [`plan`]: the plan and composition bytes, pinned by
//!   `test-vectors/fetch-plan-v1`, and the presets each kind of session gets;
//! - [`preflight`]: the preflight caller and the manifest cache, invalidated
//!   by the daemon's spawn stream;
//! - [`persona_check`]: a persona's capability requirements against the
//!   composed session, checked before any worktree exists;
//! - [`required`]: the capabilities a session can't go without, met by a tool
//!   or by a module's hooks;
//! - [`new_session`]: which tool providers a new session waits for;
//! - [`admission`]: the runner gate, putting a plan on a first send, and the
//!   baseline the runner froze;
//! - [`head`]: the rules a Broca head driver sends by (no such driver yet);
//! - [`production`]: the subc port, the shared cache and the worker
//!   composition the launch path uses.
//!
//! Production use today is the Broca worker path (masons and spec slices):
//! when Broca's `role.describe` declares `plans`, a worker's first send
//! carries a plan instead of tools and a system prompt, under the worker's
//! scope.

pub mod admission;
pub mod app_server;
pub mod capability;
pub(crate) mod catalog_compaction;
pub mod catalog_mason;
pub mod context_provider;
pub mod head;
pub mod head_selection;
pub mod head_text_tools;
pub mod head_tool_groups;
pub mod mail;
pub mod module_hooks;
pub mod new_session;
pub mod persona_check;
mod persona_tools;
pub use persona_tools::active_persona_tool_tags;
pub mod plan;
pub mod preflight;
pub mod production;
pub mod provider;
pub mod reminders;
pub mod required;
pub mod session_notices;
pub mod step_transform;
pub mod system_text_facts;
pub use crate::catalog_follower::transport;

/// Synthetic role catalogs model advertised variants independently of enabled
/// tools. Preset-bearing answers must omit the declaration list.
#[cfg(any(test, feature = "test-support"))]
pub fn synthetic_role_catalog(
    mut answer: serde_json::Value,
    request: &serde_json::Value,
) -> serde_json::Value {
    if request.get("preset").is_none() {
        answer["presets"] = serde_json::json!(["head", "worker", "reader"]);
    } else {
        answer.as_object_mut().unwrap().remove("presets");
    }
    answer
}

/// Captured Plexus and Basal replies used for catalog selection tests.
#[cfg(any(test, feature = "test-support"))]
pub fn capability_preset_catalog_fixture(module: &str, preset: &str) -> serde_json::Value {
    macro_rules! reply {
        ($path:literal) => {
            include_str!(concat!(
                "../../../../test-vectors/live-presets-1124/",
                $path
            ))
        };
    }
    let bytes = match (module, preset) {
        ("plexus", "") => reply!("plexus/no-preset.reply.json"),
        ("plexus", "head") => reply!("plexus/head.reply.json"),
        ("plexus", "worker") => reply!("plexus/worker.reply.json"),
        ("plexus", "reader") => reply!("plexus/reader.reply.json"),
        ("plexus", "flow") => reply!("plexus/flow.reply.json"),
        ("basal", "") => reply!("basal/default.reply.json"),
        ("basal", "head") => reply!("basal/head.reply.json"),
        ("basal", "worker") => reply!("basal/worker.reply.json"),
        ("basal", "reader") => reply!("basal/reader.reply.json"),
        _ => panic!("no captured catalog for {module}/{preset}"),
    };
    serde_json::from_str(bytes).expect("captured catalog decodes")
}

#[cfg(test)]
mod preset_tests;

#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
pub mod plexus_call_key_samples;

#[cfg(test)]
mod aft_notice_templates_tests;
pub mod tool_definitions;
