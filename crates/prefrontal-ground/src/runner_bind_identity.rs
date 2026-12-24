//! The identities under which core binds its routes to the Broca runner.

use std::path::Path;
use subc_protocol::BindIdentity;

/// Project-free Broca route labels. Keep the durable `broca` harness and
/// `alfonso:` session prefix stable; Broca obtains scoped location from workdir,
/// and normalizes unscoped routes to its own fixed root.
pub fn bind_identity(_project_root: &Path, session: &str) -> BindIdentity {
    BindIdentity::new("broca".to_string(), wrap_broca_session(session))
}

pub fn worker_bind_identity(
    placement: &prefrontal_core::manager::substrate::WorkerPlacement,
    project_root: &Path,
    session: &str,
) -> BindIdentity {
    let mut identity = bind_identity(project_root, session);
    identity.harness.clone_from(&placement.harness);
    identity
}

pub use prefrontal_core_store::attribution::{unwrap_broca_session, wrap_broca_session};

pub const THALAMUS_MODULE_ID: &str = "thalamus-harness";

/// The harness on every route Broca opens to a tool provider for a session it
/// runs, worker tool calls included (broca-subc `TOOL_MODULE_HARNESS`). This
/// is the translation into AFT's closed harness vocabulary that the comment
/// on [`bind_identity`] describes: AFT refuses a route bound as `broca` with
/// `config_divergence`. A route core itself opens to a tool provider for a
/// session that runs on Broca binds with this harness too.
pub const BROCA_TOOL_ROUTE_HARNESS: &str = "runner";

/// Translate a session's residence harness only when opening a tool-provider
/// route. Broca keeps `broca` in its durable session and scope identities, but
/// its tool providers admit the `runner` harness instead.
pub fn tool_route_harness(residence_harness: &str) -> &str {
    match residence_harness {
        "broca" => BROCA_TOOL_ROUTE_HARNESS,
        other => other,
    }
}
