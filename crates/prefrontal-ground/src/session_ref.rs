//! The `llm-runner/v1` session reference core computes for the sessions it
//! sends to a runner and for the heads it serves itself.
//!
//! The shared derivation names a hosted session by its runner module, harness
//! and session value, with no project folder: the folder has several
//! spellings (`/var/...` and `/private/var/...` on macOS), and those aliases
//! must not split one session's identity. The runner is the bare module id of
//! the principal the daemon attests on the routes that carry the session's
//! work: Broca for a session core sends there, core itself for an OpenCode or
//! Pi head served by core's plugin path. [`for_runner`] is the one place that
//! choice is made.
//!
//! Stored bindings written before this derivation used a folder-based
//! reference. [`legacy`] still derives that one so a run event or an ended
//! binding can be recognised while Broca and Entorhinal move over.

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::{LazyLock, Mutex, PoisonError};

use cortexkit_role_llm_runner::{session_ref, SessionIdentity};

/// The module id of the runner that hosts a Broca session: the bare module id
/// Broca is attested as, never its `reserved:` display form.
pub const BROCA_RUNNER: &str = "broca";

/// The runner a plugin head (an OpenCode or Pi head served by core's own plugin
/// path) is named by: core's bare module id, because core is the module the
/// daemon attests on every route that carries those sessions' work. When heads
/// move to another host module, that module's id names them instead.
pub const PLUGIN_HEAD_RUNNER: &str = prefrontal_core::MODULE_ID;

/// The bare module id of an attested principal: `reserved:<id>` is a display
/// form, and the shared derivation must be given the id alone.
pub fn bare_module_id(principal: &str) -> &str {
    principal.strip_prefix("reserved:").unwrap_or(principal)
}

/// The session reference of a session whose recorded runner is `runner` (a
/// principal, bare or in its `reserved:` form). `None` is a plugin head, which
/// no runner module hosts: core serves it, so it is named by
/// [`PLUGIN_HEAD_RUNNER`].
pub fn for_runner(runner: Option<&str>, harness: &str, session: &str) -> String {
    let runner = runner.map_or(PLUGIN_HEAD_RUNNER, bare_module_id);
    hosted(runner, harness, session)
}

/// The session reference of a session `runner` hosts.
pub fn hosted(runner: &str, harness: &str, session: &str) -> String {
    session_ref(&SessionIdentity {
        runner,
        harness,
        session,
    })
}

/// The session reference of a session Broca runs, named by its harness and its
/// session value as core bound it. The bind root is not an input: no folder
/// spelling of a project may split one session's identity.
pub fn broca(harness: &str, session: &str) -> String {
    hosted(BROCA_RUNNER, harness, session)
}

/// The derivation stored references used before the runner replaced the
/// folder. Only for reading references already recorded, never for a new one.
#[allow(deprecated)]
pub fn legacy(harness: &str, project_root: &str, session: &str) -> String {
    cortexkit_role_llm_runner::session_ref_v1(harness, project_root, session)
}

/// [`broca`] for a session core binds under `project_root`, also remembering the
/// folder-based reference of the same session so [`current`] can translate it.
/// Every place core computes the reference of a Broca session it may be asked
/// about by its old reference goes through here.
pub fn broca_remembering_legacy(harness: &str, project_root: &str, session: &str) -> String {
    let reference = broca(harness, session);
    remember_legacy(legacy(harness, project_root, session), &reference);
    reference
}

/// How many folder-based references [`current`] remembers. Oldest go first; a
/// session core still uses is remembered again the next time its reference is
/// computed.
const LEGACY_REFS_CAP: usize = 65_536;

/// Folder-based references mapped to the runner-based reference of the same
/// session, with the order they were first seen in for eviction.
#[derive(Default)]
struct LegacyRefs {
    current: HashMap<String, String>,
    order: VecDeque<String>,
}
prefrontal_core::held_bytes!(entries(current) LegacyRefs { current, order });

static LEGACY_REFS: LazyLock<Mutex<LegacyRefs>> =
    LazyLock::new(|| prefrontal_core::held_memory::lazy("session.legacy_refs", &LEGACY_REFS));

fn remember_legacy(legacy_ref: String, current: &str) {
    let mut refs = LEGACY_REFS.lock().unwrap_or_else(PoisonError::into_inner);
    if refs.current.contains_key(&legacy_ref) {
        return;
    }
    while refs.order.len() >= LEGACY_REFS_CAP {
        let Some(oldest) = refs.order.pop_front() else {
            break;
        };
        refs.current.remove(&oldest);
    }
    refs.order.push_back(legacy_ref.clone());
    refs.current.insert(legacy_ref, current.to_owned());
}

/// The runner-based reference a reference someone hands core stands for.
///
/// TRANSITION: remove this translation (and [`broca_remembering_legacy`]'s
/// bookkeeping) once both runners stamp the runner-based reference, their
/// outboxes hold no event queued before the switch, and no caller holds a
/// folder-based reference any more. Until then a run event, or a caller of a
/// user command, may carry the deprecated folder-based reference
/// (`session_ref_v1(harness, project_root, session)`) of a session core now
/// names by the runner-based one. Every such reference core reads goes through
/// here, so both spellings name the same session. A reference core never
/// computed (another core's session, or one this process has not looked at
/// yet) is kept as it came.
pub fn current(carried: String) -> String {
    let refs = LEGACY_REFS.lock().unwrap_or_else(PoisonError::into_inner);
    refs.current.get(&carried).cloned().unwrap_or(carried)
}

/// Whether `reference` is a reference core would currently compute for the
/// session bound as `(project_root, session)` on a Broca runner.
pub fn is_broca_session_ref(project_root: &Path, session: &str, reference: &str) -> bool {
    let bind = crate::runner_bind_identity::bind_identity(project_root, session);
    broca(&bind.harness, &bind.session) == reference
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The `llm-runner/v1` vectors ship inside the runner crate, so a consumer
    /// checks exactly the bytes the crate's own tests check.
    fn vectors() -> serde_json::Value {
        serde_json::from_str(cortexkit_role_llm_runner::vectors::file("session-ref.json").unwrap())
            .expect("the pinned session-ref vectors decode")
    }

    fn case<'a>(vectors: &'a serde_json::Value, name: &str) -> &'a serde_json::Value {
        vectors["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["name"] == name)
            .unwrap_or_else(|| panic!("the vectors keep the {name} case"))
    }

    #[test]
    fn every_runner_vector_matches_the_shared_derivation() {
        let vectors = vectors();
        let cases = vectors["cases"].as_array().unwrap();
        assert!(cases.len() >= 5, "the vectors keep their edge cases");
        for case in cases {
            let bind = &case["bind"];
            assert_eq!(
                hosted(
                    bind["runner"].as_str().unwrap(),
                    bind["harness"].as_str().unwrap(),
                    bind["session"].as_str().unwrap()
                ),
                case["session_ref"].as_str().unwrap(),
                "runner {}, session {}",
                bind["runner"],
                bind["session"]
            );
        }
        // Core's member must be the one the vectors' namesake case pins: the
        // same bind of this folder-less session, hashed with core's runner id.
        assert_eq!(
            broca("harness-a", "session-1"),
            "aeb0b30af463cad607726c09a99cb333",
            "the runner-based reference of harness-a/session-1 on core's runner"
        );
        assert_eq!(
            hosted("runner-a", "harness-a", "session-1"),
            case(&vectors, "ascii")["session_ref"].as_str().unwrap(),
            "the vectors' own derivation is the one core calls"
        );
    }

    #[test]
    fn a_display_form_runner_id_is_not_the_bare_module_id() {
        let vectors = vectors();
        let display = case(&vectors, "principal display form is not the bare module id");
        let bare = case(&vectors, "ascii");
        let session = bare["bind"]["session"].as_str().unwrap();
        let harness = bare["bind"]["harness"].as_str().unwrap();
        assert_eq!(bare["bind"]["runner"].as_str().unwrap(), "runner-a");
        assert_eq!(
            display["bind"]["runner"].as_str().unwrap(),
            "reserved:runner-a"
        );
        // Neither is stripped or repaired: `reserved:broca` names another session.
        assert_eq!(
            hosted("reserved:runner-a", harness, session),
            display["session_ref"].as_str().unwrap()
        );
        let broca_display = hosted("reserved:broca", "broca", "s1");
        assert_ne!(broca_display, broca("broca", "s1"));
        assert_eq!(broca_display, hosted("reserved:broca", "broca", "s1"));
    }

    #[test]
    fn the_legacy_derivation_still_reads_the_folder_based_reference() {
        let vectors: serde_json::Value = serde_json::from_str(
            cortexkit_role_llm_runner::vectors::file("session-ref-v1.json").unwrap(),
        )
        .unwrap();
        let cases = vectors["cases"].as_array().unwrap();
        assert!(cases.len() >= 4);
        for case in cases {
            let bind = &case["bind"];
            assert_eq!(
                legacy(
                    bind["harness"].as_str().unwrap(),
                    bind["project_root"].as_str().unwrap(),
                    bind["session"].as_str().unwrap()
                ),
                case["session_ref"].as_str().unwrap()
            );
        }
    }

    #[test]
    fn a_plugin_head_is_named_by_cores_bare_module_id() {
        // Expected bytes are the first 16 bytes of SHA-256 over the JCS of
        // {"harness","runner","session"}, computed outside this crate the same
        // way the vectors' `ascii` case is (f93ec93e... for runner-a).
        assert_eq!(
            for_runner(None, "opencode", "ses_oc"),
            "af514a32a7a8c33511e22488970caeef"
        );
        assert_eq!(
            for_runner(None, "pi", "pi-turn"),
            "b3ad4723d50d8146cf964e4c330b2446"
        );
        // The attested principal's display form is stripped before hashing.
        assert_eq!(
            for_runner(
                Some(prefrontal_core::module_name!("reserved:", "")),
                "opencode",
                "ses_oc"
            ),
            "af514a32a7a8c33511e22488970caeef"
        );
        assert_eq!(
            hosted(prefrontal_core::LEGACY_MODULE_ID, "opencode", "ses_oc"),
            "63b13ccbec58fb87f27aa263d56a0ba0"
        );
        assert_eq!(
            hosted(prefrontal_core::LEGACY_MODULE_ID, "pi", "pi-turn"),
            "9a8d496926416680b571c35b72bf82a3"
        );
        assert_eq!(
            hosted(
                prefrontal_core::module_name!("reserved:", ""),
                "opencode",
                "ses_oc"
            ),
            "4bff089d91df00d48efebc74d1bf27d3",
            "hashing the display form would name another session"
        );
        // A runner-hosted session keeps its runner.
        assert_eq!(
            for_runner(Some("broca"), "broca", "session-x"),
            broca("broca", "session-x")
        );
        assert_eq!(
            for_runner(Some("reserved:broca"), "broca", "session-x"),
            broca("broca", "session-x")
        );
        // The vectors' own case, through the same function.
        let vectors = vectors();
        let ascii = case(&vectors, "ascii");
        assert_eq!(
            for_runner(Some("reserved:runner-a"), "harness-a", "session-1"),
            ascii["session_ref"].as_str().unwrap()
        );
    }

    #[test]
    fn the_folder_does_not_change_a_sessions_reference() {
        let bind = crate::runner_bind_identity::bind_identity(Path::new("/work/repo"), "ses_1");
        let session = bind.session.clone();
        let secondary = broca(&bind.harness, &session);
        let primary = hosted(crate::session_ref::BROCA_RUNNER, &bind.harness, &session);
        assert_eq!(primary, secondary);
        assert!(is_broca_session_ref(
            Path::new("/work/repo"),
            "ses_1",
            &primary
        ));
        assert!(!is_broca_session_ref(
            Path::new("/work/repo"),
            "ses_2",
            &primary
        ));
        assert_ne!(legacy(&bind.harness, "/work/repo", &session), primary);
    }
}
