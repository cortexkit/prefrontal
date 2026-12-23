//! Tool-catalog contract (acceptance criterion 13).
//!
//! Proves that persona loader validation consumes the HOST-SUPPLIED versioned
//! permission catalog (the `host.permission_catalog` wire shape), reports
//! catalog unavailability without guessing, rejects unknown and duplicate
//! permission identifiers against that catalog, and reports grouped effective
//! tools such as the existing `edit` mapping.

use std::path::{Path, PathBuf};

use prefrontal_core_module::persona::{
    failure_class, load_personas, parse_permission_catalog, PermissionCatalog, PersonaLayer,
    PersonaLoadReport,
};
use serde_json::json;

struct TempLayers {
    root: PathBuf,
}

impl TempLayers {
    fn new(label: &str) -> Self {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let root = prefrontal_test_support::scratch_root().join(format!(
            "persona-catalog-{label}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        Self { root }
    }

    fn layers(&self) -> Vec<PersonaLayer> {
        vec![PersonaLayer {
            directory: self.root.join("project"),
            origin: "project".to_string(),
        }]
    }
}

impl Drop for TempLayers {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn write_bundle(layer_dir: &Path, id: &str, tools_yaml: &str) {
    let bundle = layer_dir.join(id);
    std::fs::create_dir_all(&bundle).unwrap();
    std::fs::write(
        bundle.join("PERSONA.md"),
        format!(
            "---\nname: {id}\nversion: 1\ndisplay_name: \"Catalog Persona\"\nlifecycle: seat\nrouting:\n  iq: 50\n  eq: 40\ntools: {tools_yaml}\n---\nBody.\n"
        ),
    )
    .unwrap();
}

/// The wire catalog exactly as the TS host bridge serves it, including the
/// grouped `edit` identifier.
fn host_catalog() -> PermissionCatalog {
    parse_permission_catalog(&json!({
        "version": "pc-1234567890abcdef",
        "entries": [
            { "id": "edit", "effective_tools": ["edit", "write", "apply_patch", "patch"] },
            { "id": "read", "effective_tools": ["read"] },
            { "id": "room", "effective_tools": ["room"] },
        ],
    }))
    .expect("host wire catalog parses")
}

fn load_with_host_catalog(fixture: &TempLayers) -> PersonaLoadReport {
    let catalog = host_catalog().tool_catalog();
    load_personas(&fixture.layers(), Some(&catalog))
}

#[test]
fn loader_validation_uses_the_host_supplied_versioned_catalog() {
    let fixture = TempLayers::new("valid");
    write_bundle(&fixture.root.join("project"), "seatful", "[read, room]");
    let report = load_with_host_catalog(&fixture);
    let bundle = report
        .persona("seatful")
        .unwrap_or_else(|| panic!("persona must validate: {:?}", report.errors));
    assert_eq!(bundle.manifest.tools, vec!["read", "room"]);
}

#[test]
fn unknown_identifiers_are_rejected_against_the_host_catalog_with_its_version() {
    let fixture = TempLayers::new("unknown");
    write_bundle(&fixture.root.join("project"), "wants-bash", "[read, bash]");
    let report = load_with_host_catalog(&fixture);
    assert!(report.persona("wants-bash").is_none());
    let error = report.error_for("wants-bash").unwrap();
    assert_eq!(error.failure_class, failure_class::UNKNOWN_TOOL);
    // The diagnostic names the catalog version so an operator can tell WHICH
    // catalog rejected the identifier.
    assert!(
        error.message.contains("pc-1234567890abcdef"),
        "{}",
        error.message
    );
}

#[test]
fn duplicate_identifiers_are_rejected() {
    let fixture = TempLayers::new("duplicate");
    write_bundle(&fixture.root.join("project"), "doubles", "[read, Read]");
    let report = load_with_host_catalog(&fixture);
    assert!(report.persona("doubles").is_none());
    let error = report.error_for("doubles").unwrap();
    assert_eq!(error.failure_class, failure_class::DUPLICATE_TOOL);
}

#[test]
fn catalog_unavailability_is_reported_without_guessing() {
    let fixture = TempLayers::new("unavailable");
    write_bundle(&fixture.root.join("project"), "needy", "[read]");
    // No catalog: validation must degrade to the named failure: a persona
    // with declared tools can never pass on a guessed list.
    let report = load_personas(&fixture.layers(), None);
    assert!(report.persona("needy").is_none());
    let error = report.error_for("needy").unwrap();
    assert_eq!(error.failure_class, failure_class::TOOL_CATALOG_UNAVAILABLE);
}

#[test]
fn grouped_effective_tools_are_reported_through_the_edit_mapping() {
    let fixture = TempLayers::new("grouped");
    write_bundle(&fixture.root.join("project"), "editor", "[edit, read]");
    let catalog = host_catalog();
    let report = load_personas(&fixture.layers(), Some(&catalog.tool_catalog()));
    let bundle = report.persona("editor").unwrap();

    // Declared identifiers are preserved as written…
    assert_eq!(bundle.manifest.tools, vec!["edit", "read"]);
    // …and the catalog expands them to the grouped concrete tools, in declared
    // order, without a second handwritten mapping.
    assert_eq!(
        catalog.effective_tools_for(&bundle.manifest.tools).unwrap(),
        vec!["edit", "write", "apply_patch", "patch", "read"]
    );
}

#[test]
fn a_malformed_wire_catalog_is_unavailable_not_a_guess() {
    // Duplicate identifier in the wire payload: the catalog is rejected whole.
    let malformed = json!({
        "version": "pc-x",
        "entries": [
            { "id": "read", "effective_tools": ["read"] },
            { "id": "read", "effective_tools": ["read"] },
        ],
    });
    assert!(parse_permission_catalog(&malformed).is_err());
}
