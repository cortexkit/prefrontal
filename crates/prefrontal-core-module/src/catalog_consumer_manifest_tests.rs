use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use prefrontal_core_module::catalog_generation::{
    PERSONA_CAPABILITY, ROLE_CAPABILITY, SKILL_CAPABILITY,
};
use prefrontal_test_support::ScratchDir;
use serde_json::json;

use super::{manifest, ModuleManifest, ProjectsRegistryConfig, DEFAULT_MODULE_ID};

// Build the marker in pieces so the source scan does not flag this test itself.
const ALF_PLACEHOLDER: &str = concat!("TODO", "(ALF)");

fn crates_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap()
}

// The persona consumer's own code. Other features' unwritten texts don't block
// this declaration; the repository's release checks catch those.
const PERSONA_CONSUMER_PATHS: &[&str] = &[
    "prefrontal-runners/src/catalog_package_persona",
    "prefrontal-runners/src/persona",
    "prefrontal-runners/src/fetch_plan/persona_tools.rs",
];

fn find_placeholder(path: &Path) -> io::Result<Option<PathBuf>> {
    if path.is_file() {
        return Ok(fs::read(path)?
            .windows(ALF_PLACEHOLDER.len())
            .any(|window| window == ALF_PLACEHOLDER.as_bytes())
            .then(|| path.to_path_buf()));
    }
    for entry in fs::read_dir(path)? {
        if let Some(found) = find_placeholder(&entry?.path())? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

fn check_persona_declaration(manifest: &ModuleManifest, crates: &Path) -> Result<(), String> {
    let declared = manifest.capabilities.as_ref().is_some_and(|caps| {
        caps.provides
            .iter()
            .any(|provided| provided == PERSONA_CAPABILITY)
    });
    if declared {
        for owned in PERSONA_CONSUMER_PATHS {
            let root = crates.join(owned);
            if !root.exists() {
                continue;
            }
            let found = find_placeholder(&root).map_err(|err| {
                format!(
                    "could not scan {} for persona placeholders: {err}",
                    root.display()
                )
            })?;
            if let Some(path) = found {
                let relative = path.strip_prefix(crates).unwrap_or(&path);
                return Err(format!(
                    "{PERSONA_CAPABILITY} is declared but {ALF_PLACEHOLDER} remains in {}",
                    relative.display()
                ));
            }
        }
    }
    Ok(())
}

#[test]
fn catalog_consumer_manifest_declares_exact_service_and_wired_kinds() {
    let manifest = manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default());
    let provides = &manifest.capabilities.as_ref().unwrap().provides;
    assert!(!provides
        .iter()
        .any(|provided| provided == "ck-catalog-consumer-flow/v1"));
    for capability in [SKILL_CAPABILITY, PERSONA_CAPABILITY, ROLE_CAPABILITY] {
        assert!(subc_protocol::manifest::is_valid_capability_identifier(
            capability
        ));
        assert!(provides.iter().any(|provided| provided == capability));
    }
    let roles = serde_json::to_value(&manifest.provides).unwrap();
    let role = roles
        .as_array()
        .unwrap()
        .iter()
        .find(|role| role["service_id"] == "catalog-consumer")
        .unwrap();
    assert_eq!(role["role"], "internal_service");
    assert_eq!(role["transport"], "bulk");
    assert_eq!(role["agent_facing"], false);
    assert_eq!(
        role["operations"],
        json!(["catalog_consumer.check", "catalog_consumer.prefetch"])
    );
    check_persona_declaration(&manifest, crates_root()).unwrap();
}

#[test]
fn persona_declaration_refuses_placeholder_in_persona_ops() {
    let manifest = manifest(DEFAULT_MODULE_ID, &ProjectsRegistryConfig::default());
    let scratch = ScratchDir::new("persona-declaration");
    let crates = scratch.path().join("crates");
    let relative = Path::new("prefrontal-runners/src/persona").join("ops.rs");
    let ops = crates.join(&relative);
    let mut source = fs::read(crates_root().join(&relative)).unwrap();
    source.extend_from_slice(format!("\n// {ALF_PLACEHOLDER}: finish this message\n").as_bytes());
    fs::create_dir_all(ops.parent().unwrap()).unwrap();
    fs::write(ops, source).unwrap();

    assert_eq!(
        check_persona_declaration(&manifest, &crates).unwrap_err(),
        format!(
            "{PERSONA_CAPABILITY} is declared but {ALF_PLACEHOLDER} remains in {}",
            relative.display()
        )
    );
}
