//! Offline manifest output: `--print-manifest` for build checks and
//! `--manifest` for `ck daemon lint`.

use super::*;

#[derive(Serialize)]
pub(super) struct PrintedManifestOperation {
    pub(super) name: String,
    pub(super) kind: &'static str,
}

/// `--print-manifest` output: the whole manifest this build declares in HELLO
/// (capability requirements and provides, bindings, provider roles including
/// the tool-provider role), so a build can be checked without starting it,
/// plus the operation kinds the op-kinds generator reads. The kinds are kept
/// beside the manifest rather than read out of it because the manifest's
/// operation kind has no `stream`: a few handlers emit frames instead of a
/// unary response, which only this list records.
#[derive(Serialize)]
struct PrintedManifest {
    manifest: ModuleManifest,
    operation_kinds: Vec<PrintedManifestOperation>,
}

pub(super) fn print_manifest() -> Result<(), ModuleError> {
    let output = printed_manifest_json(&printed_manifest_module_id())?;
    println!("{output}");
    Ok(())
}

/// The module id serving would declare: the same resolution as
/// `ModuleConfig::from_env`, so the printed manifest matches the HELLO one.
pub(super) fn printed_manifest_module_id() -> String {
    prefrontal_core_module::scope_owner::own_module_id()
}

pub(super) fn printed_manifest_json(module_id: &str) -> Result<String, ModuleError> {
    serde_json::to_string(&PrintedManifest {
        manifest: manifest(
            module_id,
            &ProjectsRegistryConfig::from_startup_env(Path::new("")),
        ),
        operation_kinds: printed_operation_kinds(),
    })
    .map_err(ModuleError::Json)
}

pub(super) fn printed_operation_kinds() -> Vec<PrintedManifestOperation> {
    let mut operations = served_operations()
        .into_iter()
        .map(|operation| {
            // These handlers emit frames instead of a unary response body.
            let kind = if matches!(operation.name.as_str(), "session.subscribe" | "llm.oneshot")
                || phone_watch::WatchOp::from_method(&operation.name).is_some()
                || operation.name == crate::app_operation::quick_sessions::WATCH
            {
                "stream"
            } else {
                match operation.kind {
                    ManagementOperationKind::Query => "query",
                    ManagementOperationKind::Mutate => "mutate",
                }
            };
            PrintedManifestOperation {
                name: operation.name,
                kind,
            }
        })
        .collect::<Vec<_>>();
    operations.sort_by(|left, right| left.name.cmp(&right.name));
    operations
}

/// `--manifest` output: exactly the manifest this build sends in HELLO, which
/// `ck daemon lint` reads offline to check capabilities and protocol version.
pub(super) fn print_module_manifest() -> Result<(), ModuleError> {
    let manifest = manifest(
        &printed_manifest_module_id(),
        &ProjectsRegistryConfig::from_startup_env(Path::new("")),
    );
    println!(
        "{}",
        serde_json::to_string(&manifest).map_err(ModuleError::Json)?
    );
    Ok(())
}
