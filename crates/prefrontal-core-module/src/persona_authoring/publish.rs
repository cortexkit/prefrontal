use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};

use prefrontal_base::{catalog_install::InstalledPackages, persona::private};
use prefrontal_core_store::local_persona::release::{ReleaseIntent, ReleaseStart};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{
    authoring_error, checked_package, missing, only_fields, refusal, request_digest, store_error,
    string,
};

mod changelog;
mod files;
mod manifest;
#[cfg(test)]
mod tests;

// Serialize intent admission and ownership changes, not writes of unrelated folders.
static RUNNING: LazyLock<Mutex<HashSet<PathBuf>>> = LazyLock::new(Mutex::default);

struct Running(PathBuf);

enum Admission {
    Replay(Value),
    Begin(ReleaseIntent, Running),
}

#[cfg(feature = "fault-seams")]
pub(super) fn hold_for_test(
    store: &AlfonsoCoreStore,
    data_dir: Option<&Path>,
    installed: &InstalledPackages,
    params: &Value,
) -> Result<impl Drop, ErrorBody> {
    match begin(store, data_dir, installed, params)? {
        Admission::Begin(_, running) => Ok(running),
        Admission::Replay(_) => panic!("the test must hold a fresh release request"),
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        RUNNING.lock().unwrap().remove(&self.0);
    }
}

pub(super) fn prepare(
    store: &AlfonsoCoreStore,
    data_dir: Option<&Path>,
    installed: &InstalledPackages,
    params: &Value,
) -> Result<Value, ErrorBody> {
    let (intent, _running) = match begin(store, data_dir, installed, params)? {
        Admission::Replay(reply) => return Ok(reply),
        Admission::Begin(intent, running) => (intent, running),
    };
    put_folder(store, &intent)?;
    store
        .finish_persona_release(&intent.key, true)
        .map_err(store_error)?;
    Ok(intent.plan.reply)
}

fn begin(
    store: &AlfonsoCoreStore,
    data_dir: Option<&Path>,
    installed: &InstalledPackages,
    params: &Value,
) -> Result<Admission, ErrorBody> {
    let key = string(params, "request_key")?;
    let params_digest = request_digest(params);
    let target = || {
        only_fields(
            params,
            &[
                "request_key",
                "digest",
                "scope",
                "name",
                "version",
                "license",
                "source",
                "changes",
            ],
        )?;
        string(params, "digest")
    };
    loop {
        let mut running = RUNNING.lock().unwrap();
        match store
            .begin_persona_release(
                key,
                &params_digest,
                target(),
                |row| {
                    let package = checked_package(row)?;
                    let folders: Vec<_> = package.body["skills"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|entry| entry["skill"].as_str())
                        .filter(|name| prefrontal_base::skill_inventory::is_folder_skill_name(name))
                        .collect();
                    if !folders.is_empty() {
                        let text = format!(
                            "This persona uses skill folders of this computer, and they can't be published with it: {}. Publish them as skills first and name those, or take them out of the persona.",
                            folders.join(", ")
                        );
                        return Err(refusal(
                            "release_local_skills",
                            &text,
                            json!({"skills": folders}),
                        ));
                    }
                    manifest::name(params, &package)
                },
                |row, name, baseline| {
                    let package = checked_package(row)?;
                    if matches!(package.body["extends"].as_str(), Some("base" | "swe-head")) {
                        return Err(ErrorBody::new(
                            "release_builtin_base",
                            "This persona builds on a built-in persona, which can't be released. Base it on a catalog persona first.",
                        ));
                    }
                    private::verify_dependencies(&package, installed)?;
                    manifest::plan(params, name, row, package, data_dir, baseline)
                },
            )
            .map_err(store_error)?
        {
            ReleaseStart::Open(intent) => {
                if running.contains(files::path(&intent)) {
                    return Err(refusal(
                        "release_in_progress",
                        "This release is already being prepared. Wait for it to finish.",
                        json!({"name": intent.name}),
                    ));
                }
                reconcile(store, &intent)?;
            }
            ReleaseStart::Begun(intent) => {
                let path = files::path(&intent).to_owned();
                running.insert(path.clone());
                return Ok(Admission::Begin(intent, Running(path)));
            }
            ReleaseStart::Replay(reply) => return Ok(Admission::Replay(reply)),
            ReleaseStart::Missing(digest) => return Err(missing(&digest)),
            ReleaseStart::Refused(error) => return Err(error),
            ReleaseStart::KeyConflict => {
                return Err(authoring_error(
                    prefrontal_core_store::local_persona::AuthoringRefusal::RequestKeyConflict,
                ));
            }
        }
    }
}

fn put_folder(store: &AlfonsoCoreStore, intent: &ReleaseIntent) -> Result<(), ErrorBody> {
    if let Err(error) = files::put(intent) {
        // The atomic rename is the last fallible step of put. A failed write
        // can discard its intent; after a rename only reconciliation may do so.
        files::discard_temporary(intent).map_err(files::io_error)?;
        store
            .finish_persona_release(&intent.key, false)
            .map_err(store_error)?;
        return Err(error);
    }
    files::discard_temporary(intent).map_err(files::io_error)?;
    files::sync_parent(intent).map_err(files::io_error)
}

pub(super) fn reconcile_on_boot(store: &AlfonsoCoreStore) -> Result<(), ErrorBody> {
    let running = RUNNING.lock().unwrap();
    for intent in store.open_persona_releases().map_err(store_error)? {
        if !running.contains(files::path(&intent)) {
            reconcile(store, &intent)?;
        }
    }
    Ok(())
}

fn reconcile(store: &AlfonsoCoreStore, intent: &ReleaseIntent) -> Result<(), ErrorBody> {
    let complete = files::matches(intent).map_err(files::io_error)?;
    files::discard_temporary(intent).map_err(files::io_error)?;
    if complete {
        files::sync_parent(intent).map_err(files::io_error)?;
    }
    store
        .finish_persona_release(&intent.key, complete)
        .map_err(store_error)
}
