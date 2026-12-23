//! Core's record of the administrative files it expects Git to read in a worker checkout.
//!
//! Until AFT's Linux sandbox port ships, a worker can write the common Git config.
//! Core does not seal that file: it belongs to the user, who may legitimately edit it.
//! Protection of the common config on Linux depends on AFT's sandbox port.

use super::{read_regular, WorkerGit};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::OnceLock,
};

mod cleanup;
mod names;
pub(crate) use cleanup::{prune_orphan_seals, CheckoutSealCleanup};
pub(super) use names::CandidateSeals;

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Fingerprints {
    config: Option<String>,
    commondir: String,
    gitdir: String,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Seal {
    pub(super) common: PathBuf,
    pub(super) admin: PathBuf,
    pub(super) source: Option<PathBuf>,
    pub(super) base: Option<String>,
    // Older seals identify the checkout only by the hash in their filename.
    #[serde(default)]
    checkout: Option<PathBuf>,
    fingerprints: Fingerprints,
}

fn private_root() -> &'static Path {
    static ROOT: OnceLock<PathBuf> = OnceLock::new();
    ROOT.get_or_init(|| {
        crate::test_paths::shared_scratch_path("worker-git").unwrap_or_else(|| {
            crate::worktree::data_dir()
                .join(prefrontal_core::DATA_DIRECTORY)
                .join("worker-git")
        })
    })
}

fn seal_directory() -> Cow<'static, Path> {
    #[cfg(test)]
    if let Some(dir) = TEST_SEAL_DIRECTORY.with_borrow(Clone::clone) {
        return Cow::Owned(dir);
    }
    static DIRECTORY: OnceLock<PathBuf> = OnceLock::new();
    Cow::Borrowed(DIRECTORY.get_or_init(|| private_root().join("seals")))
}

#[cfg(test)]
thread_local! {
    static TEST_SEAL_DIRECTORY: std::cell::RefCell<Option<PathBuf>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn with_isolated_seals(run: impl FnOnce()) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            names::invalidate();
            TEST_SEAL_DIRECTORY.set(None);
        }
    }
    // Other tests write seals concurrently; listing counts need a private directory and cache.
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    TEST_SEAL_DIRECTORY.set(Some(scratch.path().join("seals")));
    let _reset = Reset;
    run();
}

pub(super) fn seal_path(checkout: &Path) -> PathBuf {
    seal_directory().join(seal_filename(checkout))
}

fn seal_filename(checkout: &Path) -> String {
    #[cfg(windows)]
    let key = checkout.to_str().map(prefrontal_core::directory_key);
    #[cfg(windows)]
    let checkout = key.as_deref().map(Path::new).unwrap_or(checkout);
    let hash = Sha256::digest(checkout.as_os_str().as_encoded_bytes());
    format!("{hash:x}.json")
}

fn known_path(checkout: &Path) -> PathBuf {
    seal_path(checkout).with_extension("known")
}

fn mark_known(checkout: &Path) -> Result<(), String> {
    names::write(&known_path(checkout), b"worker\n").map_err(|error| error.to_string())
}

pub(super) fn empty_hooks() -> Result<PathBuf, String> {
    let path = private_root().join("empty-hooks");
    crate::private_state::create_private_dir(&path).map_err(|error| error.to_string())?;
    if fs::read_dir(&path)
        .map_err(|error| error.to_string())?
        .next()
        .is_some()
    {
        return Err(format!(
            "prefrontal's empty hooks folder {} has files in it; it must stay empty, so Git in worker checkouts is refused until they are removed",
            path.display()
        ));
    }
    path.canonicalize().map_err(|error| error.to_string())
}

pub(super) fn load(checkout: &Path) -> Result<Option<Seal>, String> {
    load_path(checkout, seal_path(checkout))
}

#[cfg(test)]
thread_local! {
    pub(super) static FILE_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static NAME_LISTINGS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn load_path(checkout: &Path, path: PathBuf) -> Result<Option<Seal>, String> {
    #[cfg(test)]
    FILE_PROBES.set(FILE_PROBES.get() + 1);
    let input = read_regular(&path).map_err(|error| error.to_string())?;
    if input.is_none()
        && path
            .with_extension("known")
            .try_exists()
            .map_err(|error| error.to_string())?
    {
        return Err(super::refusal(
            &checkout.to_string_lossy(),
            "no protected Git metadata seal",
        ));
    }
    input
        .map(|bytes| serde_json::from_slice(&bytes).map_err(|error| error.to_string()))
        .transpose()
}

fn fingerprint(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn read_link_file(admin: &Path, name: &str) -> Result<Vec<u8>, String> {
    read_regular(&admin.join(name))
        .and_then(|input| input.ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, name)))
        .map_err(|error| format!("{name}: {error}"))
}

fn link_path(admin: &Path, bytes: &[u8]) -> Result<PathBuf, String> {
    let value = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
    Ok(admin.join(value.trim_end_matches(['\r', '\n'])))
}

impl WorkerGit {
    fn capture_seal(&self) -> Result<(Seal, Option<Vec<u8>>), String> {
        let commondir = read_link_file(&self.admin, "commondir")?;
        let gitdir = read_link_file(&self.admin, "gitdir")?;
        if link_path(&self.admin, &commondir)?
            .canonicalize()
            .as_deref()
            .ok()
            != Some(&self.common)
        {
            return Err("commondir does not name the recorded common directory".into());
        }
        let pointer = link_path(&self.admin, &gitdir)?;
        // Compare the registration without reading or following the checkout pointer.
        if pointer.file_name() != Some(".git".as_ref())
            || pointer
                .parent()
                .and_then(|path| path.canonicalize().ok())
                .as_ref()
                != Some(&self.checkout)
        {
            return Err("gitdir does not name the recorded checkout".into());
        }
        let config = read_regular(&self.admin.join("config.worktree"))
            .map_err(|error| format!("config.worktree: {error}"))?;
        Ok((
            Seal {
                common: self.common.clone(),
                admin: self.admin.clone(),
                source: self.source.clone(),
                base: self.base.clone(),
                checkout: Some(self.checkout.clone()),
                fingerprints: Fingerprints {
                    config: config.as_deref().map(fingerprint),
                    commondir: fingerprint(&commondir),
                    gitdir: fingerprint(&gitdir),
                },
            },
            config,
        ))
    }

    pub(super) fn verify_seal(&self) -> Result<(), String> {
        match load(&self.checkout)? {
            Some(sealed) => self.verify_fingerprints(sealed),
            None => self.enroll_on_first_use(),
        }
    }

    fn verify_fingerprints(&self, sealed: Seal) -> Result<(), String> {
        let (actual, config) = self.capture_seal()?;
        if sealed.common != actual.common
            || sealed.admin != actual.admin
            || sealed.fingerprints != actual.fingerprints
        {
            self.check_config_bytes(config.as_deref())?;
            return Err("protected Git metadata changed".into());
        }
        Ok(())
    }

    fn enroll_on_first_use(&self) -> Result<(), String> {
        crate::worktree::with_git_config_lock(|| {
            // A parallel Git command may have sealed or refused this checkout
            // while this command was waiting for the lock.
            if let Some(sealed) = load(&self.checkout)? {
                return self.verify_fingerprints(sealed);
            }
            if let Err(error) = self.seal_new_checkout() {
                // A WorkerGit handle can outlive successful removal. Do not recreate the
                // deleted marker when both the checkout and its registration are gone.
                if !(cleanup::definitely_absent(&self.checkout)
                    && cleanup::definitely_absent(&self.admin))
                {
                    mark_known(&self.checkout)?;
                }
                return Err(error);
            }
            Ok(())
        })
    }

    pub(super) fn seal_new_checkout(&self) -> Result<(), String> {
        let (seal, config) = self.capture_seal()?;
        self.check_config_bytes(config.as_deref())?;
        self.save_seal(&seal)
    }

    pub(super) fn renew_config_seal(&self) -> Result<(), String> {
        let sealed = load(&self.checkout)?.ok_or("no protected Git metadata seal")?;
        let (mut actual, config) = self.capture_seal()?;
        if sealed.common != actual.common
            || sealed.admin != actual.admin
            || sealed.fingerprints.commondir != actual.fingerprints.commondir
            || sealed.fingerprints.gitdir != actual.fingerprints.gitdir
        {
            return Err("protected Git registration changed".into());
        }
        self.check_config_bytes(config.as_deref())?;
        actual.base = sealed.base.or(actual.base);
        actual.source = sealed.source.or(actual.source);
        self.save_seal(&actual)
    }

    fn save_seal(&self, seal: &Seal) -> Result<(), String> {
        let bytes = serde_json::to_vec(seal).map_err(|error| error.to_string())?;
        names::write(&seal_path(&self.checkout), &bytes).map_err(|error| error.to_string())?;
        if !known_path(&self.checkout).exists() {
            mark_known(&self.checkout)?;
        }
        Ok(())
    }
}
