//! Recover a Cargo config and thread marker published in that order.

use super::{
    files, generated_config, old_threads, read, update_config, CONFIG, MARKER, THREAD_KEYS,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::Read;
use std::path::Path;

pub(super) const NAME: &str = "alfonso-budget-intent";
const MAX_BYTES: u64 = 256;
const BAD_INTENT: &str = "invalid worktree Cargo budget intent";
const UNRECOGNIZED_PAIR: &str = "worktree Cargo budget no longer matches its interrupted update";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    version: u8,
    config_before: Option<String>,
    config_after: String,
    threads_before: Option<u64>,
    threads_after: Option<u64>,
}

fn digest(config: &str) -> String {
    format!("{:x}", Sha256::digest(config.as_bytes()))
}

fn threads(marker: Option<&str>) -> Result<Option<u64>, String> {
    marker
        .map(|marker| {
            old_threads(marker)
                .and_then(|line| line.parse().ok())
                .ok_or_else(|| BAD_INTENT.to_owned())
        })
        .transpose()
}

fn marker(threads: Option<u64>) -> Option<String> {
    threads.map(|count| format!("{count}\n"))
}

impl Intent {
    fn encode(&self) -> Result<String, String> {
        serde_json::to_string(self).map_err(|error| error.to_string())
    }

    fn decode(file: &File) -> Result<Self, String> {
        let mut bytes = String::new();
        file.take(MAX_BYTES + 1)
            .read_to_string(&mut bytes)
            .map_err(|error| error.to_string())?;
        let intent: Self = serde_json::from_str(&bytes).map_err(|_| BAD_INTENT.to_owned())?;
        let valid_digest = |digest: &str| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        };
        if bytes.len() as u64 > MAX_BYTES
            || intent.version != 1
            || !valid_digest(&intent.config_after)
            || intent
                .config_before
                .as_deref()
                .is_some_and(|digest| !valid_digest(digest) || digest == intent.config_after)
            || intent.threads_before == intent.threads_after
            || intent
                .threads_before
                .is_some_and(|count| !(1..=1024).contains(&count))
            || intent
                .threads_after
                .is_some_and(|count| !(1..=crate::build_budget::MAX_TEST_THREADS).contains(&count))
            || intent.encode()? != bytes
        {
            return Err(BAD_INTENT.into());
        }
        Ok(intent)
    }
}

pub(super) fn publish_pair(
    dir: &File,
    before: (Option<&str>, Option<&str>),
    after: (&str, Option<&str>),
) -> Result<(), String> {
    let intent = Intent {
        version: 1,
        config_before: before.0.map(digest),
        config_after: digest(after.0),
        threads_before: threads(before.1)?,
        threads_after: threads(after.1)?,
    };
    files::check_contents(dir, CONFIG, before.0)?;
    files::check_contents(dir, MARKER, before.1)?;
    let guard = files::create_intent(dir, &intent.encode()?)?;
    #[cfg(test)]
    interrupt(CrashPoint::Intent)?;
    files::update(dir, CONFIG, before.0, Some(after.0))?;
    #[cfg(test)]
    interrupt(CrashPoint::Config)?;
    files::verify_intent(dir, &guard)?;
    files::check_contents(dir, CONFIG, Some(after.0))?;
    files::update(dir, MARKER, before.1, after.1)?;
    #[cfg(test)]
    interrupt(CrashPoint::Marker)?;
    files::check_contents(dir, CONFIG, Some(after.0))?;
    files::check_contents(dir, MARKER, after.1)?;
    files::retire_intent(dir, &guard)
}

/// Called only after readiness has verified the configured container and its Git checkout.
pub(super) fn recover(dir: &File, parent: &Path, guard: File) -> Result<(), String> {
    guard
        .try_lock()
        .map_err(|error| format!("cannot recover worktree Cargo budget intent: {error}"))?;
    files::verify_intent(dir, &guard)?;
    let intent = Intent::decode(&guard)?;
    let config = read(dir, CONFIG)?;
    let current_marker = read(dir, MARKER)?;
    let config_digest = config.as_deref().map(digest);
    let before_marker = marker(intent.threads_before);
    let after_marker = marker(intent.threads_after);

    if config_digest == intent.config_before && current_marker == before_marker {
        // Nothing was published. Drop the intent so readiness can use the
        // latest settings rather than trying to recreate an old desired config.
        if config
            .as_deref()
            .is_some_and(|text| !generated_config(text))
        {
            return Err(UNRECOGNIZED_PAIR.into());
        }
    } else if config_digest.as_deref() == Some(intent.config_after.as_str())
        && (current_marker == before_marker || current_marker == after_marker)
    {
        let config = config.as_deref().ok_or(UNRECOGNIZED_PAIR)?;
        validate_published_config(config, parent, after_marker.as_deref())?;
        if current_marker != after_marker {
            files::verify_intent(dir, &guard)?;
            files::check_contents(dir, CONFIG, Some(config))?;
            files::update(
                dir,
                MARKER,
                before_marker.as_deref(),
                after_marker.as_deref(),
            )?;
        }
        files::check_contents(dir, CONFIG, Some(config))?;
        files::check_contents(dir, MARKER, after_marker.as_deref())?;
    } else {
        // In particular, config-before with marker-after cannot result from
        // this write order. Neither a different marker nor a changed config
        // can be treated as part of the interrupted transition.
        return Err(UNRECOGNIZED_PAIR.into());
    }
    files::retire_intent(dir, &guard)
}

fn validate_published_config(
    config: &str,
    parent: &Path,
    marker: Option<&str>,
) -> Result<(), String> {
    if !generated_config(config) {
        return Err(UNRECOGNIZED_PAIR.into());
    }
    let parsed = toml::from_str::<toml::Table>(config).map_err(|_| UNRECOGNIZED_PAIR)?;
    let env = parsed.get("env");
    let thread_count = THREAD_KEYS
        .iter()
        .filter(|key| env.and_then(|table| table.get(**key)).is_some())
        .count();
    let wrapper = parsed
        .get("build")
        .and_then(|table| table.get("rustc-wrapper"))
        .and_then(toml::Value::as_str);
    if thread_count == 1 {
        return Err(UNRECOGNIZED_PAIR.into());
    }
    // Validate known wrapper ownership and the exact generated thread lines.
    // Removing the thread lines in memory uses the same canonical spelling and
    // semantic checks required for real edits, without touching unrelated keys.
    update_config(config, parent, marker.and_then(old_threads), wrapper, None)
        .map_err(|_| UNRECOGNIZED_PAIR)?;
    Ok(())
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum CrashPoint {
    Intent,
    Config,
    Marker,
}

#[cfg(test)]
thread_local! {
    static INTERRUPT: std::cell::Cell<Option<CrashPoint>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(super) fn interrupt_next(point: CrashPoint) {
    INTERRUPT.with(|next| next.set(Some(point)));
}

#[cfg(test)]
fn interrupt(point: CrashPoint) -> Result<(), String> {
    INTERRUPT.with(|next| {
        if next.get() == Some(point) {
            next.set(None);
            Err(format!("simulated interruption after publishing {point:?}"))
        } else {
            Ok(())
        }
    })
}
