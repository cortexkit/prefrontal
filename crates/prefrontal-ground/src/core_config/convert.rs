//! Convert old settings files to the current setting names: the user file
//! once before declaring the managed schema, and workspace and project files
//! when startup has found their folders.

use std::{
    fs,
    io::{self, Write},
    ops::Range,
    path::{Path, PathBuf},
};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_jsonc::{jsonc_member_span, remove_member, set_member};

const OLD_TOP_LEVEL: &[&str] = &[
    "default_run_agent",
    "agents",
    "gather_context",
    "agent_tool_permissions",
    "agent_nodark",
    "comment_clarity",
    "disabled_hooks",
    "disabled_mcps",
    "flows",
    "harness",
    "alfonso_agent",
    "auto_update",
    "status_stamper",
    "subc",
    // Worker placement moved to routing's runner lists; prefrontal reads no
    // `substrates` setting any more.
    "substrates",
    "background_task",
    // The persona decides a head's tools, so these tool switches are gone.
    // `tools` also held `tools.mode` and the session-addressing switch.
    "disabled_agents",
    "disabled_tools",
    "initiation",
    "board",
    "websearch",
    "experimental",
    "tools",
    // Internal tuning values that are fixed in the code now.
    "retention",
    "recovery",
    "sidekick",
];
/// Settings removed inside blocks that stay. Each path is dropped from the file.
const REMOVED_NESTED: &[&[&str]] = &[
    &["autonomy", "k"],
    &["autonomy", "fyi_threshold"],
    &["autonomy", "block_threshold"],
    &["autonomy", "wait_max_ms"],
    &["autonomy", "danger_zone_floor"],
    &["workers", "silent_stall_stale_after_ms"],
    &["workers", "silent_stall_probe_interval_ms"],
    &["workers", "silent_stall_consecutive_probes"],
    &["workers", "silent_stall_resume_check_ms"],
    &["workers", "silent_stall_terminalize_after_ms"],
    &["workers", "unbound_launch_timeout_ms"],
    &["workers", "no_edits_since_launch_after_ms"],
    &["worktrees", "enabled"],
    &["worktrees", "pool", "slot_max_age_ms"],
    &["worktrees", "pool", "load_threshold_1m"],
    &["worktrees", "hydrate", "strategy"],
    &[
        "worktrees",
        "cleanup",
        "build_output",
        "max_checkouts_per_pass",
    ],
    &["worktrees", "cleanup", "build_output", "pass_budget_ms"],
];
/// The plugin's `background_task` block, whose one kept setting moved to
/// `workers`.
const MOVED_WORKER_SETTINGS: &[(&str, &str)] = &[("maxDepth", "max_depth")];
/// The worker-checkout copy lists moved to the repository's own
/// `.worktreeinclude` file, so they are dropped from settings files.
const MOVED_TO_WORKTREEINCLUDE: &[&[&str]] = &[
    &["worktrees", "hydrate", "copy"],
    &["worktrees", "hydrate", "exclude"],
];

/// A setting that has a new key: the old path, the new path, and the number
/// the old value is divided by to give the new unit (`None` copies the value).
struct Moved {
    from: &'static [&'static str],
    to: &'static [&'static str],
    divide_by: Option<f64>,
}

const MOVED_SETTINGS: &[Moved] = &[
    // Quiet hours hold notices, so they moved from `autonomy` to `notices`.
    Moved {
        from: &["autonomy", "quiet_hours"],
        to: &["notices", "quiet_hours"],
        divide_by: None,
    },
    Moved {
        from: &["worktrees", "review_grace_ms"],
        to: &["worktrees", "review_grace_hours"],
        divide_by: Some(3_600_000.0),
    },
    Moved {
        from: &["worktrees", "cleanup", "inactive_timeout_ms"],
        to: &["worktrees", "cleanup", "inactive_minutes"],
        divide_by: Some(60_000.0),
    },
    Moved {
        from: &["attachments", "max_bytes"],
        to: &["attachments", "max_mb"],
        divide_by: Some(1_048_576.0),
    },
    Moved {
        from: &["artifacts", "max_bytes"],
        to: &["artifacts", "max_mb"],
        divide_by: Some(1_048_576.0),
    },
];

/// Convert an old user settings file to the current shape: move settings that
/// moved and drop settings that were removed. Returns the converted text and
/// one line per changed setting (its JSON pointer, or `old -> new` for a
/// setting that moved), or `None` when the file needs no change.
pub fn converted(text: &str) -> Result<Option<(String, Vec<String>)>, String> {
    let Some((out, paths)) = converted_text(text)? else {
        return Ok(None);
    };
    super::schema::parse_config_text(&out).map_err(|issues| {
        format!(
            "the converted file would still fail prefrontal's settings check at {}",
            issues
                .iter()
                .map(|issue| issue.path.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )
    })?;
    Ok(Some((out, paths)))
}

/// Convert settings that moved or were removed across all file layers, without
/// checking the converted text against the schema.
pub fn converted_text(text: &str) -> Result<Option<(String, Vec<String>)>, String> {
    converted_settings(text, false)
}

fn converted_settings(
    text: &str,
    is_workspace_or_project: bool,
) -> Result<Option<(String, Vec<String>)>, String> {
    let original = crate::jsonc::parse_jsonc_value(text)?;
    let mut out = text.to_owned();
    let mut paths = Vec::new();
    for moved in MOVED_SETTINGS {
        let Some(value) = original.pointer(&pointer(moved.from)) else {
            continue;
        };
        if original.pointer(&pointer(moved.to)).is_none() {
            let value = match moved.divide_by {
                None => value.clone(),
                Some(divisor) => {
                    let Some(number) = value.as_f64() else {
                        return Err(format!(
                            "{} isn't a number, so it can't become {}",
                            pointer(moved.from),
                            pointer(moved.to)
                        ));
                    };
                    whole_or_fraction(number / divisor)
                }
            };
            set_member(&mut out, moved.to, &value)?;
        }
        if remove_with_comments(&mut out, moved.from)? {
            paths.push(format!("{} -> {}", pointer(moved.from), pointer(moved.to)));
        }
    }
    if let Some(preset) = original.pointer("/autonomy/preset") {
        // Both blocking presets required an answer even though the old
        // formula assigned them different scores. Preserve that guarantee.
        let level = match preset.as_str() {
            Some("close_watch" | "plan_gate") => json!(0),
            Some("checkpoint") => json!(0.4),
            Some("hands_off") => json!(0.9),
            _ => {
                return Err("Unknown value for /autonomy/preset. The file was not changed.".into())
            }
        };
        if original.pointer("/autonomy/level").is_some() {
            return Err("Both /autonomy/preset and /autonomy/level are set. Keep just one.".into());
        }
        set_member(&mut out, &["autonomy", "level"], &level)?;
        if remove_with_comments(&mut out, &["autonomy", "preset"])? {
            paths.push("/autonomy/preset -> /autonomy/level".into());
        }
    }
    if let Some(enabled) = original.pointer("/worktrees/pool/enabled") {
        // `pool.enabled` folded into `pool.size`: 0 means no pool. Before, a
        // pool ran only when enabled, with 2 checkouts unless sized.
        let size = original
            .pointer("/worktrees/pool/size")
            .and_then(Value::as_i64);
        let size = if enabled == &Value::Bool(true) {
            size.unwrap_or(2)
        } else {
            0
        };
        if size > 0 {
            set_member(&mut out, &["worktrees", "pool", "size"], &json!(size))?;
        } else {
            remove_with_comments(&mut out, &["worktrees", "pool", "size"])?;
        }
        if remove_with_comments(&mut out, &["worktrees", "pool", "enabled"])? {
            paths.push("/worktrees/pool/enabled -> /worktrees/pool/size".into());
        }
    }
    for path in MOVED_TO_WORKTREEINCLUDE {
        drop_member(&mut out, path, &mut paths)?;
    }
    if let Some(background) = original.get("background_task") {
        for &(legacy, key) in MOVED_WORKER_SETTINGS {
            if original
                .get("workers")
                .is_some_and(|workers| workers.get(key).is_some())
            {
                continue;
            }
            if let Some(value) = background.get(key).or_else(|| background.get(legacy)) {
                set_member(&mut out, &["workers", key], value)?;
            }
        }
    }
    for key in OLD_TOP_LEVEL {
        drop_member(&mut out, &[*key], &mut paths)?;
    }
    for path in REMOVED_NESTED {
        drop_member(&mut out, path, &mut paths)?;
    }
    if is_workspace_or_project
        && original.pointer("/remote_exec/enabled") == Some(&Value::Bool(true))
    {
        // Only the user can grant permission. Removing the request lets a
        // workspace or project inherit permission without losing an explicit veto.
        drop_member(&mut out, &["remote_exec", "enabled"], &mut paths)?;
    }
    if paths.is_empty() {
        return Ok(None);
    }
    Ok(Some((out, paths)))
}

/// A JSON pointer for a member path.
fn pointer(path: &[&str]) -> String {
    path.iter()
        .map(|part| format!("/{}", part.replace('~', "~0").replace('/', "~1")))
        .collect()
}

/// A converted number, written without a fraction when it has none.
fn whole_or_fraction(number: f64) -> Value {
    if number.fract() == 0.0 && number.abs() < 9_007_199_254_740_992.0 {
        json!(number as i64)
    } else {
        json!(number)
    }
}

fn drop_member(out: &mut String, path: &[&str], paths: &mut Vec<String>) -> Result<(), String> {
    if remove_with_comments(out, path)? {
        paths.push(pointer(path));
    }
    Ok(())
}

/// Remove a member and keep the comments inside its value. Returns whether
/// the member was there.
fn remove_with_comments(out: &mut String, path: &[&str]) -> Result<bool, String> {
    let mut removed = false;
    if let Some(span) = jsonc_member_span(out, path)? {
        // The span may include commas and surrounding comments that the editor
        // keeps. Save only comments between the member's key and value end.
        let old = &out[span.clone()];
        let tokens = tokens(old);
        let start = tokens.iter().position(|(tag, _)| *tag == b'"');
        let end = tokens
            .iter()
            .rposition(|(tag, _)| !matches!(tag, b',' | b'/'));
        let member = start
            .zip(end)
            .and_then(|(start, end)| tokens.get(start..=end));
        let comments: String = member
            .into_iter()
            .flatten()
            .filter_map(|(tag, span)| (*tag == b'/').then(|| &old[span.clone()]))
            .map(|c| format!("{c}\n"))
            .collect();
        if remove_member(out, path)? {
            if !comments.is_empty() {
                out.insert_str(0, &comments);
            }
            removed = true;
        }
    }
    Ok(removed)
}

// Input has already parsed as JSONC. Only string and comment spans carry
// multi-byte content; structural punctuation is copied without interpretation.
fn tokens(text: &str) -> Vec<(u8, Range<usize>)> {
    let bytes = text.as_bytes();
    let mut pos = 0;
    let mut result = Vec::new();
    while let Some(&tag) = bytes.get(pos) {
        let start = pos;
        pos += 1;
        match tag {
            b'"' => {
                while let Some(&next) = bytes.get(pos) {
                    pos += 1;
                    if next == b'"' {
                        break;
                    }
                    if next == b'\\' {
                        pos += 1;
                    }
                }
            }
            b'/' if bytes.get(pos) == Some(&b'/') => {
                while bytes.get(pos).is_some_and(|&next| next != b'\n') {
                    pos += 1;
                }
            }
            b'/' if bytes.get(pos) == Some(&b'*') => {
                pos += 1;
                while let Some(end) = bytes.get(pos..pos + 2) {
                    pos += 1;
                    if end == b"*/" {
                        pos += 1;
                        break;
                    }
                }
            }
            byte if byte.is_ascii_whitespace() => continue,
            _ => {}
        }
        result.push((tag, start..pos));
    }
    result
}

/// Convert the user settings file in place, keeping the original bytes in
/// `data`. Returns the changed settings, empty when nothing changed.
pub fn convert_user_file(path: &Path, data: &Path) -> Result<Vec<String>, String> {
    convert_file(path, data, converted)
}

/// Convert a workspace or project settings file (`<root>/.cortexkit/prefrontal.jsonc`)
/// in place, as [`convert_user_file`] does for the user file. The daemon checks
/// these files against their own layer, so the user-file check is not applied.
pub fn convert_layer_file(path: &Path, data: &Path) -> Result<Vec<String>, String> {
    convert_file(path, data, |text| converted_settings(text, true))
}

type Conversion = fn(&str) -> Result<Option<(String, Vec<String>)>, String>;

fn convert_file(path: &Path, data: &Path, convert: Conversion) -> Result<Vec<String>, String> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => meta,
        Ok(_) => return Ok(Vec::new()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.to_string()),
    };
    let old = fs::read_to_string(path).map_err(|error| error.to_string())?;
    let Some((new, changes)) = convert(&old)? else {
        return Ok(Vec::new());
    };
    let digest = Sha256::digest(old.as_bytes());
    let backup = data.join(format!(
        "prefrontal.before-managed-settings-{digest:x}.jsonc"
    ));
    crate::private_state::write_private_atomic(&backup, old.as_bytes())
        .map_err(|error| error.to_string())?;
    let temporary = path.with_extension(format!("managed-{}.tmp", std::process::id()));
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&temporary)
        .map_err(|error| error.to_string())?;
    let result = (|| {
        file.write_all(new.as_bytes())?;
        file.set_permissions(meta.permissions())?;
        file.sync_all()?;
        if fs::read(path)? != old.as_bytes() {
            return Err(io::Error::other(
                "the file changed while it was being converted; it is left as it is and converted at the next start",
            ));
        }
        drop(file);
        fs::rename(&temporary, path)
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(temporary);
        return Err(error.to_string());
    }
    Ok(changes)
}

pub fn backup_directory() -> PathBuf {
    if let Some(path) = crate::test_paths::scratch_path("settings-conversion") {
        return path;
    }
    PathBuf::from(cortexkit_store_types::resolve_data_home()).join(prefrontal_core::DATA_DIRECTORY)
}
