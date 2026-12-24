use std::collections::{HashMap, HashSet};
use std::ffi::OsString;

use serde_json::{json, Value};
use std::path::{Path, PathBuf};

/// Validate approvals, merge duplicates at their first caller-supplied position,
/// and default omitted modes to read so they cannot broaden access.
pub fn normalize(value: Option<&Value>) -> Result<Value, String> {
    let Some(value) = value else {
        return Ok(json!([]));
    };
    let entries = value
        .as_array()
        .ok_or_else(|| "allow_paths must be an array".to_string())?;
    if entries.len() > 64 {
        return Err("allow_paths accepts at most 64 entries".to_string());
    }
    let mut paths: Vec<(String, bool, bool)> = Vec::new();
    let mut positions: HashMap<String, usize> = HashMap::new();
    for (index, entry) in entries.iter().enumerate() {
        let invalid = |reason: &str| format!("allow_paths[{index}]: {reason}");
        let object = entry
            .as_object()
            .ok_or_else(|| invalid("expected an object with path and optional mode"))?;
        if object
            .keys()
            .any(|key| key != "path" && key != "mode" && key != "sibling")
        {
            return Err(invalid("unknown field"));
        }
        let path = object
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("path must be a string"))?;
        if !std::path::Path::new(path).is_absolute() {
            return Err(invalid("path must be absolute"));
        }
        // `~` is a literal character inside an absolute path (Windows short names such as
        // RUNNER~1); the absolute check above already refuses `~/x`, since home is never expanded.
        let has_parent_component = path.split(['/', '\\']).any(|part| part == "..");
        if path.contains(['*', '?', '[', ']', '{', '}', '\0']) || has_parent_component {
            return Err(invalid("path must be plain: no globs or .."));
        }
        let write = match object.get("mode") {
            None => false,
            Some(Value::String(mode)) if mode == "read" => false,
            Some(Value::String(mode)) if mode == "write" => true,
            _ => return Err(invalid("mode must be read or write")),
        };
        let sibling = match object.get("sibling") {
            None => false,
            Some(Value::Bool(sibling)) => *sibling,
            _ => return Err(invalid("sibling must be a boolean")),
        };
        if let Some(index) = positions.get(path).copied() {
            paths[index].1 |= write;
            paths[index].2 |= sibling;
        } else {
            positions.insert(path.to_owned(), paths.len());
            paths.push((path.to_owned(), write, sibling));
        }
    }
    Ok(Value::Array(
        paths
            .into_iter()
            .map(|(path, write, sibling)| {
                let mut entry = json!({"path": path, "mode": if write { "write" } else { "read" }});
                if sibling {
                    entry["sibling"] = json!(true);
                }
                entry
            })
            .collect(),
    ))
}

pub fn sibling_entries(value: &Value) -> Vec<(usize, String)> {
    value
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(index, entry)| {
            (entry.get("sibling").and_then(Value::as_bool) == Some(true))
                .then(|| {
                    entry
                        .get("path")
                        .and_then(Value::as_str)
                        .map(|path| (index, path.to_owned()))
                })
                .flatten()
        })
        .collect()
}

/// Allow sibling checkouts only for paths granted read or write access in the same allow_paths list.
pub fn validate_sibling_grants(siblings: &[(usize, String)], grants: &Value) -> Result<(), String> {
    let grants: HashSet<&str> = grants
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| {
            matches!(
                entry.get("mode").and_then(Value::as_str),
                Some("read" | "write")
            )
        })
        .filter_map(|entry| entry.get("path").and_then(Value::as_str))
        .collect();
    for (index, path) in siblings {
        if !grants.contains(path.as_str()) {
            return Err(format!(
                "allow_paths[{index}]: sibling path must also be a read or write grant in the same list"
            ));
        }
    }
    Ok(())
}

pub fn grant_list(value: &Value) -> Value {
    Value::Array(
        value
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| {
                Some(json!({
                    "path": entry.get("path")?.as_str()?,
                    "mode": entry.get("mode")?.as_str()?,
                }))
            })
            .collect(),
    )
}

/// Verify that every declared sibling is a separate, top-level Git checkout.
pub fn validate_sibling_checkouts(
    siblings: &[(usize, String)],
    own_worktree: &std::path::Path,
) -> Result<(), String> {
    let first_index = siblings
        .first()
        .map(|(index, _)| *index)
        .unwrap_or_default();
    let own_root = own_worktree.canonicalize().map_err(|error| {
        format!(
            "allow_paths[{first_index}]: cannot verify the worker's own worktree {}: {error}",
            own_worktree.display()
        )
    })?;
    let own_common = crate::worktree::discover_git_common_directory(&own_root)
        .ok()
        .map(std::path::PathBuf::from);
    for (index, path) in siblings {
        let invalid = |reason: &str| format!("allow_paths[{index}]: sibling {reason}: {path}");
        let sibling = std::path::Path::new(path);
        if !sibling.is_dir() {
            return Err(invalid("must be an existing directory"));
        }
        let mut command =
            crate::git_policy::operation_command(sibling, "git".as_ref(), "rev-parse".as_ref())
                .map_err(|error| invalid(&format!("could not inspect Git checkout ({error})")))?;
        command.args(["rev-parse", "--show-toplevel"]);
        let output = crate::call_keepalive::blocking::output(command)
            .map_err(|error| invalid(&format!("could not inspect Git checkout ({error})")))?;
        if !output.status.success() {
            return Err(invalid("must be the top level of a Git checkout"));
        }
        let top_level = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        // Git reports a drive path with forward slashes, even when the caller
        // supplied native backslashes or a verbatim drive prefix.
        #[cfg(windows)]
        let at_top_level =
            prefrontal_process::paths_equal(std::path::Path::new(&top_level), sibling);
        // The caller's path may lead through a link; Git reports the real folder.
        #[cfg(not(windows))]
        let at_top_level = sibling
            .canonicalize()
            .is_ok_and(|real| real == std::path::Path::new(&top_level));
        if !at_top_level {
            return Err(invalid("must be the top level of a Git checkout"));
        }
        let sibling_root = sibling
            .canonicalize()
            .map_err(|error| invalid(&format!("could not resolve checkout path ({error})")))?;
        if sibling_root == own_root
            || sibling_root.starts_with(&own_root)
            || own_root.starts_with(&sibling_root)
        {
            return Err(invalid(
                "must not be the worker's own repository or worktree",
            ));
        }
        let sibling_common = crate::worktree::discover_git_common_directory(&sibling_root)
            .ok()
            .map(std::path::PathBuf::from);
        if own_common.is_some() && own_common == sibling_common {
            return Err(invalid(
                "must not be another checkout of the worker's own repository",
            ));
        }
    }
    Ok(())
}

pub struct BoundRepositoryPath {
    pub index: usize,
    pub path: String,
    pub repository_root: PathBuf,
}

/// Resolve the checkout used as the worktree base, even when the launch starts
/// from a subdirectory or linked worktree.
pub fn bound_repository_root(source: &Path) -> Option<PathBuf> {
    let source = std::fs::canonicalize(source).ok()?;
    let mut command =
        crate::git_policy::operation_command(&source, "git".as_ref(), "rev-parse".as_ref()).ok()?;
    command.args(["rev-parse", "--show-toplevel"]);
    let output = crate::call_keepalive::blocking::output(command).ok()?;
    if !output.status.success() {
        return None;
    }
    let root = PathBuf::from(String::from_utf8_lossy(&output.stdout).trim());
    std::fs::canonicalize(root).ok()
}

fn canonical_allow_path(path: &Path) -> Option<PathBuf> {
    if let Ok(canonical) = std::fs::canonicalize(path) {
        return Some(canonical);
    }

    let mut suffix = Vec::<OsString>::new();
    let mut ancestor = path;
    loop {
        match std::fs::canonicalize(ancestor) {
            Ok(mut resolved) => {
                for component in suffix.iter().rev() {
                    resolved.push(component);
                }
                return Some(resolved);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                suffix.push(ancestor.file_name()?.to_os_string());
                ancestor = ancestor.parent()?;
            }
            Err(_) => return None,
        }
    }
}

/// Return the first allow_paths entry whose path resolves inside the repository bound to this worktree.
pub fn inside_bound_repository(
    approvals: &Value,
    repository_root: &Path,
) -> Option<BoundRepositoryPath> {
    let repository_root = std::fs::canonicalize(repository_root).ok()?;
    for (index, entry) in approvals.as_array()?.iter().enumerate() {
        let Some(path) = entry.get("path").and_then(Value::as_str) else {
            continue;
        };
        // Canonicalize each path before checking repository containment, so symlinks
        // cannot bypass the boundary check.
        let Some(canonical) = canonical_allow_path(Path::new(path)) else {
            continue;
        };
        if canonical.starts_with(&repository_root) {
            return Some(BoundRepositoryPath {
                index,
                path: path.to_owned(),
                repository_root,
            });
        }
    }
    None
}

pub fn recorded_list(
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> Option<Value> {
    serde_json::from_str::<Value>(task.initial_prompt_json.as_deref()?)
        .ok()?
        .get("allowPaths")
        .cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    #[test]
    fn shape_refusals() {
        for value in [
            json!({}),
            json!([prefrontal_test_support::test_absolute_path!("/outside")]),
            json!([{}]),
            json!([{"path": 1}]),
            json!([{"path": "relative"}]),
            json!([{"path": prefrontal_test_support::test_absolute_path!("/outside/*")}]),
            json!([{"path": prefrontal_test_support::test_absolute_path!("/outside/?")}]),
            json!([{"path": "~/outside"}]),
            json!([{"path": prefrontal_test_support::test_absolute_path!("/outside/../secret")}]),
            json!([{"path": prefrontal_test_support::test_absolute_path!("/outside"), "mode": "execute"}]),
            json!([{"path": prefrontal_test_support::test_absolute_path!("/outside"), "mode": null}]),
            json!([{"path": prefrontal_test_support::test_absolute_path!("/outside"), "sibling": null}]),
            json!([{"path": prefrontal_test_support::test_absolute_path!("/outside"), "other": true}]),
            json!(vec![
                json!({"path": prefrontal_test_support::test_absolute_path!("/outside")});
                65
            ]),
        ] {
            assert!(normalize(Some(&value)).is_err(), "accepted {value}");
        }
    }

    #[test]
    fn tilde_inside_an_absolute_path_is_a_literal_character() {
        // Windows short names (such as RUNNER~1) put `~` inside absolute paths; AFT accepts them.
        assert_eq!(
            normalize(Some(&json!([{"path": prefrontal_test_support::test_absolute_path!("/Users/example/RUNNER~1/work")}]))).unwrap(),
            json!([{"path": prefrontal_test_support::test_absolute_path!("/Users/example/RUNNER~1/work"), "mode": "read"}])
        );
        assert!(normalize(Some(&json!([{"path": "/outside\\..\\secret"}]))).is_err());
    }

    #[test]
    fn default_modes_merge_wider_and_preserve_first_occurrence() {
        assert_eq!(normalize(None).unwrap(), json!([]));
        assert_eq!(
            normalize(Some(&json!([
                {"path": prefrontal_test_support::test_absolute_path!("/z")},
                {"path": prefrontal_test_support::test_absolute_path!("/a"), "mode": "write"},
                {"path": prefrontal_test_support::test_absolute_path!("/a"), "mode": "read"},
                {"path": prefrontal_test_support::test_absolute_path!("/z"), "mode": "write"},
                {"path": prefrontal_test_support::test_absolute_path!("/b")}
            ])))
            .unwrap(),
            json!([
                {"path": prefrontal_test_support::test_absolute_path!("/z"), "mode": "write"},
                {"path": prefrontal_test_support::test_absolute_path!("/a"), "mode": "write"},
                {"path": prefrontal_test_support::test_absolute_path!("/b"), "mode": "read"}
            ])
        );
    }

    #[test]
    fn sibling_marker_survives_duplicate_merge_and_grant_list_strips_it() {
        let normalized = normalize(Some(&json!([
            {"path": prefrontal_test_support::test_absolute_path!("/z"), "sibling": true},
            {"path": prefrontal_test_support::test_absolute_path!("/a"), "mode": "write"},
            {"path": prefrontal_test_support::test_absolute_path!("/z"), "mode": "write"}
        ])))
        .unwrap();
        assert_eq!(
            normalized,
            json!([
                {"path": prefrontal_test_support::test_absolute_path!("/z"), "mode": "write", "sibling": true},
                {"path": prefrontal_test_support::test_absolute_path!("/a"), "mode": "write"}
            ])
        );
        assert_eq!(
            grant_list(&normalized),
            json!([
                {"path": prefrontal_test_support::test_absolute_path!("/z"), "mode": "write"},
                {"path": prefrontal_test_support::test_absolute_path!("/a"), "mode": "write"}
            ])
        );
        let siblings = sibling_entries(&normalized);
        assert_eq!(
            siblings,
            vec![(0, prefrontal_test_support::test_absolute_path!("/z").into())]
        );
        validate_sibling_grants(&siblings, &grant_list(&normalized)).unwrap();
    }

    #[test]
    fn sibling_requires_matching_read_or_write_grant() {
        let siblings = vec![(2, "/only-sibling".to_owned())];
        let error =
            validate_sibling_grants(&siblings, &json!([{"path": "/different", "mode": "read"}]))
                .unwrap_err();
        assert_eq!(
            error,
            "allow_paths[2]: sibling path must also be a read or write grant in the same list"
        );
    }

    fn init_git_checkout(path: &std::path::Path) {
        std::fs::create_dir_all(path).unwrap();
        for args in [
            vec!["init", "--quiet"],
            vec!["config", "user.name", "test"],
            vec!["config", "user.email", "test@example.invalid"],
        ] {
            assert!(Command::new("git")
                .arg("-C")
                .arg(path)
                .args(args)
                .status()
                .unwrap()
                .success());
        }
        std::fs::write(path.join("README.md"), "fixture\n").unwrap();
        for args in [
            vec!["add", "README.md"],
            vec!["commit", "-m", "fixture", "--quiet"],
        ] {
            assert!(Command::new("git")
                .arg("-C")
                .arg(path)
                .args(args)
                .status()
                .unwrap()
                .success());
        }
    }

    #[test]
    fn declared_sibling_must_be_a_top_level_distinct_git_checkout() {
        let own = prefrontal_test_support::ScratchDir::new("allow-path-own-repo");
        let sibling = prefrontal_test_support::ScratchDir::new("allow-path-sibling-repo");
        init_git_checkout(own.path());
        init_git_checkout(sibling.path());
        let sibling_path = sibling.path().to_string_lossy().into_owned();
        validate_sibling_checkouts(&[(0, sibling_path.clone())], own.path()).unwrap();
        #[cfg(unix)]
        {
            let links = prefrontal_test_support::ScratchDir::new("allow-path-links");
            let link = links.path().join("sibling");
            std::os::unix::fs::symlink(sibling.path(), &link).unwrap();
            let link = link.to_string_lossy().into_owned();
            validate_sibling_checkouts(&[(0, link)], own.path()).unwrap();
        }
        #[cfg(windows)]
        validate_sibling_checkouts(
            &[(
                0,
                sibling.path().canonicalize().unwrap().display().to_string(),
            )],
            own.path(),
        )
        .unwrap();

        let file = sibling
            .path()
            .join("README.md")
            .to_string_lossy()
            .into_owned();
        let file_error = validate_sibling_checkouts(&[(0, file)], own.path()).unwrap_err();
        assert!(file_error.contains("allow_paths[0]") && file_error.contains("existing directory"));

        let nested = sibling.path().join("subdir");
        std::fs::create_dir_all(&nested).unwrap();
        let nested_error =
            validate_sibling_checkouts(&[(0, nested.to_string_lossy().into_owned())], own.path())
                .unwrap_err();
        assert!(
            nested_error.contains("top level of a Git checkout"),
            "{nested_error}"
        );

        let own_path = own.path().to_string_lossy().into_owned();
        let own_error = validate_sibling_checkouts(&[(0, own_path)], own.path()).unwrap_err();
        assert!(own_error.contains("worker's own repository"), "{own_error}");

        let nested_repo = own.path().join("nested-repository");
        init_git_checkout(&nested_repo);
        let nested_repo_error = validate_sibling_checkouts(
            &[(0, nested_repo.to_string_lossy().into_owned())],
            own.path(),
        )
        .unwrap_err();
        assert!(
            nested_repo_error.contains("worker's own repository"),
            "{nested_repo_error}"
        );

        let not_git = prefrontal_test_support::ScratchDir::new("allow-path-not-git");
        let not_git_error = validate_sibling_checkouts(
            &[(0, not_git.path().to_string_lossy().into_owned())],
            own.path(),
        )
        .unwrap_err();
        assert!(
            not_git_error.contains("top level of a Git checkout"),
            "{not_git_error}"
        );
    }
}
