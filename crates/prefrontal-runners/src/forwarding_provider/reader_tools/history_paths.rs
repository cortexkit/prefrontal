use super::{git_bytes, DiffSide, BLOB_CAP, GIT_TIMEOUT};
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::ops::Bound::{Included, Unbounded};
use std::path::Path;

type Pathspec<'a> = (&'a str, String);

pub(super) fn missing<'a>(
    root: &Path,
    sides: &[DiffSide; 2],
    paths: &[Pathspec<'a>],
) -> Result<Option<&'a str>, String> {
    let mut remaining: Vec<_> = paths.iter().filter(|(_, path)| path != ".").collect();
    for side in sides {
        let mut args = match side {
            DiffSide::Commit(id) => vec!["ls-tree".into(), "--name-only".into(), id.clone()],
            DiffSide::Index => vec!["ls-files".into(), "--cached".into()],
            DiffSide::Worktree => {
                remaining.retain(|(_, path)| root.join(path).symlink_metadata().is_err());
                // A tracked path deleted from disk is still a side of the diff.
                vec!["ls-files".into(), "--cached".into()]
            }
        };
        if remaining.is_empty() {
            return Ok(None);
        }
        // ls-tree takes -z before its tree argument.
        args.insert(1, "-z".into());
        args.push("--".into());
        args.extend(remaining.iter().map(|(_, path)| path.clone()));
        let names = git_names(root, &args)?;
        remaining.retain(|(_, path)| !contains(&names, path));
    }
    Ok(remaining.first().map(|(named, _)| *named))
}

pub(super) fn unchanged<'a>(
    root: &Path,
    mut args: Vec<String>,
    paths: &[Pathspec<'a>],
) -> Result<Vec<&'a str>, String> {
    if let Some(stat) = args[..args.len() - paths.len()]
        .iter()
        .position(|arg| arg == "--stat")
    {
        args.remove(stat);
    }
    // A rename across requested paths changes both sides when each path is
    // diffed alone. List the delete and add separately to retain both names.
    args.splice(
        1..1,
        ["--name-only", "--no-renames", "-z"].map(String::from),
    );
    let names = git_names(root, &args)?;
    Ok(paths
        .iter()
        .filter_map(|(named, path)| (!contains(&names, path)).then_some(*named))
        .collect())
}

fn git_names(root: &Path, args: &[String]) -> Result<BTreeSet<Vec<u8>>, String> {
    let bytes = git_bytes(root, args, OsStr::new("git"), GIT_TIMEOUT, BLOB_CAP)?;
    if bytes.len() > BLOB_CAP {
        return Err("this history output is larger than git_history reads at once; narrow it with paths, a revision range or count".into());
    }
    Ok(bytes
        .split(|&byte| byte == 0)
        .filter(|name| !name.is_empty())
        .map(<[u8]>::to_vec)
        .collect())
}

fn contains(names: &BTreeSet<Vec<u8>>, path: &str) -> bool {
    // Git removes empty and dot components, but a trailing slash (or /.)
    // matches children only, not a file with the same spelling.
    let parts = path.split(std::path::is_separator);
    let children_only = matches!(parts.clone().next_back(), Some("" | "."));
    let mut prefix = parts
        .filter(|part| !matches!(*part, "" | "."))
        .collect::<Vec<_>>()
        .join("/")
        .into_bytes();
    if prefix.is_empty() {
        return !names.is_empty();
    }
    if !children_only && names.contains(prefix.as_slice()) {
        return true;
    }
    prefix.push(b'/');
    names
        .range::<[u8], _>((Included(prefix.as_slice()), Unbounded))
        .next()
        .is_some_and(|name| name.starts_with(&prefix))
}
