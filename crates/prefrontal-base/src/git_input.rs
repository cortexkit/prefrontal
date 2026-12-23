//! Validation and object resolution shared by Git readers.

use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GitObjectKind {
    Commit,
    Tree,
    Tag,
    Blob,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitObject {
    pub id: String,
    pub kind: GitObjectKind,
}

fn git_output(root: &Path, args: &[&str]) -> Result<String, String> {
    let mut command = crate::git_policy::operation_command(root, "git".as_ref(), args[0].as_ref())?;
    command.args(args);
    let output =
        crate::call_keepalive::blocking::output(command).map_err(|error| error.to_string())?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_string());
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// Resolve the named object before deciding whether the caller needs a commit
/// or a file snapshot. Peeling every name to a commit would reject real trees.
pub fn resolve_object(root: &Path, revision: &str) -> Result<GitObject, String> {
    refuse_option(revision, "Git revision")?;
    if revision.is_empty() {
        return Err("Git revision is empty".into());
    }
    let id = git_output(
        root,
        &[
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{revision}^{{object}}"),
        ],
    )
    .map_err(|cause| format!("unresolved revision {revision:?} in {}: Git could not resolve the named object: {cause}", root.display()))?;
    let kind = match git_output(root, &["cat-file", "-t", &id])?.as_str() {
        "commit" => GitObjectKind::Commit,
        "tree" => GitObjectKind::Tree,
        "tag" => GitObjectKind::Tag,
        "blob" => GitObjectKind::Blob,
        other => {
            return Err(format!(
                "named Git object `{revision}` has unsupported type `{other}`"
            ))
        }
    };
    Ok(GitObject { id, kind })
}

/// Commits and trees both carry immutable file snapshots. Preserve a commit's
/// identity; only an annotated tag needs dereferencing to its target object.
pub fn resolve_treeish(root: &Path, revision: &str) -> Result<GitObject, String> {
    let mut object = resolve_object(root, revision)?;
    if object.kind == GitObjectKind::Tag {
        object = resolve_object(root, &format!("{}^{{}}", object.id))?;
    }
    match object.kind {
        GitObjectKind::Commit | GitObjectKind::Tree => Ok(object),
        kind => Err(format!(
            "named Git object `{revision}` is a {}; comment review requires a commit or tree",
            match kind {
                GitObjectKind::Blob => "blob",
                GitObjectKind::Tag => "tag",
                _ => unreachable!(),
            }
        )),
    }
}

/// Refuse option-looking names even at call sites that also fence Git's parser.
pub fn refuse_option(value: &str, kind: &str) -> Result<(), String> {
    if value.trim().starts_with('-') {
        return Err(format!(
            "{kind} refused: {value:?}; names beginning with '-' are not allowed"
        ));
    }
    Ok(())
}
