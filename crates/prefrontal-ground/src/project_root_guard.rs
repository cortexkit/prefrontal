//! Admission policy for roots that can start provider filesystem work.

use std::path::{Component, Path, PathBuf};

use subc_protocol::ErrorBody;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectRootRefusal {
    pub code: &'static str,
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RootInspectionError {
    TooBroad,
    Unavailable,
}

impl std::fmt::Display for ProjectRootRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ProjectRootRefusal {}

impl From<ProjectRootRefusal> for ErrorBody {
    fn from(error: ProjectRootRefusal) -> Self {
        ErrorBody::new(error.code, error.message)
    }
}

// Resolve existing prefixes as well as the final path: a missing child of a
// symlink must not hide a home-directory or filesystem-root alias.
fn resolved(path: &Path) -> std::io::Result<PathBuf> {
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                result.pop();
            }
            // A Windows disk prefix alone is drive-relative, not the root directory.
            Component::Prefix(_) => result.push(component.as_os_str()),
            other => {
                result.push(other.as_os_str());
                match result.canonicalize() {
                    Ok(canonical) => result = canonical,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
        }
    }
    Ok(result)
}

/// Refuse roots broad enough to index the machine or the user's entire home.
/// Empty and relative roots are not resolved against the daemon's working directory.
pub fn check_project_root(root: &Path, caller: &str) -> Result<(), ProjectRootRefusal> {
    inspect_project_root(root).map_err(|_| legacy_refusal(root, caller))
}

/// Distinguish an overly broad path from a failed filesystem inspection.
pub fn inspect_project_root(root: &Path) -> Result<(), RootInspectionError> {
    inspect_with_home(root, crate::user_home().as_deref())?;
    // `HOME` can name another folder than the Windows profile, and neither may be a project.
    // A Unix shell can also set it in its own path syntax, which names no folder here.
    #[cfg(windows)]
    if let Some(home) = std::env::var_os("HOME")
        .map(PathBuf::from)
        .filter(|home| home.is_absolute())
    {
        inspect_with_home(root, Some(&home))?;
    }
    Ok(())
}

/// Compares stored root strings without changing the exact-match contract on Unix.
pub fn root_paths_equal(left: &str, right: &str) -> bool {
    #[cfg(windows)]
    {
        prefrontal_process::paths_equal(Path::new(left), Path::new(right))
    }
    #[cfg(not(windows))]
    {
        left == right
    }
}

fn legacy_refusal(root: &Path, caller: &str) -> ProjectRootRefusal {
    let error = ProjectRootRefusal {
        code: "project_root_too_broad",
        message: format!(
            "{caller}: refusing project root {root:?}; provide an explicit absolute project directory, not a filesystem root, home directory, or ancestor of home"
        ),
    };
    eprintln!("[project-root] {error}");
    error
}

fn inspect_with_home(root: &Path, home: Option<&Path>) -> Result<(), RootInspectionError> {
    if !root.is_absolute() || root.parent().is_none() {
        return Err(RootInspectionError::TooBroad);
    }
    let home = home
        .filter(|home| home.is_absolute())
        .ok_or(RootInspectionError::Unavailable)?;
    let root = resolved(root).map_err(|_| RootInspectionError::Unavailable)?;
    let home = resolved(home).map_err(|_| RootInspectionError::Unavailable)?;
    if root.parent().is_none() || prefrontal_process::path_starts_with(&home, &root) {
        return Err(RootInspectionError::TooBroad);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check_with_home(
        root: &Path,
        home: Option<&Path>,
        caller: &str,
    ) -> Result<(), ProjectRootRefusal> {
        inspect_with_home(root, home).map_err(|_| legacy_refusal(root, caller))
    }

    #[test]
    fn picked_folder_root_guard_distinguishes_unavailable_home_from_a_broad_root() {
        let scratch = prefrontal_test_support::ScratchDir::new("picked-folder-guard");
        let root = scratch.path().ancestors().last().unwrap();
        assert_eq!(
            inspect_with_home(root, None),
            Err(RootInspectionError::TooBroad)
        );
        assert_eq!(
            inspect_with_home(scratch.path(), None),
            Err(RootInspectionError::Unavailable)
        );
        assert_eq!(
            check_with_home(scratch.path(), None, "guard-test")
                .unwrap_err()
                .code,
            "project_root_too_broad"
        );
    }

    #[test]
    fn refuses_broad_empty_and_relative_roots() {
        let scratch = prefrontal_test_support::ScratchDir::new("broad-project-roots");
        let parent = scratch.path().join("users");
        let home = parent.join("tester");
        for root in [
            scratch.path().ancestors().last().unwrap().to_owned(),
            parent,
            home.clone(),
            home.join("project/.."),
            PathBuf::new(),
            PathBuf::from("."),
        ] {
            assert_eq!(
                check_with_home(&root, Some(&home), "guard-test")
                    .unwrap_err()
                    .code,
                "project_root_too_broad",
                "{root:?}"
            );
        }
        assert!(check_with_home(&scratch.path().join("project"), None, "guard-test").is_err());
    }

    #[test]
    fn accepts_project_below_home_or_elsewhere() {
        let scratch = prefrontal_test_support::ScratchDir::new("narrow-project-roots");
        let home = scratch.path().join("users/tester");
        for root in [
            home.join("project"),
            scratch.path().join("work/project"),
            scratch.path().join("users/tester-other"),
        ] {
            check_with_home(&root, Some(&home), "guard-test").unwrap();
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_verbatim_root_resolves_without_opening_a_drive_relative_prefix() {
        let scratch = prefrontal_test_support::ScratchDir::new("verbatim-project-root");
        let path = scratch.path().canonicalize().unwrap();
        let home = path.join("Home").join("Person");
        assert!(check_with_home(&path.join("Project"), Some(&home), "guard-test").is_ok());
        assert!(check_with_home(&path.join("HOME"), Some(&home), "guard-test").is_err());
        assert!(check_with_home(&path.join("home-other"), Some(&home), "guard-test").is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn refuses_symlink_aliases_of_broad_roots() {
        let temp = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let alias = temp.path().join("alias");
        std::os::unix::fs::symlink("/", &alias).unwrap();
        let home = Path::new("/users/tester");
        assert!(check_with_home(&alias, Some(home), "guard-test").is_err());
        assert!(check_with_home(&alias.join("users/tester"), Some(home), "guard-test").is_err());
    }
}
