use std::{borrow::Cow, path::Path};

/// Converts verbatim Windows drive and UNC paths to their ordinary spelling.
/// Device and volume paths have no ordinary spelling and remain verbatim.
pub fn strip_windows_verbatim_prefix(path: &Path) -> Cow<'_, Path> {
    #[cfg(windows)]
    {
        use std::{
            ffi::OsString,
            os::windows::ffi::{OsStrExt, OsStringExt},
            path::{Component, PathBuf, Prefix},
        };

        if let Some(Component::Prefix(prefix)) = path.components().next() {
            let unc = match prefix.kind() {
                Prefix::VerbatimDisk(_) => false,
                Prefix::VerbatimUNC(..) => true,
                _ => return Cow::Borrowed(path),
            };
            let mut ordinary = Vec::new();
            if unc {
                ordinary.extend([u16::from(b'\\'); 2]);
            }
            ordinary.extend(path.as_os_str().encode_wide().skip(if unc { 8 } else { 4 }));
            return Cow::Owned(PathBuf::from(OsString::from_wide(&ordinary)));
        }
    }
    Cow::Borrowed(path)
}

/// Compares path components without touching the filesystem. On Windows, verbatim
/// prefixes and case differences do not affect the comparison.
pub fn paths_equal(left: &Path, right: &Path) -> bool {
    #[cfg(windows)]
    {
        windows_path_matches(left, right, true)
    }
    #[cfg(not(windows))]
    {
        left == right
    }
}

/// Tests for a whole-component ancestor, including the path itself.
pub fn path_starts_with(path: &Path, ancestor: &Path) -> bool {
    #[cfg(windows)]
    {
        windows_path_matches(path, ancestor, false)
    }
    #[cfg(not(windows))]
    {
        path.starts_with(ancestor)
    }
}

#[cfg(windows)]
fn windows_path_matches(path: &Path, prefix: &Path, exact: bool) -> bool {
    let path = strip_windows_verbatim_prefix(path);
    let prefix = strip_windows_verbatim_prefix(prefix);
    let mut path_components = path.components();
    prefix.components().all(|prefix| {
        path_components
            .next()
            .is_some_and(|part| component_eq_ignore_case(part.as_os_str(), prefix.as_os_str()))
    }) && (!exact || path_components.next().is_none())
}

#[cfg(windows)]
fn component_eq_ignore_case(left: &std::ffi::OsStr, right: &std::ffi::OsStr) -> bool {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Globalization::{CompareStringOrdinal, CSTR_EQUAL};

    // UNC prefixes contain separators inside a single component.
    fn wide(component: &std::ffi::OsStr) -> Vec<u16> {
        component
            .encode_wide()
            .map(|unit| {
                if unit == u16::from(b'/') {
                    u16::from(b'\\')
                } else {
                    unit
                }
            })
            .collect()
    }

    let left = wide(left);
    let right = wide(right);
    let (Ok(left_len), Ok(right_len)) = (i32::try_from(left.len()), i32::try_from(right.len()))
    else {
        return false;
    };
    // SAFETY: both vectors remain live and their lengths are passed explicitly.
    unsafe {
        CompareStringOrdinal(left.as_ptr(), left_len, right.as_ptr(), right_len, 1) == CSTR_EQUAL
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn strips_verbatim_drive_and_unc_prefixes() {
        assert_eq!(
            strip_windows_verbatim_prefix(Path::new(r"\\?\C:\Program Files\Git")),
            Path::new(r"C:\Program Files\Git")
        );
        assert_eq!(
            strip_windows_verbatim_prefix(Path::new(r"\\?\UNC\server\share\Git")),
            Path::new(r"\\server\share\Git")
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_paths_compare_ignoring_case_and_verbatim_prefixes() {
        assert!(paths_equal(
            Path::new(r"\\?\C:\Données\Git"),
            Path::new("c:/DONNÉES/git/")
        ));
        assert!(paths_equal(
            Path::new(r"\\?\UNC\server\share\Git"),
            Path::new("//SERVER/Share/git")
        ));
        assert!(!paths_equal(
            Path::new(r"C:\Données\Git"),
            Path::new(r"C:\Données\Git\bin")
        ));
    }

    #[cfg(windows)]
    #[test]
    fn windows_path_ancestor_matches_whole_components() {
        let drive_path = Path::new(r"\\?\C:\Données\Git");
        assert!(path_starts_with(drive_path, Path::new("c:/DONNÉES")));
        assert!(!path_starts_with(drive_path, Path::new("c:/DON")));
        assert!(!path_starts_with(drive_path, Path::new("d:/DONNÉES")));
        let unc_path = Path::new(r"\\?\UNC\Server\Share\home\Git");
        assert!(path_starts_with(unc_path, Path::new("//server/SHARE/home")));
        assert!(!path_starts_with(
            unc_path,
            Path::new("//server/SHARED/home")
        ));
    }

    // Unix paths can differ only by case and do not have Windows verbatim prefixes.
    #[cfg(unix)]
    #[test]
    fn unix_paths_keep_case_and_prefix() {
        let path = Path::new(r"\\?\C:\Git");
        assert_eq!(strip_windows_verbatim_prefix(path), path);
        assert!(!paths_equal(path, Path::new(r"\\?\C:\git")));
    }
}
