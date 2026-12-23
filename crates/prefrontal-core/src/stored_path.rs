//! Resolve persisted working-folder paths after the folder rename, without a
//! filesystem fallback. New paths must never reopen files in the old folder.

use std::path::{Path, PathBuf};

/// Translate only the working-folder component pair. Absolute paths and paths
/// relative to a repository use the same rule; unrelated names are untouched.
/// This is for live filesystem access, not paths inside a pinned Git revision.
pub fn resolve_stored_path(path: impl AsRef<Path>) -> PathBuf {
    let path = path.as_ref();
    let mut result = PathBuf::new();
    let mut changed = false;
    let mut components = path.components().peekable();
    while let Some(component) = components.next() {
        result.push(component.as_os_str());
        if component.as_os_str() == ".cortexkit"
            && components
                .peek()
                .is_some_and(|next| next.as_os_str() == "alfonso")
        {
            components.next();
            result.push("prefrontal");
            changed = true;
        }
    }
    if changed {
        result
    } else {
        path.to_path_buf()
    }
}

/// Decode a durable filesystem pointer at its read boundary. Frozen document
/// bytes and paths inside Git objects must not use this deserializer.
pub fn deserialize<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let path = <String as serde::Deserialize>::deserialize(deserializer)?;
    Ok(resolve_stored_path(&path).to_string_lossy().into_owned())
}

/// Decode a list of durable filesystem pointers with the same one-way mapping.
pub fn deserialize_paths<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<String>, D::Error> {
    let paths = <Vec<String> as serde::Deserialize>::deserialize(deserializer)?;
    Ok(paths
        .iter()
        .map(|path| resolve_stored_path(path).to_string_lossy().into_owned())
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_path_translation_is_one_way_and_component_scoped() {
        for (input, expected) in [
            (
                ".cortexkit/alfonso/specs/a.md",
                ".cortexkit/prefrontal/specs/a.md",
            ),
            (
                "/repo/.cortexkit/alfonso/a.md",
                "/repo/.cortexkit/prefrontal/a.md",
            ),
            (".cortexkit/prefrontal/a.md", ".cortexkit/prefrontal/a.md"),
            (
                ".cortexkit/alfonso-other/a.md",
                ".cortexkit/alfonso-other/a.md",
            ),
            ("/alfonso/a.md", "/alfonso/a.md"),
        ] {
            assert_eq!(resolve_stored_path(input), Path::new(expected));
        }
    }
}
