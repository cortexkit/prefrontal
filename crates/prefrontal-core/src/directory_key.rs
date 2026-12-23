/// Directory keys are stored and compared only in this form. On Windows,
/// normalize the path syntax but preserve component case: key producers use
/// canonical filesystem paths for the component spelling. Unqualified strings
/// are not Windows directory paths and are left unchanged.
pub fn directory_key(path: &str) -> String {
    #[cfg(windows)]
    {
        let mut key = path.replace('/', "\\");
        let native = std::path::Path::new(&key);
        if !native.is_absolute() {
            return path.to_owned();
        }
        if let std::borrow::Cow::Owned(ordinary) =
            prefrontal_process::strip_windows_verbatim_prefix(native)
        {
            key = ordinary.to_string_lossy().into_owned();
        }
        if has_drive(&key) {
            key[..1].make_ascii_uppercase();
        }
        // Retain the separator if dropping it would turn a root into a relative path.
        let minimum = if has_drive(&key) { 3 } else { 1 };
        let length = key.trim_end_matches('\\').len().max(minimum);
        key.truncate(length);
        key
    }
    #[cfg(not(windows))]
    {
        path.to_owned()
    }
}

#[cfg(windows)]
fn has_drive(path: &str) -> bool {
    matches!(path.as_bytes(), [letter, b':', ..] if letter.is_ascii_alphabetic())
}

#[cfg(test)]
mod tests {
    use super::directory_key;

    #[test]
    fn directory_key_preserves_platform_identity() {
        for (input, windows) in [
            (
                r"\\?\c:\Users\example\Project\",
                r"C:\Users\example\Project",
            ),
            ("c:/Users/example/Project/", r"C:\Users\example\Project"),
            (r"\\?\UNC\Server\Share\Owner\", r"\\Server\Share\Owner"),
            ("//Server/Share/Owner/", r"\\Server\Share\Owner"),
            ("c:/", r"C:\"),
            ("c:", "c:"),
            ("/", "/"),
            ("/caller", "/caller"),
            ("", ""),
        ] {
            let expected = if cfg!(windows) { windows } else { input };
            assert_eq!(directory_key(input), expected);
            assert_eq!(directory_key(expected), expected);
        }
    }
}
