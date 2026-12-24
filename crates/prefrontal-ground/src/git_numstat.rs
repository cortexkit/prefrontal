//! Strict parsing of Git's NUL-delimited numstat output for delivery evidence.

use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct ChangedPath {
    pub path: String,
    pub additions: u64,
    pub deletions: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rename_from: Option<String>,
    pub binary: bool,
}

pub fn parse(bytes: &[u8]) -> Result<Vec<ChangedPath>, String> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let mut fields = bytes
        .strip_suffix(&[0])
        .unwrap_or(bytes)
        .split(|byte| *byte == 0);
    let mut paths = Vec::new();
    while let Some(record) = fields.next() {
        let mut columns = record.splitn(3, |byte| *byte == b'\t');
        let added = columns.next().unwrap_or_default();
        let deleted = columns
            .next()
            .ok_or_else(|| "numstat row is missing deletions".to_string())?;
        let inline_path = columns
            .next()
            .ok_or_else(|| "numstat row is missing path".to_string())?;
        let binary = added == b"-" && deleted == b"-";
        let (additions, deletions) = if binary {
            (0, 0)
        } else {
            (count(added)?, count(deleted)?)
        };
        let path_string = |raw: Option<&[u8]>| -> Result<String, String> {
            let raw = raw
                .filter(|raw| !raw.is_empty())
                .ok_or_else(|| "numstat row is missing a nonempty path".to_string())?;
            std::str::from_utf8(raw)
                .map(str::to_owned)
                .map_err(|_| "non-UTF-8 numstat path".to_string())
        };
        let (path, rename_from) = if inline_path.is_empty() {
            let old = path_string(fields.next())?;
            let new = path_string(fields.next())?;
            (new, Some(old))
        } else {
            (path_string(Some(inline_path))?, None)
        };
        paths.push(ChangedPath {
            path,
            additions,
            deletions,
            rename_from,
            binary,
        });
    }
    Ok(paths)
}

fn count(raw: &[u8]) -> Result<u64, String> {
    if raw.is_empty() || !raw.iter().all(u8::is_ascii_digit) {
        return Err("invalid git numstat count".to_string());
    }
    std::str::from_utf8(raw)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| "git numstat count overflows u64".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numstat_preserves_binary_rename_and_literal_path_bytes() {
        let paths =
            parse(b"2\t3\tpath\twith\nwhitespace\0-\t-\timage.bin\00\t0\t\0old.rs\0new.rs\0")
                .unwrap();
        assert_eq!(paths.len(), 3);
        assert_eq!(paths[0].path, "path\twith\nwhitespace");
        assert_eq!((paths[0].additions, paths[0].deletions), (2, 3));
        assert!(paths[1].binary);
        assert_eq!((paths[1].additions, paths[1].deletions), (0, 0));
        assert_eq!(paths[2].path, "new.rs");
        assert_eq!(paths[2].rename_from.as_deref(), Some("old.rs"));
    }

    #[test]
    fn numstat_rejects_malformed_counts_and_paths() {
        for bytes in [
            &b"bad\t1\ta.rs\0"[..],
            &b"1\tbad\ta.rs\0"[..],
            &b"-1\t0\ta.rs\0"[..],
            &b"+1\t0\ta.rs\0"[..],
            &b"18446744073709551616\t0\ta.rs\0"[..],
            &b"-\t1\ta.rs\0"[..],
            &b"0\t-\ta.rs\0"[..],
            &b"\t0\ta.rs\0"[..],
            &b"1\ta.rs\0"[..],
            &b"0\t0\t\0old.rs\0"[..],
            &b"0\t0\t\0\0new.rs\0"[..],
            &b"0\t0\t\xff\0"[..],
        ] {
            assert!(
                parse(bytes).is_err(),
                "accepted malformed numstat: {bytes:?}"
            );
        }
    }
}
