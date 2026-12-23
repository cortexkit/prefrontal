/// Decode one whole git-quoted pathname strictly: the token must be a complete
/// C-quoted string with nothing after the closing quote, every escape must be
/// one git writes, and the bytes must be UTF-8. Anything else is `None`.
///
/// Callers that fence on decoded paths need to reject tokens that cannot be
/// decoded, rather than silently interpreting only part of a path.
pub fn decode_git_quoted_path(token: &str) -> Option<String> {
    let mut bytes = token.strip_prefix('"')?.bytes();
    let mut out = Vec::new();
    loop {
        let byte = bytes.next()?;
        match byte {
            b'"' => break,
            b'\\' => match bytes.next()? {
                b'n' => out.push(b'\n'),
                b't' => out.push(b'\t'),
                b'r' => out.push(b'\r'),
                b'a' => out.push(7),
                b'b' => out.push(8),
                b'f' => out.push(12),
                b'v' => out.push(11),
                b'\\' => out.push(b'\\'),
                b'"' => out.push(b'"'),
                first @ b'0'..=b'7' => {
                    let mut value = u32::from(first - b'0');
                    for _ in 0..2 {
                        let next = bytes.next()?;
                        if !(b'0'..=b'7').contains(&next) {
                            return None;
                        }
                        value = value * 8 + u32::from(next - b'0');
                    }
                    out.push(u8::try_from(value).ok()?);
                }
                _ => return None,
            },
            other => out.push(other),
        }
    }
    if bytes.next().is_some() {
        return None;
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod tests {
    use super::decode_git_quoted_path;

    #[test]
    fn decodes_complete_git_quoted_paths_and_rejects_ambiguous_tokens() {
        assert_eq!(
            decode_git_quoted_path("\"hello\\tworld\\040\\\"file\\\"\""),
            Some("hello\tworld \"file\"".into())
        );
        assert_eq!(decode_git_quoted_path("\"bad\\q\""), None);
        assert_eq!(decode_git_quoted_path("\"bad\\12\""), None);
        assert_eq!(decode_git_quoted_path("\"name\" trailing"), None);
        assert_eq!(decode_git_quoted_path("\"\\377\""), None);
    }
}
