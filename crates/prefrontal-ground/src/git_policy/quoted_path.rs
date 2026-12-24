//! Decodes the pathnames Git quotes in its line-based output.

/// Git quotes a pathname (`core.quotePath`, on by default) whenever it holds a
/// byte outside printable ASCII, encoding each one as a `\nnn` octal escape plus
/// the usual C escapes. Decoding only `\"` and `\\` left those escapes standing as
/// literal text, so a declared `実装.rs` arrived here as `\345\256\237...` and
/// compared unequal to itself: the declared-dirt check saw unrelated dirt, which
/// the contract ALLOWS, and completion was granted for an implementation that was
/// never committed. The drift reader and evidence gate read raw bytes instead;
/// this reader keeps its text surface and decodes the grammar Git actually emits.
pub fn unquote_porcelain_path(path: &str) -> String {
    let path = path.trim();
    if path.len() < 2 || !path.starts_with('"') || !path.ends_with('"') {
        return path.to_string();
    }
    let inner = path[1..path.len() - 1].as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(inner.len());
    let mut index = 0;
    while index < inner.len() {
        let byte = inner[index];
        index += 1;
        if byte != b'\\' {
            out.push(byte);
            continue;
        }
        let Some(&escape) = inner.get(index) else {
            out.push(b'\\');
            break;
        };
        index += 1;
        match escape {
            b'a' => out.push(0x07),
            b'b' => out.push(0x08),
            b'f' => out.push(0x0c),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'v' => out.push(0x0b),
            b'"' => out.push(b'"'),
            b'\\' => out.push(b'\\'),
            b'0'..=b'7' => {
                // `\nnn`, one to three octal digits, one byte of a UTF-8 sequence.
                let mut value = u32::from(escape - b'0');
                for _ in 0..2 {
                    match inner.get(index) {
                        Some(&digit @ b'0'..=b'7') => {
                            value = value * 8 + u32::from(digit - b'0');
                            index += 1;
                        }
                        _ => break,
                    }
                }
                out.push(value as u8);
            }
            other => {
                // Not a grammar we know: keep both bytes rather than inventing one.
                out.push(b'\\');
                out.push(other);
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}
