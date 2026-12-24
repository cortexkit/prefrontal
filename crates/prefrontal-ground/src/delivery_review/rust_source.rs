//! Small byte-level Rust source scanning for delivery review: finds the
//! `#[cfg(test)]` regions of a file so test edits classify as verification code.

use super::LineRange;

/// Finds the line spans of items enabled by `#[cfg(test)]` or a cfg expression containing `test`.
/// This is deliberately a small lexer rather than a Rust parser: it ignores braces in regular/raw
/// strings, character literals, and line/nested-block comments, then follows braced items to their
/// matching brace and field/const-style items to a top-level comma or semicolon. It does not expand
/// macros or decide whether a more complex cfg expression is logically reachable.
pub(super) fn cfg_test_regions(source: &[u8]) -> Vec<LineRange> {
    let code = mask_rust_non_code(source);
    let mut regions = Vec::new();
    let mut cursor = 0;
    while cursor + 2 <= code.len() {
        let Some(relative) = code[cursor..].windows(2).position(|pair| pair == b"#[") else {
            break;
        };
        let attribute_start = cursor + relative;
        let Some(relative_end) = code[attribute_start + 2..]
            .iter()
            .position(|byte| *byte == b']')
        else {
            break;
        };
        let attribute_end = attribute_start + 2 + relative_end;
        let normalized = code[attribute_start + 2..attribute_end]
            .iter()
            .copied()
            .filter(|byte| !byte.is_ascii_whitespace())
            .collect::<Vec<_>>();
        cursor = attribute_end + 1;
        if !is_test_cfg_attribute(&normalized) {
            continue;
        }

        let mut item = cursor;
        loop {
            while code.get(item).is_some_and(u8::is_ascii_whitespace) {
                item += 1;
            }
            if code.get(item..item + 2) != Some(b"#[") {
                break;
            }
            let Some(end) = code[item + 2..].iter().position(|byte| *byte == b']') else {
                break;
            };
            item += end + 3;
        }
        if let Some(end) = decorated_item_end(&code, item) {
            regions.push(LineRange {
                start: line_number(source, attribute_start),
                end: line_number(source, end),
            });
        }
    }
    regions
}

fn is_test_cfg_attribute(attribute: &[u8]) -> bool {
    attribute.starts_with(b"cfg(")
        && attribute.ends_with(b")")
        && contains_token(attribute, b"test")
}

fn decorated_item_end(code: &[u8], item_start: usize) -> Option<usize> {
    let opening_brace = code[item_start..]
        .iter()
        .position(|byte| *byte == b'{')
        .map(|offset| item_start + offset);
    let first_terminator = code[item_start..]
        .iter()
        .position(|byte| matches!(*byte, b';' | b','))
        .map(|offset| item_start + offset);
    if first_terminator.is_some_and(|end| opening_brace.is_none_or(|brace| end < brace)) {
        return first_terminator;
    }
    if let Some(opening_brace) = opening_brace {
        let prefix = &code[item_start..opening_brace];
        let braced_item = [
            b"fn".as_slice(),
            b"struct",
            b"enum",
            b"union",
            b"impl",
            b"trait",
            b"mod",
        ]
        .iter()
        .any(|keyword| contains_token(prefix, keyword));
        if braced_item {
            let mut depth = 0usize;
            for (offset, byte) in code[opening_brace..].iter().enumerate() {
                match byte {
                    b'{' => depth += 1,
                    b'}' => {
                        depth = depth.saturating_sub(1);
                        if depth == 0 {
                            return Some(opening_brace + offset);
                        }
                    }
                    _ => {}
                }
            }
            return None;
        }
    }

    let mut braces = 0usize;
    let mut parentheses = 0usize;
    let mut brackets = 0usize;
    for (offset, byte) in code[item_start..].iter().enumerate() {
        match byte {
            b'{' => braces += 1,
            b'}' => braces = braces.saturating_sub(1),
            b'(' => parentheses += 1,
            b')' => parentheses = parentheses.saturating_sub(1),
            b'[' => brackets += 1,
            b']' => brackets = brackets.saturating_sub(1),
            b';' | b',' if braces == 0 && parentheses == 0 && brackets == 0 => {
                return Some(item_start + offset)
            }
            _ => {}
        }
    }
    None
}

fn contains_token(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .enumerate()
        .any(|(index, token)| {
            token == needle
                && index
                    .checked_sub(1)
                    .and_then(|previous| haystack.get(previous))
                    .is_none_or(|byte| !byte.is_ascii_alphanumeric() && *byte != b'_')
                && haystack
                    .get(index + needle.len())
                    .is_none_or(|byte| !byte.is_ascii_alphanumeric() && *byte != b'_')
        })
}

fn line_number(source: &[u8], offset: usize) -> usize {
    source[..offset.min(source.len())]
        .iter()
        .filter(|byte| **byte == b'\n')
        .count()
        + 1
}

fn mask_rust_non_code(source: &[u8]) -> Vec<u8> {
    let mut code = source.to_vec();
    let mut index = 0;
    while index < source.len() {
        if source.get(index..index + 2) == Some(b"//") {
            let end = source[index..]
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(source.len(), |offset| index + offset);
            blank_non_newlines(&mut code[index..end]);
            index = end;
        } else if source.get(index..index + 2) == Some(b"/*") {
            let start = index;
            index += 2;
            let mut depth = 1usize;
            while index < source.len() && depth > 0 {
                if source.get(index..index + 2) == Some(b"/*") {
                    depth += 1;
                    index += 2;
                } else if source.get(index..index + 2) == Some(b"*/") {
                    depth -= 1;
                    index += 2;
                } else {
                    index += 1;
                }
            }
            blank_non_newlines(&mut code[start..index]);
        } else if let Some((quote, hashes)) = raw_string_open(source, index) {
            let start = index;
            index = quote + 1;
            while index < source.len() {
                if source[index] == b'"'
                    && source
                        .get(index + 1..index + 1 + hashes)
                        .is_some_and(|closing| closing.iter().all(|byte| *byte == b'#'))
                {
                    index += 1 + hashes;
                    break;
                }
                index += 1;
            }
            blank_non_newlines(&mut code[start..index]);
        } else if source[index] == b'"' {
            let start = index;
            index += 1;
            while index < source.len() {
                if source[index] == b'\\' {
                    index = (index + 2).min(source.len());
                } else if source[index] == b'"' {
                    index += 1;
                    break;
                } else {
                    index += 1;
                }
            }
            blank_non_newlines(&mut code[start..index]);
        } else if source[index] == b'\'' {
            if let Some(end) = character_literal_end(source, index) {
                blank_non_newlines(&mut code[index..end]);
                index = end;
            } else {
                index += 1;
            }
        } else {
            index += 1;
        }
    }
    code
}

fn raw_string_open(source: &[u8], start: usize) -> Option<(usize, usize)> {
    let mut cursor = if source.get(start) == Some(&b'r') {
        start + 1
    } else if source.get(start..start + 2) == Some(b"br") {
        start + 2
    } else {
        return None;
    };
    let hash_start = cursor;
    while source.get(cursor) == Some(&b'#') {
        cursor += 1;
    }
    (source.get(cursor) == Some(&b'"')).then_some((cursor, cursor - hash_start))
}

fn character_literal_end(source: &[u8], start: usize) -> Option<usize> {
    let mut cursor = start + 1;
    while cursor < source.len() && source[cursor] != b'\n' {
        if source[cursor] == b'\\' {
            cursor = (cursor + 2).min(source.len());
        } else if source[cursor] == b'\'' {
            return Some(cursor + 1);
        } else {
            cursor += 1;
        }
    }
    None
}

fn blank_non_newlines(bytes: &mut [u8]) {
    for byte in bytes {
        if *byte != b'\n' {
            *byte = b' ';
        }
    }
}
