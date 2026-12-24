//! JSONC parsing shared by module domains that read operator-authored files.

use std::collections::BTreeSet;

use serde_json::Value;

/// Parse JSONC with comments, a UTF-8 BOM, trailing commas, and duplicate-key checks.
///
/// Comments are removed only outside strings, then the normalized document is
/// structurally scanned before serde constructs the value.
pub fn parse_jsonc_value(raw: &str) -> Result<Value, String> {
    let without_bom = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let without_comments = strip_comments(without_bom)?;
    let normalized = strip_trailing_commas(&without_comments);
    let mut cursor = 0;
    scan_value(&normalized, &mut cursor, MAX_NESTING_DEPTH)?;
    skip_whitespace(&normalized, &mut cursor);
    if cursor != normalized.len() {
        return Err("trailing input after the root value".to_string());
    }
    serde_json::from_str(&normalized).map_err(|error| error.to_string())
}

fn strip_comments(raw: &str) -> Result<String, String> {
    let mut output = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    let mut in_string = false;
    let mut escaped = false;
    while let Some(character) = chars.next() {
        if in_string {
            output.push(character);
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                in_string = false;
            }
            continue;
        }
        if character == '"' {
            in_string = true;
            output.push(character);
            continue;
        }
        if character == '/' && chars.peek() == Some(&'/') {
            chars.next();
            // A line comment ends at either line terminator. Ending only at a
            // line feed made a comment in a CR-delimited file swallow every
            // byte to the end of the file, and a valid inventory failed to
            // parse. The terminator is kept so the following line stays on
            // its own line for the structural scanner's byte offsets.
            for next in chars.by_ref() {
                if next == '\n' || next == '\r' {
                    output.push(next);
                    break;
                }
            }
            continue;
        }
        if character == '/' && chars.peek() == Some(&'*') {
            chars.next();
            let mut previous = '\0';
            let mut closed = false;
            for next in chars.by_ref() {
                if previous == '*' && next == '/' {
                    closed = true;
                    break;
                }
                previous = next;
            }
            if !closed {
                return Err("unterminated block comment".to_string());
            }
            // A block comment is a token separator, not nothing: removing it
            // outright fused `1/* old */0` into the number 10 and a malformed
            // file was accepted with an invented value. One space keeps the
            // boundary so the structural pass refuses the split token.
            output.push(' ');
            continue;
        }
        output.push(character);
    }
    if in_string {
        return Err("unterminated string".to_string());
    }
    Ok(output)
}

fn strip_trailing_commas(raw: &str) -> String {
    let mut output = String::with_capacity(raw.len());
    let chars = raw.chars().collect::<Vec<_>>();
    let mut in_string = false;
    let mut escaped = false;
    let mut index = 0;
    while index < chars.len() {
        let character = chars[index];
        if in_string {
            output.push(character);
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == '"' {
                in_string = false;
            }
            index += 1;
            continue;
        }
        if character == '"' {
            in_string = true;
            output.push(character);
            index += 1;
            continue;
        }
        if character == ',' {
            let mut lookahead = index + 1;
            while lookahead < chars.len() && chars[lookahead].is_ascii_whitespace() {
                lookahead += 1;
            }
            let mut previous = index;
            while previous > 0 && chars[previous - 1].is_ascii_whitespace() {
                previous -= 1;
            }
            let follows_value = previous > 0
                && (chars[previous - 1].is_ascii_alphanumeric()
                    || matches!(chars[previous - 1], '}' | ']' | '"'));
            if follows_value && lookahead < chars.len() && matches!(chars[lookahead], ']' | '}') {
                index += 1;
                continue;
            }
        }
        output.push(character);
        index += 1;
    }
    output
}

fn skip_whitespace(input: &str, cursor: &mut usize) {
    while *cursor < input.len() {
        let character = input[*cursor..]
            .chars()
            .next()
            .expect("cursor is inside input");
        if !character.is_ascii_whitespace() {
            break;
        }
        *cursor += character.len_utf8();
    }
}

fn scan_string(input: &str, cursor: &mut usize) -> Result<String, String> {
    let start = *cursor;
    if input.as_bytes().get(*cursor) != Some(&b'"') {
        return Err(format!("expected object key string at byte {cursor}"));
    }
    *cursor += 1;
    let mut escaped = false;
    while *cursor < input.len() {
        let character = input[*cursor..]
            .chars()
            .next()
            .expect("cursor is inside input");
        *cursor += character.len_utf8();
        if escaped {
            escaped = false;
        } else if character == '\\' {
            escaped = true;
        } else if character == '"' {
            return serde_json::from_str(&input[start..*cursor])
                .map_err(|error| format!("invalid JSON string: {error}"));
        }
    }
    Err("unterminated JSON string".to_string())
}

/// Nesting the structural scan admits before refusing the document.
///
/// serde_json refuses the 128th nested container on its own, but this scan runs
/// first and recurses once per level with no bound of its own, so a file with a
/// hundred thousand nested arrays overflowed the daemon's stack and aborted the
/// whole process, every session and campaign with it, before serde's refusal
/// could run. These files are operator-authored inventories and packs; nothing
/// real nests anywhere near this deep. The budget is serde's, so a document
/// this scan admits is one serde admits too, and the two refusals agree.
const MAX_NESTING_DEPTH: usize = 127;

fn scan_value(input: &str, cursor: &mut usize, depth_left: usize) -> Result<(), String> {
    skip_whitespace(input, cursor);
    let character = input[*cursor..]
        .chars()
        .next()
        .ok_or_else(|| "expected JSON value".to_string())?;
    if matches!(character, '{' | '[') && depth_left == 0 {
        return Err(format!(
            "nesting deeper than {MAX_NESTING_DEPTH} levels at byte {cursor}"
        ));
    }
    match character {
        '{' => {
            *cursor += 1;
            skip_whitespace(input, cursor);
            let mut keys = BTreeSet::new();
            if input.as_bytes().get(*cursor) == Some(&b'}') {
                *cursor += 1;
                return Ok(());
            }
            loop {
                skip_whitespace(input, cursor);
                let key = scan_string(input, cursor)?;
                if !keys.insert(key.clone()) {
                    return Err(format!("duplicate object key {key:?}"));
                }
                skip_whitespace(input, cursor);
                if input.as_bytes().get(*cursor) != Some(&b':') {
                    return Err(format!("expected ':' after object key {key:?}"));
                }
                *cursor += 1;
                scan_value(input, cursor, depth_left - 1)?;
                skip_whitespace(input, cursor);
                match input.as_bytes().get(*cursor) {
                    Some(b',') => {
                        *cursor += 1;
                        skip_whitespace(input, cursor);
                        if input.as_bytes().get(*cursor) == Some(&b'}') {
                            *cursor += 1;
                            return Ok(());
                        }
                    }
                    Some(b'}') => {
                        *cursor += 1;
                        return Ok(());
                    }
                    _ => return Err("expected ',' or '}' in object".to_string()),
                }
            }
        }
        '[' => {
            *cursor += 1;
            skip_whitespace(input, cursor);
            if input.as_bytes().get(*cursor) == Some(&b']') {
                *cursor += 1;
                return Ok(());
            }
            loop {
                scan_value(input, cursor, depth_left - 1)?;
                skip_whitespace(input, cursor);
                match input.as_bytes().get(*cursor) {
                    Some(b',') => {
                        *cursor += 1;
                        skip_whitespace(input, cursor);
                        if input.as_bytes().get(*cursor) == Some(&b']') {
                            *cursor += 1;
                            return Ok(());
                        }
                    }
                    Some(b']') => {
                        *cursor += 1;
                        return Ok(());
                    }
                    _ => return Err("expected ',' or ']' in array".to_string()),
                }
            }
        }
        '"' => {
            let _ = scan_string(input, cursor)?;
            Ok(())
        }
        _ => {
            let start = *cursor;
            while *cursor < input.len() {
                let current = input[*cursor..]
                    .chars()
                    .next()
                    .expect("cursor is inside input");
                if current.is_ascii_whitespace() || matches!(current, ',' | ']' | '}') {
                    break;
                }
                *cursor += current.len_utf8();
            }
            if start == *cursor {
                Err("expected JSON value".to_string())
            } else {
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The structural scan recurses once per nesting level ahead of serde's
    /// bounded parser; without a budget of its own a hundred thousand nested
    /// arrays in an operator-authored file overflowed the daemon's stack and
    /// aborted the whole process. The refusal has to arrive as an error from
    /// this function, on a thread with an ordinary stack, at a depth serde
    /// would also refuse.
    #[test]
    fn nesting_past_the_budget_is_a_parse_error_not_an_abort() {
        let deep_array = format!("{}0{}", "[".repeat(100_000), "]".repeat(100_000));
        let deep_object = format!("{}0{}", "{\"k\":".repeat(100_000), "}".repeat(100_000));
        for (label, input) in [("array", deep_array), ("object", deep_object)] {
            let result = std::thread::Builder::new()
                .stack_size(512 * 1024)
                .spawn(move || parse_jsonc_value(&input))
                .expect("spawn")
                .join()
                .expect("the parser must return, never abort");
            let error = result.expect_err(label);
            assert!(error.contains("nesting deeper than"), "{label}: {error}");
        }

        // The budget is serde's own, so ordinary documents are untouched: a
        // document exactly at the limit still parses.
        let at_limit = format!(
            "{}0{}",
            "[".repeat(MAX_NESTING_DEPTH),
            "]".repeat(MAX_NESTING_DEPTH)
        );
        parse_jsonc_value(&at_limit).expect("depth at the budget parses");
        let past_limit = format!(
            "{}0{}",
            "[".repeat(MAX_NESTING_DEPTH + 1),
            "]".repeat(MAX_NESTING_DEPTH + 1)
        );
        assert!(
            parse_jsonc_value(&past_limit).is_err(),
            "one past the budget refuses"
        );
    }

    #[test]
    fn comments_inside_strings_and_escaped_quotes_are_preserved() {
        let parsed = parse_jsonc_value(
            r#"{
                "url": "https://example.test//path",
                "block": "/* not a comment */",
                "quoted": "escaped \"// and /* markers */\"",
                "trailing": ",]}",
            }"#,
        )
        .expect("JSONC with string comment markers");

        assert_eq!(
            parsed,
            json!({
                "url": "https://example.test//path",
                "block": "/* not a comment */",
                "quoted": "escaped \"// and /* markers */\"",
                "trailing": ",]}",
            })
        );
    }

    /// A line comment ends at a carriage return as well as a line feed; the
    /// same object must parse under all three line-ending conventions.
    #[test]
    fn line_comments_end_at_either_line_terminator() {
        for (label, raw) in [
            ("lf", "{\n// operator note\n\"machines\": {}\n}"),
            ("cr", "{\r// operator note\r\"machines\": {}\r}"),
            ("crlf", "{\r\n// operator note\r\n\"machines\": {}\r\n}"),
        ] {
            let value = parse_jsonc_value(raw).unwrap_or_else(|error| panic!("{label}: {error}"));
            assert_eq!(value, serde_json::json!({"machines": {}}), "{label}");
        }
    }

    /// A block comment between two token fragments must not fuse them: the
    /// malformed spelling is refused, while a comment beside a whole value or
    /// between a value and its delimiter still parses.
    #[test]
    fn a_block_comment_separates_tokens_instead_of_fusing_them() {
        assert!(
            parse_jsonc_value("{\"max_cost\":1/* old limit */0}").is_err(),
            "split number must be refused, not read as 10"
        );
        assert!(
            parse_jsonc_value("{\"flag\":tr/* x */ue}").is_err(),
            "split literal must be refused"
        );
        assert_eq!(
            parse_jsonc_value("{\"max_cost\":1/* old limit */}").unwrap(),
            serde_json::json!({"max_cost": 1})
        );
        assert_eq!(
            parse_jsonc_value("{\"a\":1/* c */,\"b\":2}").unwrap(),
            serde_json::json!({"a": 1, "b": 2})
        );
    }

    #[test]
    fn line_and_block_comments_are_stripped() {
        let parsed = parse_jsonc_value(
            r#"{
                // line comment
                "one": 1,
                /* block
                   comment */
                "two": 2
            }"#,
        )
        .expect("JSONC comments");

        assert_eq!(parsed, json!({ "one": 1, "two": 2 }));
    }

    #[test]
    fn trailing_commas_are_accepted_after_objects_and_arrays() {
        let parsed = parse_jsonc_value(r#"{"items": [1, 2,], "nested": {"ok": true,},}"#)
            .expect("trailing commas");

        assert_eq!(parsed, json!({ "items": [1, 2], "nested": { "ok": true } }));
    }

    #[test]
    fn empty_containers_do_not_accept_a_comma_as_a_trailing_comma() {
        for raw in ["{,}", "[,]", "{ , }", "[ , ]"] {
            assert!(
                parse_jsonc_value(raw).is_err(),
                "an empty container must not accept a comma: {raw}"
            );
        }
    }

    #[test]
    fn unterminated_comments_and_strings_are_named_errors() {
        let comment_error = parse_jsonc_value("{}/* unfinished").expect_err("open block comment");
        assert!(
            comment_error.contains("unterminated block comment"),
            "{comment_error}"
        );

        for raw in [r#"{"value":"unfinished}"#, r#"{"value":"unfinished\"#] {
            let error = parse_jsonc_value(raw).expect_err("open string");
            assert!(
                error.contains("unterminated") && error.contains("string"),
                "{error}"
            );
        }
    }

    #[test]
    fn utf8_bom_is_accepted() {
        let parsed = parse_jsonc_value("\u{feff}{\"ok\":true}").expect("UTF-8 BOM");
        assert_eq!(parsed, json!({ "ok": true }));
    }

    #[test]
    fn duplicate_keys_are_refused_before_value_construction() {
        let error = parse_jsonc_value(r#"{"key": 1, "key": 2}"#).expect_err("duplicate key");
        assert!(error.contains("duplicate object key"));
    }
}

/// Lift `line L column C` out of a serde_json message.
pub fn serde_position(message: &str) -> Option<(u64, u64)> {
    let rest = message.rsplit("at line ").next()?;
    let mut parts = rest.split_whitespace();
    let line = parts.next()?.parse().ok()?;
    if parts.next()? != "column" {
        return None;
    }
    let column = parts.next()?.trim_end_matches(')').parse().ok()?;
    Some((line, column))
}
