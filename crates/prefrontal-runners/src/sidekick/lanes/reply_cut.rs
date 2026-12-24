use super::{map, review, Lane, StageError};

pub(super) const OPEN_CODE_CUT: &str = "open_code_cut";

/// A clean runner stop and a valid submit can still wrap a stock refusal or
/// incomplete prose.
pub(super) fn check(lane: Lane, text: String) -> Result<String, StageError> {
    super::reply_declined::check(lane, &text)?;
    let open = open_code(&text);
    if open == Some(OpenCode::Fence) {
        return Err(cut(&text));
    }

    // Test decoded prose rather than the JSON encoding: it can escape both
    // line breaks and backslashes, and a review's source quotes are not prose.
    let structured = match lane {
        Lane::Explore | Lane::Map => map::parse_submit_text(&text).ok().map(|value| {
            if lane == Lane::Explore {
                check_prose(value["answer"].as_str())
            } else {
                check_prose(
                    value["ranges"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|range| range["why"].as_str()),
                )
            }
        }),
        Lane::Review => serde_json::from_str::<review::Reply>(&text)
            .ok()
            .map(|reply| {
                check_prose(
                    reply.notes.iter().map(String::as_str).chain(
                        reply
                            .flags
                            .iter()
                            .flat_map(|flag| [flag.reason.as_str(), flag.suggestion.as_str()]),
                    ),
                )
            }),
    };
    if let Some(result) = structured {
        result?;
    } else if open.is_some() {
        return Err(cut(&text));
    }
    Ok(text)
}

fn check_prose<'a>(fields: impl IntoIterator<Item = &'a str>) -> Result<(), StageError> {
    match fields.into_iter().find(|text| open_code(text).is_some()) {
        Some(text) => Err(cut(text)),
        None => Ok(()),
    }
}

fn cut(text: &str) -> StageError {
    StageError::incomplete_reply(
        OPEN_CODE_CUT,
        "The reply stopped inside an open code span, so the end of the answer is missing.",
        Some(text),
    )
}

#[derive(Debug, PartialEq, Eq)]
enum OpenCode {
    Inline,
    Fence,
}

fn open_code(text: &str) -> Option<OpenCode> {
    let mut fence = None;
    let mut inline = None;
    for line in text.lines() {
        let run = fence_run(line);
        if let Some((marker, width)) = fence {
            if run.is_some_and(|(m, w, tail)| {
                m == marker && w >= width && tail.trim_end_matches([' ', '\t']).is_empty()
            }) {
                fence = None;
            }
            continue;
        }
        if let Some((marker, width, tail)) = run {
            // A backtick fence cannot have backticks in its info string.
            if marker == b'~' || !tail.contains('`') {
                fence = Some((marker, width));
                continue;
            }
        }
        inline = inline_after_line(line, inline);
    }
    if fence.is_some() {
        Some(OpenCode::Fence)
    } else {
        inline.map(|_| OpenCode::Inline)
    }
}

fn fence_run(line: &str) -> Option<(u8, usize, &str)> {
    let trimmed = line.trim_start_matches(' ');
    if line.len() - trimmed.len() > 3 {
        return None;
    }
    let marker @ (b'`' | b'~') = *trimmed.as_bytes().first()? else {
        return None;
    };
    let width = trimmed.bytes().take_while(|byte| *byte == marker).count();
    (width >= 3).then(|| (marker, width, &trimmed[width..]))
}

fn inline_after_line(line: &str, mut inline: Option<usize>) -> Option<usize> {
    let mut bytes = line.as_bytes();
    let mut escaped = false;
    while let Some((&byte, rest)) = bytes.split_first() {
        bytes = rest;
        match byte {
            b'\\' if inline.is_none() => escaped = !escaped,
            b'`' if !escaped => {
                let rest_of_run = bytes.iter().take_while(|&&byte| byte == b'`').count();
                bytes = &bytes[rest_of_run..];
                let width = 1 + rest_of_run;
                match inline {
                    None => inline = Some(width),
                    Some(open) if open == width => inline = None,
                    Some(_) => {}
                }
            }
            _ => escaped = false,
        }
    }
    inline
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_open_code_in_plain_text_and_closed_json_submits() {
        for text in [
            "The file is at `$HOME/.local/share/",
            "The assignment is = `",
            "Example:\n```rust\nlet value = 1;",
            "Example:\n~~~~\ncode\n~~~",
            "Example:\n```\ncode\n``` not a closing fence",
            "A longer delimiter: ``literal ` inside",
            r"An even number of backslashes does not escape \\`this",
        ] {
            for reply in [
                text.to_string(),
                serde_json::json!({"answer": text}).to_string(),
            ] {
                let error = check(Lane::Explore, reply).unwrap_err();
                assert_eq!(error.code, OPEN_CODE_CUT, "{text:?}");
                assert!(error.message.contains(text), "{}", error.message);
            }
        }
        assert!(check(Lane::Explore, "```json\n{\"answer\":\"whole\"}".into()).is_err());
    }

    #[test]
    fn balanced_spans_and_fences_are_not_cuts() {
        for text in [
            "Read `src/lib.rs` and `src/main.rs`.",
            "A longer delimiter: ``literal ` inside``",
            r"An escaped backtick: \`",
            r"`a balanced span` and an escaped backtick: \\\`",
            "Example:\n```rust\n// An unmatched ` in code.\n```",
            "Example:\n  ~~~\n```\n  ~~~~\t\nRead `src/main.rs`.",
            "Example:\r\n````\r\n```\r\n`````",
        ] {
            for reply in [
                text.to_string(),
                serde_json::json!({"answer": text}).to_string(),
            ] {
                assert_eq!(check(Lane::Explore, reply.clone()), Ok(reply));
            }
        }
        let reply = "```json\n{\"answer\":\"Read `src/lib.rs`.\"}\n```".to_string();
        assert_eq!(check(Lane::Explore, reply.clone()), Ok(reply));
    }

    #[test]
    fn a_code_span_ending_in_a_backslash_is_not_a_cut() {
        for text in [
            r"On Windows the separator is `\`, not `/`.",
            r"Paths look like `C:\Users\` on that host.",
        ] {
            // The shared Markdown masker reads the span as closed code.
            assert!(!crate::markdown_code::mask_markdown_code(text).contains('`'));
            for reply in [
                text.to_string(),
                serde_json::json!({"answer": text}).to_string(),
            ] {
                assert_eq!(check(Lane::Explore, reply.clone()), Ok(reply), "{text:?}");
            }
        }
        let review = serde_json::json!({"flags": [{"path": "a.rs", "line": 1,
            "quote": "x", "reason": r"Calls `\` the separator; it is `/`."}]})
        .to_string();
        assert_eq!(check(Lane::Review, review.clone()), Ok(review));
    }

    #[test]
    fn checks_structured_map_and_review_prose_not_literal_source_quotes() {
        for (lane, reply) in [
            (
                Lane::Map,
                r#"{"ranges":[{"path":"a.rs","start_line":1,"end_line":2,"why":"Uses `x"}]}"#,
            ),
            (Lane::Review, r#"{"flags":[],"notes":["Refers to `x"]}"#),
        ] {
            assert_eq!(check(lane, reply.into()).unwrap_err().code, OPEN_CODE_CUT);
        }
        let reply = r#"{"flags":[{"path":"a.rs","line":1,"quote":"A literal ` in the source","reason":"Check `x`."}]}"#.to_string();
        assert_eq!(check(Lane::Review, reply.clone()), Ok(reply));
    }
}
