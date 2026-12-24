use std::collections::VecDeque;

use super::{heredoc_comment_start, push, Span};

#[derive(Clone, Copy)]
enum Frame {
    Code { end: Option<u8>, word_start: bool },
    Parameter,
    Arithmetic { depth: usize },
    Single,
    Double,
    Ansi,
}

impl Frame {
    fn code(end: Option<u8>) -> Self {
        Self::Code {
            end,
            word_start: true,
        }
    }

    fn quoted(self) -> bool {
        matches!(self, Self::Single | Self::Double | Self::Ansi)
    }
}

struct Heredoc {
    delimiter: Vec<u8>,
    strip_tabs: bool,
}

pub(super) struct Scanner {
    frames: Vec<Frame>,
    pending: VecDeque<Heredoc>,
    bodies: VecDeque<Heredoc>,
}

impl Default for Scanner {
    fn default() -> Self {
        Self {
            frames: vec![Frame::code(None)],
            pending: VecDeque::new(),
            bodies: VecDeque::new(),
        }
    }
}

impl Scanner {
    pub(super) fn line(
        &mut self,
        line: &[u8],
        include_strings: bool,
        number: usize,
        spans: &mut Vec<Span>,
    ) -> bool {
        if let Some(body) = self.bodies.front() {
            let text = if body.strip_tabs {
                &line[line.iter().take_while(|b| **b == b'\t').count()..]
            } else {
                line
            };
            let closes_body = text == body.delimiter;
            if closes_body {
                self.bodies.pop_front();
            }
            if include_strings {
                push(spans, number, 0, line.len());
            } else if !closes_body {
                if let Some(start) = heredoc_comment_start(line) {
                    push(spans, number, start, line.len());
                }
            }
            return !closes_body;
        }

        let mut i = 0;
        let mut continued = false;
        let mut in_body = self.frames.last().is_some_and(|frame| frame.quoted());
        while i < line.len() {
            let frame = *self.frames.last().unwrap();
            let byte = line[i];
            let start = i;
            if matches!(frame, Frame::Single | Frame::Ansi) {
                if byte == b'\'' {
                    self.frames.pop();
                    i += 1;
                } else if byte == b'\\' && matches!(frame, Frame::Ansi) {
                    i = (i + 2).min(line.len());
                } else {
                    i += 1;
                }
            } else if byte == b'\\' {
                // In double quotes, only shell expansion characters and the newline
                // can be escaped. Single quotes do not interpret backslashes at all.
                let escapes = !matches!(frame, Frame::Double)
                    || line.get(i + 1).is_none_or(|b| b"$`\"\\".contains(b));
                continued = escapes && i + 1 == line.len();
                i += if escapes && i + 1 < line.len() { 2 } else { 1 };
                if !continued {
                    self.word_started();
                }
            } else if matches!(frame, Frame::Double) && byte == b'"' {
                self.frames.pop();
                i += 1;
            } else if byte == b'#'
                && matches!(
                    frame,
                    Frame::Code {
                        word_start: true,
                        ..
                    }
                )
            {
                push(spans, number, i, line.len());
                break;
            } else if byte == b'$' {
                self.word_started();
                let next = line.get(i + 1);
                match next {
                    Some(b'{') => {
                        self.frames.push(Frame::Parameter);
                        i += 2;
                    }
                    Some(b'(') if line.get(i + 2) == Some(&b'(') => {
                        self.frames.push(Frame::Arithmetic { depth: 0 });
                        i += 3;
                    }
                    Some(b'(') => {
                        self.frames.push(Frame::code(Some(b')')));
                        i += 2;
                    }
                    Some(b'\'') if !matches!(frame, Frame::Double) => {
                        self.frames.push(Frame::Ansi);
                        i += 2;
                    }
                    Some(b'"') if !matches!(frame, Frame::Double) => {
                        self.frames.push(Frame::Double);
                        i += 2;
                    }
                    // Special parameters are part of the word, not comment starts.
                    Some(b'#' | b'$' | b'?' | b'!' | b'@' | b'*' | b'-') => i += 2,
                    _ => i += 1,
                }
            } else if byte == b'`' {
                self.word_started();
                if matches!(
                    frame,
                    Frame::Code {
                        end: Some(b'`'),
                        ..
                    }
                ) {
                    self.frames.pop();
                } else {
                    self.frames.push(Frame::code(Some(b'`')));
                }
                i += 1;
            } else if matches!(frame, Frame::Double) {
                i += 1;
            } else if matches!(byte, b'\'' | b'"') {
                self.word_started();
                self.frames.push(if byte == b'\'' {
                    Frame::Single
                } else {
                    Frame::Double
                });
                i += 1;
            } else if matches!(frame, Frame::Parameter) {
                if byte == b'}' {
                    self.frames.pop();
                }
                i += 1;
            } else if let Frame::Arithmetic { depth } = frame {
                if byte == b')' && depth == 0 && line.get(i + 1) == Some(&b')') {
                    self.frames.pop();
                    i += 2;
                } else {
                    if byte == b'(' {
                        *self.frames.last_mut().unwrap() = Frame::Arithmetic { depth: depth + 1 };
                    } else if byte == b')' && depth > 0 {
                        *self.frames.last_mut().unwrap() = Frame::Arithmetic { depth: depth - 1 };
                    }
                    i += 1;
                }
            } else if byte == b'<' && line.get(i + 1) == Some(&b'<') {
                if line.get(i + 2) == Some(&b'<') {
                    // A here-string has no subsequent body or delimiter line.
                    i += 3;
                } else if let Some((body, end)) = heredoc(line, i + 2) {
                    self.pending.push_back(body);
                    if include_strings {
                        push(spans, number, i + 2, end);
                    }
                    i = end;
                } else {
                    i += 2;
                }
                self.word_started();
            } else if byte == b'(' {
                self.word_started();
                if line.get(i + 1) == Some(&b'(') {
                    self.frames.push(Frame::Arithmetic { depth: 0 });
                    i += 2;
                } else {
                    self.frames.push(Frame::code(Some(b')')));
                    i += 1;
                }
            } else if matches!(frame, Frame::Code { end: Some(end), .. } if byte == end) {
                self.frames.pop();
                i += 1;
            } else {
                if let Some(Frame::Code { word_start, .. }) = self.frames.last_mut() {
                    *word_start = byte.is_ascii_whitespace() || b";|&<>)".contains(&byte);
                }
                i += 1;
            }
            let quoted = self.frames.last().is_some_and(|frame| frame.quoted());
            in_body &= quoted;
            if include_strings && (frame.quoted() || quoted) {
                push(spans, number, start, i);
            }
        }

        // Unlike most source languages, shell quotes can span unescaped newlines.
        // A newline in code starts queued heredoc bodies, not another shell statement.
        if !continued && matches!(self.frames.last(), Some(Frame::Code { .. })) {
            self.bodies.append(&mut self.pending);
            if let Some(Frame::Code { word_start, .. }) = self.frames.last_mut() {
                *word_start = true;
            }
        }
        in_body
    }

    fn word_started(&mut self) {
        if let Some(Frame::Code { word_start, .. }) = self.frames.last_mut() {
            *word_start = false;
        }
    }
}

fn heredoc(line: &[u8], mut i: usize) -> Option<(Heredoc, usize)> {
    let strip_tabs = line.get(i) == Some(&b'-');
    i += usize::from(strip_tabs);
    while line.get(i).is_some_and(|b| matches!(b, b' ' | b'\t')) {
        i += 1;
    }
    let mut delimiter = Vec::new();
    let mut quote = None;
    let start = i;
    while let Some(&byte) = line.get(i) {
        if quote.is_none() && (byte.is_ascii_whitespace() || b";|&()<>".contains(&byte)) {
            break;
        }
        if Some(byte) == quote {
            quote = None;
        } else if quote.is_none() && matches!(byte, b'\'' | b'"') {
            quote = Some(byte);
        } else if byte == b'\\'
            && quote != Some(b'\'')
            && (quote.is_none() || line.get(i + 1).is_some_and(|b| b"$`\"\\".contains(b)))
        {
            i += 1;
            delimiter.push(*line.get(i)?);
        } else {
            delimiter.push(byte);
        }
        i += 1;
    }
    (i > start && quote.is_none()).then_some((
        Heredoc {
            delimiter,
            strip_tabs,
        },
        i,
    ))
}

#[cfg(test)]
mod tests {
    use super::super::scan;

    fn comments(source: &str) -> Vec<String> {
        let lines: Vec<_> = source.lines().collect();
        scan("script.sh", source.as_bytes(), false)
            .iter()
            .map(|span| lines[span.line - 1][span.start..span.end].to_owned())
            .collect()
    }

    #[test]
    fn multiline_double_quote_keeps_escaped_backticks_out_of_comment_state() {
        let source = "echo \"\nA seat verifying with \\`strings\\` alone won't know.\n# still string text\n\"\n# real comment\n";
        assert_eq!(comments(source), ["# real comment"]);
    }

    #[test]
    fn hashes_only_start_comments_at_shell_word_boundaries() {
        let source = r###"value=${name#prefix} count=${#name} args=$#
echo word#suffix ${name##pattern} ${name:-#default} ${name#pattern with spaces} # expansion comment
echo "# not a comment, don't open a single quote" '# not a comment' \#escaped
echo word\ #suffix
echo ""#suffix $'#literal'#suffix
echo ok;# after operator
# don't interpret `quotes` or "strings" in a comment
"###;
        assert_eq!(
            comments(source),
            [
                "# expansion comment",
                "# after operator",
                "# don't interpret `quotes` or \"strings\" in a comment",
            ]
        );
    }

    #[test]
    fn shell_quotes_have_distinct_escape_rules_and_survive_newlines() {
        let source = r###"echo 'literal\' # single quote does not escape its delimiter
echo $'can\'t # end here' # ANSI quote ended
echo "say \"# still quoted\" and don't"
echo 'multi
# single string
line' # single ended
echo $'multi
# ANSI string with \'quotes\'
line' # ANSI ended
echo "multi
# double string
line" # double ended
echo \`literal\` # unquoted backtick escapes
"###;
        assert_eq!(
            comments(source),
            [
                "# single quote does not escape its delimiter",
                "# ANSI quote ended",
                "# single ended",
                "# ANSI ended",
                "# double ended",
                "# unquoted backtick escapes",
            ]
        );
    }

    #[test]
    fn command_substitutions_restore_surrounding_quotes() {
        let source = r###"echo "$(printf '%s' "${name#prefix}") # double string"
echo "$(
# command comment
printf '%s' "don't treat # as a comment"
) # double string"
echo `printf '%s' '# argument'` # backtick ended
echo $((1 << 2)) $((16#ff)) # arithmetic ended
((bits = 1 << 2)) # arithmetic command ended
"###;
        assert_eq!(
            comments(source),
            [
                "# command comment",
                "# backtick ended",
                "# arithmetic ended",
                "# arithmetic command ended",
            ]
        );
    }

    #[test]
    fn heredoc_bodies_are_not_shell_code() {
        let source = "cat >&2 <<'FIRST' <<-\\SECOND # declaration comment\n# don't parse \\` or $'\nFIRST\n\t# indented comment\n\tSECOND\n# after both bodies\ncat <<'# delimiter' \\\n  extra-argument\n# third body\n# delimiter\ncat <<<\"# here-string\" # after here-string\n# final comment\n";
        assert_eq!(
            comments(source),
            [
                "# declaration comment",
                "# don't parse \\` or $'",
                "# indented comment",
                "# after both bodies",
                "# third body",
                "# after here-string",
                "# final comment",
            ]
        );
        let spans = scan("script.sh", source.as_bytes(), true);
        assert!(spans.iter().any(|span| span.line == 2));
        assert!(spans.iter().any(|span| span.line == 4));
    }

    #[test]
    fn shell_continuations_preserve_word_boundaries() {
        assert_eq!(
            comments("echo word\\\n#suffix\necho \\\n# comment\n"),
            ["# comment"]
        );
    }

    #[test]
    fn shell_fences_and_shebangs_use_shell_quoting() {
        let source = b"echo \"\n\\`strings\\`\n\"\n# comment\n";
        for path in ["script.sh", "script.bash", "script.zsh", "script.fish"] {
            let spans = scan(path, source, false);
            assert_eq!(spans.len(), 1, "{path}: {spans:?}");
            assert_eq!(spans[0].line, 4);
        }
        let mut shebang = b"#!/usr/bin/env bash\n".to_vec();
        shebang.extend_from_slice(source);
        assert_eq!(scan("script", &shebang, false).len(), 2);
        let markdown = format!("```sh\n{}\n```\n", String::from_utf8_lossy(source));
        assert_eq!(scan("README.md", markdown.as_bytes(), false).len(), 1);
    }
}
