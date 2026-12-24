use std::collections::BTreeSet;

use super::Span;

mod shell;
#[cfg(test)]
mod tests;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Language {
    Rust,
    Slash,
    Hash,
    Shell,
    Python,
    Yaml,
    Toml,
    Dockerfile,
    PowerShell,
    Sql,
    Prose,
    Unsupported,
}

fn language(path: &str, bytes: &[u8]) -> Language {
    let name = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
    let ext = name.rsplit('.').next().unwrap_or_default();
    if name == "dockerfile" || name.starts_with("dockerfile.") || ext == "dockerfile" {
        return Language::Dockerfile;
    }
    match ext {
        "rs" => Language::Rust,
        "swift" | "ts" | "tsx" | "js" | "jsx" | "mjs" | "cjs" | "go" | "c" | "h" | "cc" | "cpp"
        | "hpp" | "kt" | "kts" | "java" | "json" | "jsonc" => Language::Slash,
        "py" | "pyi" => Language::Python,
        "sh" | "bash" | "zsh" | "fish" => Language::Shell,
        "yaml" | "yml" => Language::Yaml,
        "toml" => Language::Toml,
        "ps1" | "psm1" => Language::PowerShell,
        "rb" | "rake" | "gemspec" | "mk" => Language::Hash,
        "sql" => Language::Sql,
        "md" | "markdown" | "mdown" | "txt" | "rst" => Language::Prose,
        _ if matches!(
            name.as_str(),
            "makefile" | "gnumakefile" | "gemfile" | "rakefile"
        ) =>
        {
            Language::Hash
        }
        _ if bytes.starts_with(b"#!")
            && bytes
                .split(|b| *b == b'\n')
                .next()
                .unwrap_or_default()
                .split(u8::is_ascii_whitespace)
                .any(|word| {
                    matches!(
                        word.rsplit(|b| *b == b'/').next(),
                        Some(b"sh" | b"bash" | b"zsh" | b"fish")
                    )
                }) =>
        {
            Language::Shell
        }
        _ if bytes.starts_with(b"#!") => Language::Hash,
        _ if name == "readme" || name == "license" || name == "changelog" => Language::Prose,
        _ => Language::Unsupported,
    }
}

pub(super) fn supported(path: &str, bytes: &[u8]) -> bool {
    language(path, bytes) != Language::Unsupported
}

/// Markdown and text documents take paragraph context instead of function context.
pub(super) fn prose(path: &str, bytes: &[u8]) -> bool {
    language(path, bytes) == Language::Prose
}

pub(super) fn lock_or_data(path: &str, bytes: &[u8]) -> bool {
    named_data(path) || (path.ends_with(".json") && scan(path, bytes, false).is_empty())
}

pub(super) fn named_data(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    matches!(
        name,
        "Cargo.lock" | "package-lock.json" | "bun.lock" | "yarn.lock" | "pnpm-lock.yaml"
    ) || path.ends_with(".csv")
}

pub(super) fn review_data_path(path: &str) -> bool {
    named_data(path)
        || matches!(
            path.rsplit('/')
                .next()
                .unwrap_or(path)
                .rsplit_once('.')
                .map(|(_, ext)| ext.to_ascii_lowercase())
                .as_deref(),
            Some(
                "json"
                    | "jsonl"
                    | "ndjson"
                    | "csv"
                    | "tsv"
                    | "snap"
                    | "log"
                    | "png"
                    | "jpeg"
                    | "jpg"
                    | "gif"
                    | "webp"
                    | "bmp"
                    | "ico"
                    | "pdf"
            )
        )
}

pub(super) fn generated_marker(bytes: &[u8]) -> bool {
    bytes
        .split(|b| *b == b'\n')
        .take(5)
        .any(|l| l.windows(10).any(|w| w == b"@generated"))
}

#[derive(Default)]
struct Scanner {
    shell: shell::Scanner,
    quote: Option<u8>,
    triple: bool,
    docstring: bool,
    block_end: Option<&'static [u8; 2]>,
    raw_end: Option<Vec<u8>>,
    // A Python suite's first statement may be a docstring. Track indentation
    // rather than mistaking every triple-quoted assignment for documentation.
    suites: Vec<(usize, bool)>,
    pending_suite: bool,
}

pub(super) fn scan(path: &str, bytes: &[u8], include_strings: bool) -> Vec<Span> {
    scan_with_body_lines(path, bytes, include_strings, |_| {})
}

pub(super) fn scan_changed(
    path: &str,
    bytes: &[u8],
    include_strings: bool,
    changed_lines: &BTreeSet<usize>,
) -> (Vec<Span>, bool) {
    let mut changed_body_lines = 0;
    let spans = scan_with_body_lines(path, bytes, include_strings, |number| {
        changed_body_lines += usize::from(changed_lines.contains(&number));
    });
    (
        spans,
        !changed_lines.is_empty() && changed_body_lines == changed_lines.len(),
    )
}

fn scan_with_body_lines(
    path: &str,
    bytes: &[u8],
    include_strings: bool,
    mut string_or_heredoc_body_line: impl FnMut(usize),
) -> Vec<Span> {
    let language = language(path, bytes);
    let mut scanner = Scanner::default();
    scanner.suites.push((0, true));
    let mut spans = Vec::new();
    let mut fence: Option<(u8, usize, Language)> = None;
    for (index, line) in bytes.split(|b| *b == b'\n').enumerate() {
        let language = if language == Language::Prose {
            let start = line
                .iter()
                .position(|b| !b.is_ascii_whitespace())
                .unwrap_or(line.len());
            let tail = &line[start..];
            if tail.starts_with(b"```") || tail.starts_with(b"~~~") {
                let marker = tail[0];
                let count = tail.iter().take_while(|b| **b == marker).count();
                if fence.is_some_and(|(m, n, _)| marker == m && count >= n) {
                    fence = None;
                } else if fence.is_none() {
                    let tag = String::from_utf8_lossy(&tail[count..]).trim().to_owned();
                    fence = Some((marker, count, language_for_fence(&tag)));
                    scanner = Scanner::default();
                    scanner.suites.push((0, true));
                }
                continue;
            }
            if let Some((_, _, lang)) = fence {
                lang
            } else {
                if !tail.is_empty() {
                    spans.push(Span {
                        line: index + 1,
                        start,
                        end: line.len(),
                    });
                }
                continue;
            }
        } else {
            language
        };
        if scanner.line(line, language, include_strings, index + 1, &mut spans) {
            string_or_heredoc_body_line(index + 1);
        }
    }
    spans
}

fn language_for_fence(tag: &str) -> Language {
    match tag {
        "rust" => Language::Rust,
        "python" => Language::Python,
        "shell" | "bash" | "sh" | "zsh" | "fish" => Language::Shell,
        "ruby" | "make" | "makefile" => Language::Hash,
        "powershell" | "pwsh" => Language::PowerShell,
        "dockerfile" => Language::Dockerfile,
        "sql" => Language::Sql,
        "javascript" | "typescript" | "swift" | "go" | "c" | "cpp" | "kotlin" | "java"
        | "jsonc" | "json" => Language::Slash,
        "text" | "txt" | "markdown" | "md" => Language::Prose,
        other => language(&format!("f.{other}"), b""),
    }
}

impl Scanner {
    // Report whether the entire line is inside an already open string or heredoc.
    fn line(
        &mut self,
        line: &[u8],
        language: Language,
        include_strings: bool,
        number: usize,
        spans: &mut Vec<Span>,
    ) -> bool {
        if language == Language::Shell {
            return self.shell.line(line, include_strings, number, spans);
        }
        if language == Language::Unsupported {
            return false;
        }
        if language == Language::Prose {
            if !line.is_empty() {
                spans.push(Span {
                    line: number,
                    start: 0,
                    end: line.len(),
                });
            }
            return false;
        }
        let python = language == Language::Python;
        let mut first_statement = false;
        let trimmed = line
            .iter()
            .position(|b| !b.is_ascii_whitespace())
            .unwrap_or(line.len());
        // Dockerfile treats hashes in instruction arguments as literal text.
        if language == Language::Dockerfile && line.get(trimmed) == Some(&b'#') {
            push(spans, number, trimmed, line.len());
            return false;
        }
        if python && self.quote.is_none() && trimmed < line.len() && line[trimmed] != b'#' {
            if self.pending_suite {
                let parent = self.suites.last().map(|s| s.0).unwrap_or(0);
                if trimmed > parent {
                    self.suites.push((trimmed, true));
                }
                self.pending_suite = false;
            }
            while self.suites.len() > 1 && self.suites.last().unwrap().0 > trimmed {
                self.suites.pop();
            }
            let suite = self.suites.last_mut().unwrap();
            first_statement = suite.1;
            suite.1 = false;
            let statement = String::from_utf8_lossy(&line[trimmed..]);
            let statement = statement.trim_end();
            if (statement.starts_with("def ")
                || statement.starts_with("async def ")
                || statement.starts_with("class "))
                && statement.ends_with(':')
            {
                self.pending_suite = true;
            }
        }
        let mut i = 0;
        let mut powershell_boundary = true;
        let mut in_body = self.raw_end.is_some() || self.quote.is_some();
        while i < line.len() {
            if let Some(end) = &self.raw_end {
                let start = i;
                let offset = if language == Language::PowerShell {
                    // PowerShell here-strings close only at the start of a line.
                    (i == 0 && line.starts_with(end)).then_some(0)
                } else {
                    line[i..].windows(end.len()).position(|w| w == end)
                };
                if let Some(offset) = offset {
                    i += offset + end.len();
                    self.raw_end = None;
                    in_body = false;
                } else {
                    i = line.len();
                }
                if include_strings {
                    push(spans, number, start, i);
                } else if language == Language::PowerShell && offset.is_none() {
                    if let Some(start) = heredoc_comment_start(line) {
                        push(spans, number, start, i);
                    }
                }
                continue;
            }
            if let Some(delimiter) = self.block_end {
                let start = i;
                if let Some(end) = line[i..].windows(2).position(|w| w == delimiter) {
                    i += end + 2;
                    self.block_end = None;
                    powershell_boundary = true;
                } else {
                    i = line.len();
                }
                push(spans, number, start, i);
                continue;
            }
            if let Some(quote) = self.quote {
                let start = i;
                let keep = include_strings || self.docstring;
                let escape = match (language, quote) {
                    (Language::PowerShell, b'"') => Some(b'`'),
                    (Language::PowerShell | Language::Yaml | Language::Toml, b'\'') => None,
                    _ => Some(b'\\'),
                };
                let doubled = language == Language::PowerShell
                    || (language == Language::Yaml && quote == b'\'');
                while i < line.len() {
                    if Some(line[i]) == escape {
                        i = (i + 2).min(line.len());
                        continue;
                    }
                    if doubled && line[i..].starts_with(&[quote, quote]) {
                        i += 2;
                        continue;
                    }
                    if line[i] == quote
                        && (!self.triple || line.get(i..i + 3) == Some(&[quote, quote, quote]))
                    {
                        i += if self.triple { 3 } else { 1 };
                        if self.triple && language == Language::Toml {
                            // TOML permits up to two literal quotes at the end of a multiline string.
                            i += line[i..]
                                .iter()
                                .take(2)
                                .take_while(|b| **b == quote)
                                .count();
                        }
                        self.quote = None;
                        self.triple = false;
                        self.docstring = false;
                        in_body = false;
                        break;
                    }
                    i += 1;
                }
                if keep {
                    push(spans, number, start, i);
                }
                continue;
            }
            let tail = &line[i..];
            if language == Language::Hash && (tail.starts_with(b"\\#") || tail.starts_with(b"\\\\"))
            {
                i += 2;
                continue;
            }
            let at_powershell_boundary = powershell_boundary;
            if language == Language::PowerShell {
                // A hash inside an unquoted argument is part of the argument.
                powershell_boundary =
                    tail[0].is_ascii_whitespace() || b"{}();,|&".contains(&tail[0]);
                if tail[0] == b'`' {
                    i = (i + 2).min(line.len());
                    continue;
                }
                if let [b'@', quote @ (b'\'' | b'"'), rest @ ..] = tail {
                    if rest.iter().all(u8::is_ascii_whitespace) {
                        self.raw_end = Some(vec![*quote, b'@']);
                        if include_strings {
                            push(spans, number, i, line.len());
                        }
                        break;
                    }
                }
            }
            let line_comment = match language {
                Language::Rust | Language::Slash => tail.starts_with(b"//"),
                Language::Hash | Language::Python | Language::Toml => tail[0] == b'#',
                Language::Yaml => tail[0] == b'#' && (i == 0 || line[i - 1].is_ascii_whitespace()),
                Language::PowerShell => tail[0] == b'#' && at_powershell_boundary,
                Language::Sql => tail.starts_with(b"--"),
                _ => false,
            };
            if line_comment {
                push(spans, number, i, line.len());
                break;
            }
            self.block_end = match language {
                Language::Rust | Language::Slash | Language::Sql if tail.starts_with(b"/*") => {
                    Some(b"*/")
                }
                Language::PowerShell if at_powershell_boundary && tail.starts_with(b"<#") => {
                    Some(b"#>")
                }
                _ => None,
            };
            if self.block_end.is_some() {
                push(spans, number, i, i + 2);
                i += 2;
                continue;
            }
            // Rust raw strings and Go/JS backticks can contain comment markers
            // across lines. A quote inside them must not open a comment.
            if language == Language::Rust && tail[0] == b'r' {
                let hashes = tail[1..].iter().take_while(|b| **b == b'#').count();
                if tail.get(1 + hashes) == Some(&b'"') {
                    let mut end = vec![b'"'];
                    end.extend(std::iter::repeat_n(b'#', hashes));
                    self.raw_end = Some(end);
                    if include_strings {
                        push(spans, number, i, i + hashes + 2);
                    }
                    i += hashes + 2;
                    continue;
                }
            }
            let opens_quote = match language {
                Language::Yaml => {
                    matches!(tail[0], b'\'' | b'"') && yaml_quote_start(&line[trimmed..i])
                }
                Language::Toml | Language::Dockerfile | Language::PowerShell => {
                    matches!(tail[0], b'\'' | b'"')
                }
                _ => matches!(tail[0], b'\'' | b'"' | b'`'),
            };
            if opens_quote {
                // Rust lifetimes are not character strings.
                if language == Language::Rust
                    && tail[0] == b'\''
                    && tail
                        .get(1)
                        .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
                    && tail.get(2) != Some(&b'\'')
                {
                    let n = tail[1..]
                        .iter()
                        .take_while(|b| b.is_ascii_alphanumeric() || **b == b'_')
                        .count();
                    if tail.get(n + 1) != Some(&b'\'') {
                        i += n + 1;
                        continue;
                    }
                }
                let quote = tail[0];
                let triple = (python
                    || matches!(language, Language::Rust | Language::Slash | Language::Toml))
                    && tail.get(..3) == Some(&[quote, quote, quote]);
                self.quote = Some(quote);
                self.triple = triple;
                let prefix = &line[trimmed..i];
                self.docstring = python && first_statement && python_string_prefix(prefix);
                let count = if triple { 3 } else { 1 };
                if include_strings || self.docstring {
                    push(spans, number, i, i + count);
                }
                i += count;
                continue;
            }
            i += 1;
        }
        // Reset single-line quotes but keep multiline literals open.
        if !matches!(language, Language::Yaml | Language::PowerShell)
            && !self.triple
            && self.quote != Some(b'`')
            && !line.ends_with(b"\\")
        {
            self.quote = None;
            self.docstring = false;
        }
        in_body
    }
}

fn yaml_quote_start(prefix: &[u8]) -> bool {
    // Quotes start scalars at YAML structural separators, not inside plain text.
    let before = prefix.trim_ascii_end();
    matches!(
        before,
        b"" | b"-" | b"?" | b"---" | [.., b'[' | b'{' | b',']
    ) || (before.ends_with(b":") && before.len() != prefix.len())
        || matches!(before, [.., b'\'' | b'"', b':'])
}

fn python_string_prefix(prefix: &[u8]) -> bool {
    prefix.is_empty() || matches!(prefix, b"r" | b"R" | b"u" | b"U")
}

fn heredoc_comment_start(line: &[u8]) -> Option<usize> {
    let body = line.trim_ascii_start();
    (body.starts_with(b"#") && !body.starts_with(b"#!")).then_some(line.len() - body.len())
}

fn push(spans: &mut Vec<Span>, line: usize, start: usize, end: usize) {
    if start >= end {
        return;
    }
    if let Some(last) = spans.last_mut() {
        if last.line == line && last.end == start {
            last.end = end;
            return;
        }
    }
    spans.push(Span { line, start, end });
}
