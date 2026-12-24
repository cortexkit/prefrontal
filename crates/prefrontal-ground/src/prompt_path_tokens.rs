/// Split prompt text into whitespace tokens with their wrapping and trailing
/// punctuation removed, the form the evidence intake resolves paths from.
/// A comma-separated list names separate candidates: `README.md,'docs/a.md'`
/// yields `README.md` and `docs/a.md`. One pair of surrounding quotes is
/// stripped from each comma-separated part before wrapping is trimmed.
pub fn prompt_tokens(prompt: &str) -> Vec<String> {
    // Wrapping and trailing punctuation can nest in either order: a sentence ending
    // "see `crates/x/src/y.rs`." puts the period outside the backtick, and a single
    // pass that trimmed quotes before periods kept the closing backtick as part of the
    // path, refusing a file that exists at the pinned tree. Trim until nothing changes.
    fn trim_wrapping(mut token: &str) -> &str {
        loop {
            let trimmed = strip_emphasis(token)
                .trim_matches(|ch: char| "`'\"()[]{}<>,;".contains(ch))
                .trim_end_matches(['.', ':']);
            if trimmed.len() == token.len() {
                return trimmed;
            }
            token = trimmed;
        }
    }
    prompt
        .split_whitespace()
        .flat_map(split_list_candidates)
        .map(|token| trim_wrapping(token.as_str()).to_string())
        .map(|token| strip_one_quote_pair(token.trim()).to_string())
        .filter(|token| !token.is_empty())
        .collect()
}

/// Strip the marks of Markdown bold and italic text from either end. A sentence
/// can be bold around a path, so only one end of the path may carry a mark, as in
/// ``**`docs/plan.md`: the plan.**``. The stars of a glob such as `docs/*` or
/// `**/*.md` and the underscores of `__init__.py` belong to the path and stay.
fn strip_emphasis(token: &str) -> &str {
    const MARKS: [char; 2] = ['*', '_'];
    let bold = |run: &str| matches!(run, "**" | "***");

    let rest = token.trim_start_matches(MARKS);
    let run = &token[..token.len() - rest.len()];
    let marked = rest.starts_with(['`', '"', '\'', '(', '['])
        || (bold(run) && !rest.is_empty() && !rest.starts_with('/'));
    let token = if marked { rest } else { token };

    let rest = token.trim_end_matches(MARKS);
    let run = &token[rest.len()..];
    let marked = rest.ends_with(['`', '"', '\'', ')', ']', '.', ',', ':', ';'])
        || (bold(run) && !rest.is_empty() && !rest.ends_with('/'));
    if marked {
        rest
    } else {
        token
    }
}

/// Strip one pair of surrounding single or double quotes, if present.
fn strip_one_quote_pair(token: &str) -> &str {
    let token = token.trim();
    if token.len() >= 2 {
        let bytes = token.as_bytes();
        if (bytes[0] == b'\'' && bytes[token.len() - 1] == b'\'')
            || (bytes[0] == b'"' && bytes[token.len() - 1] == b'"')
        {
            return &token[1..token.len() - 1];
        }
    }
    token
}

/// Split a comma-separated list into separate candidates and strip one pair of
/// surrounding quotes from each part. `README.md,'docs/a.md'` yields
/// `README.md` and `docs/a.md`.
pub fn split_list_candidates(token: &str) -> Vec<String> {
    // A brace list (`src/{a,b}.rs`) is one path pattern; leave it whole.
    if token.contains('{') && token.contains('}') {
        return vec![token.to_string()];
    }
    token
        .split(',')
        .filter_map(|part| {
            let part = strip_one_quote_pair(part);
            (!part.is_empty()).then(|| part.to_string())
        })
        .collect()
}

/// Whether a prompt token can name a file. A candidate must not contain
/// quotes, commas, `=`, `$`, `|`, `;` or whitespace: those spell a shell
/// command or list, not one path.
pub fn is_path_candidate(token: &str) -> bool {
    !token.is_empty()
        && !token.contains(['\'', '"', ',', '=', '$', '|', ';'])
        && !token.chars().any(char::is_whitespace)
}

/// Why a prompt token, already stripped of wrapping and of a `path:line`
/// suffix, cannot name a file in the repository; None when it can. These forms
/// contain a slash and end in something extension-like, so without this check
/// they were looked up in the pinned tree and refused as absent files:
/// - `empty`: nothing is left of the token;
/// - `shell_syntax`: the token contains quotes, commas, `=`, `$`, `|`, `;` or
///   whitespace, so it spells a shell command or list, not one path;
/// - `url`: `https://…`, `git@example.com:org/repo.git`, `npm:@scope/pkg`, anything
///   with a colon before its first slash;
/// - `package_version`: `@ai-sdk/openai@3.0.88` or `pkg@^1.2`, whose last
///   segment ends in `@` and a version or dist-tag (an asset such as
///   `icon@2x.png` is still a path);
/// - `package_name`: a bare scoped package name such as `@scope/name.js`.
pub fn non_path_reason(token: &str) -> Option<&'static str> {
    if token.is_empty() {
        return Some("empty");
    }
    if !is_path_candidate(token) {
        return Some("shell_syntax");
    }
    if let Some(first_slash) = token.find('/') {
        let drive_path = cfg!(windows) && std::path::Path::new(token).is_absolute();
        if token.contains("://") || (!drive_path && token[..first_slash].contains(':')) {
            return Some("url");
        }
    }
    let last_segment = token.rsplit('/').next().unwrap_or(token);
    if let Some(at) = last_segment.rfind('@').filter(|at| *at > 0) {
        if is_version_spec(&last_segment[at + 1..]) {
            return Some("package_version");
        }
    }
    if token.starts_with('@') && token.matches('/').count() == 1 {
        return Some("package_name");
    }
    None
}

/// A package version or dist-tag as written after `@`: `3.0.88`, `^1.2`,
/// `v2`, `1.0.0-beta.1+build`, `latest`.
fn is_version_spec(spec: &str) -> bool {
    const DIST_TAGS: &[&str] = &["latest", "next", "canary", "beta", "alpha", "rc"];
    if DIST_TAGS.contains(&spec) {
        return true;
    }
    let spec = spec.trim_start_matches(['^', '~', '=', 'v']);
    let core = spec.split(['-', '+']).next().unwrap_or("");
    !core.is_empty()
        && core.split('.').all(|part| {
            !part.is_empty()
                && part
                    .chars()
                    .all(|ch| ch.is_ascii_digit() || ch == 'x' || ch == '*')
        })
        && core.chars().next().is_some_and(|ch| ch.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn comma_list_splits_and_strips_one_quote_pair() {
        // A PowerShell command can name two files in one whitespace token.
        let candidates = split_list_candidates("README.md,'docs/a.md'");
        assert_eq!(
            candidates,
            vec!["README.md".to_string(), "docs/a.md".to_string()]
        );
        assert!(
            !candidates
                .iter()
                .any(|candidate| candidate.contains(',') || candidate.contains('\'')),
            "{candidates:?}"
        );
        for token in ["README.md,'docs/a.md'", "README.md,'docs/a.md"] {
            let tokens = prompt_tokens(token);
            assert_eq!(
                tokens,
                vec!["README.md".to_string(), "docs/a.md".to_string()],
                "{token}"
            );
            assert!(
                !tokens.iter().any(|token| token.contains("README.md,'docs")),
                "combined token must never survive: {token}: {tokens:?}"
            );
        }
        let tokens = prompt_tokens("Get-Content README.md,'docs/a.md'");
        assert!(tokens.contains(&"README.md".to_string()), "{tokens:?}");
        assert!(tokens.contains(&"docs/a.md".to_string()), "{tokens:?}");
        assert!(
            !tokens.iter().any(|token| token.contains("README.md,'docs")),
            "combined token must never survive: {tokens:?}"
        );
    }

    #[test]
    fn shell_assignment_pipe_and_dollar_are_not_candidates() {
        for token in [
            "a=b.md", "a$b.md", "a|b.md", "a;b.md", "a'b.md", "a\"b.md", "a,b.md",
        ] {
            assert_eq!(non_path_reason(token), Some("shell_syntax"), "{token}");
            assert!(!is_path_candidate(token), "{token}");
        }
        assert_eq!(non_path_reason("docs/a.md"), None);
        assert!(is_path_candidate("docs/a.md"));
        assert_eq!(non_path_reason("README.md"), None);
        assert!(is_path_candidate("README.md"));
    }

    #[test]
    fn a_path_in_bold_text_is_named_and_a_glob_keeps_its_stars() {
        for text in [
            "**`docs/plan.md`: the plan.**",
            "**`docs/plan.md`**",
            "**`docs/plan.md`.**",
            "**docs/plan.md**",
            "**docs/plan.md:**",
            "***docs/plan.md***",
            "*`docs/plan.md`*",
            "_`docs/plan.md`_,",
            "(**`docs/plan.md`**).",
            "**Read docs/plan.md.**",
            "**Read docs/plan.md**",
        ] {
            let tokens = prompt_tokens(text);
            assert!(
                tokens.contains(&"docs/plan.md".to_owned()),
                "{text}: {tokens:?}"
            );
        }
        for path in [
            "docs/*",
            "docs/**",
            "docs/plan*",
            "**/*.md",
            "*.md",
            "__init__.py",
            "a__",
        ] {
            assert_eq!(prompt_tokens(&format!("`{path}`")), [path]);
            assert_eq!(prompt_tokens(path), [path]);
        }
    }
}
