use super::{lock_or_data, scan};

fn comments<'a>(path: &str, source: &'a str) -> Vec<&'a str> {
    let lines: Vec<_> = source.split('\n').collect();
    scan(path, source.as_bytes(), false)
        .iter()
        .map(|span| &lines[span.line - 1][span.start..span.end])
        .collect()
}

#[test]
fn yaml_separates_comments_from_quoted_and_plain_scalars() {
    let source = r###"url: https://example.invalid/#fragment
commands: ["quoted # value", 'it''s # quoted'] # flow comment
title: Don't quote a plain scalar # description
  # Indented comment
value: 'backslash is literal\' # this is outside the quote
quoted: "multiple lines
  # still quoted"
"###;
    for path in [".github/workflows/tests.yml", "config.yaml"] {
        assert!(!lock_or_data(path, source.as_bytes()));
        assert_eq!(
            comments(path, source),
            [
                "# flow comment",
                "# description",
                "# Indented comment",
                "# this is outside the quote",
            ],
            "{path}"
        );
    }
    assert!(lock_or_data("pnpm-lock.yaml", source.as_bytes()));
}

#[test]
fn powershell_comments_include_here_string_hash_lines_but_not_ordinary_strings() {
    let source = r###"Write-Output "escaped `" # still quoted" # inline
$example = 'backslash is literal\' # comment
$multiline = "first line
# still a string"
$here = @"
" # still a here-string
  # Here-string comment
  #!/usr/bin/env pwsh
"@
Write-Output `<#not-a-block-comment
Write-Output part#of-token part<#of-token
Write-Output escaped` #also-part-of-token
<# Start of block
Help text without a comment marker.
#> Write-Output '<# a string #>'
Write-Output <# inline block #> 'value'
# Line comment
"###;
    for path in ["windows.ps1", "module.psm1"] {
        assert_eq!(
            comments(path, source),
            [
                "# inline",
                "# comment",
                "# Here-string comment",
                "<# Start of block",
                "Help text without a comment marker.",
                "#>",
                "<# inline block #>",
                "# Line comment",
            ],
            "{path}"
        );
    }
}

#[test]
fn hash_comment_languages_keep_ordinary_code_out_of_review() {
    let ordinary = "# Standalone comment\nvalue='a # string' # Inline comment\n";
    for path in [
        "build.sh",
        "build.bash",
        "build.zsh",
        "script.py",
        "script.rb",
        "Gemfile",
        "config.toml",
        "Makefile",
        "rules.mk",
    ] {
        assert_eq!(
            comments(path, ordinary),
            ["# Standalone comment", "# Inline comment"],
            "{path}"
        );
    }
    assert_eq!(
        comments("Makefile", "value = \\#literal # Inline comment\n"),
        ["# Inline comment"]
    );
    assert_eq!(
        comments("Dockerfile.ci", "  # Standalone comment\nRUN echo \"# an argument\"\nENV URL=https://example.invalid/#fragment\n"),
        ["# Standalone comment"]
    );
    assert_eq!(
        comments(
            "config.toml",
            "count = 1# No whitespace needed\nvalue = '''\n# string\n'''' # String closed\n"
        ),
        ["# No whitespace needed", "# String closed"]
    );
}
