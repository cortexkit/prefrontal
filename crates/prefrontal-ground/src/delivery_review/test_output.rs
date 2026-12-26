use regex::Regex;
use std::{collections::BTreeSet, sync::LazyLock};

const LIBTEST_PANIC: &str = "libtest thread '<name>' … panicked at";
const BARE_RUST_PANIC: &str = "bare <test::path> panicked at <file>:<line>:<col>";
const SUFFIX_STATUS: &str = "<name> ... status or <name> --- status";
const PREFIX_STATUS: &str = "PASS/FAIL/TIMEOUT <name>";
const BUN_STATUS: &str = "Bun (pass)/(fail) <name>";
const SWIFT_TESTING: &str = "Swift Testing ✔/✘ Test <name> … passed/failed after …";
const XCTEST_CASE: &str = "XCTest Test Case '-[Suite name]' … passed/failed";
pub(super) const TEST_NAME_LINE_KINDS: &[&str] = &[
    LIBTEST_PANIC,
    BARE_RUST_PANIC,
    SUFFIX_STATUS,
    PREFIX_STATUS,
    BUN_STATUS,
    SWIFT_TESTING,
    XCTEST_CASE,
];

pub(super) fn test_name_matches(observed: &str, expected: &str) -> bool {
    let observed = observed.trim().to_ascii_lowercase();
    let expected = expected.trim().to_ascii_lowercase();
    if observed.is_empty() || expected.is_empty() {
        return false;
    }
    if observed == expected
        || observed.ends_with(&format!("::{expected}"))
        || expected.ends_with(&format!("::{observed}"))
        || observed.ends_with(&format!(" > {expected}"))
    {
        return true;
    }
    // A suite-qualified name matches its bare test name, as Swift Testing and
    // XCTest print the suite with the test (`Suite/name`, `Suite.name`).
    if observed.ends_with(&format!("/{expected}"))
        || expected.ends_with(&format!("/{observed}"))
        || observed.ends_with(&format!(".{expected}"))
        || expected.ends_with(&format!(".{observed}"))
    {
        return true;
    }
    // Swift test names carry their argument labels (`name(refused:)`, `name()`),
    // while the expected name may be bare, and vice versa. Compare the names
    // with that suffix removed as well as with it.
    let observed_bare = without_swift_argument_labels(&observed);
    let expected_bare = without_swift_argument_labels(&expected);
    if observed_bare != observed || expected_bare != expected {
        if observed_bare == expected_bare {
            return true;
        }
        if observed_bare.ends_with(&format!("::{expected_bare}"))
            || expected_bare.ends_with(&format!("::{observed_bare}"))
            || observed_bare.ends_with(&format!(" > {expected_bare}"))
            || observed_bare.ends_with(&format!("/{expected_bare}"))
            || expected_bare.ends_with(&format!("/{observed_bare}"))
            || observed_bare.ends_with(&format!(".{expected_bare}"))
            || expected_bare.ends_with(&format!(".{observed_bare}"))
        {
            return true;
        }
    }
    false
}

fn without_swift_argument_labels(name: &str) -> &str {
    // Strip a trailing `(labels)` suffix such as `(refused:)` or `()`, so a bare
    // expected name matches a labeled observed name and vice versa. Only strip
    // when the prefix looks like a function name, not a display sentence, so a
    // quoted display name containing parentheses keeps its meaning.
    if !name.ends_with(')') {
        return name;
    }
    let Some(open) = name.rfind('(') else {
        return name;
    };
    let prefix = &name[..open];
    if prefix.is_empty() || prefix.contains([' ', '"', '\'', '«', '»']) {
        return name;
    }
    prefix
}

fn bun_test_name(raw: &str) -> String {
    let raw = raw.trim();
    // A shortened test-output excerpt can put a Bun summary after a sentence-ending period.
    // Only remove that separator when an actual count follows it, not a period
    // that belongs to the test name.
    let end = raw.match_indices(". ").find_map(|(index, _)| {
        let mut words = raw[index + 2..].split_whitespace();
        (words
            .next()
            .is_some_and(|word| word.parse::<usize>().is_ok())
            && matches!(words.next(), Some("pass," | "pass" | "fail," | "fail")))
        .then_some(index)
    });
    let raw = &raw[..end.unwrap_or(raw.len())];
    let end = raw.rfind(" [").filter(|&index| {
        raw[index + 2..].strip_suffix(']').is_some_and(|duration| {
            duration
                .strip_suffix("ms")
                .or_else(|| duration.strip_suffix('s'))
                .is_some_and(|number| number.parse::<f64>().is_ok())
        })
    });
    raw[..end.unwrap_or(raw.len())].trim().to_string()
}

/// Python's `unittest -v` prints `test_name (module.Class.test_name)`, and before Python
/// 3.11 `test_name (module.Class)`. Give the qualified name, so that `Class.test_name`
/// and the bare name both match it.
fn unittest_test_name(raw: &str) -> Option<String> {
    static NAME: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^(\w+) \((\w+(?:\.\w+)+)\)$").expect("valid pattern"));
    let found = NAME.captures(raw.trim())?;
    let (name, owner) = (&found[1], &found[2]);
    Some(if owner.ends_with(&format!(".{name}")) {
        owner.to_owned()
    } else {
        format!("{owner}.{name}")
    })
}

fn runner_test_name(raw: &str) -> String {
    // Nextest prefixes the name with a bracketed duration and the binary name.
    let raw = raw.trim();
    let raw = if raw.starts_with('[') {
        raw.split_once(']')
            .map(|(_, rest)| rest.trim())
            .map(|rest| {
                // Recent nextest versions also print a completed/total counter.
                if rest.starts_with('(') {
                    rest.split_once(')').map_or(rest, |(_, name)| name.trim())
                } else {
                    rest
                }
            })
            .and_then(|rest| rest.split_once(char::is_whitespace))
            .map_or(raw, |(_, name)| name.trim())
    } else {
        raw
    };
    // A single colon introduces diagnostic prose, unlike Rust's module separators.
    let end = raw.char_indices().find_map(|(index, character)| {
        (character == ':' && !raw[..index].ends_with(':') && !raw[index + 1..].starts_with(':'))
            .then_some(index)
    });
    let raw = &raw[..end.unwrap_or(raw.len())];
    // Bun appends a bracketed duration to its (pass)/(fail) lines.
    raw.split_once(" [")
        .map_or(raw, |(name, _)| name)
        .trim()
        .to_string()
}

fn panic_heading(line: &str) -> Option<(&str, &str, &'static str)> {
    let (heading, location) = line.split_once(" panicked at ")?;
    let Some(heading) = heading.strip_prefix("thread '") else {
        // Without libtest's quoting, require a qualified name and source coordinates
        // so prose such as "worker panicked at startup" does not count as a test.
        static BARE_HEADING: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(concat!(
                r"\A(?:[_\p{XID_Start}]\p{XID_Continue}*::)+[_\p{XID_Start}]\p{XID_Continue}*",
                r" panicked at [^\s;][^;]*?:[0-9]+:[0-9]+(?:\z|[:;\s])",
            ))
            .expect("valid bare Rust panic heading regex")
        });
        return BARE_HEADING
            .is_match(line)
            .then_some((heading, location, BARE_RUST_PANIC));
    };
    let name = if let Some(name) = heading.strip_suffix('\'') {
        name
    } else {
        let (name, id) = heading.strip_suffix(')')?.rsplit_once("' (")?;
        id.parse::<u64>().ok()?;
        name
    };
    (!name.is_empty()).then_some((name, location, LIBTEST_PANIC))
}

// A test-output excerpt may join several runner lines with semicolons.
// Skip the panic heading before looking for a separator: a quoted name can contain one.
// Keep the rest of the physical line available to read all of a libtest summary's counts.
fn test_output_fragments(output: &str) -> impl Iterator<Item = (&str, &str)> {
    output.lines().flat_map(|mut rest| {
        std::iter::from_fn(move || {
            let line = rest.trim_start();
            if line.is_empty() {
                return None;
            }
            let tail = panic_heading(line).map_or(line, |(_, tail, _)| tail);
            let heading_len = line.len() - tail.len();
            let mut end = tail.find(';').unwrap_or(tail.len());
            if heading_len > 0 {
                // A flattened excerpt can follow the panic location with the summary directly.
                end = tail[..end].find(" test result:").unwrap_or(end);
            }
            let end = heading_len + end;
            rest = line.get(end + 1..).unwrap_or_default();
            Some((&line[..end], line))
        })
    })
}

fn clean_swift_test_name(raw: &str) -> String {
    // Verbose Swift Testing quotes display names (`"My Test"`); the function name
    // in `(aka '...')` is already preferred by the caller, so only unquote here.
    let name = raw.trim();
    if name.len() >= 2 && name.starts_with('"') && name.ends_with('"') {
        return name[1..name.len() - 1].trim().to_string();
    }
    if name.len() >= 2 && name.starts_with('\'') && name.ends_with('\'') {
        return name[1..name.len() - 1].trim().to_string();
    }
    name.to_string()
}

fn swift_testing_line(line: &str) -> Option<(String, bool, &'static str)> {
    // Human-readable Swift Testing result lines, including the parameterized
    // `with N test cases` form and the verbose `(aka 'func')` form. Suite
    // summaries (`Suite <name> ...`) and run summaries (`Test run with ...`)
    // are not individual tests, so they are ignored.
    static SWIFT_RESULT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"(?i)\A[✘✔✓⨯×]\s+Test\s+(?P<name>.+?)",
            r"(?:\s+\(aka\s+'(?P<aka>[^']*)'\))?",
            r"(?:\s+with\s+\d+\s+test\s+cases?)?",
            r"\s+(?P<result>passed|failed)\s+after\b",
        ))
        .expect("valid Swift Testing result regex")
    });
    static SWIFT_SKIPPED: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"\A[✘✔✓⨯×○↷⊘]\s+Test\s+(?P<name>.+?)",
            r"(?:\s+\(aka\s+'(?P<aka>[^']*)'\))?",
            r"\s+skipped\b",
        ))
        .expect("valid Swift Testing skipped regex")
    });
    if let Some(captures) = SWIFT_RESULT.captures(line) {
        let raw = captures
            .name("aka")
            .map(|aka| aka.as_str())
            .filter(|aka| !aka.trim().is_empty())
            .unwrap_or_else(|| {
                captures
                    .name("name")
                    .map(|name| name.as_str())
                    .unwrap_or("")
            });
        let name = clean_swift_test_name(raw);
        if name.is_empty()
            || name.eq_ignore_ascii_case("run")
            || name.to_ascii_lowercase().starts_with("run ")
        {
            return None;
        }
        let failed = captures
            .name("result")
            .is_some_and(|result| result.as_str().eq_ignore_ascii_case("failed"));
        return (!name.is_empty()).then_some((name, failed, SWIFT_TESTING));
    }
    if let Some(captures) = SWIFT_SKIPPED.captures(line) {
        let raw = captures
            .name("aka")
            .map(|aka| aka.as_str())
            .filter(|aka| !aka.trim().is_empty())
            .unwrap_or_else(|| {
                captures
                    .name("name")
                    .map(|name| name.as_str())
                    .unwrap_or("")
            });
        let name = clean_swift_test_name(raw);
        if name.is_empty()
            || name.eq_ignore_ascii_case("run")
            || name.to_ascii_lowercase().starts_with("run ")
        {
            return None;
        }
        return Some((name, false, SWIFT_TESTING));
    }
    None
}

fn xctest_suite_test_name(inner: &str) -> String {
    // XCTest names its class and method (`-[Suite name]`, `Suite.name`, or
    // `Suite/name`); keep the suite with the test so a bare expected name can
    // match by suffix.
    let inner = inner.trim();
    if let Some(bracketed) = inner
        .strip_prefix("-[")
        .and_then(|rest| rest.strip_suffix(']'))
    {
        if let Some((suite, name)) = bracketed.split_once(char::is_whitespace) {
            let (suite, name) = (suite.trim(), name.trim());
            if !suite.is_empty() && !name.is_empty() {
                return format!("{suite}/{name}");
            }
        }
        return bracketed.trim().to_string();
    }
    if inner.contains('/') {
        return inner.to_string();
    }
    if inner.contains('.') {
        return inner.replace('.', "/");
    }
    if let Some((suite, name)) = inner.split_once(char::is_whitespace) {
        let (suite, name) = (suite.trim(), name.trim());
        if !suite.is_empty() && !name.is_empty() {
            return format!("{suite}/{name}");
        }
    }
    inner.to_string()
}

fn xctest_case_line(line: &str) -> Option<(String, bool, &'static str)> {
    // XCTest result lines (`Test Case '-[Suite name]' passed/failed ...`).
    // `started` lines and suite summaries (`Test Suite '...'`) are not results.
    let after_prefix = line.trim().strip_prefix("Test Case '")?;
    let (inner, rest) = after_prefix.split_once('\'')?;
    let rest = rest.trim_start();
    let lower = rest.to_ascii_lowercase();
    if lower.starts_with("started") {
        return None;
    }
    let failed = if lower.starts_with("failed") {
        true
    } else if lower.starts_with("passed") {
        false
    } else {
        return None;
    };
    let name = xctest_suite_test_name(inner);
    (!name.is_empty()).then_some((name, failed, XCTEST_CASE))
}

fn named_test_line(raw_line: &str) -> Option<(String, bool, &'static str)> {
    let line = raw_line.trim();
    if let Some((name, _, kind)) = panic_heading(line) {
        return Some((name.to_owned(), true, kind));
    }
    if let Some(parsed) = swift_testing_line(line) {
        return Some(parsed);
    }
    if let Some(parsed) = xctest_case_line(line) {
        return Some(parsed);
    }
    let lower = line.to_ascii_lowercase();
    let parsed = if let Some(index) = lower.find("(fail) ") {
        Some((bun_test_name(&line[index + 7..]), true, BUN_STATUS))
    } else if let Some(index) = lower.find("(pass) ") {
        Some((bun_test_name(&line[index + 7..]), false, BUN_STATUS))
    } else if let Some((name, status)) = line
        .split_once(" ... ")
        .or_else(|| line.split_once(" --- "))
    {
        let status = status.split_whitespace().next().unwrap_or("");
        let unittest = unittest_test_name(name);
        let failed = status.eq_ignore_ascii_case("fail")
            || status.eq_ignore_ascii_case("failed")
            || (unittest.is_some() && status == "ERROR");
        (failed || status.eq_ignore_ascii_case("ok")).then(|| {
            (
                unittest.unwrap_or_else(|| {
                    runner_test_name(name.strip_prefix("test ").unwrap_or(name))
                }),
                failed,
                SUFFIX_STATUS,
            )
        })
    } else if lower.starts_with("fail ") || lower.starts_with("timeout ") {
        let prefix_len = if lower.starts_with("fail ") { 5 } else { 8 };
        Some((runner_test_name(&line[prefix_len..]), true, PREFIX_STATUS))
    } else if lower.starts_with("pass ") {
        Some((runner_test_name(&line[5..]), false, PREFIX_STATUS))
    } else {
        None
    }?;
    (!parsed.0.is_empty()).then_some(parsed)
}

#[derive(Default)]
pub(super) struct NamedTests {
    pub(super) names: Vec<(String, bool)>,
    pub(super) line_kinds: BTreeSet<&'static str>,
}

impl NamedTests {
    pub(super) fn failed_names(&self) -> impl Iterator<Item = &str> {
        self.names
            .iter()
            .filter_map(|(name, failed)| failed.then_some(name.as_str()))
    }
}

pub(super) fn named_test_lines(output: &str) -> NamedTests {
    let mut named = NamedTests::default();
    for (line, _) in test_output_fragments(output) {
        if let Some((name, failed, kind)) = named_test_line(line) {
            named.line_kinds.insert(kind);
            if let Some((_, known_failed)) =
                named.names.iter_mut().find(|(known, _)| known == &name)
            {
                *known_failed |= failed;
            } else {
                named.names.push((name, failed));
            }
        }
    }
    named
}

// Only recognize explicit paths or command syntax. A bare executable name can
// also be a framework test name, so it is not enough on its own.
pub(super) fn looks_like_script_or_command(expected: &str) -> bool {
    let mut words = expected.split_whitespace();
    let Some(program) = words.next() else {
        return false;
    };
    let program = program.trim_matches(['\'', '"', '`']);
    if program.contains('\\')
        || program.rsplit_once('.').is_some_and(|(_, ext)| {
            [
                "sh", "bash", "zsh", "ksh", "fish", "bat", "cmd", "ps1", "py", "rb", "pl", "js",
                "ts",
            ]
            .iter()
            .any(|script_ext| ext.eq_ignore_ascii_case(script_ext))
        })
    {
        return true;
    }
    if let Some((suite, name)) = without_swift_argument_labels(program).split_once('/') {
        // Swift test output can use Suite/testName as a qualified name.
        let identifier = |part: &str| {
            let mut chars = part.chars();
            chars.next().is_some_and(|c| c == '_' || c.is_alphabetic())
                && chars.all(|c| c == '_' || c.is_alphanumeric())
        };
        let suite_qualified = (name.starts_with("test") || suite.starts_with(char::is_uppercase))
            && suite.split('.').all(identifier)
            && identifier(name);
        if !suite_qualified {
            return true;
        }
    }
    let Some(arg) = words.next() else {
        return false;
    };
    matches!(
        program,
        "sh" | "bash" | "dash" | "zsh" | "ksh" | "fish" | "make" | "just"
    ) || matches!(
        (program, arg),
        ("cargo" | "go" | "swift" | "bun" | "npm", "test")
    ) || (program.contains('-') && arg.starts_with('-') && arg.len() > 1)
        || std::iter::once(arg)
            .chain(words)
            .any(|word| matches!(word, "&&" | "||" | "|"))
}

pub(super) fn expected_test_failed(output: &str, expected: &str) -> bool {
    let expected = expected.trim();
    if expected.is_empty() {
        return false;
    }

    let allow_prose_fallback = !looks_like_script_or_command(expected);
    test_output_fragments(output).any(|(line, _)| {
        if let Some((name, failed, _)) = named_test_line(line) {
            failed && test_name_matches(&name, expected)
        } else {
            allow_prose_fallback && failure_line_contains_expected(line, expected)
        }
    })
}

fn failure_line_contains_expected(line: &str, expected: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    let has_failure_marker = lower.contains("(fail)")
        || lower
            .split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
            .any(|word| matches!(word, "fail" | "failed" | "timeout"));
    has_failure_marker && lower.contains(&expected.to_ascii_lowercase())
}

pub(super) fn run_summary_count(output: &str) -> Option<usize> {
    for (line, rest_of_line) in test_output_fragments(output) {
        if let Some(rest) = line.strip_prefix("running ") {
            if let Some(count) = rest
                .split_whitespace()
                .next()
                .and_then(|raw| raw.parse().ok())
            {
                return Some(count);
            }
        }
        if line.starts_with("test result:") {
            let mut total = 0usize;
            let mut saw_count = false;
            for field in rest_of_line.split(['.', ';']) {
                let words = field.split_whitespace().collect::<Vec<_>>();
                for label in ["passed", "failed", "ignored"] {
                    if let Some(index) = words.iter().position(|word| *word == label) {
                        if let Some(count) = index
                            .checked_sub(1)
                            .and_then(|index| words.get(index))
                            .and_then(|raw| raw.parse::<usize>().ok())
                        {
                            total += count;
                            saw_count = true;
                        }
                    }
                }
            }
            if saw_count {
                return Some(total);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::super::{evidence_entry_reddened, render_worker_claims, MutationPaths};
    use super::*;
    use serde_json::json;

    #[test]
    fn bare_rust_panic_heading_proves_named_mutation_red() {
        let expected =
            "wire::cloud_catalog::tests::a_finished_walk_with_a_skipped_row_commits_and_stays_incomplete_on_304";
        let output = "wire::cloud_catalog::tests::a_finished_walk_with_a_skipped_row_commits_and_stays_incomplete_on_304 panicked at crates/core/src/wire/cloud_catalog/tests.rs:398:5: a 304 must preserve the evidence that a row was skipped.";
        let entry = json!({
            "expected_red": expected,
            "captured_output": output,
            "applied_evidence": "crates/core/src/wire/cloud_catalog.rs: skipped_rows = 0;",
            "outcome": "reddened"
        });
        let rendered = render_worker_claims(&json!({"mutation_evidence": [entry]}));
        let proof = rendered
            .lines()
            .find(|line| line.contains("mutation_evidence[1]"))
            .unwrap();
        assert!(proof.ends_with(" · outcome: reddened"), "{proof}");
        assert!(
            !rendered.contains("expected test name not found"),
            "{rendered}"
        );
        assert!(evidence_entry_reddened(
            &entry,
            &mut MutationPaths::new(None, None)
        ));

        let with_summary = format!("{output} test result: FAILED. 0 passed; 1 failed");
        assert!(expected_test_failed(&with_summary, expected));
        assert_eq!(run_summary_count(&with_summary), Some(1));
    }

    #[test]
    fn bare_consent_grant_panic_with_inline_counts_verifies() {
        let expected =
            "wire::consent::grant_tests::a_grant_cannot_inherit_an_ordinary_answer_for_the_same_round_and_choice";
        let output = "wire::consent::grant_tests::a_grant_cannot_inherit_an_ordinary_answer_for_the_same_round_and_choice panicked at crates/core/src/wire/consent/grant_tests.rs:115:9: a grant inherited the ordinary retry despite its marker. 0 passed; 1 failed.";
        let entry = json!({
            "expected_red": expected,
            "captured_output": output,
            "applied_evidence": "crates/core/src/wire/consent/grant_tests.rs: line 115 changed",
            "outcome": "reddened"
        });
        assert!(expected_test_failed(output, expected));
        assert!(evidence_entry_reddened(
            &entry,
            &mut MutationPaths::new(None, None)
        ));
    }

    #[test]
    fn bare_rust_panic_heading_requires_a_qualified_name_and_location() {
        for output in [
            "worker panicked at src/lib.rs:1:1",
            "the worker panicked at src/lib.rs:1:1",
            "while running tests::expected panicked at src/lib.rs:1:1",
            "tests:::expected panicked at src/lib.rs:1:1",
            "tests::9expected panicked at src/lib.rs:1:1",
            "tests::expected panicked at startup",
            "tests::expected panicked at src/lib.rs:1",
        ] {
            assert!(named_test_lines(output).names.is_empty(), "{output}");
        }
    }

    #[test]
    fn libtest_panic_headings_name_failed_mutation_tests() {
        let expected = "wire::board::tests::board_requests_use_only_agent_id_and_the_held_version";
        let summary = "test result: FAILED. 0 passed; 1 failed; 0 ignored";
        let entry = |output: &str| {
            json!({
                "expected_red": expected,
                "captured_output": output,
                "applied_evidence": "crates/core/src/wire/board.rs: assert_eq!(held_version, 0);",
                "outcome": "reddened"
            })
        };
        let render =
            |output: &str| render_worker_claims(&json!({"mutation_evidence": [entry(output)]}));
        let reddened = |output: &str| {
            evidence_entry_reddened(&entry(output), &mut MutationPaths::new(None, None))
        };
        let panic =
            format!("thread '{expected}' (5657) panicked at crates/core/src/wire/board.rs:330:9:");
        for output in [
            format!("{panic}\n{summary}"),
            format!("{panic} {summary}"),
            format!("test {expected} ... FAILED; {panic}; {summary}"),
            format!(
                "thread '{expected}' panicked at crates/core/src/wire/board.rs:330:9:\n{summary}"
            ),
        ] {
            let rendered = render(&output);
            let proof = rendered
                .lines()
                .find(|line| line.contains("mutation_evidence[1]"))
                .unwrap();
            assert!(proof.ends_with(" · outcome: reddened"), "{proof}");
            assert_eq!(run_summary_count(&output), Some(1), "{output}");
            assert_eq!(
                named_test_lines(&output).failed_names().collect::<Vec<_>>(),
                [expected],
                "{output}"
            );
            assert!(reddened(&output), "{rendered}");
        }

        let other = "wire::board::tests::different_test";
        let wrong = format!("thread '{other}' (5657) panicked at board.rs:330:9: FAILED comparing {expected}. {summary}");
        let rendered = render(&wrong);
        assert!(
            rendered.contains("expected test name not found in captured output (looked for"),
            "{rendered}"
        );
        assert!(
            rendered.contains(&format!(
                "tests named in the output, with failed: [({other:?}, true)]"
            )),
            "{rendered}"
        );
        assert!(
            !rendered.contains("TEST NAME COUNT DISAGREEMENT"),
            "{rendered}"
        );
        assert!(!reddened(&wrong));

        let mismatched_count = format!("{panic} test result: FAILED. 0 passed; 2 failed");
        let rendered = render(&mismatched_count);
        assert!(
            rendered.contains(
                "TEST NAME COUNT DISAGREEMENT: the run summary counts 2 tests, the output names 1"
            ),
            "{rendered}"
        );
        assert!(
            rendered.contains("kinds found: {\"libtest thread '<name>' … panicked at\"}"),
            "{rendered}"
        );
        assert!(!reddened(&mismatched_count));

        let punctuated = "docs;examples.rs - keeps_version (line 12)";
        let output = format!("thread '{punctuated}' panicked at examples.rs:1:1:; {summary}");
        assert!(expected_test_failed(&output, punctuated));
        assert_eq!(
            named_test_lines(&output).failed_names().collect::<Vec<_>>(),
            [punctuated]
        );
    }

    #[test]
    fn swift_testing_failure_line_names_labeled_parameterized_test() {
        let bare = "disprovedReviewRetiresBothReviewsOnThatPairingAndNoOtherPairing";
        let labeled = "disprovedReviewRetiresBothReviewsOnThatPairingAndNoOtherPairing(refused:)";
        let output = "\u{2718} Test disprovedReviewRetiresBothReviewsOnThatPairingAndNoOtherPairing(refused:) with 2 test cases failed after 0.050 seconds with 2 issues.";
        for expected in [bare, labeled] {
            assert!(expected_test_failed(output, expected), "{expected}");
            assert!(test_name_matches(labeled, expected), "{expected}");
        }
        assert_eq!(
            named_test_lines(output).failed_names().collect::<Vec<_>>(),
            [labeled]
        );
        let entry = |expected: &str| {
            json!({
                "expected_red": expected,
                "captured_output": output,
                "applied_evidence": "src/classifier.rs | 2 +-; git diff --stat against index: non-empty during mutation; git diff --stat against index empty after restore",
                "outcome": "reddened"
            })
        };
        for expected in [bare, labeled] {
            assert!(
                evidence_entry_reddened(&entry(expected), &mut MutationPaths::new(None, None)),
                "{expected}"
            );
            let rendered = render_worker_claims(&json!({"mutation_evidence": [entry(expected)]}));
            assert!(
                !rendered.contains("expected test name not found"),
                "{rendered}"
            );
            assert!(
                !rendered.contains("unrecognized test output format"),
                "{rendered}"
            );
        }
    }

    #[test]
    fn swift_testing_pass_and_suite_forms_behave() {
        let bare = "addsTwoNumbers";
        let labeled = "addsTwoNumbers()";
        for output in [
            "\u{2714} Test addsTwoNumbers() passed after 0.001 seconds.".to_string(),
            "\u{2714} Test addsTwoNumbers() with 3 test cases passed after 0.002 seconds."
                .to_string(),
        ] {
            assert!(!expected_test_failed(&output, bare), "{output}");
            assert!(!expected_test_failed(&output, labeled), "{output}");
            let named = named_test_lines(&output);
            assert!(named.failed_names().next().is_none(), "{output}");
            assert_eq!(named.names.len(), 1, "{output}");
            assert!(test_name_matches(&named.names[0].0, bare), "{output}");
        }
        // A bare failure also matches a labeled expectation, and a suite-qualified
        // name matches its bare test name.
        let failed =
            "\u{2718} Test MySuite/addsTwoNumbers() failed after 0.001 seconds with 1 issue.";
        assert!(expected_test_failed(failed, bare));
        assert!(expected_test_failed(failed, "MySuite/addsTwoNumbers()"));
        assert!(test_name_matches("MySuite/addsTwoNumbers()", bare));
        // Suite and run summaries are not individual tests.
        for summary in [
            "\u{2714} Suite MySuite passed after 0.002 seconds.",
            "\u{2714} Test run with 2 tests passed after 0.003 seconds.",
        ] {
            assert!(named_test_lines(summary).names.is_empty(), "{summary}");
            assert!(!expected_test_failed(summary, bare), "{summary}");
        }
    }

    #[test]
    fn python_unittest_lines_name_failed_tests() {
        for output in [
            "test_kept (__main__.GateTests.test_kept) ... FAIL",
            "test_kept (__main__.GateTests) ... FAIL",
            "test_kept (tests.gate.GateTests.test_kept) ... ERROR",
        ] {
            for expected in ["GateTests.test_kept", "test_kept"] {
                assert!(expected_test_failed(output, expected), "{output}");
            }
            assert!(!expected_test_failed(output, "OtherTests.test_kept"));
            assert!(!expected_test_failed(output, "GateTests.test_other"));
        }
        let passed = "test_kept (__main__.GateTests.test_kept) ... ok";
        assert!(!expected_test_failed(passed, "GateTests.test_kept"));
        assert_eq!(
            named_test_lines(passed).names,
            [("__main__.GateTests.test_kept".to_owned(), false)]
        );
    }

    #[test]
    fn xctest_case_lines_name_failed_tests() {
        let output = "Test Case '-[MySuite myTest]' failed (0.001 seconds).";
        assert!(expected_test_failed(output, "myTest"));
        assert!(expected_test_failed(output, "MySuite/myTest"));
        assert_eq!(
            named_test_lines(output).failed_names().collect::<Vec<_>>(),
            ["MySuite/myTest"]
        );
        let passed = "Test Case '-[MySuite myTest]' passed (0.001 seconds).";
        assert!(!expected_test_failed(passed, "myTest"));
        assert_eq!(named_test_lines(passed).names.len(), 1);
        assert!(named_test_lines(passed).failed_names().next().is_none());
        assert!(named_test_lines("Test Case '-[MySuite myTest]' started.")
            .names
            .is_empty());
    }
}
