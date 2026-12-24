//! The sidekick cutover removed the old pipeline: the lane classifier, the
//! TypeScript host executors, the structured request form, the gather ops only
//! the TypeScript tool called, plan-level comment lanes, and the per-block
//! comment reviewer. Sidekick is now one module-served tool with one planner
//! session. This test scans the files under `crates/` (except
//! build output, installed dependencies and binaries; see `text_files`) for
//! the identifiers of that removed pipeline, so none of it can come back
//! unnoticed.
//!
//! A few spellings legitimately remain. Each one is listed in `ALLOWANCES`
//! with the file, the exact hit count and the reason. The test fails when a
//! file outside the table names a removed identifier, when an allowed file's
//! count changes in either direction, and when an allowance no longer matches
//! anything, so the table can neither widen nor go stale silently.

use regex::Regex;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// One removed identifier: its spelling and the pattern that finds it.
/// Patterns use word boundaries so longer names that merely contain the
/// spelling (`model_scoped`, `sticky-routing.ts`) are not hits.
struct Identifier {
    name: &'static str,
    pattern: &'static str,
}

const IDENTIFIERS: &[Identifier] = &[
    // The lane classifier and its decision ledger.
    id("sidekick.classify", r"\bsidekick\.classify\b"),
    id("ClassifierLane", r"\bClassifierLane\b"),
    id(
        "lane_the_request_names_outright",
        r"\blane_the_request_names_outright\b",
    ),
    id(
        "derive_sidekick_classifier_contract",
        r"\bderive_sidekick_classifier_contract\b",
    ),
    id("SIDEKICK_CLASSIFY", r"\bSIDEKICK_CLASSIFY\b"),
    id(
        "record_sidekick_classify_decision",
        r"\brecord_sidekick_classify_decision\b",
    ),
    id(
        "sidekick_classify_decision",
        r"\bsidekick_classify_decision\b",
    ),
    // The TypeScript host side: the classifier caller and its test, the
    // sidekick and comment-clarity executors with their entry points, and the
    // fields they used to talk to core.
    id("routing.ts", r"(?:^|[^A-Za-z0-9_-])routing\.ts\b"),
    id(
        "routing.test.ts",
        r"(?:^|[^A-Za-z0-9_-])routing\.test\.ts\b",
    ),
    id("routeSidekickRequest", r"\brouteSidekickRequest\b"),
    id("tools/sidekick/", r"\btools/sidekick/"),
    id("tools/comment-clarity/", r"\btools/comment\-clarity/"),
    id("runSidekickResearch", r"\brunSidekickResearch\b"),
    id("createSidekickCoreTool", r"\bcreateSidekickCoreTool\b"),
    id("createSidekickTool", r"\bcreateSidekickTool\b"),
    id(
        "detachSidekickCallsForSession",
        r"\bdetachSidekickCallsForSession\b",
    ),
    id("executeCommentReview", r"\bexecuteCommentReview\b"),
    id("hostCommentResults", r"\bhostCommentResults\b"),
    id("foldStructuredRequest", r"\bfoldStructuredRequest\b"),
    // The structured `{gather, answer, sources}` request form.
    id("ResearchProtocol", r"\bResearchProtocol\b"),
    id("fold_structured_request", r"\bfold_structured_request\b"),
    // Gather ops only the TypeScript tool called. `gather.wait_status` and
    // `gather.cancel` stay: the `work` tool still calls them.
    id("gather.execute", r"\bgather\.execute\b"),
    id("handle_gather_execute", r"\bhandle_gather_execute\b"),
    id("gather_execute_body", r"\bgather_execute_body\b"),
    id("decode_research_params", r"\bdecode_research_params\b"),
    id("gather.detach", r"\bgather\.detach\b"),
    id("handle_gather_detach", r"\bhandle_gather_detach\b"),
    id("gather.context", r"\bgather\.context\b"),
    id("handle_gather_context", r"\bhandle_gather_context\b"),
    // Plan-level comment review. The research `Lane::Note` stays.
    id("Lane::Comments", r"\bLane::Comments\b"),
    id("CommentScope", r"\bCommentScope\b"),
    id("CommentSelection", r"\bCommentSelection\b"),
    id("FINAL_SCOPE", r"\bFINAL_SCOPE\b"),
    // Removed `sidekick::` modules. `comment_output` stays for diagnostic trace metadata.
    id("comment_scope", r"\bcomment_scope\b"),
    id("comment_subject", r"\bcomment_subject\b"),
    id("model_scope", r"\bmodel_scope\b"),
    id("scope_coverage", r"\bscope_coverage\b"),
    id("worker_comments", r"\bworker_comments\b"),
    id("comment_categories", r"\bcomment_categories\b"),
    id("hand_off_comments", r"\bhand_off_comments\b"),
    // Comment-review ops the TypeScript executors called.
    id("gather.comment_result", r"\bgather\.comment_result\b"),
    id("comment_clarity.check", r"\bcomment_clarity\.check\b"),
    id("comment_clarity.extract", r"\bcomment_clarity\.extract\b"),
    id("sidekick.comment_prepare", r"\bsidekick\.comment_prepare\b"),
    id("sidekick.comment_merge", r"\bsidekick\.comment_merge\b"),
    id("sidekick.call_release", r"\bsidekick\.call_release\b"),
    // The per-block comment reviewer.
    id("comment_clarity.rs", r"\bcomment_clarity\.rs\b"),
    id("review_with_split", r"\breview_with_split\b"),
    id("ReviewRouteGuard", r"\bReviewRouteGuard\b"),
    id("COMMENT_REVIEWER_ROLE", r"\bCOMMENT_REVIEWER_ROLE\b"),
    id(
        "comment_reviewer_context_for_caller",
        r"\bcomment_reviewer_context_for_caller\b",
    ),
    id(
        "derive_comment_reviewer_contract",
        r"\bderive_comment_reviewer_contract\b",
    ),
    id("comment.reviewer", r"\bcomment\.reviewer\b"),
];

const fn id(name: &'static str, pattern: &'static str) -> Identifier {
    Identifier { name, pattern }
}

/// A file allowed to keep some removed spellings, with the exact count of each.
struct Allowance {
    path: &'static str,
    hits: &'static [(&'static str, usize)],
    reason: &'static str,
}

/// Reason shared by the files that still use `gather.context` as a name for
/// the gatherer itself rather than for the removed op.
const GATHERER_LABEL: &str = "`gather.context` is still the gatherer's tool name and the \
     `source.tool` label of the evidence records it writes, which models read; it is not the \
     removed op";

const ALLOWANCES: &[Allowance] = &[
    Allowance {
        path: "crates/prefrontal-core-module/src/main.rs",
        hits: &[("gather.context", 3)],
        reason: GATHERER_LABEL,
    },
    Allowance {
        path: "crates/prefrontal-core-module/src/gather_execute_registration_tests.rs",
        hits: &[
            ("gather.context", 1),
            ("gather.execute", 1),
            ("gather.detach", 1),
            ("gather.comment_result", 1),
            ("comment_clarity.check", 1),
            ("comment_clarity.extract", 1),
            ("sidekick.classify", 1),
            ("sidekick.comment_prepare", 1),
            ("sidekick.comment_merge", 1),
            ("sidekick.call_release", 1),
        ],
        reason: "the test names each removed op to assert it is no longer registered",
    },
    Allowance {
        path: "crates/prefrontal-campaign/src/gather_evidence/runtime.rs",
        hits: &[("gather.context", 7)],
        reason: GATHERER_LABEL,
    },
    Allowance {
        path: "crates/prefrontal-campaign/src/gather_evidence/validation.rs",
        hits: &[("gather.context", 3)],
        reason: GATHERER_LABEL,
    },
    Allowance {
        path: "crates/prefrontal-core-module/src/runtime_tests/spec_campaign/gather_evidence.rs",
        hits: &[("gather.context", 5)],
        reason: GATHERER_LABEL,
    },
    Allowance {
        path: "crates/prefrontal-campaign/src/gather_prompt.rs",
        hits: &[("gather.context", 1)],
        reason: GATHERER_LABEL,
    },
    Allowance {
        path: "crates/prefrontal-ground/src/reader_result.rs",
        hits: &[("gather.context", 1)],
        reason: GATHERER_LABEL,
    },
    Allowance {
        path: "crates/prefrontal-core-module/tests/e2e/manager_llm_runner_substrate_e2e.rs",
        hits: &[("gather.context", 1)],
        reason: GATHERER_LABEL,
    },
    Allowance {
        path: "crates/prefrontal-core-store/src/consult.rs",
        hits: &[("gather.context", 1)],
        reason: GATHERER_LABEL,
    },
    Allowance {
        path: "crates/prefrontal-core-store/src/consult/tests.rs",
        hits: &[("gather.context", 5)],
        reason: GATHERER_LABEL,
    },
    Allowance {
        path: "crates/prefrontal-core/src/consult/evidence.rs",
        hits: &[("gather.context", 2)],
        reason: GATHERER_LABEL,
    },
    Allowance {
        path: "crates/prefrontal-core/src/evidence/render.rs",
        hits: &[("gather.context", 3)],
        reason: GATHERER_LABEL,
    },
    Allowance {
        path: "crates/prefrontal-runners/src/persona/role/inventory/rows/spec_gather.rs",
        hits: &[("gather.context", 1)],
        reason: "names the `spec.gather` role's fixture file `spec.gather.context.json`",
    },
    Allowance {
        path: "crates/prefrontal-core-module/tests/role_migration_spec/main.rs",
        hits: &[("gather.context", 1)],
        reason: "names the `spec.gather` role's fixture file `spec.gather.context.json`",
    },
    Allowance {
        path: "crates/prefrontal-core-store/tests/it/sidekick_classify_ledger_dropped.rs",
        hits: &[("sidekick_classify_decision", 1)],
        reason: "proves a fresh store has no classifier table",
    },
];

/// This file spells every identifier in order to search for them.
const THIS_FILE: &str = "crates/prefrontal-core-module/tests/it/cutover_grep.rs";

/// Files and directories the cutover deleted outright.
const DELETED_PATHS: &[&str] = &[
    "crates/prefrontal-core-module/src/gather/classify.rs",
    "crates/prefrontal-core-module/src/task_lifecycle/comment_clarity.rs",
];

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repository root")
}

/// Every text file under `dir`, as repository-relative paths with `/`.
/// Build output and installed dependencies (`target`, `node_modules`, `dist`)
/// and hidden directories are skipped; they are not source. A file containing
/// a NUL byte is treated as binary (a built plugin executable, an image) and
/// skipped.
fn text_files(root: &Path, dir: &Path, out: &mut Vec<(String, String)>) {
    let entries = std::fs::read_dir(dir).unwrap_or_else(|error| panic!("{dir:?}: {error}"));
    for entry in entries {
        let entry = entry.expect("directory entry");
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        let kind = entry.file_type().expect("file type");
        if kind.is_dir() {
            if name.starts_with('.') || matches!(name.as_str(), "target" | "node_modules" | "dist")
            {
                continue;
            }
            text_files(root, &path, out);
        } else if kind.is_file() {
            let bytes = std::fs::read(&path).unwrap_or_else(|error| panic!("{path:?}: {error}"));
            if bytes.contains(&0) {
                continue;
            }
            let relative = path
                .strip_prefix(root)
                .expect("path under the repository root")
                .to_string_lossy()
                .replace('\\', "/");
            out.push((relative, String::from_utf8_lossy(&bytes).into_owned()));
        }
    }
}

/// The identifier patterns, compiled with ASCII word boundaries: a Unicode
/// `\b` makes the regex engine fall back to a much slower search on files
/// with non-ASCII text, and every identifier here is ASCII.
fn compiled() -> Vec<Regex> {
    IDENTIFIERS
        .iter()
        .map(|identifier| {
            let pattern = identifier.pattern.replace(r"\b", r"(?-u:\b)");
            Regex::new(&format!("(?m){pattern}")).unwrap()
        })
        .collect()
}

#[test]
fn identifier_patterns_find_their_own_spelling_and_skip_longer_names() {
    let patterns = compiled();
    for (identifier, pattern) in IDENTIFIERS.iter().zip(&patterns) {
        assert!(
            pattern.is_match(identifier.name),
            "pattern for `{}` does not match its own spelling",
            identifier.name
        );
        // The scan skips a file unless it contains the spelling verbatim, which
        // is sound only while every pattern requires that exact spelling.
        assert!(
            identifier.pattern.contains(&regex::escape(identifier.name)),
            "pattern for `{}` does not require its spelling literally",
            identifier.name
        );
    }
    let find = |name: &str| {
        let index = IDENTIFIERS
            .iter()
            .position(|identifier| identifier.name == name)
            .unwrap();
        &patterns[index]
    };
    // Spellings found in live code that merely contain a removed name.
    assert!(!find("model_scope").is_match("model_scoped_then_seven_day_first"));
    assert!(!find("routing.ts").is_match("packages/core/src/sticky-routing.ts"));
    assert!(!find("routing.ts").is_match("config/schema/model-routing.ts"));
    assert!(find("routing.ts").is_match("packages/core/src/tools/sidekick/routing.ts"));
    assert!(!find("sidekick_classify_decision").is_match("record_sidekick_classify_decision"));
    assert!(!find("gather.execute").is_match("tests/it/gather_execute.rs"));
}

#[test]
fn deleted_cutover_files_stay_deleted() {
    let root = repo_root();
    let present: Vec<_> = DELETED_PATHS
        .iter()
        .filter(|path| root.join(path).exists())
        .collect();
    assert!(
        present.is_empty(),
        "deleted by the sidekick cutover, now present again: {present:?}"
    );
}

#[test]
fn crates_name_no_removed_sidekick_identifier() {
    let root = repo_root();
    let mut files = Vec::new();
    text_files(&root, &root.join("crates"), &mut files);
    // Guard against a walk that silently reads nothing (a wrong root, say):
    // the scan must have read this crate's entry point and many other files.
    assert!(files.len() > 1000, "only {} files scanned", files.len());
    assert!(
        files
            .iter()
            .any(|(path, _)| path == "crates/prefrontal-core-module/src/main.rs"),
        "the scan did not reach crates/prefrontal-core-module/src/main.rs"
    );
    assert!(
        files.iter().any(|(path, _)| path == THIS_FILE),
        "the scan did not reach {THIS_FILE}"
    );

    let patterns = compiled();
    // path -> identifier -> hit count. Every pattern requires its identifier's
    // spelling as a literal substring, so a plain substring check (fast even in
    // an unoptimised test build) skips the regex for nearly every file.
    let mut found: BTreeMap<String, BTreeMap<&'static str, usize>> = BTreeMap::new();
    for (path, text) in &files {
        if path == THIS_FILE {
            continue;
        }
        for (identifier, pattern) in IDENTIFIERS.iter().zip(&patterns) {
            if !text.contains(identifier.name) {
                continue;
            }
            let count = pattern.find_iter(text).count();
            if count > 0 {
                found
                    .entry(path.clone())
                    .or_default()
                    .insert(identifier.name, count);
            }
        }
    }

    let mut problems = Vec::new();
    for allowance in ALLOWANCES {
        let actual = found.remove(allowance.path).unwrap_or_default();
        let expected: BTreeMap<&str, usize> = allowance.hits.iter().copied().collect();
        if actual != expected {
            problems.push(format!(
                "{}: allowed {expected:?} ({}), found {actual:?}",
                allowance.path, allowance.reason
            ));
        }
    }
    for (path, hits) in &found {
        let lines: Vec<String> = files
            .iter()
            .find(|(candidate, _)| candidate == path)
            .map(|(_, text)| {
                text.lines()
                    .enumerate()
                    .filter(|(_, line)| {
                        hits.keys().any(|name| {
                            let index = IDENTIFIERS
                                .iter()
                                .position(|identifier| identifier.name == *name)
                                .unwrap();
                            patterns[index].is_match(line)
                        })
                    })
                    .map(|(number, line)| format!("  {path}:{}: {}", number + 1, line.trim()))
                    .collect()
            })
            .unwrap_or_default();
        problems.push(format!(
            "{path}: names removed identifiers {hits:?}\n{}",
            lines.join("\n")
        ));
    }
    assert!(
        problems.is_empty(),
        "removed sidekick identifiers outside the reviewed allowances \
         (delete the use, or add a reviewed allowance with its reason):\n{}",
        problems.join("\n")
    );
}
