//! What an Athena audit or design review is about, so the partitioner sizes
//! that and not the repository it runs in.
//!
//! Sizing every file `git ls-files` lists would split an audit of a five-file
//! commit into several panels over hundreds of unrelated files (issue
//! templates, CI workflows). The scope is read from the consult itself, in this
//! order:
//! 1. a commit range the prompt names (`base..head`, or "base <commit>" with the
//!    pinned evidence commit as head): the partitioner sizes the files that
//!    range changes;
//! 2. files the consult names (`evidence.include`, and prompt mentions the
//!    evidence intake resolved to files at the pinned commit): it sizes those;
//! 3. neither: nothing is sized and the consult stays whole; the gatherer
//!    chooses evidence within the package ceiling as it does for every class.

use std::path::Path;

use prefrontal_core::consult::{
    build_splitter_input_for_git_range, build_splitter_input_for_named_files,
    no_scope_named_decision, split_partition_scope_with_background, ConsultRecord, NamedScopeFile,
    PartitionBackground, PartitionPlanningDecision, SplitterDecision,
};
use serde_json::Value;

use super::named_paths::{prompt_tokens, NamedPath, NamedPathMode};
use super::service_items::EvidenceIncludeRecord;

/// Words that put the commit after them as the base of the reviewed range:
/// "(base e6837be)", "changes since v1.2".
const BASE_WORDS: &[&str] = &["base", "since"];

/// Words that may sit between a base word and its commit: "base commit
/// e6837be", "since tag v1.2".
const REF_KIND_WORDS: &[&str] = &["branch", "commit", "ref", "revision", "sha", "tag"];

/// The scope a consult names for review.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsultReviewScope {
    /// The files `base_sha..head_sha` changes (full commit ids).
    Range { base_sha: String, head_sha: String },
    /// Files named by `evidence.include` or by the prompt.
    NamedFiles(Vec<NamedScopeFile>),
    /// Neither a range nor files.
    Unscoped,
}

/// The fields of a consult the scope is read from.
#[derive(Debug, Clone, Copy)]
pub struct ConsultScopeSource<'a> {
    /// The stored request envelope; its `prompt` field is the caller's prose and
    /// its `namedPaths` field lists the files the prompt mentions.
    pub prompt_json: &'a str,
    /// The commit the consult's evidence is pinned at (`evidence.ref`, or HEAD
    /// when the caller named none).
    pub evidence_head_sha: Option<&'a str>,
    /// The `evidence.include` files frozen when the consult was fired.
    pub evidence_includes_json: &'a str,
}

impl<'a> From<&'a ConsultRecord> for ConsultScopeSource<'a> {
    fn from(consult: &'a ConsultRecord) -> Self {
        Self {
            prompt_json: &consult.prompt_json,
            evidence_head_sha: consult.evidence_head_sha.as_deref(),
            evidence_includes_json: &consult.evidence_includes_json,
        }
    }
}

/// Read the scope a consult names. `repo_root` is the top of the repository its
/// evidence is pinned in; commits named in the prompt are resolved there.
pub fn consult_review_scope(
    source: ConsultScopeSource<'_>,
    repo_root: &Path,
) -> ConsultReviewScope {
    let pinned_head = source
        .evidence_head_sha
        .map(str::trim)
        .filter(|sha| !sha.is_empty());
    if let Some((base_sha, head_sha)) =
        prompt_commit_range(&request_prose(source.prompt_json), repo_root, pinned_head)
    {
        return ConsultReviewScope::Range { base_sha, head_sha };
    }
    let files = named_scope_files(source);
    if files.is_empty() {
        ConsultReviewScope::Unscoped
    } else {
        ConsultReviewScope::NamedFiles(files)
    }
}

/// Size the consult's named scope against the panel's package budget and decide
/// whether to split it. Err when the splitter cannot plan the scope (the caller
/// then keeps the consult whole without recording a decision, as before).
pub fn plan_partition_decision(
    source: ConsultScopeSource<'_>,
    repo_root: &Path,
    max_estimated_input_tokens: u64,
    max_partitions: usize,
) -> Result<PartitionPlanningDecision, String> {
    let (input, background) = match consult_review_scope(source, repo_root) {
        ConsultReviewScope::Range { base_sha, head_sha } => {
            let includes = frozen_includes(source);
            let has_explicit_includes = includes.iter().any(|file| !file.prompt_named);
            let attachments = includes
                .into_iter()
                .map(include_scope_file)
                .collect::<Vec<_>>();
            build_splitter_input_for_git_range(
                repo_root,
                &base_sha,
                &head_sha,
                &attachments,
                has_explicit_includes,
                max_estimated_input_tokens,
                max_partitions,
            )?
        }
        ConsultReviewScope::NamedFiles(files) => (
            build_splitter_input_for_named_files(
                repo_root,
                files,
                max_estimated_input_tokens,
                max_partitions,
            ),
            PartitionBackground::default(),
        ),
        ConsultReviewScope::Unscoped => {
            return Ok(no_scope_named_decision(max_estimated_input_tokens));
        }
    };
    Ok(
        match split_partition_scope_with_background(&input, Some(background))? {
            SplitterDecision::Promoted(plan) => PartitionPlanningDecision::Promoted { plan },
            SplitterDecision::Monolithic(assessment) => {
                PartitionPlanningDecision::Monolithic { assessment }
            }
        },
    )
}

/// The caller's prose from the stored request envelope, or the raw string for
/// a prompt stored without one.
fn request_prose(prompt_json: &str) -> String {
    serde_json::from_str::<Value>(prompt_json)
        .ok()
        .and_then(|envelope| {
            envelope
                .get("prompt")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .unwrap_or_else(|| prompt_json.to_string())
}

/// The commit range the prompt names, as full commit ids `(base, head)`.
///
/// Written range syntax (`e6837be..27ba584`, or `main...topic` meaning the
/// changes since the two diverged) names both ends. Otherwise a base word
/// ("base e6837be", "since v1.2") names the base and the pin supplies the head.
/// In a comparison written as "head versus base", the reviewed revision comes
/// first. When a pin exists, HEAD and its ancestry expressions refer to that
/// commit rather than to the checkout. Outside written
/// ranges, a token must name a ref or spell at least seven hex digits with a
/// letter, so numbers in prose do not count as commit abbreviations.
pub fn prompt_commit_range(
    prose: &str,
    repo_root: &Path,
    pinned_head: Option<&str>,
) -> Option<(String, String)> {
    let tokens = prompt_tokens(prose);
    if let Some(range) = tokens
        .iter()
        .find_map(|token| written_range(token, repo_root, pinned_head))
    {
        return Some(range);
    }
    for words in tokens.windows(3) {
        if matches!(words[1].to_ascii_lowercase().as_str(), "versus" | "vs") {
            if let (Some(head), Some(base)) = (
                resolve_prompt_commit(repo_root, &words[0], pinned_head),
                resolve_prompt_commit(repo_root, &words[2], pinned_head),
            ) {
                if base != head {
                    return Some((base, head));
                }
            }
        }
    }
    let head = resolve_commit(repo_root, pinned_head?)?;
    for (index, token) in tokens.iter().enumerate() {
        if !BASE_WORDS.contains(&token.to_ascii_lowercase().as_str()) {
            continue;
        }
        let mut next = index + 1;
        if tokens
            .get(next)
            .is_some_and(|word| REF_KIND_WORDS.contains(&word.to_ascii_lowercase().as_str()))
        {
            next += 1;
        }
        let Some(base) = tokens
            .get(next)
            .and_then(|candidate| resolve_prompt_commit(repo_root, candidate, Some(&head)))
        else {
            continue;
        };
        if base != head {
            return Some((base, head));
        }
    }
    None
}

fn resolve_prompt_commit(
    repo_root: &Path,
    token: &str,
    pinned_head: Option<&str>,
) -> Option<String> {
    if let Some(revision) = pinned_head.and_then(|pin| pinned_head_revision(token, pin)) {
        return resolve_commit(repo_root, &revision);
    }
    if token.len() >= 7
        && token.bytes().all(|byte| byte.is_ascii_hexdigit())
        && !token.bytes().all(|byte| byte.is_ascii_digit())
    {
        return resolve_commit(repo_root, token);
    }
    let reference = git_line(
        repo_root,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            "--symbolic-full-name",
            "--end-of-options",
            token,
        ],
    )?;
    resolve_commit(repo_root, &reference)
}

/// `a..b` or `a...b` with both ends resolving to commits. A path such as
/// `../x` has an empty end and is not a range.
fn written_range(
    token: &str,
    repo_root: &Path,
    pinned_head: Option<&str>,
) -> Option<(String, String)> {
    let (left, right, symmetric) = if let Some((left, right)) = token.split_once("...") {
        (left, right, true)
    } else {
        let (left, right) = token.split_once("..")?;
        (left, right, false)
    };
    if left.is_empty() || right.is_empty() {
        return None;
    }
    let resolve = |revision: &str| {
        let pinned = pinned_head.and_then(|pin| pinned_head_revision(revision, pin));
        resolve_commit(repo_root, pinned.as_deref().unwrap_or(revision))
    };
    let head = resolve(right)?;
    let left = resolve(left)?;
    let base = if symmetric {
        git_line(repo_root, &["merge-base", &left, &head])?
    } else {
        left
    };
    (base != head).then_some((base, head))
}

/// Rebind Git's HEAD aliases and their ancestry operators without changing
/// refs that happen to start with the same spelling, such as `HEAD-review`.
pub(super) fn pinned_head_revision(revision: &str, pin: &str) -> Option<String> {
    let suffix = revision
        .strip_prefix("HEAD")
        .or_else(|| revision.strip_prefix('@'))?;
    (suffix.is_empty() || suffix.starts_with(['~', '^'])).then(|| format!("{pin}{suffix}"))
}

/// The full id of the commit `reference` names in the repository, or None.
fn resolve_commit(repo_root: &Path, reference: &str) -> Option<String> {
    let plausible = !reference.is_empty()
        && !reference.starts_with('-')
        && reference
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || "._/-~^@".contains(ch));
    if !plausible {
        return None;
    }
    git_line(
        repo_root,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("{reference}^{{commit}}"),
        ],
    )
}

/// The trimmed stdout of one Git command in `repo_root`, or None when it fails,
/// prints nothing, or does not finish within core's Git deadline (a hung Git
/// would otherwise hold the partition planner forever).
fn git_line(repo_root: &Path, args: &[&str]) -> Option<String> {
    let mut command = prefrontal_base::worktree::core_git_command(repo_root);
    command.args(args);
    let output = prefrontal_base::worktree::run_core_git_command(command).ok()?;
    if !output.status.success() {
        return None;
    }
    let line = String::from_utf8(output.stdout).ok()?.trim().to_string();
    (!line.is_empty()).then_some(line)
}

fn frozen_includes(source: ConsultScopeSource<'_>) -> Vec<EvidenceIncludeRecord> {
    serde_json::from_str::<Vec<EvidenceIncludeRecord>>(source.evidence_includes_json)
        .unwrap_or_default()
        .into_iter()
        .filter(EvidenceIncludeRecord::is_frozen)
        .collect()
}

fn include_scope_file(include: EvidenceIncludeRecord) -> NamedScopeFile {
    NamedScopeFile {
        content_identity: format!("sha256:{}", include.sha256),
        path: include.path,
        bytes: include.bytes,
    }
}

/// The files the consult names: its `evidence.include` files and the files its
/// prompt mentions that exist at the pinned commit, sized as recorded at fire.
fn named_scope_files(source: ConsultScopeSource<'_>) -> Vec<NamedScopeFile> {
    let includes = frozen_includes(source).into_iter().map(include_scope_file);
    let mentioned = serde_json::from_str::<Value>(source.prompt_json)
        .ok()
        .and_then(|envelope| envelope.get("namedPaths").cloned())
        .and_then(|value| serde_json::from_value::<Vec<NamedPath>>(value).ok())
        .unwrap_or_default()
        .into_iter()
        .filter(|named| {
            matches!(
                named.mode,
                NamedPathMode::Whole
                    | NamedPathMode::Symbols
                    | NamedPathMode::Pointer
                    | NamedPathMode::Deferred
            )
        })
        .map(|named| NamedScopeFile {
            content_identity: format!("sha256:{}", named.sha256),
            path: named.path,
            bytes: named.bytes,
        });
    includes.chain(mentioned).collect()
}

#[cfg(test)]
#[path = "partition_scope_tests.rs"]
mod tests;
