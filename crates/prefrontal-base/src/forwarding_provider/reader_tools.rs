//! Checkout-bound, read-only repository history.
use serde_json::{json, Value};
use std::collections::HashMap;
use std::ffi::OsStr;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::tool_result_pages::ReaderOutcome;

mod fenced_read;
mod history_paths;

// Bound source reads independently of the model-visible page budget.
const BLOB_CAP: usize = 16 * 1024 * 1024;
const GIT_TIMEOUT: Duration = Duration::from_secs(20);
const READER_CALL_LIMIT: Duration = Duration::from_secs(120);
pub const NAMES: [&str; 2] = ["git_history", "read_json"];

fn check_reader_call() -> Result<(), String> {
    crate::call_keepalive::blocking::check().map_err(|error| error.to_string())
}

/// Blob identities already returned to the lead or any reader in one request.
#[derive(Default)]
pub struct HistoryReads {
    shown: Mutex<HashMap<String, (String, String)>>,
}

pub fn descriptor(name: &str) -> Value {
    let mut descriptor = descriptor_base(name);
    descriptor["schema"]["properties"]["offset"] = json!({
        "type": "integer", "minimum": 0,
        "description": "Where to continue a result that came back in pages: use the previous page's next, which repeats your arguments with this offset set."
    });
    if name == "git_history" {
        descriptor["description"] = format!("{} The exact token WORKTREE selects current disk bytes: show rev=WORKTREE requires a file path; diff with one WORKTREE side compares that side with a commit or index. An absolute path naming a linked worktree of this reader's repository, in path or in paths, selects that worktree and its own index, never the primary checkout; relative paths in the same call then resolve in that worktree, and absolute paths in two different checkouts are refused. Unrelated repositories are refused. In a sidekick task, path and paths must stay in the task's binding checkout; reading another checkout requires a separate task rooted there. A `Checkout:` line names the inspected checkout. Identical blobs are identified before the checkout line.", descriptor["description"].as_str().unwrap()).into();
    }
    descriptor
}

fn descriptor_base(name: &str) -> Value {
    if name == "read_json" {
        return json!({"name":name,"description":"Read and parse a JSON file in this checkout, including ignored evidence and minified plans. Returns the original numbered source followed by decoded, indented JSON. A result too large for one reply comes back as a JSON page: its text is part of the output above, and next holds the arguments for the following page. Join the pages' text in order. start_line and end_line count lines of that output, so keep citing the numbered source lines. A very long source line may span two pages. Refuses invalid JSON and files over 1 MiB; read-only, no commands or edits. Cite the original source line numbers, not the decoded presentation.","schema":{"type":"object","additionalProperties":false,"properties":{"path":{"type":"string"}},"required":["path"]}});
    }
    assert_eq!(name, "git_history");
    json!({"name":name,"description":"Read repository history: show a revision or rev:path, log with optional path, pickaxe (-S), grep and range, or diff from/to with optional paths and summary. The exact lowercase token `index` is reserved for staged content: diff from HEAD (or a commit) to index uses git diff --cached; diff from index to a commit reverses it. Exactly one diff side may be index. Read a staged file with show rev=index and path, or rev=index:path (git show :path); index alone cannot be shown or used in log. Case variants such as INDEX and index revision expressions are refused; to name a branch or tag called index, use its fully qualified ref (refs/heads/index or refs/tags/index). Ambiguous commit names are refused. A file at a revision or in the index comes back line-numbered like read, one `N: text` line per source line, 1-based; page a large file with startLine/endLine (inclusive). Output too large for one reply comes back as a JSON page: its text is part of the output, and next holds the arguments for the following page. A log page holds whole commits and other output breaks at line ends; only a single commit or line too large for one page is split, and that page says so. Diffs keep their hunk headers for positions. The checkout and index are read-only. Each git command times out after 20 s. Narrow paths, line range, revision range or count.","schema":{"type":"object","additionalProperties":false,"properties":{"op":{"type":"string","enum":["show","log","diff"]},"rev":{"type":"string"},"startLine":{"type":"integer","minimum":1,"description":"First line (1-based) of a file at a revision"},"endLine":{"type":"integer","minimum":1,"description":"Last line (1-based, inclusive) of a file at a revision"},"from":{"type":"string"},"to":{"type":"string"},"range":{"type":"string"},"path":{"type":"string"},"paths":{"type":"array","items":{"type":"string"}},"pickaxe":{"type":"string"},"grep":{"type":"string"},"count":{"type":"integer","minimum":1,"maximum":100},"summary":{"type":"boolean"}},"required":["op"]}})
}

fn string<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("{key} must be a string"))
}
fn fenced_path(root: &Path, value: &str) -> Result<(PathBuf, PathBuf), String> {
    crate::git_policy::positional(value.trim_start_matches("./"), "path")?;
    let checkout = root;
    let root = root.canonicalize().map_err(|e| e.to_string())?;
    let input = Path::new(value);
    let path = if input.is_absolute() {
        if let Ok(relative) = input.strip_prefix(checkout) {
            root.join(relative)
        } else {
            input.to_path_buf()
        }
    } else {
        root.join(input)
    };
    if path.components().any(|c| c == Component::ParentDir) || !path.starts_with(&root) {
        return Err("path outside reader checkout".into());
    }
    Ok((root, path))
}

fn fenced(root: &Path, value: &str) -> Result<PathBuf, String> {
    let (root, path) = fenced_path(root, value)?;
    let mut ancestor = path.as_path();
    while !ancestor.exists() {
        ancestor = ancestor.parent().ok_or("path outside reader checkout")?;
    }
    if !ancestor
        .canonicalize()
        .map_err(|e| e.to_string())?
        .starts_with(&root)
    {
        return Err("path outside reader checkout".into());
    }
    Ok(path)
}
fn relative(root: &Path, value: &str) -> Result<String, String> {
    let path = fenced(root, value)?;
    let root = root.canonicalize().map_err(|e| e.to_string())?;
    let relative = path
        .strip_prefix(root)
        .map_err(|e| e.to_string())?
        .to_string_lossy();
    Ok(if relative.is_empty() {
        ".".into()
    } else {
        prefrontal_process::git_relative_key(&relative).into_owned()
    })
}
fn git(root: &Path, args: &[String]) -> Result<String, String> {
    git_with_deadline(root, args, OsStr::new("git"), GIT_TIMEOUT)
}

fn git_with_deadline(
    root: &Path,
    args: &[String],
    executable: &OsStr,
    timeout: Duration,
) -> Result<String, String> {
    decode_git_output(git_bytes(root, args, executable, timeout, BLOB_CAP)?)
}

fn decode_git_output(bytes: Vec<u8>) -> Result<String, String> {
    if bytes.len() > BLOB_CAP {
        return Err("this history output is larger than git_history reads at once; narrow it with paths, a revision range or count".into());
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

/// Stderr is only a diagnostic: keep its first 4 KiB while draining the rest so a
/// chatty child never blocks on a full pipe and the git timeout stays unchanged.
const STDERR_CAP: usize = 4 * 1024;

fn timeout_message(timeout: Duration) -> String {
    format!(
        "git_history timed out after {} s; narrow path, range or count",
        timeout.as_secs_f64()
    )
}

fn git_separated(
    root: &Path,
    args: &[String],
    executable: &OsStr,
    timeout: Duration,
    cap: usize,
    stdin: Option<&[u8]>,
) -> Result<crate::bounded_process::SeparatedOutput, String> {
    check_reader_call()?;
    let args = args.iter().map(String::as_str).collect::<Vec<_>>();
    let command = crate::git_policy::command(root, executable, false, &args)?;
    #[cfg(test)]
    GIT_CHILDREN.with(|count| count.set(count.get() + 1));
    crate::bounded_process::run_bounded_output(
        command,
        stdin,
        Instant::now() + timeout,
        cap,
        STDERR_CAP,
    )
}

/// Runs git and returns at most `cap + 1` bytes of its stdout; a result longer than `cap` means
/// the output was cut and the process killed.
fn git_bytes(
    root: &Path,
    args: &[String],
    executable: &OsStr,
    timeout: Duration,
    cap: usize,
) -> Result<Vec<u8>, String> {
    let output = git_separated(root, args, executable, timeout, cap, None)?;
    if output.timed_out {
        return Err(timeout_message(timeout));
    }
    if output.stdout_overflowed {
        // `run_bounded_output` truncates to `cap`; callers detect overflow by `len() > cap`.
        let mut bytes = output.stdout;
        bytes.push(0);
        return Ok(bytes);
    }
    if !output.status.is_some_and(|status| status.success()) {
        return Err(git_stderr_message(&output.stderr));
    }
    Ok(output.stdout)
}

/// Git's first non-empty stderr line without `fatal: `, control characters or more than 300 chars.
fn git_stderr_message(stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let Some(line) = text.lines().map(str::trim).find(|line| !line.is_empty()) else {
        return "git exited without an error message".into();
    };
    let line = line.strip_prefix("fatal: ").unwrap_or(line);
    let cleaned: String = line.chars().filter(|c| !c.is_control()).take(300).collect();
    let cleaned = cleaned.trim();
    if cleaned.is_empty() {
        "git exited without an error message".into()
    } else {
        cleaned.to_owned()
    }
}

#[cfg(test)]
thread_local! {
    static GIT_CHILDREN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
fn refused_revision(rev: &str) -> String {
    format!("refused revision `{rev}`: expected a single ref or object with ancestry, peel, or reflog selectors")
}

/// Find the end of one revision before an embedded path or range separator.
/// Colons and double dots inside a selector belong to Git's revision grammar.
fn revision_prefix(value: &str) -> Result<usize, String> {
    crate::git_policy::positional(value, "ref")?;
    let base_end = value
        .char_indices()
        .find(|&(i, c)| {
            matches!(c, '~' | '^' | ':')
                || value[i..].starts_with("@{")
                || value[i..].starts_with("..")
        })
        .map_or(value.len(), |(i, _)| i);
    let base = &value[..base_end];
    if base.is_empty()
        || base
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || "\\?*[{".contains(c) || c == '}')
    {
        return Err(refused_revision(value));
    }
    let mut end = base_end;
    while end < value.len() {
        let rest = &value[end..];
        if rest.starts_with(':') || rest.starts_with("..") {
            break;
        }
        if rest.starts_with("^{") || rest.starts_with("@{") {
            let close = rest.find('}').ok_or_else(|| refused_revision(value))?;
            let selector = &rest[2..close];
            let allowed = if rest.starts_with("^{") {
                matches!(selector, "" | "commit" | "tree" | "tag" | "blob" | "object")
                    || selector.starts_with('/')
            } else {
                !selector.is_empty()
            };
            if !allowed || selector.chars().any(char::is_control) {
                return Err(refused_revision(value));
            }
            end += close + 1;
        } else if rest.starts_with(['~', '^']) {
            end += 1;
            while value.as_bytes().get(end).is_some_and(u8::is_ascii_digit) {
                end += 1;
            }
        } else {
            // In particular, ^@, ^!, and ^- expand to revision sets, not one object.
            return Err(refused_revision(value));
        }
    }
    Ok(end)
}

fn check_revision_syntax(rev: &str) -> Result<(), String> {
    if revision_prefix(rev)? != rev.len() {
        return Err(refused_revision(rev));
    }
    Ok(())
}

fn split_revision_path(value: &str) -> Result<(&str, Option<&str>), String> {
    let end = revision_prefix(value)?;
    match &value[end..] {
        "" => Ok((value, None)),
        rest if rest.starts_with(':') => Ok((&value[..end], Some(&rest[1..]))),
        _ => Err(refused_revision(value)),
    }
}

fn split_revision_range(range: &str) -> Result<(&str, &str), String> {
    let refused = || {
        format!("refused range `{range}`: expected from..to; symmetric three-dot ranges are not supported")
    };
    let end = revision_prefix(range).map_err(|_| refused())?;
    let to = range[end..]
        .strip_prefix("..")
        .filter(|to| !to.starts_with('.'))
        .ok_or_else(refused)?;
    check_revision_syntax(to).map_err(|_| refused())?;
    Ok((&range[..end], to))
}

fn revision_args(rev: &str) -> Vec<String> {
    vec![
        "rev-parse".into(),
        "--verify".into(),
        "--end-of-options".into(),
        format!("{rev}^{{commit}}"),
    ]
}
fn revision(root: &Path, rev: &str) -> Result<String, String> {
    check_revision_syntax(rev)?;
    let output = git_separated(
        root,
        &revision_args(rev),
        OsStr::new("git"),
        GIT_TIMEOUT,
        BLOB_CAP,
        None,
    )?;
    if output.timed_out {
        return Err(timeout_message(GIT_TIMEOUT));
    }
    if output.status.is_some_and(|status| status.success()) && !output.stdout_overflowed {
        return decode_git_output(output.stdout).map(|s| s.trim().to_owned());
    }
    // Distinguish a revision that does not exist from an object that cannot be a commit.
    let probe_args = [
        "cat-file".into(),
        "-t".into(),
        "--end-of-options".into(),
        rev.into(),
    ];
    let probe = git_separated(
        root,
        &probe_args,
        OsStr::new("git"),
        GIT_TIMEOUT,
        BLOB_CAP,
        None,
    )?;
    if probe.timed_out {
        return Err(timeout_message(GIT_TIMEOUT));
    }
    if !probe.status.is_some_and(|status| status.success()) {
        return Err(unknown_revision_error(root, rev));
    }
    Err(git_stderr_message(&output.stderr))
}

/// Staged content is not a commit. Keep its spelling distinct from Git ref
/// lookup, including refs that happen to be named index.
fn is_index(rev: &str) -> Result<bool, String> {
    if rev == "index" {
        return Ok(true);
    }
    let base = rev.split(['~', '^']).next().unwrap_or(rev);
    let base = base.split("@{").next().unwrap_or(base);
    if base.eq_ignore_ascii_case("index") {
        return Err(format!(
            "ambiguous index spelling `{rev}`; use exact lowercase `index` for staged content or a fully qualified ref for a commit"
        ));
    }
    Ok(false)
}

fn history_commit(root: &Path, rev: &str) -> Result<String, String> {
    if is_index(rev)? {
        return Err(
            "index is staged content, not a commit; use it in diff or show with a path".into(),
        );
    }
    citation_revision(root, rev)
}

fn check_revision(root: &Path, rev: &str) -> Result<(), String> {
    check_revision_syntax(rev)?;
    let base = rev.split(['~', '^']).next().unwrap_or(rev);
    let base = base.split("@{").next().unwrap_or(base);
    let hex = base.len() >= 4 && base.bytes().all(|b| b.is_ascii_hexdigit());
    if hex {
        let objects = git(
            root,
            &["rev-parse".into(), format!("--disambiguate={base}")],
        )?;
        if objects.lines().count() > 1 {
            return Err(format!("ambiguous revision `{rev}`"));
        }
        let candidates = [
            format!("refs/{base}"),
            format!("refs/tags/{base}"),
            format!("refs/heads/{base}"),
            format!("refs/remotes/{base}"),
            format!("refs/remotes/{base}/HEAD"),
        ];
        let mut args = vec![
            "for-each-ref".into(),
            "--format=%(refname)".into(),
            "--".into(),
        ];
        args.extend(candidates.iter().cloned());
        let refs = git(root, &args)?;
        let names = refs
            .lines()
            .filter(|name| candidates.iter().any(|candidate| candidate == name))
            .count();
        if names + objects.lines().count() > 1 {
            return Err(format!("ambiguous revision `{rev}`"));
        }
    } else {
        let symbolic_args = [
            "rev-parse".into(),
            "--symbolic-full-name".into(),
            "--verify".into(),
            "--end-of-options".into(),
            base.into(),
        ];
        let symbolic = git_separated(
            root,
            &symbolic_args,
            OsStr::new("git"),
            GIT_TIMEOUT,
            BLOB_CAP,
            None,
        )?;
        if symbolic.timed_out {
            return Err(timeout_message(GIT_TIMEOUT));
        }
        let stderr = String::from_utf8_lossy(&symbolic.stderr);
        let stdout_empty = String::from_utf8_lossy(&symbolic.stdout).trim().is_empty();
        let ok = symbolic.status.is_some_and(|status| status.success());
        // Git prints an ambiguity diagnostic to stderr when a branch and tag share a name;
        // its symbolic stdout can then be empty even though the exit code is zero.
        if stderr.contains("ambiguous") || (ok && stdout_empty) {
            return Err(format!("ambiguous revision `{rev}`"));
        }
        if !ok {
            return Err(unknown_revision_error(root, rev));
        }
    }
    Ok(())
}

/// Name the missing revision and, for branch-like names, say whether `origin/<branch>` exists.
fn unknown_revision_error(root: &Path, rev: &str) -> String {
    let base = rev.split(['~', '^', ':']).next().unwrap_or(rev);
    let base = base.split("@{").next().unwrap_or(base);
    let hex = base.len() >= 4 && base.bytes().all(|b| b.is_ascii_hexdigit());
    let branch_like = !base.is_empty()
        && !hex
        && base != "HEAD"
        && !base.starts_with("refs/")
        && !base.starts_with("origin/")
        && !base.ends_with("_HEAD");
    let mut message = format!("this checkout has no revision `{rev}`");
    if branch_like {
        let full = format!("refs/remotes/origin/{base}");
        let exists = git(
            root,
            &[
                "for-each-ref".into(),
                "--format=%(refname)".into(),
                "--".into(),
                full.clone(),
            ],
        )
        .map(|refs| refs.lines().any(|line| line == full))
        .unwrap_or(false);
        if exists {
            message.push_str(&format!("; `origin/{base}` exists"));
        } else {
            message.push_str(&format!("; `origin/{base}` does not exist"));
        }
    }
    message
}

/// Resolve a citation pin without Git's usual best-effort choice between an
/// identically named branch and tag. The reader and validator share this SHA.
pub fn citation_revision(root: &Path, rev: &str) -> Result<String, String> {
    check_revision(root, rev)?;
    revision(root, rev)
}

/// List full refnames for branches, remote branches and tags that resolve to commits.
/// Full refnames never start with `-` and are never ambiguous between a branch and a tag.
fn all_commit_refs(root: &Path) -> Result<Vec<String>, String> {
    let refs = git(
        root,
        &[
            "for-each-ref".into(),
            "--format=%(refname)".into(),
            "--".into(),
            "refs/heads".into(),
            "refs/remotes".into(),
            "refs/tags".into(),
        ],
    )?;
    let mut names: Vec<String> = refs
        .lines()
        .filter(|name| name.starts_with("refs/"))
        .map(str::to_owned)
        .collect();
    names.sort();
    names.dedup();
    if names.is_empty() {
        return Ok(names);
    }
    // Keep only refs that reach a commit, checked in one batch: git log refuses the whole
    // call when a single ref names a missing object.
    let mut query = String::new();
    for name in &names {
        query.push_str(name);
        query.push_str("^{commit}\n");
    }
    let args = [
        "cat-file".to_owned(),
        "--batch-check=%(objecttype)".to_owned(),
    ];
    let output = git_separated(
        root,
        &args,
        OsStr::new("git"),
        GIT_TIMEOUT,
        BLOB_CAP,
        Some(query.as_bytes()),
    )?;
    if output.timed_out {
        return Err(timeout_message(GIT_TIMEOUT));
    }
    if output.stdout_overflowed || !output.status.is_some_and(|status| status.success()) {
        return Err(git_stderr_message(&output.stderr));
    }
    let kinds = decode_git_output(output.stdout)?;
    Ok(names
        .into_iter()
        .zip(kinds.lines())
        .filter(|(_, kind)| *kind == "commit")
        .map(|(name, _)| name)
        .collect())
}

fn missing_path_error(root: &Path, named_path: &str, rev: &str, rel_path: &str) -> String {
    let mut message = format!("`{named_path}` doesn't exist at `{rev}`");
    if root.join(rel_path).is_file() {
        let committed = git(
            root,
            &[
                "ls-tree".into(),
                "-z".into(),
                "--name-only".into(),
                "HEAD".into(),
                "--".into(),
                rel_path.to_owned(),
            ],
        )
        .map(|out| !out.is_empty())
        .unwrap_or(false);
        if !committed {
            message
                .push_str(": it exists in the working tree but isn't committed; read it with read");
        }
    }
    message
}

fn optional_str<'a>(v: &'a Value, key: &str) -> Result<Option<&'a str>, String> {
    match v.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .map(Some)
            .ok_or_else(|| format!("{key} must be a string")),
    }
}

fn bounded_pickaxe(root: &Path, args: &[String], start_refs: &[String]) -> Result<String, String> {
    let mut rev_list_args: Vec<String> = vec![
        "rev-list".into(),
        "--max-count=1000".into(),
        "--end-of-options".into(),
    ];
    if start_refs.is_empty() {
        rev_list_args.push("HEAD".into());
    } else {
        rev_list_args.extend(start_refs.iter().cloned());
    }
    rev_list_args.push("--".into());
    let commits = git(root, &rev_list_args)?;
    // A single excluded ancestor can leave other sides of merges unbounded.
    // Supply exactly the selected commits, without walking their parents.
    let mut args: Vec<_> = args.iter().map(String::as_str).collect();
    // Older Git versions re-enable walking when they read the count option.
    let fence = args
        .iter()
        .position(|arg| *arg == "--end-of-options")
        .unwrap();
    args.splice(fence..fence, ["--no-walk=unsorted", "--stdin"]);
    let command = crate::git_policy::command(root, OsStr::new("git"), false, &args)?;
    let output = crate::bounded_process::run_bounded_output(
        command,
        Some(commits.as_bytes()),
        Instant::now() + GIT_TIMEOUT,
        BLOB_CAP,
        STDERR_CAP,
    )?;
    if output.timed_out {
        return Err("git_history timed out after 20 s; narrow path, range or count".into());
    }
    if output.stdout_overflowed {
        return Err("this history output is larger than git_history reads at once; narrow it with paths, a revision range or count".into());
    }
    if !output.status.is_some_and(|status| status.success()) {
        return Err(git_stderr_message(&output.stderr));
    }
    let log = decode_git_output(output.stdout)?;
    Ok(format!(
        "Searched only the newest 1,000 commits. To search older history, give a path or a revision range.\n{log}"
    ))
}

/// Leading sentences saying what was read or filled in, and the reply body after `Checkout:`.
type HistoryOutput = (Vec<String>, String);

fn history(root: &Path, v: &Value, reads: &HistoryReads) -> Result<HistoryOutput, String> {
    let op = string(v, "op")?;
    let requested_range = line_range(v)?;
    let line_range_notice =
        "startLine and endLine only apply to one file; this is the whole change.";
    let mut notices: Vec<String> = Vec::new();
    let mut args: Vec<String> = vec![
        op.into(),
        "--no-ext-diff".into(),
        "--no-textconv".into(),
        "--no-color".into(),
    ];
    // The two sides of a diff; `None` for show and log.
    let mut sides: Option<[DiffSide; 2]> = None;
    let mut diff_labels: Option<(String, String)> = None;
    let mut log_revisions: Vec<String> = Vec::new();
    let mut all_refs_range = false;
    let mut all_refs: Vec<String> = Vec::new();
    let mut show_pathspec: Option<String> = None;
    match op {
        "show" => {
            let raw_rev = match optional_str(v, "rev")? {
                Some(rev) => rev.to_owned(),
                None => {
                    let mut chosen: Option<String> = None;
                    for field in ["from", "range"] {
                        let Some(candidate) = optional_str(v, field)? else {
                            continue;
                        };
                        crate::git_policy::positional(candidate, field)?;
                        if candidate.contains("...") {
                            return Err(format!(
                                "refused range `{candidate}`: symmetric three-dot ranges are not supported"
                            ));
                        }
                        if candidate.chars().any(|c| matches!(c, '*' | '?' | '[')) {
                            return Err(refused_revision(candidate));
                        }
                        if split_revision_path(candidate).is_ok() {
                            notices.push(format!(
                                "Showing {candidate} from {field}, because the call named no revision."
                            ));
                            chosen = Some(candidate.to_owned());
                            break;
                        }
                    }
                    match chosen {
                        Some(chosen) => chosen,
                        None => {
                            notices
                                .push("Showing HEAD, because the call named no revision.".into());
                            "HEAD".to_owned()
                        }
                    }
                }
            };
            let (rev, embedded) = split_revision_path(&raw_rev)?;
            let mut path: Option<String> = embedded
                .map(str::to_owned)
                .or_else(|| v.get("path").and_then(Value::as_str).map(str::to_owned));
            if path.is_none() && requested_range.is_some() {
                if let Some(paths) = v.get("paths").and_then(Value::as_array) {
                    if paths.len() == 1 {
                        let single = paths[0].as_str().ok_or("paths must be strings")?;
                        notices.push(format!(
                            "Reading {single} from the single paths entry, because the call named no path with startLine or endLine."
                        ));
                        path = Some(single.to_owned());
                    }
                }
            }
            if rev == "WORKTREE" {
                let path = path
                    .as_deref()
                    .ok_or("show WORKTREE requires a file path")?;
                let file = fenced_read::FencedRead::new(root, path)?.open()?;
                let mut bytes = Vec::new();
                file.take((BLOB_CAP + 1) as u64)
                    .read_to_end(&mut bytes)
                    .map_err(|e| e.to_string())?;
                if bytes.len() > BLOB_CAP {
                    return Err("working-tree file exceeds read cap".into());
                }
                let text = numbered(
                    std::str::from_utf8(&bytes).map_err(|e| e.to_string())?,
                    path,
                    requested_range,
                )?;
                return Ok((notices, text));
            }
            let indexed = is_index(rev)?;
            let id = if indexed {
                if path.is_none() {
                    return Err("show index requires a file path".into());
                }
                String::new()
            } else {
                crate::git_policy::positional(rev, "ref")?;
                if path.is_some() && object_type(root, rev).as_deref() == Ok("tree") {
                    check_revision(root, rev)?;
                    git(
                        root,
                        &[
                            "rev-parse".into(),
                            "--verify".into(),
                            "--end-of-options".into(),
                            format!("{rev}^{{tree}}"),
                        ],
                    )?
                    .trim()
                    .to_owned()
                } else {
                    history_commit(root, rev)?
                }
            };
            if let Some(named_path) = path.as_deref() {
                let mut rel_path = relative(root, named_path)?;
                if rel_path == "./" {
                    rel_path = ".".into();
                }
                let root_folder = !indexed && rel_path == ".";
                let object = if root_folder {
                    id.clone()
                } else if indexed {
                    format!(":{rel_path}")
                } else {
                    format!("{id}:{rel_path}")
                };
                let kind = if root_folder {
                    Some("tree".to_owned())
                } else {
                    object_type(root, &object).ok()
                };
                match kind.as_deref() {
                    Some("blob") => {
                        let (file_notices, text) = file_at_revision(
                            root,
                            args,
                            object,
                            rev,
                            &rel_path,
                            requested_range,
                            reads,
                        )?;
                        notices.extend(file_notices);
                        return Ok((notices, text));
                    }
                    Some("tree") if !indexed => {
                        if requested_range.is_some() {
                            notices.push(line_range_notice.into());
                        }
                        notices.push(format!(
                            "Showing the commit limited to folder {named_path}, because that path is a folder, not a file."
                        ));
                        args.extend(["--stat".into(), "--end-of-options".into(), id]);
                        show_pathspec = Some(rel_path);
                    }
                    _ if indexed => {
                        if kind.is_none() {
                            return Err(missing_path_error(root, named_path, rev, &rel_path));
                        }
                        return Err("show index requires a staged file, not a tree".into());
                    }
                    _ => {
                        if kind.is_none() {
                            return Err(missing_path_error(root, named_path, rev, &rel_path));
                        }
                        if requested_range.is_some() {
                            notices.push(line_range_notice.into());
                        }
                        args.extend(["--end-of-options".into(), object]);
                    }
                }
            } else {
                if requested_range.is_some() {
                    notices.push(line_range_notice.into());
                }
                args.extend(["--stat".into(), "--end-of-options".into(), id]);
            }
        }
        "log" => {
            if requested_range.is_some() {
                notices.push(line_range_notice.into());
            }
            args.push(format!(
                "-{}",
                v.get("count")
                    .and_then(Value::as_u64)
                    .unwrap_or(20)
                    .clamp(1, 100)
            ));
            if let Some(s) = v.get("pickaxe").and_then(Value::as_str) {
                args.push(format!("-S{s}"));
            }
            if let Some(s) = v.get("grep").and_then(Value::as_str) {
                args.push(format!("--grep={s}"));
            }
            args.push("--end-of-options".into());
            if let Some(range) = optional_str(v, "range")? {
                if range == "--all" {
                    all_refs_range = true;
                    all_refs = all_commit_refs(root)?;
                    log_revisions = all_refs.clone();
                } else if check_revision_syntax(range).is_ok() {
                    log_revisions.push(history_commit(root, range)?);
                } else {
                    let (a, b) = split_revision_range(range)?;
                    log_revisions.push(format!(
                        "{}..{}",
                        history_commit(root, a)?,
                        history_commit(root, b)?
                    ));
                }
            }
        }
        "diff" => {
            if requested_range.is_some() {
                notices.push(line_range_notice.into());
            }
            if v.get("summary").and_then(Value::as_bool).unwrap_or(false) {
                args.push("--stat".into());
            }
            let rev_only = optional_str(v, "rev")?;
            let from_opt = optional_str(v, "from")?;
            let to_opt = optional_str(v, "to")?;
            if let Some(rev) = rev_only {
                if from_opt.is_some() || to_opt.is_some() {
                    return Err("pass either rev or from/to for diff, not both".into());
                }
                let to_id = history_commit(root, rev)?;
                if let Ok(from_id) = revision(root, &format!("{to_id}~1")) {
                    notices.push(format!(
                        "Showing {rev}'s own change from {rev}^ to {rev}, because only rev was named."
                    ));
                    args.extend(["--end-of-options".into(), from_id.clone(), to_id.clone()]);
                    sides = Some([DiffSide::Commit(from_id), DiffSide::Commit(to_id)]);
                    diff_labels = Some((format!("{rev}^"), rev.to_owned()));
                } else {
                    // A root commit has no parent; its own change is empty tree to commit.
                    let empty_tree = if to_id.len() == 64 {
                        "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321"
                    } else {
                        "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
                    };
                    notices.push(format!(
                        "Showing root commit {rev} from the empty tree, because only rev was named."
                    ));
                    args.extend([
                        "--end-of-options".into(),
                        empty_tree.to_owned(),
                        to_id.clone(),
                    ]);
                    sides = Some([
                        DiffSide::Commit(empty_tree.to_owned()),
                        DiffSide::Commit(to_id),
                    ]);
                    diff_labels = Some(("the empty tree".into(), rev.to_owned()));
                }
            } else {
                match (from_opt, to_opt) {
                    (None, None) => notices.push(
                        "Diffing from HEAD to WORKTREE, because the call named neither from nor to."
                            .into(),
                    ),
                    (None, Some(to)) => notices.push(format!(
                        "Diffing from HEAD to {to}, because the call named no from."
                    )),
                    (Some(from), None) => notices.push(format!(
                        "Diffing from {from} to WORKTREE, because the call named no to."
                    )),
                    (Some(_), Some(_)) => {}
                }
                let from = from_opt.unwrap_or("HEAD");
                let to = to_opt.unwrap_or("WORKTREE");
                diff_labels = Some((from.to_owned(), to.to_owned()));
                if from == "WORKTREE" || to == "WORKTREE" {
                    if from == to {
                        return Err("exactly one diff side may be WORKTREE".into());
                    }
                    let other = if from == "WORKTREE" {
                        args.push("-R".into());
                        to
                    } else {
                        from
                    };
                    args.push("--end-of-options".into());
                    let other_side = if is_index(other)? {
                        DiffSide::Index
                    } else {
                        let id = history_commit(root, other)?;
                        args.push(id.clone());
                        DiffSide::Commit(id)
                    };
                    sides = Some(if from == "WORKTREE" {
                        [DiffSide::Worktree, other_side]
                    } else {
                        [other_side, DiffSide::Worktree]
                    });
                } else {
                    match (is_index(from)?, is_index(to)?) {
                        (true, true) => return Err("exactly one diff side may be index".into()),
                        (from_index, to_index) if from_index || to_index => {
                            args.push("--cached".into());
                            if from_index {
                                args.push("-R".into());
                            }
                            let id = history_commit(root, if from_index { to } else { from })?;
                            args.extend(["--end-of-options".into(), id.clone()]);
                            sides = Some(if from_index {
                                [DiffSide::Index, DiffSide::Commit(id)]
                            } else {
                                [DiffSide::Commit(id), DiffSide::Index]
                            });
                        }
                        _ => {
                            let (from_id, to_id) =
                                (history_commit(root, from)?, history_commit(root, to)?);
                            args.extend([
                                "--end-of-options".into(),
                                from_id.clone(),
                                to_id.clone(),
                            ]);
                            sides = Some([DiffSide::Commit(from_id), DiffSide::Commit(to_id)]);
                        }
                    }
                }
            }
        }
        _ => return Err("unsupported history operation".into()),
    }
    let mut pathspecs = Vec::new();
    if op != "show" {
        if let Some(path) = v.get("path").and_then(Value::as_str) {
            pathspecs.push((path, relative(root, path)?));
        }
    }
    if let Some(paths) = v.get("paths").and_then(Value::as_array) {
        for path in paths {
            let path = path.as_str().ok_or("paths must be strings")?;
            pathspecs.push((path, relative(root, path)?));
        }
    }
    let has_range = v.get("range").is_some_and(|range| !range.is_null());
    let use_bounded_pickaxe = op == "log"
        && v["pickaxe"].is_string()
        && pathspecs.is_empty()
        && (!has_range || all_refs_range);
    if !use_bounded_pickaxe {
        args.extend(log_revisions);
    }
    args.push("--".into());
    if let Some(folder) = show_pathspec {
        args.push(folder);
    }
    args.extend(pathspecs.iter().map(|(_, relative)| relative.clone()));
    let Some(sides) = sides else {
        if use_bounded_pickaxe {
            return bounded_pickaxe(root, &args, &all_refs).map(|log| (notices, log));
        }
        return git(root, &args).map(|text| (notices, text));
    };
    let (from, to) = diff_labels.unwrap_or_else(|| ("HEAD".into(), "WORKTREE".into()));
    // A path that exists on neither side would diff to nothing, which reads
    // as "unchanged" when the reader actually asked the wrong checkout.
    if let Some(named) = history_paths::missing(root, &sides, &pathspecs)? {
        return Err(format!(
            "path {named} exists at neither {} nor {} in checkout {}; check the path, or name the checkout it belongs to with an absolute path",
            side_label(&from),
            side_label(&to),
            root.display()
        ));
    }
    let diff = git(root, &args)?;
    if diff.trim().is_empty() {
        return Ok((
            notices,
            format!(
                "No differences between {} and {} in {}{}.",
                side_label(&from),
                side_label(&to),
                root.display(),
                if pathspecs.is_empty() {
                    ""
                } else {
                    " for the given paths"
                }
            ),
        ));
    }
    if pathspecs.len() > 1 {
        let unchanged = history_paths::unchanged(root, args, &pathspecs)?;
        if !unchanged.is_empty() {
            return Ok((
                notices,
                format!(
                    "{diff}{}No differences between {} and {} for: {}.\n",
                    if diff.ends_with('\n') { "" } else { "\n" },
                    side_label(&from),
                    side_label(&to),
                    unchanged.join(", ")
                ),
            ));
        }
    }
    Ok((notices, diff))
}

/// One side of a diff, for checking that a requested path exists there.
enum DiffSide {
    Commit(String),
    Index,
    Worktree,
}

/// How a reply names a diff side the reader passed as from or to.
fn side_label(side: &str) -> String {
    match side {
        "index" => "the index".into(),
        "WORKTREE" => "the working tree".into(),
        rev => rev.into(),
    }
}

fn object_type(root: &Path, object: &str) -> Result<String, String> {
    let args = ["cat-file", "-t", "--end-of-options", object].map(String::from);
    git(root, &args).map(|s| s.trim().to_owned())
}

/// Inclusive 1-based line bounds; `None` when the reader asked for neither.
type LineRange = Option<(usize, Option<usize>)>;

fn line_range(v: &Value) -> Result<LineRange, String> {
    let bound = |key: &str| -> Result<Option<usize>, String> {
        match v.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(value) => match value.as_u64() {
                Some(n) if n >= 1 => Ok(Some(n as usize)),
                _ => Err(format!("{key} must be an integer of at least 1")),
            },
        }
    };
    let (start, end) = (bound("startLine")?, bound("endLine")?);
    if start.is_none() && end.is_none() {
        return Ok(None);
    }
    let start = start.unwrap_or(1);
    if end.is_some_and(|end| end < start) {
        return Err("endLine must not be before startLine".into());
    }
    Ok(Some((start, end)))
}

fn file_at_revision(
    root: &Path,
    mut args: Vec<String>,
    object: String,
    rev: &str,
    path: &str,
    range: LineRange,
    reads: &HistoryReads,
) -> Result<(Vec<String>, String), String> {
    let blob = git(
        root,
        &[
            "rev-parse".into(),
            "--verify".into(),
            "--end-of-options".into(),
            object.clone(),
        ],
    )?;
    args.extend(["--end-of-options".into(), object, "--".into()]);
    let bytes = git_bytes(root, &args, OsStr::new("git"), GIT_TIMEOUT, BLOB_CAP)?;
    if bytes.len() > BLOB_CAP {
        return Err("file at revision is larger than 16 MiB; read it from the checkout or narrow with log/diff".into());
    }
    let text = numbered(&String::from_utf8_lossy(&bytes), path, range)?;
    let mut notices = Vec::new();
    if checkout_matches(root, path, &bytes) {
        notices.push(format!(
            "Same as the checkout's copy of {path}; read it there."
        ));
    }
    let mut shown = reads.shown.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((earlier_rev, earlier_path)) = shown.get(blob.trim()) {
        if earlier_rev != rev {
            notices.push(format!(
                "Same content as {earlier_rev}:{earlier_path}, shown earlier in this request."
            ));
        }
    } else {
        shown.insert(blob.trim().to_owned(), (rev.to_owned(), path.to_owned()));
    }
    Ok((notices, text))
}

/// Compare raw bytes, not Git's filtered view: a checkout read returns disk bytes.
fn checkout_matches(root: &Path, path: &str, bytes: &[u8]) -> bool {
    let Ok(mut file) = fenced_read::FencedRead::new(root, path).and_then(|read| read.open()) else {
        return false;
    };
    let mut buffer = [0; 8192];
    for chunk in bytes.chunks(buffer.len()) {
        let got = &mut buffer[..chunk.len()];
        if check_reader_call().is_err() || file.read_exact(got).is_err() || got != chunk {
            return false;
        }
    }
    matches!(file.read(&mut buffer[..1]), Ok(0))
}

/// Formats file text the way the reader's `read` tool does: one `N: text` line per source line,
/// 1-based, numbers right-aligned to the widest number shown, so citations at a revision use the
/// same coordinates as citations in the working tree. `page_result` pages
/// this presentation after all numbering and headers have been added.
fn numbered(text: &str, path: &str, range: LineRange) -> Result<String, String> {
    numbered_range(text, path, range)
}

fn numbered_range(text: &str, _path: &str, range: LineRange) -> Result<String, String> {
    let lines: Vec<&str> = text.lines().collect();
    let total = lines.len();
    let (start, end) = range.unwrap_or((1, None));
    if total == 0 {
        return if start == 1 {
            Ok(String::new())
        } else {
            Err(format!(
                "startLine {start} is past the end of the file (0 lines)"
            ))
        };
    }
    if start > total {
        return Err(format!(
            "startLine {start} is past the end of the file ({total} lines)"
        ));
    }
    let end = end.map_or(total, |end| end.min(total));
    let width = end.to_string().len();
    let mut out = String::new();
    for (index, line) in lines[start - 1..end].iter().enumerate() {
        let number = start + index;
        let row = format!("{number:>width$}: {line}\n");
        out.push_str(&row);
    }
    Ok(out)
}

pub fn execute(root: &Path, name: &str, v: &Value) -> Result<ReaderOutcome, ReaderOutcome> {
    execute_paged(root, name, v, ReaderScope::Route)
}

/// Which directory a reader call may see: the project folder the daemon
/// stamped on the caller's route (`Route`), the checkout a sidekick request
/// was admitted to read (`Bound`), or a folder a worker's launch granted it
/// with `allow_paths` (`LaunchGrant`).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ReaderScope {
    Route,
    Bound,
    LaunchGrant,
}

/// One budget covers blocking-pool queue time and all Git commands in the read.
/// Dropping the call cancels the queued job or the active process group.
pub async fn execute_tool_call(
    store: std::sync::Arc<prefrontal_core_store::AlfonsoCoreStore>,
    root: PathBuf,
    name: String,
    args: Value,
    scope: ReaderScope,
    keepalive: Option<std::sync::Arc<dyn crate::call_keepalive::Keepalive>>,
) -> Result<ReaderOutcome, ReaderOutcome> {
    use crate::call_keepalive::blocking::{self, Failure};
    blocking::run(READER_CALL_LIMIT, keepalive, move || {
        check_reader_call()?;
        let worker = if name == "git_history" {
            reader_worker(&store, &root).map_err(ReaderOutcome::from)?
        } else {
            None
        };
        crate::git_policy::worker::with_worker(worker, || execute_paged(&root, &name, &args, scope))
    })
    .await
    .map_err(|error| {
        ReaderOutcome::from(match error {
            Failure::Deadline => {
                "reader_tool_timeout: the repository read didn't finish within its 120-second limit and was stopped. Read a smaller range or a narrower path."
                    .to_string()
            }
            Failure::Join(error) => error.to_string(),
        })
    })?
}

fn reader_worker(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    root: &Path,
) -> Result<Option<crate::git_policy::worker::WorkerGit>, String> {
    let owners = store
        .worktree_reclaim_path_owners(root)
        .map_err(|e| e.to_string())?;
    let Some(owner) = owners.first() else {
        return Ok(None);
    };
    let worktree = crate::worktree::task_checkout::parse_worktree(owner)
        .ok_or("cannot read the owning task's Git worktree record")?;
    crate::git_policy::worker::WorkerGit::from_task(&worktree, &owner.background_task_id).map(Some)
}

fn execute_paged(
    root: &Path,
    name: &str,
    args: &Value,
    scope: ReaderScope,
) -> Result<ReaderOutcome, ReaderOutcome> {
    match execute_uncapped(root, name, args, &HistoryReads::default(), scope) {
        Ok(text) => page_result(name, args, text).map_err(Into::into),
        Err(error) => Err(page_result(name, args, error).unwrap_or_else(Into::into)),
    }
}

fn page_result(name: &str, args: &Value, result: String) -> Result<ReaderOutcome, String> {
    let offset = crate::tool_result_pages::offset(args)?;
    // Git's default log records begin with an unindented commit header. Never
    // split a normal record merely because one more record would overflow.
    let entries = if name == "git_history" && args["op"] == "log" {
        result
            .match_indices("\ncommit ")
            .map(|(i, _)| i + 1)
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    crate::tool_result_pages::render(&result, offset, &entries, |end| {
        let mut next = args.clone();
        next["offset"] = json!(end);
        next
    })
}

fn execute_uncapped(
    root: &Path,
    name: &str,
    v: &Value,
    reads: &HistoryReads,
    scope: ReaderScope,
) -> Result<String, String> {
    if name == "read_json" {
        const JSON_CAP: usize = 1024 * 1024;
        let file = fenced_read::FencedRead::new(root, string(v, "path")?)?.open()?;
        let mut bytes = Vec::new();
        let mut file = file.take((JSON_CAP + 1) as u64);
        let mut buffer = [0; 16_384];
        loop {
            check_reader_call()?;
            let n = file.read(&mut buffer).map_err(|e| e.to_string())?;
            if n == 0 {
                break;
            }
            bytes.extend_from_slice(&buffer[..n]);
        }
        if bytes.len() > JSON_CAP {
            return Err("JSON file exceeds 1 MiB; request a smaller evidence file".into());
        }
        let decoded: Value =
            serde_json::from_slice(&bytes).map_err(|e| format!("invalid JSON: {e}"))?;
        let raw = std::str::from_utf8(&bytes).map_err(|e| e.to_string())?;
        let numbered = raw
            .lines()
            .enumerate()
            .map(|(i, line)| format!("{}: {line}\n", i + 1))
            .collect::<String>();
        let output = format!(
            "{numbered}\nDecoded JSON (presentation only; cite original lines above):\n{}",
            serde_json::to_string_pretty(&decoded).map_err(|e| e.to_string())?
        );
        return Ok(output);
    }
    if name != "git_history" {
        return Err("unknown history tool".into());
    }
    // Git history can include the whole tree even when invoked below the checkout root.
    if scope == ReaderScope::LaunchGrant {
        let top = git(root, &["rev-parse".into(), "--show-toplevel".into()]);
        let checkout = top
            .ok()
            .and_then(|path| Path::new(path.trim()).canonicalize().ok());
        if checkout.is_none() || checkout != root.canonicalize().ok() {
            return Err(
                "Git history needs this task's root to be the top of the checkout: the launch approved only a folder inside it, and history covers the whole repository. Nothing was read."
                    .into(),
            );
        }
    }
    let (root, input) = history_scope_inner(root, v, scope != ReaderScope::Route)?;
    // A reader that can name several checkouts must see which one answered,
    // or an empty or refused read of the wrong checkout looks like a fact
    // about the one it meant.
    let header = format!("Checkout: {}\n", root.display());
    history(&root, &input, reads)
        .map(|(notices, body)| {
            let mut prefix = String::new();
            for notice in notices {
                prefix.push_str(&notice);
                prefix.push('\n');
            }
            format!("{prefix}{header}{body}")
        })
        .map_err(|error| header + &error)
}

/// An absolute linked-worktree path is a checkout selection, not a pathspec in
/// the primary checkout. Git's shared-directory identity proves project ownership.
/// `path` and every entry of `paths` select alike; one call reads one checkout,
/// so absolute paths in two different checkouts are refused. Relative paths
/// resolve against the selected checkout.
pub fn history_scope(root: &Path, input: &Value) -> Result<(PathBuf, Value), String> {
    history_scope_inner(root, input, false)
}

fn history_scope_inner(
    root: &Path,
    input: &Value,
    bound: bool,
) -> Result<(PathBuf, Value), String> {
    let mut input = input.clone();
    let selected_path = |value: &Value| {
        let path = Path::new(value.as_str()?);
        if path.is_absolute() {
            Some(path.display().to_string())
        } else if bound {
            Some(root.join(path).display().to_string())
        } else {
            None
        }
    };
    // `None` is the `path` field, `Some(i)` entry i of `paths`.
    let mut named: Vec<(Option<usize>, String)> = Vec::new();
    if let Some(path) = input.get("path").and_then(selected_path) {
        named.push((None, path));
    }
    if let Some(paths) = input.get("paths").and_then(Value::as_array) {
        named.extend(
            paths
                .iter()
                .enumerate()
                .filter_map(|(i, path)| selected_path(path).map(|path| (Some(i), path))),
        );
    }
    if bound && input.get("op").and_then(Value::as_str) == Some("show") {
        if let Some(rev) = input.get("rev").and_then(Value::as_str) {
            if let Some(path) = split_revision_path(rev)?.1 {
                if let Some(path) = selected_path(&Value::String(path.to_owned())) {
                    named.push((None, path));
                }
            }
        }
    }
    let root_physical = root.canonicalize().map_err(|e| e.to_string())?;
    // The checkout chosen so far: its spelling, physical path, and the input path that chose it.
    let mut chosen: Option<(PathBuf, PathBuf, String)> = None;
    for (slot, path) in named {
        let (checkout, physical) = path_checkout(root, &root_physical, &path)?;
        let checkout_physical = checkout.canonicalize().map_err(|e| e.to_string())?;
        if bound && checkout_physical != root_physical {
            return Err(format!(
                "path outside sidekick binding checkout: {path}; use a separate task rooted at {}. Read nothing.",
                checkout.display()
            ));
        }
        match &chosen {
            Some((first, first_physical, first_path)) if *first_physical != checkout_physical => {
                return Err(format!(
                    "paths name two checkouts: {first_path} is in {} and {path} is in {}; one git_history call reads one checkout, so split the call",
                    first.display(),
                    checkout.display()
                ));
            }
            Some(_) => {}
            None => chosen = Some((checkout.clone(), checkout_physical.clone(), path.clone())),
        }
        // Inside the reader's own checkout the fence already accepts the
        // caller's spelling, so only paths that select another checkout are
        // rewritten.
        if checkout_physical == root_physical {
            continue;
        }
        match slot {
            None if physical == checkout_physical => {
                input.as_object_mut().unwrap().remove("path");
            }
            None => input["path"] = physical.display().to_string().into(),
            Some(i) => input["paths"][i] = physical.display().to_string().into(),
        }
    }
    match chosen {
        Some((checkout, physical, _)) if physical != root_physical => Ok((checkout, input)),
        _ => Ok((root.to_path_buf(), input)),
    }
}

/// The checkout an absolute input path selects, and the path in the physical
/// spelling Git reports for checkouts (for example /private/var on macOS), so
/// the checkout fence can compare the two.
fn path_checkout(
    root: &Path,
    root_physical: &Path,
    value: &str,
) -> Result<(PathBuf, PathBuf), String> {
    let named = Path::new(value);
    if named.components().any(|part| part == Component::ParentDir) {
        return Err("path outside reader checkout".into());
    }
    let mut probe = named;
    while !probe.is_dir() {
        probe = probe.parent().ok_or("path outside reader checkout")?;
    }
    let physical = match named.canonicalize() {
        Ok(path) => path,
        Err(_) => probe
            .canonicalize()
            .map_err(|e| e.to_string())?
            .join(named.strip_prefix(probe).map_err(|e| e.to_string())?),
    };
    // A linked worktree can sit inside the reader's directory, so the
    // checkout is Git's toplevel for the path, not the nearest admitted root.
    let selected =
        PathBuf::from(git(probe, &["rev-parse".into(), "--show-toplevel".into()])?.trim());
    let selected_physical = selected.canonicalize().map_err(|e| e.to_string())?;
    if selected_physical == root_physical
        || (root_physical.starts_with(&selected_physical) && physical.starts_with(root_physical))
    {
        return Ok((root.to_path_buf(), physical));
    }
    let common = |at: &Path| -> Result<PathBuf, String> {
        PathBuf::from(
            git(
                at,
                &[
                    "rev-parse".into(),
                    "--path-format=absolute".into(),
                    "--git-common-dir".into(),
                ],
            )?
            .trim(),
        )
        .canonicalize()
        .map_err(|e| e.to_string())
    };
    if common(&selected)? != common(root)? {
        return Err(
            "path outside reader project; linked worktree must share the reader's Git repository"
                .into(),
        );
    }
    Ok((selected, physical))
}

#[cfg(test)]
mod tests {
    use prefrontal_process::Command;
    use std::process::Stdio;

    /// Moonshot (Kimi) refuses a tool whose schema has a property with no `type`,
    /// even an enum that is valid JSON Schema without one, and the refusal fails
    /// the whole run on its first request.
    #[test]
    fn every_reader_tool_property_declares_a_type() {
        fn untyped(schema: &serde_json::Value, path: &str, found: &mut Vec<String>) {
            let Some(properties) = schema.get("properties").and_then(|p| p.as_object()) else {
                return;
            };
            for (name, property) in properties {
                let at = format!("{path}.{name}");
                let combined = ["anyOf", "oneOf", "allOf", "$ref"]
                    .iter()
                    .any(|key| property.get(key).is_some());
                if property.get("type").is_none() && !combined {
                    found.push(at.clone());
                }
                untyped(property, &at, found);
                if let Some(items) = property.get("items") {
                    untyped(items, &format!("{at}[]"), found);
                }
            }
        }
        let mut found = Vec::new();
        for name in super::NAMES {
            untyped(&super::descriptor(name)["schema"], name, &mut found);
        }
        untyped(
            &crate::changed_text::tool_schema(),
            "changed_text",
            &mut found,
        );
        assert!(found.is_empty(), "properties without a type: {found:?}");
    }

    #[test]
    fn reader_git_policy_resolves_citation_revisions_under_a_poisoned_config() {
        const NAME: &str = concat!(
            module_path!(),
            "::reader_git_policy_resolves_citation_revisions_under_a_poisoned_config"
        );
        let Some(root) = crate::git_policy::tests::probe_root(NAME) else {
            let checkout = crate::git_policy::tests::checkout();
            crate::git_policy::tests::run_poisoned(NAME, checkout.path());
            return;
        };
        assert!(!citation_revision(&root, "HEAD").unwrap().is_empty());
    }

    #[test]
    fn explicit_linked_worker_history_uses_its_index_and_working_tree_not_the_primary() {
        let primary = setup();
        let worker = primary.path().join("linked-worker");
        git(
            primary.path(),
            &[
                "worktree".into(),
                "add".into(),
                "--detach".into(),
                worker.display().to_string(),
                "HEAD".into(),
            ],
        )
        .unwrap();
        std::fs::write(worker.join("a.txt"), "staged worker explanation\n").unwrap();
        git(&worker, &["add".into(), "a.txt".into()]).unwrap();
        std::fs::write(
            worker.join("a.txt"),
            "parent's unstaged worker explanation\n",
        )
        .unwrap();
        let staged = execute(
            primary.path(),
            "git_history",
            &json!({"op":"diff","from":"HEAD","to":"index","path":worker,"paths":["a.txt"]}),
        )
        .unwrap();
        assert!(staged.contains("staged worker explanation"));
        assert!(!staged.contains("parent's unstaged"));
        let working = execute(
            primary.path(),
            "git_history",
            &json!({"op":"diff","from":"HEAD","to":"WORKTREE","path":worker,"paths":["a.txt"]}),
        )
        .unwrap();
        assert!(working.contains("parent's unstaged worker explanation"));
        let bytes = execute(
            primary.path(),
            "git_history",
            &json!({"op":"show","rev":"WORKTREE","path":worker.join("a.txt")}),
        )
        .unwrap();
        let (_, body) = assert_checkout_header(&bytes, &worker);
        assert_eq!(body, "1: parent's unstaged worker explanation\n");
        let foreign = setup();
        assert!(execute(
            primary.path(),
            "git_history",
            &json!({"op":"diff","from":"HEAD","to":"WORKTREE","path":foreign.path()})
        )
        .unwrap_err()
        .contains("outside reader project"));
    }
    fn assert_checkout_header<'a>(output: &'a str, expected: &Path) -> (&'a str, &'a str) {
        let (header, body) = output.split_once('\n').expect("checkout header line");
        let checkout = header.strip_prefix("Checkout: ").expect("checkout header");
        assert_eq!(
            Path::new(checkout)
                .canonicalize()
                .expect("reported checkout"),
            expected.canonicalize().expect("fixture checkout"),
            "{output}"
        );
        (checkout, body)
    }

    /// A primary checkout and a linked worktree of it in a separate directory,
    /// with `a.txt` and `b.txt` staged only in the worktree.
    fn primary_and_linked_worktree() -> (TestCheckout, TestCheckout, PathBuf) {
        let primary = setup();
        let elsewhere = TestCheckout::new();
        let worker = elsewhere.path().join("worker");
        git(
            primary.path(),
            &[
                "worktree".into(),
                "add".into(),
                "--detach".into(),
                worker.display().to_string(),
                "HEAD".into(),
            ],
        )
        .unwrap();
        for name in ["a.txt", "b.txt"] {
            std::fs::write(worker.join(name), format!("staged {name}\n")).unwrap();
            git(&worker, &["add".into(), name.into()]).unwrap();
        }
        let worker = worker.canonicalize().unwrap();
        (primary, elsewhere, worker)
    }

    #[test]
    fn git_history_names_its_checkout_and_says_when_a_diff_is_empty() {
        let (primary, _elsewhere, worker) = primary_and_linked_worktree();
        let empty = execute(
            primary.path(),
            "git_history",
            &json!({"op":"diff","from":"HEAD","to":"index","paths":[]}),
        )
        .unwrap();
        assert_eq!(
            empty,
            format!(
                "Checkout: {0}\nNo differences between HEAD and the index in {0}.",
                primary.path().display()
            )
        );
        let narrowed = execute(
            primary.path(),
            "git_history",
            &json!({"op":"diff","from":"HEAD","to":"WORKTREE","path":"file","summary":true}),
        )
        .unwrap();
        assert_eq!(
            narrowed,
            format!(
                "Checkout: {0}\nNo differences between HEAD and the working tree in {0} for the given paths.",
                primary.path().display()
            )
        );
        let staged = execute(
            primary.path(),
            "git_history",
            &json!({"op":"diff","from":"HEAD","to":"index","path":worker}),
        )
        .unwrap();
        let (_, body) = assert_checkout_header(&staged, &worker);
        assert!(body.starts_with("diff --git"), "{staged}");
        let log = execute(
            primary.path(),
            "git_history",
            &json!({"op":"log","count":1}),
        )
        .unwrap();
        assert!(
            log.starts_with(&format!("Checkout: {}\ncommit ", primary.path().display())),
            "{log}"
        );
    }

    #[test]
    fn git_history_mixed_diff_names_unchanged_paths() {
        let repo = setup();
        commit(
            &repo,
            &[
                ("steady", Some("same\n")),
                ("also-steady", Some("same too\n")),
            ],
            "steady files",
        );
        commit(&repo, &[("file", Some("changed\n"))], "changed file only");
        for summary in [false, true] {
            let changed = execute(
                repo.path(),
                "git_history",
                &json!({
                    "op":"diff", "from":"HEAD~1", "to":"HEAD", "path":"file", "summary":summary
                }),
            )
            .unwrap();
            for paths in [&["file", "steady"][..], &["file", "steady", "also-steady"]] {
                let before = GIT_CHILDREN.with(std::cell::Cell::get);
                let (notices, mixed) = history(
                    repo.path(),
                    &json!({
                        "op":"diff", "from":"HEAD~1", "to":"HEAD", "paths":paths, "summary":summary
                    }),
                    &HistoryReads::default(),
                )
                .unwrap();
                assert!(notices.is_empty(), "{notices:?}");
                assert_eq!(GIT_CHILDREN.with(std::cell::Cell::get) - before, 7,
                    "four revision checks plus one ls-tree, one diff, and one name-only diff for all paths");
                let (_, changed) = assert_checkout_header(&changed, repo.path());
                assert_eq!(
                    mixed,
                    format!(
                        "{changed}No differences between HEAD~1 and HEAD for: {}.\n",
                        paths[1..].join(", ")
                    )
                );
            }
        }
    }

    #[test]
    fn git_history_mixed_diff_matches_literal_paths_across_sides() {
        assert_mixed_diff_matches_literal_paths("dir/old [1] name", "new [1] name");
    }

    #[cfg(unix)]
    #[test]
    fn git_history_mixed_diff_matches_literal_paths_with_newlines() {
        assert_mixed_diff_matches_literal_paths("dir/old\nname", "new\nname");
    }

    fn assert_mixed_diff_matches_literal_paths(old: &str, new: &str) {
        let repo = setup();
        std::fs::create_dir(repo.path().join("dir")).unwrap();
        commit(
            &repo,
            &[
                (old, Some("move this\n")),
                ("dir/steady", Some("unchanged\n")),
                ("delete", Some("gone\n")),
            ],
            "before",
        );
        commit(
            &repo,
            &[
                (old, None),
                (new, Some("move this\n")),
                ("delete", None),
                ("add", Some("added\n")),
            ],
            "after",
        );
        let steady = format!("dir{}steady", std::path::MAIN_SEPARATOR);
        let absolute_steady = repo.path().join(&steady).display().to_string();
        let paths = ["dir/", &steady, &absolute_steady, old, new, "delete", "add"];
        let result = execute(
            repo.path(),
            "git_history",
            &json!({
                "op":"diff", "from":"HEAD~1", "to":"HEAD", "paths":paths
            }),
        )
        .unwrap();
        assert!(result.contains("similarity index 100%"), "{result}");
        assert!(
            result.ends_with(&format!(
                "No differences between HEAD~1 and HEAD for: {steady}, {absolute_steady}.\n"
            )),
            "{result}"
        );
        assert_eq!(
            show(
                &repo,
                json!({"op":"show", "rev":"HEAD~1", "path":absolute_steady})
            )
            .unwrap(),
            "1: unchanged\n"
        );

        std::fs::remove_file(repo.path().join("add")).unwrap();
        let result = execute(
            repo.path(),
            "git_history",
            &json!({
                "op":"diff", "from":"WORKTREE", "to":"index", "paths":["add", "dir/", new]
            }),
        )
        .unwrap();
        assert!(result.contains("+added"), "{result}");
        assert!(
            result.ends_with(&format!(
                "No differences between the working tree and the index for: dir/, {new}.\n"
            )),
            "{result}"
        );
    }

    #[test]
    fn git_history_refuses_a_diff_path_missing_on_both_sides() {
        let (primary, _elsewhere, worker) = primary_and_linked_worktree();
        for (from, to, sides) in [
            ("HEAD", "index", "HEAD nor the index"),
            ("index", "WORKTREE", "the index nor the working tree"),
            ("HEAD~1", "HEAD", "HEAD~1 nor HEAD"),
        ] {
            let refused = execute(
                primary.path(),
                "git_history",
                &json!({"op":"diff","from":from,"to":to,"paths":["file","a.txt"]}),
            )
            .unwrap_err();
            assert_eq!(
                refused,
                format!(
                    "Checkout: {0}\npath a.txt exists at neither {sides} in checkout {0}; check the path, or name the checkout it belongs to with an absolute path",
                    primary.path().display()
                )
            );
        }
        // The same relative path is found once an absolute path names the
        // worktree that has it.
        let found = execute(
            primary.path(),
            "git_history",
            &json!({"op":"diff","from":"HEAD","to":"index","paths":[worker.join("b.txt"),"a.txt"]}),
        )
        .unwrap();
        assert!(found.contains("+staged a.txt"), "{found}");
        assert!(found.contains("+staged b.txt"), "{found}");
    }

    #[test]
    fn git_history_paths_select_a_linked_worktree_like_path_does() {
        let (primary, _elsewhere, worker) = primary_and_linked_worktree();
        let both = execute(
            primary.path(),
            "git_history",
            &json!({"op":"diff","from":"HEAD","to":"index","paths":[worker.join("a.txt"), worker.join("b.txt")]}),
        )
        .unwrap();
        let (worker_checkout, _) = assert_checkout_header(&both, &worker);
        assert!(both.contains("+staged a.txt"), "{both}");
        assert!(both.contains("+staged b.txt"), "{both}");
        let primary_file = primary.path().join("file");
        let worker_file = worker.join("a.txt");
        let mixed = execute(
            primary.path(),
            "git_history",
            &json!({"op":"diff","from":"HEAD","to":"index","paths":[primary_file, worker_file]}),
        )
        .unwrap_err();
        assert_eq!(
            mixed,
            format!(
                "paths name two checkouts: {} is in {} and {} is in {worker_checkout}; one git_history call reads one checkout, so split the call",
                primary_file.display(),
                primary.path().display(),
                worker_file.display()
            )
        );
        // `path` and `paths` must agree as well.
        let mixed = execute(
            primary.path(),
            "git_history",
            &json!({"op":"diff","from":"HEAD","to":"index","path":worker,"paths":[primary_file]}),
        )
        .unwrap_err();
        assert!(mixed.starts_with("paths name two checkouts"), "{mixed}");
    }

    #[test]
    fn minified_plan_is_parsed_whole_without_losing_original_line_numbers() {
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-json-plan");
        let plan = serde_json::json!({"slices":[{"id":"s4-shared-services","files":["packages/opencode/src/plugin/shared/runtime.ts"],"dependencies":["s1-core"]}],"constraints":"bounded clause text ".repeat(600)});
        let raw = plan.to_string();
        assert!(raw.len() > 9600);
        std::fs::write(scratch.path().join("plan.json"), &raw).unwrap();
        let output = execute(
            scratch.path(),
            "read_json",
            &serde_json::json!({"path":"plan.json"}),
        )
        .unwrap();
        assert!(output.starts_with(&format!("1: {raw}\n")));
        assert!(output.contains("\n      \"id\": \"s4-shared-services\""));
        assert!(!output.contains("(truncated)"));
        std::fs::write(scratch.path().join("bad.json"), "{not JSON}").unwrap();
        assert!(execute(
            scratch.path(),
            "read_json",
            &serde_json::json!({"path":"bad.json"})
        )
        .unwrap_err()
        .contains("invalid JSON"));
        assert!(execute(
            scratch.path(),
            "read_json",
            &serde_json::json!({"path":"../outside.json"})
        )
        .is_err());
    }
    use super::*;

    // Content-only assertions keep their original source/page fixtures. Tests of
    // the serving boundary below call super::execute and inspect the typed outcome.
    fn execute(root: &Path, name: &str, args: &Value) -> Result<String, String> {
        fn payload(outcome: ReaderOutcome) -> String {
            match outcome {
                ReaderOutcome::Text(text) => text,
                ReaderOutcome::Page(page) => page.to_string(),
                ReaderOutcome::Record { .. } => panic!("repository readers do not return records"),
            }
        }
        super::execute(root, name, args)
            .map(payload)
            .map_err(payload)
    }

    fn collect_pages(root: &Path, tool: &str, mut args: Value) -> (String, usize) {
        let mut full = String::new();
        let mut count = 0;
        loop {
            let outcome = super::execute(root, tool, &args).unwrap();
            let reply = crate::tool_result_pages::reader_result(outcome.clone(), None);
            let shown = reply["content"][0]["text"].as_str().unwrap();
            assert!(shown.len() <= crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES);
            count += 1;
            let page = match outcome {
                ReaderOutcome::Text(text) => {
                    assert_eq!(count, 1);
                    assert_eq!(shown, text);
                    return (text, count);
                }
                ReaderOutcome::Page(page) => page,
                ReaderOutcome::Record { .. } => panic!("repository readers do not return records"),
            };
            assert!(shown.starts_with(page["text"].as_str().unwrap()));
            assert_eq!(reply["structuredContent"], page);
            assert!(!crate::tool_result_diagnostics::is_json_dump(tool, shown));
            assert_eq!(page["offset"], full.len());
            full.push_str(page["text"].as_str().unwrap());
            if page["next"].is_null() {
                break;
            }
            assert!(
                page["next_offset"].as_u64().unwrap() as usize
                    > args["offset"].as_u64().unwrap_or(0) as usize
            );
            args = page["next"].clone();
        }
        (full, count)
    }

    #[test]
    fn read_json_reply_shaped_and_page_shaped_files_stay_source_text() {
        let repo = setup();
        for source in [
            r#"{"content":[{"type":"text","text":"x"}],"isError":true,"structuredContent":{}}"#,
            r#"{"offset":0,"total_bytes":10,"text":"x","next_offset":1,"next":{"offset":1}}"#,
        ] {
            std::fs::write(repo.path().join("source.json"), source).unwrap();
            let outcome =
                super::execute(repo.path(), "read_json", &json!({"path":"source.json"})).unwrap();
            let ReaderOutcome::Text(text) = &outcome else {
                panic!("a small source file is text")
            };
            let reply = crate::tool_result_pages::reader_result(outcome.clone(), None);
            assert_eq!(reply["isError"], false);
            assert_eq!(reply["content"][0]["text"], *text);
            assert!(text.starts_with(&format!("1: {source}\n")));
            assert!(reply.get("structuredContent").is_none());
        }
    }

    #[test]
    fn git_history_show_pages_reach_the_model_as_text_and_continue_exactly_once() {
        let repo = setup();
        let source = (0..4000)
            .map(|line| format!("line {line}: quoted \"évidence\" and \\slashes\n"))
            .collect::<String>();
        commit(&repo, &[("large", Some(&source))], "large file");
        std::fs::remove_file(repo.path().join("large")).unwrap();
        let expected = format!(
            "Checkout: {}\n{}",
            repo.path().display(),
            source
                .split_inclusive('\n')
                .enumerate()
                .map(|(line, text)| format!("{:>4}: {text}", line + 1))
                .collect::<String>()
        );
        let mut args = json!({"op":"show", "rev":"HEAD", "path":"large"});
        let mut joined = String::new();
        let mut pages = 0;
        loop {
            let outcome = super::execute(repo.path(), "git_history", &args).unwrap();
            let ReaderOutcome::Page(original) = &outcome else {
                panic!("the large file must be paged")
            };
            let reply = crate::tool_result_pages::reader_result(outcome.clone(), None);
            let shown = reply["content"][0]["text"].as_str().unwrap();
            let fragment = original["text"].as_str().unwrap();
            assert!(
                shown.starts_with(fragment),
                "the model must read the file, not a JSON envelope"
            );
            assert_eq!(reply["structuredContent"], *original);
            assert!(shown.len() <= crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES);
            joined.push_str(fragment);
            pages += 1;
            if original["next"].is_null() {
                assert_eq!(shown, fragment);
                break;
            }
            let (notice, continuation) = shown[fragment.len()..].trim().rsplit_once('\n').unwrap();
            assert!(
                notice.ends_with(crate::tool_result_pages::MORE_NOTICE),
                "{notice}"
            );
            args = serde_json::from_str(continuation).unwrap();
            assert_eq!(args, original["next"]);
            assert_eq!(args["offset"], joined.len());
        }
        assert!(pages > 1);
        assert_eq!(joined, expected);
    }

    #[test]
    fn read_json_oversized_results_page_minified_and_pretty_json_losslessly() {
        let repo = setup();
        let data = json!({"entries": (0..2_000).map(|n| json!({"n":n,"text":"évidence \"quoted\" \\ unicode 文"})).collect::<Vec<_>>(), "long": "文\"\\".repeat(20_000)});
        for raw in [
            data.to_string(),
            serde_json::to_string_pretty(&data).unwrap(),
        ] {
            std::fs::write(repo.path().join("large.json"), &raw).unwrap();
            let (full, pages) =
                collect_pages(repo.path(), "read_json", json!({"path":"large.json"}));
            assert!(pages > 1);
            let (source, decoded) = full
                .split_once("\nDecoded JSON (presentation only; cite original lines above):\n")
                .unwrap();
            let expected_source = raw
                .lines()
                .enumerate()
                .map(|(i, line)| format!("{}: {line}\n", i + 1))
                .collect::<String>();
            assert_eq!(source, expected_source);
            assert_eq!(serde_json::from_str::<Value>(decoded).unwrap(), data);
        }
    }

    #[test]
    fn git_history_oversized_results_page_whole_log_entries_and_complete_diffs() {
        let repo = setup();
        for n in 0..6 {
            let content = (0..800)
                .map(|line| format!("entry {n} line {line}: {}\n", "évidence ".repeat(12)))
                .collect::<String>();
            commit(
                &repo,
                &[("large", Some(&content))],
                &format!("entry {n}\n\n{}", "message body evidence\n".repeat(800)),
            );
        }
        for (args, git_args) in [
            (json!({"op":"log","count":6}), vec!["log", "-6"]),
            (
                json!({"op":"diff","from":"HEAD~1","to":"HEAD"}),
                vec!["diff", "--no-color", "HEAD~1", "HEAD"],
            ),
        ] {
            let raw = Command::new("git")
                .arg("-C")
                .arg(repo.path())
                .args(git_args)
                .output()
                .unwrap();
            assert!(raw.status.success());
            let expected = format!(
                "Checkout: {}\n{}",
                repo.path().display(),
                String::from_utf8(raw.stdout).unwrap()
            );
            assert!(expected.len() > crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES);
            let (full, pages) = collect_pages(repo.path(), "git_history", args.clone());
            assert!(pages > 1);
            assert_eq!(full, expected);
            if args["op"] == "log" {
                let first: Value =
                    serde_json::from_str(&execute(repo.path(), "git_history", &args).unwrap())
                        .unwrap();
                let next: Value = serde_json::from_str(
                    &execute(repo.path(), "git_history", &first["next"]).unwrap(),
                )
                .unwrap();
                assert!(next["text"].as_str().unwrap().starts_with("commit "));
            }
        }
    }

    #[test]
    fn git_history_one_oversized_entry_pages_line_fragments_exactly_once() {
        let repo = setup();
        let message = format!(
            "one large entry\n\n{}\n{}",
            "evidence line\n".repeat(8_000),
            "é".repeat(50_000)
        );
        commit(&repo, &[("file", Some("updated\n"))], "entry to amend");
        let message_path = repo.path().join(".git/oversized-message");
        std::fs::write(&message_path, message).unwrap();
        assert!(Command::new("git")
            .arg("-C")
            .arg(repo.path())
            .args(["commit", "--amend", "-q", "-F"])
            .arg(message_path)
            .output()
            .unwrap()
            .status
            .success());
        let args = json!({"op":"log","count":1});
        let raw = Command::new("git")
            .arg("-C")
            .arg(repo.path())
            .args(["log", "-1"])
            .output()
            .unwrap();
        assert!(raw.status.success());
        let expected = format!(
            "Checkout: {}\n{}",
            repo.path().display(),
            String::from_utf8(raw.stdout).unwrap()
        );
        let (full, pages) = collect_pages(repo.path(), "git_history", args.clone());
        assert!(pages > 2);
        assert_eq!(full, expected);
        let mut next = args;
        let mut fragments = 0;
        loop {
            let text = execute(repo.path(), "git_history", &next).unwrap();
            let page: Value = serde_json::from_str(&text).unwrap();
            if page["entry_fragment"] == true {
                fragments += 1;
                assert!(page["fragment_note"]
                    .as_str()
                    .unwrap()
                    .starts_with("This page holds part of one entry or line"));
            }
            if page["next"].is_null() {
                break;
            }
            next = page["next"].clone();
        }
        assert!(fragments > 1);
    }
    #[test]
    fn sidekick_json_snapshots_read_head_index_and_tree_without_commit_coercion() {
        let checkout = setup();
        let root = checkout.path();
        let before = r#"{"pins":{"node":"v1"},"counters":{"quota":4},"unchanged":true}"#;
        let after = r#"{"pins":{"node":"v2"},"counters":{"quota":5},"unchanged":true}"#;
        std::fs::write(root.join("candidate.json"), format!("{before}\n")).unwrap();
        git(root, &["add".into(), "candidate.json".into()]).unwrap();
        git(
            root,
            &["commit".into(), "-qm".into(), "JSON baseline".into()],
        )
        .unwrap();
        std::fs::write(root.join("candidate.json"), format!("{after}\n")).unwrap();
        git(root, &["add".into(), "candidate.json".into()]).unwrap();
        std::fs::write(root.join("candidate.json"), "{\"unstaged\":true}\n").unwrap();
        let old = execute(
            root,
            "git_history",
            &json!({"op":"show", "rev":"HEAD", "path":"candidate.json"}),
        )
        .unwrap();
        let new = execute(
            root,
            "git_history",
            &json!({"op":"show", "rev":"index", "path":"candidate.json"}),
        )
        .unwrap();
        let (old, new) = (body(root, Ok(old)).unwrap(), body(root, Ok(new)).unwrap());
        assert_eq!(old, format!("1: {before}\n"));
        assert_eq!(new, format!("1: {after}\n"));
        let old: Value = serde_json::from_str(old.strip_prefix("1: ").unwrap()).unwrap();
        let new: Value = serde_json::from_str(new.strip_prefix("1: ").unwrap()).unwrap();
        assert_eq!(
            (&old["pins"]["node"], &new["pins"]["node"]),
            (&json!("v1"), &json!("v2"))
        );
        assert_eq!(
            (&old["counters"]["quota"], &new["counters"]["quota"]),
            (&json!(4), &json!(5))
        );
        let tree = git(
            root,
            &["rev-parse".into(), "--verify".into(), "HEAD^{tree}".into()],
        )
        .unwrap();
        assert!(
            citation_revision(root, tree.trim()).is_err(),
            "a tree must not resolve as a commit"
        );
        let from_tree = body(
            root,
            execute(
                root,
                "git_history",
                &json!({"op":"show", "rev":tree.trim(), "path":"candidate.json"}),
            ),
        )
        .unwrap();
        assert_eq!(from_tree, format!("1: {before}\n"));
        let embedded = body(
            root,
            execute(
                root,
                "git_history",
                &json!({"op":"show", "rev":format!("{}:candidate.json", tree.trim())}),
            ),
        )
        .unwrap();
        assert_eq!(embedded, from_tree);
        let branch = prefrontal_test_support::snapshot_git_command(root)
            .args(["branch", tree.trim(), "HEAD"])
            .output()
            .unwrap();
        assert!(branch.status.success(), "{branch:?}");
        let ambiguous = execute(
            root,
            "git_history",
            &json!({"op":"show", "rev":tree.trim(), "path":"candidate.json"}),
        )
        .unwrap_err();
        assert!(ambiguous.contains("ambiguous revision"), "{ambiguous}");
    }

    fn setup() -> TestCheckout {
        let dir = TestCheckout::new();
        let run = |args: &[&str]| {
            assert!(Command::new("git")
                .current_dir(dir.path())
                .args(args)
                .output()
                .unwrap()
                .status
                .success());
        };
        run(&["init"]);
        run(&["config", "user.name", "Reader"]);
        run(&["config", "user.email", "reader@example.invalid"]);
        std::fs::write(dir.path().join("file"), "old\n").unwrap();
        run(&["add", "file"]);
        run(&["commit", "-m", "first"]);
        std::fs::write(dir.path().join("file"), "needle\n").unwrap();
        run(&["add", "file"]);
        run(&["commit", "-m", "second"]);
        dir
    }
    #[cfg(unix)] // Pins Unix reap via waitpid and checks that no zombie remains.
    #[test]
    fn git_history_timeout_kills_and_reaps_with_open_or_closed_stdout() {
        for output in ["printf partial", "exec 1>&-"] {
            let checkout = TestCheckout::new();
            let executable = prefrontal_test_support::write_fake_tool(
                checkout.path(),
                "slow-git",
                format!("#!/bin/sh\necho $$ > git.pid\n{output}\nexec /bin/sleep 5\n"),
            )
            .unwrap();
            let started = Instant::now();
            let error = git_with_deadline(
                checkout.path(),
                &[],
                executable.as_os_str(),
                Duration::from_secs(1),
            )
            .unwrap_err();
            let elapsed = started.elapsed();
            let pid: i32 = std::fs::read_to_string(checkout.path().join("git.pid"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            // Observe before cleanup so a broken implementation cannot pass by killing in the test.
            let exists = unsafe { libc::kill(pid, 0) };
            let exists_errno = std::io::Error::last_os_error().raw_os_error();
            let mut status = 0;
            let waited = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
            let waited_errno = std::io::Error::last_os_error().raw_os_error();
            if exists == 0 && waited == 0 {
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                    libc::waitpid(pid, &mut status, 0);
                }
            }
            assert_eq!(
                error,
                "git_history timed out after 1 s; narrow path, range or count"
            );
            assert!(elapsed < Duration::from_secs(3));
            assert_eq!(exists, -1, "timed-out git is still alive or a zombie");
            assert_eq!(exists_errno, Some(libc::ESRCH));
            assert_eq!(waited, -1, "timed-out git was not reaped");
            assert_eq!(waited_errno, Some(libc::ECHILD));
        }
    }

    #[test]
    fn git_history_invalid_utf8_is_paged_without_dropping_replacement_characters() {
        let output = decode_git_output(vec![0xff; 40_000]).unwrap();
        assert_eq!(output, "�".repeat(40_000));
        let page = page_result("git_history", &json!({"op":"log"}), output).unwrap();
        let ReaderOutcome::Page(page) = page else {
            panic!("the oversized output must be paged")
        };
        use crate::tool_result_pages as pages;
        assert!(pages::fits(
            &pages::page_text(&page),
            pages::MAX_MODEL_VISIBLE_BYTES
        ));
        assert!(page["next_offset"].is_number());
    }

    #[test]
    fn reader_tools_model_budget_keep_the_next_call_intact() {
        use crate::tool_result_pages as pages;
        for (name, args) in [
            (
                "git_history",
                json!({"op":"show","rev":"HEAD","path":"large"}),
            ),
            ("read_json", json!({"path":"large.json"})),
        ] {
            for source in ["x\n".repeat(2001), "é".repeat(25_601)] {
                let ReaderOutcome::Page(first) = page_result(name, &args, source.clone()).unwrap()
                else {
                    panic!("expected a page")
                };
                assert!(pages::fits(
                    &pages::page_text(&first),
                    pages::MAX_MODEL_VISIBLE_BYTES
                ));
                let next = &first["next"];
                let mut expected = args.clone();
                expected["offset"] = first["next_offset"].clone();
                assert_eq!(next, &expected);
                let ReaderOutcome::Page(last) = page_result(name, next, source.clone()).unwrap()
                else {
                    panic!("expected a final page")
                };
                assert!(last["next"].is_null());
                assert!(pages::fits(
                    &pages::page_text(&last),
                    pages::MAX_MODEL_VISIBLE_BYTES
                ));
                assert_eq!(
                    format!(
                        "{}{}",
                        first["text"].as_str().unwrap(),
                        last["text"].as_str().unwrap()
                    ),
                    source
                );
            }
        }
    }
    #[test]
    fn git_history_diff_defaults_and_endpoint_type_errors() {
        let repo = setup();
        for (args, expected) in [
            (
                json!({"op":"diff","from":3,"to":"HEAD"}),
                "from must be a string",
            ),
            (json!({"op":"diff","to":3}), "to must be a string"),
        ] {
            assert_eq!(
                body(repo.path(), execute(repo.path(), "git_history", &args)).unwrap_err(),
                expected
            );
        }
        for args in [
            json!({"op":"diff","from":"HEAD"}),
            json!({"op":"diff","to":"HEAD"}),
            json!({"op":"diff"}),
        ] {
            let output = execute(repo.path(), "git_history", &args).unwrap();
            assert!(!notice_and_body(&repo, &output).0.is_empty(), "{output}");
        }
        assert!(execute(
            repo.path(),
            "git_history",
            &json!({"op":"diff","rev":"HEAD","from":"HEAD~1"}),
        )
        .is_err());
        for (from, to) in [
            ("HEAD^", "HEAD"),
            ("HEAD", "index"),
            ("index", "HEAD"),
            ("HEAD", "WORKTREE"),
            ("WORKTREE", "HEAD"),
        ] {
            execute(
                repo.path(),
                "git_history",
                &json!({"op":"diff","from":from,"to":to}),
            )
            .unwrap_or_else(|error| panic!("{from} -> {to}: {error}"));
        }
        let tool = descriptor("git_history");
        assert!(tool["schema"]["properties"].get("commit").is_none());
        assert!(tool["description"]
            .as_str()
            .unwrap()
            .contains("diff from/to"));
    }

    #[test]
    fn git_history_show_log_pickaxe_and_diff() {
        let repo = setup();
        assert_eq!(
            show(&repo, json!({"op":"show","rev":"HEAD:file"})).unwrap(),
            "1: needle\n"
        );
        let log = execute(
            repo.path(),
            "git_history",
            &json!({"op":"log","pickaxe":"needle"}),
        )
        .unwrap();
        assert!(log.contains("second"));
        assert!(!log.contains("first"));
        assert!(execute(
            repo.path(),
            "git_history",
            &json!({"op":"diff","from":"HEAD~1","to":"HEAD"})
        )
        .unwrap()
        .contains("+needle"));
    }

    #[test]
    fn unpathed_pickaxe_searches_exactly_the_newest_thousand_commits() {
        use std::io::Write;

        let repo = TestCheckout::new();
        let git = || prefrontal_test_support::snapshot_git_command(repo.path());
        assert!(git()
            .args(["init", "--initial-branch=main"])
            .output()
            .unwrap()
            .status
            .success());
        let mut import = git()
            .args(["fast-import", "--quiet"])
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = import.stdin.take().unwrap();
        for index in 0..3000 {
            let msg = format!("history commit {index:04}");
            let timestamp = 1_000_000 + index;
            writeln!(input, "commit refs/heads/main\ncommitter Test <test@example.invalid> {timestamp} +0000\ndata {}\n{msg}\nM 100644 inline counter\ndata 4\n{index:04}", msg.len()).unwrap();
            for (at, contents) in [(1999, "older needle"), (2000, "newer needle")] {
                if index == at {
                    writeln!(
                        input,
                        "M 100644 inline needles/{at}\ndata {}\n{contents}",
                        contents.len()
                    )
                    .unwrap();
                }
            }
            writeln!(input).unwrap();
        }
        drop(input);
        assert!(import.wait().unwrap().success());

        let search = |arguments| execute(repo.path(), "git_history", &arguments).unwrap();
        let note = "Searched only the newest 1,000 commits. To search older history, give a path or a revision range.";
        let bounded = search(json!({"op":"log","pickaxe":"needle","paths":[]}));
        assert!(bounded.contains(note));
        assert!(bounded.contains("history commit 2000"), "{bounded}");
        assert!(!bounded.contains("history commit 1999"), "{bounded}");
        for restriction in [
            json!({"op":"log","pickaxe":"older needle","path":"needles/1999"}),
            json!({"op":"log","pickaxe":"older needle","range":"HEAD~1001..HEAD~1000"}),
        ] {
            let result = search(restriction);
            assert!(result.contains("history commit 1999"), "{result}");
            assert!(!result.contains(note));
        }
    }

    #[test]
    fn git_history_show_distinguishes_revision_selectors_from_embedded_paths() {
        let repo = setup();
        commit(&repo, &[("file", Some("selected\n"))], "message:with..dots");
        let committed_at = prefrontal_test_support::snapshot_git_command(repo.path())
            .args(["log", "-1", "--format=%cI"])
            .output()
            .unwrap();
        assert!(committed_at.status.success());
        let dated_revision = format!(
            "HEAD@{{{}}}",
            std::str::from_utf8(&committed_at.stdout).unwrap().trim()
        );
        for rev in [
            "HEAD^0",
            "HEAD~0",
            "HEAD^{commit}",
            "HEAD^{}",
            "HEAD^{tree}",
            "HEAD@{0}",
            &dated_revision,
            "HEAD^{/message:with..dots}",
        ] {
            for arguments in [
                json!({"op":"show", "rev":rev, "path":"file"}),
                json!({"op":"show", "rev":format!("{rev}:file")}),
            ] {
                assert_eq!(show(&repo, arguments).unwrap(), "1: selected\n", "{rev}");
            }
        }
        assert!(show(
            &repo,
            json!({"op":"show", "rev":"HEAD^{/message:with..dots}"})
        )
        .unwrap()
        .contains("message:with..dots"));
        assert_eq!(
            split_revision_path("HEAD:colon:file").unwrap(),
            ("HEAD", Some("colon:file"))
        );
    }

    // Git can store a colon in a tree entry, but Windows cannot check it out.
    #[cfg(unix)]
    #[test]
    fn git_history_show_reads_unix_filename_with_colon() {
        let repo = setup();
        commit(&repo, &[("colon:file", Some("colon path\n"))], "colon path");
        assert_eq!(
            show(&repo, json!({"op":"show", "rev":"HEAD:colon:file"})).unwrap(),
            "1: colon path\n"
        );
    }

    #[test]
    fn git_history_log_range_grammar_is_explicit() {
        let repo = setup();
        commit(&repo, &[("file", Some("third\n"))], "third:with..dots");
        for range in ["HEAD~1..HEAD", "HEAD^{/second}..HEAD^{/third:with..dots}"] {
            let log = show(&repo, json!({"op":"log", "range":range})).unwrap();
            assert!(log.contains("third:with..dots"), "{log}");
            assert!(!log.contains("second"), "{log}");
        }
        let head_log = show(&repo, json!({"op":"log", "range":"HEAD"})).unwrap();
        assert!(head_log.contains("third:with..dots"), "{head_log}");
        assert!(head_log.contains("second"), "{head_log}");
        let parent_log = show(&repo, json!({"op":"log", "range":"HEAD~1"})).unwrap();
        assert!(parent_log.contains("second"), "{parent_log}");
        assert!(!parent_log.contains("third:with..dots"), "{parent_log}");
        for range in [
            "HEAD...HEAD",
            "HEAD....HEAD",
            "HEAD..HEAD..HEAD",
            "..HEAD",
            "HEAD..",
            "HEAD^!..HEAD",
            "HEAD..HEAD^@",
            "HEAD..--all",
            "HEAD:file",
            "HEAD..HEAD:file",
        ] {
            let error = show(&repo, json!({"op":"log", "range":range})).unwrap_err();
            assert!(
                error.contains("refused") && error.contains(range),
                "{error}"
            );
        }
    }

    #[test]
    fn git_history_refuses_revision_sets_and_options_before_git() {
        // A non-repository makes a Git lookup fail differently from a syntax refusal.
        let repo = TestCheckout::new();
        for rev in [
            "--all",
            "-HEAD",
            "HEAD..HEAD",
            "HEAD...HEAD",
            "^HEAD",
            "HEAD^@",
            "HEAD^!",
            "HEAD^-",
            "HEAD^-1",
            "HEAD~1^@",
            "HEAD@{0}^!",
            "HEAD^{tree}..HEAD",
            "HEAD^!@{0}",
            "HEAD^{bogus}",
            "HEAD@{0",
            "HEAD^{/needle:missing",
        ] {
            for arguments in [
                json!({"op":"show", "rev":rev}),
                json!({"op":"show", "rev":rev, "path":"file"}),
                json!({"op":"diff", "from":rev, "to":"HEAD"}),
            ] {
                let error = show(&repo, arguments).unwrap_err();
                assert!(error.contains("refused") && error.contains(rev), "{error}");
            }
            let error = citation_revision(repo.path(), rev).unwrap_err();
            assert!(error.contains("refused") && error.contains(rev), "{error}");
        }
    }

    fn commit(repo: &TestCheckout, files: &[(&str, Option<&str>)], message: &str) {
        let run = |args: &[&str]| {
            assert!(Command::new("git")
                .current_dir(repo.path())
                .args(args)
                .output()
                .unwrap()
                .status
                .success());
        };
        for (name, content) in files {
            match content {
                Some(content) => {
                    std::fs::write(repo.path().join(name), content).unwrap();
                    run(&["add", name]);
                }
                None => run(&["rm", "-q", name]),
            }
        }
        run(&["commit", "-q", "-m", message]);
    }
    fn show(repo: &TestCheckout, arguments: Value) -> Result<String, String> {
        body(repo.path(), execute(repo.path(), "git_history", &arguments))
    }

    /// Content-only assertions ignore identity notices, but still require the
    /// header to name the checkout the call ran in. Notice tests use execute.
    fn body(checkout: &Path, reply: Result<String, String>) -> Result<String, String> {
        let header = format!("Checkout: {}\n", checkout.display());
        let strip = |text: String| {
            let text = text
                .lines()
                .take_while(|line| {
                    line.starts_with("Same as the checkout's copy of ")
                        || line.starts_with("Same content as ")
                })
                .fold(text.as_str(), |rest, line| &rest[line.len() + 1..]);
            text.strip_prefix(&header)
                .unwrap_or_else(|| panic!("reply must start with {header:?}: {text:?}"))
                .to_owned()
        };
        reply.map(strip).map_err(strip)
    }

    #[test]
    fn git_history_identical_checkout_notice_keeps_requested_content() {
        let repo = setup();
        commit(
            &repo,
            &[("steady", Some("alpha\nbeta\ngamma\n"))],
            "steady file",
        );
        commit(&repo, &[("file", Some("changed\n"))], "another revision");
        let input = json!({"op":"show", "rev":"HEAD~1:steady", "startLine":2, "endLine":2});
        let expected = format!(
            "Same as the checkout's copy of steady; read it there.\nCheckout: {}\n2: beta\n",
            repo.path().display()
        );
        let before = GIT_CHILDREN.with(std::cell::Cell::get);
        assert_eq!(
            execute(repo.path(), "git_history", &input).unwrap(),
            expected
        );
        let equal_children = GIT_CHILDREN.with(std::cell::Cell::get) - before;
        assert_eq!(execute(repo.path(), "git_history", &json!({
            "op":"show", "rev":"HEAD~1", "path":repo.path().join("steady"), "startLine":2, "endLine":2
        })).unwrap(), expected);

        std::fs::write(repo.path().join("steady"), "dirty\n").unwrap();
        let historical = format!("Checkout: {}\n2: beta\n", repo.path().display());
        assert_eq!(
            execute(repo.path(), "git_history", &input).unwrap(),
            historical
        );
        assert!(Command::new("git")
            .current_dir(repo.path())
            .args(["update-index", "--assume-unchanged", "steady"])
            .status()
            .unwrap()
            .success());
        assert_eq!(
            execute(repo.path(), "git_history", &input).unwrap(),
            historical
        );
        assert!(Command::new("git")
            .current_dir(repo.path())
            .args(["update-index", "--no-assume-unchanged", "steady"])
            .status()
            .unwrap()
            .success());
        std::fs::write(repo.path().join("steady"), "alpha\r\nbeta\r\ngamma\r\n").unwrap();
        for attr in ["steady text\n", "steady crlf\n"] {
            std::fs::write(repo.path().join(".gitattributes"), attr).unwrap();
            assert_eq!(
                execute(repo.path(), "git_history", &input).unwrap(),
                historical,
                "clean-filter equivalence is not byte identity"
            );
        }
        std::fs::write(repo.path().join("steady"), "alpha\nbeta\ngamma\nextra").unwrap();
        assert_eq!(
            execute(repo.path(), "git_history", &input).unwrap(),
            historical
        );
        std::fs::remove_file(repo.path().join("steady")).unwrap();
        let before = GIT_CHILDREN.with(std::cell::Cell::get);
        assert_eq!(
            execute(repo.path(), "git_history", &input).unwrap(),
            historical
        );
        assert_eq!(
            GIT_CHILDREN.with(std::cell::Cell::get) - before,
            equal_children,
            "an equal checkout file needs no more Git children than a missing file"
        );
        #[cfg(unix)]
        {
            std::fs::write(repo.path().join("same-content"), "alpha\nbeta\ngamma\n").unwrap();
            std::os::unix::fs::symlink("same-content", repo.path().join("steady")).unwrap();
            assert_eq!(
                execute(repo.path(), "git_history", &input).unwrap(),
                historical
            );
        }
    }

    #[test]
    fn git_history_identical_revision_read_credits_checkout_citations() {
        use crate::sidekick::lanes::{citations, reads};
        let repo = setup();
        commit(
            &repo,
            &[("steady.rs", Some("alpha\nbeta\ngamma\n"))],
            "steady file",
        );
        commit(&repo, &[("file", Some("changed\n"))], "another revision");
        let input = json!({"op":"show", "rev":"HEAD~1:steady.rs", "startLine":2, "endLine":2});
        let output = execute(repo.path(), "git_history", &input).unwrap();
        let reads = reads::tests::tool_read(repo.path(), "git_history", input, &output);
        let checkout_reads: Vec<_> = reads
            .into_iter()
            .filter(|read| read.revision.is_none())
            .collect();
        assert_eq!(
            checkout_reads.len(),
            1,
            "the identical blob also records a checkout read"
        );
        assert!(citations::check("steady.rs:2", repo.path(), &checkout_reads).is_empty());
        assert_eq!(
            citations::check("steady.rs:1-3", repo.path(), &checkout_reads).len(),
            1,
            "unreturned lines cannot be cited"
        );
    }

    #[test]
    fn git_history_whole_file_show_preserves_all_lines_and_explicit_ranges() {
        let repo = setup();
        let large: String = (1..=605).map(|n| format!("row {n}\n")).collect();
        commit(&repo, &[("large", Some(&large))], "large file");
        std::fs::remove_file(repo.path().join("large")).unwrap();
        let rows: String = (1..=605).map(|n| format!("{n:>3}: row {n}\n")).collect();
        let expected = format!("Checkout: {}\n{rows}", repo.path().display());
        assert_eq!(
            execute(
                repo.path(),
                "git_history",
                &json!({"op":"show", "rev":"HEAD:large"})
            )
            .unwrap(),
            expected
        );
        assert_eq!(
            show(
                &repo,
                json!({"op":"show", "rev":"HEAD:large", "startLine":600})
            )
            .unwrap(),
            "600: row 600\n601: row 601\n602: row 602\n603: row 603\n604: row 604\n605: row 605\n"
        );
        assert_eq!(
            show(
                &repo,
                json!({"op":"show", "rev":"HEAD:large", "endLine":605})
            )
            .unwrap()
            .lines()
            .count(),
            605
        );
        commit(
            &repo,
            &[(
                "large",
                Some(&(1..=600).map(|n| format!("row {n}\n")).collect::<String>()),
            )],
            "exactly 600 lines",
        );
        std::fs::remove_file(repo.path().join("large")).unwrap();
        assert_eq!(
            show(&repo, json!({"op":"show", "rev":"HEAD:large"})).unwrap(),
            (1..=600)
                .map(|n| format!("{n:>3}: row {n}\n"))
                .collect::<String>()
        );
    }

    fn stage(repo: &TestCheckout, path: &str, text: &str) {
        std::fs::write(repo.path().join(path), text).unwrap();
        assert!(Command::new("git")
            .current_dir(repo.path())
            .args(["add", "--", path])
            .output()
            .unwrap()
            .status
            .success());
    }

    #[test]
    fn git_history_index_diff_against_head_and_commit() {
        let repo = setup();
        stage(&repo, "file", "staged\n");
        stage(&repo, "other", "not selected\n");
        std::fs::write(repo.path().join("file"), "unstaged\n").unwrap();
        let index = std::fs::read(repo.path().join(".git/index")).unwrap();
        let commit = revision(repo.path(), "HEAD~1").unwrap();
        for (from, to, removed, added) in [
            ("HEAD", "index", "needle", "staged"),
            ("index", "HEAD", "staged", "needle"),
            (commit.as_str(), "index", "old", "staged"),
            ("index", commit.as_str(), "staged", "old"),
        ] {
            let diff = show(
                &repo,
                json!({"op":"diff","from":from,"to":to,"path":"file"}),
            )
            .unwrap();
            assert!(diff.contains(&format!("\n-{removed}\n")), "{diff}");
            assert!(diff.contains(&format!("\n+{added}\n")), "{diff}");
            assert!(!diff.contains("unstaged"), "{diff}");
            assert!(!diff.contains("not selected"), "{diff}");
        }
        let summary = show(
            &repo,
            json!({"op":"diff","from":"HEAD","to":"index","paths":["file"],"summary":true}),
        )
        .unwrap();
        assert!(summary.contains("file |"), "{summary}");
        assert!(!summary.contains("other"), "{summary}");
        assert_eq!(
            std::fs::read(repo.path().join(".git/index")).unwrap(),
            index
        );
        assert_eq!(
            std::fs::read_to_string(repo.path().join("file")).unwrap(),
            "unstaged\n"
        );
    }

    #[test]
    fn git_history_index_file_is_staged_numbered_and_read_only() {
        let repo = setup();
        stage(&repo, "new file", "alpha\nbeta\ngamma\n");
        std::fs::remove_file(repo.path().join("new file")).unwrap();
        let index = std::fs::read(repo.path().join(".git/index")).unwrap();
        assert_eq!(
            show(&repo, json!({"op":"show","rev":"index:new file"})).unwrap(),
            "1: alpha\n2: beta\n3: gamma\n"
        );
        assert_eq!(
            show(
                &repo,
                json!({"op":"show","rev":"index","path":"new file","startLine":2,"endLine":2})
            )
            .unwrap(),
            "2: beta\n"
        );
        assert_eq!(
            std::fs::read(repo.path().join(".git/index")).unwrap(),
            index
        );
        assert!(!repo.path().join("new file").exists());
    }

    #[test]
    fn git_history_index_refuses_ambiguous_spelling() {
        let repo = setup();
        for (kind, name) in [("branch", "index"), ("tag", "INDEX")] {
            assert!(Command::new("git")
                .current_dir(repo.path())
                .args([kind, name])
                .output()
                .unwrap()
                .status
                .success());
        }
        stage(&repo, "file", "staged\n");
        for spelling in ["INDEX", "Index", "index~1", "index^{commit}", "index@{0}"] {
            for arguments in [
                json!({"op":"show","rev":spelling,"path":"file"}),
                json!({"op":"diff","from":"HEAD","to":spelling}),
                json!({"op":"diff","from":spelling,"to":"HEAD"}),
            ] {
                let error = show(&repo, arguments).unwrap_err();
                assert!(error.contains("ambiguous index spelling"), "{error}");
            }
        }
        // The reserved token never silently selects a same-named branch.
        assert_eq!(
            show(&repo, json!({"op":"show","rev":"index:file"})).unwrap(),
            "1: staged\n"
        );
        assert_eq!(
            show(&repo, json!({"op":"show","rev":"refs/heads/index:file"})).unwrap(),
            "1: needle\n"
        );
    }

    #[test]
    fn git_history_index_refuses_unsupported_operations_and_outside_paths() {
        let repo = setup();
        for arguments in [
            json!({"op":"show","rev":"index"}),
            json!({"op":"show","rev":"index:../outside"}),
            json!({"op":"diff","from":"HEAD","to":"index","path":"../outside"}),
            json!({"op":"diff","from":"index","to":"index"}),
            json!({"op":"log","range":"HEAD..index"}),
        ] {
            assert!(show(&repo, arguments).is_err());
        }
    }

    #[test]
    fn git_history_refuses_ambiguous_commit_names() {
        let repo = setup();
        for kind in ["branch", "tag"] {
            assert!(Command::new("git")
                .current_dir(repo.path())
                .args([kind, "same-name"])
                .output()
                .unwrap()
                .status
                .success());
        }
        for arguments in [
            json!({"op":"show","rev":"same-name:file"}),
            json!({"op":"diff","from":"same-name","to":"index"}),
        ] {
            assert_eq!(
                show(&repo, arguments).unwrap_err(),
                "ambiguous revision `same-name`"
            );
        }
        assert!(show(
            &repo,
            json!({"op":"diff","from":"refs/heads/same-name","to":"index"})
        )
        .is_ok());
    }

    #[test]
    fn git_history_long_lines_remain_recoverable_at_head_and_index() {
        let repo = setup();
        let long = format!("{{\"value\":\"{}\"}}", "é".repeat(20_000));
        assert_eq!(long.len(), 40_012);
        commit(
            &repo,
            &[("minified.json", Some(&format!("{long}\ntail\n")))],
            "long line",
        );
        stage(&repo, "minified.json", &format!("{long}\ntail\n"));
        for rev in ["HEAD", "index"] {
            let first = show(&repo, json!({"op":"show","rev":rev,"path":"minified.json"})).unwrap();
            assert_eq!(first, format!("1: {long}\n2: tail\n"));
            assert_eq!(
                show(
                    &repo,
                    json!({"op":"show","rev":rev,"path":"minified.json","startLine":2})
                )
                .unwrap(),
                "2: tail\n"
            );
        }
        stage(&repo, "minified.json", &format!("header\n{long}\ntail\n"));
        let first = show(&repo, json!({"op":"show","rev":"index:minified.json"})).unwrap();
        assert_eq!(first, format!("1: header\n2: {long}\n3: tail\n"));
        assert_eq!(
            show(
                &repo,
                json!({"op":"show","rev":"index:minified.json","endLine":1})
            )
            .unwrap(),
            "1: header\n"
        );
    }

    #[test]
    fn git_history_file_at_revision_is_numbered_from_one() {
        let repo = setup();
        commit(&repo, &[("three", Some("alpha\nbeta\ngamma\n"))], "three");
        assert_eq!(
            show(&repo, json!({"op":"show","rev":"HEAD:three"})).unwrap(),
            "1: alpha\n2: beta\n3: gamma\n"
        );
        assert_eq!(
            show(&repo, json!({"op":"show","rev":"HEAD","path":"three"})).unwrap(),
            "1: alpha\n2: beta\n3: gamma\n",
            "rev plus path reads the same file as rev:path"
        );
    }
    #[test]
    fn git_history_file_line_range_keeps_original_numbers() {
        let repo = setup();
        let twelve: String = (1..=12).map(|n| format!("row {n}\n")).collect();
        commit(&repo, &[("twelve", Some(&twelve))], "twelve");
        assert_eq!(
            show(
                &repo,
                json!({"op":"show","rev":"HEAD:twelve","startLine":9,"endLine":11})
            )
            .unwrap(),
            " 9: row 9\n10: row 10\n11: row 11\n"
        );
        assert_eq!(
            show(
                &repo,
                json!({"op":"show","rev":"HEAD:twelve","startLine":11,"endLine":99})
            )
            .unwrap(),
            "11: row 11\n12: row 12\n",
            "an endLine past the end stops at the last line"
        );
        assert_eq!(
            show(&repo, json!({"op":"show","rev":"HEAD:twelve","endLine":2})).unwrap(),
            "1: row 1\n2: row 2\n"
        );
        assert!(show(
            &repo,
            json!({"op":"show","rev":"HEAD:twelve","startLine":13})
        )
        .is_err());
        assert!(show(
            &repo,
            json!({"op":"show","rev":"HEAD:twelve","startLine":5,"endLine":4})
        )
        .is_err());
        let diff_without_range = execute(
            repo.path(),
            "git_history",
            &json!({"op":"diff","from":"HEAD~1","to":"HEAD","startLine":2}),
        )
        .unwrap();
        assert_eq!(
            notice_and_body(&repo, &diff_without_range)
                .0
                .first()
                .copied(),
            Some("startLine and endLine only apply to one file; this is the whole change.")
        );
        assert!(
            diff_without_range.contains("+row 3"),
            "{diff_without_range}"
        );

        // A file far larger than the output cap can still be paged to its end.
        let large: String = (1..=6000).map(|n| format!("line number {n}\n")).collect();
        assert!(large.len() > crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES);
        commit(&repo, &[("large", Some(&large))], "large");
        let (full, pages) = collect_pages(
            repo.path(),
            "git_history",
            json!({"op":"show","rev":"HEAD:large","startLine":1}),
        );
        assert!(pages > 1);
        let content = body(repo.path(), Ok(full)).unwrap();
        assert_eq!(
            content,
            (1..=6000)
                .map(|n| format!("{n:>4}: line number {n}\n"))
                .collect::<String>()
        );
        assert_eq!(
            show(
                &repo,
                json!({"op":"show","rev":"HEAD:large","startLine":5999})
            )
            .unwrap(),
            "5999: line number 5999\n6000: line number 6000\n"
        );
    }
    #[test]
    fn git_history_file_absent_from_checkout_is_read_numbered_at_its_revision() {
        let repo = setup();
        commit(&repo, &[("gone", Some("kept\nin history\n"))], "add gone");
        commit(&repo, &[("gone", None)], "remove gone");
        assert!(!repo.path().join("gone").exists());
        assert_eq!(
            show(&repo, json!({"op":"show","rev":"HEAD~1:gone"})).unwrap(),
            "1: kept\n2: in history\n"
        );
        assert!(show(&repo, json!({"op":"show","rev":"HEAD:gone"})).is_err());
    }
    #[test]
    fn git_history_option_injection_is_fenced() {
        let repo = setup();
        let args = revision_args("--output=x");
        assert_eq!(
            args[2], "--end-of-options",
            "option-looking revisions must be fenced before git sees them"
        );
        let error = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show","rev":"--output=x"}),
        )
        .unwrap_err();
        assert!(
            error.contains("--output=x") && error.contains("refused"),
            "{error}"
        );
    }

    #[test]
    fn git_history_option_looking_ranges_and_paths_are_refused_by_name() {
        let repo = setup();
        for request in [
            json!({"op":"log", "range":"HEAD..-HEAD"}),
            json!({"op":"diff", "from":"-HEAD", "to":"HEAD"}),
            json!({"op":"show", "rev":"HEAD", "path":"-file"}),
        ] {
            let error = execute(repo.path(), "git_history", &request).unwrap_err();
            assert!(error.contains("refused") && error.contains('-'), "{error}");
        }
    }
    #[test]
    fn git_history_refuses_unknown_and_outside_paths() {
        let repo = setup();
        assert!(execute(
            repo.path(),
            "git_history",
            &json!({"op":"show","rev":"unknown"})
        )
        .is_err());
        assert!(execute(
            repo.path(),
            "git_history",
            &json!({"op":"show","rev":"HEAD","path":"../outside"})
        )
        .is_err());
    }
    #[test]
    fn git_history_disables_hooks_and_fsmonitor() {
        let repo = setup();
        let marker = repo.path().join("marker");
        let script = "#!/bin/sh\ntouch marker\n";
        let hook =
            prefrontal_test_support::write_fake_tool(repo.path(), "evil-hook", script).unwrap();
        let hooks = repo.path().join("hooks");
        std::fs::create_dir(&hooks).unwrap();
        #[cfg(unix)]
        std::fs::copy(&hook, hooks.join("post-index-change")).unwrap();
        // Git for Windows runs its own shell to interpret shebang hooks.
        #[cfg(windows)]
        std::fs::write(hooks.join("post-index-change"), script).unwrap();
        for (key, value) in [("core.fsmonitor", &hook), ("core.hooksPath", &hooks)] {
            assert!(Command::new("git")
                .current_dir(repo.path())
                .args(["config", key, value.to_str().unwrap()])
                .status()
                .unwrap()
                .success());
        }
        for arguments in [
            json!({"op":"log"}),
            json!({"op":"show","rev":"HEAD:file"}),
            json!({"op":"diff","from":"HEAD~1","to":"HEAD"}),
            json!({"op":"show","rev":"index:file"}),
            json!({"op":"diff","from":"HEAD","to":"index"}),
        ] {
            execute(repo.path(), "git_history", &arguments).unwrap();
        }
        assert!(!marker.exists());
    }

    fn fixture_git(repo: &TestCheckout, args: &[&str]) -> String {
        let output = Command::new("git")
            .current_dir(repo.path())
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn commit_with_message(repo: &TestCheckout, parent: &str, message: &str) -> String {
        fixture_git(
            repo,
            &["commit-tree", "HEAD^{tree}", "-p", parent, "-m", message],
        )
    }

    /// Split a successful reply into its leading notice lines, checkout line, and body.
    fn notice_and_body<'a>(repo: &TestCheckout, output: &'a str) -> (Vec<&'a str>, &'a str) {
        let header = format!("Checkout: {}\n", repo.path().display());
        let (prefix, body) = output
            .split_once(&header)
            .unwrap_or_else(|| panic!("reply must contain {header:?}: {output:?}"));
        let notices = if prefix.is_empty() {
            Vec::new()
        } else {
            assert!(
                prefix.ends_with('\n'),
                "notice lines end in newline: {prefix:?}"
            );
            prefix[..prefix.len() - 1].lines().collect()
        };
        (notices, body)
    }

    #[test]
    fn git_history_log_range_accepts_a_single_revision() {
        let repo = setup();
        commit(&repo, &[("file", Some("third\n"))], "third commit");
        fixture_git(&repo, &["branch", "topic-branch", "HEAD~2"]);
        fixture_git(&repo, &["update-ref", "refs/remotes/origin/main", "HEAD~2"]);

        for range in ["HEAD~2", "topic-branch", "origin/main"] {
            let output = execute(
                repo.path(),
                "git_history",
                &json!({"op":"log", "range":range}),
            )
            .unwrap_or_else(|error| panic!("range {range}: {error}"));
            let (_, body) = notice_and_body(&repo, &output);
            assert!(body.contains("first"), "{range}: {body}");
            assert!(!body.contains("second"), "{range}: {body}");
            assert!(!body.contains("third commit"), "{range}: {body}");
        }

        let head_parent = execute(
            repo.path(),
            "git_history",
            &json!({"op":"log", "range":"HEAD~1"}),
        )
        .unwrap();
        assert!(head_parent.contains("second"), "{head_parent}");
        assert!(head_parent.contains("first"), "{head_parent}");
        assert!(!head_parent.contains("third commit"), "{head_parent}");

        let sha = fixture_git(&repo, &["rev-parse", "HEAD"]);
        let by_sha = execute(
            repo.path(),
            "git_history",
            &json!({"op":"log", "range":sha, "count":1}),
        )
        .unwrap();
        assert!(by_sha.contains("third commit"), "{by_sha}");
        assert!(!by_sha.contains("second"), "{by_sha}");
    }

    #[test]
    fn git_history_log_range_all_includes_branches_remotes_and_tags() {
        let repo = setup();
        let head = fixture_git(&repo, &["rev-parse", "HEAD"]);
        let branch_sha = commit_with_message(&repo, &head, "branch-only-subject");
        fixture_git(
            &repo,
            &["update-ref", "refs/heads/branch-only", &branch_sha],
        );
        let remote_sha = commit_with_message(&repo, &head, "remote-only-subject");
        fixture_git(
            &repo,
            &["update-ref", "refs/remotes/origin/remote-only", &remote_sha],
        );
        let tag_sha = commit_with_message(&repo, &head, "tag-only-subject");
        fixture_git(&repo, &["update-ref", "refs/tags/tag-only", &tag_sha]);
        // One branch of a missing commit must not hide the history of the others.
        std::fs::write(
            repo.path().join(".git/refs/heads/broken"),
            format!("{}\n", "1".repeat(40)),
        )
        .unwrap();

        let output = execute(
            repo.path(),
            "git_history",
            &json!({"op":"log", "range":"--all", "count":50}),
        )
        .unwrap();
        for expected in [
            "branch-only-subject",
            "remote-only-subject",
            "tag-only-subject",
            "second",
            "first",
        ] {
            assert!(output.contains(expected), "missing {expected}: {output}");
        }
    }

    #[test]
    fn git_history_log_range_all_pickaxe_bounds_all_refs_newest_thousand() {
        use std::io::Write;

        let repo = TestCheckout::new();
        assert!(Command::new("git")
            .current_dir(repo.path())
            .args(["init", "--initial-branch=main"])
            .status()
            .unwrap()
            .success());
        let mut import = Command::new("git")
            .current_dir(repo.path())
            .args(["fast-import", "--quiet"])
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = import.stdin.take().unwrap();
        for index in 0..1200_u32 {
            let msg = format!("base commit {index:04}");
            let timestamp = 2_000_000 + index;
            writeln!(input, "commit refs/heads/main\ncommitter Test <test@example.invalid> {timestamp} +0000\ndata {}\n{msg}\nM 100644 inline counter\ndata {}\n{index}", msg.len(), index.to_string().len()).unwrap();
            if index == 0 {
                let content = "ancient-all-refs-needle\n";
                writeln!(
                    input,
                    "M 100644 inline ancient\ndata {}\n{content}",
                    content.len()
                )
                .unwrap();
            }
            writeln!(input).unwrap();
        }
        for side in 0..3_u32 {
            let msg = if side == 0 {
                "side needle commit".to_owned()
            } else {
                format!("side commit {side}")
            };
            let timestamp = 2_001_200 + side;
            let mut block = format!(
                "commit refs/heads/side\ncommitter Test <test@example.invalid> {timestamp} +0000\ndata {}\n{msg}\n",
                msg.len()
            );
            if side == 0 {
                block.push_str("from refs/heads/main\n");
                let content = "side-branch-needle\n";
                block.push_str(&format!(
                    "M 100644 inline sidefile\ndata {}\n{content}\n",
                    content.len()
                ));
            }
            block.push('\n');
            input.write_all(block.as_bytes()).unwrap();
        }
        drop(input);
        assert!(import.wait().unwrap().success());
        fixture_git(&repo, &["tag", "side-tag", "refs/heads/side"]);
        fixture_git(
            &repo,
            &["update-ref", "refs/remotes/origin/side", "refs/heads/side"],
        );

        let note = "Searched only the newest 1,000 commits. To search older history, give a path or a revision range.";
        let bounded = execute(
            repo.path(),
            "git_history",
            &json!({"op":"log", "range":"--all", "pickaxe":"side-branch-needle"}),
        )
        .unwrap();
        assert!(bounded.contains(note), "{bounded}");
        assert!(bounded.contains("side needle commit"), "{bounded}");

        let older = execute(
            repo.path(),
            "git_history",
            &json!({"op":"log", "range":"--all", "pickaxe":"ancient-all-refs-needle"}),
        )
        .unwrap();
        assert!(older.contains(note), "{older}");
        assert!(!older.contains("base commit 0000"), "{older}");
    }

    #[test]
    fn git_history_diff_defaults_missing_endpoints() {
        let repo = setup();
        stage(&repo, "file", "staged change\n");
        let from_head = execute(
            repo.path(),
            "git_history",
            &json!({"op":"diff", "to":"index"}),
        )
        .unwrap();
        let (notices, body) = notice_and_body(&repo, &from_head);
        assert!(body.contains("+staged change"), "{from_head}");
        assert!(
            notices
                .first()
                .is_some_and(|n| n.contains("HEAD") && n.contains("from")),
            "expected notice naming HEAD default: {notices:?}"
        );

        stage(&repo, "file", "index version\n");
        std::fs::write(repo.path().join("file"), "worktree version\n").unwrap();
        let to_worktree = execute(
            repo.path(),
            "git_history",
            &json!({"op":"diff", "from":"index"}),
        )
        .unwrap();
        let (notices, body) = notice_and_body(&repo, &to_worktree);
        assert!(body.contains("+worktree version"), "{to_worktree}");
        assert!(
            notices
                .first()
                .is_some_and(|n| n.contains("WORKTREE") && n.contains("to")),
            "expected notice naming WORKTREE default: {notices:?}"
        );

        let both_defaulted = execute(repo.path(), "git_history", &json!({"op":"diff"})).unwrap();
        assert!(
            both_defaulted.contains("worktree version"),
            "{both_defaulted}"
        );
        assert!(
            notice_and_body(&repo, &both_defaulted).0.len() >= 1,
            "both defaulted endpoints must be explained: {both_defaulted}"
        );

        let non_string = execute(
            repo.path(),
            "git_history",
            &json!({"op":"diff", "from":3, "to":"HEAD"}),
        );
        assert!(non_string.is_err(), "non-string from is not a missing from");
    }

    #[test]
    fn git_history_diff_with_only_rev_shows_own_change_including_root() {
        let repo = setup();
        commit(&repo, &[("extra", Some("only in third\n"))], "third");
        std::fs::write(repo.path().join("file"), "dirty disk change\n").unwrap();

        let own = execute(
            repo.path(),
            "git_history",
            &json!({"op":"diff", "rev":"HEAD~1"}),
        )
        .unwrap();
        let (notices, body) = notice_and_body(&repo, &own);
        assert!(!notices.is_empty(), "rev-only diff explains its endpoints");
        assert!(body.contains("+needle"), "{own}");
        assert!(body.contains("-old"), "{own}");
        assert!(!body.contains("only in third"), "{own}");
        assert!(!body.contains("dirty disk change"), "{own}");

        let single = TestCheckout::new();
        fixture_git(&single, &["init"]);
        fixture_git(&single, &["config", "user.name", "Reader"]);
        fixture_git(&single, &["config", "user.email", "reader@example.invalid"]);
        std::fs::write(single.path().join("root-file"), "root content\n").unwrap();
        fixture_git(&single, &["add", "root-file"]);
        fixture_git(&single, &["commit", "-m", "root commit"]);
        let root = fixture_git(&single, &["rev-parse", "HEAD"]);
        let root_diff = execute(
            single.path(),
            "git_history",
            &json!({"op":"diff", "rev":root, "path":"root-file"}),
        )
        .unwrap();
        let (_, body) = notice_and_body(&single, &root_diff);
        assert!(body.contains("+root content"), "{root_diff}");
        assert!(body.contains("root-file"), "{root_diff}");
    }

    #[test]
    fn git_history_show_without_rev_uses_from_range_or_head() {
        let repo = setup();
        let head = execute(repo.path(), "git_history", &json!({"op":"show"})).unwrap();
        let (notices, body) = notice_and_body(&repo, &head);
        assert_eq!(
            notices,
            vec!["Showing HEAD, because the call named no revision."]
        );
        assert!(body.contains("second"), "{head}");

        let from_rev = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "from":"HEAD~1", "to":"HEAD"}),
        )
        .unwrap();
        let (notices, body) = notice_and_body(&repo, &from_rev);
        assert!(!notices.is_empty(), "from default must be explained");
        assert!(body.contains("first"), "{from_rev}");
        assert!(!body.contains("second"), "{from_rev}");

        let from_file = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "from":"HEAD~1:file"}),
        )
        .unwrap();
        let (notices, body) = notice_and_body(&repo, &from_file);
        assert!(
            !notices.is_empty(),
            "from rev:path default must be explained"
        );
        assert_eq!(body, "1: old\n");

        let from_range = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "range":"HEAD~1", "count":1}),
        )
        .unwrap();
        let (notices, body) = notice_and_body(&repo, &from_range);
        assert!(!notices.is_empty(), "range default must be explained");
        assert!(body.contains("first"), "{from_range}");
        assert!(!body.contains("second"), "{from_range}");

        let range_not_single = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "range":"HEAD~1..HEAD"}),
        )
        .unwrap();
        assert_eq!(
            notice_and_body(&repo, &range_not_single).0,
            vec!["Showing HEAD, because the call named no revision."]
        );
        assert!(range_not_single.contains("second"), "{range_not_single}");
    }

    #[test]
    fn git_history_show_line_range_from_single_paths_and_dropped_elsewhere() {
        let repo = setup();
        let twelve: String = (1..=12).map(|n| format!("row {n}\n")).collect();
        commit(&repo, &[("twelve", Some(&twelve))], "twelve rows");

        let file = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "rev":"HEAD", "paths":["twelve"], "startLine":3, "endLine":4}),
        )
        .unwrap();
        let (notices, body) = notice_and_body(&repo, &file);
        assert_eq!(body, "3: row 3\n4: row 4\n", "{file}");
        assert!(!notices.is_empty(), "using paths[0] as path is explained");

        let dropped = "startLine and endLine only apply to one file; this is the whole change.";
        let whole_commit = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "rev":"HEAD", "startLine":1, "endLine":3}),
        )
        .unwrap();
        assert_eq!(
            notice_and_body(&repo, &whole_commit).0.first().copied(),
            Some(dropped),
            "{whole_commit}"
        );
        assert!(whole_commit.contains("twelve rows"), "{whole_commit}");

        let diff = execute(
            repo.path(),
            "git_history",
            &json!({"op":"diff", "from":"HEAD~1", "to":"HEAD", "startLine":2, "endLine":2}),
        )
        .unwrap();
        assert_eq!(
            notice_and_body(&repo, &diff).0.first().copied(),
            Some(dropped),
            "{diff}"
        );
        assert!(diff.contains("+row 3"), "{diff}");
    }

    #[test]
    fn git_history_show_folder_limits_commit_to_folder() {
        let repo = setup();
        std::fs::create_dir(repo.path().join("dir")).unwrap();
        commit(
            &repo,
            &[
                ("dir/inner.txt", Some("inner change\n")),
                ("top.txt", Some("top change\n")),
            ],
            "mixed folder commit",
        );

        let folder = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "rev":"HEAD", "path":"dir"}),
        )
        .unwrap();
        let (notices, body) = notice_and_body(&repo, &folder);
        assert!(!notices.is_empty(), "folder interpretation is explained");
        assert!(body.contains("mixed folder commit"), "{folder}");
        assert!(body.contains("dir/inner.txt"), "{folder}");
        assert!(!body.contains("top.txt"), "{folder}");

        let dot = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "rev":"HEAD", "path":"."}),
        )
        .unwrap();
        assert!(dot.contains("mixed folder commit"), "{dot}");
        assert!(dot.contains("top.txt"), "{dot}");
        assert!(dot.contains("dir/inner.txt"), "{dot}");
    }

    #[test]
    fn git_history_unknown_revision_error_names_revision_and_origin() {
        let repo = setup();
        fixture_git(
            &repo,
            &["update-ref", "refs/remotes/origin/remote-topic", "HEAD"],
        );

        for args in [
            json!({"op":"show", "rev":"missing-topic"}),
            json!({"op":"log", "range":"missing-topic"}),
            json!({"op":"diff", "from":"missing-topic", "to":"HEAD"}),
            json!({"op":"show", "rev":"missing-topic:file"}),
        ] {
            let error = execute(repo.path(), "git_history", &args).unwrap_err();
            assert!(
                error.contains("this checkout has no revision `missing-topic`"),
                "{args}: {error}"
            );
            assert!(error.contains("origin/missing-topic"), "{args}: {error}");
        }

        let remote_hint = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "rev":"remote-topic"}),
        )
        .unwrap_err();
        assert!(
            remote_hint.contains("this checkout has no revision `remote-topic`"),
            "{remote_hint}"
        );
        assert!(remote_hint.contains("origin/remote-topic"), "{remote_hint}");
        assert!(
            remote_hint.contains("exists") && !remote_hint.contains("does not exist"),
            "must say origin/remote-topic exists: {remote_hint}"
        );

        let missing_remote = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "rev":"missing-topic"}),
        )
        .unwrap_err();
        assert!(
            missing_remote.contains("does not exist") || missing_remote.contains("not found"),
            "must say origin/missing-topic does not exist: {missing_remote}"
        );

        let sha_like = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "rev":"deadbeefdeadbeef"}),
        )
        .unwrap_err();
        assert!(
            sha_like.contains("this checkout has no revision `deadbeefdeadbeef`"),
            "{sha_like}"
        );
        assert!(!sha_like.contains("origin/"), "{sha_like}");
    }

    #[test]
    fn git_history_missing_path_error_names_path_rev_and_uncommitted_worktree() {
        let repo = setup();
        std::fs::write(repo.path().join("scratch-only.txt"), "not committed\n").unwrap();

        let error = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "rev":"HEAD", "path":"scratch-only.txt"}),
        )
        .unwrap_err();
        assert!(
            error.contains("`scratch-only.txt` doesn't exist at `HEAD`"),
            "{error}"
        );
        assert!(
            error.contains("it exists in the working tree but isn't committed; read it with read"),
            "{error}"
        );

        let embedded = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "rev":"HEAD~1:scratch-only.txt"}),
        )
        .unwrap_err();
        assert!(
            embedded.contains("`scratch-only.txt` doesn't exist at `HEAD~1`"),
            "{embedded}"
        );
        assert!(
            embedded
                .contains("it exists in the working tree but isn't committed; read it with read"),
            "{embedded}"
        );

        let absent = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "rev":"HEAD", "path":"never-anywhere.txt"}),
        )
        .unwrap_err();
        assert!(
            absent.contains("`never-anywhere.txt` doesn't exist at `HEAD`"),
            "{absent}"
        );
        assert!(!absent.contains("working tree"), "{absent}");

        commit(
            &repo,
            &[("later.txt", Some("committed now\n"))],
            "add later",
        );
        let older_rev = execute(
            repo.path(),
            "git_history",
            &json!({"op":"show", "rev":"HEAD~1", "path":"later.txt"}),
        )
        .unwrap_err();
        assert!(
            older_rev.contains("`later.txt` doesn't exist at `HEAD~1`"),
            "{older_rev}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn git_history_git_refusal_uses_git_first_line_and_drains_huge_stderr() {
        let checkout = TestCheckout::new();
        let noisy = prefrontal_test_support::write_fake_tool(
            checkout.path(),
            "noisy-git",
            "#!/bin/sh\necho 'fatal: custom huge failure marker' >&2\ni=0\nwhile [ \"$i\" -lt 30000 ]; do\n  echo 'noise line to fill stderr well past the four KiB capture cap so a full pipe would block' >&2\n  i=$((i + 1))\ndone\nexit 1\n",
        )
        .unwrap();
        let started = Instant::now();
        let error = git_with_deadline(
            checkout.path(),
            &[],
            noisy.as_os_str(),
            Duration::from_secs(15),
        )
        .unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "huge stderr must drain without hanging: {error}"
        );
        assert!(error.contains("custom huge failure marker"), "{error}");
        assert!(!error.contains("fatal: "), "{error}");
        assert!(!error.contains("noise line"), "{error}");
        assert!(!error.contains("timed out"), "{error}");

        let long_line = prefrontal_test_support::write_fake_tool(
            checkout.path(),
            "long-line-git",
            "#!/bin/sh\nprintf 'fatal: ' >&2\ni=0\nwhile [ \"$i\" -lt 120 ]; do printf 'abcdefghij' >&2; i=$((i + 1)); done\nprintf '\\033\\txy\\r\\nsecond line ignored\\n' >&2\nexit 1\n",
        )
        .unwrap();
        let error = git_with_deadline(
            checkout.path(),
            &[],
            long_line.as_os_str(),
            Duration::from_secs(10),
        )
        .unwrap_err();
        assert_eq!(error.chars().count(), 300, "{error}");
        assert!(
            error.chars().all(|c| c.is_ascii_alphanumeric()),
            "{error:?}"
        );
    }

    #[test]
    fn git_history_option_named_branches_cannot_be_smuggled_and_ambiguity_stays() {
        let repo = setup();
        fixture_git(&repo, &["update-ref", "refs/heads/--all", "HEAD"]);
        fixture_git(&repo, &["update-ref", "refs/heads/-p", "HEAD"]);
        let head = fixture_git(&repo, &["rev-parse", "HEAD"]);
        let other_sha = commit_with_message(&repo, &head, "other-branch-only-commit");
        fixture_git(
            &repo,
            &["update-ref", "refs/heads/other-branch", &other_sha],
        );

        // Exact `--all` means all refs, not a branch that happens to be named `--all`.
        let all = execute(
            repo.path(),
            "git_history",
            &json!({"op":"log", "range":"--all", "count":50}),
        )
        .unwrap();
        assert!(all.contains("other-branch-only-commit"), "{all}");

        for args in [
            json!({"op":"show", "rev":"--all"}),
            json!({"op":"show", "rev":"-p"}),
            json!({"op":"log", "range":"-p"}),
            json!({"op":"log", "range":"--all~1"}),
            json!({"op":"diff", "from":"-p", "to":"HEAD"}),
            json!({"op":"diff", "from":"HEAD", "to":"-p"}),
            json!({"op":"log", "range":"--all..HEAD"}),
            json!({"op":"show", "from":"--all"}),
            json!({"op":"show", "range":"--all"}),
            json!({"op":"show", "from":"-p"}),
            json!({"op":"log", "range":"HEAD...HEAD"}),
            json!({"op":"show", "range":"HEAD...HEAD"}),
            json!({"op":"log", "range":"refs/tags/*"}),
            json!({"op":"show", "range":"v*"}),
            json!({"op":"show", "from":"HEAD:../outside"}),
            json!({"op":"diff", "rev":"HEAD", "path":"../outside"}),
        ] {
            let error = execute(repo.path(), "git_history", &args).unwrap_err();
            assert!(
                error.contains("refused") || error.contains("outside"),
                "must stay refused: {args}: {error}"
            );
        }

        fixture_git(&repo, &["branch", "same-name", "HEAD"]);
        fixture_git(&repo, &["tag", "same-name", "HEAD"]);
        for args in [
            json!({"op":"show", "rev":"same-name"}),
            json!({"op":"log", "range":"same-name"}),
            json!({"op":"diff", "from":"same-name", "to":"HEAD"}),
        ] {
            let error = execute(repo.path(), "git_history", &args).unwrap_err();
            assert!(error.contains("ambiguous"), "{args}: {error}");
            assert!(!error.contains("no revision"), "{args}: {error}");
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub struct TestCheckout(PathBuf);
#[cfg(any(test, feature = "test-support"))]
impl TestCheckout {
    pub fn new() -> Self {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = prefrontal_test_support::scratch_root().join(format!(
            "core-reader-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    pub fn path(&self) -> &Path {
        &self.0
    }
}
#[cfg(any(test, feature = "test-support"))]
impl Drop for TestCheckout {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
