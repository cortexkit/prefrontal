use super::work_ports::WorkPorts;
use super::work_service::WorkService;
use crate::op_error::ManagerOpError;
use crate::worktree;
use prefrontal_core::work_graph::{types::RestampWorkItemInput, WorkGraphStore};
use prefrontal_core_store::{AlfonsoCoreStore, CommitMapRestampStamp};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn refuse(code: &'static str) -> ManagerOpError {
    let message = match code {
        "invalid_commit_map_arguments" => "restamp by commit map needs an absolute root, an absolute commit_map path and non-empty notes, and takes no other argument",
        "restamp_registry_unavailable" => "restamp by commit map could not read the registered projects to check root; nothing was restamped; try again",
        "restamp_root_not_registered" => "restamp by commit map: root is not the top folder of a registered project's git repository; nothing was restamped",
        "invalid_commit_map" => "restamp by commit map: commit_map is not a readable commit map (an old/new header, then one old and one new full commit id per line, each old id once); nothing was restamped",
        "restamp_local_branches_unavailable" => "restamp by commit map could not read the repository's local branches; nothing was restamped",
        "restamp_ancestry_check_failed" => "restamp by commit map could not check whether a commit is reachable from any local branch; items before it may already be restamped; run it again, since a repeat changes nothing already done",
        _ => "restamp by commit map failed while recording corrections; items before the failure may already be restamped; run it again, since a repeat changes nothing already done",
    };
    ManagerOpError {
        code,
        message: message.into(),
    }
}

fn canonical_repository_root(directory: &str) -> Option<PathBuf> {
    let root = worktree::repository_root(directory).ok()?;
    // Git for Windows reports an ordinary drive path, unlike filesystem canonicalization.
    Path::new(&root).canonicalize().ok()
}

fn commit_map_fields(line: &str) -> impl Iterator<Item = &str> {
    line.split([' ', '\t']).filter(|field| !field.is_empty())
}

fn parse_commit_map(bytes: &[u8]) -> Result<HashMap<String, Option<String>>, ManagerOpError> {
    // Name the line and the problem, so a hand-edited map can be fixed without guessing.
    let malformed = |detail: String| {
        let mut error = refuse("invalid_commit_map");
        error.message = format!("{} ({detail})", error.message);
        error
    };
    let mut lines = std::str::from_utf8(bytes)
        .map_err(|_| malformed("the file is not UTF-8 text".into()))?
        .lines()
        .enumerate();
    if !lines
        .next()
        .is_some_and(|(_, line)| commit_map_fields(line).eq(["old", "new"]))
    {
        return Err(malformed("line 1 must be the header `old new`".into()));
    }
    let full_sha = |id: &str| id.len() == 40 && id.bytes().all(|byte| byte.is_ascii_hexdigit());
    let is_zero = |id: &str| id.bytes().all(|byte| byte == b'0');
    let mut map = HashMap::new();
    let mut first_line = HashMap::new();
    for (index, line) in lines {
        let number = index + 1;
        // A blank line is malformed too: git filter-repo never writes one.
        if line.trim().is_empty() {
            return Err(malformed(format!("line {number} is blank")));
        }
        let mut fields = commit_map_fields(line);
        let old = fields.next().filter(|id| full_sha(id) && !is_zero(id));
        let new = fields.next().filter(|id| full_sha(id));
        let (Some(old), Some(new), None) = (old, new, fields.next()) else {
            return Err(malformed(format!(
                "line {number} is not one old and one new full 40-character commit id"
            )));
        };
        let old = old.to_ascii_lowercase();
        let new = (!is_zero(new)).then(|| new.to_ascii_lowercase());
        if let Some(first) = first_line.insert(old.clone(), number) {
            return Err(malformed(format!(
                "line {number} repeats the old id {old} from line {first}"
            )));
        }
        map.insert(old, new);
    }
    Ok(map)
}

#[derive(Default, Serialize)]
struct Rows {
    count: usize,
    ids: Vec<String>,
}

impl Rows {
    fn push(&mut self, id: String) {
        self.count += 1;
        if self.ids.len() < 20 {
            self.ids.push(id);
        }
    }
}

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct UnintegratedRows {
    dropped: Rows,
    unreachable: Rows,
}

impl WorkService {
    pub(super) async fn restamp_commit_map(
        &self,
        ports: &dyn WorkPorts,
        params: &Value,
    ) -> Result<Value, ManagerOpError> {
        let invalid = || refuse("invalid_commit_map_arguments");
        let args = params.as_object().ok_or_else(invalid)?;
        if args.keys().any(|key| {
            !matches!(
                key.as_str(),
                "root"
                    | "commit_map"
                    | "notes"
                    | "callerSessionID"
                    | "idempotency_key"
                    | "idempotencyKey"
            )
        }) {
            return Err(invalid());
        }
        let absolute = |key| {
            params[key]
                .as_str()
                .filter(|path| Path::new(path).is_absolute())
                .map(str::to_owned)
                .ok_or_else(invalid)
        };
        let root = absolute("root")?;
        let map_path = absolute("commit_map")?;
        let notes = params["notes"]
            .as_str()
            .filter(|notes| !notes.trim().is_empty())
            .ok_or_else(invalid)?
            .to_owned();
        let caller = params["callerSessionID"]
            .as_str()
            .filter(|caller| !caller.trim().is_empty())
            .ok_or_else(invalid)?
            .to_owned();
        let registry = ports
            .projects_consumer()
            .enumerate()
            .await
            .map_err(|_| refuse("restamp_registry_unavailable"))?;
        let store = Arc::clone(&self.ctx.store);
        let diagnostics = Arc::clone(&self.unshipped_settled_work);
        crate::call_keepalive::blocking::run_until_cancel(
            crate::call_keepalive::work_sender(),
            move || {
                let registered = registry
                    .projects
                    .iter()
                    .filter(|project| !project.implicit)
                    .flat_map(|project| &project.roots);
                let root_path = Path::new(&root);
                let canonical = root_path
                    .canonicalize()
                    .map_err(|_| refuse("restamp_root_not_registered"))?;
                if !registered
                    .into_iter()
                    .any(|name| Path::new(name).canonicalize().as_ref().ok() == Some(&canonical))
                    || canonical_repository_root(&root).as_deref() != Some(canonical.as_path())
                {
                    return Err(refuse("restamp_root_not_registered"));
                }
                let root = canonical
                    .to_str()
                    .ok_or_else(|| refuse("restamp_root_not_registered"))?;
                if !Path::new(&map_path).is_file() {
                    return Err(refuse("invalid_commit_map"));
                }
                let bytes = std::fs::read(&map_path).map_err(|_| refuse("invalid_commit_map"))?;
                let map = parse_commit_map(&bytes)?;
                let digest = format!("{:x}", Sha256::digest(&bytes));
                apply_commit_map(&store, &diagnostics, root, &map, &digest, &notes, &caller)
            },
        )
        .await
        .map_err(|_| refuse("restamp_commit_map_failed"))?
    }
}

fn apply_commit_map(
    store: &AlfonsoCoreStore,
    diagnostics: &crate::diagnostics_unshipped::State,
    root: &str,
    map: &HashMap<String, Option<String>>,
    digest: &str,
    notes: &str,
    caller: &str,
) -> Result<Value, ManagerOpError> {
    // Use one snapshot of local branches for both checks. Delivery refs can keep old tips
    // alive after a rewrite, but they do not prove a commit is on a branch.
    let tips: Vec<_> = worktree::branch_tips(root)
        .map_err(|_| refuse("restamp_local_branches_unavailable"))?
        .into_iter()
        .filter(|(reference, _)| reference.starts_with("refs/heads/"))
        .map(|(reference, tip)| (reference, tip.commit))
        .collect();
    let candidates = store
        .commit_map_restamp_candidates(digest, caller)
        .map_err(|_| refuse("restamp_commit_map_failed"))?;
    let mut restamped = Rows::default();
    let mut unintegrated = UnintegratedRows::default();
    let mut skipped_not_owned = Rows::default();
    let mut already_current = Rows::default();
    let mut not_in_map = Rows::default();
    let reason_prefix = format!("history rewrite, commit map sha256 {digest}: {notes}");
    let mut repo_matches = HashMap::new();
    let candidates: Vec<_> = candidates
        .into_iter()
        .filter(|candidate| {
            *repo_matches
                .entry(candidate.repo_path.clone())
                .or_insert_with_key(|path| {
                    canonical_repository_root(path).as_deref() == Some(Path::new(root))
                })
        })
        .collect();
    let recorded: Vec<_> = candidates
        .iter()
        .filter(|candidate| candidate.owned)
        .filter_map(|candidate| match &candidate.stamp {
            CommitMapRestampStamp::Merged(commit) => Some(commit.to_ascii_lowercase()),
            CommitMapRestampStamp::AlreadyCurrent => None,
        })
        .collect();
    let asked = recorded
        .iter()
        .flat_map(|commit| [Some(commit), map.get(commit).and_then(Option::as_ref)])
        .flatten()
        .map(String::as_str);
    let reachable = worktree::commits_on_any(root, asked, &tips)
        .map_err(|_| refuse("restamp_ancestry_check_failed"))?;
    for candidate in candidates {
        if !candidate.owned {
            skipped_not_owned.push(candidate.id);
            continue;
        }
        let CommitMapRestampStamp::Merged(current) = candidate.stamp else {
            already_current.push(candidate.id);
            continue;
        };
        let current = current.to_ascii_lowercase();
        // A reachable rewrite takes precedence even if an old branch still holds the old commit.
        let (new_ref, reason, bucket) = match map.get(&current) {
            Some(Some(new)) if new != &current && reachable.contains(new) => {
                (Some(new.clone()), "", &mut restamped)
            }
            _ if reachable.contains(&current) => {
                already_current.push(candidate.id);
                continue;
            }
            None => {
                not_in_map.push(candidate.id);
                continue;
            }
            Some(None) => (
                None,
                "dropped by history rewrite",
                &mut unintegrated.dropped,
            ),
            Some(Some(_)) => (
                None,
                "new commit not reachable from any branch",
                &mut unintegrated.unreachable,
            ),
        };
        let reason = if new_ref.is_some() {
            reason_prefix.clone()
        } else {
            format!("{reason_prefix}; unintegrated: {reason}")
        };
        store
            .restamp_work_item(&RestampWorkItemInput {
                idempotency_key: format!("commit-map:{digest}:{}", candidate.id),
                item_id: candidate.id.clone(),
                commit_map_sha256: Some(digest.to_owned()),
                expected_state_version: candidate.state_version,
                new_ref,
                reason,
                caller_session_id: Some(caller.to_owned()),
                ..Default::default()
            })
            .map_err(|_| refuse("restamp_commit_map_failed"))?;
        diagnostics.request_if_settlement_in_window(store, &candidate.id, None);
        bucket.push(candidate.id);
    }
    Ok(json!({
        "commitMapSha256": digest,
        "restamped": restamped,
        // Skipped, not unintegrated: a map proves only the commits it names.
        "notInMap": not_in_map,
        "unintegrated": unintegrated,
        "skippedNotOwned": skipped_not_owned,
        "alreadyCurrent": already_current,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_map_parses_filter_repo_header_full_shas_and_dropped_commit() {
        let first = "a".repeat(40);
        let second = "b".repeat(40);
        let contents = format!(
            "old                                      new\n{} {second}\n{second} {}\n",
            first.to_ascii_uppercase(),
            "0".repeat(40)
        );
        let map = parse_commit_map(contents.as_bytes()).unwrap();
        assert_eq!(map.len(), 2);
        assert_eq!(map.get(&first), Some(&Some(second.clone())));
        assert_eq!(map.get(&second), Some(&None));
    }

    #[test]
    fn commit_map_rejects_malformed_header_rows_and_duplicate_sources() {
        let a = "a".repeat(40);
        let b = "b".repeat(40);
        let zero = "0".repeat(40);
        for malformed in [
            String::new(),
            format!("new old\n{a} {b}\n"),
            format!("{a} {b}\n"),
            format!("old new\n{a} abc\n"),
            format!("old new\n{a} {}\n", "g".repeat(40)),
            format!("old new\n{zero} {b}\n"),
            format!("old new\n{a} {b} #\n"),
            format!("old new\n{a} {b}\n\n"),
            format!("old new\n{a} {b}\n{} {zero}\n", a.to_ascii_uppercase()),
        ] {
            let error = parse_commit_map(malformed.as_bytes()).unwrap_err();
            assert_eq!(error.code, "invalid_commit_map", "{malformed:?}");
        }
        assert!(parse_commit_map(b"old new\n\xff\n").is_err());
        // The refusal names the line and the problem.
        let message = |contents: String| parse_commit_map(contents.as_bytes()).unwrap_err().message;
        assert!(message(format!("old new\n{a} {b}\n{a} abc\n"))
            .contains("line 3 is not one old and one new"));
        assert!(message(format!("old new\n{a} {b}\n{a} {zero}\n"))
            .contains(&format!("line 3 repeats the old id {a} from line 2")));
        assert!(message(format!("old new\n{a} {b}\n\n")).contains("line 3 is blank"));
        assert!(message(format!("{a} {b}\n")).contains("line 1 must be the header"));
    }
}
