use std::collections::BTreeSet;

use prefrontal_core::manager::{store::ManagerStoreError, task_record::TaskResultRecord};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};

use super::work_surface_delivery_value;

pub(crate) fn declared_paths(claims: &Value) -> Option<Vec<String>> {
    claims
        .get("changed_files")
        .or_else(|| claims.get("changedFiles"))
        .and_then(Value::as_array)
        .map(|paths| {
            paths
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
}

#[derive(Clone, Default)]
pub(crate) struct DeliveryPathHistory(Vec<(String, Vec<String>)>);

impl DeliveryPathHistory {
    pub(crate) fn read(
        store: &AlfonsoCoreStore,
        results: &[TaskResultRecord],
        earlier_executions: &[String],
        run_started_at: i64,
    ) -> Result<Self, ManagerStoreError> {
        let mut history = Self::default();
        history.add_declarations(results, run_started_at);
        for id in earlier_executions {
            let results = store.list_task_result_declarations(id)?;
            history.add_declarations(&results, run_started_at);
        }
        Ok(history)
    }

    fn add_declarations(&mut self, results: &[TaskResultRecord], run_started_at: i64) {
        self.0.extend(results.iter().filter_map(|result| {
            if result.snapshotted_at >= run_started_at {
                return None;
            }
            let claims = work_surface_delivery_value(result.result_text.as_deref());
            if claims["delivery_source"] == "system_cancellation" {
                return None;
            }
            let sha = claims["commit_sha"].as_str()?.trim();
            if !crate::task_lifecycle::work_delivery_items::is_commit_id_like(sha) {
                return None;
            }
            Some((sha.to_owned(), declared_paths(&claims)?))
        }));
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn extend_paths(
        &self,
        current: &mut Option<Vec<String>>,
        repo: &str,
        base: &str,
        tip: &str,
    ) -> bool {
        use crate::worktree::is_ancestor;

        // A follow-up can rewrite the branch, so result order alone cannot establish provenance.
        let earlier: BTreeSet<_> = self
            .0
            .iter()
            .filter(|(sha, _)| {
                matches!(is_ancestor(repo, sha, tip), Ok(true))
                    && matches!(is_ancestor(repo, sha, base), Ok(false))
            })
            .flat_map(|(_, paths)| paths.iter().cloned())
            .collect();
        if earlier.is_empty() {
            return false;
        }
        let paths = current.get_or_insert_with(Vec::new);
        paths.extend(earlier);
        paths.sort_unstable();
        paths.dedup();
        true
    }

    pub(crate) fn extend_claims(&self, claims: &mut Value, repo: &str, base: &str, tip: &str) {
        if self.is_empty() {
            return;
        }
        let mut paths = declared_paths(claims);
        if self.extend_paths(&mut paths, repo, base, tip) {
            claims["changed_files"] = json!(paths);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follow_up_delivery_history_excludes_rewritten_and_base_commits() {
        let scratch = prefrontal_test_support::ScratchDir::new("follow-up-path-history");
        let git = |args: &[&str]| {
            let output = prefrontal_process::native_git_command()
                .current_dir(scratch.path())
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap().trim().to_owned()
        };
        git(&["init", "-q"]);
        let commit = |message| {
            git(&[
                "-c",
                "user.name=Worker",
                "-c",
                "user.email=worker@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "--allow-empty",
                "-qm",
                message,
            ]);
            git(&["rev-parse", "HEAD"])
        };
        let base = commit("base");
        let abandoned = commit("rewritten earlier run");
        git(&["reset", "--hard", &base]);
        let retained = commit("retained earlier run");
        let tip = commit("current run");
        let history = DeliveryPathHistory(vec![
            (base.clone(), vec!["base.rs".into()]),
            (abandoned, vec!["abandoned.rs".into()]),
            (retained, vec!["retained.rs".into()]),
        ]);
        let mut paths = Some(vec!["current.rs".into()]);
        history.extend_paths(&mut paths, scratch.path().to_str().unwrap(), &base, &tip);
        assert_eq!(paths.unwrap(), ["current.rs", "retained.rs"]);
    }
}
