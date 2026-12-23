use crate::basal_core_client::{BasalCoreClient, BasalCoreError};
use prefrontal_core_store::AlfonsoCoreStore;
use std::collections::BTreeMap;
use std::sync::Arc;

const RETRY_AFTER_MS: i64 = 60 * 60 * 1_000;
/// A failed probe (Basal opening its store, restarting or unreachable) says
/// nothing about whether a replacement is installed, so ask again soon.
const FAILED_PROBE_RETRY_MS: i64 = 30 * 1_000;

const BUILTIN_TEMPLATES: [(&str, &str); 10] = [
    ("remind-at", "cortexkit--flow-remind-at"),
    ("watch-file", "cortexkit--flow-watch-file"),
    ("watch-git", "cortexkit--flow-watch-git"),
    ("watch-github", "cortexkit--flow-watch-github"),
    ("github-repo-events", "cortexkit--flow-github-repo-events"),
    ("review-findings", "cortexkit--flow-review-findings"),
    ("docs-proposals", "cortexkit--flow-docs-proposals"),
    ("github-ci-watch", "cortexkit--flow-github-ci-watch"),
    ("board-tidy", "cortexkit--flow-board-tidy"),
    ("github-commit-ci", "cortexkit--flow-github-commit-ci"),
];

pub(crate) fn mapping(package: &str) -> Option<(&'static str, &'static str)> {
    BUILTIN_TEMPLATES
        .iter()
        .copied()
        .find(|&(old, _)| old == package)
}

type ProbeResult = Result<Option<String>, String>;

#[derive(Default)]
pub(crate) struct SupersedeProbes(tokio::sync::Mutex<BTreeMap<&'static str, (i64, ProbeResult)>>);

impl SupersedeProbes {
    pub(crate) fn due(&self, now: i64) -> bool {
        self.0.try_lock().map_or(true, |probes| {
            probes.values().any(|(retry_at, _)| now >= *retry_at)
        })
    }

    pub(crate) async fn replacement(
        &self,
        store: &Arc<AlfonsoCoreStore>,
        basal: &BasalCoreClient,
        package: &str,
        now: i64,
    ) -> ProbeResult {
        let Some((package, by)) = mapping(package) else {
            return Ok(None);
        };
        // Board tidy is a fixed copy, not a template Basal can supersede.
        if package == "board-tidy" {
            return Ok(None);
        }
        let mut probes = self.0.lock().await;
        let reader = Arc::clone(store);
        let label = prefrontal_core::write_ledger::current_store_label();
        let recorded = tokio::task::spawn_blocking(move || {
            let read = || reader.builtin_flow_replacement(package);
            match label {
                Some(label) => prefrontal_core::write_ledger::with_store_label(label, read),
                None => read(),
            }
        })
        .await
        .map_err(|e| e.to_string())?
        .map_err(|e| e.to_string())?;
        if let Some(recorded) = recorded {
            probes.remove(package);
            return Ok(Some(recorded));
        }
        if let Some((retry_at, result)) = probes.get(package) {
            if now < *retry_at {
                return result.clone();
            }
        }
        let result = match basal.package_supersede(package, by).await {
            Ok(reply) if reply.package == package && reply.by == by => Ok(Some(by.to_owned())),
            Ok(_) => Err("Basal's package.supersede reply names a different package or replacement than the one requested".into()),
            Err(BasalCoreError::Refused(error))
                if matches!(
                    error.code.as_str(),
                    "supersede_target_not_installed" | "unknown_method"
                ) =>
            {
                Ok(None)
            }
            // Basal checks that `by` is installed before looking up the old package.
            Err(BasalCoreError::Refused(error)) if error.code == "package_unregistered" => {
                Ok(Some(by.to_owned()))
            }
            Err(error) => error
                .moved_template()
                .map(str::to_owned)
                .map(Some)
                .ok_or_else(|| error.to_string()),
        };
        if let Ok(Some(by)) = &result {
            store
                .record_builtin_flow_supersede(package, by)
                .map_err(|e| e.to_string())?;
            probes.remove(package);
            return result;
        }
        let (retry_after, result) = match (result, probes.get(package)) {
            (Ok(answer), _) => (RETRY_AFTER_MS, Ok(answer)),
            // Keep serving Basal's last real answer until a later probe gets one.
            (Err(_), Some((_, Ok(previous)))) => (FAILED_PROBE_RETRY_MS, Ok(previous.clone())),
            (Err(error), _) => (FAILED_PROBE_RETRY_MS, Err(error)),
        };
        probes.insert(package, (now.saturating_add(retry_after), result.clone()));
        result
    }

    pub(crate) async fn refresh_due(
        &self,
        store: &Arc<AlfonsoCoreStore>,
        basal: &BasalCoreClient,
        now: i64,
    ) -> bool {
        let due: Vec<_> = self
            .0
            .lock()
            .await
            .iter()
            .filter_map(|(&package, (retry_at, result))| {
                (now >= *retry_at).then(|| (package, result.clone()))
            })
            .collect();
        let mut changed = false;
        for (package, before) in due {
            // Only a real answer can change how references resolve; a failed
            // probe is asked again on the next due pass.
            let after = self.replacement(store, basal, package, now).await;
            changed |= after.is_ok() && after != before;
        }
        changed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_builtin_template_has_its_canonical_catalog_id() {
        for package in [
            "remind-at",
            "watch-file",
            "watch-git",
            "watch-github",
            "github-repo-events",
            "review-findings",
            "docs-proposals",
            "github-ci-watch",
            "board-tidy",
            "github-commit-ci",
        ] {
            assert_eq!(
                mapping(package).map(|(_, by)| by),
                Some(format!("cortexkit--flow-{package}").as_str())
            );
        }
        assert_eq!(mapping("custom-flow"), None);
    }
}
