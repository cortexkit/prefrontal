//! Apply daemon-delivered settings.

use super::*;
use crate::module_config::SUBSTRATE_SCOPE_ORIGIN_PARAM;

/// The row of `module_config` that holds the last user view that was applied.
const LAST_USER_SETTINGS: &str = "last_user_settings";

#[cfg(test)]
mod tests;

fn has_user_document(view: &subc_protocol::config::ConfigView) -> bool {
    view.layers.iter().any(|snapshot| {
        snapshot.layer == subc_protocol::config::ConfigLayer::User && snapshot.bytes.is_some()
    })
}

impl ManagerRuntime {
    /// Apply effects before publishing the view. Readers never see a refused value.
    pub fn apply_managed_settings(
        &self,
        view: subc_protocol::config::ConfigView,
    ) -> Result<(), Vec<String>> {
        self.apply_settings(view, true)
    }

    fn apply_settings(
        &self,
        view: subc_protocol::config::ConfigView,
        delivered: bool,
    ) -> Result<(), Vec<String>> {
        use crate::core_config::{review::user_remote_consent, schema::validate_effective};
        validate_effective(&view.effective).map_err(|issue| vec![issue.message])?;
        let consent = user_remote_consent(&view);
        let settings = &self.core_ctx.core_config;
        let _applying = settings.application();
        if let Some(project) = &view.project_id {
            if !settings.projects_enabled() {
                return Err(vec!["This daemon doesn't offer project settings to prefrontal, so a project's settings can't be applied.".into()]);
            }
            if !consent
                && view.effective.pointer("/remote_exec/enabled") == Some(&Value::Bool(true))
            {
                settings.note_ignored_consent(project);
            }
            for root in settings.project_roots(project) {
                self.apply_project_view(&root, &view)
                    .map_err(|reason| vec![reason])?;
            }
        } else {
            // A saved view without a document does not establish that the current
            // file is missing. In particular it may predate resetting its effects.
            let blocks = if delivered || has_user_document(&view) {
                &CoreConfigBlock::ALL[..]
            } else {
                &[CoreConfigBlock::Workers]
            };
            let result = self.apply_global_view(&view, blocks).and_then(|_| {
                crate::build_budget::apply_settings(&view.effective).map_err(|_| {
                    "Prefrontal couldn't apply the build budget from these settings.".into()
                })
            });
            if let Err(reason) = result {
                self.reapply_global_view();
                return Err(vec![reason]);
            }
        }
        let user = view.project_id.is_none();
        if user {
            self.save_last_user_settings(&view);
        }
        settings.publish(view);
        if user {
            settings.refresh_bound();
        }
        Ok(())
    }

    /// Keep the settings that worked for a start whose settings file is refused.
    fn save_last_user_settings(&self, view: &subc_protocol::config::ConfigView) {
        let saved = serde_json::to_string(view)
            .map_err(|error| error.to_string())
            .and_then(|text| {
                let known = self
                    .store
                    .load_module_config(LAST_USER_SETTINGS)
                    .map_err(|error| error.to_string())?;
                if known.as_deref() == Some(text.as_str()) {
                    return Ok(());
                }
                self.store
                    .save_module_config(LAST_USER_SETTINGS, &text, now_ms())
                    .map_err(|error| error.to_string())
            });
        if let Err(error) = saved {
            tracing::warn!(%error, "Could not save the user settings that were applied; a start whose settings file is refused uses older ones or the defaults");
        }
    }

    /// Start although the service refuses the person's settings file: on the last
    /// ones that worked, or on the defaults with remote execution off.
    pub fn start_on_last_user_settings(
        &self,
        refusal: crate::core_config::applied::SettingsRefusal,
    ) {
        let last = match self.store.load_module_config(LAST_USER_SETTINGS) {
            Ok(Some(text)) => serde_json::from_str(&text)
                .ok()
                .and_then(crate::core_config::review::read_again),
            Ok(None) => None,
            Err(error) => {
                tracing::warn!(%error, "Could not read the last user settings that worked");
                None
            }
        };
        let applied = last.is_some_and(|view| match self.apply_settings(view, false) {
            Ok(()) => true,
            Err(reasons) => {
                tracing::warn!(reasons = %reasons.join("; "), "Could not apply the last user settings that worked");
                false
            }
        });
        if !applied {
            // The policy that was loaded from the store came from a settings file.
            self.shared_ctx
                .configuration
                .lock()
                .expect("module config poisoned")
                .remote_exec = None;
            self.core_ctx.core_config.use_builtin_defaults();
        }
        self.core_ctx.core_config.note_user_refused(refusal);
    }

    pub async fn serve_core_config_project(
        &self,
        origin: Option<&Path>,
        project_id: Option<&str>,
    ) -> Result<(), crate::core_config::ConfigRefusal> {
        if let (Some(origin), Some(project)) = (origin, project_id) {
            let settings = &self.core_ctx.core_config;
            let pending_origin = settings.project_view(project).is_some()
                && settings.project_id(origin).as_deref() != Some(project);
            settings.ensure_project(origin, project).await?;
            let _applying = settings.application();
            if let Some(view) = pending_origin
                .then(|| settings.project_view(project))
                .flatten()
            {
                self.apply_project_view(origin, &view).map_err(|reason| {
                    crate::core_config::ConfigRefusal {
                        file: origin.to_owned(),
                        issues: vec![crate::core_config::ConfigIssue::invalid(&[], reason)],
                    }
                })?;
            }
        }
        Ok(())
    }

    fn reapply_global_view(&self) {
        let settings = &self.core_ctx.core_config;
        if let Some(view) = settings.user_view() {
            let blocks = if has_user_document(&view) || settings.refused_user().is_none() {
                &CoreConfigBlock::ALL[..]
            } else {
                &[CoreConfigBlock::Workers]
            };
            if let Err(reason) = self.apply_global_view(&view, blocks) {
                tracing::warn!(%reason, "Could not reapply managed user settings");
            }
        }
    }

    fn apply_global_view(
        &self,
        view: &subc_protocol::config::ConfigView,
        blocks: &[CoreConfigBlock],
    ) -> Result<(), String> {
        let layer = &view.effective;
        let block = |key: &str| layer.get(key).cloned().unwrap_or_else(|| json!({}));
        for kind in blocks {
            let (name, result) = match kind {
                CoreConfigBlock::Worktrees => (
                    "worktrees",
                    self.set_worktrees_config_op(json!({ "worktrees": block("worktrees") })),
                ),
                CoreConfigBlock::Attachments => (
                    "attachments",
                    self.set_attachments_config_op(
                        json!({ "attachments": stored_size_limit(block("attachments")) }),
                    ),
                ),
                CoreConfigBlock::Artifacts => (
                    "artifacts",
                    self.set_artifacts_config_op(
                        json!({ "artifacts": stored_size_limit(block("artifacts")) }),
                    ),
                ),
                CoreConfigBlock::Workers => {
                    self.apply_worker_settings(&block("workers"));
                    continue;
                }
                CoreConfigBlock::Module => (
                    "module_config",
                    self.set_substrate_config_op(json!({
                        "module_config": managed_module_config(view),
                    })),
                ),
            };
            if let Err(error) = result {
                return Err(format!(
                    "Prefrontal couldn't apply the {name} settings ({}).",
                    error.code
                ));
            }
        }
        Ok(())
    }

    pub(super) fn apply_project_core_config(&self, root: &Path) {
        let _applying = self.core_ctx.core_config.application();
        self.reapply_project_view(root);
    }

    fn reapply_project_view(&self, root: &Path) {
        let settings = &self.core_ctx.core_config;
        if let Some(view) = settings
            .project_id(root)
            .and_then(|project| settings.project_view(&project))
        {
            if let Err(reason) = self.apply_project_view(root, &view) {
                tracing::warn!(%reason, "Could not reapply managed project settings");
            }
        }
    }

    fn apply_project_view(
        &self,
        root: &Path,
        view: &subc_protocol::config::ConfigView,
    ) -> Result<(), String> {
        let module_config = managed_module_config(view);
        let mut params = json!({ "remote_exec_only": true, "module_config": { "remote_exec": module_config["remote_exec"] } });
        params[SUBSTRATE_SCOPE_ORIGIN_PARAM] = json!(root.to_string_lossy());
        self.set_substrate_config_op(params).map_err(|error| {
            format!(
                "Prefrontal couldn't apply this project's remote execution settings ({}).",
                error.code
            )
        })?;
        Ok(())
    }
}

/// Bytes in the MB the size settings use.
pub(crate) const BYTES_PER_MB: f64 = 1_048_576.0;

/// The `attachments` and `artifacts` settings give their limit as `max_mb`;
/// the saved row, which the upload and artifact paths read, keeps bytes.
pub(crate) fn stored_size_limit(block: Value) -> Value {
    match block.get("max_mb").and_then(Value::as_f64) {
        Some(megabytes) => json!({
            "max_bytes": ((megabytes * BYTES_PER_MB).round() as i64).max(1)
        }),
        None => json!({}),
    }
}

#[cfg(test)]
mod size_limit_tests {
    use super::*;

    #[test]
    fn a_limit_in_mb_is_stored_as_the_same_number_of_bytes() {
        assert_eq!(
            stored_size_limit(json!({"max_mb": 20})),
            json!({"max_bytes": crate::attachments::commands::DEFAULT_ATTACHMENT_MAX_BYTES})
        );
        assert_eq!(
            stored_size_limit(json!({"max_mb": 1024})),
            json!({"max_bytes": crate::artifacts_v2::DEFAULT_ARTIFACT_MAX_BYTES})
        );
        // An old byte limit converted to MB comes back as the same bytes.
        assert_eq!(
            stored_size_limit(json!({"max_mb": 11.0 / BYTES_PER_MB})),
            json!({"max_bytes": 11})
        );
        assert_eq!(stored_size_limit(json!({})), json!({}));
    }
}
