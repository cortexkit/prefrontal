use super::{now_ms, ManagerOpError, ManagerRuntime, PREFRONTAL_MODULE_ID};
use prefrontal_core::manager::store::ManagerTaskStore;
use serde_json::{json, Value};

impl ManagerRuntime {
    /// Apply the resolved `worktrees` config block.
    /// Applied once at boot, then read (cloned) by each mason launch.
    pub(super) fn worktree_runtime_set_worktrees_config_op(
        &self,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let cfg = self.admit_worktrees_config(&params)?;
        *self.core_ctx.worktrees.lock().expect("worktrees poisoned") = cfg;
        // Persist the raw params: a module restart rehydrates this instead of reverting
        // to defaults until a plugin instance happens to re-push.
        if let Err(e) = self
            .store
            .save_module_config("worktrees", &params.to_string(), now_ms())
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: worktrees config persist failed: {e}");
        }
        Ok(json!({ "ok": true }))
    }

    /// The one admission for a worktrees config row, shared by the wire op and the
    /// boot rehydrate so a stored row is never applied under a rule the op would
    /// refuse today. The pool block admits exactly the snake_case keys the schema
    /// names; `WorktreesConfig::from_json` also reads camelCase aliases, and a
    /// stored `slotMaxAgeMs` replayed past this check set the pool TTL to a
    /// value the op had never admitted.
    pub fn admit_worktrees_config(
        &self,
        params: &Value,
    ) -> Result<crate::worktree::WorktreesConfig, ManagerOpError> {
        let config = params.get("worktrees").unwrap_or(params);
        if let Some(pool) = config.get("pool") {
            let Some(pool) = pool.as_object() else {
                return Err(ManagerOpError::invalid(
                    "worktrees.pool must be an object when provided",
                ));
            };
            for key in pool.keys() {
                if !matches!(
                    key.as_str(),
                    "enabled" | "size" | "slot_max_age_ms" | "load_threshold_1m"
                ) {
                    return Err(ManagerOpError::invalid(format!(
                        "unknown worktrees.pool key: {key}"
                    )));
                }
            }
        }
        let mut cfg = crate::worktree::WorktreesConfig::from_json(Some(config));
        cfg.absolutize_root(&self.core_ctx.project_root)
            .map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            })?;
        Ok(cfg)
    }
}
