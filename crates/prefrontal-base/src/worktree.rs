//! Git worktree lifecycle for mason task sessions. The module owns worktree I/O
//! directly. PURE local git/fs: `std::process::Command`
//! for git/cp/kill/tmutil and `std::fs` for the rest, ZERO host-SDK coupling, so the
//! module creates a worktree at launch (and uses its path as the create_session dir),
//! re-materializes it from the branch on continuation, and reclaims it at finalize /
//! discard / inactivity backstop.
//!
//! The functions are SYNCHRONOUS; the async manager ops
//! call them inside `tokio::task::spawn_blocking` so a multi-GB clonefile never blocks a
//! tokio worker. `TaskWorktree` serializes camelCase, the
//! shape stored in `manager_task.worktree_json`.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_process::{git_relative_key, Command};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ffi::{OsStr, OsString};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub mod task_checkout;
use task_checkout::same_filesystem_path;
pub use task_checkout::{recreate_task_worktree_from_branch, task_checkout_is_missing};

mod branch_slug;
mod campaign_settlement;
mod delivery_tree;
mod evidence_overlay;
pub use evidence_overlay::{
    materialize_evidence_worktree, with_materialized_evidence_worktree, EvidenceWorktree,
};
#[cfg(any(test, target_os = "macos"))]
mod evidence_backup;
mod repository_ref;
mod settlement_ref;
use branch_slug::slugify;
#[cfg(test)]
use campaign_settlement::resolve_campaign_landing_refs;
pub(crate) use campaign_settlement::{check_campaign_settlement, CampaignSettlementInput};
use delivery_tree::*;
use repository_ref::resolve_task_base_sha;
pub use repository_ref::{
    repository_head_sha, repository_ref_sha, repository_ref_sha_at_root, repository_root,
};
use settlement_ref::{resolve_merged_ref, MergedRefRead};

#[path = "worktree_push_protection.rs"]
mod push_protection;
pub(crate) use push_protection::{
    ensure_registered as ensure_registered_push_protection, push_protection_key, seal_git_metadata,
    with_git_config_lock, FALLBACK_COMMIT_IDENTITY,
};

#[path = "campaign_restamp_git.rs"]
mod campaign_restamp_git;
pub use campaign_restamp_git::verify_campaign_restamp;
#[path = "worktree_integration_comparison.rs"]
mod integration_comparison;
pub use integration_comparison::comparison_path_summary;
use integration_comparison::{
    integration_comparison_message, partial_mismatch_with_comparison, COMPARISON_PATH_PREVIEW_LIMIT,
};
#[path = "worktree_partial_integration.rs"]
mod partial_integration;
pub(crate) use partial_integration::DerivedMergedChanges;
pub use partial_integration::PartialIntegrationPaths;
use partial_integration::{
    refuse_ignored_cortexkit_delivery_paths, uncontained_delivery_paths,
    verify_delivery_containment, verify_partial_containment, verify_partial_containment_with_paths,
    DeliveryContainment, DeliveryPathFacts,
};

pub mod carried_paths;
mod hydration_context;

#[path = "worktree_hydration_exclude.rs"]
mod hydration_exclude;

#[path = "worktree_include.rs"]
pub mod worktree_include;
pub use worktree_include::hydration_config_digest;

#[path = "worktree_launch_memo.rs"]
mod launch_memo;
#[cfg(test)]
pub(crate) use launch_memo::take_work;
pub use launch_memo::{LaunchMemo, LaunchScope};

#[path = "worktree_clean_reclaim.rs"]
pub mod clean_reclaim;
#[path = "worktree_node_hydration.rs"]
mod node_hydration;
#[path = "worktree_orphan_pool.rs"]
pub mod orphan_pool;
mod pool_checkout;
pub use pool_checkout::{
    pool_checkout_preflight, prepare_pool_worktree_for_task, PoolCheckoutError,
};
#[path = "worktree_rust_hydration.rs"]
mod rust_hydration;
#[path = "worktree_rust_seed.rs"]
pub mod rust_seed;
pub use orphan_pool::list_pool_directories;
#[cfg(all(test, unix))]
use orphan_pool::remove_pool_directory;
pub use rust_seed::purge_task_build_output;

#[path = "worktree_build_output.rs"]
mod build_output;
use build_output::parse_wholly_ignored_directories;
pub use build_output::{
    configured_local_build_directory, configured_local_cargo_env_directory,
    has_missing_purged_cargo_output, is_dependency_cache, revival_restored_build_output,
};
pub(crate) mod platform;
use platform::{acquire_repo_ref_lock, clear_stale_retry_index_lock};
mod git_commands;
#[cfg(any(test, feature = "test-support"))]
pub use git_commands::observe_dirty_status_for_tests;
pub(crate) use git_commands::read_worktree_dirty_status_until;
pub(crate) use git_commands::{all_git_ignored, core_git_probe_merge};
pub use git_commands::{
    any_git_ignored, core_git_command, git_ignored_paths, is_git_ignored,
    read_worktree_dirty_status,
};
use git_commands::{git_probe_merge, git_raw_until};
pub(crate) mod checkout_lock;
pub use checkout_lock::is_operator_lock_refusal;
mod linked_registration;
pub use linked_registration::is_linked_worktree_of;
pub(crate) mod git_discovery;
pub(crate) mod shipping_proofs;
pub use git_discovery::{
    branch_tips, discover_durable_worktree_metadata, discover_git_common_directory,
    durable_repository_root, primary_checkout, BranchTip, DurableWorktreeMetadata,
};
use git_discovery::{git_at_checkout_root, validate_registered_removal};
mod reclaim_preservation;
mod removal;
pub use removal::remove_pool_worktree;
mod teardown;
#[cfg(any(test, feature = "test-support"))]
pub use teardown::set_teardown_marker_hook_for_test;
pub use teardown::{
    begin_worktree_teardown, is_worktree_bridge_alive, probe_worktree_bridge_alive,
    reclaim_liveness_inputs, teardown_refusal_log_throttle, worktree_bridge_teardown_path,
    TeardownRefusalLogThrottle, WorktreeTeardownGuard,
};
use teardown::{probe_pid_liveness, teardown_owner_start_time, this_process_start_time};
#[cfg(test)]
use teardown::{
    teardowns_in_process, TEARDOWN_REFUSAL_RELOG_AFTER_MS, WORKTREE_TEARDOWN_STALE_AFTER,
};
#[cfg(test)]
mod supervision_tests;
pub use reclaim_preservation::preserve_settled_checkout_before_removal;
#[cfg(test)]
use reclaim_preservation::test_counts;
use reclaim_preservation::{
    commit_reclaim_changes, stage_preservation_paths, PreservationInputs, ReclaimPreservation,
};

use crate::git_policy::worker::pool_binding;
pub use crate::git_policy::worker::pool_git_scope;

#[doc(hidden)]
pub fn task_git_scope(worktree: &TaskWorktree, task: &str) -> Result<impl Drop, String> {
    crate::git_policy::worker::task_scope(worktree, task)
}

/// Build caches hydrated by copy-on-write. The Alfonso entry is a selector, not
/// a recursive copy: only project configuration, active rules and files named
/// by the launch prompt are context. Other working state stays in the project.
pub const DEFAULT_HYDRATE_COPY: &[&str] = &[
    ".cortexkit/prefrontal",
    "node_modules",
    ".venv",
    "venv",
    ".gradle",
    ".turbo/cache",
    ".next/cache",
];

const DEFAULT_HYDRATE_EXCLUDE: &[&str] = &[".git", "dist", "build", "coverage"];

/// Context may mix tracked policy with ignored files. Unlike disposable caches,
/// it is merged without replacing any existing worker files.
const PARTIALLY_TRACKED_HYDRATE_DIR: &str = ".cortexkit/prefrontal";
const NAMED_INTERNAL_DOCS_HYDRATE_DIR: &str = ".cortexkit/internal-docs";

/// Hand-authored subtrees of `.cortexkit/prefrontal` eligible for settled reclaim.
/// Generated subtrees such as transcripts and task outputs don't block checkout removal.
const ALFONSO_AUTHORED_SUBDIRS: &[&str] = &[
    "prompts",
    "plans",
    "drafts",
    "notepads",
    "rules",
    "docs",
    // Worker-authored analysis prose belongs with drafts/. Transient scratch
    // (run-continuation/ and spike/), generated iteration params/logs
    // (harness-rounds/) and generated patch artifacts (patches/) stay excluded;
    // the source branch is the durable copy of a patch.
    "learnings",
    "research",
    "audit",
    "work",
    // Worker-written evidence and delivery reports must survive cancellation.
    // Hydrated report copies stay excluded: only files that differ from what core
    // hydrated count as authored.
    "reports",
];
/// Hand-authored loose files at the `.cortexkit/prefrontal` root worth preserving (ledgers, notes).
/// Matched by extension: generated sentinels and caches are never .md.
const ALFONSO_AUTHORED_ROOT_EXTENSION: &str = ".md";
const HYDRATION_SENTINEL: &str = ".hydrated";

/// Above this, a hydrated payload is worth telling someone about. Hydration
/// clones every copy entry into EVERY worktree, so a file parked under one is
/// multiplied by every launch from that repository. One large retained snapshot
/// can therefore dominate every worktree and deserves an operator warning.
///
/// Context is now selected explicitly; this warning weighs only selected roots,
/// never the project's entire working-state tree.
const HYDRATION_PAYLOAD_WARN_BYTES: u64 = 512 * 1024 * 1024;

/// How many offenders the warning names. The operator needs the paths to act on,
/// not a total: a total says the tree is big, a path says which file to move.
const HYDRATION_PAYLOAD_WARN_OFFENDERS: usize = 5;
const HYDRATION_MANIFEST_VERSION: u32 = 1;

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HydrationManifest {
    version: u32,
    roots: BTreeSet<String>,
    files: BTreeMap<String, String>,
    /// Content digests let preservation recognize unchanged bytes after a
    /// metadata-only change. Older manifests retain their metadata comparison.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    content_digests: BTreeMap<String, String>,
    /// Compare stored size/mtime without hashing when a copy has changed inode or ctime.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    file_stamps: BTreeMap<String, HydrationStamp>,
    /// Link targets are compared as bytes; checking a link never reads its referent.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    link_targets: BTreeMap<String, Vec<u8>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    compared_stamps: BTreeMap<String, HydrationStamp>,
    /// Cache leaves need ignores but not byte provenance: reclaim already
    /// treats them as disposable. Avoid hashing multi-gigabyte build caches.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    ignored_leaves: BTreeSet<String>,
    /// Older manifests cached shallow cache-root identities. Retained for
    /// compatibility; exclude planning now inspects descendants on every pass.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    ignored_tree_identities: BTreeMap<String, String>,
    /// Mixed directories ignored only to bound the generated pattern file.
    /// Preservation and reclaim must inspect their non-pristine leaves.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    fallback_ignored_directories: BTreeSet<String>,
    /// Untracked, non-pristine leaves hidden by the fallback directory rules.
    /// Refreshed before the rules are installed, never disposable provenance.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    fallback_hidden_files: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    node_modules: Option<node_hydration::TreeFingerprint>,
}

/// 60 minutes. Terminal worktree directories that are not completed deliveries are reclaimed
/// this soon after going inactive; their branches remain available for recovery.
pub const DEFAULT_INACTIVE_TIMEOUT_MS: i64 = 60 * 60 * 1000;

/// 12 hours. Completed deliveries wait longer because review latency is human-variable.
/// Other terminal tasks use the shorter inactivity window. Build output has a separate, shorter
/// lifetime and is rehydrated before revival; the checkout remains available for review/recovery.
pub const DEFAULT_REVIEW_GRACE_MS: i64 = 12 * 60 * 60 * 1000;

/// Cache Directory Tagging Standard signature (bford.info/cachedir). The first line is the
/// exact required signature; the rest is an informational comment.
const CACHEDIR_TAG_CONTENT: &str = "Signature: 8a477f597d28d172789f06886806bc55\n\
# This file is a cache directory tag created by Alfonso.\n\
# For information about cache directory tags, see https://bford.info/cachedir/\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HydrationStrategy {
    #[serde(alias = "copy_on_write")]
    CopyOnWrite,
    Copy,
    None,
}

/// Pool configuration is parsed and persisted with worktree settings. The scheduler treats a
/// disabled pool as a strict no-op while retaining existing rows for cleanup. Only the pool's
/// on/off state and size are settings; the slot age and load limits are fixed values that
/// tests may change.
#[derive(Debug, Clone, PartialEq)]
pub struct WorktreePoolConfig {
    /// Settings turn the pool on with a `size` above 0; this follows it.
    /// Tests may still switch it directly.
    pub enabled: bool,
    pub size: i64,
    pub slot_max_age_ms: i64,
    pub load_threshold_1m: f64,
}

impl Default for WorktreePoolConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            size: 0,
            slot_max_age_ms: 86_400_000,
            load_threshold_1m: 8.0,
        }
    }
}

/// Limits for deleting finished tasks' build output (`target`, `node_modules`, ...). Completion
/// timers and the periodic sweep share one cleanup slot, and each pass stops after this many
/// checkouts or this much wall-clock time, so a large backlog is worked off over several passes
/// instead of all at once. Only `enabled` is a setting; the limits are fixed values that tests
/// may lower.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuildOutputCleanupConfig {
    /// False leaves all finished tasks' build output in place.
    pub enabled: bool,
    pub max_checkouts_per_pass: usize,
    pub pass_budget_ms: u64,
}

impl Default for BuildOutputCleanupConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_checkouts_per_pass: 8,
            pass_budget_ms: 20_000,
        }
    }
}

/// Worktree config resolved against defaults (mirrors `ResolvedWorktreesConfig` in TS). The
/// hydration strategy and copy lists are no longer settings: hydration copies with
/// copy-on-write, and the repository's `.worktreeinclude` adds to the built-in copy list.
/// Tests still change these fields directly.
#[derive(Debug, Clone)]
pub struct WorktreesConfig {
    pub root: Option<String>,
    pub pool: WorktreePoolConfig,
    pub prepare: Option<Vec<String>>,
    pub hydrate_enabled: bool,
    pub hydrate_strategy: HydrationStrategy,
    pub hydrate_copy: Vec<String>,
    pub hydrate_exclude: Vec<String>,
    pub inactive_timeout_ms: i64,
    pub review_grace_ms: i64,
    /// Optional one-level containers that the disk-truth janitor may inspect in addition to the
    /// built-in `<root>/<repo-hash>` layout. Paths are resolved when config is accepted.
    pub reclaim_nested_containers: Vec<String>,
    pub build_output_cleanup: BuildOutputCleanupConfig,
}

impl Default for WorktreesConfig {
    fn default() -> Self {
        WorktreesConfig {
            root: std::env::var("PREFRONTAL_WORKTREE_ROOT")
                .ok()
                .filter(|root| !root.is_empty()),
            pool: WorktreePoolConfig::default(),
            prepare: None,
            hydrate_enabled: true,
            hydrate_strategy: HydrationStrategy::CopyOnWrite,
            hydrate_copy: DEFAULT_HYDRATE_COPY.iter().map(|s| s.to_string()).collect(),
            hydrate_exclude: DEFAULT_HYDRATE_EXCLUDE
                .iter()
                .map(|s| s.to_string())
                .collect(),
            inactive_timeout_ms: DEFAULT_INACTIVE_TIMEOUT_MS,
            review_grace_ms: DEFAULT_REVIEW_GRACE_MS,
            reclaim_nested_containers: Vec::new(),
            build_output_cleanup: BuildOutputCleanupConfig::default(),
        }
    }
}

impl WorktreesConfig {
    /// Resolve the pushed `worktrees` settings block, or a row saved from one, against the
    /// defaults. Absent fields fall back to defaults. Rows saved by older versions use the old
    /// spellings (`review_grace_ms`, `cleanup.inactive_timeout_ms`, `pool.enabled` and the
    /// plugin's camelCase), so those are read too when the new key is absent.
    pub fn from_json(v: Option<&serde_json::Value>) -> Self {
        const HOUR_MS: f64 = 3_600_000.0;
        const MINUTE_MS: f64 = 60_000.0;
        let mut cfg = WorktreesConfig::default();
        let Some(v) = v else { return cfg };
        if let Some(s) = v.get("root").and_then(|x| x.as_str()) {
            if !s.is_empty() {
                cfg.root = Some(s.to_string());
            }
        }
        if let Some(pool) = v.get("pool") {
            let size = pool.get("size").and_then(|x| x.as_i64());
            cfg.pool.size = match pool.get("enabled").and_then(|x| x.as_bool()) {
                // An old row: the pool ran only when enabled, with 2 slots unless sized.
                Some(true) => size.unwrap_or(2),
                Some(false) => 0,
                None => size.unwrap_or(0),
            };
        }
        cfg.pool.enabled = cfg.pool.size > 0;
        if let Some(commands) = v.get("prepare").and_then(|value| value.as_array()) {
            cfg.prepare = Some(
                commands
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect(),
            );
        }
        if let Some(b) = v
            .get("hydrate")
            .and_then(|h| h.get("enabled"))
            .and_then(|x| x.as_bool())
        {
            cfg.hydrate_enabled = b;
        }
        let cleanup = v.get("cleanup");
        if let Some(minutes) = cleanup
            .and_then(|c| c.get("inactive_minutes"))
            .and_then(|x| x.as_f64())
        {
            cfg.inactive_timeout_ms = (minutes * MINUTE_MS).round() as i64;
        } else if let Some(n) = cleanup
            .and_then(|c| {
                c.get("inactive_timeout_ms")
                    .or_else(|| c.get("inactiveTimeoutMs"))
            })
            .and_then(|x| x.as_i64())
        {
            cfg.inactive_timeout_ms = n;
        }
        if let Some(build_output) =
            cleanup.and_then(|c| c.get("build_output").or_else(|| c.get("buildOutput")))
        {
            if let Some(b) = build_output.get("enabled").and_then(|x| x.as_bool()) {
                cfg.build_output_cleanup.enabled = b;
            }
        }
        if let Some(hours) = v.get("review_grace_hours").and_then(|x| x.as_f64()) {
            cfg.review_grace_ms = (hours * HOUR_MS).round() as i64;
        } else if let Some(n) = v
            .get("review_grace_ms")
            .or_else(|| v.get("reviewGraceMs"))
            .and_then(|x| x.as_i64())
        {
            cfg.review_grace_ms = n;
        }
        if let Some(arr) = v
            .get("reclaim_nested_containers")
            .or_else(|| v.get("reclaimNestedContainers"))
            .or_else(|| v.get("nestedContainers"))
            .and_then(|x| x.as_array())
        {
            cfg.reclaim_nested_containers = arr
                .iter()
                .filter_map(|x| x.as_str().map(str::to_string))
                .filter(|x| !x.is_empty())
                .collect();
        }
        cfg
    }

    /// Whether new checkouts of `repo_root` are hydrated. `worktrees.hydrate.enabled` can be
    /// set per workspace and project, while the rest of this block is the user's, so the value
    /// is read from the settings that apply to the repository. Without an applied value the
    /// pushed user value stays.
    pub fn hydrate_enabled_for(&self, repo_root: &str) -> bool {
        crate::core_config::applied::process_settings()
            .and_then(|s| s.project_view(&s.project_id(Path::new(repo_root))?))
            .and_then(|v| v.effective.pointer("/worktrees/hydrate/enabled")?.as_bool())
            .unwrap_or(self.hydrate_enabled)
    }

    /// Freeze a configured root to an absolute path when config is accepted. This prevents later
    /// launches from resolving it against a changed process working directory.
    pub fn absolutize_root(
        &mut self,
        repo_root: &Path,
    ) -> Result<(), crate::project_root_guard::ProjectRootRefusal> {
        crate::project_root_guard::check_project_root(repo_root, "worktree::absolutize_root")?;
        if let Some(root) = self.root.as_deref() {
            if root == "auto" {
                self.root = Some(default_worktree_root().to_string_lossy().into_owned());
            } else {
                let candidate = if Path::new(root).is_absolute() {
                    PathBuf::from(root)
                } else {
                    repo_root.join(root)
                };
                self.root = Some(candidate.to_string_lossy().into_owned());
            }
        }
        self.reclaim_nested_containers = self
            .reclaim_nested_containers
            .iter()
            .map(|container| {
                let path = Path::new(container);
                if path.is_absolute() {
                    path.to_path_buf()
                } else {
                    repo_root.join(path)
                }
            })
            .map(|path| path.to_string_lossy().into_owned())
            .collect();
        Ok(())
    }
}

/// One task's worktree, as `manager_task.worktree_json` keeps it (camelCase names).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskWorktree {
    #[serde(deserialize_with = "prefrontal_core::stored_path::deserialize")]
    pub path: String,
    pub branch: String,
    pub base_sha: String,
    /// A carried checkout's preserved tip. The review anchor can differ from the tip.
    /// Fresh launches have no separate checkout SHA.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout_sha: Option<String>,
    /// Git worktree registration ID, captured before the worker starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_admin_id: Option<String>,
    #[serde(deserialize_with = "prefrontal_core::stored_path::deserialize")]
    pub repo_root: String,
    #[serde(
        default,
        deserialize_with = "prefrontal_core::stored_path::deserialize_paths"
    )]
    pub hydrated_paths: Vec<String>,
    #[serde(default)]
    /// Hydration diagnostics, including nonfatal dependency notices, build-seed receipts and
    /// the record of a failed prepare build step the launch went on past.
    pub hydration_errors: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub launch_hydration_omissions: Vec<HydrationOmission>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub hydration_pending: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub pending_create: bool,
    /// Temporary runtime metadata. Keep this field until the manager runtime writes
    /// the durable `projectId`, `projectIdProvisional`, and
    /// `projectIdProvisionalSince` values. Migration and compare-and-swap updates
    /// preserve those values; identity lookups must use the durable project ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id_hint: Option<String>,
    /// Immutable authority and clone identity captured at admission. Legacy rows
    /// remain unbound and may not acquire trust from a later registration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_binding: Option<crate::projects_consumer::ExecutionBinding>,
    /// Paths that were uncommitted in the parent checkout when a launch without a named base
    /// was planned. The worktree is cut from the committed `base_sha`, so these files are not
    /// in the worker's base; the launch reply names them so the caller can cancel if the
    /// worker needed them. Launch-time information only: never persisted.
    #[serde(skip)]
    pub uncommitted_parent_entries: Vec<String>,
    /// The last time the idle-worktree pass removed regenerable build output from this checkout,
    /// and what it removed. Kept on the row so `work show` can report it after the fact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_output_removed: Option<BuildOutputRemoval>,
}

/// Informational skips are visible in the hydration report but do not make a
/// Rust-only project's otherwise prepared pool slot unhealthy.
pub fn hydration_has_failures(worktree: &TaskWorktree) -> bool {
    worktree.hydration_errors.iter().any(|line| {
        !node_hydration::is_missing_inputs_notice(line)
            && !rust_hydration::is_notice(line)
            && !prepare::is_build_failure_record(line)
    })
}

pub fn node_hydration_failure(worktree: &TaskWorktree) -> Option<&str> {
    worktree
        .hydration_errors
        .iter()
        .find(|error| error.starts_with("worktree_node_hydration_failed:"))
        .map(String::as_str)
}

pub fn node_hydration_failure_notice(worktree: &TaskWorktree, error: &str) -> String {
    node_hydration::failure_notice(Path::new(&worktree.path), error)
}

#[cfg(any(test, feature = "test-support"))]
pub fn node_hydration_tool_for_tests(root: &Path, tool: &Path) -> impl Drop {
    node_hydration::test_tool(root, tool)
}

pub use node_hydration::{
    install_source_state_lookup as install_node_source_state_lookup,
    source_task_states_from_store as node_source_task_states_from_store, ExistingDependencies,
    SourceStateLookup as NodeSourceStateLookup, SourceTaskState as NodeSourceTaskState,
};

#[cfg(any(test, feature = "test-support"))]
pub use node_hydration::observe_clone_sources_for_tests as observe_node_clone_sources_for_tests;

#[cfg(any(test, feature = "test-support"))]
pub use node_hydration::take_owner_match_canonicalizations as take_node_owner_match_canonicalizations;

/// What one idle-worktree pass removed. `bytes` is a best-effort free-space delta, not an exact
/// per-file size: concurrent filesystem activity can change it, and unavailable queries yield zero.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildOutputRemoval {
    pub removed_at: i64,
    pub bytes: u64,
    pub entries: Vec<BuildOutputRemovalEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildOutputRemovalEntry {
    /// Path relative to the worktree root, for example `target` or `node_modules/.cache`.
    pub path: String,
    pub bytes: u64,
}

impl TaskWorktree {
    /// Build an unhydrated record, keeping launch state explicit at each call site.
    pub fn new(
        path: String,
        branch: String,
        base_sha: String,
        repo_root: String,
        hydration_pending: bool,
        pending_create: bool,
        uncommitted_parent_entries: Vec<String>,
    ) -> Self {
        Self {
            path,
            branch,
            base_sha,
            repo_root,
            hydrated_paths: Vec::new(),
            hydration_errors: Vec::new(),
            launch_hydration_omissions: Vec::new(),
            hydration_pending,
            pending_create,
            project_id_hint: None,
            execution_binding: None,
            uncommitted_parent_entries,
            build_output_removed: None,
            checkout_sha: None,
            git_admin_id: None,
        }
    }

    pub fn build_seed_notices(&self) -> Vec<&str> {
        self.hydration_errors
            .iter()
            .filter(|line| rust_hydration::is_notice(line))
            .map(String::as_str)
            .collect()
    }
    pub fn checkout_sha(&self) -> &str {
        self.checkout_sha.as_deref().unwrap_or(&self.base_sha)
    }
    pub fn recorded_execution_binding(
        &self,
    ) -> Option<&crate::projects_consumer::ExecutionBinding> {
        self.execution_binding.as_ref()
    }
}

fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorktreeRemovalResult {
    pub removed: bool,
    pub branch_deleted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeStateRefusal {
    pub code: &'static str,
    pub message: String,
}

impl WorktreeStateRefusal {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for WorktreeStateRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

/// A worktree lifecycle operation failed in a way the manager can surface to the caller.
#[derive(Debug, Clone)]
pub enum WorktreeError {
    ProjectRoot(crate::project_root_guard::ProjectRootRefusal),
    Git(String),
    Io(String),
    InvalidExistingPath(String),
    #[cfg(windows)]
    LinkedGitDirTooLong {
        bytes: usize,
        limit: usize,
    },
}

impl std::fmt::Display for WorktreeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WorktreeError::ProjectRoot(error) => write!(f, "{error}"),
            WorktreeError::Git(m) => write!(f, "git: {m}"),
            WorktreeError::Io(m) => write!(f, "io: {m}"),
            WorktreeError::InvalidExistingPath(m) => {
                write!(f, "invalid existing worktree path: {m}")
            }
            #[cfg(windows)]
            WorktreeError::LinkedGitDirTooLong { bytes, limit } => {
                write!(
                    f,
                    "the project folder path is too long for Git on Windows: the worker checkout's Git folder would be {bytes} bytes, over Git's {limit}-byte limit. Move the project to a shorter folder path."
                )
            }
        }
    }
}

impl std::error::Error for WorktreeError {}

/// A verified reference suitable for the work-settlement store transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verified {
    pub resolved_merged_ref: String,
    pub provenance_ref: Option<String>,
    pub ancestry_merge_performed: bool,
    pub git_receipt: Option<String>,
    pub phase: &'static str,
    pub absent_manifest_noise: Vec<String>,
    pub integration_note: Option<String>,
    pub(crate) derived_merged_with_changes: DerivedMergedChanges,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GitEffectPolicy {
    VerifyOnly,
    /// Verify exactly which delivery paths were left out of the merged commit,
    /// while recording that commit as the integration anchor for the other paths.
    Partial,
    ProvenanceMerge,
    /// Accept a delivery that is intentionally not merged anywhere, such as a
    /// plan or report kept outside git. Nothing is merged or verified as
    /// integrated: the delivery tip itself is recorded, the settlement is marked
    /// not integrated, and the caller keeps the commit reachable with
    /// `preserve_accepted_delivery`.
    AcceptUnintegrated,
}

/// The ref namespace that keeps an unintegrated delivery's commit reachable once
/// its worktree and task branch are reclaimed.
pub const ACCEPTED_DELIVERY_REF_PREFIX: &str = "refs/alfonso/accepted/";

/// The ref that preserves the accepted, unintegrated delivery of `task_id`.
pub fn accepted_delivery_ref(task_id: &str) -> String {
    format!("{ACCEPTED_DELIVERY_REF_PREFIX}{task_id}")
}

/// Point `accepted_delivery_ref(task_id)` at `tip` so the commit outlives the task
/// branch, which worktree reclaim deletes. Rewriting the ref to the same commit
/// is a no-op, so a retried settlement is safe. Returns the ref name.
pub fn preserve_accepted_delivery(
    repo_path: &str,
    task_id: &str,
    tip: &str,
) -> Result<String, Refusal> {
    let reference = accepted_delivery_ref(task_id);
    preserve_delivery_ref(repo_path, reference, tip, "accepted")
}

/// Keep committed work reachable even when cancellation or discard deletes its task branch.
pub fn reclaimed_delivery_ref(task_id: &str) -> String {
    format!("refs/alfonso/reclaimed/{task_id}")
}

/// The durable recovery ref, only when it currently resolves to a commit.
pub fn confirmed_reclaimed_delivery_ref(worktree: &TaskWorktree, task_id: &str) -> Option<String> {
    let reference = reclaimed_delivery_ref(task_id);
    reclaim_ref_tip(&worktree.repo_root, &reference).map(|_| reference)
}

pub fn preserve_reclaimed_delivery(
    repo_path: &str,
    task_id: &str,
    tip: &str,
) -> Result<String, Refusal> {
    preserve_delivery_ref(repo_path, reclaimed_delivery_ref(task_id), tip, "reclaimed")
}

fn preserve_delivery_ref(
    repo_path: &str,
    reference: String,
    tip: &str,
    disposition: &str,
) -> Result<String, Refusal> {
    let check = git_raw(repo_path, &["check-ref-format", &reference])?;
    if !check.status.success() {
        return Err(Refusal::new(
            "accepted_ref_invalid",
            format!("`{reference}` is not a valid git ref name"),
        ));
    }
    let tip_sha = resolve_commit_ref(repo_path, tip, "delivery tip")?;
    let previous = git_raw(repo_path, &["show-ref", "--verify", "--quiet", &reference])?;
    let old = match previous.status.code() {
        Some(0) => resolve_commit_ref(repo_path, &reference, "preserved delivery ref")?,
        Some(1) => "0".repeat(tip_sha.len()),
        _ => return Err(Refusal::new("accepted_ref_failed", git_failure(&previous))),
    };
    let update = git_raw(
        repo_path,
        &[
            "update-ref",
            "-m",
            &format!("alfonso: keep {disposition} task delivery"),
            &reference,
            &tip_sha,
            &old,
        ],
    )?;
    if !update.status.success() {
        return Err(Refusal::new("accepted_ref_failed", git_failure(&update)));
    }
    Ok(reference)
}

/// True when `commit` is reachable from `reference` in `repo_root`. An absent ref
/// or a failed git call answers false.
pub fn ref_contains_commit(repo_root: &str, commit: &str, reference: &str) -> bool {
    optional_commit(repo_root, reference)
        .ok()
        .flatten()
        .is_some_and(|resolved| is_ancestor(repo_root, commit, &resolved).unwrap_or(false))
}

pub struct VerifyAndApplyGitEffectInput<'a> {
    pub repo_path: &'a str,
    pub merged_ref: &'a str,
    pub expected_integration_head: &'a str,
    pub git_effect_policy: GitEffectPolicy,
    pub left_out: &'a [String],
    pub merged_with_changes: &'a [String],
    pub superseded_branch: Option<&'a str>,
    pub idempotency_key: &'a str,
    /// The branch the merged ref must be integrated into. `None` fences the
    /// repository's HEAD for verification, even in a detached checkout. Only a
    /// provenance merge needs a checked-out branch to update. A campaign names
    /// its integration branch so slices settle before anything reaches main.
    pub integration_ref: Option<&'a str>,
    /// The delivery's tip commit. When known, a verify-only settlement counts as
    /// integrated when this commit (or a patch-equivalent copy of every commit
    /// on it) is reachable from the resolved merged ref itself, so a slice merged
    /// to a feature branch settles against that branch before it reaches main.
    /// `None` keeps the older rule: the merged ref must be in the integration head.
    pub delivery_tip: Option<&'a str>,
    /// The commit the worker started from, as recorded for its worktree. The
    /// delivery is the commits from here to `delivery_tip`; a worker based on a
    /// commit that never reached the merged ref does not owe that commit's
    /// content. `None` falls back to the merge base of the tip and the merged ref.
    pub delivery_base: Option<&'a str>,
}

/// A machine-readable refusal returned when local git settlement preparation cannot proceed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
    pub detail: Option<serde_json::Value>,
}

impl Refusal {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            detail: None,
        }
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for Refusal {}

/// True for a `mason`-agent task (the only worktree-eligible agent), tolerating a legacy
/// leading zero-width-space in the agent name.
pub fn is_mason_worktree_eligible(agent: &str) -> bool {
    agent.trim_start_matches('\u{200B}').to_lowercase() == "mason"
}

/// Default worktree root under the platform data home, retaining the legacy `alfonso` component.
pub fn default_worktree_root() -> PathBuf {
    crate::test_paths::refuse_default_worktree_root();
    worktree_root_under(crate::data_home::resolve(crate::data_home::WORKTREE))
}

pub(crate) fn worktree_root_under(home: Option<PathBuf>) -> PathBuf {
    data_home_or_legacy_default(home)
        .join("cortexkit")
        .join("alfonso")
        .join("worktrees")
}

/// The user-level data directory, falling back to `./.local/share` on Unix.
pub fn data_home() -> PathBuf {
    data_dir()
}

pub(crate) fn data_dir() -> PathBuf {
    data_home_or_legacy_default(crate::data_home::resolve(crate::data_home::WORKTREE))
}

pub(crate) fn data_home_or_legacy_default(home: Option<PathBuf>) -> PathBuf {
    home.unwrap_or_else(|| PathBuf::from(".").join(".local").join("share"))
}

// ── git/fs primitives ────────────────────────────────────────────────────────

/// Run `git <args>` in `cwd`, returning trimmed stdout or a non-empty diagnostic.
fn git(cwd: &str, args: &[&str]) -> Result<String, String> {
    let out = git_raw(cwd, args).map_err(|e| e.message)?;
    if !out.status.success() {
        return Err(format!("git {}: {}", args.join(" "), git_failure(&out)));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Directory replacement must consult the current index, not an old hydration
/// receipt or ignore rule: ignored directories can still contain tracked files.
/// Within one launch the answer is reused only while the index file is unchanged.
fn refuse_tracked_hydration_directory(root: &Path, relative: &Path) -> Result<(), String> {
    let name = relative
        .to_str()
        .ok_or_else(|| format!("non-UTF-8 hydration directory: {}", relative.display()))?;
    let name = git_relative_key(name);
    let tracked = launch_memo::tracked_directory(root, relative, || {
        launch_memo::note_work("tracked_directory_query");
        match git(
            &root.to_string_lossy(),
            &["--literal-pathspecs", "ls-files", "-z", "--", &name],
        ) {
            Ok(tracked) => Ok(!tracked.is_empty()),
            // Outside any Git work tree nothing can be tracked, so there is no index
            // to protect. Any other failure still refuses: the index exists but could
            // not be read.
            Err(error) if error.contains("not a git repository") => Ok(false),
            Err(error) => Err(format!(
                "refuse hydration directory {name}: cannot verify Git index: {error}"
            )),
        }
    })?;
    if tracked {
        return Err(format!(
            "refuse hydration directory {name}: contains Git-tracked files"
        ));
    }
    Ok(())
}

/// Upper bound on one Git command core runs in a worktree or its repository. It exists to
/// stop a hung Git (a stuck filter, a wedged filesystem, a helper waiting for input), not
/// to pace normal work, so it leaves room for a full checkout of a large repository or a
/// `clean -fdx` of a large build tree.
const CORE_GIT_TIMEOUT: Duration = Duration::from_secs(600);
/// Core parses Git's stdout as data; past this size the command fails rather than
/// returning a partial listing.
const CORE_GIT_STDOUT_CAP: usize = 64 * 1024 * 1024;
/// Git's stderr is only used in diagnostics; the rest of it is drained and dropped.
const CORE_GIT_STDERR_CAP: usize = 64 * 1024;

// Git enumerates sibling administrative directories during `worktree list`; a concurrent
// remove or prune can delete one after enumeration and make the listing fail. Coordinate
// worktree commands by common directory, including commands issued from linked checkouts.
fn worktree_administration_lock(directory: &Path) -> Arc<Mutex<()>> {
    type Locks = std::collections::HashMap<PathBuf, std::sync::Weak<Mutex<()>>>;
    static LOCKS: OnceLock<Mutex<Locks>> = OnceLock::new();
    let dot_git = directory.join(".git");
    let common = if dot_git.is_dir() {
        dot_git
    } else if let Ok(pointer) = std::fs::read_to_string(&dot_git) {
        pointer
            .trim()
            .strip_prefix("gitdir:")
            .map(|admin| {
                let admin = directory.join(admin.trim());
                std::fs::read_to_string(admin.join("commondir"))
                    .map(|common| admin.join(common.trim()))
                    .unwrap_or(admin)
            })
            .unwrap_or_else(|| directory.to_path_buf())
    } else {
        directory.to_path_buf()
    };
    let key = std::fs::canonicalize(&common).unwrap_or(common);
    let mut locks = LOCKS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    locks.retain(|_, lock| lock.strong_count() > 0);
    if let Some(lock) = locks.get(&key).and_then(std::sync::Weak::upgrade) {
        return lock;
    }
    let lock = Arc::new(Mutex::new(()));
    locks.insert(key, Arc::downgrade(&lock));
    lock
}

#[cfg(test)]
type WorktreeAdministrationHook = Arc<dyn Fn(&Path, &str, bool) + Send + Sync>;
#[cfg(test)]
static WORKTREE_ADMINISTRATION_HOOK: Mutex<Option<WorktreeAdministrationHook>> = Mutex::new(None);

#[cfg(test)]
fn worktree_administration_hook(directory: &Path, operation: &str, acquired: bool) {
    let hook = WORKTREE_ADMINISTRATION_HOOK.lock().unwrap().clone();
    if let Some(hook) = hook {
        hook(directory, operation, acquired);
    }
}

/// Supervise a Git process tree to `deadline`, bounding output and feeding it `stdin` if given.
/// The exit status is returned, not judged: callers tell "exit 1" from failure.
fn run_core_git(
    command: Command,
    stdin: Option<&[u8]>,
    deadline: Instant,
) -> Result<std::process::Output, String> {
    launch_memo::note_work("core_git_child");
    let args = command.get_args().collect::<Vec<_>>();
    let administration = args
        .windows(2)
        .find(|args| args[0] == "worktree")
        .and_then(|args| {
            command
                .get_current_dir()
                .map(|directory| (directory, args[1]))
        });
    let lock = administration.map(|(directory, _)| worktree_administration_lock(directory));
    #[cfg(test)]
    if let Some((directory, operation)) = administration {
        worktree_administration_hook(directory, &operation.to_string_lossy(), false);
    }
    let _held = git_commands::wait_for_worktree_administration(lock.as_deref())?;
    #[cfg(test)]
    if let Some((directory, operation)) = administration {
        worktree_administration_hook(directory, &operation.to_string_lossy(), true);
    }
    let output = crate::bounded_process::run_bounded_output(
        command,
        stdin,
        deadline,
        CORE_GIT_STDOUT_CAP,
        CORE_GIT_STDERR_CAP,
    )?;
    match output.status {
        Some(status) => Ok(std::process::Output {
            status,
            stdout: output.stdout,
            stderr: output.stderr,
        }),
        None if output.timed_out => Err(format!(
            "git did not finish before its deadline and was killed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )),
        None => Err(format!(
            "git output exceeded {} MiB and the command was stopped",
            CORE_GIT_STDOUT_CAP / (1024 * 1024)
        )),
    }
}

/// [`run_core_git`] with the standard core deadline and no stdin, for Git that core runs
/// about worktrees from outside this module.
pub fn run_core_git_command(command: Command) -> Result<std::process::Output, String> {
    run_core_git(command, None, Instant::now() + CORE_GIT_TIMEOUT)
}

fn git_raw(cwd: &str, args: &[&str]) -> Result<std::process::Output, Refusal> {
    git_raw_until(cwd, args, Instant::now() + CORE_GIT_TIMEOUT)
}

#[cfg(any(test, feature = "test-support"))]
// Run the real production functions in a child rather than changing HOME or
// Git environment variables shared by concurrent tests in this process.
pub fn isolated_git_identity_process(test_name: &str) -> bool {
    if std::env::var("PREFRONTAL_IDENTITY_TEST_CHILD").as_deref() == Ok(test_name) {
        assert_eq!(std::env::var("GIT_CONFIG_NOSYSTEM").unwrap(), "1");
        for key in ["HOME", "XDG_CONFIG_HOME"] {
            let path = std::env::var_os(key).unwrap();
            assert_eq!(std::fs::read_dir(path).unwrap().count(), 0);
        }
        return true;
    }
    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let home = scratch.path().join("home");
    let config = scratch.path().join("config");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&config).unwrap();
    let mut command = Command::new(prefrontal_test_support::current_test_exe().unwrap());
    command
        .args(["--exact", test_name, "--nocapture"])
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap());
    // A Windows child without TEMP can default to the unwritable system temp directory.
    #[cfg(windows)]
    command.env("TEMP", scratch.path());
    // Keep Rust's installed-target lookup available even though Git HOME is empty.
    if let Some(rustup_home) = std::env::var_os("RUSTUP_HOME") {
        command.env("RUSTUP_HOME", rustup_home);
    }
    let output = command
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", config)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "Daemon Author")
        .env("GIT_AUTHOR_EMAIL", "daemon-author@example.invalid")
        .env("GIT_COMMITTER_NAME", "Daemon Committer")
        .env("GIT_COMMITTER_EMAIL", "daemon-committer@example.invalid")
        .env("GIT_CONFIG_COUNT", "2")
        .env("GIT_CONFIG_KEY_0", "user.name")
        .env("GIT_CONFIG_VALUE_0", "Daemon Config")
        .env("GIT_CONFIG_KEY_1", "user.email")
        .env("GIT_CONFIG_VALUE_1", "daemon-config@example.invalid")
        .env("PREFRONTAL_IDENTITY_TEST_CHILD", test_name)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed; 0 failed"),
        "isolated test {test_name}: {stdout}\n{}",
        String::from_utf8_lossy(&output.stderr),
    );
    false
}

#[cfg(any(test, feature = "test-support"))]
pub fn configure_fixture_owner(repo: &Path) {
    // Conditional global config exercises Git's checkout-specific resolution
    // without writing user identity into any repository's config. It writes
    // $HOME/.gitconfig, so it runs only inside the child that
    // isolated_git_identity_process starts with an empty scratch HOME. A test
    // that skips that guard would overwrite the developer's real Git config.
    assert!(
        std::env::var_os("PREFRONTAL_IDENTITY_TEST_CHILD").is_some(),
        "configure_fixture_owner writes $HOME/.gitconfig: call it only after \
         isolated_git_identity_process(...) returns true"
    );
    let home = PathBuf::from(std::env::var_os("HOME").unwrap());
    let owner = home.join("owner.conf");
    std::fs::write(
        &owner,
        "[user]\nname = Repository Owner\nemail = owner@example.com\n",
    )
    .unwrap();
    let gitdir = platform::fixture_git_config_path(&repo.join(".git"));
    // Git resolves owner.conf relative to the isolated .gitconfig.
    std::fs::write(home.join(".gitconfig"), format!(
        "[user]\nname = Global Fallback\nemail = global@example.invalid\n[includeIf \"gitdir:{gitdir}\"]\npath = owner.conf\n[includeIf \"gitdir:{gitdir}/**\"]\npath = owner.conf\n",
    )).unwrap();
}

// Pin automatic commits to the checkout's configured owner rather than any
// author/committer identity inherited from the daemon process.
struct RepositoryCommitIdentity {
    name: String,
    email: String,
}

impl RepositoryCommitIdentity {
    fn config_args(key: &str) -> [&str; 4] {
        // Keep the empty fallback attached to its option across Windows process argument parsing.
        ["config", "--default=", "--get", key]
    }

    fn resolve(mut config: impl FnMut(&str) -> Result<String, String>) -> Result<Self, String> {
        let name = config("user.name")?;
        let email = config("user.email")?;
        if name.trim().is_empty() || email.trim().is_empty() {
            let [(_, name), (_, email)] = FALLBACK_COMMIT_IDENTITY.map(|(k, v)| (k, v.to_owned()));
            return Ok(Self { name, email });
        }
        Ok(Self { name, email })
    }

    fn apply(&self, command: &mut Command) {
        clear_git_identity_environment(command);
        command.args([
            "-c",
            &format!("user.name={}", self.name),
            "-c",
            &format!("user.email={}", self.email),
        ]);
    }
}

fn clear_git_identity_environment(command: &mut Command) {
    // Git's author/committer variables override -c, and command-scope config from
    // the daemon must not override the checkout's worktree/local/global config.
    for key in [
        "GIT_AUTHOR_NAME",
        "GIT_AUTHOR_EMAIL",
        "GIT_COMMITTER_NAME",
        "GIT_COMMITTER_EMAIL",
        "EMAIL",
        "GIT_CONFIG_COUNT",
        "GIT_CONFIG_PARAMETERS",
    ] {
        command.env_remove(key);
    }
}

fn repository_commit_identity(cwd: &str) -> Result<RepositoryCommitIdentity, Refusal> {
    RepositoryCommitIdentity::resolve(|key| {
        let mut command = crate::git_policy::operation_command(
            Path::new(cwd),
            OsStr::new("git"),
            OsStr::new("config"),
        )?;
        clear_git_identity_environment(&mut command);
        command.args(RepositoryCommitIdentity::config_args(key));
        read_identity_config(command, Instant::now() + CORE_GIT_TIMEOUT)
            .map_err(|error| format!("could not read git identity in {cwd}: {error}"))
    })
    .map_err(|error| Refusal::new("git_identity_unavailable", error))
}

fn read_identity_config(command: Command, deadline: Instant) -> Result<String, String> {
    let output = run_core_git(command, None, deadline)?;
    if !output.status.success() {
        return Err(git_failure(&output));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn core_commit_git_raw(cwd: &str, args: &[&str]) -> Result<std::process::Output, Refusal> {
    let identity = repository_commit_identity(cwd)?;
    let mut command = crate::git_policy::operation_command(
        Path::new(cwd),
        OsStr::new("git"),
        OsStr::new(args[0]),
    )
    .map_err(|error| Refusal::new("git_unavailable", error))?;
    identity.apply(&mut command);
    crate::git_policy::add_internal_args(&mut command, args.iter().map(OsStr::new));
    run_core_git(command, None, Instant::now() + CORE_GIT_TIMEOUT).map_err(|error| {
        Refusal::new(
            "git_unavailable",
            format!("could not run git in {cwd}: {error}"),
        )
    })
}

fn git_failure(output: &std::process::Output) -> String {
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if stderr.is_empty() {
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if stdout.is_empty() {
            format!("git exited with {} without a diagnostic", output.status)
        } else {
            stdout
        }
    } else {
        stderr
    }
}

fn resolve_commit_ref(
    repo_path: &str,
    reference: &str,
    role: &'static str,
) -> Result<String, Refusal> {
    crate::git_input::refuse_option(reference, role)
        .map_err(|error| Refusal::new("option_ref_refused", error))?;
    if reference.trim().is_empty() {
        return Err(Refusal::new(
            "empty_ref",
            format!("{role} must not be empty"),
        ));
    }
    let expression = format!("{reference}^{{commit}}");
    let output = git_raw(
        repo_path,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            "--end-of-options",
            &expression,
        ],
    )?;
    if !output.status.success() {
        let quiet_detail = git_failure(&output);
        let explanation = explain_unresolved_commit(repo_path, reference, &expression);
        let code = if quiet_detail.to_ascii_lowercase().contains("ambiguous")
            || explanation
                .git_output
                .to_ascii_lowercase()
                .contains("ambiguous")
        {
            "ambiguous_ref"
        } else {
            "unresolvable_ref"
        };
        return Err(Refusal::new(
            code,
            format!(
                "{role} `{reference}` does not resolve to one local commit in repository {repo_path}: {}",
                explanation.message
            ),
        ));
    }
    let resolved = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if resolved.len() != 40 || !resolved.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return Err(Refusal::new(
            "invalid_resolved_ref",
            format!("{role} `{reference}` did not resolve to a full SHA-1 commit id"),
        ));
    }
    Ok(resolved)
}

/// Why `rev-parse --verify --quiet` found no commit, for a refusal that has to make sense
/// without opening the repository.
struct UnresolvedCommitExplanation {
    /// Names the exact Git command and what it printed, or says it printed nothing.
    message: String,
    /// Git's own stderr from that command, used only to classify the refusal.
    git_output: String,
}

/// `--quiet` makes Git print nothing when a name is missing, so a refusal built from that
/// run alone cannot say why. Read the same expression once more without `--quiet` and
/// report the exact command and Git's stderr, so a reader can rerun it by hand in the
/// same repository and compare with what they see.
fn explain_unresolved_commit(
    repo_path: &str,
    reference: &str,
    expression: &str,
) -> UnresolvedCommitExplanation {
    let command = format!(
        "git -C {} rev-parse --verify --end-of-options {}",
        quote_shell_argument(repo_path),
        quote_shell_argument(expression)
    );
    let output = match git_raw(
        repo_path,
        &["rev-parse", "--verify", "--end-of-options", expression],
    ) {
        Ok(output) => output,
        Err(refusal) => {
            return UnresolvedCommitExplanation {
                message: format!(
                    "`{command}` could not be run for a diagnostic: {}",
                    refusal.message
                ),
                git_output: String::new(),
            }
        }
    };
    let stderr = String::from_utf8_lossy(&output.stderr)
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("; ");
    let message = if output.status.success() {
        // The name exists now but did not a moment ago: it was created or moved
        // while settlement read it, and a retry will see the new state.
        format!(
            "a second read with `{command}` resolved it to {}, so the ref changed while it was being read; retry",
            String::from_utf8_lossy(&output.stdout).trim()
        )
    } else if stderr.is_empty() {
        format!(
            "`{command}` exited with {} and Git printed no diagnostic",
            output.status
        )
    } else {
        format!("`{command}` exited with {}: {stderr}", output.status)
    };
    let message = match (
        output.status.success(),
        missing_ref_note(repo_path, reference),
    ) {
        (false, Some(note)) => format!("{message}. {note}"),
        _ => message,
    };
    UnresolvedCommitExplanation {
        message,
        git_output: stderr,
    }
}

/// Say plainly when no ref of the given name exists at all, so a refusal tells a missing
/// branch or tag apart from a ref that exists but does not name a commit. A caller that
/// creates a branch and settles on it in two tool calls issued at the same time can have
/// the settle read the name before the branch is written; the note names that case.
/// Returns `None` for spellings that are not plain ref names (revision expressions,
/// abbreviated commit ids) and when the refs cannot be listed.
fn missing_ref_note(repo_path: &str, reference: &str) -> Option<String> {
    let plain_name = !reference.contains("..")
        && !reference.contains("@{")
        && !reference
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control() || "~^:?*[\\".contains(ch));
    if !plain_name || reference.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return None;
    }
    // The places Git's own name lookup tries, in rev-parse's order. A pattern also
    // matches refs nested below it, so an empty listing proves no ref of this name.
    let patterns = [
        reference.to_string(),
        format!("refs/{reference}"),
        format!("refs/tags/{reference}"),
        format!("refs/heads/{reference}"),
        format!("refs/remotes/{reference}"),
    ];
    let mut args = vec!["for-each-ref", "--count=1", "--format=%(refname)"];
    args.extend(patterns.iter().map(String::as_str));
    let output = git_raw(repo_path, &args).ok()?;
    if !output.status.success() || !String::from_utf8_lossy(&output.stdout).trim().is_empty() {
        return None;
    }
    Some(format!(
        "No branch, tag or other ref named `{reference}` exists in that repository right now. If a command running at the same time as this call creates it, wait for that command to finish, then retry"
    ))
}

/// Quote one argument for a POSIX shell so a command printed in a refusal can be pasted.
fn quote_shell_argument(argument: &str) -> String {
    format!("'{}'", argument.replace('\'', "'\\''"))
}

/// Resolve a commit's immutable tree object for CandidateIdentityV1.
pub fn commit_tree(repo_path: &str, commit: &str) -> Result<String, Refusal> {
    resolve_tree_ref(repo_path, &format!("{commit}^{{tree}}"))
}

/// The repository's current HEAD sha. Settlement uses this as the default
/// integration-head fence when the caller does not supply one; the verifier's
/// own head lock still detects a move between this read and the settle.
pub fn current_repo_head(repo_path: &str) -> Result<String, Refusal> {
    let output = git_raw(repo_path, &["rev-parse", "--verify", "--quiet", "HEAD"])?;
    if !output.status.success() {
        return Err(Refusal::new(
            "head_unresolvable",
            format!(
                "could not resolve repository HEAD: {}",
                git_failure(&output)
            ),
        ));
    }
    let resolved = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if resolved.len() != 40 || !resolved.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return Err(Refusal::new(
            "head_unresolvable",
            format!("repository HEAD resolved to a non-sha value: {resolved}"),
        ));
    }
    Ok(resolved)
}

fn resolve_tree_ref(repo_path: &str, reference: &str) -> Result<String, Refusal> {
    crate::git_input::refuse_option(reference, "tree ref")
        .map_err(|error| Refusal::new("option_ref_refused", error))?;
    let output = git_raw(
        repo_path,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            "--end-of-options",
            reference,
        ],
    )?;
    if !output.status.success() {
        return Err(Refusal::new(
            "tree_unresolvable",
            format!(
                "could not resolve integration tree: {}",
                git_failure(&output)
            ),
        ));
    }
    let resolved = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if resolved.len() != 40 || !resolved.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return Err(Refusal::new(
            "invalid_resolved_tree",
            "integration tree did not resolve to a full SHA-1 object id",
        ));
    }
    Ok(resolved)
}

pub fn is_ancestor(repo_path: &str, ancestor: &str, descendant: &str) -> Result<bool, Refusal> {
    let resolve = |reference: &str, role| {
        if is_full_sha(reference) {
            Ok(reference.to_string())
        } else {
            resolve_commit_ref(repo_path, reference, role)
        }
    };
    let ancestor = resolve(ancestor, "ancestor ref")?;
    let descendant = resolve(descendant, "descendant ref")?;
    let output = git_raw(
        repo_path,
        &["merge-base", "--is-ancestor", &ancestor, &descendant],
    )?;
    if output.status.success() {
        return Ok(true);
    }
    if output.status.code() == Some(1) {
        return Ok(false);
    }
    Err(Refusal::new(
        "ancestry_check_failed",
        format!(
            "git could not compare `{ancestor}` with integration head `{descendant}`: {}",
            git_failure(&output)
        ),
    ))
}

/// Check a commit against a snapshot of shipping tips with one bounded graph walk.
pub fn is_ancestor_of_any(
    repo_path: &str,
    ancestor: &str,
    tips: &[(String, String)],
) -> Result<bool, Refusal> {
    let ancestor = if is_full_sha(ancestor) {
        ancestor.to_owned()
    } else {
        resolve_commit_ref(repo_path, ancestor, "ancestor ref")?
    };
    let descendants: BTreeSet<&str> = tips.iter().map(|(_, tip)| tip.as_str()).collect();
    if descendants.is_empty() {
        return Ok(false);
    }
    // Without --octopus, merge-base compares the first commit with a hypothetical
    // merge of the remaining tips. It returns that commit exactly when at least
    // one tip contains it; --octopus would instead require every tip to contain it.
    let mut args = vec!["merge-base", &ancestor];
    args.extend(descendants);
    let output = git_raw(repo_path, &args)?;
    if output.status.success() {
        return Ok(String::from_utf8_lossy(&output.stdout).trim() == ancestor);
    }
    if output.status.code() == Some(1) {
        return Ok(false);
    }
    Err(Refusal::new(
        "ancestry_check_failed",
        format!(
            "git could not compare `{ancestor}` with shipping tips: {}",
            git_failure(&output)
        ),
    ))
}

pub use shipping_proofs::is_patch_equivalent_to_any;

/// True when `reference` (for example a settlement's recorded merged ref) is reachable from
/// the repository's checked-out HEAD. An unresolvable ref or a failed git call answers false.
pub fn ref_reachable_from_head(repo_root: &str, reference: &str) -> bool {
    !reference.trim().is_empty()
        && is_ancestor(repo_root, reference.trim(), "HEAD").unwrap_or(false)
}

/// True when a lasting local branch or tag holds `reference` and `head` is part of it, so the
/// task branch can be deleted without losing a commit. Branches under `refs/heads/alfonso/` are
/// not lasting: task and pool branches are deleted by their own reclaim, which would strand a
/// delivery that only they held. An unresolvable ref or a failed git call answers false.
pub fn delivery_held_by_lasting_ref(repo_root: &str, head: &str, reference: &str) -> bool {
    let reference = reference.trim();
    if reference.is_empty() || !is_ancestor(repo_root, head, reference).unwrap_or(false) {
        return false;
    }
    git(
        repo_root,
        &[
            "for-each-ref",
            "--contains",
            reference,
            "--format=%(refname)",
            "refs/heads",
            "refs/tags",
        ],
    )
    .is_ok_and(|refs| {
        refs.lines()
            .map(str::trim)
            .any(|name| !name.is_empty() && !name.starts_with("refs/heads/alfonso/"))
    })
}

pub(crate) fn is_full_sha(value: &str) -> bool {
    value.len() == 40 && value.chars().all(|ch| ch.is_ascii_hexdigit())
}

/// Resolve `reference` to a commit, or `None` when it names nothing.
fn optional_commit(repo_path: &str, reference: &str) -> Result<Option<String>, Refusal> {
    crate::git_input::refuse_option(reference, "commit ref")
        .map_err(|error| Refusal::new("option_ref_refused", error))?;
    let expression = format!("{reference}^{{commit}}");
    let output = git_raw(
        repo_path,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            "--end-of-options",
            &expression,
        ],
    )?;
    if !output.status.success() {
        return Ok(None);
    }
    let resolved = String::from_utf8_lossy(&output.stdout).trim().to_string();
    Ok(is_full_sha(&resolved).then_some(resolved))
}

pub fn reclaim_ref_tip(repo: &str, reference: &str) -> Option<String> {
    optional_commit(repo, reference).ok().flatten()
}

pub fn reclaim_status(path: &str) -> Option<String> {
    git(
        path,
        &[
            "--no-optional-locks",
            "-c",
            "core.fsmonitor=false",
            "status",
            "--porcelain",
            "--untracked-files=all",
        ],
    )
    .ok()
}

/// Is the delivery in `merged`? Either its tip is an ancestor of `merged`, or
/// merging it would leave the target tree unchanged, its commits have
/// patch-identical copies, or a range of target commits adds and removes the
/// same ordered bytes per file, ignoring surrounding context and line positions.
/// Reclaim uses the same rule.
/// `recorded_base` is the worker's starting commit; when it is an ancestor of
/// the tip, only the commits after it count as the delivery, otherwise the
/// delivery is everything since the merge base.
fn delivery_integrated_in(
    repo_path: &str,
    delivery_tip: &str,
    merged: &str,
    recorded_base: Option<&str>,
) -> Result<bool, Refusal> {
    Ok(integration_evidence(repo_path, delivery_tip, merged, recorded_base)?.is_some())
}

fn integration_evidence(
    repo_path: &str,
    delivery_tip: &str,
    merged: &str,
    recorded_base: Option<&str>,
) -> Result<Option<Vec<String>>, Refusal> {
    static CACHE: OnceLock<Mutex<CommitKeyedCache<ContainmentVerdict>>> = OnceLock::new();
    cached_containment(
        &CACHE,
        repo_path,
        delivery_tip,
        merged,
        recorded_base,
        |tip, target, base| integration_evidence_uncached(repo_path, tip, target, base),
    )
}

fn integration_evidence_uncached(
    repo_path: &str,
    delivery_tip: &str,
    merged: &str,
    recorded_base: Option<&str>,
) -> Result<Option<Vec<String>>, Refusal> {
    if is_ancestor(repo_path, delivery_tip, merged)? {
        return Ok(Some(Vec::new()));
    }
    if let Some(base) = recorded_delivery_base(repo_path, delivery_tip, recorded_base)? {
        if delivery_blob_remaining(repo_path, &base, delivery_tip, merged)?.is_empty() {
            return Ok(Some(Vec::new()));
        }
    }
    let (contained, remaining) =
        delivery_tree_containment(repo_path, delivery_tip, merged, recorded_base)?;
    if contained {
        return Ok(Some(Vec::new()));
    }
    patch_integration_evidence(repo_path, delivery_tip, merged, recorded_base).map_err(
        |mut error| {
            // Settlement adds the cutoff's path listing using the declared delivery paths.
            if error.code != "line_equivalence_search_cut_off" {
                error.message.push_str(&remaining);
            }
            error
        },
    )
}

/// Preservation saves are recovery artifacts, not reviewed work. Their subject
/// and trailer identify them independently of the repository owner's identity;
/// ordinary commits to the same paths must still be integrated.
fn delivery_containment_tip(repo_path: &str, tip: &str) -> Result<(String, Vec<String>), Refusal> {
    let mut cursor = resolve_commit_ref(repo_path, tip, "delivery tip")?;
    let mut excluded = Vec::new();
    loop {
        let output = git_raw(
            repo_path,
            &[
                "log",
                "--first-parent",
                "--max-count=500",
                "-z",
                "--format=%an%x00%ae%x00%s%x00%P%x00%(trailers:key=Alfonso-Preserved,valueonly)",
                &cursor,
            ],
        )?;
        if !output.status.success() {
            return Err(Refusal::new(
                "containment_check_failed",
                git_failure(&output),
            ));
        }
        let metadata = String::from_utf8_lossy(&output.stdout);
        let fields: Vec<_> = metadata.split('\0').collect();
        if fields.len() < 5 || fields.len() % 5 != 1 {
            return Ok((cursor, excluded));
        }
        for fields in fields.chunks_exact(5) {
            let marked = fields[2] == RECLAIM_AUTOCOMMIT_SUBJECT
                && fields[4]
                    .lines()
                    .any(|value| matches!(value.trim(), "reclaim" | "retry"));
            // Older saves had no trailer and used this exact author and subject.
            // Remove this compatibility case once no task branch awaiting review and
            // settlement holds an older save.
            let legacy = fields[0] == "Alfonso Campaign"
                && fields[1] == "campaign@cortexkit.local"
                && fields[2] == PREVIOUS_RECLAIM_AUTOCOMMIT_SUBJECT;
            if !marked && !legacy {
                return Ok((cursor, excluded));
            }
            let parents: Vec<_> = fields[3].split_whitespace().collect();
            if parents.len() != 1 {
                return Err(Refusal::new(
                "preservation_parent_ambiguous",
                format!("core preservation commit {cursor} must have exactly one parent to identify its reviewed delivery"),
            ));
            }
            excluded.push(cursor);
            cursor = parents[0].to_string();
        }
    }
}

fn tree_entries_for_paths(
    repo_path: &str,
    commit: &str,
    paths: &[String],
) -> Result<BTreeMap<String, IntegrationTreeEntry>, Refusal> {
    let mut entries = BTreeMap::new();
    for batch in git_argument_batches(paths) {
        let mut args = vec![
            "--literal-pathspecs",
            "ls-tree",
            "-r",
            "-z",
            "--full-tree",
            commit,
            "--",
        ];
        args.extend(batch.iter().map(String::as_str));
        let output = git_raw(repo_path, &args)?;
        if !output.status.success() {
            return Err(Refusal::new(
                "containment_check_failed",
                git_failure(&output),
            ));
        }
        for record in output
            .stdout
            .split(|byte| *byte == 0)
            .filter(|record| !record.is_empty())
        {
            let record = std::str::from_utf8(record)
                .map_err(|error| Refusal::new("containment_check_failed", error.to_string()))?;
            let (metadata, path) = record.split_once('\t').ok_or_else(|| {
                Refusal::new(
                    "containment_check_failed",
                    "git ls-tree returned a malformed path record",
                )
            })?;
            let mut fields = metadata.split_whitespace();
            let Some(((mode, kind), object)) = fields.next().zip(fields.next()).zip(fields.next())
            else {
                return Err(Refusal::new(
                    "containment_check_failed",
                    "git ls-tree returned malformed entry metadata",
                ));
            };
            entries.insert(
                path.to_string(),
                IntegrationTreeEntry {
                    mode: mode.to_string(),
                    kind: kind.to_string(),
                    object: object.to_string(),
                },
            );
        }
    }
    Ok(entries)
}

/// The worker's recorded starting commit, resolved, when it bounds the
/// delivery: it must name a commit that is an ancestor of the delivery tip.
/// A missing, unresolvable or unrelated base answers `None`, and callers fall
/// back to the merge base of the tip and the target ref.
fn recorded_delivery_base(
    repo_path: &str,
    delivery_tip: &str,
    recorded_base: Option<&str>,
) -> Result<Option<String>, Refusal> {
    let Some(reference) = recorded_base.map(str::trim).filter(|base| !base.is_empty()) else {
        return Ok(None);
    };
    static BASES: OnceLock<Mutex<CommitKeyedCache<Option<String>>>> = OnceLock::new();
    let key = commit_cache_key(repo_path, &[delivery_tip, reference]);
    if let Some(cached) = key
        .as_ref()
        .and_then(|key| CommitKeyedCache::get(&BASES, key))
    {
        return Ok(cached);
    }
    let Some(base) = optional_commit(repo_path, reference)? else {
        return Ok(None);
    };
    let base = is_ancestor(repo_path, &base, delivery_tip)?.then_some(base);
    if let Some(key) = key {
        CommitKeyedCache::put(&BASES, key, base.clone(), 40);
    }
    Ok(base)
}

pub fn integration_branch(repo_path: &str) -> Result<String, Refusal> {
    let output = git_raw(repo_path, &["symbolic-ref", "--quiet", "HEAD"])?;
    if !output.status.success() {
        return Err(Refusal::new(
            "integration_branch_unavailable",
            "settlement requires a checked-out integration branch",
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn writable_integration_ref(repo_path: &str, reference: Option<&str>) -> Result<String, Refusal> {
    let Some(reference) = reference else {
        return integration_branch(repo_path);
    };
    crate::git_input::refuse_option(reference, "integration ref")
        .map_err(|error| Refusal::new("option_ref_refused", error))?;
    let output = git_raw(
        repo_path,
        &[
            "rev-parse",
            "--symbolic-full-name",
            "--verify",
            "--end-of-options",
            reference,
        ],
    )?;
    let resolved = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !output.status.success()
        || !resolved.starts_with("refs/heads/")
        || resolved.lines().count() != 1
    {
        return Err(Refusal::new(
            "integration_ref_not_branch",
            format!("integration_ref {reference:?} must resolve to one local branch"),
        ));
    }
    // update-ref accepts a bare name as a different ref, not as a branch shorthand.
    Ok(resolved)
}

/// Campaign integration points must move as deliveries land, not freeze a commit.
pub fn campaign_branch(repo_path: &str, reference: Option<&str>) -> Result<String, Refusal> {
    let branch = match reference {
        // Older campaigns can store the fully qualified spelling of a local
        // branch. It still moves as slices land; normalize it, not a tag or SHA.
        Some(reference) => reference
            .strip_prefix("refs/heads/")
            .unwrap_or(reference)
            .to_string(),
        None => {
            let remote = git(
                repo_path,
                &[
                    "symbolic-ref",
                    "--quiet",
                    "--short",
                    "refs/remotes/origin/HEAD",
                ],
            )
            .ok();
            let default = remote
                .and_then(|name| name.strip_prefix("origin/").map(str::to_owned))
                .or_else(|| {
                    ["main", "master"]
                        .into_iter()
                        .find(|branch| local_branch_ref_exists(repo_path, branch))
                        .map(str::to_owned)
                });
            match default {
                Some(branch) => branch,
                None => integration_branch(repo_path)?
                    .trim_start_matches("refs/heads/")
                    .to_string(),
            }
        }
    };
    if (branch.len() >= 7 && branch.bytes().all(|byte| byte.is_ascii_hexdigit()))
        || branch.starts_with("refs/")
        || git(
            repo_path,
            &["check-ref-format", &format!("refs/heads/{branch}")],
        )
        .is_err()
    {
        return Err(Refusal::new("integration_ref_not_branch", format!("integration_ref {branch:?} must be a branch name, not a commit SHA or revision expression; the integration branch must move as slices land")));
    }
    if !local_branch_ref_exists(repo_path, &branch) {
        return Err(Refusal::new("integration_ref_not_found", format!("integration branch {branch} does not exist in {repo_path}; create the branch there before setting integration_ref")));
    }
    Ok(branch)
}

pub fn campaign_branch_tip(repo_path: &str, branch: &str) -> Result<String, Refusal> {
    resolve_commit_ref(
        repo_path,
        &format!("refs/heads/{branch}"),
        "campaign integration branch",
    )
}

/// Configured remotes distinguish pushed branches from orphan tracking namespaces.
pub fn configured_remotes(repo_path: &str) -> Result<BTreeSet<String>, String> {
    let output = git_raw_until(
        repo_path,
        &["remote"],
        Instant::now() + Duration::from_secs(5),
    )
    .map_err(|error| error.message)?;
    if !output.status.success() {
        return Err(format!(
            "git could not list remotes: {}",
            git_failure(&output)
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::to_owned)
        .collect())
}

/// Read the configured remote-tracking upstream, or origin's branch when no
/// remote-tracking upstream is configured. This uses local refs and never fetches.
#[cfg(test)]
mod campaign_upstream_tip;
#[cfg(test)]
pub use campaign_upstream_tip::campaign_branch_upstream_tip;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CampaignBranchUpstream {
    pub reference: String,
    pub sha: String,
    pub ahead: u64,
    pub behind: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CampaignUpstreamStatus {
    NoUpstream,
    MissingLocally { reference: String },
    Tracked(CampaignBranchUpstream),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CampaignIntegrationBranch {
    pub branch: String,
    pub sha: String,
    pub upstream: CampaignUpstreamStatus,
}

/// Resolve a local integration branch and inspect its configured remote-tracking ref.
/// Preserve behind and diverged states so owner reports can describe them; admission
/// callers use `validate_campaign_integration_branch` to reject those histories.
/// The comparison uses existing refs only and never fetches.
pub fn resolve_campaign_integration_branch(
    repo_path: &str,
    reference: &str,
) -> Result<CampaignIntegrationBranch, Refusal> {
    let branch = reference
        .strip_prefix("refs/heads/")
        .unwrap_or(reference)
        .to_string();
    if (branch.len() >= 7 && branch.bytes().all(|byte| byte.is_ascii_hexdigit()))
        || branch.starts_with("refs/")
    {
        return Err(Refusal::new(
            "integration_ref_not_branch",
            format!("integration_ref {branch:?} must be a branch name, not a commit SHA or revision expression; the integration branch must move as slices land"),
        ));
    }
    let branch_ref = format!("refs/heads/{branch}");
    let format_check = campaign_git_output(repo_path, &["check-ref-format", &branch_ref])?;
    if !format_check.status.success() {
        return Err(Refusal::new(
            "integration_ref_not_branch",
            format!("integration_ref {branch:?} must be a branch name, not a commit SHA or revision expression; the integration branch must move as slices land"),
        ));
    }
    if campaign_git_text(
        repo_path,
        &["for-each-ref", "--format=%(refname)", &branch_ref],
    )? != branch_ref
    {
        return Err(Refusal::new(
            "integration_ref_not_found",
            format!("integration branch {branch} does not exist in {repo_path}; create the branch there before setting integration_ref"),
        ));
    }
    let sha = campaign_git_commit(repo_path, &branch_ref, "campaign integration branch")?;
    let upstream_ref = campaign_git_text(
        repo_path,
        &["for-each-ref", "--format=%(upstream)", &branch_ref],
    )?;
    let upstream = if upstream_ref.is_empty() {
        CampaignUpstreamStatus::NoUpstream
    } else {
        if campaign_git_text(
            repo_path,
            &["for-each-ref", "--format=%(refname)", &upstream_ref],
        )? != upstream_ref
        {
            CampaignUpstreamStatus::MissingLocally {
                reference: upstream_ref,
            }
        } else {
            let upstream_sha =
                campaign_git_commit(repo_path, &upstream_ref, "configured integration upstream")?;
            let counts = campaign_git_text(
                repo_path,
                &[
                    "rev-list",
                    "--count",
                    "--left-right",
                    &format!("{sha}...{upstream_sha}"),
                ],
            )?;
            let mut counts = counts.split_whitespace();
            let ahead = counts
                .next()
                .and_then(|count| count.parse::<u64>().ok())
                .ok_or_else(|| {
                    Refusal::new(
                        "git_unavailable",
                        "git returned malformed upstream ahead/behind counts",
                    )
                })?;
            let behind = counts
                .next()
                .and_then(|count| count.parse::<u64>().ok())
                .ok_or_else(|| {
                    Refusal::new(
                        "git_unavailable",
                        "git returned malformed upstream ahead/behind counts",
                    )
                })?;
            if counts.next().is_some() {
                return Err(Refusal::new(
                    "git_unavailable",
                    "git returned malformed upstream ahead/behind counts",
                ));
            }
            CampaignUpstreamStatus::Tracked(CampaignBranchUpstream {
                reference: upstream_ref,
                sha: upstream_sha,
                ahead,
                behind,
            })
        }
    };

    Ok(CampaignIntegrationBranch {
        branch,
        sha,
        upstream,
    })
}

pub fn validate_campaign_integration_branch(
    repo_path: &str,
    reference: &str,
) -> Result<CampaignIntegrationBranch, Refusal> {
    let resolved = resolve_campaign_integration_branch(repo_path, reference)?;
    match &resolved.upstream {
        CampaignUpstreamStatus::NoUpstream => {}
        CampaignUpstreamStatus::MissingLocally { reference } => {
            return Err(Refusal::new(
                "integration_ref_upstream_not_found",
                format!("integration branch {} configures upstream {reference}, but that remote-tracking ref does not resolve locally in {repo_path}; refresh the remote-tracking ref or unset the branch upstream", resolved.branch),
            ));
        }
        CampaignUpstreamStatus::Tracked(upstream) => {
            if upstream.ahead == 0 && upstream.behind > 0 {
                return Err(Refusal::new(
                    "integration_ref_behind_upstream",
                    format!("integration_ref {} is at {}, behind upstream {} at {} by {} commit(s); update it with `git -C {repo_path} merge --ff-only {}` or point integration_ref at a branch that is current", resolved.branch, resolved.sha, upstream.reference, upstream.sha, upstream.behind, upstream.reference),
                ));
            }
            if upstream.ahead > 0 && upstream.behind > 0 {
                return Err(Refusal::new(
                    "integration_ref_diverged_from_upstream",
                    format!("integration_ref {} is at {} and has diverged from upstream {} at {} ({} ahead, {} behind); reconcile the branch histories or point integration_ref at a branch that is current", resolved.branch, resolved.sha, upstream.reference, upstream.sha, upstream.ahead, upstream.behind),
                ));
            }
        }
    }
    Ok(resolved)
}

/// Refresh only the configured upstream, then advance the integration branch only
/// when its tip is an ancestor of that upstream's tip.
/// A checked-out branch advances through merge so Git updates its ref, index and
/// files together. A branch without a checkout uses a compare-and-swap ref update.
pub fn prepare_campaign_integration_branch(
    repo_path: &str,
    reference: &str,
) -> Result<(CampaignIntegrationBranch, Option<String>), Refusal> {
    let resolved = resolve_campaign_integration_branch(repo_path, reference)?;
    let branch_ref = format!("refs/heads/{}", resolved.branch);
    if !matches!(resolved.upstream, CampaignUpstreamStatus::NoUpstream) {
        let remote = campaign_internal_git_text(
            repo_path,
            &[
                "for-each-ref",
                "--format=%(upstream:remotename)",
                &branch_ref,
            ],
        )?;
        let remote_ref = campaign_internal_git_text(
            repo_path,
            &[
                "for-each-ref",
                "--format=%(upstream:remoteref)",
                &branch_ref,
            ],
        )?;
        let upstream_ref = campaign_git_text(
            repo_path,
            &["for-each-ref", "--format=%(upstream)", &branch_ref],
        )?;
        if remote != "." && !upstream_ref.starts_with("refs/remotes/") {
            return Err(Refusal::new("integration_ref_unsafe_upstream", format!(
                "integration_ref {} maps its remote upstream into {upstream_ref}, not a remote-tracking ref; no fetch or branch update was attempted. Remove that mapping before retrying; inspect it with `git -C {} config --get-all {}`",
                resolved.branch, quote_shell_argument(repo_path), quote_shell_argument(&format!("remote.{remote}.fetch"))
            )));
        }
        let refspec = format!("+{remote_ref}:{upstream_ref}");
        let fetch = campaign_internal_git_output(
            repo_path,
            &["fetch", "--no-tags", "--", &remote, &refspec],
        )?;
        if !fetch.status.success() {
            return Err(Refusal::new("integration_ref_fetch_failed", format!(
                "could not fetch integration_ref {} upstream: {}; run `git -C {} fetch --no-tags -- {} {}` and retry",
                resolved.branch, git_failure(&fetch), quote_shell_argument(repo_path), quote_shell_argument(&remote), quote_shell_argument(&refspec)
            )));
        }
    }
    let resolved = resolve_campaign_integration_branch(repo_path, reference)?;
    let CampaignUpstreamStatus::Tracked(upstream) = &resolved.upstream else {
        return validate_campaign_integration_branch(repo_path, reference)
            .map(|branch| (branch, None));
    };
    if upstream.ahead > 0 && upstream.behind > 0 {
        return Err(Refusal::new("integration_ref_diverged_from_upstream", format!(
            "integration_ref {} at {} has diverged from upstream {} at {} ({} ahead, {} behind); reconcile manually, starting with `git -C {} log --left-right --oneline {}...{}`; no branch or checkout was changed",
            resolved.branch, resolved.sha, upstream.reference, upstream.sha, upstream.ahead, upstream.behind,
            quote_shell_argument(repo_path), quote_shell_argument(&branch_ref), quote_shell_argument(&upstream.reference)
        )));
    }
    if upstream.behind == 0 {
        return Ok((resolved, None));
    }
    let listing =
        campaign_internal_git_text(repo_path, &["worktree", "list", "--porcelain", "-z"])?;
    let mut checkouts = Vec::new();
    let mut detached_checkouts = Vec::new();
    let mut path = None;
    for field in listing.split('\0') {
        if let Some(value) = field.strip_prefix("worktree ") {
            path = Some(value.to_string());
        } else if field.strip_prefix("branch ") == Some(branch_ref.as_str()) {
            if let Some(path) = path.take() {
                checkouts.push(path);
            }
        } else if field == "detached" {
            if let Some(path) = path.take() {
                detached_checkouts.push(path);
            }
        }
    }
    // Rebase detaches HEAD but still reserves its original branch. Treat that
    // worktree as a holder instead of updating the branch underneath the rebase.
    for checkout in detached_checkouts {
        for owner_path in campaign_git_paths(
            &checkout,
            &["rebase-merge/head-name", "rebase-apply/head-name"],
        )? {
            match std::fs::read_to_string(&owner_path) {
                Ok(owner) if owner.trim() == branch_ref => {
                    checkouts.push(checkout);
                    break;
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(Refusal::new(
                        "git_unavailable",
                        format!(
                            "cannot inspect rebase branch ownership at {}: {error}",
                            owner_path.display()
                        ),
                    ))
                }
            }
        }
    }
    // Inspect every registered holder, including branches forcibly checked out
    // twice. Never update multiple checkouts independently of their shared ref.
    for checkout in &checkouts {
        require_campaign_checkout_idle(checkout, &resolved.branch)?;
        let dirty = campaign_internal_git_text(
            checkout,
            &[
                "status",
                "--porcelain=v1",
                "--untracked-files=no",
                "--ignore-submodules=none",
            ],
        )?;
        if !dirty.is_empty() {
            return Err(Refusal::new("integration_ref_dirty_checkout", format!(
                "integration_ref {} cannot fast-forward from {} to {}: checkout {checkout} has uncommitted changes to tracked files; inspect with `git -C {} status --short --untracked-files=no`, commit or save those changes, then retry; no branch or checkout was changed",
                resolved.branch, resolved.sha, upstream.sha, quote_shell_argument(checkout)
            )));
        }
    }
    if checkouts.len() > 1 {
        return Err(Refusal::new("integration_ref_multiple_checkouts", format!(
            "integration_ref {} is checked out in multiple worktrees: {}; detach all but one before retrying; inspect with `git -C {} worktree list --porcelain`; no branch or checkout was changed",
            resolved.branch, checkouts.join(", "), quote_shell_argument(repo_path)
        )));
    }
    if let Some(checkout) = checkouts.first() {
        let update = campaign_internal_git_output(
            checkout,
            &["merge", "--ff-only", "--no-edit", &upstream.sha],
        )?;
        if !update.status.success() {
            return Err(Refusal::new("integration_ref_checkout_update_failed", format!(
                "could not fast-forward integration_ref {} in checkout {checkout}: {}; inspect with `git -C {} status --short` before retrying",
                resolved.branch, git_failure(&update), quote_shell_argument(checkout)
            )));
        }
    } else {
        let update = campaign_internal_git_output(
            repo_path,
            &["update-ref", &branch_ref, &upstream.sha, &resolved.sha],
        )?;
        if !update.status.success() {
            return Err(Refusal::new("integration_ref_update_failed", format!(
                "integration_ref {} moved while fast-forwarding: {}; inspect with `git -C {} status --short` before retrying",
                resolved.branch, git_failure(&update), quote_shell_argument(repo_path)
            )));
        }
    }
    let notice = format!(
        "Fast-forwarded integration_ref {} from {} to {} (upstream {}).",
        resolved.branch, resolved.sha, upstream.sha, upstream.reference
    );
    Ok((
        resolve_campaign_integration_branch(repo_path, reference)?,
        Some(notice),
    ))
}

fn require_campaign_checkout_idle(checkout: &str, branch: &str) -> Result<(), Refusal> {
    let markers = ACTIVE_OPERATION_MARKERS
        .iter()
        .map(|(_, marker)| *marker)
        .chain(std::iter::once("sequencer"))
        .collect::<Vec<_>>();
    let paths = campaign_git_paths(checkout, &markers)?;
    for ((operation, _), path) in ACTIVE_OPERATION_MARKERS.iter().zip(&paths) {
        if path.try_exists().map_err(|error| {
            Refusal::new(
                "git_unavailable",
                format!("cannot inspect {}: {error}", path.display()),
            )
        })? {
            let operation = if path.ends_with("rebase-apply") && path.join("applying").exists() {
                "am"
            } else {
                operation
            };
            let remedy = if operation == "bisect" {
                "bisect reset".to_string()
            } else {
                format!("{operation} --abort")
            };
            return Err(Refusal::new("integration_ref_operation_in_progress", format!(
                "integration_ref {branch} cannot fast-forward: checkout {checkout} has an in-progress {operation}; finish it, or deliberately abort with `git -C {} {remedy}`, then retry; no branch or checkout was changed",
                quote_shell_argument(checkout)
            )));
        }
    }
    if paths.last().unwrap().try_exists().map_err(|error| {
        Refusal::new(
            "git_unavailable",
            format!("cannot inspect sequencer in {checkout}: {error}"),
        )
    })? {
        return Err(Refusal::new("integration_ref_operation_in_progress", format!(
            "integration_ref {branch} cannot fast-forward: checkout {checkout} has an in-progress cherry-pick/revert sequence; finish or abort that sequence, then retry; inspect with `git -C {} status`; no branch or checkout was changed",
            quote_shell_argument(checkout)
        )));
    }
    Ok(())
}

fn campaign_git_paths(checkout: &str, markers: &[&str]) -> Result<Vec<PathBuf>, Refusal> {
    let mut args = vec!["rev-parse"];
    for marker in markers {
        args.extend(["--git-path", marker]);
    }
    let raw = campaign_internal_git_text(checkout, &args)?;
    let paths = raw
        .lines()
        .map(|line| Path::new(checkout).join(line))
        .collect::<Vec<_>>();
    if paths.len() != markers.len() {
        return Err(Refusal::new(
            "git_unavailable",
            format!(
                "cannot inspect git operation paths in {checkout}: expected {} paths, got {}",
                markers.len(),
                paths.len()
            ),
        ));
    }
    Ok(paths)
}

fn campaign_internal_git_output(
    repo_path: &str,
    args: &[&str],
) -> Result<std::process::Output, Refusal> {
    let mut command = crate::git_policy::operation_command(
        Path::new(repo_path),
        "git".as_ref(),
        args[0].as_ref(),
    )
    .map_err(|error| Refusal::new("git_unavailable", error))?;
    crate::git_policy::add_internal_args(&mut command, args.iter().map(OsStr::new));
    let lock = (args.first() == Some(&"worktree"))
        .then(|| worktree_administration_lock(Path::new(repo_path)));
    let _held = lock
        .as_ref()
        .map(|lock| lock.lock().unwrap_or_else(|poison| poison.into_inner()));
    crate::command_deadline::run_command_with_wall_clock_deadline(
        command,
        None,
        Duration::from_secs(60),
        || {},
    )
    .map_err(|error| Refusal::new("git_unavailable", error.to_string()))
}

fn campaign_internal_git_text(repo_path: &str, args: &[&str]) -> Result<String, Refusal> {
    let output = campaign_internal_git_output(repo_path, args)?;
    if !output.status.success() {
        return Err(Refusal::new(
            "git_unavailable",
            format!("git {}: {}", args.join(" "), git_failure(&output)),
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn campaign_git_commit(repo_path: &str, reference: &str, label: &str) -> Result<String, Refusal> {
    let expression = format!("{reference}^{{commit}}");
    let output = campaign_git_output(
        repo_path,
        &["rev-parse", "--verify", "--end-of-options", &expression],
    )?;
    if !output.status.success() {
        return Err(Refusal::new(
            "git_unavailable",
            format!(
                "resolve {label} {reference}: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ),
        ));
    }
    let sha = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !matches!(sha.len(), 40 | 64) || !sha.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(Refusal::new(
            "git_unavailable",
            format!("git returned a non-canonical commit OID for {label} {reference}"),
        ));
    }
    Ok(sha.to_ascii_lowercase())
}

fn campaign_git_text(repo_path: &str, args: &[&str]) -> Result<String, Refusal> {
    let output = campaign_git_output(repo_path, args)?;
    if !output.status.success() {
        return Err(Refusal::new(
            "git_unavailable",
            format!(
                "git {}: {}",
                args.join(" "),
                String::from_utf8_lossy(&output.stderr).trim()
            ),
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}
fn campaign_git_output(root: &str, args: &[&str]) -> Result<std::process::Output, Refusal> {
    let mut command = crate::git_policy::command(Path::new(root), OsStr::new("git"), false, args)
        .map_err(|error| Refusal::new("git_unavailable", error))?;
    command.env("GIT_NO_LAZY_FETCH", "1");
    crate::command_deadline::run_command_with_wall_clock_deadline(
        command,
        None,
        Duration::from_secs(5),
        || {},
    )
    .map_err(|error| Refusal::new("git_unavailable", error.to_string()))
}

pub fn require_campaign_merge(
    repo_path: &str,
    slice: &str,
    merged_ref: &str,
    branch: &str,
    tip: &str,
) -> Result<(), Refusal> {
    require_campaign_merge_at(repo_path, slice, merged_ref, merged_ref, branch, tip)
}

fn require_campaign_merge_at(
    repo_path: &str,
    slice: &str,
    requested: &str,
    merged: &str,
    branch: &str,
    tip: &str,
) -> Result<(), Refusal> {
    if !is_ancestor(repo_path, merged, tip)? {
        let merged_ref = requested;
        let remedy = if !merged_ref.is_empty()
            && merged_ref.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            format!("Settle with the integration branch `{branch}` once it contains {merged_ref}, or move the campaign with work(action=\"integrate\", id=\"<campaign>\", integration_ref=\"<a branch that contains it>\").")
        } else {
            format!("Merge {merged_ref} into {branch}, or set the campaign's integration ref to {merged_ref} with work(action=\"integrate\", id=\"<campaign>\", integration_ref=\"{merged_ref}\") (integration_ref must name a branch).")
        };
        return Err(Refusal::new("campaign_integration_mismatch", format!("slice {slice} is merged to {merged_ref} while the campaign integrates on {branch}. {remedy}")));
    }
    Ok(())
}

/// Upper bound on the earlier integration-branch commits checked for a
/// campaign slice's landing point. Each check runs a few git processes, and
/// settlement must stay bounded even when a delivery's base is far behind.
const CAMPAIGN_LANDING_SEARCH_LIMIT: usize = 64;

/// Where a campaign slice's delivery is contained on its integration branch.
#[derive(Debug, PartialEq, Eq)]
pub enum CampaignLanding {
    /// The caller's merged ref contains the delivery.
    AtMergedRef,
    /// The merged ref is the branch tip, whose files later commits have edited
    /// again, and this earlier first-parent commit (a full SHA) is where the
    /// delivery's content is present as delivered.
    Earlier(String),
    /// The delivery is contained nowhere that was searched. The text names
    /// the commit that came closest and the delivery files that differ there.
    NotFound(String),
}

/// Is the delivery's content present at `commit` as delivered: by ancestry,
/// by identical blobs on every delivery path, or by a virtual merge that
/// leaves `commit`'s tree unchanged? Patch equivalence is deliberately not
/// asked here: once a patch-identical copy is in history it matches every
/// later commit too, so it cannot tell where the delivery landed. Also
/// returns the delivery files that still differ at `commit`.
fn delivery_content_at(
    repo_path: &str,
    delivery_tip: &str,
    commit: &str,
    recorded_base: Option<&str>,
) -> Result<(bool, Vec<String>), Refusal> {
    if is_ancestor(repo_path, delivery_tip, commit)? {
        return Ok((true, Vec::new()));
    }
    let base = recorded_delivery_base(repo_path, delivery_tip, recorded_base)?;
    let blob_remaining = match base.as_deref() {
        Some(base) => {
            let remaining = delivery_blob_remaining(repo_path, base, delivery_tip, commit)?;
            if remaining.is_empty() {
                return Ok((true, Vec::new()));
            }
            remaining
        }
        None => Vec::new(),
    };
    match delivery_tree_remaining(repo_path, delivery_tip, commit, recorded_base) {
        Ok(result) => Ok(result),
        // No merge tree (or no base for unrelated histories): fall back to the
        // delivery-path blob comparison, which never claims containment here.
        Err(error)
            if matches!(
                error.code,
                "containment_tree_unavailable" | "delivery_base_unknown"
            ) =>
        {
            Ok((false, blob_remaining))
        }
        Err(error) => Err(error),
    }
}

/// Find where a campaign slice's delivery is contained on the campaign's
/// integration branch. The caller has already checked that `merged_ref` is
/// the branch tip or one of its ancestors.
///
/// A slice stays integrated after later commits on the branch edit the same
/// lines again, so the check is made where the delivery landed, not only at
/// the tip. In order:
/// 1. the delivery's content is present at `merged_ref` itself;
/// 2. when `merged_ref` is the branch tip, the most recent first-parent
///    commit since the delivery's base that touches the delivery's files and
///    has its content is the landing point;
/// 3. `merged_ref` contains the delivery by the squash and rewrite
///    equivalence that ordinary verification also accepts.
///
/// With `partial_paths`, each candidate instead uses partial verification:
/// `left_out` and `merged_with_changes` must account for exactly the delivery
/// paths still differing there. All other delivery paths must be contained.
#[cfg(test)]
fn locate_campaign_landing(
    repo_path: &str,
    delivery_tip: &str,
    delivery_base: &str,
    merged_ref: &str,
    branch: &str,
    branch_tip: &str,
    partial_paths: Option<PartialIntegrationPaths<'_>>,
) -> Result<CampaignLanding, Refusal> {
    let input = CampaignSettlementInput {
        repo_path,
        slice: "slice",
        delivery_tip,
        delivery_base,
        merged_ref,
        branch,
        partial_paths,
        check_requested_ancestry: false,
    };
    let (tip, merged) = resolve_campaign_landing_refs(&input)?;
    find_campaign_landing(&input, &tip, &merged, branch_tip)
}

fn find_campaign_landing(
    input: &CampaignSettlementInput<'_>,
    tip: &str,
    resolved: &MergedRefRead,
    branch_tip: &str,
) -> Result<CampaignLanding, Refusal> {
    let repo_path = input.repo_path;
    let branch = input.branch;
    let partial_paths = input.partial_paths;
    let base = Some(input.delivery_base.trim()).filter(|base| !base.is_empty());
    let merged = resolved.commit.as_str();
    // Reuse final verification at each landing candidate: only paths listed in
    // left_out or merged_with_changes may remain uncontained.
    let content_at = |commit: &str| match partial_paths {
        Some(paths) => match verify_partial_containment(repo_path, &tip, commit, base, paths) {
            Ok(()) => Ok((true, Vec::new())),
            Err(error) if error.code.starts_with("partial_") => {
                let remaining = delivery_tree_remaining(repo_path, &tip, commit, base)?.1;
                let (_, delivery) = settlement_delivery_path_set(
                    repo_path,
                    &tip,
                    commit,
                    base,
                    paths.declared_delivery_paths,
                )?;
                let remaining = remaining
                    .into_iter()
                    .filter(|path| delivery.delivery.contains(path))
                    .collect();
                Ok((false, remaining))
            }
            Err(error) => Err(error),
        },
        None => delivery_content_at(repo_path, &tip, commit, base),
    };
    let (contained, remaining) = content_at(merged)?;
    if contained {
        return Ok(CampaignLanding::AtMergedRef);
    }
    let mut closest = (merged.to_owned(), remaining);
    let mut searched = 0;
    let mut cut_off = false;
    let walk_from = if merged == branch_tip {
        match recorded_delivery_base(repo_path, &tip, base)? {
            Some(base) => Some(base),
            None => common_ancestor(repo_path, &tip, branch_tip)?,
        }
    } else {
        None
    };
    if let Some(walk_from) = walk_from.as_deref() {
        let branch_paths = changed_paths(repo_path, walk_from, &tip)?;
        let path_sets = settlement_delivery_paths(
            partial_paths.and_then(|paths| paths.declared_delivery_paths),
            &branch_paths,
        );
        let delivery_paths = path_sets.delivery;
        if !delivery_paths.is_empty() {
            // Search only commits that touch the delivery paths identified above.
            let excluded = format!("^{walk_from}");
            let limit = format!("--max-count={}", CAMPAIGN_LANDING_SEARCH_LIMIT + 1);
            let delivery_paths: Vec<_> = delivery_paths.into_iter().collect();
            let batches = git_argument_batches(&delivery_paths);
            let mut listing = String::new();
            let mut candidates = BTreeSet::new();
            for batch in &batches {
                let mut args = vec![
                    "--literal-pathspecs",
                    "rev-list",
                    "--first-parent",
                    limit.as_str(),
                    branch_tip,
                    excluded.as_str(),
                    "--",
                ];
                args.extend(batch.iter().map(String::as_str));
                let output = git_raw(repo_path, &args)?;
                if !output.status.success() {
                    return Err(Refusal::new(
                        "containment_check_failed",
                        git_failure(&output),
                    ));
                }
                listing = String::from_utf8_lossy(&output.stdout).into_owned();
                candidates.extend(listing.lines().map(str::to_string));
            }
            if batches.len() > 1 {
                // Each path batch has its own newest-first list. Restore branch
                // order before applying the shared candidate cap; commit dates
                // alone do not establish first-parent order.
                let output = git_raw(
                    repo_path,
                    &["rev-list", "--first-parent", branch_tip, &excluded],
                )?;
                if !output.status.success() {
                    return Err(Refusal::new(
                        "containment_check_failed",
                        git_failure(&output),
                    ));
                }
                listing = String::from_utf8_lossy(&output.stdout)
                    .lines()
                    .filter(|commit| candidates.contains(*commit))
                    .take(CAMPAIGN_LANDING_SEARCH_LIMIT + 1)
                    .collect::<Vec<_>>()
                    .join("\n");
            }
            let candidates: Vec<&str> = listing
                .lines()
                .map(str::trim)
                .filter(|commit| !commit.is_empty() && *commit != merged)
                .collect();
            cut_off = candidates.len() > CAMPAIGN_LANDING_SEARCH_LIMIT;
            for candidate in candidates.into_iter().take(CAMPAIGN_LANDING_SEARCH_LIMIT) {
                searched += 1;
                let (contained, remaining) = content_at(candidate)?;
                if contained {
                    return Ok(CampaignLanding::Earlier(candidate.to_string()));
                }
                // Strictly fewer differing delivery files: on a tie the newer commit stays.
                if !remaining.is_empty()
                    && (closest.1.is_empty() || remaining.len() < closest.1.len())
                {
                    closest = (candidate.to_string(), remaining);
                }
            }
        }
    }
    // A failed equivalence search is not a verdict here: settlement's own
    // verification repeats it and reports that failure itself.
    if partial_paths.is_none()
        && matches!(
            integration_evidence(repo_path, &tip, &merged, base),
            Ok(Some(_))
        )
    {
        return Ok(CampaignLanding::AtMergedRef);
    }
    let scope = if walk_from.is_some() {
        format!(
            " or at any of the {searched} earlier first-parent commit(s) on {branch} since its base that touch its files{}",
            if cut_off {
                format!(" (search stopped after {CAMPAIGN_LANDING_SEARCH_LIMIT} commits)")
            } else {
                String::new()
            }
        )
    } else {
        String::new()
    };
    let reason = format!(
        "{}. The delivery {tip} is not contained at {merged}{scope}; the closest commit is {}.",
        resolved.describe(repo_path, input.merged_ref),
        closest.0
    );
    let message =
        integration_comparison_message(repo_path, tip, merged, &closest.0, base, None, &reason)?;
    Ok(CampaignLanding::NotFound(message))
}

#[derive(Default)]
struct SettlementReceiptIndex {
    tip: String,
    // The bool marks keys found in multiple commits. Those lookups use Git's
    // first matching commit, including ordering across merged histories.
    receipts: BTreeMap<String, (String, bool)>,
}

type SettlementReceiptCache =
    std::collections::VecDeque<((PathBuf, String), SettlementReceiptIndex)>;

static SETTLEMENT_RECEIPTS: OnceLock<Mutex<SettlementReceiptCache>> = OnceLock::new();
const SETTLEMENT_RECEIPT_CACHE_BRANCHES: usize = 16;
const SETTLEMENT_RECEIPT_CACHE_BYTES: usize = 16 * 1024 * 1024;

fn receipt_for_key(
    repo_path: &str,
    integration_ref: &str,
    tip: &str,
    key: &str,
) -> Result<Option<String>, Refusal> {
    let common = git(
        repo_path,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )
    .map_err(|error| Refusal::new("receipt_lookup_failed", error))?;
    let common = std::fs::canonicalize(common)
        .map_err(|error| Refusal::new("receipt_lookup_failed", error.to_string()))?;
    let cache_key = (common, integration_ref.to_string());
    let cache = SETTLEMENT_RECEIPTS.get_or_init(Default::default);
    let mut index = {
        let mut cache = cache.lock().unwrap_or_else(|poison| poison.into_inner());
        cache
            .iter()
            .position(|(key, _)| key == &cache_key)
            .and_then(|position| cache.remove(position))
            .map(|(_, index)| index)
            .unwrap_or_default()
    };
    if index.tip != tip {
        // Reuse cached answers only when the cached tip is an ancestor of the
        // current tip. A rewrite discards both positive and negative answers.
        if !index.tip.is_empty() && !is_ancestor(repo_path, &index.tip, tip)? {
            index = SettlementReceiptIndex::default();
        }
        let range = if index.tip.is_empty() {
            tip.to_string()
        } else {
            format!("{}..{tip}", index.tip)
        };
        let output = git_raw(
            repo_path,
            &[
                "log",
                "--format=%H%x00%B%x00",
                "-F",
                "--grep=Settle-Idempotency-Key: ",
                &range,
                "--",
            ],
        )?;
        if !output.status.success() {
            return Err(Refusal::new("receipt_lookup_failed", git_failure(&output)));
        }
        // Commit messages cannot contain NUL, unlike printable or ASCII record
        // separators. Keep exact whole-line matching after the grep prefilter.
        let mut fields = output.stdout.split(|byte| *byte == 0);
        while let (Some(commit), Some(body)) = (fields.next(), fields.next()) {
            let commit = String::from_utf8_lossy(commit).trim().to_string();
            if !is_full_sha(&commit) {
                return Err(Refusal::new(
                    "receipt_lookup_failed",
                    "invalid receipt commit in git log",
                ));
            }
            for line in String::from_utf8_lossy(body).lines() {
                if let Some(key) = line.trim_end().strip_prefix("Settle-Idempotency-Key: ") {
                    index
                        .receipts
                        .entry(key.to_string())
                        .and_modify(|receipt| receipt.1 = true)
                        .or_insert_with(|| (commit.clone(), false));
                }
            }
        }
        index.tip = tip.to_string();
    }
    let receipt = match index.receipts.get(key) {
        Some((_, true)) => receipt_for_duplicate_key(repo_path, tip, key)?,
        Some((commit, false)) => Some(commit.clone()),
        None => None,
    };
    let bytes = |index: &SettlementReceiptIndex| {
        index.tip.len()
            + index
                .receipts
                .iter()
                .map(|(key, (commit, _))| key.len() + commit.len())
                .sum::<usize>()
    };
    let index_bytes = bytes(&index);
    if index_bytes <= SETTLEMENT_RECEIPT_CACHE_BYTES {
        let mut cache = cache.lock().unwrap_or_else(|poison| poison.into_inner());
        cache.retain(|(key, _)| key != &cache_key);
        while cache.len() >= SETTLEMENT_RECEIPT_CACHE_BRANCHES
            || cache.iter().map(|(_, index)| bytes(index)).sum::<usize>() + index_bytes
                > SETTLEMENT_RECEIPT_CACHE_BYTES
        {
            cache.pop_front();
        }
        cache.push_back((cache_key, index));
    }
    Ok(receipt)
}

fn receipt_for_duplicate_key(
    repo_path: &str,
    tip: &str,
    key: &str,
) -> Result<Option<String>, Refusal> {
    let trailer = format!("Settle-Idempotency-Key: {key}");
    // Keys are literal trailer data: punctuation such as `.` must not act as
    // a regular expression and match another settlement's key.
    let output = git_raw(
        repo_path,
        &[
            "log",
            "--format=%H%x00%B%x00",
            "-F",
            "--grep",
            &trailer,
            tip,
            "--",
        ],
    )?;
    if !output.status.success() {
        return Err(Refusal::new("receipt_lookup_failed", git_failure(&output)));
    }
    // `-F` still matches a SUBSTRING, so `settle-A` would also select a receipt
    // written by `settle-AB`. The prefilter only narrows the history; the
    // trailer line has to be exactly ours.
    let mut fields = output.stdout.split(|byte| *byte == 0);
    while let (Some(commit), Some(body)) = (fields.next(), fields.next()) {
        let commit = String::from_utf8_lossy(commit);
        let commit = commit.trim();
        let body = String::from_utf8_lossy(body);
        if body.lines().any(|line| line.trim_end() == trailer) {
            return Ok(Some(commit.to_string()));
        }
    }
    Ok(None)
}

/// Does the integration head we actually have carry what this caller is asking us
/// to certify? A settlement receipt is dated by whoever wrote it and carries no
/// record of the refs it settled, so a replay has to re-establish its own claim:
/// the merged ref is integrated, and any superseded branch's ancestry is present.
/// A legitimate retry after the head advanced passes both; a different caller
/// borrowing the receipt does not.
fn replay_records_requested_refs(
    repo_path: &str,
    merged: &str,
    superseded_branch: Option<&str>,
    head: &str,
) -> Result<bool, Refusal> {
    if !is_ancestor(repo_path, merged, head)? {
        return Ok(false);
    }
    let Some(superseded) = superseded_branch else {
        return Ok(true);
    };
    let superseded_commit = resolve_commit_ref(repo_path, superseded, "superseded branch")?;
    is_ancestor(repo_path, &superseded_commit, head)
}

/// Branch namespaces that belong to workers rather than to anyone who integrated
/// their output. A delivery is always on its own task branch, and a pooled
/// worktree slot branch can carry it too, so neither proves a merge.
const WORKER_BRANCH_PREFIXES: &[&str] = &["alfonso/task/", "alfonso/pool/"];

/// Is `commit` reachable from some branch outside the worker namespaces? Local
/// branches count, and so do remote-tracking branches: a slice merged to a
/// pushed feature branch the local copy has not caught up with is settled by
/// its full SHA. Refs such as `refs/alfonso/accepted/*`, which keep an unmerged
/// delivery alive, are deliberately not evidence of integration.
fn on_non_worker_branch(repo_path: &str, commit: &str) -> Result<bool, Refusal> {
    let output = git_raw(
        repo_path,
        &[
            "for-each-ref",
            "--contains",
            commit,
            "--format=%(refname)",
            "refs/heads/",
            "refs/remotes/",
        ],
    )?;
    if !output.status.success() {
        return Err(Refusal::new(
            "ancestry_check_failed",
            format!(
                "git could not list the branches containing `{commit}`: {}",
                git_failure(&output)
            ),
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::trim)
        .filter_map(|name| {
            name.strip_prefix("refs/heads/").or_else(|| {
                // refs/remotes/<remote>/<branch>: drop the remote name.
                name.strip_prefix("refs/remotes/")
                    .and_then(|rest| rest.split_once('/'))
                    .map(|(_, branch)| branch)
            })
        })
        .any(|branch| {
            branch != "HEAD"
                && !WORKER_BRANCH_PREFIXES
                    .iter()
                    .any(|prefix| branch.starts_with(prefix))
        }))
}

/// Appended to every integration refusal: the way out for a delivery that is
/// correct but was never meant to be merged.
const NOT_MERGED_HINT: &str = "To accept a delivery that was not merged at all, use unintegrated=true with notes only (unintegrated: true with notes only).";

/// Accept the delivery tip itself without claiming it is integrated anywhere.
/// The merged ref, when the caller named one, must be that tip: this policy
/// records what was delivered, never a branch the delivery might be on.
fn accept_unintegrated(input: &VerifyAndApplyGitEffectInput<'_>) -> Result<Verified, Refusal> {
    if input.superseded_branch.is_some() {
        return Err(Refusal::new(
            "superseded_branch_not_applicable",
            "unintegrated=true records the delivery itself; a superseded branch is not applicable",
        ));
    }
    let tip = input.delivery_tip.ok_or_else(|| {
        Refusal::new(
            "delivery_tip_unknown",
            "unintegrated=true needs the delivery tip commit, and none is known for this execution",
        )
    })?;
    let tip_sha = resolve_commit_ref(input.repo_path, tip, "delivery tip")?;
    // An optional ref identifies the accepted delivery; it does not assert
    // integration, so do not probe branch ancestry or local/origin divergence.
    let merged = if input.merged_ref.trim().is_empty() {
        tip_sha.clone()
    } else {
        resolve_commit_ref(input.repo_path, input.merged_ref, "accepted delivery ref")?
    };
    if merged != tip_sha {
        return Err(Refusal::new(
            "accepted_ref_mismatch",
            format!(
                "unintegrated=true records the delivery tip {tip_sha}, but merged_ref `{}` resolves to {merged}. Omit merged_ref and supply notes.",
                input.merged_ref.trim()
            ),
        ));
    }
    Ok(Verified {
        resolved_merged_ref: tip_sha,
        provenance_ref: None,
        ancestry_merge_performed: false,
        git_receipt: None,
        phase: "accepted_unintegrated",
        absent_manifest_noise: Vec::new(),
        integration_note: None,
        derived_merged_with_changes: DerivedMergedChanges::None,
    })
}

fn changed_paths(repo_path: &str, base: &str, tip: &str) -> Result<Vec<String>, Refusal> {
    changed_paths_with(base, tip, |args| git_raw(repo_path, args))
}

fn changed_paths_with(
    base: &str,
    tip: &str,
    run: impl FnOnce(&[&str]) -> Result<std::process::Output, Refusal>,
) -> Result<Vec<String>, Refusal> {
    let paths = String::from_utf8(changed_paths_output(base, tip, run)?)
        .map_err(|error| Refusal::new("containment_check_failed", error.to_string()))?;
    Ok(paths
        .split('\0')
        .filter(|path| !path.is_empty())
        .map(str::to_string)
        .collect())
}

fn changed_path_bytes(repo_path: &str, base: &str, tip: &str) -> Result<Vec<Vec<u8>>, Refusal> {
    Ok(
        changed_paths_output(base, tip, |args| git_raw(repo_path, args))?
            .split(|byte| *byte == 0)
            .filter(|path| !path.is_empty())
            .map(<[u8]>::to_vec)
            .collect(),
    )
}

fn changed_paths_output(
    base: &str,
    tip: &str,
    run: impl FnOnce(&[&str]) -> Result<std::process::Output, Refusal>,
) -> Result<Vec<u8>, Refusal> {
    // NUL-delimited raw output preserves paths with whitespace or Git quoting characters.
    let output = run(&[
        "diff",
        "--name-only",
        "--no-renames",
        "--no-ext-diff",
        "--no-textconv",
        "-z",
        base,
        tip,
        "--",
    ])?;
    if !output.status.success() {
        return Err(Refusal::new(
            "containment_check_failed",
            git_failure(&output),
        ));
    }
    Ok(output.stdout)
}

// Bound both argument count and bytes: long repository paths can reach ARG_MAX
// before a fixed path count does, even when blob IDs are always short.
fn git_argument_batches(values: &[String]) -> Vec<&[String]> {
    git_argument_batches_with_lengths(values, values.iter().map(String::len))
}

fn git_argument_batches_with_lengths<T>(
    values: &[T],
    lengths: impl Iterator<Item = usize>,
) -> Vec<&[T]> {
    let mut batches = Vec::new();
    let mut start = 0;
    let mut bytes = 0;
    for (index, length) in lengths.enumerate() {
        let length = length + 1;
        if index > start && (index - start == 500 || bytes + length > 64 * 1024) {
            batches.push(&values[start..index]);
            start = index;
            bytes = 0;
        }
        bytes += length;
    }
    if start < values.len() {
        batches.push(&values[start..]);
    }
    batches
}

fn added_or_modified_paths(repo_path: &str, base: &str, tip: &str) -> Result<Vec<String>, Refusal> {
    let output = git_raw(
        repo_path,
        &[
            "diff",
            "--name-only",
            "--no-renames",
            "--diff-filter=AMT",
            "-z",
            base,
            tip,
        ],
    )?;
    if !output.status.success() {
        return Err(Refusal::new(
            "containment_check_failed",
            git_failure(&output),
        ));
    }
    let paths = String::from_utf8(output.stdout)
        .map_err(|error| Refusal::new("containment_check_failed", error.to_string()))?;
    Ok(paths
        .split('\0')
        .filter(|path| !path.is_empty())
        .map(str::to_string)
        .collect())
}

fn ignored_paths_no_index(
    repo_path: &str,
    merged: &str,
    paths: &[String],
) -> Result<Vec<String>, Refusal> {
    if paths.is_empty() {
        return Ok(Vec::new());
    }

    struct IgnoreRulesDirectory(PathBuf);
    impl Drop for IgnoreRulesDirectory {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let failed = |error: String| Refusal::new("containment_check_failed", error);
    if paths.iter().any(|path| !is_safe_relative_path(path)) {
        return Err(failed("unsafe ignore-check path in delivery".to_string()));
    }
    #[cfg(test)]
    let root = prefrontal_test_support::scratch_root();
    #[cfg(not(test))]
    let root = std::env::temp_dir();
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let directory = root.join(format!(
        "cortexkit-ignore-rules-{}-{nonce}",
        std::process::id()
    ));
    // Create exclusively before installing cleanup: a collision must never remove
    // an existing directory, whether or not that directory contains a repository.
    platform::create_ignore_rules_directory(&directory)
        .map_err(|error| failed(format!("create ignore rules directory: {error}")))?;
    let directory = IgnoreRulesDirectory(directory);

    let mut ignore_paths = BTreeSet::new();
    for path in paths {
        for parent in Path::new(path).ancestors().skip(1) {
            let rule = parent.join(".gitignore");
            let name =
                hydration_fs::fingerprint_path(&rule).map_err(|error| failed(error.to_string()))?;
            ignore_paths.insert(name);
        }
    }
    let ignore_paths: Vec<_> = ignore_paths.into_iter().collect();
    for (path, entry) in tree_entries_for_paths(repo_path, merged, &ignore_paths)? {
        // Git does not follow symlinked .gitignore files. Read regular blobs
        // without checkout filters, which could execute user-supplied programs.
        if !ignore_paths.contains(&path)
            || entry.kind != "blob"
            || !matches!(entry.mode.as_str(), "100644" | "100755")
        {
            continue;
        }
        let output = git_raw(repo_path, &["cat-file", "blob", &entry.object])?;
        if !output.status.success() {
            return Err(failed(git_failure(&output)));
        }
        let destination = directory.0.join(&path);
        std::fs::create_dir_all(destination.parent().unwrap())
            .and_then(|()| std::fs::write(&destination, output.stdout))
            .map_err(|error| failed(format!("materialize ignore rules at {path:?}: {error}")))?;
    }

    let git_dir = git(repo_path, &["rev-parse", "--absolute-git-dir"]).map_err(failed)?;
    note_git_spawn();
    let mut input = Vec::new();
    for path in paths {
        input.extend_from_slice(path.as_bytes());
        input.push(0);
    }
    // --no-index lets Git test ignore rules for files already force-added to the tip.
    // Keep output enabled so the refusal can name each ignored path.
    // Only the work tree is replaced: the original Git directory supplies
    // info/exclude, while personal excludes must not govern repository deliveries.
    let (cwd, git_dir) = if cfg!(windows) {
        (Path::new(&git_dir), ".")
    } else {
        (directory.0.as_path(), git_dir.as_str())
    };
    let mut command = core_git_command(cwd);
    command
        .arg("--git-dir")
        .arg(git_dir)
        .arg("--work-tree")
        .arg(prefrontal_process::git_path(&directory.0).as_ref())
        .args(["-c", "core.excludesFile=/dev/null"]);
    command.args(["check-ignore", "--no-index", "--stdin", "-z"]);
    let output = run_core_git(command, Some(&input), Instant::now() + CORE_GIT_TIMEOUT).map_err(
        |error| {
            Refusal::new(
                "containment_check_failed",
                format!("git check-ignore: {error}"),
            )
        },
    )?;
    match output.status.code() {
        Some(0) => {
            let ignored = String::from_utf8(output.stdout)
                .map_err(|error| Refusal::new("containment_check_failed", error.to_string()))?;
            Ok(ignored
                .split('\0')
                .filter(|path| !path.is_empty())
                .map(str::to_string)
                .collect())
        }
        Some(1) => Ok(Vec::new()),
        _ => Err(Refusal::new(
            "containment_check_failed",
            format!("git check-ignore: {}", git_failure(&output)),
        )),
    }
}

/// Separate a delivery's declared paths from other paths in its branch diff.
/// When no declaration was recorded, older deliveries keep their Git-derived set.
/// Partial settlement admits list entries from `accepted`, while it still requires the
/// declared delivery paths to be contained or explicitly listed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettlementDeliveryPaths {
    pub delivery: BTreeSet<String>,
    pub diff_only: BTreeSet<String>,
    pub accepted: BTreeSet<String>,
}

pub fn settlement_delivery_paths(
    declared_paths: Option<&[String]>,
    diff_paths: &[String],
) -> SettlementDeliveryPaths {
    let normalize = |path: &str| path.trim().trim_start_matches("./").to_string();
    let diff: BTreeSet<_> = diff_paths
        .iter()
        .map(|path| normalize(path))
        .filter(|path| !path.is_empty())
        .collect();
    let delivery = declared_paths.map_or_else(
        || diff.clone(),
        |paths| {
            paths
                .iter()
                .map(|path| normalize(path))
                .filter(|path| !path.is_empty())
                .flat_map(|path| {
                    if diff.contains(&path) {
                        return vec![path];
                    }
                    let prefix = format!("{}/", path.trim_end_matches('/'));
                    let descendants: Vec<_> = diff
                        .iter()
                        .filter(|candidate| candidate.starts_with(&prefix))
                        .cloned()
                        .collect();
                    // Git diffs name files, so directory declarations must name
                    // their changed descendants for containment and review.
                    if path.ends_with('/') || !descendants.is_empty() {
                        descendants
                    } else {
                        vec![path]
                    }
                })
                .collect()
        },
    );
    let accepted = delivery.union(&diff).cloned().collect();
    let diff_only = diff.difference(&delivery).cloned().collect();
    SettlementDeliveryPaths {
        delivery,
        diff_only,
        accepted,
    }
}

fn settlement_delivery_path_set(
    repo_path: &str,
    tip: &str,
    merged: &str,
    delivery_base: Option<&str>,
    declared_paths: Option<&[String]>,
) -> Result<(String, SettlementDeliveryPaths), Refusal> {
    let facts = DeliveryPathFacts::read(repo_path, tip, merged, delivery_base, declared_paths)?;
    Ok((facts.base, facts.paths))
}

mod git_effect;
use git_effect::GitEffectGuidance;
pub(crate) use git_effect::{prepare_restamp_git_effect, prepare_settlement_git_effect};
pub use git_effect::{
    verify_and_apply_git_effect, verify_and_apply_git_effect_with_delivery_paths,
};

fn verify_git_effect(
    input: VerifyAndApplyGitEffectInput<'_>,
    declared_delivery_paths: Option<&[String]>,
    prepare_only: bool,
    derive_partial_with_notes: Option<bool>,
    guidance: GitEffectGuidance,
) -> Result<Verified, Refusal> {
    let idempotency_key =
        prefrontal_core::work_graph::types::trailer_safe_idempotency_key(input.idempotency_key)
            .ok_or_else(|| {
                Refusal::new("missing_idempotency_key", "idempotency_key is required")
            })?;
    // Acceptance records delivery provenance, not an integration claim. Neither
    // an integration ref nor an expected integration head participates in it.
    if input.git_effect_policy == GitEffectPolicy::AcceptUnintegrated {
        return accept_unintegrated(&input);
    }
    if input.expected_integration_head.trim().is_empty() {
        return Err(Refusal::new(
            "missing_expected_integration_head",
            "expected_integration_head is required",
        ));
    }
    let (containment_tip, excluded_preservation_commits) =
        match (input.git_effect_policy, input.delivery_tip) {
            (GitEffectPolicy::VerifyOnly | GitEffectPolicy::Partial, Some(tip)) => {
                delivery_containment_tip(input.repo_path, tip)?
            }
            (_, tip) => (tip.unwrap_or_default().to_string(), Vec::new()),
        };
    let known_tip = input.delivery_tip.map(|_| containment_tip.as_str());
    // Resolve delivery_base once so every containment check uses the same
    // commit and shares the immutable base/ancestor validation.
    let freeze_base = known_tip.is_some()
        && matches!(
            input.git_effect_policy,
            GitEffectPolicy::VerifyOnly | GitEffectPolicy::Partial
        );
    let frozen_base = if freeze_base {
        match input
            .delivery_base
            .map(str::trim)
            .filter(|base| !base.is_empty())
        {
            Some(base) if is_full_sha(base) => Some(base.to_string()),
            Some(base) => optional_commit(input.repo_path, base)?,
            None => None,
        }
    } else {
        None
    };
    let input = VerifyAndApplyGitEffectInput {
        delivery_base: if freeze_base {
            frozen_base.as_deref()
        } else {
            input.delivery_base
        },
        ..input
    };
    let resolved = resolve_merged_ref(
        input.repo_path,
        input.merged_ref,
        known_tip,
        input.delivery_base,
        None,
        guidance,
    )?;
    let merged = resolved.commit.clone();
    let expected = resolve_commit_ref(
        input.repo_path,
        input.expected_integration_head,
        "expected integration head",
    )?;
    let integration_ref = match input.integration_ref {
        reference if input.git_effect_policy == GitEffectPolicy::ProvenanceMerge => {
            writable_integration_ref(input.repo_path, reference)?
        }
        Some(reference) => reference.to_string(),
        // Verification reads commits; it never updates a branch. HEAD keeps an
        // explicitly supplied optimistic fence without requiring symbolic HEAD.
        None => "HEAD".to_string(),
    };
    let current = resolve_commit_ref(input.repo_path, &integration_ref, "integration head")?;
    if current != expected {
        if input.git_effect_policy == GitEffectPolicy::ProvenanceMerge {
            if let Some(receipt) = receipt_for_key(
                input.repo_path,
                &integration_ref,
                &current,
                &idempotency_key,
            )? {
                // A receipt proves a settlement ran under this key. It does not
                // say which refs that settlement recorded, so returning Verified
                // on its existence alone certified whatever refs THIS caller
                // passed -- an unintegrated delivery included. Check the claim
                // against the head we actually have before making it.
                if replay_records_requested_refs(
                    input.repo_path,
                    &merged,
                    input.superseded_branch,
                    &current,
                )? {
                    return Ok(Verified {
                        resolved_merged_ref: merged,
                        provenance_ref: input.superseded_branch.map(str::to_string),
                        ancestry_merge_performed: true,
                        git_receipt: Some(receipt),
                        phase: "git_effect_recorded",
                        absent_manifest_noise: Vec::new(),
                        integration_note: None,
                        derived_merged_with_changes: DerivedMergedChanges::None,
                    });
                }
            }
        }
        return Err(Refusal::new(
            "integration_head_moved",
            format!("integration head moved from {expected} to {current}; re-read and retry"),
        ));
    }
    if input.git_effect_policy == GitEffectPolicy::Partial && input.delivery_tip.is_none() {
        return Err(Refusal::new(
            "partial_unavailable",
            "partial requires a known delivery tip",
        ));
    }
    // A verify-only settlement with a known delivery asks two questions: is the
    // delivery in the merged ref, and is the merged ref itself integrated? The
    // checked-out branch is not the only authority for the second, so a slice
    // merged to a feature branch settles against that branch. But a worker's
    // own branch always contains its delivery, so containment by a worker
    // branch proves nothing: the merged ref must be in the integration head or
    // on a local branch outside the worker namespaces. A campaign requires the
    // merged ref to be on its integration branch. A provenance merge records an audited branch that replaced the
    // delivery, so there the delivery is not expected in the merged ref and the
    // merged ref must instead be in the integration head it merges into.
    let delivery_tip = match input.git_effect_policy {
        GitEffectPolicy::VerifyOnly | GitEffectPolicy::Partial => known_tip,
        GitEffectPolicy::ProvenanceMerge | GitEffectPolicy::AcceptUnintegrated => None,
    };
    let mut absent_manifest_noise = Vec::new();
    let mut integration_note = None;
    let mut derived_merged_with_changes = DerivedMergedChanges::None;
    if let Some(tip) = delivery_tip {
        let tip_sha = resolve_commit_ref(input.repo_path, tip, "delivery tip")?;
        let facts = DeliveryPathFacts::read(
            input.repo_path,
            &tip_sha,
            &merged,
            input.delivery_base,
            declared_delivery_paths,
        )?;
        refuse_ignored_cortexkit_delivery_paths(
            input.repo_path,
            &tip_sha,
            &merged,
            input.merged_ref,
            &facts,
        )?;
        let evidence = if input.git_effect_policy == GitEffectPolicy::Partial {
            None
        } else {
            match verify_delivery_containment(
                input.repo_path,
                &tip_sha,
                &merged,
                input.delivery_base,
                &facts,
                derive_partial_with_notes,
                guidance,
            ) {
                Ok(DeliveryContainment::Contained(evidence)) => Some(evidence),
                Ok(DeliveryContainment::Derived(derived)) => {
                    derived_merged_with_changes = derived;
                    None
                }
                Ok(DeliveryContainment::NotContained(remaining)) => {
                    return Err(resolved.content_not_integrated(
                        &input,
                        &tip_sha,
                        declared_delivery_paths,
                        &facts,
                        &remaining,
                        guidance,
                    )?);
                }
                Err(refusal) => {
                    let refusal = resolved.describe_partial_refusal(
                        input.repo_path,
                        input.merged_ref,
                        refusal,
                    );
                    return Err(partial_mismatch_with_comparison(
                        refusal,
                        input.repo_path,
                        &tip_sha,
                        &merged,
                        input.delivery_base,
                        declared_delivery_paths,
                    )?);
                }
            }
        };
        if input.git_effect_policy == GitEffectPolicy::Partial {
            match verify_partial_containment_with_paths(
                input.repo_path,
                &tip_sha,
                &merged,
                input.delivery_base,
                &facts,
                PartialIntegrationPaths {
                    left_out: input.left_out,
                    merged_with_changes: input.merged_with_changes,
                    declared_delivery_paths,
                },
                guidance,
                derive_partial_with_notes.is_some(),
            ) {
                Ok(changes) => derived_merged_with_changes = changes,
                Err(refusal) => {
                    let refusal =
                        resolved.describe_partial_listing_refusal(&input, &tip_sha, refusal);
                    return Err(partial_mismatch_with_comparison(
                        refusal,
                        input.repo_path,
                        &tip_sha,
                        &merged,
                        input.delivery_base,
                        declared_delivery_paths,
                    )?);
                }
            }
        }
        absent_manifest_noise = evidence.unwrap_or_default();
        // A byte-identical rename can be part of a full or partial integration.
        // Content equivalence is a claim only about a fully contained delivery.
        let content_equivalence = input.git_effect_policy == GitEffectPolicy::VerifyOnly
            && derived_merged_with_changes == DerivedMergedChanges::None;
        integration_note =
            facts.integration_note(input.repo_path, &tip_sha, &merged, content_equivalence)?;
    }
    if !excluded_preservation_commits.is_empty() {
        let exclusion = format!(
            "excluded core-authored preservation commits {} from containment; checked delivery {containment_tip}",
            excluded_preservation_commits.join(", ")
        );
        integration_note = Some(match integration_note {
            Some(note) => format!("{note}; {exclusion}"),
            None => exclusion,
        });
    }
    let merged_integrated = is_ancestor(input.repo_path, &merged, &expected)?
        || (delivery_tip.is_some()
            && input.integration_ref.is_none()
            && on_non_worker_branch(input.repo_path, &merged)?);
    if !merged_integrated {
        let message = settlement_ref::not_integrated_message(
            input.repo_path,
            input.integration_ref,
            input.merged_ref,
            &merged,
            guidance,
        )?;
        let read = resolved.describe(input.repo_path, input.merged_ref);
        return Err(Refusal::new("not_integrated", format!("{read}. {message}")));
    }
    if matches!(
        input.git_effect_policy,
        GitEffectPolicy::VerifyOnly | GitEffectPolicy::Partial
    ) {
        return Ok(Verified {
            resolved_merged_ref: merged,
            provenance_ref: input.superseded_branch.map(str::to_string),
            ancestry_merge_performed: false,
            git_receipt: None,
            phase: "verified",
            absent_manifest_noise,
            integration_note,
            derived_merged_with_changes,
        });
    }
    let superseded = input.superseded_branch.ok_or_else(|| {
        Refusal::new(
            "missing_superseded_branch",
            "the selected git effect policy requires superseded_branch",
        )
    })?;
    let superseded_commit = resolve_commit_ref(input.repo_path, superseded, "superseded branch")?;
    if prepare_only {
        return Ok(Verified {
            resolved_merged_ref: merged,
            provenance_ref: Some(superseded.to_string()),
            ancestry_merge_performed: false,
            git_receipt: None,
            phase: "prepared",
            absent_manifest_noise,
            integration_note,
            derived_merged_with_changes,
        });
    }
    let _lock = acquire_repo_ref_lock(input.repo_path)?;
    let locked_head = resolve_commit_ref(input.repo_path, &integration_ref, "integration head")?;
    if locked_head != expected {
        if let Some(receipt) = receipt_for_key(
            input.repo_path,
            &integration_ref,
            &locked_head,
            &idempotency_key,
        )? {
            // Same rule as the pre-lock arm: the receipt dates a settlement, the
            // ancestry proves which one.
            if replay_records_requested_refs(
                input.repo_path,
                &merged,
                Some(superseded),
                &locked_head,
            )? {
                return Ok(Verified {
                    resolved_merged_ref: merged,
                    provenance_ref: Some(superseded.to_string()),
                    ancestry_merge_performed: true,
                    git_receipt: Some(receipt),
                    phase: "git_effect_recorded",
                    absent_manifest_noise: Vec::new(),
                    integration_note: None,
                    derived_merged_with_changes: DerivedMergedChanges::None,
                });
            }
        }
        return Err(Refusal::new(
            "integration_head_moved",
            format!("integration head moved from {expected} to {locked_head}; re-read and retry"),
        ));
    }
    let ancestry_already_recorded = is_ancestor(input.repo_path, &superseded_commit, &locked_head)?;
    if ancestry_already_recorded {
        if let Some(receipt) = receipt_for_key(
            input.repo_path,
            &integration_ref,
            &locked_head,
            &idempotency_key,
        )? {
            return Ok(Verified {
                resolved_merged_ref: merged,
                provenance_ref: Some(superseded.to_string()),
                ancestry_merge_performed: false,
                git_receipt: Some(receipt),
                phase: "ancestry_already_recorded",
                absent_manifest_noise: Vec::new(),
                integration_note: None,
                derived_merged_with_changes: DerivedMergedChanges::None,
            });
        }
        // An integrated branch proves ancestry, not that this settlement key
        // has a receipt. A same-second cherry-pick can even reproduce the exact
        // delivery commit. Record a tree-preserving receipt in that case too.
    }
    // The receipt records ancestry only. Reuse the frozen integration tree rather
    // than checking it out, which would run smudge filters and copy delivery files.
    let tree = resolve_tree_ref(input.repo_path, &format!("{locked_head}^{{tree}}"))?;
    let trailer = format!("Settle-Idempotency-Key: {idempotency_key}");
    let mut commit_args = vec!["commit-tree", &tree, "-p", &locked_head];
    if !ancestry_already_recorded {
        commit_args.extend(["-p", &superseded_commit]);
    }
    commit_args.extend(["-m", "Record superseded branch provenance", "-m", &trailer]);
    let commit = core_commit_git_raw(input.repo_path, &commit_args)?;
    if !commit.status.success() {
        return Err(Refusal::new("ancestry_merge_failed", git_failure(&commit)));
    }
    let receipt = String::from_utf8_lossy(&commit.stdout).trim().to_string();
    let update = git_raw(
        input.repo_path,
        &["update-ref", &integration_ref, &receipt, &expected],
    )?;
    if !update.status.success() {
        return Err(Refusal::new("integration_head_moved", git_failure(&update)));
    }
    Ok(Verified {
        resolved_merged_ref: merged,
        provenance_ref: Some(superseded.to_string()),
        ancestry_merge_performed: !ancestry_already_recorded,
        git_receipt: Some(receipt),
        phase: "git_effect_recorded",
        absent_manifest_noise: Vec::new(),
        integration_note: None,
        derived_merged_with_changes: DerivedMergedChanges::None,
    })
}

pub(crate) fn resolve_worktree_root(
    configured: &Option<String>,
    repo_root: &str,
) -> Result<PathBuf, WorktreeError> {
    crate::project_root_guard::check_project_root(
        Path::new(repo_root),
        "worktree::resolve_worktree_root",
    )
    .map_err(WorktreeError::ProjectRoot)?;
    let root = match configured.as_deref() {
        None | Some("auto") => default_worktree_root(),
        Some(r) if Path::new(r).is_absolute() => PathBuf::from(r),
        Some(r) => Path::new(repo_root).join(r),
    };
    // Store new checkouts under the same root spelling that disk reclaim sees.
    Ok(task_checkout::resolve_checkout_path(&root))
}

// ── create / recreate ────────────────────────────────────────────────────────

/// Prefer the configured remote-tracking tip only when HEAD has no local-only commits.
/// Shared worktrees can advance that ref without moving this checkout's branch.
fn resolve_default_task_base(repo_root: &str) -> Result<(String, Option<String>), WorktreeError> {
    let head = resolve_task_base_sha(repo_root, None)?;
    let Ok(branch) = git(repo_root, &["symbolic-ref", "--quiet", "HEAD"]) else {
        return Ok((head, None));
    };
    let upstream = git(
        repo_root,
        &["for-each-ref", "--format=%(upstream)", &branch],
    )
    .map_err(WorktreeError::Git)?;
    if !upstream.starts_with("refs/remotes/") {
        return Ok((head, None));
    }
    let Some(tip) =
        optional_commit(repo_root, &upstream).map_err(|error| WorktreeError::Git(error.message))?
    else {
        return Ok((head, None));
    };
    if head == tip
        || !is_ancestor(repo_root, &head, &tip)
            .map_err(|error| WorktreeError::Git(error.message))?
    {
        return Ok((head, None));
    }
    let notice = format!(
        "Base: {upstream} at {tip}, not your checkout's HEAD, because the local branch is behind what was pushed. Pass `base` to start from another commit."
    );
    Ok((tip, Some(notice)))
}

const RETRY_FILE_CAP: u64 = 5 * 1024 * 1024;
const RETRY_UNTRACKED_BUDGET: u64 = 20 * 1024 * 1024;
const RETRY_PRESERVATION_TIMEOUT: Duration = Duration::from_secs(180);

struct RetryPreservationProgress {
    command: String,
    command_started: Option<Instant>,
    files: usize,
    skipped: Vec<String>,
    reclaim_blockers: Vec<String>,
}

impl Default for RetryPreservationProgress {
    fn default() -> Self {
        Self {
            command: "preflight (no git child started)".into(),
            command_started: None,
            files: 0,
            skipped: Vec::new(),
            reclaim_blockers: Vec::new(),
        }
    }
}

/// Shared with the worktree-op owner so a busy reply describes the live child and deadline.
pub struct RetryPreservationControl {
    deadline: Instant,
    progress: Mutex<RetryPreservationProgress>,
    #[cfg(any(test, feature = "test-support"))]
    git_program: PathBuf,
}

impl RetryPreservationControl {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            deadline: Instant::now() + RETRY_PRESERVATION_TIMEOUT,
            progress: Mutex::new(RetryPreservationProgress::default()),
            #[cfg(any(test, feature = "test-support"))]
            git_program: PathBuf::from("git"),
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_git_for_test(program: PathBuf, timeout: Duration) -> Arc<Self> {
        Arc::new(Self {
            deadline: Instant::now() + timeout,
            progress: Mutex::new(RetryPreservationProgress::default()),
            git_program: program,
        })
    }

    pub fn busy_detail(&self) -> String {
        let progress = self.progress.lock().expect("retry progress poisoned");
        format!(
            "git command '{}' (elapsed {} ms); deadline in {} ms; staging {} files; large untracked: {}",
            progress.command,
            progress.command_started.map_or(0, |start| start.elapsed().as_millis()),
            self.deadline.saturating_duration_since(Instant::now()).as_millis(),
            progress.files,
            progress.skipped.join("; ")
        )
    }

    fn timeout_reason(&self) -> String {
        let progress = self.progress.lock().expect("retry progress poisoned");
        format!(
            "retry preservation timed out staging {} files; large untracked: {}; git command '{}'",
            progress.files,
            progress.skipped.join("; "),
            progress.command
        )
    }

    pub fn check_deadline(&self) -> Result<(), String> {
        if Instant::now() >= self.deadline {
            Err(self.timeout_reason())
        } else {
            Ok(())
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Carried {
    /// All preserved changes were carried onto the task branch tip.
    All,
    /// Preserved changes were held back because of conflicts with newer commits on the branch.
    HeldBack { files: Vec<String>, reason: String },
}

#[derive(Debug)]
pub struct RetryPreservation {
    pub tip: String,
    pub dispatch_base: String,
    pub skipped_report: String,
    pub skipped_paths: Vec<String>,
    pub carried: Carried,
    pub reattached_at: Option<String>,
}

/// A private object directory prevents a killed bulk-checkin from leaving temp packs in the
/// shared store. A private index prevents a timeout from leaving index entries pointing at
/// discarded objects. Only completed objects are promoted, before either ref is published.
struct RetryGit<'a> {
    control: &'a RetryPreservationControl,
    scratch: Option<PathBuf>,
    objects: Option<PathBuf>,
    index_lock: Option<PathBuf>,
}

fn retry_git_message_path(path: &Path) -> Result<std::borrow::Cow<'_, str>, &'static str> {
    path.to_str()
        .map(prefrontal_process::git_path_str)
        .ok_or("non-UTF8 retry message path")
}

#[derive(Debug)]
enum RetryIndexLockError {
    Present(PathBuf),
    Inspection(String),
}

impl std::fmt::Display for RetryIndexLockError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Present(path) => write!(f, "git index.lock present at {}", path.display()),
            Self::Inspection(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for RetryIndexLockError {}

impl Drop for RetryGit<'_> {
    fn drop(&mut self) {
        if let Some(scratch) = &self.scratch {
            let _ = std::fs::remove_dir_all(scratch);
        }
        if let Some(lock) = &self.index_lock {
            let _ = std::fs::remove_file(lock);
        }
    }
}

impl RetryGit<'_> {
    fn text_with_index(
        &self,
        cwd: &str,
        index_path: &Path,
        args: &[&str],
    ) -> Result<String, String> {
        let os_args: Vec<&OsStr> = args.iter().map(OsStr::new).collect();
        let bytes = self.run_with_index(cwd, Some(index_path), &os_args, true)?;
        Ok(String::from_utf8_lossy(&bytes).trim().to_string())
    }

    fn run(&self, cwd: &str, args: &[&OsStr], machine_output: bool) -> Result<Vec<u8>, String> {
        self.run_with_index(cwd, None, args, machine_output)
    }

    fn run_with_index(
        &self,
        cwd: &str,
        custom_index: Option<&Path>,
        args: &[&OsStr],
        machine_output: bool,
    ) -> Result<Vec<u8>, String> {
        let command = self.command(cwd, custom_index, args)?;
        #[cfg(test)]
        test_counts::listing(args);
        // Plumbing output must be complete and byte-exact (not trimmed or combined with stderr).
        // Mutation commands instead retain bounded diagnostics, including Git's stderr.
        if machine_output {
            use crate::bounded_process::BoundedOutput;
            match crate::bounded_process::run_bounded(
                command,
                self.control.deadline,
                16 * 1024 * 1024,
            ) {
                BoundedOutput::Exited {
                    success: true,
                    stdout,
                    truncated: false,
                } => Ok(stdout),
                BoundedOutput::TimedOut => Err(self.control.timeout_reason()),
                crate::bounded_process::BoundedOutput::Failed(error) => Err(format!(
                    "git {} failed: {error}",
                    self.control.busy_detail()
                )),
                crate::bounded_process::BoundedOutput::Exited {
                    success, truncated, ..
                } => Err(format!(
                    "git {} failed (success={success}, truncated={truncated})",
                    self.control.busy_detail()
                )),
            }
        } else {
            let output = self.capture(command)?;
            if output.success && !output.truncated {
                Ok(output.output)
            } else {
                Err(format!(
                    "git {}: {}",
                    self.control.busy_detail(),
                    String::from_utf8_lossy(&output.output)
                ))
            }
        }
    }

    fn command(
        &self,
        cwd: &str,
        custom_index: Option<&Path>,
        args: &[&OsStr],
    ) -> Result<Command, String> {
        self.control.check_deadline()?;
        #[cfg(windows)]
        for arg in args {
            platform::path_bytes(arg).map_err(|error| error.to_string())?;
        }
        {
            let mut progress = self
                .control
                .progress
                .lock()
                .expect("retry progress poisoned");
            progress.command = args
                .iter()
                .map(|arg| arg.to_string_lossy())
                .collect::<Vec<_>>()
                .join(" ");
            progress.command_started = Some(Instant::now());
        }
        #[cfg(any(test, feature = "test-support"))]
        let executable = self.control.git_program.as_os_str();
        #[cfg(not(any(test, feature = "test-support")))]
        let executable = OsStr::new("git");
        let mut command =
            crate::git_policy::operation_command(Path::new(cwd), executable, args[0])?;
        clear_git_identity_environment(&mut command);
        if args[0] == "commit-tree" {
            let identity = RepositoryCommitIdentity::resolve(|key| self.identity_config(cwd, key))?;
            identity.apply(&mut command);
        }
        command.args(["-c", "gc.auto=0"]);
        crate::git_policy::add_internal_args(&mut command, args.iter().copied());
        if let (Some(scratch), Some(objects)) = (&self.scratch, &self.objects) {
            command.env(
                "GIT_OBJECT_DIRECTORY",
                prefrontal_process::git_path(&scratch.join("objects")).as_os_str(),
            );
            if let Some(index) = custom_index {
                command.env(
                    "GIT_INDEX_FILE",
                    prefrontal_process::git_path(index).as_os_str(),
                );
            } else {
                command.env(
                    "GIT_INDEX_FILE",
                    prefrontal_process::git_path(&scratch.join("index")).as_os_str(),
                );
            }
            // Git's alternate-path list uses C quoting, not Rust's Debug escaping. Quoting
            // bytes also handles a repository name containing a colon or non-UTF8 bytes.
            let mut alternates = String::from("\"");
            for byte in platform::path_bytes(prefrontal_process::git_path(objects).as_os_str())
                .map_err(|error| error.to_string())?
            {
                alternates.push_str(&format!("\\{byte:03o}"));
            }
            alternates.push('"');
            let mut alternates = OsString::from(alternates);
            if let Some(existing) = std::env::var_os("GIT_ALTERNATE_OBJECT_DIRECTORIES") {
                #[cfg(windows)]
                {
                    platform::path_bytes(&existing).map_err(|error| error.to_string())?;
                    alternates.push(";");
                }
                #[cfg(unix)]
                alternates.push(":");
                alternates.push(existing);
            }
            command.env("GIT_ALTERNATE_OBJECT_DIRECTORIES", alternates);
        }
        Ok(command)
    }

    fn capture(&self, command: Command) -> Result<crate::bounded_process::CapturedOutput, String> {
        let output =
            crate::bounded_process::run_bounded_capture(command, self.control.deadline, 64 * 1024)?;
        if output.timed_out {
            return Err(self.control.timeout_reason());
        }
        Ok(output)
    }

    fn identity_config(&self, cwd: &str, key: &str) -> Result<String, String> {
        let args = RepositoryCommitIdentity::config_args(key).map(OsStr::new);
        let command = self.command(cwd, None, &args)?;
        read_identity_config(command, self.control.deadline).map_err(|error| {
            if Instant::now() >= self.control.deadline {
                self.control.timeout_reason()
            } else {
                format!("git {}: {error}", self.control.busy_detail())
            }
        })
    }

    // Exit 1 is a negative predicate, not an unavailable Git executable or corrupt repository.
    fn probe(&self, cwd: &str, args: &[&str]) -> Result<Option<String>, String> {
        let args: Vec<_> = args.iter().map(OsStr::new).collect();
        let command = self.command(cwd, None, &args)?;
        let output = self.capture(command)?;
        if !output.truncated {
            match output.exit_code {
                Some(0) => {
                    return Ok(Some(
                        String::from_utf8_lossy(&output.output).trim().to_string(),
                    ))
                }
                Some(1) => return Ok(None),
                _ => {}
            }
        }
        Err(format!(
            "git {} failed (exit {:?}, truncated={}): {}",
            self.control.busy_detail(),
            output.exit_code,
            output.truncated,
            String::from_utf8_lossy(&output.output)
        ))
    }

    fn merge_tree(&self, cwd: &str, target: &str, saved: &str) -> Result<Option<String>, String> {
        let args = ["merge-tree", "--write-tree", target, saved].map(OsStr::new);
        let output = self.capture(self.command(cwd, None, &args)?)?;
        match output.exit_code {
            // A conflict remains a conflict even when the diagnostic was truncated.
            Some(1) => Ok(None),
            Some(0) if !output.truncated => String::from_utf8_lossy(&output.output)
                .lines()
                .next()
                .map(|tree| Some(tree.to_owned()))
                .ok_or_else(|| "retry merge returned no tree".into()),
            _ => Err(format!(
                "git {}: {}",
                self.control.busy_detail(),
                String::from_utf8_lossy(&output.output)
            )),
        }
    }

    fn text(&self, cwd: &str, args: &[&str]) -> Result<String, String> {
        self.run(cwd, &args.iter().map(OsStr::new).collect::<Vec<_>>(), true)
            .map(|bytes| String::from_utf8_lossy(&bytes).trim().to_string())
    }

    fn mutate(&self, cwd: &str, args: &[&str]) -> Result<(), String> {
        self.run(cwd, &args.iter().map(OsStr::new).collect::<Vec<_>>(), false)
            .map(|_| ())
    }

    fn isolate(&mut self, cwd: &str) -> Result<(), String> {
        let (git_dir, objects) = self.retry_git_paths(cwd)?;
        self.objects = Some(objects);
        let lock = git_dir.join("index.lock");
        acquire_retry_index_lock(&lock, Path::new(cwd)).map_err(|error| error.to_string())?;
        self.index_lock = Some(lock);
        static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let scratch = git_dir.join(format!(
            "retry-preservation-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir(&scratch).map_err(|error| error.to_string())?;
        self.scratch = Some(scratch.clone());
        std::fs::create_dir(scratch.join("objects")).map_err(|error| error.to_string())?;
        if git_dir.join("index").exists() {
            let modified = std::fs::metadata(git_dir.join("index"))
                .and_then(|metadata| metadata.modified())
                .map_err(|error| error.to_string())?;
            crate::tracked_io::copy(
                prefrontal_core::write_ledger::Domain::PreservationGit,
                "",
                git_dir.join("index"),
                scratch.join("index"),
            )
            .map_err(|error| error.to_string())?;
            // Git uses the index timestamp to detect same-size edits with matching cached
            // stat data. A newer copy timestamp can make those racy entries look clean.
            platform::restore_index_mtime(&scratch.join("index"), modified)
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    fn check_worker_index_lock(&self, cwd: &str) -> Result<(), RetryIndexLockError> {
        let (git_dir, _) = self
            .retry_git_paths(cwd)
            .map_err(RetryIndexLockError::Inspection)?;
        clear_stale_retry_index_lock(
            &git_dir.join("index.lock"),
            Path::new(cwd),
            crate::host_boot::boot_at(),
        )
    }

    fn retry_git_paths(&self, cwd: &str) -> Result<(PathBuf, PathBuf), String> {
        if let Some(worker) = crate::git_policy::worker::current(Path::new(cwd)) {
            return Ok((worker.admin().to_owned(), worker.common().join("objects")));
        }
        Ok((
            PathBuf::from(self.text(cwd, &["rev-parse", "--path-format=absolute", "--git-dir"])?),
            PathBuf::from(self.text(
                cwd,
                &[
                    "rev-parse",
                    "--path-format=absolute",
                    "--git-path",
                    "objects",
                ],
            )?),
        ))
    }

    fn promote_objects(&self) -> Result<(), String> {
        let source = self
            .scratch
            .as_ref()
            .expect("isolated retry")
            .join("objects");
        let target = self.objects.as_ref().expect("isolated retry objects");
        for directory in std::fs::read_dir(source).map_err(|error| error.to_string())? {
            self.control.check_deadline()?;
            let directory = directory.map_err(|error| error.to_string())?;
            let name = directory.file_name();
            let text = name.to_string_lossy();
            if text != "pack"
                && !(text.len() == 2 && text.bytes().all(|byte| byte.is_ascii_hexdigit()))
            {
                continue;
            }
            let destination = target.join(name);
            std::fs::create_dir_all(&destination).map_err(|error| error.to_string())?;
            for object in std::fs::read_dir(directory.path()).map_err(|error| error.to_string())? {
                self.control.check_deadline()?;
                let object = object.map_err(|error| error.to_string())?;
                if object.file_name().to_string_lossy().starts_with("tmp_") {
                    continue;
                }
                match std::fs::hard_link(object.path(), destination.join(object.file_name())) {
                    Ok(()) => {
                        crate::tracked_io::credit(
                            prefrontal_core::write_ledger::Domain::PreservationGit,
                            "",
                            object.metadata().map(|m| m.len()).unwrap_or(0),
                            0,
                        );
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(format!("promote retry object: {error}")),
                }
            }
        }
        Ok(())
    }

    fn install_index(&mut self) -> Result<(), String> {
        let lock = self.index_lock.as_ref().expect("retry index lock");
        crate::tracked_io::copy(
            prefrontal_core::write_ledger::Domain::PreservationGit,
            "",
            self.scratch.as_ref().expect("isolated retry").join("index"),
            lock,
        )
        .map_err(|error| error.to_string())?;
        std::fs::rename(lock, lock.with_file_name("index")).map_err(|error| error.to_string())?;
        self.index_lock = None;
        Ok(())
    }
}

fn acquire_retry_index_lock(path: &Path, worktree: &Path) -> Result<(), RetryIndexLockError> {
    use std::io::Write;
    for _ in 0..3 {
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
        {
            Ok(mut file) => {
                let owner = serde_json::json!({
                    "pid": std::process::id(),
                    "start": this_process_start_time(),
                    "createdAt": std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as u64,
                });
                if let Err(error) = writeln!(file, "{owner}").and_then(|_| file.sync_all()) {
                    let _ = std::fs::remove_file(path);
                    return Err(RetryIndexLockError::Inspection(format!(
                        "record retry preservation lock owner: {error}"
                    )));
                }
                return Ok(());
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                clear_stale_retry_index_lock(path, worktree, crate::host_boot::boot_at())?;
            }
            Err(error) => {
                return Err(RetryIndexLockError::Inspection(format!(
                    "lock retry preservation index: {error}"
                )))
            }
        }
    }
    Err(RetryIndexLockError::Inspection(
        "lock retry preservation index: concurrent recovery; retry".into(),
    ))
}

fn retry_index_lock_is_stale(
    modified: std::time::SystemTime,
    now: std::time::SystemTime,
    boot_at: Option<i64>,
    worktree: &Path,
    owner: &serde_json::Value,
) -> bool {
    if let Some(pid) = owner["pid"].as_i64().filter(|pid| *pid > 0) {
        return probe_pid_liveness(pid) == Some(false)
            || owner["start"]
                .as_str()
                .zip(teardown_owner_start_time(pid).as_deref())
                .is_some_and(|(recorded, current)| recorded != current);
    }

    let modified_ms = modified
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .map(|age| age.as_millis().min(i64::MAX as u128) as i64);
    let predates_boot = modified_ms
        .zip(boot_at)
        .is_some_and(|(modified_ms, boot_at)| modified_ms < boot_at);
    let aged_out = now
        .duration_since(modified)
        .is_ok_and(|age| age > Duration::from_secs(10 * 60))
        && matches!(
            crate::worktree_runtime::activity::live_process_in_worktree(worktree),
            Ok(None)
        );
    predates_boot || aged_out
}

/// Replay the cumulative preserved diff without touching either checkout. Conflicts retain the
/// original tip so the next worker can resolve them, rather than losing the previous attempt.
pub fn carry_retry_to_base(
    repo: &str,
    old_base: &str,
    tip: &str,
    new_base: &str,
    control: &RetryPreservationControl,
) -> Result<RetryPreservation, String> {
    let runner = RetryGit {
        control,
        scratch: None,
        objects: None,
        index_lock: None,
    };
    if runner
        .probe(repo, &["merge-base", "--is-ancestor", new_base, tip])?
        .is_some()
    {
        return Ok(RetryPreservation {
            tip: tip.into(),
            dispatch_base: new_base.into(),
            skipped_report: String::new(),
            skipped_paths: Vec::new(),
            carried: Carried::All,
            reattached_at: None,
        });
    }
    if runner
        .probe(repo, &["merge-base", "--is-ancestor", old_base, tip])?
        .is_none()
    {
        return Err(format!("preserved tip {tip} does not descend from original dispatch base {old_base}; previous attempt retained"));
    }
    let old_tree = runner.text(repo, &["rev-parse", &format!("{tip}^{{tree}}")])?;
    let new_tree = runner.text(repo, &["rev-parse", &format!("{new_base}^{{tree}}")])?;
    let coauthors =
        worker_commit_coauthors_with_git(repo, Some(old_base), tip, |args| runner.text(repo, args));
    // Give both trees the original dispatch base as their common ancestor, so only the
    // worker's diff is applied even when the campaign's history has moved independently.
    let saved = runner.text(
        repo,
        &[
            "commit-tree",
            &old_tree,
            "-p",
            old_base,
            "-m",
            &with_worker_coauthors("Preserved retry diff\n".into(), &coauthors),
        ],
    )?;
    let target = runner.text(
        repo,
        &[
            "commit-tree",
            &new_tree,
            "-p",
            old_base,
            "-m",
            &with_worker_coauthors("Retry target base\n".into(), &coauthors),
        ],
    )?;
    let Some(merged) = runner.merge_tree(repo, &target, &saved)? else {
        return Ok(RetryPreservation {
            tip: tip.into(),
            dispatch_base: old_base.into(),
            skipped_report: format!("Preserved diff conflicts with moved base {new_base}; keeping old dispatch base {old_base} and preserved tip {tip}. Resolve before integrating."),
            skipped_paths: Vec::new(),
            reattached_at: None,
            carried: Carried::HeldBack {
                files: Vec::new(),
                reason: format!("preserved diff conflicts with moved base {new_base}"),
            },
        });
    };
    if !is_full_sha(&merged) {
        return Err("retry merge returned an invalid tree; previous attempt retained".into());
    }
    let tip = runner.text(
        repo,
        &[
            "commit-tree",
            &merged,
            "-p",
            new_base,
            "-m",
            &with_worker_coauthors(
                "Carry preserved retry work onto moved base\n".into(),
                &coauthors,
            ),
        ],
    )?;
    Ok(RetryPreservation {
        tip,
        dispatch_base: new_base.into(),
        skipped_report: format!(
            "Preserved diff from original dispatch base {old_base} carried onto moved base {new_base}."
        ),
        skipped_paths: Vec::new(),
        carried: Carried::All,
        reattached_at: None,
    })
}

fn retry_untracked_skip(
    path: &Path,
    size: u64,
    budget: u64,
) -> Result<Option<&'static str>, String> {
    let name = path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .to_ascii_lowercase();
    if [
        ".db", ".sqlite", ".sqlite3", ".db3", ".wal", "-wal", "-shm", "-journal",
    ]
    .iter()
    .any(|extension| name.ends_with(extension))
    {
        return Ok(Some("SQLite/database extension"));
    }
    if size > RETRY_FILE_CAP {
        return Ok(Some("over 5 MiB file cap"));
    }
    if size > budget {
        return Ok(Some("over 20 MiB untracked budget"));
    }
    let metadata = std::fs::symlink_metadata(path).map_err(|error| error.to_string())?;
    // Never open a FIFO/device or follow a link to a live store. Git stores symlinks themselves.
    if metadata.file_type().is_symlink() {
        return Ok(None);
    }
    if !metadata.is_file() {
        return Ok(Some("not a regular file"));
    }
    let mut magic = [0u8; 16];
    let count = std::fs::File::open(path)
        .and_then(|mut file| file.read(&mut magic))
        .map_err(|error| error.to_string())?;
    if count >= 16 && &magic == b"SQLite format 3\0"
        || count >= 4
            && matches!(
                &magic[..4],
                [0x37, 0x7f, 0x06, 0x82] | [0x37, 0x7f, 0x06, 0x83]
            )
    {
        return Ok(Some("SQLite/database WAL magic"));
    }
    Ok(None)
}

/// The same candidate set and limits protect retry snapshots and later inactivity reclaim.
/// Reclaim must retain a checkout containing these skipped files, not rehash or delete them.
fn select_retry_untracked(runner: &RetryGit<'_>, cwd: &str) -> Result<Vec<PathBuf>, String> {
    select_preservation_untracked(runner, cwd, true, ReclaimPreservation::Retain)
        .map(|paths| paths.ordinary)
}

#[derive(Default)]
struct PreservationPaths {
    ordinary: Vec<PathBuf>,
    archived: Vec<PathBuf>,
}

fn select_preservation_untracked(
    runner: &RetryGit<'_>,
    cwd: &str,
    persist_manifest: bool,
    mode: ReclaimPreservation,
) -> Result<PreservationPaths, String> {
    let mut inputs = PreservationInputs::read(cwd);
    select_preservation_untracked_with(runner, cwd, persist_manifest, mode, &mut inputs, None)
        .map(|(paths, _)| paths)
}

fn select_preservation_untracked_with(
    runner: &RetryGit<'_>,
    cwd: &str,
    persist_manifest: bool,
    mode: ReclaimPreservation,
    inputs: &mut PreservationInputs,
    preflight_listing: Option<IgnoredDirectoryListing>,
) -> Result<(PreservationPaths, Vec<PathBuf>), String> {
    let manifest = &mut inputs.manifest;
    let configured_build = inputs.configured_build.as_deref();
    let mut args = vec![
        OsString::from("ls-files"),
        "--others".into(),
        "--exclude-standard".into(),
        "-z".into(),
    ];
    for pattern in disposable_exclude_patterns(configured_build) {
        args.push(format!("--exclude={pattern}").into());
    }
    let paths = runner.run(
        cwd,
        &args.iter().map(OsString::as_os_str).collect::<Vec<_>>(),
        true,
    )?;
    let mut candidates: Vec<(PathBuf, bool)> = paths
        .split(|byte| *byte == 0)
        .filter(|path| !path.is_empty())
        .map(|path| Ok((PathBuf::from(platform::git_path(path)?), false)))
        .collect::<std::io::Result<_>>()
        .map_err(|error| error.to_string())?;
    let share_ignored_listing = preflight_listing.is_some();
    let listing = match preflight_listing {
        Some(listing) => listing,
        None => list_preservation_ignored_directories(runner, cwd)?,
    };
    let ignored =
        expand_preservation_ignored_leaves(runner, cwd, configured_build, &listing.bytes)?;
    {
        for unreadable in &ignored.unreadable {
            record_unreadable_ignored_skip(runner, cwd, unreadable);
        }
        for path in &ignored.leaves {
            runner.control.check_deadline()?;
            if disposable_preservation_path(path, configured_build) {
                record_preservation_skip(
                    runner,
                    path,
                    0,
                    "excluded cache directory (not enumerated)",
                    false,
                );
                continue;
            }
            let native = path.to_string_lossy();
            let name = git_relative_key(&native);
            let hidden = manifest
                .as_ref()
                .is_some_and(|manifest| manifest.fallback_hidden_files.contains(name.as_ref()));
            let authored = manifest
                .as_ref()
                .is_some_and(|manifest| manifest.roots.contains(PARTIALLY_TRACKED_HYDRATE_DIR))
                && is_meaningful_prefrontal_path(&name);
            if !hidden
                && !authored
                && preservation_directory_exclusion(
                    Path::new(cwd),
                    path,
                    manifest.as_ref(),
                    configured_build,
                )
                .is_none()
            {
                continue;
            }
            candidates.push((path.clone(), true));
        }
    }
    // An ignored authored leaf below a pruned directory can still block removal. Ask Git
    // about the inventory's exact paths; the inventory can outlive a change to the ignore rules.
    if let Some(manifest) = manifest.as_ref() {
        let inventory: Vec<_> = manifest.fallback_hidden_files.iter().collect();
        for batch in inventory.chunks(64) {
            let mut args = [
                "ls-files",
                "--others",
                "--ignored",
                "--exclude-standard",
                "-z",
                "--",
            ]
            .map(OsStr::new)
            .to_vec();
            args.extend(batch.iter().map(|path| OsStr::new(path.as_str())));
            let ignored = runner.run(cwd, &args, true)?;
            candidates.extend(ignored.split(|byte| *byte == 0).filter_map(|raw| {
                batch
                    .binary_search_by(|path| path.as_bytes().cmp(raw))
                    .ok()
                    .map(|index| (PathBuf::from(batch[index]), true))
            }));
        }
    }
    let mut unique = BTreeMap::new();
    for (path, ignored) in candidates {
        // The nonignored `ls-files` results came first and are authoritative for staging.
        unique.entry(path).or_insert(ignored);
    }
    let candidates: Vec<_> = unique.into_iter().collect();
    let mut budget = RETRY_UNTRACKED_BUDGET;
    let mut accepted = PreservationPaths::default();
    let mut comparison = HydrationComparison::default();
    // Retry can stage against a private index; its cache discovery must still use the live index.
    let purge_directories = if share_ignored_listing {
        terminal_cache_scan_with(cwd, None, |_| {
            if listing.elapsed >= BUILD_OUTPUT_DISCOVERY_TIMEOUT {
                return Err("git ls-files timed out".into());
            }
            Ok(parse_wholly_ignored_directories(&listing.bytes))
        })
        .unwrap_or_default()
    } else {
        terminal_cache_directories_at(cwd)
    };
    let dependency_directories = whole_reclaim_dependency_directories(cwd, &candidates);
    for (path, ignored) in candidates {
        runner.control.check_deadline()?;
        // Launch context is not worker output, even when it is large or has
        // database magic. Subtract it before either preservation budget runs.
        let relative = path.to_str().map(git_relative_key);
        let unchanged = if let Some(relative) = relative.as_deref() {
            match comparison.unmodified(Path::new(cwd), relative, manifest) {
                Ok(value) => value,
                Err(error) => {
                    if persist_manifest {
                        comparison.persist(cwd, manifest.as_ref())?;
                    }
                    return Err(error);
                }
            }
        } else {
            false
        };
        if unchanged {
            continue;
        }
        let full = Path::new(cwd).join(&path);
        let size = std::fs::symlink_metadata(&full)
            .map_err(|error| error.to_string())?
            .len();
        let exclusion = preservation_directory_exclusion(
            Path::new(cwd),
            &path,
            manifest.as_ref(),
            configured_build,
        );
        let nonblocking_reclaim = exclusion.is_some()
            && (purge_directories
                .iter()
                .any(|(relative, _)| path.starts_with(relative))
                || dependency_directories
                    .iter()
                    .any(|relative| path.starts_with(relative)));
        // Only settlement may archive ignored output, and only with authored provenance.
        let archive = ignored
            && mode == ReclaimPreservation::Settled
            && relative.as_deref().is_some_and(|name| {
                manifest.as_ref().is_some_and(|manifest| {
                    manifest.fallback_hidden_files.contains(name)
                        || manifest.roots.contains(PARTIALLY_TRACKED_HYDRATE_DIR)
                            && path.starts_with(PARTIALLY_TRACKED_HYDRATE_DIR)
                            && is_meaningful_prefrontal_path(name)
                })
            });
        let reason = if nonblocking_reclaim {
            exclusion
        } else {
            retry_untracked_skip(&full, size, budget)?
                .or(exclusion)
                .or((ignored && !archive).then_some("ignored by Git"))
        };
        if let Some(reason) = reason {
            record_preservation_skip(runner, &path, size, reason, !nonblocking_reclaim);
        } else {
            budget -= size;
            if archive {
                accepted.archived.push(path);
            } else {
                accepted.ordinary.push(path);
            }
        }
    }
    if persist_manifest {
        comparison.persist(cwd, manifest.as_ref())?;
    }
    Ok((accepted, ignored.leaves))
}

fn disposable_exclude_patterns(configured: Option<&str>) -> Vec<String> {
    let mut patterns = vec![
        "node_modules/".into(),
        "target/".into(),
        "dist/".into(),
        ".gate-cache/".into(),
    ];
    patterns.extend(
        REGENERABLE_BUILD_OUTPUT_PATHS
            .iter()
            .map(|path| format!("/{path}/")),
    );
    if let Some(path) = configured {
        patterns.push(format!("/{path}/"));
    }
    patterns
}

fn disposable_preservation_path(path: &Path, configured: Option<&str>) -> bool {
    path.components().any(|part| {
        ["node_modules", "target", "dist", ".gate-cache"]
            .iter()
            .any(|name| part.as_os_str() == *name)
    }) || REGENERABLE_BUILD_OUTPUT_PATHS
        .iter()
        .any(|root| path.starts_with(root))
        || configured.is_some_and(|root| path.starts_with(root))
}

/// A worktree path that core could not stat, list or open because its permissions deny the
/// owner access, for example a directory unpacked from a Windows zip without the execute bit.
#[derive(Debug, Clone, PartialEq, Eq)]
struct UnreadablePath {
    path: PathBuf,
    error: String,
}

impl UnreadablePath {
    /// One report line: the path, the operating-system error and the command that restores
    /// owner access, with an absolute path so the line can be pasted into a shell as is.
    fn describe(&self, cwd: &str) -> String {
        let absolute = Path::new(cwd).join(access_fix_root(Path::new(cwd), &self.path));
        format!(
            "{:?} (unreadable: {}; fix: chmod -R u+rwX '{}')",
            self.path,
            self.error,
            absolute.to_string_lossy().replace('\'', "'\\''")
        )
    }
}

/// The directory a recursive chmod must start from to make `path` readable again. Listing a
/// directory needs its read bit, but reaching anything inside it needs its execute bit, so
/// when an ancestor lacks execute, `chmod -R` on the path itself cannot even reach it. Return
/// the shallowest ancestor whose children cannot be inspected, or the path itself when every
/// ancestor can be searched.
fn access_fix_root(cwd: &Path, path: &Path) -> PathBuf {
    let mut ancestor = PathBuf::new();
    for component in path.components() {
        let child = ancestor.join(component);
        let blocked = std::fs::symlink_metadata(cwd.join(&child))
            .is_err_and(|error| error.kind() == std::io::ErrorKind::PermissionDenied);
        if blocked && !ancestor.as_os_str().is_empty() {
            return ancestor;
        }
        ancestor = child;
    }
    path.to_path_buf()
}

/// Classify a filesystem error met while walking a worktree: a permission denial becomes an
/// unreadable path the caller lists; any other error stays a hard failure.
fn unreadable_or_error(
    path: &Path,
    action: &str,
    error: std::io::Error,
) -> Result<UnreadablePath, String> {
    if error.kind() == std::io::ErrorKind::PermissionDenied {
        Ok(UnreadablePath {
            path: path.to_path_buf(),
            error: error.to_string(),
        })
    } else {
        Err(format!("{action} {}: {error}", path.display()))
    }
}

/// Ignored, untracked leaves of a worktree, and the ignored paths the walk could not read.
struct IgnoredLeaves {
    leaves: Vec<PathBuf>,
    /// Gitignored paths below which the walk could not look. They are not the worker's
    /// source, so callers skip and list them instead of failing the whole walk.
    unreadable: Vec<UnreadablePath>,
}

/// Git lists wholly ignored directories as one path with --directory. Expand
/// only non-cache paths here, skipping cache roots before read_dir can visit
/// their disposable descendants. Every path below a listed root is gitignored too, so a
/// permission denial skips that path and is reported in `unreadable` instead of failing.
fn preservation_ignored_leaves(
    runner: &RetryGit<'_>,
    cwd: &str,
    configured: Option<&str>,
) -> Result<IgnoredLeaves, String> {
    let ignored = list_preservation_ignored_directories(runner, cwd)?;
    expand_preservation_ignored_leaves(runner, cwd, configured, &ignored.bytes)
}

const IGNORED_DIRECTORY_LISTING: [&str; 6] = [
    "ls-files",
    "--others",
    "--ignored",
    "--exclude-standard",
    "--directory",
    "-z",
];

struct IgnoredDirectoryListing {
    bytes: Vec<u8>,
    elapsed: Duration,
}

fn list_preservation_ignored_directories(
    runner: &RetryGit<'_>,
    cwd: &str,
) -> Result<IgnoredDirectoryListing, String> {
    let start = Instant::now();
    let bytes = runner.run(cwd, &IGNORED_DIRECTORY_LISTING.map(OsStr::new), true)?;
    Ok(IgnoredDirectoryListing {
        bytes,
        elapsed: start.elapsed(),
    })
}

fn expand_preservation_ignored_leaves(
    runner: &RetryGit<'_>,
    cwd: &str,
    configured: Option<&str>,
    ignored: &[u8],
) -> Result<IgnoredLeaves, String> {
    let tracked = runner.run(cwd, &[OsStr::new("ls-files"), OsStr::new("-z")], true)?;
    let tracked: BTreeSet<PathBuf> = tracked
        .split(|b| *b == 0)
        .filter(|p| !p.is_empty())
        .map(|p| platform::git_path(p).map(PathBuf::from))
        .collect::<std::io::Result<_>>()
        .map_err(|error| error.to_string())?;
    let mut pending: Vec<PathBuf> = ignored
        .split(|b| *b == 0)
        .filter(|p| !p.is_empty())
        .map(|p| platform::git_path(p).map(PathBuf::from))
        .collect::<std::io::Result<_>>()
        .map_err(|error| error.to_string())?;
    let mut leaves = Vec::new();
    let mut unreadable = Vec::new();
    while let Some(path) = pending.pop() {
        runner.control.check_deadline()?;
        #[cfg(windows)]
        platform::path_bytes(path.as_os_str()).map_err(|error| error.to_string())?;
        if disposable_preservation_path(&path, configured) {
            leaves.push(path);
            continue;
        }
        let full = Path::new(cwd).join(&path);
        let metadata = match std::fs::symlink_metadata(&full) {
            Ok(metadata) => metadata,
            Err(error) => {
                unreadable.push(unreadable_or_error(&path, "inspect", error)?);
                continue;
            }
        };
        if metadata.is_dir() {
            #[cfg(test)]
            PRESERVATION_DENIED_DIRECTORY.with(|denied| {
                assert!(
                    !denied.borrow().iter().any(|root| full.starts_with(root)),
                    "enumerated forbidden cache {}",
                    full.display()
                );
            });
            let entries = match std::fs::read_dir(&full) {
                Ok(entries) => entries,
                Err(error) => {
                    unreadable.push(unreadable_or_error(&path, "enumerate", error)?);
                    continue;
                }
            };
            for entry in entries {
                match entry {
                    Ok(entry) => pending.push(path.join(entry.file_name())),
                    Err(error) => {
                        unreadable.push(unreadable_or_error(&path, "enumerate", error)?);
                        break;
                    }
                }
            }
        } else if !tracked.contains(&path) {
            leaves.push(path);
        }
    }
    leaves.sort();
    // Overlapping roots (Git lists a directory whose visible content is all ignored beside its
    // ignored children) can bring the walk to the same unreadable path twice; list it once.
    unreadable.sort_by(|left, right| left.path.cmp(&right.path));
    unreadable.dedup_by(|left, right| left.path == right.path);
    // Git also reports a directory as wholly ignored when it could not read a subdirectory
    // and so saw only ignored content. Skip an unreadable path only when Git's own rules
    // ignore it; any other may hold the worker's edits and refuses preservation.
    let confirmed = confirmed_ignored(runner, cwd, &unreadable)?;
    let (unreadable, unconfirmed): (Vec<_>, Vec<_>) = unreadable
        .into_iter()
        .partition(|entry| confirmed.contains(&entry.path));
    if !unconfirmed.is_empty() {
        return Err(unreadable_worker_paths_refusal(cwd, &unconfirmed));
    }
    Ok(IgnoredLeaves { leaves, unreadable })
}

/// The unreadable paths that Git's ignore rules match. Tracked paths are never reported, and a
/// path Git prints in quoted form does not compare equal, so it counts as not ignored and
/// refuses preservation rather than being skipped.
fn confirmed_ignored(
    runner: &RetryGit<'_>,
    cwd: &str,
    unreadable: &[UnreadablePath],
) -> Result<BTreeSet<PathBuf>, String> {
    let names: Vec<_> = unreadable
        .iter()
        .filter_map(|entry| entry.path.to_str().map(git_relative_key))
        .collect();
    let mut confirmed = BTreeSet::new();
    for batch in names.chunks(64) {
        // check-ignore rejects the literal-pathspec mode internal Git commands run under; it
        // reads each argument as a path, not a pattern, so turning the mode off is safe here.
        let mut args = vec![
            "--no-literal-pathspecs",
            "-c",
            "core.quotePath=false",
            "check-ignore",
            "--",
        ];
        args.extend(batch.iter().map(|path| path.as_ref()));
        // Exit 1 means none of the batch is ignored. The reply carries Git's warnings after
        // the matched paths, so keep only lines that are one of the paths asked about.
        if let Some(output) = runner.probe(cwd, &args)? {
            confirmed.extend(
                output
                    .lines()
                    .filter(|line| batch.iter().any(|path| path == *line))
                    .map(PathBuf::from),
            );
        }
    }
    Ok(confirmed)
}

/// The refusal for unreadable paths that may hold the worker's edits, naming each path with
/// the chmod command that restores access.
fn unreadable_worker_paths_refusal(cwd: &str, unreadable: &[UnreadablePath]) -> String {
    let report = skipped_preservation_report(
        &unreadable
            .iter()
            .map(|entry| entry.describe(cwd))
            .collect::<Vec<_>>(),
        "; ",
    );
    format!(
        "{UNTRACKED_PRESERVATION_REFUSAL} these paths cannot be read, and they are tracked or untracked without a gitignore rule, so they may hold the worker's edits: {report}. Nothing was preserved and the checkout in {cwd} is unchanged; restore read access with the chmod command shown for each path, then retry."
    )
}

/// The readable ignored leaves of a worktree. Unreadable ignored paths are left out here; the
/// preservation walk in `select_retry_untracked` lists them for the owner.
fn pruned_ignored_leaves(cwd: &str) -> Result<Vec<PathBuf>, String> {
    let control = RetryPreservationControl::new();
    let runner = RetryGit {
        control: &control,
        scratch: None,
        objects: None,
        index_lock: None,
    };
    preservation_ignored_leaves(
        &runner,
        cwd,
        configured_local_build_directory(Path::new(cwd)).as_deref(),
    )
    .map(|ignored| ignored.leaves)
}

#[cfg(test)]
thread_local! { static PRESERVATION_DENIED_DIRECTORY: std::cell::RefCell<Vec<PathBuf>> = const { std::cell::RefCell::new(Vec::new()) }; }

fn whole_reclaim_dependency_directories(
    cwd: &str,
    candidates: &[(PathBuf, bool)],
) -> BTreeSet<PathBuf> {
    let roots: BTreeSet<PathBuf> = candidates
        .iter()
        .filter_map(|(path, _)| {
            path.ancestors()
                .find(|parent| {
                    parent
                        .file_name()
                        .is_some_and(|name| name == "node_modules")
                })
                .map(Path::to_path_buf)
        })
        .collect();
    // Ignored, untracked dependency trees disappear with whole-worktree
    // teardown, but are deliberately not part of idle build-output purging.
    roots
        .into_iter()
        .filter(|root| {
            let Some(relative) = root.to_str().map(git_relative_key) else {
                return false;
            };
            std::fs::symlink_metadata(Path::new(cwd).join(root))
                .is_ok_and(|metadata| metadata.is_dir() && !metadata.file_type().is_symlink())
                && is_git_ignored(cwd, &relative).unwrap_or(false)
                && git(cwd, &["ls-files", "--", &relative]).is_ok_and(|tracked| tracked.is_empty())
        })
        .collect()
}

fn preservation_directory_exclusion(
    worktree_root: &Path,
    path: &Path,
    manifest: Option<&HydrationManifest>,
    configured_build: Option<&str>,
) -> Option<&'static str> {
    if path.to_str().map(git_relative_key).is_some_and(|relative| {
        manifest.is_some_and(|manifest| manifest.fallback_hidden_files.contains(relative.as_ref()))
    }) {
        return None;
    }
    if REGENERABLE_BUILD_OUTPUT_PATHS.iter().any(|root| {
        (*root != "target" || worktree_root.join("Cargo.toml").is_file()) && path.starts_with(root)
    }) || configured_build.is_some_and(|root| path.starts_with(root))
        || path.components().any(|component| {
            component.as_os_str() == ".gate-cache" || component.as_os_str() == "node_modules"
        })
    {
        return Some("excluded cache directory");
    }
    if manifest.is_some_and(|manifest| {
        manifest
            .fallback_ignored_directories
            .iter()
            .any(|root| path.starts_with(root))
    }) {
        return Some("fallback-ignored directory without worker-output provenance");
    }
    None
}

fn record_preservation_skip(
    runner: &RetryGit<'_>,
    path: &Path,
    size: u64,
    reason: &str,
    blocks_reclaim: bool,
) {
    // Git and the filesystem can enumerate the same Windows path with different
    // separators. Use one repository-relative spelling in notices and counts.
    let key = path.to_str().map(git_relative_key);
    let path = key.as_deref().map(Path::new).unwrap_or(path);
    let report = format!("{path:?} ({size} bytes; {reason})");
    let mut progress = runner
        .control
        .progress
        .lock()
        .expect("retry progress poisoned");
    progress.skipped.push(report.clone());
    if blocks_reclaim {
        progress.reclaim_blockers.push(report);
    }
}

/// Ends each skipped-file line that names an unreadable gitignored path, so the lines can be
/// picked out of a preservation's skipped files for the task's history.
const UNREADABLE_IGNORED_MARKER: &str = "[gitignored, skipped]";

impl RetryPreservation {
    /// The skipped-file lines naming unreadable gitignored paths, each with its chmod fix.
    pub fn unreadable_ignored_skips(&self) -> Vec<String> {
        self.skipped_paths
            .iter()
            .filter(|line| line.ends_with(UNREADABLE_IGNORED_MARKER))
            .cloned()
            .collect()
    }
}

/// List a gitignored path the preservation walk could not read. Preservation that keeps the
/// checkout (a retry or a context-overflow revival) skips it, because ignored files are not
/// the worker's source. It still blocks a removal: core could neither copy nor delete what it
/// cannot read, so a cancel or reclaim refuses and names the path with its chmod fix.
fn record_unreadable_ignored_skip(runner: &RetryGit<'_>, cwd: &str, unreadable: &UnreadablePath) {
    let report = format!("{} {UNREADABLE_IGNORED_MARKER}", unreadable.describe(cwd));
    let mut progress = runner
        .control
        .progress
        .lock()
        .expect("retry progress poisoned");
    progress.skipped.push(report.clone());
    progress.reclaim_blockers.push(report);
}

/// Refuse preservation when a path that may hold the worker's edits cannot be read: a
/// tracked path Git reports as changed, or an untracked path that is not gitignored. Git
/// itself skips such paths with only a warning (an unreadable untracked directory vanishes
/// from `ls-files`, and `add -A` leaves a tracked file in an unreadable directory unstaged),
/// so without this check preservation would commit a tree that silently drops them.
fn refuse_unreadable_worker_paths(
    runner: &RetryGit<'_>,
    cwd: &str,
) -> Result<IgnoredDirectoryListing, String> {
    let configured_build = configured_local_build_directory(Path::new(cwd));
    let mut args = vec![
        OsString::from("ls-files"),
        "--others".into(),
        "--exclude-standard".into(),
        "--directory".into(),
        "-z".into(),
    ];
    for pattern in disposable_exclude_patterns(configured_build.as_deref()) {
        args.push(format!("--exclude={pattern}").into());
    }
    let untracked = runner.run(
        cwd,
        &args.iter().map(OsString::as_os_str).collect::<Vec<_>>(),
        true,
    )?;
    // `diff HEAD` names a tracked path whose lstat fails as changed, so a tracked file inside
    // an unreadable directory appears here even when its content is unchanged.
    let tracked = runner.run(
        cwd,
        &[
            OsStr::new("diff"),
            OsStr::new("--name-only"),
            OsStr::new("--no-renames"),
            OsStr::new("HEAD"),
            OsStr::new("-z"),
        ],
        true,
    )?;
    // A directory Git lists as wholly untracked can contain paths a nested rule ignores.
    // Those belong to the ignored walk, which skips and lists them instead of refusing, so
    // this walk stops at every ignored root Git reports.
    let listing = list_preservation_ignored_directories(runner, cwd)?;
    let split = |output: &[u8]| -> Result<Vec<PathBuf>, String> {
        output
            .split(|byte| *byte == 0)
            .filter(|raw| !raw.is_empty())
            .map(|raw| {
                // `--directory` ends a directory entry with a slash; use its plain name.
                let raw = raw.strip_suffix(b"/").unwrap_or(raw);
                platform::git_path(raw).map(PathBuf::from)
            })
            .collect::<std::io::Result<_>>()
            .map_err(|error| error.to_string())
    };
    let ignored: BTreeSet<PathBuf> = split(&listing.bytes)?.into_iter().collect();
    let mut pending = split(&untracked)?;
    pending.extend(split(&tracked)?);
    let mut unreadable = Vec::new();
    while let Some(path) = pending.pop() {
        runner.control.check_deadline()?;
        #[cfg(windows)]
        platform::path_bytes(path.as_os_str()).map_err(|error| error.to_string())?;
        if disposable_preservation_path(&path, configured_build.as_deref())
            || path.ancestors().any(|ancestor| ignored.contains(ancestor))
        {
            continue;
        }
        let full = Path::new(cwd).join(&path);
        let metadata = match std::fs::symlink_metadata(&full) {
            Ok(metadata) => metadata,
            // A deleted tracked file, or one whose directory became a file, is an ordinary
            // change for Git to record.
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound
                    || platform::not_a_directory(&error) =>
            {
                continue
            }
            Err(error) => {
                unreadable.push(unreadable_or_error(&path, "inspect", error)?);
                continue;
            }
        };
        if metadata.is_dir() {
            // Git lists a directory only when it is wholly untracked, so everything below it
            // that no rule ignores is a preservation candidate.
            match std::fs::read_dir(&full) {
                Ok(entries) => {
                    for entry in entries {
                        match entry {
                            Ok(entry) => pending.push(path.join(entry.file_name())),
                            Err(error) => {
                                unreadable.push(unreadable_or_error(&path, "enumerate", error)?);
                                break;
                            }
                        }
                    }
                }
                Err(error) => unreadable.push(unreadable_or_error(&path, "enumerate", error)?),
            }
        } else if metadata.is_file() {
            if let Err(error) = std::fs::File::open(&full) {
                unreadable.push(unreadable_or_error(&path, "open", error)?);
            }
        }
    }
    if unreadable.is_empty() {
        return Ok(listing);
    }
    unreadable.sort_by(|left, right| left.path.cmp(&right.path));
    unreadable.dedup_by(|left, right| left.path == right.path);
    Err(unreadable_worker_paths_refusal(cwd, &unreadable))
}

fn select_preservation_tracked(runner: &RetryGit<'_>, cwd: &str) -> Result<Vec<PathBuf>, String> {
    select_preservation_tracked_with(runner, cwd, &PreservationInputs::read(cwd))
}

fn select_preservation_tracked_with(
    runner: &RetryGit<'_>,
    cwd: &str,
    inputs: &PreservationInputs,
) -> Result<Vec<PathBuf>, String> {
    let paths = runner.run(
        cwd,
        &[
            OsStr::new("diff"),
            OsStr::new("--name-only"),
            OsStr::new("--no-renames"),
            OsStr::new("-z"),
        ],
        true,
    )?;
    let mut accepted = Vec::new();
    for raw in paths.split(|byte| *byte == 0).filter(|raw| !raw.is_empty()) {
        let path = PathBuf::from(platform::git_path(raw).map_err(|error| error.to_string())?);
        if let Some(reason) = preservation_directory_exclusion(
            Path::new(cwd),
            &path,
            inputs.manifest.as_ref(),
            inputs.configured_build.as_deref(),
        ) {
            let size = std::fs::symlink_metadata(Path::new(cwd).join(&path))
                .map(|metadata| metadata.len())
                .unwrap_or(0);
            record_preservation_skip(runner, &path, size, reason, true);
        } else {
            accepted.push(path);
        }
    }
    Ok(accepted)
}

fn ignored_preservation_index_paths(
    runner: &RetryGit<'_>,
    cwd: &str,
    checkout_head: &str,
) -> Result<BTreeSet<PathBuf>, String> {
    let paths = runner.run(
        cwd,
        &[
            OsStr::new("ls-files"),
            OsStr::new("--cached"),
            OsStr::new("--ignored"),
            OsStr::new("--exclude-standard"),
            OsStr::new("-z"),
        ],
        true,
    )?;
    if paths.is_empty() {
        return Ok(BTreeSet::new());
    }
    let paths: BTreeSet<_> = paths
        .split(|byte| *byte == 0)
        .filter(|raw| !raw.is_empty())
        .map(|raw| platform::git_path(raw).map(PathBuf::from))
        .collect::<std::io::Result<_>>()
        .map_err(|error| error.to_string())?;
    let tracked = runner.run(
        cwd,
        &[
            OsStr::new("ls-tree"),
            OsStr::new("-r"),
            OsStr::new("--name-only"),
            OsStr::new("-z"),
            OsStr::new(checkout_head),
        ],
        true,
    )?;
    let tracked: BTreeSet<_> = tracked
        .split(|byte| *byte == 0)
        .filter(|raw| !raw.is_empty())
        .map(|raw| platform::git_path(raw).map(PathBuf::from))
        .collect::<std::io::Result<_>>()
        .map_err(|error| error.to_string())?;
    // Ignore rules do not untrack existing files: retain the parent commit's paths and edits.
    let paths = paths.difference(&tracked).cloned().collect::<BTreeSet<_>>();
    for path in &paths {
        if crate::internal_docs::CARRIED_ROOTS
            .iter()
            .any(|root| path.starts_with(root))
        {
            continue;
        }
        let size = std::fs::symlink_metadata(Path::new(cwd).join(path))
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        record_preservation_skip(runner, path, size, "gitignored index entry", true);
    }
    Ok(paths)
}

fn unstage_preservation_ignored_paths(
    runner: &RetryGit<'_>,
    cwd: &str,
    paths: &BTreeSet<PathBuf>,
) -> Result<(), String> {
    let leaves: Vec<_> = paths.iter().collect();
    for batch in leaves.chunks(64) {
        if runner.index_lock.is_none() {
            runner
                .check_worker_index_lock(cwd)
                .map_err(|error| error.to_string())?;
        }
        // The staged blob can differ from both HEAD and disk. Force the index-only removal;
        // `--cached` keeps the worker's on-disk copy.
        let mut args = vec!["rm", "--cached", "-f", "--"]
            .into_iter()
            .map(OsStr::new)
            .collect::<Vec<_>>();
        args.extend(batch.iter().map(|path| path.as_os_str()));
        runner.run(cwd, &args, false)?;
    }
    Ok(())
}

fn skipped_preservation_report(skipped: &[String], separator: &str) -> String {
    const LIMIT: usize = 20;
    let mut report = skipped.iter().take(LIMIT).cloned().collect::<Vec<_>>();
    if skipped.len() > LIMIT {
        report.push(format!(
            "... {} more skipped files ({} total)",
            skipped.len() - LIMIT,
            skipped.len()
        ));
    }
    report.join(separator)
}

const UNTRACKED_PRESERVATION_REFUSAL: &str = "untracked_preservation_refused:";

pub fn is_untracked_preservation_refusal(error: &str) -> bool {
    error.starts_with(UNTRACKED_PRESERVATION_REFUSAL)
}

fn untracked_preservation_result(
    control: &RetryPreservationControl,
    worktree_path: &str,
) -> Result<(), String> {
    let skipped = skipped_preservation_report(
        &control
            .progress
            .lock()
            .expect("retry progress poisoned")
            .reclaim_blockers,
        "; ",
    );
    if skipped.is_empty() {
        return Ok(());
    }
    Err(format!("{UNTRACKED_PRESERVATION_REFUSAL} {skipped}. Move or delete these files in {worktree_path}; after that a later reclaim pass proceeds, following the refusal backoff."))
}

/// Refuse files that exceed the existing untracked preservation limits without
/// staging, committing, or changing the record of files copied into the checkout.
/// Saving only a tracked diff and untracked names cannot preserve these files.
pub fn preflight_reclaim_untracked(worktree_path: &str) -> Result<(), String> {
    let control = RetryPreservationControl::new();
    let runner = RetryGit {
        control: &control,
        scratch: None,
        objects: None,
        index_lock: None,
    };
    select_preservation_untracked(&runner, worktree_path, false, ReclaimPreservation::Retain)?;
    untracked_preservation_result(&control, worktree_path)
}

/// Name a rebase, `git am`, merge, cherry-pick or revert left unfinished in `checkout`, with the
/// command that abandons it. Preservation refuses such a checkout instead of committing it,
/// and core never aborts or continues the operation itself: the owner may already have
/// resolved conflicts that an abort would discard. A rebase also leaves HEAD detached, so this
/// runs before the detached-HEAD checks, which would otherwise report only that symptom.
fn git_operation_in_progress(
    runner: &RetryGit<'_>,
    checkout: &str,
) -> Result<Option<String>, String> {
    // A linked worktree keeps its operation state in its own Git directory, not the shared one.
    let git_dir = PathBuf::from(runner.text(
        checkout,
        &["rev-parse", "--path-format=absolute", "--git-dir"],
    )?);
    let read = |path: PathBuf| {
        std::fs::read_to_string(path)
            .ok()
            .map(|text| text.trim().to_owned())
            .filter(|text| !text.is_empty())
    };
    // Each rebase backend names its current step and its step count in different files.
    let rebase = [
        ("rebase-merge", "msgnum", "end"),
        ("rebase-apply", "next", "last"),
    ]
    .into_iter()
    .find(|(directory, ..)| git_dir.join(directory).is_dir());
    let (operation, abort, details) = if let Some((directory, step, total)) = rebase {
        let state = git_dir.join(directory);
        let mut details = Vec::new();
        if let Some(onto) = read(state.join("onto")) {
            details.push(format!(
                "onto {}",
                onto.chars().take(10).collect::<String>()
            ));
        }
        if let (Some(step), Some(total)) = (read(state.join(step)), read(state.join(total))) {
            details.push(format!("step {step} of {total}"));
        }
        // `git am` shares the rebase-apply directory and marks it with an `applying` file.
        if state.join("applying").exists() {
            ("am", "git am --abort", details)
        } else {
            ("rebase", "git rebase --abort", details)
        }
    } else if let Some((_, operation, abort)) = [
        ("MERGE_HEAD", "merge", "git merge --abort"),
        ("CHERRY_PICK_HEAD", "cherry-pick", "git cherry-pick --abort"),
        ("REVERT_HEAD", "revert", "git revert --abort"),
    ]
    .into_iter()
    .find(|(marker, ..)| git_dir.join(marker).is_file())
    {
        (operation, abort, Vec::new())
    } else {
        return Ok(None);
    };
    let details = if details.is_empty() {
        String::new()
    } else {
        format!(" ({})", details.join(", "))
    };
    Ok(Some(format!(
        "retry_git_operation_in_progress: {operation} in progress in {checkout}{details}: finish it or run {abort} there, then retry"
    )))
}

fn reattach_retry_branch(
    runner: &RetryGit<'_>,
    previous: &TaskWorktree,
    task_id: &str,
) -> Result<Option<String>, String> {
    let branch_ref = format!("refs/heads/{}", previous.branch);
    if let Some(current) = runner.probe(&previous.path, &["symbolic-ref", "-q", "HEAD"])? {
        if current == branch_ref {
            return Ok(None);
        }
        let refusal =
            format!("previous worktree is on {current}, not its recorded task branch {branch_ref}");
        if !current.starts_with("refs/heads/") {
            return Err(refusal);
        }
        let head = runner.text(&previous.path, &["rev-parse", "--verify", "HEAD^{commit}"])?;
        let branch_tip = runner.text(
            &previous.path,
            &["rev-parse", "--verify", &format!("{branch_ref}^{{commit}}")],
        )?;
        if runner
            .probe(
                &previous.path,
                &["merge-base", "--is-ancestor", &branch_tip, &head],
            )?
            .is_none()
        {
            return Err(refusal);
        }
        // -B updates the ref only if checkout succeeds. Without --force, checkout protects
        // dirty files and branches held by other worktrees; --no-track avoids config writes.
        runner
            .mutate(
                &previous.path,
                &["checkout", "--no-track", "-B", &previous.branch, &head],
            )
            .map_err(|_| refusal)?;
        tracing::info!(
            "retry preservation fast-forwarded {branch_ref} from {branch_tip} to {head} from checked-out branch {current}"
        );
        return Ok(None);
    }
    let detached = runner.text(&previous.path, &["rev-parse", "--verify", "HEAD^{commit}"])?;
    let branch_tip = runner.text(
        &previous.path,
        &["rev-parse", "--verify", &format!("{branch_ref}^{{commit}}")],
    )?;
    if runner
        .probe(
            &previous.path,
            &["merge-base", "--is-ancestor", &branch_tip, &detached],
        )?
        .is_none()
    {
        let reference = format!("{}-detached-{detached}", reclaimed_delivery_ref(task_id));
        runner.mutate(&previous.path, &["update-ref", &reference, &detached]).map_err(|error| {
            if error.starts_with("retry preservation timed out") {
                format!("{error}; detached HEAD {detached}; task branch {} at {branch_tip}; branch and checkout retained", previous.branch)
            } else {
                format!(
                    "retry_detached_head_not_fast_forward: detached HEAD {detached} does not descend from task branch {} at {branch_tip}; could not retain detached commit at {reference}: {error}; branch and checkout retained",
                    previous.branch
                )
            }
        })?;
        // Switching divergent trees could replace checkout files; leave reconciliation to the owner.
        return Err(format!(
            "retry_detached_head_not_fast_forward: detached HEAD {detached} does not descend from task branch {} at {branch_tip}; detached commit retained at {reference}; branch and checkout files retained. Reconcile these commits and reattach the task branch before retrying",
            previous.branch
        ));
    }
    runner.mutate(
        &previous.path,
        &["update-ref", &branch_ref, &detached, &branch_tip],
    )?;
    // The branch now names the checkout's current tree, so checkout preserves staged and unstaged files.
    runner.mutate(&previous.path, &["checkout", &previous.branch])?;
    Ok(Some(detached))
}

/// Freeze a failed attempt's source changes before cutting a new retry worktree. Oversized
/// untracked files and live databases stay on disk, named in both the commit and retry report.
/// Never commit a directory that now belongs to another checkout.
pub fn preserve_retry_tip(
    previous: &TaskWorktree,
    task_id: &str,
    target_directory: &str,
    control: &RetryPreservationControl,
) -> Result<RetryPreservation, String> {
    let _attribution = crate::tracked_io::scope(task_id);
    let _git = Path::new(&previous.path)
        .exists()
        .then(|| crate::git_policy::worker::task_scope(previous, task_id))
        .transpose()?;
    let mut runner = RetryGit {
        control,
        scratch: None,
        objects: None,
        index_lock: None,
    };
    let common = |directory: &str| -> Result<PathBuf, String> {
        let raw = runner.text(
            directory,
            &["rev-parse", "--path-format=absolute", "--git-common-dir"],
        )?;
        std::fs::canonicalize(raw).map_err(|error| error.to_string())
    };
    let target_common = common(target_directory)?;
    // The recorded repository can differ from the caller's checkout (a nested worktree),
    // but it must still be the same Git repository.
    if common(&previous.repo_root)? != target_common {
        return Err("previous attempt belongs to a different Git repository".into());
    }
    let mut reattached_at = None;
    let (tip, reclaimed_tip, held_back_notice, carried) = if Path::new(&previous.path).exists() {
        if common(&previous.path)? != target_common {
            return Err("previous worktree belongs to a different Git repository".into());
        }
        if let Some(refusal) = git_operation_in_progress(&runner, &previous.path)? {
            return Err(refusal);
        }
        reattached_at = reattach_retry_branch(&runner, previous, task_id)?;
        let res =
            freeze_checkout_onto_branch(&mut runner, previous, task_id, CheckoutFreeze::Retry)?;
        (
            res.tip,
            res.reclaimed_tip,
            res.held_back_notice,
            res.carried,
        )
    } else {
        let tip = runner
            .text(
                target_directory,
                &[
                    "rev-parse",
                    "--verify",
                    &format!("refs/heads/{}^{{commit}}", previous.branch),
                ],
            )
            .or_else(|error| {
                control.check_deadline()?;
                runner
                    .text(
                        target_directory,
                        &[
                            "rev-parse",
                            "--verify",
                            &format!("{}^{{commit}}", reclaimed_delivery_ref(task_id)),
                        ],
                    )
                    .map_err(|ref_error| {
                        if ref_error.starts_with("retry preservation timed out") {
                            ref_error
                        } else {
                            format!("previous attempt does not resolve to a commit: {error}")
                        }
                    })
            })?;
        (tip.clone(), tip, None, Carried::All)
    };
    runner.mutate(
        target_directory,
        &[
            "update-ref",
            &reclaimed_delivery_ref(task_id),
            &reclaimed_tip,
        ],
    )?;
    let mut skipped_paths = control
        .progress
        .lock()
        .expect("retry progress poisoned")
        .skipped
        .clone();
    // Keep the raw skips in preservation diagnostics and commit messages; only the retry
    // reply collapses directories that were deliberately excluded without enumeration.
    let mut cache_directories = BTreeSet::new();
    skipped_paths.retain(|entry| {
        if entry.ends_with("; excluded cache directory (not enumerated))") {
            // A directory can be visited more than once, with or without a trailing slash.
            let path = entry
                .rsplit_once("\" (")
                .map_or(entry.as_str(), |(path, _)| path);
            cache_directories.insert(path.trim_end_matches('/').to_owned());
            false
        } else {
            true
        }
    });
    if let Carried::HeldBack { files, .. } = &carried {
        skipped_paths.extend(files.clone());
    }
    let mut skipped = skipped_preservation_report(&skipped_paths, "\n");
    if !cache_directories.is_empty() {
        if !skipped.is_empty() {
            skipped.push('\n');
        }
        let count = cache_directories.len();
        let noun = if count == 1 {
            "directory"
        } else {
            "directories"
        };
        skipped.push_str(&format!("Not carried: {count} cache {noun}."));
    }
    let mut skipped_report = if skipped.is_empty() {
        String::new()
    } else {
        format!(
            "Skipped files (left on disk in {}):\n{skipped}",
            previous.path
        )
    };
    if let Some(notice) = held_back_notice {
        if !skipped_report.is_empty() {
            skipped_report.push('\n');
        }
        skipped_report.push_str(&notice);
    }
    Ok(RetryPreservation {
        tip,
        dispatch_base: previous.base_sha.clone(),
        skipped_report,
        skipped_paths,
        carried,
        reattached_at,
    })
}

/// Why a live task checkout is being frozen onto its branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CheckoutFreeze {
    /// A retry cuts a new worktree; the old checkout and any skipped files stay on disk.
    Retry,
    /// An owner cancel, discard, or release removes the checkout and deletes the branch, so a
    /// file that cannot be preserved refuses the freeze instead of being left behind.
    Cancel,
}

impl CheckoutFreeze {
    fn reason(self) -> &'static str {
        match self {
            Self::Retry => "retry",
            Self::Cancel => "cancel",
        }
    }
}

/// The outcome of freezing a task checkout before removal or retry carry.
#[derive(Debug)]
pub struct FreezeCheckoutResult {
    pub tip: String,
    pub reclaimed_tip: String,
    pub held_back_notice: Option<String>,
    pub carried: Carried,
}

/// Commit everything preservable in a live task checkout onto its task branch, through a
/// private index and object directory, and return the new branch tip (the old tip when nothing
/// changed). The caller has already checked that the checkout is on its recorded branch.
fn freeze_checkout_onto_branch(
    runner: &mut RetryGit<'_>,
    previous: &TaskWorktree,
    task_id: &str,
    mode: CheckoutFreeze,
) -> Result<FreezeCheckoutResult, String> {
    let control = runner.control;
    runner.isolate(&previous.path)?;
    refuse_unreadable_worker_paths(runner, &previous.path)?;
    // HEAD can resolve to an externally advanced branch tip. The checkout's own last commit
    // lives in the HEAD reflog and is the parent against which we classify newly added paths.
    let wt_head = runner.text(
        &previous.path,
        &["log", "-g", "-n", "1", "--format=%H", "HEAD"],
    )?;
    if !is_full_sha(wt_head.trim()) {
        return Err(
            "HEAD reflog did not yield a checkout commit; previous checkout retained".into(),
        );
    }
    let accepted = select_retry_untracked(runner, &previous.path)?;
    let ignored = ignored_preservation_index_paths(runner, &previous.path, &wt_head)?;
    unstage_preservation_ignored_paths(runner, &previous.path, &ignored)?;
    let tracked = runner.text(&previous.path, &["diff", "--name-only", "HEAD", "-z"])?;
    control
        .progress
        .lock()
        .expect("retry progress poisoned")
        .files = accepted.len() + tracked.split('\0').filter(|path| !path.is_empty()).count();
    // Retain the remaining staged entries and filter additional worktree edits before staging.
    let tracked = select_preservation_tracked(runner, &previous.path)?;
    if mode == CheckoutFreeze::Cancel {
        // The checkout and branch are about to be removed, so a file that cannot be preserved
        // would be lost. Refuse before staging anything; the files stay on disk and are named.
        let blockers = skipped_preservation_report(
            &control
                .progress
                .lock()
                .expect("retry progress poisoned")
                .reclaim_blockers,
            "; ",
        );
        if !blockers.is_empty() {
            return Err(format!(
                "{UNTRACKED_PRESERVATION_REFUSAL} these files cannot be preserved before removal: {blockers}. Move or delete these files in {}; after that a later reclaim pass proceeds, following the refusal backoff.",
                previous.path
            ));
        }
    }
    stage_preservation_paths(runner, &previous.path, &tracked)?;
    stage_preservation_paths(runner, &previous.path, &accepted)?;
    let remaining = runner.text(
        &previous.path,
        &["diff", "--name-only", "--ignore-submodules=none", "-z"],
    )?;
    let manifest = read_hydration_manifest(&previous.path);
    let configured_build = configured_local_build_directory(Path::new(&previous.path));
    if remaining
        .split('\0')
        .filter(|path| !path.is_empty())
        .any(|path| {
            preservation_directory_exclusion(
                Path::new(&previous.path),
                Path::new(path),
                manifest.as_ref(),
                configured_build.as_deref(),
            )
            .is_none()
        })
    {
        return Err(format!("tracked changes remain uncommitted: {remaining}"));
    }
    let branch_tip = runner.text(
        &previous.path,
        &[
            "rev-parse",
            "--verify",
            &format!("refs/heads/{}^{{commit}}", previous.branch),
        ],
    )?;
    let old_tree = runner.text(
        &previous.path,
        &["rev-parse", &format!("{wt_head}^{{tree}}")],
    )?;
    let tree = runner.text(&previous.path, &["write-tree"])?;
    let skipped = control
        .progress
        .lock()
        .expect("retry progress poisoned")
        .skipped
        .clone();

    // Only a changed tree is worth a commit. Skipped files (cache directories, oversized or
    // database files) stay on disk and are named in the retry reply; a commit recording
    // nothing but their names would be an empty commit that a continued retry builds on.
    let has_changes = old_tree != tree;
    // An external branch advance can belong to the owner. Attribute saved checkout edits
    // using the checkout's own last commit, not that newer branch tip.
    let coauthors = if has_changes {
        worker_commit_coauthors_with_git(
            &previous.path,
            Some(&previous.base_sha),
            &wt_head,
            |args| runner.text(&previous.path, args),
        )
    } else {
        String::new()
    };

    if wt_head == branch_tip {
        let tip = if !has_changes {
            branch_tip.clone()
        } else {
            let details = format!(
                "Skipped files (left on disk in {}):\n{}",
                previous.path,
                skipped_preservation_report(&skipped, "\n")
            );
            let message = with_worker_coauthors(
                preservation_commit_message(task_id, mode.reason(), Some(&details)),
                &coauthors,
            );
            let message_path = runner
                .scratch
                .as_ref()
                .expect("isolated retry")
                .join("message");
            crate::tracked_io::write(
                prefrontal_core::write_ledger::Domain::PreservationGit,
                "",
                &message_path,
                message,
            )
            .map_err(|error| error.to_string())?;
            runner.text(
                &previous.path,
                &[
                    "commit-tree",
                    &tree,
                    "-p",
                    &branch_tip,
                    "-F",
                    &retry_git_message_path(&message_path)?,
                ],
            )?
        };
        runner.promote_objects()?;
        if tip != branch_tip {
            runner.mutate(
                &previous.path,
                &[
                    "update-ref",
                    &format!("refs/heads/{}", previous.branch),
                    &tip,
                    &branch_tip,
                ],
            )?;
        }
        runner.install_index()?;
        Ok(FreezeCheckoutResult {
            tip: tip.clone(),
            reclaimed_tip: tip,
            held_back_notice: None,
            carried: Carried::All,
        })
    } else {
        // The branch tip has moved since this worktree was checked out: create the preserve commit on the old worktree's own recorded HEAD.
        let preserve_commit = if !has_changes {
            wt_head.clone()
        } else {
            let details = format!(
                "Skipped files (left on disk in {}):\n{}",
                previous.path,
                skipped_preservation_report(&skipped, "\n")
            );
            let message = with_worker_coauthors(
                preservation_commit_message(task_id, mode.reason(), Some(&details)),
                &coauthors,
            );
            let message_path = runner
                .scratch
                .as_ref()
                .expect("isolated retry")
                .join("message");
            crate::tracked_io::write(
                prefrontal_core::write_ledger::Domain::PreservationGit,
                "",
                &message_path,
                message,
            )
            .map_err(|error| error.to_string())?;
            runner.text(
                &previous.path,
                &[
                    "commit-tree",
                    &tree,
                    "-p",
                    &wt_head,
                    "-F",
                    &retry_git_message_path(&message_path)?,
                ],
            )?
        };
        runner.promote_objects()?;

        // If there were no uncommitted changes, there is nothing to carry or conflict with.
        if !has_changes {
            runner.install_index()?;
            return Ok(FreezeCheckoutResult {
                tip: branch_tip.clone(),
                reclaimed_tip: branch_tip,
                held_back_notice: None,
                carried: Carried::All,
            });
        }

        // Identify which files were modified by the preserved changes versus the newer commits on the branch.
        let preserve_diff = runner.text(
            &previous.path,
            &["diff", "--name-only", &wt_head, &preserve_commit, "-z"],
        )?;
        let preserve_files: std::collections::BTreeSet<String> = preserve_diff
            .split('\0')
            .filter(|p| !p.is_empty())
            .map(str::to_owned)
            .collect();

        let merge_base = runner
            .text(&previous.path, &["merge-base", &wt_head, &branch_tip])
            .unwrap_or_else(|_| wt_head.clone());
        let branch_diff = runner.text(
            &previous.path,
            &["diff", "--name-only", &merge_base, &branch_tip, "-z"],
        )?;
        let branch_files: std::collections::BTreeSet<String> = branch_diff
            .split('\0')
            .filter(|p| !p.is_empty())
            .map(str::to_owned)
            .collect();

        let overlapping_files: Vec<String> = preserve_files
            .intersection(&branch_files)
            .cloned()
            .collect();
        let disjoint_files: Vec<String> =
            preserve_files.difference(&branch_files).cloned().collect();

        if !overlapping_files.is_empty() {
            let held_back_list = overlapping_files.join(", ");
            let reclaimed_ref = reclaimed_delivery_ref(task_id);

            // Carry disjoint files onto the new tip while holding back overlapping files.
            let (tip, carried) = if !disjoint_files.is_empty() {
                let carry_index = runner
                    .scratch
                    .as_ref()
                    .expect("isolated retry")
                    .join("carry-index");
                let carry_result = (|| -> Result<String, String> {
                    runner.text_with_index(
                        &previous.path,
                        &carry_index,
                        &["read-tree", &branch_tip],
                    )?;
                    for path in &disjoint_files {
                        let ls = runner
                            .text(&previous.path, &["ls-tree", "-z", &preserve_commit, path])?;
                        if !ls.is_empty() {
                            let (mode, rest) = ls.split_once(' ').ok_or("malformed ls-tree")?;
                            let (_typ, rest) = rest.split_once(' ').ok_or("malformed ls-tree")?;
                            let (obj, file_path) =
                                rest.split_once('\t').ok_or("malformed ls-tree")?;
                            let file_path = file_path.trim_end_matches('\0');
                            runner.text_with_index(
                                &previous.path,
                                &carry_index,
                                &[
                                    "update-index",
                                    "--add",
                                    "--cacheinfo",
                                    &format!("{mode},{obj},{file_path}"),
                                ],
                            )?;
                        } else {
                            runner.text_with_index(
                                &previous.path,
                                &carry_index,
                                &["update-index", "--force-remove", path],
                            )?;
                        }
                    }
                    let carried_tree =
                        runner.text_with_index(&previous.path, &carry_index, &["write-tree"])?;
                    let details = format!(
                        "Preserved uncommitted changes carried onto moved branch tip {branch_tip} (held back overlapping: {held_back_list})\nSkipped files (left on disk in {}):\n{}",
                        previous.path,
                        skipped_preservation_report(&skipped, "\n")
                    );
                    let message = with_worker_coauthors(
                        preservation_commit_message(task_id, mode.reason(), Some(&details)),
                        &coauthors,
                    );
                    let message_path = runner
                        .scratch
                        .as_ref()
                        .expect("isolated retry")
                        .join("message-partial");
                    crate::tracked_io::write(
                        prefrontal_core::write_ledger::Domain::PreservationGit,
                        "",
                        &message_path,
                        message,
                    )
                    .map_err(|error| error.to_string())?;
                    let carried_commit = runner.text(
                        &previous.path,
                        &[
                            "commit-tree",
                            &carried_tree,
                            "-p",
                            &branch_tip,
                            "-F",
                            &retry_git_message_path(&message_path)?,
                        ],
                    )?;
                    runner.promote_objects()?;
                    runner.mutate(
                        &previous.path,
                        &[
                            "update-ref",
                            &format!("refs/heads/{}", previous.branch),
                            &carried_commit,
                            &branch_tip,
                        ],
                    )?;
                    Ok(carried_commit)
                })();

                match carry_result {
                    Ok(carried_commit) => {
                        let carried = Carried::HeldBack {
                            files: overlapping_files.clone(),
                            reason: format!(
                                "held back overlapping files: {held_back_list}; carried disjoint files: {}",
                                disjoint_files.join(", ")
                            ),
                        };
                        (carried_commit, carried)
                    }
                    Err(_) => {
                        let carried = Carried::HeldBack {
                            files: preserve_files.into_iter().collect(),
                            reason: format!("held back overlapping files: {held_back_list}"),
                        };
                        (branch_tip.clone(), carried)
                    }
                }
            } else {
                let carried = Carried::HeldBack {
                    files: overlapping_files.clone(),
                    reason: format!(
                        "all modified files overlap with newer commits: {held_back_list}"
                    ),
                };
                (branch_tip.clone(), carried)
            };

            let notice = format!(
                "Branch tip moved since previous attempt (to {branch_tip}); held back uncommitted changes to {held_back_list}. Preserved copy at {reclaimed_ref}."
            );
            runner.install_index()?;
            Ok(FreezeCheckoutResult {
                tip,
                reclaimed_tip: preserve_commit,
                held_back_notice: Some(notice),
                carried,
            })
        } else {
            // Modified files are disjoint: attempt to carry the preserved changes onto the newer branch tip using Git's merge-tree.
            let merge_args = [
                "merge-tree",
                "--write-tree",
                &format!("--merge-base={merge_base}"),
                &branch_tip,
                &preserve_commit,
            ];
            let merge_clean = runner
                .run(
                    &previous.path,
                    &merge_args
                        .iter()
                        .map(std::ffi::OsStr::new)
                        .collect::<Vec<_>>(),
                    false,
                )
                .ok()
                .and_then(|output| {
                    let first_line = String::from_utf8_lossy(&output)
                        .lines()
                        .next()
                        .unwrap_or("")
                        .trim()
                        .to_string();
                    if is_full_sha(&first_line) {
                        Some(first_line)
                    } else {
                        None
                    }
                });

            if let Some(merged_tree) = merge_clean {
                let details = format!(
                    "Preserved uncommitted changes carried onto moved branch tip {branch_tip}\nSkipped files (left on disk in {}):\n{}",
                    previous.path,
                    skipped_preservation_report(&skipped, "\n")
                );
                let message = with_worker_coauthors(
                    preservation_commit_message(task_id, mode.reason(), Some(&details)),
                    &coauthors,
                );
                let message_path = runner
                    .scratch
                    .as_ref()
                    .expect("isolated retry")
                    .join("message-carried");
                crate::tracked_io::write(
                    prefrontal_core::write_ledger::Domain::PreservationGit,
                    "",
                    &message_path,
                    message,
                )
                .map_err(|error| error.to_string())?;
                let carried_commit = runner.text(
                    &previous.path,
                    &[
                        "commit-tree",
                        &merged_tree,
                        "-p",
                        &branch_tip,
                        "-F",
                        &retry_git_message_path(&message_path)?,
                    ],
                )?;
                runner.promote_objects()?;
                runner.mutate(
                    &previous.path,
                    &[
                        "update-ref",
                        &format!("refs/heads/{}", previous.branch),
                        &carried_commit,
                        &branch_tip,
                    ],
                )?;
                runner.install_index()?;
                Ok(FreezeCheckoutResult {
                    tip: carried_commit.clone(),
                    reclaimed_tip: carried_commit,
                    held_back_notice: None,
                    carried: Carried::All,
                })
            } else {
                let reclaimed_ref = reclaimed_delivery_ref(task_id);
                let held_files: Vec<String> = preserve_files.into_iter().collect();
                let notice = format!(
                    "Branch tip moved since previous attempt (to {branch_tip}); preserved changes could not be cleanly merged onto the new tip. Preserved copy at {reclaimed_ref}."
                );
                runner.install_index()?;
                Ok(FreezeCheckoutResult {
                    tip: branch_tip,
                    reclaimed_tip: preserve_commit,
                    held_back_notice: Some(notice),
                    carried: Carried::HeldBack {
                        files: held_files,
                        reason: "preserved changes could not be cleanly merged onto the new tip"
                            .into(),
                    },
                })
            }
        }
    }
}

/// The result of freezing a cancelled or discarded task's checkout before removal.
#[derive(Debug)]
pub struct CancelPreservation {
    /// The task branch tip after the freeze.
    pub tip: String,
    /// The branch tip before the freeze; equal to `tip` when there was nothing to commit.
    pub previous_tip: String,
}

/// Before an owner cancel, discard, or release removes a task checkout and deletes its branch,
/// commit tracked edits and nonignored untracked files onto the task branch. Recording its tip
/// in `refs/alfonso/reclaimed/<task>` before branch deletion keeps that work reachable.
///
/// Meaningful ignored files, files over the size cap, and databases block removal instead.
pub fn preserve_cancelled_worktree(
    worktree: &TaskWorktree,
    task_id: &str,
    control: &RetryPreservationControl,
) -> Result<CancelPreservation, String> {
    let _attribution = crate::tracked_io::scope(task_id);
    let _git = crate::git_policy::worker::task_scope(worktree, task_id)?;
    let mut runner = RetryGit {
        control,
        scratch: None,
        objects: None,
        index_lock: None,
    };
    let common = |directory: &str| -> Result<PathBuf, String> {
        let raw = runner.text(
            directory,
            &["rev-parse", "--path-format=absolute", "--git-common-dir"],
        )?;
        std::fs::canonicalize(raw).map_err(|error| error.to_string())
    };
    if common(&worktree.path)? != common(&worktree.repo_root)? {
        return Err("task checkout belongs to a different Git repository than its record".into());
    }
    if runner.text(&worktree.path, &["symbolic-ref", "--short", "HEAD"])? != worktree.branch {
        return Err(format!(
            "task checkout is no longer on its recorded task branch {}",
            worktree.branch
        ));
    }
    let previous_tip = runner.text(&worktree.path, &["rev-parse", "--verify", "HEAD^{commit}"])?;
    let res = freeze_checkout_onto_branch(&mut runner, worktree, task_id, CheckoutFreeze::Cancel)?;
    Ok(CancelPreservation {
        tip: res.tip,
        previous_tip,
    })
}

/// Build the deterministic worktree record without running `git worktree add`. This keeps the
/// base resolution, the uncommitted-entry listing, and the inspectable task row synchronous while
/// deferring the expensive filesystem work to the bounded launch-start window.
///
/// Worktrees can no longer be turned off, so this always returns `Some`; the `Option` is kept
/// for the many callers written when they could be.
pub fn plan_task_worktree(
    config: &WorktreesConfig,
    task_id: &str,
    description: &str,
    parent_directory: &str,
) -> Result<Option<TaskWorktree>, WorktreeError> {
    plan_task_worktree_from_ref(config, task_id, description, parent_directory, None)
}

/// Plan a task worktree from an optional named ref, resolving it to an immutable commit now.
pub fn plan_task_worktree_from_ref(
    config: &WorktreesConfig,
    task_id: &str,
    description: &str,
    parent_directory: &str,
    base_ref: Option<String>,
) -> Result<Option<TaskWorktree>, WorktreeError> {
    plan_task_worktree_with_base_notice(config, task_id, description, parent_directory, base_ref)
        .map(|(worktree, _)| Some(worktree))
}

/// Keep the implicit-base launch notice separate from the persisted worktree record.
pub fn plan_task_worktree_with_base_notice(
    config: &WorktreesConfig,
    task_id: &str,
    description: &str,
    parent_directory: &str,
    base_ref: Option<String>,
) -> Result<(TaskWorktree, Option<String>), WorktreeError> {
    let repo_root = repository_ref::launch_repository(parent_directory)?;
    let (base_sha, base_notice) = match base_ref.as_deref() {
        Some(reference) => (resolve_task_base_sha(&repo_root, Some(reference))?, None),
        None => resolve_default_task_base(&repo_root)?,
    };

    // The worktree is cut from `base_sha`, so the parent's uncommitted files never
    // reach the worker. A launch that does not name its base is pinned to a commit and
    // proceeds even when the checkout is dirty: refusing it held every parallel
    // launch behind unrelated dirt (a `Cargo.lock` rewritten by a running test
    // gate, an operator's in-progress edits). Instead the planned worktree carries
    // the uncommitted paths so the launch reply can name what the worker will not
    // see, and the caller can cancel if the worker needed any of it. A launch that
    // names its base ref chose its content explicitly, so nothing is listed.
    let uncommitted_parent_entries = if base_ref.is_none() {
        repository_dirty_paths(&repo_root)?
    } else {
        Vec::new()
    };

    let root = resolve_worktree_root(&config.root, &repo_root)?;
    let repo_key = sha256_hex16(&repo_root);
    let branch = format!("alfonso/task/{task_id}-{}", slugify(description));
    let worktree_path = root.join(&repo_key).join(task_id);

    Ok((
        TaskWorktree::new(
            worktree_path.to_string_lossy().to_string(),
            branch,
            base_sha,
            repo_root.clone(),
            config.hydrate_enabled_for(&repo_root),
            true,
            uncommitted_parent_entries,
        ),
        base_notice,
    ))
}

/// Paths of the dirty entries that change auditable repository bytes, in `git status` order.
/// Alfonso's `.cortexkit/` artifacts are module-owned coordination files and are never listed.
/// A rename or copy is listed by its new path, the one missing from the committed base.
pub fn repository_dirty_paths(directory: &str) -> Result<Vec<String>, WorktreeError> {
    Ok(repository_dirty_entries_except(directory, &[])?
        .into_iter()
        .filter_map(|entry| entry.paths.into_iter().next())
        .collect())
}

/// Return dirty entries not explicitly frozen into an evidence snapshot.
pub fn repository_dirty_status_except(
    directory: &str,
    allowed_evidence_paths: &[String],
) -> Result<Option<String>, WorktreeError> {
    let blocking = repository_dirty_entries_except(directory, allowed_evidence_paths)?
        .into_iter()
        .map(|entry| format!("{} {}", entry.code, entry.paths.join(" -> ")))
        .collect::<Vec<_>>();
    Ok((!blocking.is_empty()).then(|| blocking.join("\n")))
}

/// Return every path outside `.cortexkit/` and the frozen evidence includes.
/// A rename or copy can name two paths; only uncovered paths belong in a refusal.
pub fn repository_dirty_paths_except(
    directory: &str,
    allowed_evidence_paths: &[String],
) -> Result<Vec<String>, WorktreeError> {
    Ok(
        repository_dirty_entries_except(directory, allowed_evidence_paths)?
            .into_iter()
            .flat_map(|entry| entry.paths)
            .collect(),
    )
}

/// The porcelain entries behind `repository_dirty_status_except`: everything dirty except
/// `.cortexkit/` content and the explicitly allowed evidence paths.
fn repository_dirty_entries_except(
    directory: &str,
    allowed_evidence_paths: &[String],
) -> Result<Vec<PorcelainEntry>, WorktreeError> {
    let repo_root =
        git(directory, &["rev-parse", "--show-toplevel"]).map_err(WorktreeError::Git)?;
    let root = Path::new(&repo_root);
    let allowed = normalized_evidence_paths(root, allowed_evidence_paths);
    // NUL-delimited porcelain read RAW: the shared `git` helper trims stdout, which eats the
    // leading index-status space of an unstaged first entry (` M draft.md` -> `M draft.md`) and
    // a fixed-offset parse then loses the path's first byte.
    let output = git_raw(
        &repo_root,
        &["status", "--porcelain=v1", "-z", "--untracked-files=all"],
    )
    .map_err(|refusal| WorktreeError::Git(refusal.message))?;
    if !output.status.success() {
        return Err(WorktreeError::Git(git_failure(&output)));
    }
    let status = String::from_utf8_lossy(&output.stdout).into_owned();
    Ok(porcelain_z_entries(&status)
        .into_iter()
        .filter_map(|mut entry| {
            // Renames can name both an included path and an uncovered path. Keep only the
            // uncovered side so a refusal never asks the caller to include evidence it already froze.
            entry
                .paths
                .retain(|path| !dirty_path_is_exempt(path, &allowed));
            (!entry.paths.is_empty()).then_some(entry)
        })
        .collect())
}

fn normalized_evidence_paths(root: &Path, requested_paths: &[String]) -> Vec<String> {
    requested_paths
        .iter()
        .filter_map(|requested| {
            let path = Path::new(requested);
            let relative = if path.is_absolute() {
                path.strip_prefix(root).ok()?
            } else {
                path
            };
            Some(
                git_relative_key(&relative.to_string_lossy())
                    .trim_start_matches("./")
                    .to_owned(),
            )
        })
        .collect()
}

fn dirty_path_is_exempt(path: &str, allowed: &[String]) -> bool {
    path == ".cortexkit"
        || path.starts_with(".cortexkit/")
        || allowed.iter().any(|allowed| {
            path == allowed
                || path
                    .strip_prefix(allowed)
                    .is_some_and(|suffix| suffix.starts_with('/'))
        })
}

/// One `git status --porcelain=v1 -z` record: the two-column code and the path(s) it names
/// (a rename or copy carries the new path then the original as a second NUL record).
pub struct PorcelainEntry {
    pub code: String,
    pub paths: Vec<String>,
}

#[derive(Clone, Copy)]
enum PorcelainRenameColumns {
    Index,
    Either,
}

struct PorcelainZRecord<'a> {
    record: &'a [u8],
    has_original_path: bool,
    original_path: Option<&'a [u8]>,
}

impl<'a> PorcelainZRecord<'a> {
    fn code(&self) -> Option<&'a [u8]> {
        self.record.get(..2)
    }

    fn path(&self) -> &'a [u8] {
        self.record.get(3..).unwrap_or_default()
    }

    fn text_code(&self) -> Option<&'a str> {
        std::str::from_utf8(self.code()?).ok()
    }

    fn text_path(&self) -> &'a str {
        std::str::from_utf8(self.path()).unwrap_or_default()
    }
}

/// Walk raw status records without decoding paths. A rename or copy's destination and source
/// stay paired, even when a caller only reports the destination. Text readers historically
/// recognize index-column renames; preparation also recognizes worktree-column renames.
fn porcelain_z_records(
    status: &[u8],
    rename_columns: PorcelainRenameColumns,
) -> impl Iterator<Item = PorcelainZRecord<'_>> {
    let mut records = status.split(|byte| *byte == 0).filter(|r| !r.is_empty());
    std::iter::from_fn(move || {
        let record = records.next()?;
        let columns = match rename_columns {
            PorcelainRenameColumns::Index => record.get(..1),
            PorcelainRenameColumns::Either => record.get(..2),
        }
        .unwrap_or_default();
        let has_original_path = columns.iter().any(|c| matches!(c, b'R' | b'C'));
        let original_path = if has_original_path {
            records.next()
        } else {
            None
        };
        Some(PorcelainZRecord {
            record,
            has_original_path,
            original_path,
        })
    })
}

/// Keep both paths of a rename or copy so exemptions cannot hide an uncovered path.
pub fn porcelain_z_entries(status: &str) -> Vec<PorcelainEntry> {
    let mut entries = Vec::new();
    for record in porcelain_z_records(status.as_bytes(), PorcelainRenameColumns::Index) {
        let Some(code) = record.text_code() else {
            continue;
        };
        let mut paths = vec![record.text_path().to_string()];
        if let Some(original) = record.original_path {
            paths.push(std::str::from_utf8(original).unwrap().to_string());
        }
        entries.push(PorcelainEntry {
            code: code.to_string(),
            paths,
        });
    }
    entries
}

fn evidence_worktree_record(
    config: &WorktreesConfig,
    consult_id: &str,
    parent_directory: &str,
    evidence_head_sha: &str,
) -> Result<EvidenceWorktree, WorktreeError> {
    let repo_root =
        git(parent_directory, &["rev-parse", "--show-toplevel"]).map_err(WorktreeError::Git)?;
    let head_sha = resolve_task_base_sha(&repo_root, Some(evidence_head_sha))?;
    let root = resolve_worktree_root(&config.root, &repo_root)?;
    let repo_key = sha256_hex16(&repo_root);
    let snapshot_key = sha256_hex16(&format!("{consult_id}:{head_sha}"));
    let path = root
        .join(repo_key)
        .join(format!("evidence-{}-{snapshot_key}", slugify(consult_id)));
    Ok(EvidenceWorktree {
        path: path.to_string_lossy().into_owned(),
        repo_root,
        head_sha,
    })
}

/// Run `create` while holding a process-wide lock for one evidence checkout
/// path. Two drives can reach the same missing checkout at once (a kicked pump
/// pass and a reader of the same consult); without the lock both run
/// `git worktree add` and the loser fails with "already exists", and a reader
/// could see the checkout before its frozen include bytes are written.
pub fn with_evidence_worktree_lock<T>(path: &str, create: impl FnOnce() -> T) -> T {
    let lock = evidence_path_locks()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(path.to_string())
        .or_default()
        .clone();
    // Declared before the guard so the guard is released first and the lease
    // then retires the map entry, also when `create` panics.
    let lease = EvidencePathLease { path, lock };
    let _held = lease
        .lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    create()
}

type EvidencePathLocks = std::collections::HashMap<String, std::sync::Arc<Mutex<()>>>;

/// One lock per evidence checkout path, present only while some caller holds
/// or waits for it; otherwise each consult's path would stay in memory for the
/// life of the process.
fn evidence_path_locks() -> &'static Mutex<EvidencePathLocks> {
    static LOCKS: OnceLock<Mutex<EvidencePathLocks>> = OnceLock::new();
    LOCKS.get_or_init(|| Mutex::new(EvidencePathLocks::new()))
}

struct EvidencePathLease<'a> {
    path: &'a str,
    lock: std::sync::Arc<Mutex<()>>,
}

impl Drop for EvidencePathLease<'_> {
    fn drop(&mut self) {
        // Every clone of an entry's Arc is taken while the map lock is held, so
        // under that same lock a count of two (the map's copy and this lease's)
        // means nobody else holds or waits for this path. Removing the entry then
        // cannot split callers across two different locks.
        let mut locks = evidence_path_locks()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let idle = std::sync::Arc::strong_count(&self.lock) == 2
            && locks
                .get(self.path)
                .is_some_and(|entry| std::sync::Arc::ptr_eq(entry, &self.lock));
        if idle {
            locks.remove(self.path);
        }
    }
}

#[cfg(test)]
fn evidence_path_lock_held_for_test(path: &str) -> bool {
    evidence_path_locks()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains_key(path)
}

pub fn evidence_worktree_path(
    config: &WorktreesConfig,
    consult_id: &str,
    parent_directory: &str,
    evidence_head_sha: &str,
) -> Result<String, WorktreeError> {
    evidence_worktree_record(config, consult_id, parent_directory, evidence_head_sha)
        .map(|worktree| worktree.path)
}

/// Reclaim the deterministic evidence checkout with the same sibling marker contract as task trees.
pub fn reclaim_evidence_worktree(
    config: &WorktreesConfig,
    consult_id: &str,
    parent_directory: &str,
    evidence_head_sha: &str,
) -> WorktreeRemovalResult {
    let worktree =
        match evidence_worktree_record(config, consult_id, parent_directory, evidence_head_sha) {
            Ok(worktree) => worktree,
            Err(error) => {
                return WorktreeRemovalResult {
                    removed: false,
                    branch_deleted: false,
                    error: Some(error.to_string()),
                };
            }
        };
    remove_task_worktree(
        &TaskWorktree::new(
            worktree.path,
            format!("detached@{}", &worktree.head_sha[..12]),
            worktree.head_sha,
            worktree.repo_root,
            false,
            false,
            Vec::new(),
        ),
        false,
    )
}

#[cfg(any(test, feature = "test-support"))]
static EVIDENCE_WORKTREE_FAILURE: Mutex<Option<(String, String)>> = Mutex::new(None);

#[cfg(any(test, feature = "test-support"))]
pub fn set_evidence_worktree_failure_for_test(consult_id: Option<&str>, message: Option<&str>) {
    *EVIDENCE_WORKTREE_FAILURE
        .lock()
        .expect("evidence worktree failure hook poisoned") = consult_id
        .zip(message)
        .map(|(consult_id, message)| (consult_id.to_string(), message.to_string()));
}

/// Materialize a previously planned task worktree. This is the expensive part of launch
/// (`git worktree add` plus parent-directory config injection), so callers run it on the
/// blocking pool after the task row is durable.
pub fn materialize_task_worktree(
    config: &WorktreesConfig,
    mut worktree: TaskWorktree,
) -> Result<TaskWorktree, WorktreeError> {
    let _attribution = crate::tracked_io::scope(worktree.project_id_hint.as_deref().unwrap_or(""));
    secure_worktree_parent(Path::new(&worktree.path))?;
    if !worktree.pending_create {
        worktree.bind_git_and_protect()?;
        ensure_worktree_build_budget(&worktree, config).map_err(WorktreeError::Io)?;
        return Ok(worktree);
    }

    let worktree_path = PathBuf::from(&worktree.path);
    let path_present = worktree_path
        .try_exists()
        .map_err(|e| WorktreeError::Io(format!("cannot inspect planned worktree path: {e}")))?;
    if path_present {
        let has_git = worktree_path.join(".git").try_exists().map_err(|e| {
            WorktreeError::Io(format!("cannot inspect planned worktree metadata: {e}"))
        })?;
        if has_git {
            // Invalid metadata or a different branch is not proof of expendable
            // partial output. Preserve the collision for manual inspection.
            validate_existing_task_worktree(&worktree)
                .map_err(WorktreeError::InvalidExistingPath)?;
            let _operation = checkout_lock::repair_pending_checkout(&worktree)?;
            worktree.bind_git_and_protect()?;
            exclude_from_time_machine(&worktree.path);
            ensure_worktree_build_budget(&worktree, config).map_err(WorktreeError::Io)?;
            worktree.pending_create = false;
            return Ok(worktree);
        } else {
            return Err(WorktreeError::Io(format!(
                "planned worktree path already exists but is not a git worktree: {}",
                worktree.path
            )));
        }
    }
    // A crash can land the branch creation before the path becomes usable. Prune any stale
    // registration, then reuse that branch rather than retrying `worktree add -b` and failing.
    remove_hydration_manifest(&worktree.path);
    let _ = git(&worktree.repo_root, &["worktree", "prune"]);
    if let Some(parent) = worktree_path.parent() {
        secure_worktree_parent(&worktree_path)?;
        maybe_write_worktree_cargo_config(&worktree.repo_root, parent);
    }
    let branch_ref = format!("refs/heads/{}", worktree.branch);
    let branch_exists = git(
        &worktree.repo_root,
        &["show-ref", "--verify", "--quiet", &branch_ref],
    )
    .is_ok();
    let add_result = if branch_exists {
        if let Some(owner) = registered_branch_owner(&worktree.repo_root, &worktree.branch)
            .map_err(WorktreeError::Git)?
        {
            return Err(WorktreeError::Git(format!(
                "target task branch {} is held by live worktree {owner}",
                worktree.branch
            )));
        }
        // A branch whose HEAD exactly matches the recorded checkout tip is the only safe recovery case
        // for a ref created before worktree registration. A descendant or unrelated SHA could contain
        // another task's work, so the caller must preserve it for quarantine instead of reusing it.
        if branch_head_sha(&worktree.repo_root, &worktree.branch).as_deref()
            != Some(worktree.checkout_sha())
        {
            return Err(WorktreeError::Git(format!(
                "target task branch {} exists at an unexpected SHA; recovery must quarantine it",
                worktree.branch
            )));
        }
        git_commands::add(&worktree.repo_root, &worktree.path, &[], &worktree.branch)
    } else {
        git_commands::add(
            &worktree.repo_root,
            &worktree.path,
            &["-b", &worktree.branch],
            worktree.checkout_sha(),
        )
    };
    add_result?;
    worktree.seal_new_git_metadata()?;
    validate_existing_task_worktree(&worktree).map_err(WorktreeError::InvalidExistingPath)?;
    worktree.bind_git_and_protect()?;
    exclude_from_time_machine(&worktree.path);
    ensure_worktree_build_budget(&worktree, config).map_err(WorktreeError::Io)?;
    worktree.pending_create = false;
    Ok(worktree)
}

/// Create a pool directory with `git worktree add --no-checkout`, then check out explicitly. This
/// leaves a clear persisted boundary: a crash before checkout produces a registered but unusable
/// slot, which the recovery routine can inspect instead of treating it as ready.
pub fn materialize_pool_worktree(
    repo_root: &str,
    path: &str,
    branch: &str,
    base_sha: &str,
) -> Result<(), WorktreeError> {
    let path = Path::new(path);
    secure_worktree_parent(path)?;
    if path.exists() {
        let existing = TaskWorktree::new(
            path.to_string_lossy().into_owned(),
            branch.to_string(),
            base_sha.to_string(),
            repo_root.to_string(),
            false,
            false,
            Vec::new(),
        );
        // An existing registered pool path may be left behind by a cancelled occupant. Validate
        // ownership before mutating it, then restore the declared pool base and remove residue
        // except prerequisite caches, whose manifest fingerprint is checked before publication.
        validate_existing_task_worktree(&existing).map_err(WorktreeError::InvalidExistingPath)?;
        let path_string = path.to_string_lossy();
        let operation =
            checkout_lock::CheckoutOperation::claim(&path_string).map_err(WorktreeError::Git)?;
        operation
            .is_initializing(repo_root)
            .map_err(WorktreeError::InvalidExistingPath)?;
        let (id, _git) = pool_binding(repo_root, &path_string, base_sha)?;
        ensure_registered_push_protection(repo_root, &path_string, Some(&id))?;
        git(path_string.as_ref(), &["reset", "--hard", base_sha]).map_err(WorktreeError::Git)?;
        git(
            path_string.as_ref(),
            &["clean", "-fdx", "-e", "node_modules/", "-e", "dist/"],
        )
        .map(|_| ())
        .map_err(WorktreeError::Git)?;
        validate_existing_task_worktree(&existing).map_err(WorktreeError::InvalidExistingPath)?;
        operation
            .unlock_initializing(repo_root, &path_string)
            .map_err(WorktreeError::Git)?;
        if let Some(parent) = path.parent() {
            ensure_sibling_links(repo_root, parent);
        }
        return Ok(());
    }
    let _ = git(repo_root, &["worktree", "prune"]);
    if let Some(parent) = path.parent() {
        secure_worktree_parent(path)?;
        maybe_write_worktree_cargo_config(repo_root, parent);
    }
    git_commands::add(
        repo_root,
        path.to_string_lossy().as_ref(),
        &["--no-checkout", "-b", branch],
        base_sha,
    )?;
    let (id, _git) = pool_binding(repo_root, &path.to_string_lossy(), base_sha)?;
    seal_git_metadata(&crate::git_policy::worker::current(path).expect("pool binding installed"))
        .map_err(WorktreeError::Git)?;
    ensure_registered_push_protection(repo_root, &path.to_string_lossy(), Some(&id))?;
    git(
        path.to_string_lossy().as_ref(),
        &["checkout", "--force", branch],
    )
    .map_err(WorktreeError::Git)?;
    if let Some(worktree_parent) = path.parent() {
        ensure_sibling_links(repo_root, worktree_parent);
    }
    let record = TaskWorktree::new(
        path.to_string_lossy().into_owned(),
        branch.to_string(),
        base_sha.to_string(),
        repo_root.to_string(),
        false,
        false,
        Vec::new(),
    );
    validate_existing_task_worktree(&record).map_err(WorktreeError::InvalidExistingPath)
}

pub fn restore_pool_worktree(
    repo_root: &str,
    path: &str,
    pool_branch: &str,
    expected_sha: &str,
) -> Result<(), WorktreeError> {
    let (id, _git) = pool_binding(repo_root, path, expected_sha)?;
    if !registered_worktree_on_branch_at(repo_root, path, pool_branch, expected_sha) {
        return Err(WorktreeError::InvalidExistingPath(format!(
            "pool path {path} is not registered on {pool_branch}"
        )));
    }
    ensure_registered_push_protection(repo_root, path, Some(&id))?;
    git(path, &["reset", "--hard", expected_sha]).map_err(WorktreeError::Git)?;
    git(
        path,
        &["clean", "-fdx", "-e", "node_modules/", "-e", "dist/"],
    )
    .map(|_| ())
    .map_err(WorktreeError::Git)
}

/// Check the pinned commit tree rather than the caller's mutable filesystem.
pub fn repository_tree_path_exists(
    repo_root: &str,
    commit: &str,
    relative_path: &str,
) -> Result<bool, WorktreeError> {
    // A missing path is an empty successful listing; an invalid tree remains an error.
    git(
        repo_root,
        &[
            "--literal-pathspecs",
            "ls-tree",
            "-z",
            commit,
            "--",
            relative_path,
        ],
    )
    .map(|listing| !listing.is_empty())
    .map_err(WorktreeError::Git)
}

/// The bytes a checkout of `commit` would place at `relative_path`, read from the
/// object store without materializing a checkout. `--filters` applies the same
/// smudge and line-ending conversion a checkout applies. Returns None when the
/// path is absent or is not a regular file (a directory, a submodule, a symlink).
pub fn repository_tree_file_bytes(
    repo_root: &str,
    commit: &str,
    relative_path: &str,
) -> Result<Option<Vec<u8>>, WorktreeError> {
    let entry =
        git(repo_root, &["ls-tree", commit, "--", relative_path]).map_err(WorktreeError::Git)?;
    // One entry: "<mode> <type> <object>\t<path>". Regular files are mode 100644
    // or 100755; 120000 is a symlink and 160000 a submodule.
    let regular_file = entry.lines().count() == 1
        && entry
            .split_whitespace()
            .next()
            .is_some_and(|mode| mode == "100644" || mode == "100755");
    if !regular_file {
        return Ok(None);
    }
    let mut command = crate::git_policy::operation_command(
        Path::new(repo_root),
        "git".as_ref(),
        "cat-file".as_ref(),
    )
    .map_err(WorktreeError::Git)?;
    command.args([
        "cat-file",
        "--filters",
        &format!("{commit}:{relative_path}"),
    ]);
    let output = run_core_git(command, None, Instant::now() + CORE_GIT_TIMEOUT)
        .map_err(WorktreeError::Git)?;
    if !output.status.success() {
        return Err(WorktreeError::Git(
            String::from_utf8_lossy(&output.stderr).trim().to_string(),
        ));
    }
    Ok(Some(output.stdout))
}

pub fn changed_paths_between(
    repo_root: &str,
    from_sha: &str,
    to_sha: &str,
) -> Result<BTreeSet<String>, WorktreeError> {
    let range = format!("{from_sha}..{to_sha}");
    // Rename detection would print only the destination of a renamed file, so a
    // cited source path that no longer exists at HEAD would read as unchanged.
    // Reporting the rename as a deletion plus an addition keeps the old path in
    // the set that evidence drift intersects with its citations. The NUL-
    // delimited form is required as well: without it git prints non-ASCII and
    // special-character names as quoted octal ("s\303\266z.rs"), which never
    // equals the literal path an evidence citation carries. Read raw bytes so
    // significant whitespace in names is preserved.
    note_git_command(repo_root, &["diff"]);
    let mut command =
        crate::git_policy::operation_command(Path::new(repo_root), "git".as_ref(), "diff".as_ref())
            .map_err(WorktreeError::Git)?;
    command.args([
        "diff",
        "--no-ext-diff",
        "--no-textconv",
        "--name-only",
        "--no-renames",
        "-z",
        &range,
    ]);
    let output = run_core_git(command, None, Instant::now() + CORE_GIT_TIMEOUT)
        .map_err(WorktreeError::Git)?;
    if !output.status.success() {
        return Err(WorktreeError::Git(
            String::from_utf8_lossy(&output.stderr).trim().to_string(),
        ));
    }
    Ok(output
        .stdout
        .split(|byte| *byte == 0)
        .filter(|path| !path.is_empty())
        .map(|path| String::from_utf8_lossy(path).into_owned())
        .collect())
}

pub fn pool_path_prefix(
    config: &WorktreesConfig,
    repo_root: &str,
) -> Result<PathBuf, WorktreeError> {
    Ok(resolve_worktree_root(&config.root, repo_root)?.join(sha256_hex16(repo_root)))
}

/// Create the shared worktree container and its repository-hash directory as
/// owner-only. The checkout created below that directory keeps Git's ordinary
/// file and directory modes; access is restricted by these two ancestors.
pub fn private_worktree_container(root: &Path, repository_hash: &str) -> std::io::Result<PathBuf> {
    crate::private_state::create_private_dir(root)?;
    let container = root.join(repository_hash);
    crate::private_state::create_private_dir(&container)?;
    Ok(container)
}

fn secure_worktree_parent(worktree_path: &Path) -> Result<PathBuf, WorktreeError> {
    let parent = worktree_path
        .parent()
        .ok_or_else(|| WorktreeError::Io("worktree path has no hashed container".to_string()))?;
    let Some(hash) = parent.file_name().and_then(|name| name.to_str()) else {
        return Err(WorktreeError::Io(
            "worktree container has no valid repository hash".to_string(),
        ));
    };
    if hash.len() == 16 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        let root = parent.parent().ok_or_else(|| {
            WorktreeError::Io("worktree container has no parent root".to_string())
        })?;
        private_worktree_container(root, hash).map_err(|error| WorktreeError::Io(error.to_string()))
    } else {
        // Explicit non-default worktree layouts predate the hash container. Keep
        // their existing creation behavior without tightening an unrelated parent.
        std::fs::create_dir_all(parent).map_err(|error| WorktreeError::Io(error.to_string()))?;
        Ok(parent.to_path_buf())
    }
}

/// A missing checkout is different from one that Git cannot currently inspect.
/// Only ENOENT is sufficient evidence that the repository root was removed.
pub fn pool_repo_root_is_missing(repo_root: &str) -> bool {
    matches!(
        std::fs::metadata(repo_root),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    )
}

/// Reclaim a pool directory after its repository has been removed. Pool slots
/// live directly under the configured, repository-hashed container; validate
/// that boundary before writing a marker or removing any directory.
pub fn remove_missing_repo_pool_slot(
    config: &WorktreesConfig,
    repo_root: &str,
    path: &str,
    branch: &str,
) -> Result<(), WorktreeError> {
    if !pool_repo_root_is_missing(repo_root) {
        return Err(WorktreeError::Io(
            "repository root is present or could not be inspected".into(),
        ));
    }

    let container = pool_path_prefix(config, repo_root)?;
    let slot_path = Path::new(path);
    let slot_name = slot_path
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| {
            name.strip_prefix("pool-").is_some_and(|ordinal| {
                !ordinal.is_empty() && ordinal.bytes().all(|b| b.is_ascii_digit())
            })
        })
        .ok_or_else(|| WorktreeError::Io("pool slot path has an invalid name".into()))?;
    if slot_path != container.join(slot_name) || slot_path.parent() != Some(container.as_path()) {
        return Err(WorktreeError::Io(
            "pool slot path is outside its configured container".into(),
        ));
    }

    let container_metadata = std::fs::symlink_metadata(&container)
        .map_err(|error| WorktreeError::Io(format!("cannot inspect pool container: {error}")))?;
    if !container_metadata.file_type().is_dir() || container_metadata.file_type().is_symlink() {
        return Err(WorktreeError::Io(
            "pool container is not a directory".into(),
        ));
    }
    let canonical_container = std::fs::canonicalize(&container)
        .map_err(|error| WorktreeError::Io(format!("cannot resolve pool container: {error}")))?;

    match std::fs::symlink_metadata(slot_path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(WorktreeError::Io(format!(
                "cannot inspect pool slot: {error}"
            )));
        }
        Ok(metadata) if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() => {
            return Err(WorktreeError::Io(
                "pool slot is not a real directory".into(),
            ));
        }
        Ok(_) => {}
    }
    let canonical_parent = slot_path
        .parent()
        .and_then(|parent| std::fs::canonicalize(parent).ok())
        .ok_or_else(|| WorktreeError::Io("cannot resolve pool slot parent".into()))?;
    if canonical_parent != canonical_container {
        return Err(WorktreeError::Io(
            "pool slot parent resolved outside its configured container".into(),
        ));
    }

    write_reclaim_marker_before_removal(
        path,
        Some(branch),
        Some(repo_root),
        "retired_pool_slot_reclaim",
    )
    .map_err(WorktreeError::Io)?;

    // A checkout that reappears between classification and removal is not a
    // retired repository. Leave its directory and marker for a later pass.
    if !pool_repo_root_is_missing(repo_root) {
        return Err(WorktreeError::Io(
            "repository root reappeared before pool slot removal".into(),
        ));
    }
    let metadata = std::fs::symlink_metadata(slot_path)
        .map_err(|error| WorktreeError::Io(format!("cannot recheck pool slot: {error}")))?;
    if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
        return Err(WorktreeError::Io("pool slot changed before removal".into()));
    }
    let canonical_parent = slot_path
        .parent()
        .and_then(|parent| std::fs::canonicalize(parent).ok())
        .ok_or_else(|| WorktreeError::Io("cannot recheck pool slot parent".into()))?;
    if canonical_parent != canonical_container {
        return Err(WorktreeError::Io(
            "pool slot parent changed before removal".into(),
        ));
    }
    std::fs::remove_dir_all(slot_path)
        .map_err(|error| WorktreeError::Io(format!("pool slot removal failed: {error}")))?;
    remove_hydration_manifest(path);
    Ok(())
}

pub fn list_pool_branches(repo_root: &str) -> Result<Vec<String>, WorktreeError> {
    #[cfg(any(test, feature = "test-support"))]
    increment_pool_counter(&LIST_POOL_BRANCH_CALLS, repo_root);
    let output = git(
        repo_root,
        &[
            "for-each-ref",
            "--format=%(refname:short)",
            "refs/heads/alfonso/pool/",
        ],
    )
    .map_err(WorktreeError::Git)?;
    Ok(output
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(str::to_string)
        .collect())
}

pub fn branch_head_sha(repo_root: &str, branch: &str) -> Option<String> {
    git(
        repo_root,
        &["rev-parse", "--verify", &format!("refs/heads/{branch}")],
    )
    .ok()
}

/// The newest commit an attempt made itself past its dispatch base (`base_sha`), or `None`
/// when it made none. Commits on the task branch and on the checkout's HEAD both count, since a
/// worker may commit on a detached HEAD. Core's own preservation commits do not: they only
/// snapshot uncommitted edits and are not part of a delivery.
pub fn attempt_commit_past_dispatch_base(
    worktree: &TaskWorktree,
) -> Result<Option<String>, String> {
    let mut tips = Vec::new();
    tips.extend(branch_head_sha(&worktree.repo_root, &worktree.branch));
    if Path::new(&worktree.path).is_dir() {
        let _git = crate::git_policy::worker::task_scope(worktree, &worktree.branch)?;
        if let Ok(head) = git(&worktree.path, &["rev-parse", "--verify", "HEAD"]) {
            tips.push(head);
        }
    }
    if tips.is_empty() {
        return Ok(None);
    }
    let exclude = format!("^{}", worktree.base_sha);
    let mut args = vec!["log", "--format=%H%x1f%s"];
    args.extend(tips.iter().map(String::as_str));
    args.extend([exclude.as_str(), "--"]);
    let log = git(&worktree.repo_root, &args)?;
    Ok(log
        .lines()
        .filter_map(|line| line.split_once('\x1f'))
        .find(|(_, subject)| !is_preservation_commit_subject(subject))
        .map(|(sha, _)| sha.to_string()))
}

/// A planned checkout is not proof that a worker created its branch. Continue only
/// when an attempt left commits or authored edits; unreadable state must not discard work.
pub fn retry_has_saved_work(worktree: &TaskWorktree, task_id: &str) -> Result<bool, String> {
    let _git = crate::git_policy::worker::task_scope_if_present(worktree, task_id)?;
    let mut tips = Vec::new();
    tips.extend(task_branch_tip_for_cleanup(worktree).map_err(|error| error.to_string())?);
    tips.extend(
        optional_commit(&worktree.repo_root, &reclaimed_delivery_ref(task_id))
            .map_err(|error| error.to_string())?,
    );
    if Path::new(&worktree.path).exists() {
        tips.push(git(&worktree.path, &["rev-parse", "--verify", "HEAD"])?);
        if matches!(
            classify_reclaim_dirty_status(&worktree.path, &worktree.repo_root)?,
            WorktreeDirtyClassification::Authored
        ) {
            return Ok(true);
        }
    }
    for tip in tips {
        if !is_ancestor(&worktree.repo_root, &tip, &worktree.base_sha)
            .map_err(|error| error.to_string())?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether `tip` changes no files relative to `base`, that is, both commits name the same
/// tree. Commits between them, if any, are empty or cancel each other out.
pub fn tip_changes_no_files(repo: &str, base: &str, tip: &str) -> Result<bool, String> {
    let tree = |commit: &str| {
        git(
            repo,
            &["rev-parse", "--verify", &format!("{commit}^{{tree}}")],
        )
        .map(|tree| tree.trim().to_owned())
    };
    Ok(tree(base)? == tree(tip)?)
}

/// Distinguish an absent branch from an unreadable repository before destructive cleanup.
pub fn task_branch_tip_for_cleanup(worktree: &TaskWorktree) -> Result<Option<String>, Refusal> {
    let reference = format!("refs/heads/{}", worktree.branch);
    let probe = git_raw(
        &worktree.repo_root,
        &["show-ref", "--verify", "--quiet", &reference],
    )?;
    if probe.status.code() == Some(1) {
        return Ok(None);
    }
    if !probe.status.success() {
        return Err(Refusal::new("branch_tip_unreadable", git_failure(&probe)));
    }
    resolve_commit_ref(&worktree.repo_root, &reference, "task branch tip").map(Some)
}

#[cfg(any(test, feature = "test-support"))]
type PoolCounters = std::sync::Mutex<std::collections::BTreeMap<String, u64>>;
#[cfg(any(test, feature = "test-support"))]
static LIST_POOL_BRANCH_CALLS: PoolCounters =
    std::sync::Mutex::new(std::collections::BTreeMap::new());
#[cfg(any(test, feature = "test-support"))]
static REMOVE_POOL_WORKTREE_CALLS: PoolCounters =
    std::sync::Mutex::new(std::collections::BTreeMap::new());
#[cfg(any(test, feature = "test-support"))]
static REMOVE_POOL_WORKTREE_GIT_LAUNCHES: PoolCounters =
    std::sync::Mutex::new(std::collections::BTreeMap::new());
/// Repository roots whose pool worktree removal fails on purpose. Keyed by root,
/// not a single switch, because tests run in parallel: a process-wide flag set
/// by one test made another test's concurrent removal fail, and a second test
/// clearing it mid-run let the first test's injected failure succeed.
#[cfg(any(test, feature = "test-support"))]
static REMOVE_POOL_WORKTREE_FORCE_ERR_ROOTS: std::sync::Mutex<std::collections::BTreeSet<String>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

#[cfg(any(test, feature = "test-support"))]
fn increment_pool_counter(counter: &PoolCounters, repo_root: &str) {
    *counter
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .entry(repo_root.to_string())
        .or_default() += 1;
}

#[cfg(any(test, feature = "test-support"))]
fn pool_counter_count(counter: &PoolCounters, repo_root: &str) -> u64 {
    *counter
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(repo_root)
        .unwrap_or(&0)
}

#[cfg(any(test, feature = "test-support"))]
fn reset_pool_counter(counter: &PoolCounters, repo_root: &str) {
    counter
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(repo_root);
}

#[cfg(any(test, feature = "test-support"))]
pub fn reset_pool_branch_audit_counter_for_test(repo_root: &str) {
    reset_pool_counter(&LIST_POOL_BRANCH_CALLS, repo_root);
}

#[cfg(any(test, feature = "test-support"))]
pub fn pool_branch_audit_count_for_test(repo_root: &str) -> u64 {
    pool_counter_count(&LIST_POOL_BRANCH_CALLS, repo_root)
}

#[cfg(any(test, feature = "test-support"))]
pub fn reset_pool_cleanup_counters_for_test(repo_root: &str) {
    reset_pool_counter(&REMOVE_POOL_WORKTREE_CALLS, repo_root);
    reset_pool_counter(&REMOVE_POOL_WORKTREE_GIT_LAUNCHES, repo_root);
}

#[cfg(any(test, feature = "test-support"))]
pub fn pool_cleanup_counters_for_test(repo_root: &str) -> (u64, u64) {
    (
        pool_counter_count(&REMOVE_POOL_WORKTREE_CALLS, repo_root),
        pool_counter_count(&REMOVE_POOL_WORKTREE_GIT_LAUNCHES, repo_root),
    )
}

#[cfg(any(test, feature = "test-support"))]
pub fn set_remove_pool_worktree_error_for_test(repo_root: &str, force: bool) {
    let mut roots = REMOVE_POOL_WORKTREE_FORCE_ERR_ROOTS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if force {
        roots.insert(repo_root.to_string());
    } else {
        roots.remove(repo_root);
    }
}

fn pool_cleanup_git(cwd: &str, args: &[&str]) -> Result<String, String> {
    #[cfg(any(test, feature = "test-support"))]
    increment_pool_counter(&REMOVE_POOL_WORKTREE_GIT_LAUNCHES, cwd);
    git(cwd, args)
}

/// Loose and packed refs need no Git process. Reftable repositories delegate the
/// query to Git because their refs are not represented by those files.
fn local_branch_ref_exists(repo_root: &str, branch: &str) -> bool {
    if branch.is_empty() {
        return false;
    }
    let git_dir = Path::new(repo_root).join(".git");
    let git_dir = if git_dir.is_dir() {
        git_dir
    } else if git_dir.is_file() {
        let Ok(text) = std::fs::read_to_string(&git_dir) else {
            return false;
        };
        let Some(rest) = text.lines().find_map(|line| line.strip_prefix("gitdir:")) else {
            return false;
        };
        let dir = Path::new(rest.trim());
        let resolved = if dir.is_absolute() {
            dir.to_path_buf()
        } else {
            Path::new(repo_root).join(dir)
        };
        let commondir = resolved.join("commondir");
        if let Ok(common) = std::fs::read_to_string(commondir) {
            let common_path = Path::new(common.trim());
            if common_path.is_absolute() {
                common_path.to_path_buf()
            } else {
                resolved.join(common_path)
            }
        } else {
            resolved
        }
    } else {
        return false;
    };
    if git_dir.join("reftable").is_dir() {
        // A failed lookup must not silently skip branch cleanup.
        return !local_branch_ref_is_missing(repo_root, branch);
    }
    if git_dir.join("refs/heads").join(branch).is_file() {
        return true;
    }
    let Ok(packed) = std::fs::read_to_string(git_dir.join("packed-refs")) else {
        return false;
    };
    let wanted = format!("refs/heads/{branch}");
    packed.lines().any(|line| {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('^') {
            return false;
        }
        line.split_whitespace().nth(1) == Some(wanted.as_str())
    })
}

pub fn delete_pool_branch(repo_root: &str, branch: &str) -> Result<(), WorktreeError> {
    if branch_head_sha(repo_root, branch).is_some() {
        git(repo_root, &["branch", "-D", branch]).map_err(WorktreeError::Git)?;
    }
    Ok(())
}

/// Whether the path is registered by the parent repository as a worktree on exactly `branch` at
/// `expected_head`. Detached, unregistered, and differently pointed worktrees are all false.
fn registered_branch_owner(repo_root: &str, branch: &str) -> Result<Option<String>, String> {
    let listing = git(repo_root, &["worktree", "list", "--porcelain"])?;
    let mut path = None;
    for line in listing.lines() {
        if let Some(owner) = line.strip_prefix("worktree ") {
            path = Some(owner.to_string());
        }
        if line.strip_prefix("branch refs/heads/") == Some(branch) {
            return Ok(path);
        }
    }
    Ok(None)
}

pub fn registered_worktree_on_branch_at(
    repo_root: &str,
    path: &str,
    branch: &str,
    expected_head: &str,
) -> bool {
    let record = TaskWorktree::new(
        path.to_string(),
        branch.to_string(),
        expected_head.to_string(),
        repo_root.to_string(),
        false,
        false,
        Vec::new(),
    );
    validate_existing_task_worktree(&record).is_ok()
        && read_worktree_head_sha(path).as_deref() == Some(expected_head)
}

/// Check whether the parent repository currently registers this path as any worktree. Unlike
/// `registered_worktree_on_branch_at`, this intentionally does not require a particular branch or
/// commit: the reclaim cadence only needs to distinguish a durable missing registration from an
/// inconclusive Git lookup before deciding whether to stop retrying cleanup.
pub fn is_registered_worktree_path(repo_root: &str, worktree_path: &str) -> Result<bool, String> {
    Ok(registered_worktree_for_path(repo_root, worktree_path)?.is_some())
}

/// Create a fresh task worktree on a new branch off the parent's HEAD. Always returns `Some`,
/// as [`plan_task_worktree`] does. A dirty parent does not refuse: uncommitted paths are listed in
/// `uncommitted_parent_entries` and stay out of the worktree.
/// Hydration is deliberately NOT done here (it runs later off the launch critical path);
/// `hydration_pending` signals the worker must not be prompted until hydration completes.
pub fn create_task_worktree(
    config: &WorktreesConfig,
    task_id: &str,
    description: &str,
    parent_directory: &str,
) -> Result<Option<TaskWorktree>, WorktreeError> {
    match plan_task_worktree(config, task_id, description, parent_directory)? {
        Some(worktree) => materialize_task_worktree(config, worktree).map(Some),
        None => Ok(None),
    }
}

#[derive(Debug)]
struct RegisteredWorktree {
    path: PathBuf,
    branch: Option<String>,
    detached: bool,
}

fn validate_existing_evidence_worktree(worktree: &EvidenceWorktree) -> Result<(), String> {
    let inside = git(&worktree.path, &["rev-parse", "--is-inside-work-tree"])?;
    if inside.trim() != "true" {
        return Err(format!("{} is not a usable git worktree", worktree.path));
    }
    let Some(registered) = registered_worktree_for_path(&worktree.repo_root, &worktree.path)?
    else {
        return Err(format!(
            "{} is not registered as a worktree of {}",
            worktree.path, worktree.repo_root
        ));
    };
    if !registered.detached || registered.branch.is_some() {
        return Err(format!(
            "{} is not the expected detached evidence worktree",
            worktree.path
        ));
    }
    let head = git(&worktree.path, &["rev-parse", "HEAD"])?;
    if head != worktree.head_sha {
        return Err(format!(
            "evidence worktree {} is at {}, expected {}",
            worktree.path, head, worktree.head_sha
        ));
    }
    Ok(())
}

fn validate_existing_task_worktree(worktree: &TaskWorktree) -> Result<(), String> {
    let _git = crate::git_policy::worker::task_scope(worktree, &worktree.branch)?;
    let inside = git_at_checkout_root(
        Path::new(&worktree.path),
        &["rev-parse", "--is-inside-work-tree"],
    )?;
    if inside.trim() != "true" {
        return Err(format!("{} is not a usable git worktree", worktree.path));
    }
    let Some(registered) = registered_worktree_for_path(&worktree.repo_root, &worktree.path)?
    else {
        return Err(format!(
            "{} already exists but is not registered as a git worktree of {}; inspect the directory manually before retrying",
            worktree.path, worktree.repo_root
        ));
    };
    match registered.branch.as_deref() {
        Some(branch) if branch == worktree.branch => Ok(()),
        Some(branch) => Err(format!(
            "{} is registered as branch {branch}, but this task expects {}; inspect the directory manually before retrying",
            worktree.path, worktree.branch
        )),
        None if registered.detached => Err(format!(
            "{} is a registered worktree, but its HEAD is detached; check out {} there or inspect it manually before retrying",
            worktree.path, worktree.branch
        )),
        None => Err(format!(
            "{} is a registered worktree without a branch, but this task expects {}; inspect the directory manually before retrying",
            worktree.path, worktree.branch
        )),
    }
}

fn registered_worktree_for_path(
    repo_root: &str,
    worktree_path: &str,
) -> Result<Option<RegisteredWorktree>, String> {
    if let Some(registered) =
        linked_registration::lookup(repo_root.as_ref(), worktree_path.as_ref())
    {
        return Ok(Some(registered));
    }
    let output = git(repo_root, &["worktree", "list", "--porcelain"])?;
    let target = Path::new(worktree_path);
    let resolved_target = task_checkout::resolved_path(target);
    let matches_target =
        |candidate: &Path| match (&resolved_target, task_checkout::resolved_path(candidate)) {
            (Some(target), Some(candidate)) => *target == candidate,
            _ => target == candidate,
        };
    let mut current: Option<RegisteredWorktree> = None;
    let mut matches = None;

    for line in output.lines().chain(std::iter::once("")) {
        if line.is_empty() || line.starts_with("worktree ") {
            if let Some(record) = current.take() {
                if matches_target(&record.path) {
                    matches = Some(record);
                }
            }
        }
        if let Some(path) = line.strip_prefix("worktree ") {
            current = Some(RegisteredWorktree {
                path: PathBuf::from(path),
                branch: None,
                detached: false,
            });
            continue;
        }
        if let Some(record) = current.as_mut() {
            if let Some(branch) = line.strip_prefix("branch ") {
                record.branch = Some(
                    branch
                        .strip_prefix("refs/heads/")
                        .unwrap_or(branch)
                        .to_string(),
                );
            } else if line == "detached" {
                record.detached = true;
            }
        }
    }
    Ok(matches)
}

// ── hydration ────────────────────────────────────────────────────────────────

mod launch_hydration;
pub(crate) use launch_hydration::{
    continued_doc_notice, copy_launch_attachment, hydration_attached_inputs,
    launch_hydration_notice_with_skips, launch_input_cap_reason, launch_input_growth_reason,
    launch_named_inputs, HYDRATION_ATTACHED_BYTES, LAUNCH_INPUT_TOTAL_CAP,
};
pub use launch_hydration::{
    hydrate_task_context, hydrate_task_context_with_frozen_inputs, hydration_skips_notice,
    launch_hydration_notice, record_hydration_inputs, recorded_frozen_inputs,
    render_hydration_omissions, HydrationOmission, HYDRATION_ATTACHED_INPUTS,
    HYDRATION_CARRIED_INPUTS, HYDRATION_FROZEN_INPUTS, HYDRATION_NAMED_INPUTS,
};
use launch_hydration::{
    is_launch_input_cap_reason, record_hydrated_inspection, record_hydrated_leaf,
    render_hydration_notice,
};
#[cfg(test)]
use launch_hydration::{LAUNCH_INPUT_FILE_CAP, LAUNCH_INPUT_FILE_LIMIT, LAUNCH_INPUT_TOTAL_LIMIT};
/// Heavy hydration step, split out of create so it runs off the launch critical path.
/// Mutates the worktree's hydrated_paths/hydration_errors and clears hydration_pending.
/// Idempotent: the merge-copy skips already-present files.
pub fn hydrate_task_worktree(worktree: &mut TaskWorktree, config: &WorktreesConfig) {
    hydrate_task_worktree_with_remote(
        worktree,
        config,
        crate::remote_workspaces::installed(),
        None,
        ExistingDependencies::MayReplace,
    );
}

const FOLLOW_UP_INPUT_CHANGED: &str =
    "the worker already has its own copy of this file (put there by hand, or edited since it was copied in), so that copy was kept";

mod follow_up_hydration;
pub use follow_up_hydration::{
    hydrate_follow_up_context, hydrate_follow_up_context_checked, FollowUpHydrationError,
};

/// A prepared checkout can outlive its lockfile or package-manager version.
/// Validate dependencies on retry/revival even when ordinary cache hydration
/// is no longer pending; a matching receipt takes the constant-time tree path.
pub fn hydrate_task_dependencies(
    worktree: &mut TaskWorktree,
    config: &WorktreesConfig,
    before_remove: Option<HydrationRemovalHook<'_>>,
    existing: ExistingDependencies,
) -> Result<(), String> {
    let _attribution = crate::tracked_io::scope(worktree.project_id_hint.as_deref().unwrap_or(""));
    if worktree.starts_from_worker_files()
        || !config.hydrate_enabled_for(&worktree.repo_root)
        || config.hydrate_strategy == HydrationStrategy::None
        || !config
            .hydrate_copy
            .iter()
            .any(|path| path == "node_modules")
        || config
            .hydrate_exclude
            .iter()
            .any(|path| path == "node_modules")
    {
        return Ok(());
    }
    worktree.hydration_errors.retain(|line| {
        !node_hydration::is_missing_inputs_notice(line)
            && !line.starts_with("worktree_node_hydration_failed:")
    });
    if let Some(notice) = node_hydration::missing_inputs_notice(Path::new(&worktree.path)) {
        worktree.hydration_errors.push(notice);
        return Ok(());
    }
    let fingerprint = node_hydration::hydrate(worktree, config, before_remove, existing)
        .map_err(|error| format!("worktree_node_hydration_failed: {error}"))?;
    let mut manifest =
        read_hydration_manifest(&worktree.path).unwrap_or_else(|| HydrationManifest {
            version: HYDRATION_MANIFEST_VERSION,
            ..Default::default()
        });
    if manifest.node_modules.as_ref() != Some(&fingerprint) {
        manifest.node_modules = Some(fingerprint);
        manifest
            .ignored_leaves
            .retain(|path| !path.starts_with("node_modules/"));
        write_hydration_manifest(&worktree.path, &manifest)?;
    }
    ensure_hydration_excludes(&worktree.path)
}

/// Recognize the refusal to replace dependencies in a used checkout with an incomplete store.
pub fn is_node_replacement_refusal(error: &str) -> bool {
    error
        .strip_prefix("worktree_node_hydration_failed: ")
        .is_some_and(|rest| rest.starts_with(node_hydration::REPLACEMENT_REFUSED))
}

/// Called with a hydrate root's relative name and absolute path before hydration deletes a
/// partial copy of it to clone afresh. An `Err` keeps the directory and skips that root: the
/// revival path uses it to preserve declared completion artifacts first, and refuses the delete
/// when they could not be saved.
pub type HydrationRemovalHook<'a> = &'a dyn Fn(&str, &Path) -> Result<(), String>;

/// `hydrate_task_worktree` for a revival, where the checkout may hold artifacts the task declared
/// and the worker's processes may still use its dependency tree, which is therefore kept.
pub fn hydrate_task_worktree_preserving(
    worktree: &mut TaskWorktree,
    config: &WorktreesConfig,
    before_remove: HydrationRemovalHook<'_>,
) {
    hydrate_task_worktree_with_remote(
        worktree,
        config,
        crate::remote_workspaces::installed(),
        Some(before_remove),
        ExistingDependencies::Keep,
    );
}

pub fn hydrate_task_worktree_with_remote(
    worktree: &mut TaskWorktree,
    config: &WorktreesConfig,
    remote: Option<&crate::remote_workspaces::RemoteWorkspaces>,
    before_remove: Option<HydrationRemovalHook<'_>>,
    existing: ExistingDependencies,
) {
    let _attribution = crate::tracked_io::scope(worktree.project_id_hint.as_deref().unwrap_or(""));
    let remote = remote
        .filter(|remote| rust_seed::remote_builds_enabled(remote.policy(&worktree.repo_root)));
    if let Some(remote) = remote {
        remote.prepare(worktree);
    }
    if !config.hydrate_enabled_for(&worktree.repo_root) {
        worktree.hydration_pending = false;
        return;
    }
    let mut local = config.clone();
    prepare::exclude_worker_dependencies(worktree, &mut local);
    if remote.is_some() {
        local
            .hydrate_copy
            .retain(|rel| rel != "target" && !rel.starts_with("target/"));
    }
    let (hydrated, errors) = hydrate_worktree_with(
        &worktree.repo_root,
        &worktree.path,
        Some(worktree),
        &local,
        before_remove,
        remote.is_none() && !worktree.starts_from_worker_files(),
        existing,
    );
    worktree.hydrated_paths = hydrated;
    let previous_seeds = worktree
        .hydration_errors
        .iter()
        .filter(|line| {
            rust_hydration::is_notice(line) && line.starts_with("Rust build seed: seeded ")
        })
        .cloned()
        .collect::<Vec<_>>();
    worktree.hydration_errors = errors;
    for receipt in previous_seeds {
        if !worktree.hydration_errors.contains(&receipt) {
            worktree.hydration_errors.push(receipt);
        }
    }
    worktree.hydration_pending = false;
    if let Err(error) = write_cache_markers(&worktree.path, &worktree.hydrated_paths) {
        worktree
            .hydration_errors
            .push(format!("hydration cache markers: {error}"));
    }
}

#[cfg(test)]
fn hydrate_worktree(
    repo_root: &str,
    worktree_path: &str,
    config: &WorktreesConfig,
) -> (Vec<String>, Vec<String>) {
    hydrate_worktree_with(
        repo_root,
        worktree_path,
        None,
        config,
        None,
        true,
        ExistingDependencies::MayReplace,
    )
}

fn hydrate_worktree_with(
    repo_root: &str,
    worktree_path: &str,
    task_worktree: Option<&TaskWorktree>,
    config: &WorktreesConfig,
    before_remove: Option<HydrationRemovalHook<'_>>,
    include_build_output: bool,
    existing: ExistingDependencies,
) -> (Vec<String>, Vec<String>) {
    hydrate_worktree_with_refresh(
        repo_root,
        worktree_path,
        task_worktree,
        config,
        before_remove,
        include_build_output,
        existing,
        None,
        false,
        None,
        &mut || true,
    )
}

fn hydrate_worktree_with_refresh(
    repo_root: &str,
    worktree_path: &str,
    task_worktree: Option<&TaskWorktree>,
    config: &WorktreesConfig,
    before_remove: Option<HydrationRemovalHook<'_>>,
    include_build_output: bool,
    existing: ExistingDependencies,
    mut omissions: Option<&mut Vec<HydrationOmission>>,
    refresh_existing: bool,
    selected_sizes: Option<&BTreeMap<String, u64>>,
    continue_work: &mut dyn FnMut() -> bool,
) -> (Vec<String>, Vec<String>) {
    let translated_repo = prefrontal_core::stored_path::resolve_stored_path(repo_root);
    let translated_worktree = prefrontal_core::stored_path::resolve_stored_path(worktree_path);
    let repo_root = translated_repo.to_string_lossy();
    let worktree_path = translated_worktree.to_string_lossy();
    let repo_root = repo_root.as_ref();
    let worktree_path = worktree_path.as_ref();
    let mut hydrated_paths = Vec::new();
    let mut hydration_errors = Vec::new();
    // Sanitize legacy/inherited pattern files before provenance or setup asks
    // Git to inspect ignores. Config/path queries used by the writer do not
    // load pattern files, so even a 106 MB old section is safe to replace.
    use push_protection::HydrationExcludesCheck::{AfterPass, BeforePass};
    if let Err(error) = launch_hydration::check_hydration_excludes(worktree_path, BeforePass) {
        hydration_errors.push(format!("hydration excludes: {error}"));
        return (hydrated_paths, hydration_errors);
    }
    let pin_parents = selected_sizes.is_some() && !refresh_existing;
    let source_root = match hydration_fs::Root::open(Path::new(repo_root)) {
        Ok(root) => root.with_pinned_parents(pin_parents),
        Err(error) => {
            hydration_errors.push(format!("inspect source checkout root: {error}"));
            return (hydrated_paths, hydration_errors);
        }
    };
    let destination_root = match hydration_fs::Root::open(Path::new(worktree_path)) {
        Ok(root) => root.with_pinned_parents(pin_parents),
        Err(error) => {
            hydration_errors.push(format!("inspect worker checkout root: {error}"));
            return (hydrated_paths, hydration_errors);
        }
    };
    let mut hydration_manifest =
        read_hydration_manifest(worktree_path).unwrap_or_else(|| HydrationManifest {
            version: HYDRATION_MANIFEST_VERSION,
            ..Default::default()
        });
    let mut hydration_manifest_changed = false;
    let mut hydration_provenance_failed = false;
    let translated_exclude = config
        .hydrate_exclude
        .iter()
        .map(|path| {
            git_relative_key(
                &prefrontal_core::stored_path::resolve_stored_path(path).to_string_lossy(),
            )
            .into_owned()
        })
        .collect::<Vec<_>>();
    let exclude: std::collections::HashSet<&String> = translated_exclude.iter().collect();

    // Rust output uses a guarded, bounded CoW-only path below. Other cache
    // hydration may fall back to byte copies; multi-gigabyte targets must not.
    let mut copy_paths = hydration_context::expand_copy_paths(&config.hydrate_copy);
    // Primary build output is never a hydration source, even for non-Rust
    // checkouts or explicitly configured copies. It may live on another volume.
    copy_paths.retain(|path| {
        let build_output = path == "target" || path.starts_with("target/");
        if build_output {
            eprintln!("INFO: skipping primary build output {repo_root}/{path}");
        }
        !build_output
    });
    let rust_build_dir = Path::new(worktree_path)
        .join("Cargo.toml")
        .is_file()
        .then(|| {
            configured_local_build_directory(Path::new(worktree_path))
                .unwrap_or_else(|| "target".into())
        });
    if let Some(build_dir) = rust_build_dir.as_ref() {
        copy_paths.retain(|path| path != build_dir && !path.starts_with(&format!("{build_dir}/")));
        if include_build_output {
            copy_paths.push(build_dir.clone());
        }
    }
    if copy_paths
        .iter()
        .any(|path| hydration_context::is_context(path))
        && !hydration_manifest
            .roots
            .contains(PARTIALLY_TRACKED_HYDRATE_DIR)
    {
        let context = Path::new(worktree_path).join(PARTIALLY_TRACKED_HYDRATE_DIR);
        match rooted_hydration_leaf_paths(&destination_root, &context).and_then(|leaves| {
            any_git_ignored(
                worktree_path,
                leaves
                    .iter()
                    .filter(|path| is_meaningful_prefrontal_path(path)),
            )
        }) {
            Ok(false) => {
                hydration_manifest
                    .roots
                    .insert(PARTIALLY_TRACKED_HYDRATE_DIR.to_string());
                hydration_manifest_changed = true;
            }
            Ok(true) => {}
            Err(error) => {
                hydration_errors.push(format!("inspect context hydration provenance: {error}"))
            }
        }
    }
    if let Some(build_dir) = include_build_output
        .then(|| configured_local_build_directory(Path::new(worktree_path)))
        .flatten()
    {
        if !copy_paths.contains(&build_dir) {
            copy_paths.push(build_dir);
        }
    }
    for rel in &copy_paths {
        if !continue_work() {
            break;
        }
        if !is_safe_relative_path(rel) || exclude.contains(rel) {
            continue;
        }
        if rust_build_dir
            .as_ref()
            .is_some_and(|dir| rel == dir || rel.starts_with(&format!("{dir}/")))
        {
            if rust_build_dir.as_ref() == Some(rel)
                && include_build_output
                && config.hydrate_strategy != HydrationStrategy::None
            {
                let (seeded, notice) = rust_hydration::seed(repo_root, worktree_path, rel);
                if seeded {
                    hydrated_paths.push(rel.clone());
                }
                hydration_errors.push(notice);
            }
            continue;
        }
        if rel.starts_with("node_modules/") {
            // Partial package/store/cache roots are never hydration inputs.
            // Only the package manager can construct a complete dependency tree.
            continue;
        }
        if rel == "node_modules" {
            if config.hydrate_strategy == HydrationStrategy::None {
                continue;
            }
            if let Some(notice) = node_hydration::missing_inputs_notice(Path::new(worktree_path)) {
                hydration_errors.push(notice);
                continue;
            }
            match task_worktree
                .ok_or_else(|| "node hydration needs a recorded task worktree".into())
                .and_then(|wt| node_hydration::hydrate(wt, config, before_remove, existing))
            {
                Ok(fingerprint) => {
                    hydration_manifest.node_modules = Some(fingerprint);
                    hydration_manifest
                        .ignored_leaves
                        .retain(|path| !path.starts_with("node_modules/"));
                    hydration_manifest_changed = true;
                    hydrated_paths.push(rel.clone());
                }
                Err(error) => {
                    hydration_errors.push(format!("worktree_node_hydration_failed: {error}"))
                }
            }
            continue;
        }
        let source = Path::new(repo_root).join(rel);
        let destination = Path::new(worktree_path).join(rel);
        let source_kind = match hydration_fs::kind(&source_root, &source) {
            Ok(Some(kind)) => kind,
            Ok(None) => continue,
            Err(error) => {
                hydration_errors.push(format!("{rel}: inspect hydration source: {error}"));
                continue;
            }
        };
        if hydration_context::is_context(rel)
            && rel != ".cortexkit/prefrontal/rules"
            && source_kind == hydration_fs::Kind::Directory
        {
            continue;
        }
        let destination_kind = match hydration_fs::kind(&destination_root, &destination) {
            Ok(kind) => kind,
            Err(_) if refresh_existing => {
                omissions
                    .as_deref_mut()
                    .unwrap()
                    .push(HydrationOmission::new(
                        rel.clone(),
                        None,
                        FOLLOW_UP_INPUT_CHANGED,
                    ));
                continue;
            }
            Err(error) => {
                hydration_errors.push(format!("{rel}: inspect hydration destination: {error}"));
                continue;
            }
        };
        if !refresh_existing
            && destination_kind == Some(hydration_fs::Kind::Symlink)
            && source_kind != hydration_fs::Kind::Symlink
        {
            hydration_errors.push(format!(
                "{}: refusing symlink hydration destination",
                destination.display()
            ));
            continue;
        }
        if hydration_context::inside_nested_worktree(Path::new(repo_root), &source) {
            continue;
        }
        // A present follow-up input belongs to the worker unless the original
        // copied bytes are still present. Metadata alone cannot prove that.
        let refresh = if refresh_existing && destination_kind.is_some() {
            let expected = hydration_manifest
                .content_digests
                .get(rel)
                .and_then(|digest| {
                    recorded_hydration_stamp(&hydration_manifest, rel)
                        .map(|stamp| (digest.as_str(), stamp.size))
                });
            if destination_kind != Some(hydration_fs::Kind::File)
                || !expected.is_some_and(|(digest, size)| {
                    hydration_fs::digest(&destination_root, &destination, size).as_deref()
                        == Some(digest)
                })
            {
                omissions
                    .as_deref_mut()
                    .unwrap()
                    .push(HydrationOmission::new(
                        rel.clone(),
                        None,
                        FOLLOW_UP_INPUT_CHANGED,
                    ));
                continue;
            }
            expected
        } else {
            None
        };
        if !is_within(Path::new(repo_root), &source)
            || !is_within(Path::new(worktree_path), &destination)
        {
            continue;
        }
        let source_is_directory = source_kind == hydration_fs::Kind::Directory;
        if !hydration_context::is_context(rel) {
            // Configuration names do not make build inputs disposable. Check both
            // indices: the parent and the pinned worker may track different files.
            let tracked =
                [repo_root, worktree_path]
                    .into_iter()
                    .try_fold(false, |tracked, root| {
                        git_at_checkout_root(
                            Path::new(root),
                            &["--literal-pathspecs", "ls-files", "-z", "--", rel],
                        )
                        .map(|files| tracked || !files.is_empty())
                    });
            match tracked {
                Ok(false) => {}
                Ok(true) => {
                    hydration_errors
                        .push(format!("{rel}: refusing cache hydration of tracked files"));
                    continue;
                }
                Err(error) => {
                    hydration_errors.push(format!("{rel}: cannot verify untracked cache: {error}"));
                    continue;
                }
            }
        }
        // Weigh only selected context, not entire working-state trees or
        // caches the operator has explicitly chosen to hydrate.
        if hydration_context::is_context(rel) && source_is_directory {
            warn_on_heavy_hydration_payload(&source_root, rel, &source);
        }
        // Fully ignored directories are reusable only after a prior pass wrote its completion
        // sentinel. A present sentinel-less directory may be crash-partial, so clear and rebuild it.
        if !hydration_context::is_context(rel) && source_is_directory {
            if let Some(kind) = destination_kind {
                if kind != hydration_fs::Kind::Directory {
                    hydration_errors.push(format!(
                        "{}: refusing non-directory hydration destination",
                        destination.display()
                    ));
                    continue;
                }
                match hydration_fs::complete(&destination_root, &destination) {
                    Ok(true) => {
                        hydrated_paths.push(rel.clone());
                        continue;
                    }
                    Ok(false) => {}
                    Err(error) => {
                        hydration_errors.push(format!("{rel}: {error}"));
                        continue;
                    }
                }
                if let Some(Err(error)) = before_remove.map(|hook| hook(rel, &destination)) {
                    hydration_errors
                        .push(format!("{rel}: kept sentinel-less destination: {error}"));
                    continue;
                }
                if let Err(error) =
                    refuse_tracked_hydration_directory(Path::new(worktree_path), Path::new(rel))
                {
                    hydration_errors.push(error);
                    continue;
                }
                if let Err(e) = hydration_fs::remove(&destination_root, &destination) {
                    hydration_errors.push(format!(
                        "{rel}: clear sentinel-less partial destination: {e}"
                    ));
                    continue;
                }
            }
        }
        let provenance_before = hydration_context::is_context(rel).then(|| {
            let mut before = rooted_hydration_leaf_fingerprints(&destination_root, &destination)?;
            if refresh.is_some() {
                before.remove(rel);
            }
            Ok::<_, String>(before)
        });
        let cache_before = (!hydration_context::is_context(rel))
            .then(|| rooted_hydration_leaf_paths(&destination_root, &destination));
        let mut copied_leaves = hydration_context::is_context(rel).then(BTreeSet::new);
        let mut copy_omissions = Vec::new();
        let limit = selected_sizes.and_then(|sizes| sizes.get(rel)).copied();
        let mode = hydration_fs::FileCopy::for_hydration(limit, refresh);
        let inspect = if refresh_existing {
            hydration_fs::InspectCopy::No
        } else if provenance_before.as_ref().is_some_and(|before| {
            before
                .as_ref()
                .is_ok_and(|before| !before.contains_key(rel))
        }) {
            hydration_fs::InspectCopy::Leaf
        } else {
            hydration_fs::InspectCopy::Kind
        };
        let result = hydration_fs::copy_with_outcome(
            &source_root,
            &source,
            &destination_root,
            &destination,
            config.hydrate_strategy,
            copied_leaves.as_mut(),
            mode,
            &mut copy_omissions,
            inspect,
        );
        if let (Some(omissions), Some(size)) = (
            omissions.as_deref_mut(),
            result
                .as_ref()
                .err()
                .and_then(hydration_fs::over_limit_size),
        ) {
            omissions.push(HydrationOmission::new(
                rel.clone(),
                Some(size),
                launch_input_growth_reason(size),
            ));
            continue;
        }
        let omitted_root = copy_omissions.iter().any(|entry| &entry.path == rel);
        if let Some(omissions) = omissions.as_deref_mut() {
            omissions.extend(copy_omissions);
        } else if !copy_omissions.is_empty() {
            hydration_errors.push(render_hydration_omissions(&copy_omissions));
        }
        match result {
            Ok(_) if omitted_root => continue,
            Ok(outcome) => {
                let (kind, mut leaf) =
                    outcome.map_or((None, None), |outcome| (Some(outcome.kind), outcome.leaf));
                if let Some(before) = provenance_before {
                    let mut copied_inspection = None;
                    match before.and_then(|before| {
                        // Merging never overwrites existing leaves. Reuse their snapshot and
                        // inspect only copy results absent from it, not the whole tree again.
                        let mut after = BTreeMap::new();
                        for path in copied_leaves.into_iter().flatten() {
                            let relative = hydration_fs::fingerprint_path(
                                path.strip_prefix(destination_root.path())
                                    .map_err(|error| error.to_string())?,
                            )
                            .map_err(|error| error.to_string())?;
                            if let Some(copied) =
                                (path == destination).then(|| leaf.take()).flatten()
                            {
                                let copied = copied.map_err(|error| error.to_string())?;
                                copied_inspection = Some(copied.inspection);
                                after.insert(relative, copied.fingerprint);
                            } else if !before.contains_key(&relative) {
                                hydration_fs::fingerprints(
                                    &destination_root,
                                    &path,
                                    true,
                                    &mut after,
                                )
                                .map_err(|error| error.to_string())?;
                            }
                        }
                        Ok((before, after))
                    }) {
                        Ok((before, after)) => {
                            let root_was_authoritative = hydration_manifest.roots.contains(rel);
                            // One `git check-ignore --stdin` for every meaningful leaf: a pristine
                            // checkout has hundreds of tracked leaves and none is ignored, so a
                            // per-leaf child never short-circuits and held the fill lane for seconds.
                            let has_unproven_authored_ignored_file = !root_was_authoritative
                                && match any_git_ignored(
                                    worktree_path,
                                    before
                                        .keys()
                                        .filter(|path| is_meaningful_prefrontal_path(path)),
                                ) {
                                    Ok(any) => any,
                                    Err(error) => {
                                        // Unknowable provenance never mints authority.
                                        hydration_errors.push(format!(
                                            "{rel}: inspect hydration provenance: {error}"
                                        ));
                                        true
                                    }
                                };
                            // A pre-existing ignored sibling keeps the whole root untrusted, but it
                            // cannot make these newly copied leaves worker-authored.
                            for (path, fingerprint) in after {
                                if before.contains_key(&path) {
                                    continue;
                                }
                                let recorded = if path == *rel && copied_inspection.is_some() {
                                    record_hydrated_inspection(
                                        &mut hydration_manifest,
                                        &path,
                                        fingerprint,
                                        copied_inspection.take().flatten(),
                                    )
                                } else {
                                    record_hydrated_leaf(
                                        &mut hydration_manifest,
                                        &destination_root,
                                        &path,
                                        fingerprint,
                                    )
                                };
                                if let Err(error) = recorded {
                                    hydration_provenance_failed = true;
                                    hydration_errors.push(error);
                                } else {
                                    hydration_manifest_changed = true;
                                }
                            }
                            if !has_unproven_authored_ignored_file {
                                hydration_manifest.roots.insert(rel.clone());
                                hydration_manifest_changed = true;
                            }
                        }
                        Err(error) => {
                            hydration_provenance_failed = true;
                            hydration_errors
                                .push(format!("{rel}: record hydration provenance: {error}"));
                        }
                    }
                }
                if let Some(before) = cache_before {
                    match before.and_then(|before| {
                        rooted_hydration_leaf_paths(&destination_root, &destination)
                            .map(|after| (before, after))
                    }) {
                        Ok((before, after)) => {
                            hydration_manifest
                                .ignored_leaves
                                .extend(after.difference(&before).cloned());
                            hydration_manifest_changed = true;
                        }
                        Err(error) => hydration_errors
                            .push(format!("{rel}: record hydrated cache leaves: {error}")),
                    }
                }
                let destination_is_directory = match kind.map_or_else(
                    || hydration_path_is_dir(&destination_root, &destination),
                    |kind| kind.map(|kind| kind == hydration_fs::Kind::Directory),
                ) {
                    Ok(is_directory) => is_directory,
                    Err(error) => {
                        if hydration_context::is_context(rel) {
                            hydration_provenance_failed = true;
                        }
                        hydration_errors
                            .push(format!("{rel}: inspect hydrated destination type: {error}"));
                        continue;
                    }
                };
                if destination_is_directory {
                    if let Err(e) = write_hydration_sentinel(&destination_root, &destination) {
                        hydration_errors.push(format!("{rel}: {e}"));
                        continue;
                    }
                    let sentinel = format!("{rel}/{HYDRATION_SENTINEL}");
                    if let Some(fingerprint) = hydration_fs::leaf_fingerprint(
                        &destination_root,
                        &destination.join(HYDRATION_SENTINEL),
                    ) {
                        if hydration_context::is_context(rel) {
                            if let Err(error) = record_hydrated_leaf(
                                &mut hydration_manifest,
                                &destination_root,
                                &sentinel,
                                fingerprint,
                            ) {
                                hydration_provenance_failed = true;
                                hydration_errors.push(error);
                            }
                        } else {
                            hydration_manifest.ignored_leaves.insert(sentinel);
                        }
                        hydration_manifest_changed = true;
                    }
                }
                hydrated_paths.push(rel.clone());
            }
            Err(e) if refresh.is_some() && e.kind() == std::io::ErrorKind::AlreadyExists => {
                omissions
                    .as_deref_mut()
                    .unwrap()
                    .push(HydrationOmission::new(
                        rel.clone(),
                        None,
                        FOLLOW_UP_INPUT_CHANGED,
                    ));
            }
            Err(e) => {
                if hydration_context::is_context(rel) {
                    hydration_provenance_failed = true;
                }
                hydration_errors.push(format!("{rel}: {e}"));
            }
        }
    }

    if hydration_provenance_failed {
        // A stale partial manifest would classify a copied-but-unrecorded file as authored.
        // Removing it selects the conservative unmanifested-tree arm during reclaim.
        remove_hydration_manifest(worktree_path);
    } else if hydration_manifest_changed {
        if let Err(error) = write_hydration_manifest(worktree_path, &hydration_manifest) {
            remove_hydration_manifest(worktree_path);
            hydration_errors.push(format!("hydration provenance manifest: {error}"));
        }
    }
    if let Err(error) = launch_hydration::check_hydration_excludes(worktree_path, AfterPass) {
        hydration_errors.push(format!("hydration excludes: {error}"));
    }

    (hydrated_paths, hydration_errors)
}

/// Process-unique, monotonically increasing nonce for hydration temp-dir names, so two concurrent
/// hydrations (or retries) of the same destination never collide on the temp path.
fn next_hydrate_nonce() -> u64 {
    static HYDRATE_NONCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    HYDRATE_NONCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

pub fn is_safe_relative_path(value: &str) -> bool {
    let path = Path::new(value);
    // Windows treats rooted paths without a drive and drive-relative paths as non-absolute.
    !value.trim().is_empty()
        && !path.has_root()
        && !matches!(
            path.components().next(),
            Some(std::path::Component::Prefix(_))
        )
        && !value.split(['\\', '/']).any(|seg| seg == "..")
}

fn is_within(root: &Path, candidate: &Path) -> bool {
    match candidate.strip_prefix(root) {
        Ok(rel) => !rel
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir)),
        Err(_) => false,
    }
}

fn hydration_path_is_dir(root: &hydration_fs::Root, path: &Path) -> std::io::Result<bool> {
    hydration_fs::kind(root, path).and_then(|kind| {
        kind.map(|kind| kind == hydration_fs::Kind::Directory)
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::NotFound, path.display().to_string())
            })
    })
}

#[cfg(test)]
fn copy_hydrated_path(
    source_root: &hydration_fs::Root,
    source: &Path,
    destination_root: &hydration_fs::Root,
    destination: &Path,
    strategy: HydrationStrategy,
) -> Result<(), String> {
    if strategy == HydrationStrategy::None {
        return Ok(());
    }
    hydration_fs::copy(
        source_root,
        source,
        destination_root,
        destination,
        strategy,
        None,
        hydration_fs::FileCopy::Merge,
        &mut Vec::new(),
    )
    .map_err(|error| error.to_string())
}

fn clear_partial_hydration_temp(temp: &Path) -> Result<(), String> {
    let parent = temp.parent().ok_or("hydration temp has no parent")?;
    let name = temp.file_name().ok_or("hydration temp has no name")?;
    let root = match hydration_fs::Root::open(parent) {
        Ok(root) => root,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.to_string()),
    };
    if hydration_fs::kind(&root, temp)
        .map_err(|error| error.to_string())?
        .is_none()
    {
        return Ok(());
    }
    refuse_tracked_hydration_directory(parent, Path::new(name))?;
    hydration_fs::remove(&root, temp).map_err(|error| error.to_string())
}

fn write_hydration_sentinel(root: &hydration_fs::Root, destination: &Path) -> Result<(), String> {
    hydration_fs::sentinel(root, destination).map_err(|error| error.to_string())
}

pub(crate) mod hydration_fs;

fn hydration_manifest_path(worktree_path: &str) -> PathBuf {
    prefrontal_core::stored_path::resolve_stored_path(format!("{worktree_path}.hydrated"))
}

fn read_hydration_manifest(worktree_path: &str) -> Option<HydrationManifest> {
    #[cfg(test)]
    test_counts::note(|counts| counts.manifest_reads += 1);
    let bytes = std::fs::read(hydration_manifest_path(worktree_path)).ok()?;
    let mut manifest: HydrationManifest = serde_json::from_slice(&bytes).ok()?;
    translate_hydration_manifest(&mut manifest);
    (manifest.version == HYDRATION_MANIFEST_VERSION).then_some(manifest)
}

fn translate_hydration_manifest(manifest: &mut HydrationManifest) {
    fn path(value: String) -> String {
        git_relative_key(
            &prefrontal_core::stored_path::resolve_stored_path(value).to_string_lossy(),
        )
        .into_owned()
    }
    fn map<T>(values: &mut BTreeMap<String, T>) {
        *values = std::mem::take(values)
            .into_iter()
            .map(|(key, value)| (path(key), value))
            .collect();
    }
    fn set(values: &mut BTreeSet<String>) {
        *values = std::mem::take(values).into_iter().map(path).collect();
    }
    set(&mut manifest.roots);
    map(&mut manifest.files);
    map(&mut manifest.content_digests);
    map(&mut manifest.file_stamps);
    map(&mut manifest.link_targets);
    map(&mut manifest.compared_stamps);
    set(&mut manifest.ignored_leaves);
    map(&mut manifest.ignored_tree_identities);
    set(&mut manifest.fallback_ignored_directories);
    set(&mut manifest.fallback_hidden_files);
}

#[cfg(test)]
mod hydration_manifest_tests;

/// Freeze provenance only for paths in the delivery diff. The full sidecar may
/// describe hundreds of thousands of copied files; review needs their counts
/// and digest, not another persisted copy of every file's metadata.
pub fn hydration_manifest_json(
    worktree_path: &str,
    changed_paths: &BTreeSet<&str>,
) -> Option<serde_json::Value> {
    let bytes = std::fs::read(hydration_manifest_path(worktree_path)).ok()?;
    let mut manifest: HydrationManifest = serde_json::from_slice(&bytes).ok()?;
    translate_hydration_manifest(&mut manifest);
    if manifest.version != HYDRATION_MANIFEST_VERSION {
        return None;
    }
    prefrontal_core_store::delivery_snapshot::compact_hydration_manifest(
        serde_json::to_value(manifest).ok()?,
        &bytes,
        changed_paths,
    )
}

pub fn hydrated_content_digests(worktree_path: &str) -> BTreeMap<String, String> {
    read_hydration_manifest(worktree_path)
        .map(|manifest| manifest.content_digests)
        .unwrap_or_default()
}

pub fn authored_ignored_cortexkit_paths(worktree_path: &str) -> Result<Vec<String>, String> {
    let output = git_raw(
        worktree_path,
        &[
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
            "-z",
            "--",
            ".cortexkit/",
        ],
    )
    .map_err(|error| error.message)?;
    if !output.status.success() {
        return Err(format!(
            "could not list ignored .cortexkit files: {}",
            git_failure(&output)
        ));
    }
    let manifest = read_hydration_manifest(worktree_path);
    let mut paths: Vec<_> = output
        .stdout
        .split(|byte| *byte == 0)
        .filter(|path| !path.is_empty())
        .map(|path| String::from_utf8_lossy(path).into_owned())
        .filter(|path| {
            !is_unmodified_hydrated_leaf(Path::new(worktree_path), path, manifest.as_ref())
        })
        .collect();
    paths.sort();
    Ok(paths)
}

fn write_hydration_manifest(
    worktree_path: &str,
    manifest: &HydrationManifest,
) -> Result<(), String> {
    #[cfg(test)]
    test_counts::note(|counts| counts.manifest_writes += 1);
    let path = hydration_manifest_path(worktree_path);
    let temp = PathBuf::from(format!(
        "{}.tmp-{}-{}",
        path.to_string_lossy(),
        std::process::id(),
        next_hydrate_nonce()
    ));
    let bytes = serde_json::to_vec(manifest).map_err(|error| error.to_string())?;
    crate::tracked_io::write(
        prefrontal_core::write_ledger::Domain::WorktreeHydration,
        "",
        &temp,
        bytes,
    )
    .map_err(|error| error.to_string())?;
    if let Err(error) = std::fs::rename(&temp, &path) {
        let _ = std::fs::remove_file(&temp);
        return Err(error.to_string());
    }
    Ok(())
}

/// Record exact files copied into a worktree in the provenance ledger used at reclaim.
/// Only these leaves are hidden while their recorded contents still match; neighboring
/// worker-created files remain visible to Git.
pub fn record_hydrated_files(worktree_path: &str, paths: &[String]) -> Result<(), String> {
    let mut manifest =
        read_hydration_manifest(worktree_path).unwrap_or_else(|| HydrationManifest {
            version: HYDRATION_MANIFEST_VERSION,
            ..Default::default()
        });
    let root =
        hydration_fs::Root::open(Path::new(worktree_path)).map_err(|error| error.to_string())?;
    for relative in paths {
        if !is_safe_relative_path(relative) {
            return Err(format!("unsafe hydrated path: {relative}"));
        }
        let fingerprint =
            hydration_fs::leaf_fingerprint(&root, &Path::new(worktree_path).join(relative))
                .ok_or_else(|| format!("cannot fingerprint hydrated file: {relative}"))?;
        record_hydrated_leaf(
            &mut manifest,
            &root,
            &git_relative_key(relative),
            fingerprint,
        )?;
    }
    write_hydration_manifest(worktree_path, &manifest)?;
    ensure_hydration_excludes(worktree_path)
}

fn hydration_content_digest(root: &Path, path: &Path) -> Option<String> {
    hydration_content_digest_bounded(root, path, u64::MAX)
}

fn hydration_content_digest_bounded(root: &Path, path: &Path, limit: u64) -> Option<String> {
    hydration_fs::digest(&hydration_fs::Root::open(root).ok()?, path, limit)
}

pub use launch_hydration::ensure_hydration_excludes;

/// Total bytes under `path`, with the largest individual files named.
///
/// Directory descriptors keep renamed or symlink-substituted ancestors from
/// redirecting the measurement into a sibling checkout's payload.
fn hydration_payload_weight(root: &hydration_fs::Root, path: &Path) -> (u64, Vec<(u64, PathBuf)>) {
    let mut files = Vec::new();
    let _ = hydration_fs::payload(root, path, &mut files);
    let total = files
        .iter()
        .fold(0u64, |total, (size, _)| total.saturating_add(*size));
    files.sort_by(|left, right| right.0.cmp(&left.0));
    files.truncate(HYDRATION_PAYLOAD_WARN_OFFENDERS);
    (total, files)
}

/// Warn when a hydrated entry is heavy enough that copying it into every future
/// worktree is a cost someone should have chosen deliberately.
///
/// This warns and still copies, on purpose and as a first step. A refusal is the
/// end state (a worker silently missing evidence produces findings ABOUT THE GAP
/// that read as findings about the code, which is worse than a failed launch),
/// but a threshold that has never been measured against real launches would wall
/// a repository on the day its payload crossed the line, with nothing to blame.
/// Warning first makes the trend visible while it is still a trend.
fn warn_on_heavy_hydration_payload(root: &hydration_fs::Root, rel: &str, source: &Path) {
    let (total, offenders) = hydration_payload_weight(root, source);
    if total <= HYDRATION_PAYLOAD_WARN_BYTES {
        return;
    }
    let named = offenders
        .iter()
        .map(|(bytes, path)| {
            format!(
                "{} ({:.1} GiB)",
                path.display(),
                *bytes as f64 / 1024.0 / 1024.0 / 1024.0
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    eprintln!(
        "WARN: hydration payload {rel} is {:.1} GiB, above the {:.1} GiB ceiling, \
         and is copied into EVERY worktree cut from this repository. \
         Largest: {named}. \
         Move what a worker does not need out of {rel}; \
         config exclusion cannot reach a subpath of it.",
        total as f64 / 1024.0 / 1024.0 / 1024.0,
        HYDRATION_PAYLOAD_WARN_BYTES as f64 / 1024.0 / 1024.0 / 1024.0,
    );
}

fn rooted_hydration_leaf_fingerprints(
    root: &hydration_fs::Root,
    path: &Path,
) -> Result<BTreeMap<String, String>, String> {
    let mut fingerprints = BTreeMap::new();
    hydration_fs::fingerprints(root, path, true, &mut fingerprints)
        .map_err(|error| error.to_string())?;
    Ok(fingerprints)
}

fn rooted_hydration_leaf_paths(
    root: &hydration_fs::Root,
    path: &Path,
) -> Result<BTreeSet<String>, String> {
    let mut leaves = BTreeMap::new();
    hydration_fs::fingerprints(root, path, false, &mut leaves)
        .map_err(|error| error.to_string())?;
    Ok(leaves.into_keys().collect())
}

#[cfg(test)]
fn hydration_leaf_fingerprints(
    worktree_root: &Path,
    path: &Path,
) -> Result<BTreeMap<String, String>, String> {
    let root = hydration_fs::Root::open(worktree_root).map_err(|error| error.to_string())?;
    rooted_hydration_leaf_fingerprints(&root, path)
}

#[cfg(test)]
fn hydration_leaf_paths(worktree_root: &Path, path: &Path) -> Result<BTreeSet<String>, String> {
    let root = hydration_fs::Root::open(worktree_root).map_err(|error| error.to_string())?;
    rooted_hydration_leaf_paths(&root, path)
}

fn hydration_leaf_fingerprint(path: &Path) -> Option<String> {
    hydration_metadata_fingerprint(&hydration_fingerprint_metadata(path).ok()?)
}

fn hydration_fingerprint_metadata(path: &Path) -> std::io::Result<std::fs::Metadata> {
    #[cfg(test)]
    HYDRATION_FINGERPRINT_IO.with(|io| io.borrow_mut().metadata_calls += 1);
    std::fs::symlink_metadata(path)
}

/// Provenance compares a worktree leaf with its own recorded identity, not
/// with the parent's inode. Writes (even same-size), replacements, chmod and
/// symlink changes invalidate it. This is change detection for reclaim, not a
/// cryptographic content attestation. Old content-hash entries conservatively
/// do not match metadata entries and are never upgraded by reading content.
fn hydration_metadata_fingerprint(metadata: &std::fs::Metadata) -> Option<String> {
    let kind = if metadata.file_type().is_symlink() {
        "symlink"
    } else if metadata.is_file() {
        "file"
    } else if metadata.is_dir() {
        "directory"
    } else {
        return None;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some(format!(
            "metadata-v1:{kind}:{}:{}:{}:{}:{}:{}:{}:{}",
            metadata.dev(),
            metadata.ino(),
            metadata.len(),
            metadata.mtime(),
            metadata.mtime_nsec(),
            metadata.ctime(),
            metadata.ctime_nsec(),
            metadata.mode()
        ))
    }
    #[cfg(not(unix))]
    {
        // Non-Unix platforms expose modification/creation timestamps and the
        // read-only permission bit through std; neither requires a content read.
        Some(format!(
            "metadata-v1:{kind}:{}:{:?}:{:?}:{}",
            metadata.len(),
            metadata.modified().ok()?,
            metadata.created().ok(),
            metadata.permissions().readonly()
        ))
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Default, Debug)]
struct HydrationFingerprintIo {
    metadata_calls: u64,
    content_bytes: u64,
    content_reads: u64,
}

#[cfg(test)]
thread_local! {
    static HYDRATION_FINGERPRINT_IO: std::cell::RefCell<HydrationFingerprintIo> = std::cell::RefCell::new(HydrationFingerprintIo::default());
    static HYDRATION_FINGERPRINT_WALKS: std::cell::RefCell<BTreeMap<PathBuf, u64>> = const { std::cell::RefCell::new(BTreeMap::new()) };
    static HYDRATION_PLAIN_FILE_COPIES: std::cell::RefCell<u64> = const { std::cell::RefCell::new(0) };
}

pub(super) fn remove_hydration_manifest(worktree_path: &str) {
    let _ = std::fs::remove_file(hydration_manifest_path(worktree_path));
}

/// Drop "regenerable cache / do not index" markers INSIDE each hydrated heavy dir, but only
/// where the marker path is git-ignored (a tracked dir would get an untracked CACHEDIR.TAG
/// that dirties git status and breaks the clean-worktree gates). Best-effort; never fails.
fn write_cache_markers(worktree_path: &str, hydrated_paths: &[String]) -> Result<(), String> {
    let mut manifest = read_hydration_manifest(worktree_path);
    let mut changed = false;
    for rel in hydrated_paths {
        // Only regenerable caches, never policy or task context.
        if hydration_context::is_context(rel) || rel == "node_modules" {
            continue;
        }
        let marker_rel = format!("{rel}/CACHEDIR.TAG");
        if !is_git_ignored(worktree_path, &marker_rel).unwrap_or(false) {
            continue;
        }
        let dir = Path::new(worktree_path).join(rel);
        for (name, contents) in [
            ("CACHEDIR.TAG", CACHEDIR_TAG_CONTENT),
            (".trackerignore", ""),
            (".nomedia", ""),
        ] {
            if dir.join(name).try_exists().is_ok_and(|present| present) {
                continue;
            }
            if crate::tracked_io::write(
                prefrontal_core::write_ledger::Domain::WorktreeHydration,
                "",
                dir.join(name),
                contents,
            )
            .is_ok()
            {
                if let Some(manifest) = manifest.as_mut() {
                    changed |= manifest.ignored_leaves.insert(format!("{rel}/{name}"));
                }
            }
        }
        if let Some(manifest) = manifest.as_mut() {
            if manifest.ignored_tree_identities.contains_key(rel) {
                if let Some(identity) = hydration_leaf_fingerprint(&dir) {
                    changed |= manifest
                        .ignored_tree_identities
                        .insert(rel.clone(), identity.clone())
                        .as_ref()
                        != Some(&identity);
                }
            }
        }
    }
    if changed {
        if let Some(manifest) = manifest {
            write_hydration_manifest(worktree_path, &manifest)?;
        }
    }
    Ok(())
}

/// macOS Time Machine exclusion via sticky xattr: best-effort and FIRE-AND-FORGET (matches the
/// TS `execFileAsync(...).catch()`): `tmutil` talks to the Time Machine subsystem and can stall for
/// tens of seconds, so it MUST NOT block the launch path. Spawn it on a detached thread that reaps
/// the child (no zombie) while the caller proceeds immediately. A slow/wedged tmutil leaks at most
/// one short-lived thread per worktree create, never the launch.
fn exclude_from_time_machine(worktree_path: &str) {
    if !cfg!(target_os = "macos") {
        return;
    }
    let path = worktree_path.to_string();
    std::thread::spawn(move || {
        let _ = Command::new("/usr/bin/tmutil")
            .args(["addexclusion", &path])
            .output();
    });
}

mod budget;
use budget::maybe_write_worktree_cargo_config;
#[cfg(test)]
use budget::toml_basic_string_escape;
pub use budget::{cargo_config_wrapper, ensure_worktree_build_budget};

// ── sibling-repo symlinks for relative path deps ─────────────────────────────
//
// Relative Cargo path dependencies and Node file:/link: dependencies need sibling
// checkouts beside the task worktree, so builds and frozen installs resolve the
// same paths as in the primary checkout.

/// Lexically normalize a path by resolving `.` and `..` components without
/// touching the filesystem. Used to decide whether a relative dep resolves
/// inside or outside the repository root.
fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                if !out.pop() {
                    out.push("..");
                }
            }
            other => out.push(other),
        }
    }
    out
}

/// Read Cargo dependency declarations without treating comments or metadata as dependencies.
pub fn cargo_dependency_specs(manifest: &str) -> Vec<(String, toml::Value)> {
    fn dependencies(table: &toml::Value, specs: &mut Vec<(String, toml::Value)>) {
        if let Some(table) = table.as_table() {
            specs.extend(
                table
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone())),
            );
        }
    }
    fn dependency_sections(table: &toml::Value, specs: &mut Vec<(String, toml::Value)>) {
        for key in ["dependencies", "dev-dependencies", "build-dependencies"] {
            if let Some(table) = table.get(key) {
                dependencies(table, specs);
            }
        }
    }
    let Ok(manifest) = toml::from_str::<toml::Value>(manifest) else {
        return Vec::new();
    };
    let mut specs = Vec::new();
    dependency_sections(&manifest, &mut specs);
    if let Some(workspace) = manifest.get("workspace") {
        dependency_sections(workspace, &mut specs);
    }
    if let Some(targets) = manifest.get("target").and_then(toml::Value::as_table) {
        for target in targets.values() {
            dependency_sections(target, &mut specs);
        }
    }
    if let Some(patches) = manifest.get("patch").and_then(toml::Value::as_table) {
        for registry in patches.values() {
            dependencies(registry, &mut specs);
        }
    }
    if let Some(replacements) = manifest.get("replace") {
        dependencies(replacements, &mut specs);
    }
    specs
}

fn extract_relative_path_deps(manifest: &str) -> Vec<String> {
    cargo_dependency_specs(manifest)
        .into_iter()
        .filter_map(|(_, spec)| spec.get("path")?.as_str().map(str::to_owned))
        .filter(|path| path.starts_with("../"))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

mod sibling_cargo;
use sibling_cargo::sibling_cargo_manifests;
#[cfg(test)]
pub(crate) use sibling_cargo::take_cargo_scan_counts;

fn sibling_node_manifests(repo_root: &Path) -> Vec<PathBuf> {
    if !repo_root.join("package.json").is_file() {
        return Vec::new();
    }
    let mut packages = node_hydration::workspace_packages(repo_root).unwrap_or_default();
    packages.insert(PathBuf::new());
    packages
        .into_iter()
        .map(|package| repo_root.join(package).join("package.json"))
        .collect()
}

fn extract_relative_node_path_deps(manifest: &str) -> Vec<String> {
    let Ok(package) = serde_json::from_str::<serde_json::Value>(manifest) else {
        return Vec::new();
    };
    ["dependencies", "devDependencies", "optionalDependencies"]
        .into_iter()
        .filter_map(|section| package.get(section).and_then(serde_json::Value::as_object))
        .flat_map(|entries| entries.values())
        .filter_map(serde_json::Value::as_str)
        .filter_map(|spec| {
            spec.strip_prefix("file:")
                .or_else(|| spec.strip_prefix("link:"))
        })
        .filter(|path| path.starts_with("../"))
        .map(str::to_owned)
        .collect()
}

/// Follow relative Cargo and Node path dependencies through sibling checkouts, including
/// their workspace members. Only directories beside the original source checkout
/// are eligible; dependencies elsewhere must not create misleading local links.
fn discover_sibling_names(repo_root: &Path) -> Vec<String> {
    let repo_root = normalize_lexical(repo_root);
    let Some(source_parent) = repo_root.parent() else {
        return Vec::new();
    };
    let mut visited = BTreeSet::from([repo_root.clone()]);
    let mut pending = vec![repo_root.clone()];
    let mut names = BTreeSet::new();
    while let Some(checkout) = pending.pop() {
        for manifest in sibling_cargo_manifests(&checkout)
            .into_iter()
            .chain(sibling_node_manifests(&checkout))
        {
            let Some(manifest_dir) = manifest.parent() else {
                continue;
            };
            let Ok(content) = std::fs::read_to_string(&manifest) else {
                continue;
            };
            let deps = if manifest
                .file_name()
                .is_some_and(|name| name == "package.json")
            {
                extract_relative_node_path_deps(&content)
            } else {
                extract_relative_path_deps(&content)
            };
            for rel in deps {
                let mut resolved = normalize_lexical(manifest_dir);
                let mut escaped = false;
                for component in Path::new(&rel).components() {
                    match component {
                        std::path::Component::CurDir => {}
                        std::path::Component::ParentDir => {
                            resolved.pop();
                        }
                        other => resolved.push(other.as_os_str()),
                    }
                    // A sibling link cannot represent a path that leaves the
                    // primary checkout's parent, even if it later descends back.
                    if !resolved.starts_with(source_parent) {
                        escaped = true;
                        break;
                    }
                }
                if escaped {
                    continue;
                }
                let Ok(relative) = resolved.strip_prefix(source_parent) else {
                    continue;
                };
                let Some(std::path::Component::Normal(name)) = relative.components().next() else {
                    continue;
                };
                let sibling = source_parent.join(name);
                if sibling == repo_root || sibling == checkout || !sibling.is_dir() {
                    continue;
                }
                names.insert(name.to_string_lossy().into_owned());
                if visited.insert(sibling.clone()) {
                    pending.push(sibling);
                }
            }
        }
    }
    names.into_iter().collect()
}

/// Names of the git repositories that sit directly beside the source checkout,
/// whether or not any manifest declares them. Tests and tools often read a
/// sibling repository by relative path (shared test vectors, fixtures) without a
/// build dependency on it, so a worker checkout needs every one of them beside
/// it, the same way the primary checkout sees them.
///
/// A candidate counts only when its resolved directory holds a `.git` entry
/// (a directory for a primary checkout, a file for a linked worktree). That is
/// checked on the resolved target, so a symlink beside the source that points at
/// a plain directory is not linked. The source checkout itself is never a
/// candidate, even through a symlink. Hidden names are skipped: the worktree
/// container holds its own dot-directories (such as `.cargo` with the build
/// budget config), and a hidden sibling must not compete for those names.
fn discover_git_sibling_names(repo_root: &Path) -> Vec<String> {
    let repo_root = normalize_lexical(repo_root);
    let Some(source_parent) = repo_root.parent() else {
        return Vec::new();
    };
    let canonical_repo = repo_root.canonicalize().ok();
    let Ok(entries) = std::fs::read_dir(source_parent) else {
        return Vec::new();
    };
    let mut names = BTreeSet::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str.starts_with('.') || source_parent.join(&name) == repo_root {
            continue;
        }
        let Ok(target) = entry.path().canonicalize() else {
            continue;
        };
        if !target.is_dir() || target.join(".git").symlink_metadata().is_err() {
            continue;
        }
        if canonical_repo
            .as_ref()
            .is_some_and(|repo| is_within(repo, &target) || is_within(&target, repo))
        {
            continue;
        }
        names.insert(name_str.into_owned());
    }
    names.into_iter().collect()
}

/// Every sibling a worker checkout gets linked beside it: the git repositories
/// beside the source checkout plus the direct and transitive manifest
/// dependencies. `declared` is false when the caller skips manifest discovery.
fn sibling_link_names(repo_root: &Path, declared: bool) -> Vec<String> {
    let mut names: BTreeSet<String> = discover_git_sibling_names(repo_root).into_iter().collect();
    if declared {
        names.extend(discover_sibling_names(repo_root));
    }
    names.into_iter().collect()
}

/// Canonical paths of the direct and transitive manifest dependencies beside the
/// source checkout. These paths are frozen in the worker's plan and sent to
/// remote `workspace.prepare`, which syncs each one to the build server, so this
/// stays the declared set only: a source parent can hold dozens of repositories,
/// and syncing all of them would slow every remote job. The undeclared git
/// siblings are linked only locally, by `ensure_sibling_links`.
pub fn resolved_siblings(repo_root: &str) -> Vec<String> {
    let root = Path::new(repo_root);
    discover_sibling_names(root)
        .into_iter()
        .filter_map(|name| {
            let path = root.join("..").join(name).canonicalize().ok()?;
            path.is_dir().then(|| path.to_string_lossy().into_owned())
        })
        .collect()
}

/// Ensure symlinks exist at `worktrees_root`, beside the per-task worktree
/// directories, for every git repository beside the source checkout and for the
/// direct and transitive sibling Cargo and Node path deps. Call sites pass
/// the worktree's immediate parent, whether that is a single-root container or
/// a per-root group in a multi-root project, so `../sibling` resolves correctly.
/// A dep whose target directory is absent on this machine is skipped
/// silently (the build error names the missing path better than we can).
/// Existing entries we did not create are never overwritten; a loud warning is
/// emitted instead.
///
/// Idempotent: existing links to the expected target are left untouched.
fn ensure_sibling_links(repo_root: &str, worktrees_root: &Path) {
    let repo_root_path = Path::new(repo_root);
    // Same guard as maybe_write_worktree_cargo_config: never write into the
    // source repository itself.
    if is_within(repo_root_path, worktrees_root) {
        return;
    }
    // One launch reaches this from creation, hydration, the build budget and
    // prepare. The scan below reads every entry beside the source checkout, so
    // repeat it only when that directory changed (a sibling added or removed).
    let parent_stamp = normalize_lexical(repo_root_path)
        .parent()
        .and_then(launch_memo::sibling_parent_stamp);
    if parent_stamp
        .as_ref()
        .is_some_and(|parent| launch_memo::sibling_links_current(repo_root, worktrees_root, parent))
    {
        return;
    }
    ensure_sibling_links_now(repo_root, worktrees_root);
    if let Some(parent) = parent_stamp {
        launch_memo::record_sibling_links(repo_root, worktrees_root, parent);
    }
}

/// Full sibling-link scans per source repository, counted across threads so a
/// test can count the scans of one operation that runs on a blocking thread.
#[cfg(any(test, feature = "test-support"))]
static SIBLING_LINK_SCANS: PoolCounters = Mutex::new(std::collections::BTreeMap::new());

#[cfg(any(test, feature = "test-support"))]
pub fn sibling_link_scan_count_for_test(repo_root: &str) -> u64 {
    pool_counter_count(&SIBLING_LINK_SCANS, repo_root)
}

fn ensure_sibling_links_now(repo_root: &str, worktrees_root: &Path) {
    let repo_root_path = Path::new(repo_root);
    launch_memo::note_work("sibling_link_scan");
    #[cfg(any(test, feature = "test-support"))]
    increment_pool_counter(&SIBLING_LINK_SCANS, repo_root);
    // Manifest dependencies are only scanned when the source has a root Cargo
    // or Node manifest; git siblings are linked for every kind of project.
    let declared =
        repo_root_path.join("Cargo.toml").exists() || repo_root_path.join("package.json").exists();
    let canonical_container = worktrees_root.canonicalize().ok();
    // When the container is the source checkout's own parent, every sibling
    // entry is already there under its own name; there is nothing to link.
    if canonical_container.is_some()
        && normalize_lexical(repo_root_path)
            .parent()
            .and_then(|parent| parent.canonicalize().ok())
            == canonical_container
    {
        return;
    }

    for name in sibling_link_names(repo_root_path, declared) {
        // The link target is the repo-root sibling directory, canonicalized.
        // A dep whose target is absent is not our failure to fix here.
        let sibling_dir = repo_root_path.join("..").join(&name);
        let Ok(canonical_target) = sibling_dir.canonicalize() else {
            continue;
        };
        if !canonical_target.is_dir() {
            continue;
        }
        // A sibling that contains the container would make the link point at
        // one of its own ancestors, a cycle for anything that follows links.
        if canonical_container
            .as_ref()
            .is_some_and(|container| is_within(&canonical_target, container))
        {
            continue;
        }

        let link_path = worktrees_root.join(&name);
        match link_path.symlink_metadata() {
            Ok(meta) if meta.file_type().is_symlink() => {
                // Already a symlink: no-op when it resolves to the same target.
                if link_path.canonicalize().ok().as_ref() == Some(&canonical_target) {
                    continue;
                }
                eprintln!(
                    "WARN: sibling symlink {} points at a different target than {}; \
                     not overwriting a link we did not create",
                    link_path.display(),
                    canonical_target.display(),
                );
            }
            Ok(_) => {
                eprintln!(
                    "WARN: {} exists as a real file or directory; \
                     not replacing it with a sibling symlink to {}",
                    link_path.display(),
                    canonical_target.display(),
                );
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                match symlink_dir(&canonical_target, &link_path) {
                    Ok(()) => eprintln!(
                        "INFO: added sibling symlink {} -> {}",
                        link_path.display(),
                        canonical_target.display(),
                    ),
                    Err(e) => eprintln!(
                        "WARN: failed to create sibling symlink {} -> {}: {e}",
                        link_path.display(),
                        canonical_target.display(),
                    ),
                }
            }
            Err(_) => {} // Cannot stat; leave it alone.
        }
    }
}

/// Create a directory symlink, using the platform-appropriate API.
fn symlink_dir(target: &Path, link: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(target, link)
    }
    #[cfg(windows)]
    {
        std::os::windows::fs::symlink_dir(target, link)
    }
}

fn hex_digest(bytes: &[u8; 32]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn sha256_hex16(value: &str) -> String {
    // Keep repo keys stable across processes: the first 16 hex chars of the root's SHA-256.
    let digest = sha256(value.as_bytes());
    let mut s = String::with_capacity(16);
    for b in digest.iter().take(8) {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

// ── integration check / head / diff ──────────────────────────────────────────

/// The in-progress git operations a worktree can be in, paired with the state
/// file that marks each. Order is the answer order when several are present.
mod operation_markers;
#[cfg(test)]
use operation_markers::active_operation_marker_paths;
use operation_markers::{active_worktree_operation, ACTIVE_OPERATION_MARKERS};

/// Refuse destructive or review-sensitive actions unless a present worktree is on its recorded
/// task branch and has no in-progress git operation. If the directory has already been reclaimed,
/// callers may safely fall back to the branch ref in the parent repository.
pub fn require_worktree_branch_ready(
    worktree: &TaskWorktree,
    action: &str,
) -> Result<(), WorktreeStateRefusal> {
    const DISCARD_INSTRUCTION: &str =
        "to throw the work away instead, use work(action=\"discard\") on the task.";
    match Path::new(&worktree.path).try_exists() {
        Ok(false) => return Ok(()),
        Ok(true) => {}
        Err(e) => {
            return Err(WorktreeStateRefusal::new(
                "worktree_uninspectable",
                format!(
                    "Refusing to {action}: cannot inspect worktree path {}: {e}",
                    worktree.path
                ),
            ))
        }
    }

    let _git = task_git_scope(worktree, &worktree.branch)
        .map_err(|error| WorktreeStateRefusal::new("worktree_uninspectable", error))?;
    if let Some(operation) = active_worktree_operation(&worktree.path)? {
        return Err(WorktreeStateRefusal::new(
            "worktree_operation_in_progress",
            format!(
                "Refusing to {action}: worktree has an in-progress {operation}. Finish or abort the {operation}, then retry; {DISCARD_INSTRUCTION}"
            ),
        ));
    }

    match git(&worktree.path, &["symbolic-ref", "--quiet", "--short", "HEAD"]) {
        Ok(actual) if actual == worktree.branch => Ok(()),
        Ok(actual) => Err(WorktreeStateRefusal::new(
            "worktree_head_mismatch",
            format!(
                "Refusing to {action}: worktree is on branch {actual}, but this task is recorded on {}. Check out {} in {} and retry; {DISCARD_INSTRUCTION}",
                worktree.branch, worktree.branch, worktree.path
            ),
        )),
        Err(_) => {
            let state = match git(&worktree.path, &["rev-parse", "--short=12", "HEAD"]) {
                Ok(sha) if !sha.is_empty() => format!("detached at {sha}"),
                _ => "not on a branch".to_string(),
            };
            Err(WorktreeStateRefusal::new(
                "worktree_head_mismatch",
                format!(
                    "Refusing to {action}: worktree HEAD is {state}, but this task is recorded on {}. Check out {} in {} and retry; {DISCARD_INSTRUCTION}",
                    worktree.branch, worktree.branch, worktree.path
                ),
            ))
        }
    }
}

/// Whether a retained task branch carries delivered work and whether that work is merged.
/// `merged` follows `is_worktree_commit_integrated`: ancestry, a tree-level no-op merge (squash
/// merges), or patch equivalence of every task commit (cherry-picks).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeDeliveryFacts {
    pub branch: String,
    pub integration_ref: String,
    pub commits_ahead: u64,
    pub has_task_commits: bool,
    pub merged: bool,
}

/// Classify one retained task branch against the checked-out integration ref.
/// A branch at its launch base is not a delivery, while a non-empty branch whose
/// final tree is already integrated (including a squash merge) is merged work.
pub fn worktree_delivery_facts(worktree: &TaskWorktree) -> Option<WorktreeDeliveryFacts> {
    let integration_ref = integration_branch(&worktree.repo_root).ok()?;
    worktree_delivery_facts_at_ref(worktree, &integration_ref)
}

pub fn observed_dirty_paths(worktree: &TaskWorktree) -> Option<Vec<String>> {
    let _git = task_git_scope(worktree, &worktree.branch).ok()?;
    let output = git_raw(
        &worktree.path,
        &["status", "--porcelain=v1", "-z", "--untracked-files=all"],
    )
    .ok()?;
    if !output.status.success() {
        return None;
    }
    Some(
        porcelain_z_entries(&String::from_utf8_lossy(&output.stdout))
            .into_iter()
            .flat_map(|entry| entry.paths)
            .collect(),
    )
}

pub fn worktree_delivery_facts_at_ref(
    worktree: &TaskWorktree,
    integration_ref: &str,
) -> Option<WorktreeDeliveryFacts> {
    let commit_sha = resolve_worktree_head_sha(worktree)?;
    worktree_delivery_facts_at_tips(worktree, integration_ref, &commit_sha, integration_ref)
}

/// List reads freeze both tips so cache keys and the integration verdict describe
/// the same commits, even if the operator checks out or advances a branch mid-read.
pub fn worktree_delivery_facts_at_tips(
    worktree: &TaskWorktree,
    integration_ref: &str,
    commit_sha: &str,
    integration_tip: &str,
) -> Option<WorktreeDeliveryFacts> {
    let task_range = format!("{}..{commit_sha}", worktree.base_sha);
    let task_commits = git(&worktree.repo_root, &["rev-list", "--count", &task_range])
        .ok()?
        .parse::<u64>()
        .ok()?;
    if task_commits == 0 {
        return Some(WorktreeDeliveryFacts {
            branch: worktree.branch.clone(),
            integration_ref: integration_ref
                .strip_prefix("refs/heads/")
                .unwrap_or(integration_ref)
                .to_string(),
            commits_ahead: 0,
            has_task_commits: false,
            merged: false,
        });
    }
    let ahead_range = format!("{integration_tip}..{commit_sha}");
    let commits_ahead = git(&worktree.repo_root, &["rev-list", "--count", &ahead_range])
        .ok()?
        .parse::<u64>()
        .ok()?;
    let has_task_commits = task_commits > 0;
    let merged = has_task_commits
        && is_worktree_commit_integrated_at_ref(worktree, commit_sha, integration_tip);
    Some(WorktreeDeliveryFacts {
        branch: worktree.branch.clone(),
        integration_ref: integration_ref
            .strip_prefix("refs/heads/")
            .unwrap_or(&integration_ref)
            .to_string(),
        commits_ahead,
        has_task_commits,
        merged,
    })
}

pub fn is_worktree_commit_integrated(worktree: &TaskWorktree, commit_sha: &str) -> bool {
    is_worktree_commit_integrated_at_ref(worktree, commit_sha, "HEAD")
}

fn is_worktree_commit_integrated_at_ref(
    worktree: &TaskWorktree,
    commit_sha: &str,
    integration_ref: &str,
) -> bool {
    if is_commit_integrated_in_repo_at_ref(&worktree.repo_root, commit_sha, integration_ref) {
        return true;
    }
    // The inactivity janitor WIP-commits whatever the worker left dirty (often run
    // artifacts) before reclaiming a directory. That commit sits on top of the real
    // work and is never merged, which made every dirty-then-reclaimed task
    // permanently unacceptable. Walk first-parent past consecutive janitor
    // auto-commits and accept when the underlying work is integrated; the deleted
    // branch tip is still reported loudly with its recovery command, so the
    // auto-committed bytes stay recoverable.
    let mut cursor = commit_sha.to_string();
    for _ in 0..RECLAIM_AUTOCOMMIT_WALK_LIMIT {
        let Ok(subject) = git(&worktree.repo_root, &["log", "-1", "--format=%s", &cursor]) else {
            return false;
        };
        if !is_preservation_commit_subject(subject.trim()) {
            return false;
        }
        let Ok(parent) = git(&worktree.repo_root, &["rev-parse", &format!("{cursor}^")]) else {
            return false;
        };
        let parent = parent.trim().to_string();
        if is_commit_integrated_in_repo_at_ref(&worktree.repo_root, &parent, integration_ref) {
            return true;
        }
        cursor = parent;
    }
    false
}

/// Commit subject the reclaim janitor uses for WIP saves; the finalize integration
/// walk matches it exactly.
pub const RECLAIM_AUTOCOMMIT_SUBJECT: &str = "Preserve uncommitted changes from an interrupted run";
const PREVIOUS_RECLAIM_AUTOCOMMIT_SUBJECT: &str =
    "reclaim: auto-preserved uncommitted changes (NOT reviewed work product)";
const LEGACY_RECLAIM_AUTOCOMMIT_SUBJECT: &str = "alfonso: auto-commit before worktree reclaim";
const RECLAIM_AUTOCOMMIT_WALK_LIMIT: usize = 8;

pub fn is_preservation_commit_subject(subject: &str) -> bool {
    matches!(
        subject,
        RECLAIM_AUTOCOMMIT_SUBJECT
            | PREVIOUS_RECLAIM_AUTOCOMMIT_SUBJECT
            | LEGACY_RECLAIM_AUTOCOMMIT_SUBJECT
    )
}

fn preservation_commit_message(task_id: &str, reason: &str, details: Option<&str>) -> String {
    let mut message = format!("{RECLAIM_AUTOCOMMIT_SUBJECT}\n\nTask: {task_id}\n\nThese changes were saved automatically and have not been reviewed.");
    if let Some(details) = details {
        message.push_str(&format!("\n\n{details}"));
    }
    message.push_str(&format!("\n\nAlfonso-Preserved: {reason}"));
    message
}

fn with_worker_coauthors(mut message: String, coauthors: &str) -> String {
    if !coauthors.is_empty() {
        message.push('\n');
        message.push_str(coauthors);
    }
    message
}

/// Read attribution from the newest worker commit, never from repository hooks or inherited
/// daemon environment. The dispatch base fences out unrelated attribution from parent history.
pub fn worker_commit_coauthors(repo: &str, base: Option<&str>, tip: &str) -> String {
    worker_commit_coauthors_with_git(repo, base, tip, |args| git(repo, args))
}

fn worker_commit_coauthors_with_git(
    repo: &str,
    base: Option<&str>,
    tip: &str,
    mut git: impl FnMut(&[&str]) -> Result<String, String>,
) -> String {
    let trailers = (|| {
        let base = base.filter(|base| is_full_sha(base))?;
        if !is_full_sha(tip) {
            return None;
        }
        git(&["merge-base", "--is-ancestor", base, tip]).ok()?;
        let history = git(&[
            "log",
            "--first-parent",
            "--format=%s%x00%(trailers:key=Alfonso-Preserved,valueonly)%x00%(trailers:key=Co-authored-by)%x00",
            &format!("{base}..{tip}"),
            "--",
        ])
        .ok()?;
        let mut fields = history.split('\0');
        while let (Some(subject), Some(preserved), Some(coauthors)) =
            (fields.next(), fields.next(), fields.next())
        {
            if !preserved.trim().is_empty()
                || is_preservation_commit_subject(subject.trim())
                || subject.trim() == "Carry preserved retry work onto moved base"
            {
                continue;
            }
            // AFT's coauthor setting belongs to the worker shell, not core's agent registry.
            // Copy its emitted trailers rather than guessing an identity from the daemon.
            // Stop at the newest worker commit even when it has no coauthor trailer.
            return Some(coauthors.trim_end().to_owned());
        }
        None
    })()
    .unwrap_or_default();
    if trailers.is_empty() {
        static LOGGED: OnceLock<Mutex<std::collections::HashSet<String>>> = OnceLock::new();
        if LOGGED
            .get_or_init(Default::default)
            .lock()
            .expect("coauthor log poisoned")
            .insert(repo.to_owned())
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] no worker Co-authored-by trailers found since the task base in {repo}; automatic commit will have no coauthor trailer");
        }
    }
    trailers
}

/// True when `commit_sha` is integrated into the repository's checked-out HEAD: it is an
/// ancestor (a merge), merging it changes nothing in HEAD's tree (a squash merge), or every
/// commit it adds has a patch-identical commit on HEAD while HEAD has since changed the same
/// lines (a cherry-pick after the parent moved on). A patch that merges cleanly but would still
/// change HEAD is missing from HEAD, for example a cherry-pick that was later reverted, and is
/// not integrated whatever its patch history says.
fn is_commit_integrated_in_repo(repo_root: &str, commit_sha: &str) -> bool {
    is_commit_integrated_in_repo_at_ref(repo_root, commit_sha, "HEAD")
}

fn is_commit_integrated_in_repo_at_ref(
    repo_root: &str,
    commit_sha: &str,
    integration_ref: &str,
) -> bool {
    if commit_sha.is_empty() {
        return false;
    }
    static CACHE: OnceLock<Mutex<CommitKeyedCache<ContainmentVerdict>>> = OnceLock::new();
    cached_containment(
        &CACHE,
        repo_root,
        commit_sha,
        integration_ref,
        None,
        |tip, target, _| commit_integration_evidence(repo_root, tip, target),
    )
    .is_ok_and(|evidence| evidence.is_some())
}

fn commit_integration_evidence(
    repo_root: &str,
    commit_sha: &str,
    integration_ref: &str,
) -> ContainmentVerdict {
    if is_ancestor(repo_root, commit_sha, integration_ref)? {
        return Ok(Some(Vec::new()));
    }

    let merge = git_probe_merge(
        repo_root,
        &["merge-tree", "--write-tree", integration_ref, commit_sha],
    )?;
    match merge.status.code() {
        // A clean merge: integrated exactly when it leaves HEAD's tree unchanged.
        Some(0) => {
            let merged_tree = String::from_utf8_lossy(&merge.stdout)
                .lines()
                .next()
                .map(|line| line.trim().to_string())
                .unwrap_or_default();
            let parent_tree = git(
                repo_root,
                &["rev-parse", &format!("{integration_ref}^{{tree}}")],
            )
            .map_err(|error| Refusal::new("integration_check_failed", error))?;
            Ok((!merged_tree.is_empty() && merged_tree == parent_tree.trim()).then(Vec::new))
        }
        // Conflicts: HEAD changed the task's lines after it. When `git cherry` finds a
        // patch-identical commit on HEAD for every task commit, the delivery landed by
        // cherry-pick and later work built on it.
        Some(1) => patch_integration_evidence(repo_root, commit_sha, integration_ref, None),
        _ => Err(Refusal::new(
            "integration_check_failed",
            git_failure(&merge),
        )),
    }
}

pub fn read_worktree_head_sha(worktree_path: &str) -> Option<String> {
    git(worktree_path, &["rev-parse", "HEAD"]).ok()
}

/// Head SHA to verify integration against: prefer the live worktree HEAD after callers have
/// validated branch identity, else the task branch ref in the parent repo (so finalize works after
/// the directory was reclaimed).
pub fn resolve_worktree_head_sha(worktree: &TaskWorktree) -> Option<String> {
    if Path::new(&worktree.path).is_dir() {
        let _git = task_git_scope(worktree, &worktree.branch).ok()?;
        return read_worktree_head_sha(&worktree.path);
    }
    git(&worktree.repo_root, &["rev-parse", &worktree.branch]).ok()
}

/// The cleanup dirty gate distinguishes worker-authored state from files produced by the
/// worktree runtime. A clean tree is handled separately so callers can keep the existing
/// status-read failure behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorktreeDirtyClassification {
    Clean,
    Droppings,
    Authored,
}

/// The reclaim dirty gate's status listing: every untracked leaf, plus the ignored paths
/// that `--ignored=matching` reports.
pub(crate) fn reclaim_dirty_status_listing(worktree_path: &str) -> Result<String, String> {
    let mut command = crate::git_policy::operation_command(
        Path::new(worktree_path),
        OsStr::new("git"),
        OsStr::new("status"),
    )?;
    command.args([
        "status",
        "--porcelain=v1",
        "--untracked-files=all",
        "--ignored=matching",
        "-z",
    ]);
    let output = run_core_git(command, None, Instant::now() + CORE_GIT_TIMEOUT)
        .map_err(|error| format!("worktree status: {error}"))?;
    if !output.status.success() {
        return Err(format!("worktree status: {}", git_failure(&output)));
    }
    String::from_utf8(output.stdout).map_err(|_| "worktree status contains a non-UTF-8 path".into())
}

/// Classify the status of a live task worktree before destructive cleanup.
///
/// Treat tracked changes as authored. Ignored paths outside the authored `.cortexkit/prefrontal`
/// locations are runtime residue. An ignored path that is or contains an authored location is
/// residue only while every file under it is either unchanged since core hydrated it (per the
/// `<path>.hydrated` manifest) or byte-identical to the primary checkout. Non-ignored untracked
/// files are residue only for `CACHEDIR.TAG`, `*.lease`, and unchanged hydrated copies; classify
/// all other changes as authored so unknown residue cannot discard worker state.
pub fn classify_reclaim_dirty_status(
    worktree_path: &str,
    primary_checkout_path: &str,
) -> Result<WorktreeDirtyClassification, String> {
    classify_reclaim_status_listing(
        worktree_path,
        primary_checkout_path,
        &reclaim_dirty_status_listing(worktree_path)?,
    )
}

pub(crate) fn classify_reclaim_status_listing(
    worktree_path: &str,
    primary_checkout_path: &str,
    status: &str,
) -> Result<WorktreeDirtyClassification, String> {
    if status.is_empty() {
        return Ok(WorktreeDirtyClassification::Clean);
    }

    let manifest = read_hydration_manifest(worktree_path);
    if !fallback_hidden_reclaim_paths(worktree_path, manifest.as_ref())?.is_empty() {
        return Ok(WorktreeDirtyClassification::Authored);
    }
    for record in porcelain_z_records(status.as_bytes(), PorcelainRenameColumns::Index) {
        let Some(code) = record.text_code() else {
            return Ok(WorktreeDirtyClassification::Authored);
        };
        let path = record.text_path();
        if !authored_reclaim_entry_paths(
            code,
            path,
            Path::new(worktree_path),
            Path::new(primary_checkout_path),
            manifest.as_ref(),
        )
        .is_empty()
        {
            return Ok(WorktreeDirtyClassification::Authored);
        }
    }
    Ok(WorktreeDirtyClassification::Droppings)
}

/// One status entry that `classify_reclaim_dirty_status` treats as worker-authored: the
/// two-letter porcelain code and the path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthoredLeftover {
    pub code: String,
    pub path: String,
}

/// The status entries that make a worktree count as authored-dirty, by the same rules as
/// `classify_reclaim_dirty_status`. Used to name the leftovers to the operator and to list
/// the untracked and ignored ones beside a saved patch.
pub fn authored_reclaim_leftovers(
    worktree_path: &str,
    primary_checkout_path: &str,
) -> Result<Vec<AuthoredLeftover>, String> {
    authored_leftovers_from_status_listing(
        worktree_path,
        primary_checkout_path,
        &reclaim_dirty_status_listing(worktree_path)?,
    )
}

pub(crate) fn authored_leftovers_from_status_listing(
    worktree_path: &str,
    primary_checkout_path: &str,
    status: &str,
) -> Result<Vec<AuthoredLeftover>, String> {
    let manifest = read_hydration_manifest(worktree_path);
    let hidden = fallback_hidden_reclaim_paths(worktree_path, manifest.as_ref())?;
    let mut leftovers: Vec<_> = hidden
        .iter()
        .map(|path| AuthoredLeftover {
            code: "!!".to_string(),
            path: path.clone(),
        })
        .collect();
    for record in porcelain_z_records(status.as_bytes(), PorcelainRenameColumns::Index) {
        let code = record
            .text_code()
            .unwrap_or_else(|| std::str::from_utf8(record.record).unwrap());
        let path = record.text_path();
        for path in authored_reclaim_entry_paths(
            code,
            path,
            Path::new(worktree_path),
            Path::new(primary_checkout_path),
            manifest.as_ref(),
        ) {
            if code == "!!" && hidden.contains(&path) {
                continue;
            }
            leftovers.push(AuthoredLeftover {
                code: code.to_string(),
                path,
            });
        }
    }
    Ok(leftovers)
}

/// Return the paths that must be kept, not just whether the status record blocks cleanup.
/// Ignored directories can hide both unchanged copies from the primary checkout and authored
/// files, so cleanup admission and the leftover listing must use the same preservation rules.
fn authored_reclaim_entry_paths(
    code: &str,
    path: &str,
    worktree: &Path,
    primary: &Path,
    manifest: Option<&HydrationManifest>,
) -> Vec<String> {
    let authored_wip_path = is_authored_reclaim_path(path);
    match code {
        "!!" if !authored_wip_path => Vec::new(),
        "!!" => ignored_reclaim_path_offenders(worktree, primary, path, manifest),
        "??" if (!authored_wip_path && is_runtime_residue_path(path))
            || is_unchanged_hydrated_leaf(worktree, path, manifest) =>
        {
            Vec::new()
        }
        _ => vec![path.to_string()],
    }
}

/// File name of the patch that preserves a terminal task's uncommitted leftovers when its
/// worktree is reclaimed. It sits in the task-output directory beside the task's transcript.
pub fn leftovers_patch_file_name(task_id: &str) -> String {
    format!("{task_id}{}", crate::task_output::LEFTOVERS_PATCH_SUFFIX)
}

/// Save a worktree's uncommitted state before removal: `git diff HEAD --binary` for tracked
/// changes, then a commented listing of the untracked and ignored authored paths, whose
/// contents a diff against HEAD does not carry. Returns the written file.
pub fn save_worktree_leftovers_patch(
    worktree: &TaskWorktree,
    output_dir: &Path,
    task_id: &str,
) -> Result<PathBuf, String> {
    let _git = task_git_scope(worktree, task_id)?;
    let diff = git_raw(&worktree.path, &["diff", "HEAD", "--binary"])
        .map_err(|refusal| format!("git diff HEAD: {}", refusal.message))?;
    if !diff.status.success() {
        return Err(format!("git diff HEAD: {}", git_failure(&diff)));
    }
    let leftovers = authored_reclaim_leftovers(&worktree.path, &worktree.repo_root)?;
    let mut body = format!(
        "# Uncommitted leftovers of task {task_id}, saved before its worktree was reclaimed.\n# worktree: {}\n# branch: {}\n",
        worktree.path, worktree.branch
    );
    body.push_str(&String::from_utf8_lossy(&diff.stdout));
    let untracked = leftovers
        .iter()
        .filter(|entry| entry.code == "??" || entry.code == "!!")
        .collect::<Vec<_>>();
    if !untracked.is_empty() {
        body.push_str("\n# Untracked or ignored paths (contents not included):\n");
        for entry in untracked {
            body.push_str(&format!("# {} {}\n", entry.code, entry.path));
        }
    }
    std::fs::create_dir_all(output_dir)
        .map_err(|error| format!("create {}: {error}", output_dir.display()))?;
    let target = output_dir.join(leftovers_patch_file_name(task_id));
    let temporary = output_dir.join(format!(
        ".{}.{}.tmp",
        leftovers_patch_file_name(task_id),
        std::process::id()
    ));
    crate::tracked_io::write(
        prefrontal_core::write_ledger::Domain::PreservationGit,
        task_id,
        &temporary,
        body,
    )
    .map_err(|error| format!("write {}: {error}", temporary.display()))?;
    std::fs::rename(&temporary, &target).map_err(|error| {
        let _ = std::fs::remove_file(&temporary);
        format!("rename to {}: {error}", target.display())
    })?;
    Ok(target)
}

fn is_authored_reclaim_path(path: &str) -> bool {
    // Git collapses an ignored directory to the highest ignored ancestor it reports, so a repo
    // that ignores `.cortexkit/` answers `!! .cortexkit/` for an authored plan two levels down.
    // Select an ancestor that is or contains the authored subtree so the classifier walks it and
    // protects the whole record when any regular file differs from the primary checkout.
    let trimmed = path.trim_end_matches('/');
    trimmed == PARTIALLY_TRACKED_HYDRATE_DIR
        || PARTIALLY_TRACKED_HYDRATE_DIR
            .strip_prefix(trimmed)
            .is_some_and(|rest| rest.starts_with('/'))
        || trimmed == NAMED_INTERNAL_DOCS_HYDRATE_DIR
        || trimmed
            .strip_prefix(NAMED_INTERNAL_DOCS_HYDRATE_DIR)
            .is_some_and(|rest| rest.starts_with('/'))
        || NAMED_INTERNAL_DOCS_HYDRATE_DIR
            .strip_prefix(trimmed)
            .is_some_and(|rest| rest.starts_with('/'))
        || is_meaningful_prefrontal_path(path)
}

/// Worker-authored paths under one ignored record, with a trailing `/` for unreadable directories.
/// A leaf that matches the hydration manifest or the primary checkout is disposable.
/// A manifest match is enough when the primary's copy changed after hydration.
fn ignored_reclaim_path_offenders(
    worktree_root: &Path,
    primary_root: &Path,
    relative_path: &str,
    manifest: Option<&HydrationManifest>,
) -> Vec<String> {
    let relative = relative_path.trim_end_matches('/');
    let build_directory = configured_local_build_directory(worktree_root);
    let mut offenders = Vec::new();
    collect_ignored_reclaim_offenders(
        worktree_root,
        primary_root,
        relative,
        manifest,
        build_directory.as_deref(),
        &mut offenders,
    );
    offenders
}

fn collect_ignored_reclaim_offenders(
    worktree_root: &Path,
    primary_root: &Path,
    relative: &str,
    manifest: Option<&HydrationManifest>,
    build_directory: Option<&str>,
    offenders: &mut Vec<String>,
) {
    if disposable_preservation_path(Path::new(relative), build_directory) {
        return;
    }
    let worktree_path = worktree_root.join(relative);
    let Ok(metadata) = std::fs::symlink_metadata(&worktree_path) else {
        offenders.push(relative.to_string());
        return;
    };
    if !metadata.is_dir() {
        let disposable = is_unmodified_hydrated_leaf(worktree_root, relative, manifest)
            || (metadata.is_file()
                && regular_files_have_same_bytes(&worktree_path, &primary_root.join(relative)));
        if !disposable {
            offenders.push(relative.to_string());
        }
        return;
    }
    let Ok(entries) = std::fs::read_dir(&worktree_path) else {
        offenders.push(format!("{relative}/"));
        return;
    };
    let mut children = Vec::new();
    for entry in entries {
        let Ok(entry) = entry else {
            offenders.push(format!("{relative}/"));
            return;
        };
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            // A non-UTF-8 name cannot be matched against the manifest or named to the operator
            // reliably, so the directory holding it is treated as worker output.
            offenders.push(format!("{relative}/"));
            return;
        };
        children.push(name);
    }
    children.sort();
    for name in children {
        let child = if relative.is_empty() {
            name
        } else {
            format!("{relative}/{name}")
        };
        collect_ignored_reclaim_offenders(
            worktree_root,
            primary_root,
            &child,
            manifest,
            build_directory,
            offenders,
        );
    }
}

/// True when `relative` is a file or symlink core hydrated into this worktree and it still has
/// the fingerprint the hydration manifest recorded for it.
fn is_unchanged_hydrated_leaf(
    worktree_root: &Path,
    relative: &str,
    manifest: Option<&HydrationManifest>,
) -> bool {
    let relative = relative.trim_end_matches('/');
    manifest
        .and_then(|manifest| manifest.files.get(relative))
        .is_some_and(|expected| {
            let path = worktree_root.join(relative);
            #[cfg(windows)]
            if expected.starts_with("windows-metadata-v1:") {
                return hydration_fs::Root::open(worktree_root)
                    .ok()
                    .and_then(|root| hydration_fs::leaf_fingerprint(&root, &path))
                    .as_ref()
                    == Some(expected);
            }
            hydration_leaf_fingerprint(&path).as_ref() == Some(expected)
        })
}

fn is_unmodified_hydrated_leaf(
    worktree_root: &Path,
    relative: &str,
    manifest: Option<&HydrationManifest>,
) -> bool {
    let relative = relative.trim_end_matches('/');
    if manifest.is_some_and(|manifest| manifest.fallback_hidden_files.contains(relative)) {
        return false;
    }
    if hydrated_link_matches(worktree_root, relative, manifest)
        .unwrap_or_else(|| hydration_stamp_matches(worktree_root, relative, manifest))
        || is_unchanged_hydrated_leaf(worktree_root, relative, manifest)
    {
        return true;
    }
    // Regular-file digest fallbacks run only in a budgeted comparison pass.
    // Legacy links are cheap to compare because read_link never follows them.
    hydration_stamp(&worktree_root.join(relative)).is_some_and(|stamp| stamp.symlink)
        && manifest
            .and_then(|m| m.content_digests.get(relative))
            .is_some_and(|expected| {
                hydration_content_digest(worktree_root, &worktree_root.join(relative)).as_ref()
                    == Some(expected)
            })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct HydrationStamp {
    size: u64,
    seconds: i64,
    nanos: u32,
    symlink: bool,
}

fn hydration_stamp(path: &Path) -> Option<HydrationStamp> {
    let metadata = std::fs::symlink_metadata(path).ok()?;
    if !metadata.is_file() && !metadata.file_type().is_symlink() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some(HydrationStamp {
            size: metadata.len(),
            seconds: metadata.mtime(),
            nanos: metadata.mtime_nsec() as u32,
            symlink: metadata.file_type().is_symlink(),
        })
    }
    #[cfg(not(unix))]
    {
        let modified = metadata
            .modified()
            .ok()?
            .duration_since(std::time::UNIX_EPOCH)
            .ok()?;
        Some(HydrationStamp {
            size: metadata.len(),
            seconds: modified.as_secs() as i64,
            nanos: modified.subsec_nanos(),
            symlink: metadata.file_type().is_symlink(),
        })
    }
}

fn recorded_hydration_stamp(
    manifest: &HydrationManifest,
    relative: &str,
) -> Option<HydrationStamp> {
    if let Some(stamp) = manifest.file_stamps.get(relative) {
        return Some(stamp.clone());
    }
    // Version-one Unix fingerprints already recorded size and mtime. Read those
    // fields instead of hashing every leaf to upgrade an older sidecar.
    let fields: Vec<_> = manifest.files.get(relative)?.split(':').collect();
    if fields.len() != 10 || fields[0] != "metadata-v1" {
        return None;
    }
    Some(HydrationStamp {
        size: fields[4].parse().ok()?,
        seconds: fields[5].parse().ok()?,
        nanos: fields[6].parse().ok()?,
        symlink: fields[1] == "symlink",
    })
}

fn hydration_stamp_matches(
    root: &Path,
    relative: &str,
    manifest: Option<&HydrationManifest>,
) -> bool {
    let Some(expected) = manifest.and_then(|m| recorded_hydration_stamp(m, relative)) else {
        return false;
    };
    hydration_stamp(&root.join(relative)).as_ref() == Some(&expected)
}

fn hydrated_link_matches(
    root: &Path,
    relative: &str,
    manifest: Option<&HydrationManifest>,
) -> Option<bool> {
    let expected = manifest?.link_targets.get(relative)?;
    Some(hydrated_link_bytes(root, relative).is_ok_and(|target| target == *expected))
}

fn hydrated_link_bytes(root: &Path, relative: &str) -> std::io::Result<Vec<u8>> {
    #[cfg(unix)]
    {
        let target = std::fs::read_link(root.join(relative))?;
        Ok(platform::path_bytes(target.as_os_str())?.to_vec())
    }
    #[cfg(windows)]
    {
        hydration_fs::read_leaf_link(&hydration_fs::Root::open(root)?, &root.join(relative))
    }
}

const HYDRATION_HASH_PASS_FILES: usize = 64;
const HYDRATION_HASH_PASS_BYTES: u64 = 16 * 1024 * 1024;

struct HydrationComparison {
    files: usize,
    bytes: u64,
    changed: bool,
}

impl Default for HydrationComparison {
    fn default() -> Self {
        Self {
            files: HYDRATION_HASH_PASS_FILES,
            bytes: HYDRATION_HASH_PASS_BYTES,
            changed: false,
        }
    }
}

impl HydrationComparison {
    fn persist(&self, cwd: &str, manifest: Option<&HydrationManifest>) -> Result<(), String> {
        if self.changed {
            if let Some(manifest) = manifest {
                write_hydration_manifest(cwd, manifest)?;
            }
        }
        Ok(())
    }

    fn unmodified(
        &mut self,
        root: &Path,
        relative: &str,
        manifest: &mut Option<HydrationManifest>,
    ) -> Result<bool, String> {
        let Some(m) = manifest.as_mut() else {
            return Ok(false);
        };
        if m.fallback_hidden_files.contains(relative) {
            return Ok(false);
        }
        let Some(current) = hydration_stamp(&root.join(relative)) else {
            return Ok(false);
        };
        if current.symlink {
            if let Some(matches) = hydrated_link_matches(root, relative, Some(m)) {
                return Ok(matches);
            }
        }
        if let Some(expected) = recorded_hydration_stamp(m, relative) {
            if current == expected {
                return Ok(true);
            }
            if is_unchanged_hydrated_leaf(root, relative, Some(m)) {
                return Ok(true);
            }
            if current.size != expected.size || current.symlink != expected.symlink {
                return Ok(false);
            }
        } else if is_unchanged_hydrated_leaf(root, relative, Some(m)) {
            return Ok(true);
        }
        if m.compared_stamps.get(relative) == Some(&current) {
            return Ok(false);
        }
        let Some(digest) = m.content_digests.get(relative) else {
            return Ok(false);
        };
        if current.size > HYDRATION_HASH_PASS_BYTES {
            return Ok(false);
        }
        if self.files == 0 || current.size > self.bytes {
            return Err("hydration comparison deferred: hash budget exhausted; retained worktree for another pass".into());
        }
        self.files -= 1;
        self.bytes -= current.size;
        let unchanged = hydration_content_digest_bounded(root, &root.join(relative), current.size)
            .as_ref()
            == Some(digest);
        if unchanged {
            m.file_stamps.insert(relative.to_string(), current);
            if let Ok(target) = hydrated_link_bytes(root, relative) {
                m.link_targets.insert(relative.to_string(), target);
            }
        } else {
            m.compared_stamps.insert(relative.to_string(), current);
        }
        self.changed = true;
        Ok(unchanged)
    }
}

fn fallback_hidden_reclaim_paths(
    worktree_path: &str,
    manifest: Option<&HydrationManifest>,
) -> Result<BTreeSet<String>, String> {
    let Some(manifest) = manifest.filter(|manifest| !manifest.fallback_hidden_files.is_empty())
    else {
        return Ok(BTreeSet::new());
    };
    // Ask Git for untracked leaves so stale fallback records cannot turn a
    // deleted or already committed file into an authored-dirty checkout.
    let ignored = pruned_ignored_leaves(worktree_path)?;
    Ok(ignored
        .into_iter()
        .filter_map(|path| {
            path.to_str()
                .map(git_relative_key)
                .filter(|path| manifest.fallback_hidden_files.contains(path.as_ref()))
                .map(std::borrow::Cow::into_owned)
        })
        .collect())
}

fn regular_files_have_same_bytes(worktree_path: &Path, primary_path: &Path) -> bool {
    let Ok(worktree_metadata) = std::fs::symlink_metadata(worktree_path) else {
        return false;
    };
    let Ok(primary_metadata) = std::fs::symlink_metadata(primary_path) else {
        return false;
    };
    if !worktree_metadata.is_file()
        || worktree_metadata.file_type().is_symlink()
        || !primary_metadata.is_file()
        || primary_metadata.file_type().is_symlink()
        || worktree_metadata.len() != primary_metadata.len()
    {
        return false;
    }

    let Ok(mut worktree_file) = std::fs::File::open(worktree_path) else {
        return false;
    };
    let Ok(mut primary_file) = std::fs::File::open(primary_path) else {
        return false;
    };
    let mut worktree_buffer = [0_u8; 64 * 1024];
    let mut primary_buffer = [0_u8; 64 * 1024];
    let mut remaining = worktree_metadata.len();
    while remaining > 0 {
        let chunk_len = remaining.min(worktree_buffer.len() as u64) as usize;
        if worktree_file
            .read_exact(&mut worktree_buffer[..chunk_len])
            .is_err()
            || primary_file
                .read_exact(&mut primary_buffer[..chunk_len])
                .is_err()
            || worktree_buffer[..chunk_len] != primary_buffer[..chunk_len]
        {
            return false;
        }
        remaining -= chunk_len as u64;
    }
    true
}

fn is_runtime_residue_path(path: &str) -> bool {
    let basename = path
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(path);
    basename == "CACHEDIR.TAG" || basename.ends_with(".lease")
}

/// Outcome of a pre-reclaim WIP commit. Reclaim must not delete a checkout after a
/// failure or an explicit refusal to release untracked files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WipCommitOutcome {
    /// Tree was clean: nothing to preserve.
    Clean,
    /// Dirty changes committed to the branch at this SHA.
    Committed(String),
    /// Only untracked paths excluded from staging remain; the owner can remove them.
    SkippedUntracked(SkippedUntrackedReclaimPaths),
    /// Tree is dirty but the status/add/commit chain failed; do NOT delete the directory.
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedUntrackedReclaimPaths {
    pub witness: PathBuf,
    pub total: usize,
    pub sample: Vec<PathBuf>,
}

/// Commit any uncommitted worktree changes to its task branch so they are preserved on the
/// branch ref before the directory is reclaimed.
pub fn commit_worktree_changes(worktree_path: &str, task_id: &str) -> WipCommitOutcome {
    commit_worktree_changes_with_base(worktree_path, task_id, None)
}

pub fn commit_worktree_changes_with_base(
    worktree_path: &str,
    task_id: &str,
    base_sha: Option<&str>,
) -> WipCommitOutcome {
    commit_reclaim_changes(
        worktree_path,
        task_id,
        base_sha,
        ReclaimPreservation::Retain,
    )
}

pub fn commit_released_worktree_changes(
    worktree_path: &str,
    task_id: &str,
    base_sha: &str,
) -> WipCommitOutcome {
    commit_reclaim_changes(
        worktree_path,
        task_id,
        Some(base_sha),
        ReclaimPreservation::Release,
    )
}

fn meaningful_ignored_prefrontal_paths(
    worktree_path: &str,
    ignored: &[PathBuf],
    manifest: &mut Option<HydrationManifest>,
) -> Result<Vec<String>, String> {
    // Without a manifest, copied internal material cannot be distinguished from authored files.
    if !has_ignored_hydration_inventory(manifest.as_ref()) {
        return Ok(Vec::new());
    }
    let mut comparison = HydrationComparison::default();
    let mut authored = Vec::new();

    // Retain authored ignored files on disk, but don't hold a checkout for unchanged copies.
    for path in ignored {
        let Some(path) = path.to_str().map(git_relative_key) else {
            continue;
        };
        let m = manifest.as_ref().unwrap();
        if (m.fallback_hidden_files.contains(path.as_ref())
            || m.roots.contains(PARTIALLY_TRACKED_HYDRATE_DIR)
                && is_meaningful_prefrontal_path(&path))
            && !comparison.unmodified(Path::new(worktree_path), &path, manifest)?
        {
            authored.push(path.into_owned());
        }
    }
    comparison.persist(worktree_path, manifest.as_ref())?;
    Ok(authored)
}

fn has_ignored_hydration_inventory(manifest: Option<&HydrationManifest>) -> bool {
    manifest.is_some_and(|manifest| {
        manifest.roots.contains(PARTIALLY_TRACKED_HYDRATE_DIR)
            || !manifest.fallback_hidden_files.is_empty()
    })
}

fn is_meaningful_prefrontal_path(path: &str) -> bool {
    let relative = path
        .strip_prefix(PARTIALLY_TRACKED_HYDRATE_DIR)
        .and_then(|p| p.strip_prefix('/'))
        .unwrap_or(path);
    let first = relative.split('/').next().unwrap_or(relative);
    if relative.contains('/') || path.ends_with('/') {
        // A subtree entry (or a bare directory line): authored only if the
        // top-level directory is on the allowlist.
        ALFONSO_AUTHORED_SUBDIRS.contains(&first)
    } else {
        // A loose root file: authored ledgers/notes are markdown; generated
        // sentinels (.hydrated, CACHEDIR.TAG, .DS_Store) never are.
        relative.ends_with(ALFONSO_AUTHORED_ROOT_EXTENSION)
    }
}

#[cfg(test)]
fn verify_reclaimable_status(
    worktree_path: &str,
    accepted: &[PathBuf],
) -> Result<(), WipCommitOutcome> {
    PreservationInputs::read(worktree_path).verify_after_staging(worktree_path, accepted)
}

fn verify_reclaimable_status_with(
    worktree_path: &str,
    accepted: &[PathBuf],
    ignored: &[String],
    manifest: Option<&HydrationManifest>,
) -> Result<(), WipCommitOutcome> {
    if !ignored.is_empty() {
        return Err(WipCommitOutcome::Failed(format!(
            "meaningful ignored Alfonso files remain uncommitted: {}",
            ignored.join(", ")
        )));
    }
    let status = git_raw(
        worktree_path,
        &[
            "status",
            "--porcelain",
            "--untracked-files=all",
            "--ignore-submodules=none",
            "-z",
        ],
    )
    .map_err(|e| WipCommitOutcome::Failed(format!("post-commit status: {e}")))?;
    if !status.status.success() {
        return Err(WipCommitOutcome::Failed(format!(
            "post-commit status: {}",
            git_failure(&status)
        )));
    }
    let records = porcelain_z_records(&status.stdout, PorcelainRenameColumns::Either);
    #[cfg(windows)]
    for entry in porcelain_z_records(&status.stdout, PorcelainRenameColumns::Either) {
        for raw in std::iter::once(entry.path()).chain(entry.original_path) {
            platform::git_path(raw).map_err(|error| WipCommitOutcome::Failed(error.to_string()))?;
        }
    }
    let remaining: Vec<_> = records
        .filter(|entry| {
            entry.code() != Some(b"??")
                || !std::str::from_utf8(entry.path()).is_ok_and(|path| {
                    is_unmodified_hydrated_leaf(Path::new(worktree_path), path, manifest)
                })
        })
        .collect();
    if remaining.is_empty() {
        return Ok(());
    }
    // Check the same exclusions used by staging, not the repository's ignore rules.
    // A newly written source file can also show up as `??`, but it needs a normal retry.
    if remaining.iter().all(|entry| entry.code() == Some(b"??")) {
        let configured = configured_local_build_directory(Path::new(worktree_path));
        let exclusions: Vec<_> = disposable_exclude_patterns(configured.as_deref())
            .into_iter()
            .map(|pattern| format!("--exclude={pattern}"))
            .collect();
        let mut args = vec!["ls-files", "--others", "--ignored", "-z"];
        args.extend(exclusions.iter().map(String::as_str));
        if let Ok(skipped) = git_raw(worktree_path, &args) {
            if skipped.status.success() {
                let skipped: HashSet<_> = skipped.stdout.split(|byte| *byte == 0).collect();
                let paths: Vec<_> = remaining
                    .iter()
                    .map(|entry| platform::git_path(entry.path()))
                    .collect::<std::io::Result<_>>()
                    .map_err(|error| WipCommitOutcome::Failed(error.to_string()))?;
                if remaining.iter().zip(&paths).all(|(entry, path)| {
                    let path = Path::new(path);
                    skipped.contains(entry.path())
                        && accepted
                            .binary_search_by(|accepted| accepted.as_path().cmp(path))
                            .is_err()
                }) {
                    return Err(WipCommitOutcome::SkippedUntracked(
                        SkippedUntrackedReclaimPaths {
                            witness: PathBuf::from(paths[0]),
                            total: remaining.len(),
                            sample: paths.into_iter().take(10).map(PathBuf::from).collect(),
                        },
                    ));
                }
            }
        }
    }
    let remaining: Vec<_> = remaining
        .iter()
        .map(|entry| {
            let paths = std::iter::once(entry.path())
                .chain(entry.original_path)
                .map(platform::git_path)
                .collect::<std::io::Result<Vec<_>>>()?;
            Ok(format!(
                "{} {paths:?}",
                entry.text_code().unwrap_or("<unknown>")
            ))
        })
        .collect::<std::io::Result<_>>()
        .map_err(|error| WipCommitOutcome::Failed(error.to_string()))?;
    Err(WipCommitOutcome::Failed(format!(
        "worktree remains dirty after WIP commit (including possible submodule edits): {remaining:?}"
    )))
}

// ── removal ──

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct WorktreeCachePurgeResult {
    /// Best-effort increase in filesystem free space; concurrent writes can reduce it to zero.
    pub bytes_reclaimed: u64,
    pub deletions: Vec<(String, u64)>,
    pub errors: Vec<String>,
    pub seed_notices: Vec<String>,
    /// Activity or a busy lock prevented disposal; an unavailable seed optimization does not.
    pub retry: bool,
}

/// Once a worker stops, cached dependencies need not occupy its checkout. A retry
/// reinstalls or hydrates them. Removal still excludes source and tracked files,
/// and declared artifacts must be saved before their containing cache is deleted.
pub const REGENERABLE_BUILD_OUTPUT_PATHS: &[&str] = &[
    "target",
    "dist",
    ".turbo/cache",
    ".next/cache",
    "node_modules",
    ".pnpm",
    ".pnpm-store",
    ".bun",
    ".yarn/cache",
];

/// Directory names that hold regenerable build output or installed dependencies wherever they
/// appear in a checkout. A wholly ignored directory counts as build output only when its last
/// path component is one of these (or it ends in one of the two-component entries of
/// `REGENERABLE_BUILD_OUTPUT_PATHS`, such as `.yarn/cache`), or it is the checkout's configured
/// Cargo target directory. Everything else git ignores, such as `.cortexkit/` worker reports,
/// `.env` files and local configuration, is never selected.
const BUILD_OUTPUT_DIRECTORY_NAMES: &[&str] = &[
    "target",
    "node_modules",
    "dist",
    ".pnpm",
    ".pnpm-store",
    ".bun",
    ".turbo",
    ".next",
];

/// Discovery is one git process; these bound it on a very large or slow checkout.
const BUILD_OUTPUT_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(30);
const BUILD_OUTPUT_DISCOVERY_OUTPUT_CAP: usize = 64 * 1024 * 1024;

#[cfg(test)]
thread_local! {
    static GIT_SPAWNS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Number of git processes this thread has started through the helpers that call
/// `note_git_spawn`. Tests compare it before and after a call to prove how many git processes
/// build-output discovery costs.
#[cfg(test)]
pub fn git_spawn_count_for_test() -> usize {
    GIT_SPAWNS.with(|count| count.get())
}

#[cfg(any(test, feature = "test-support"))]
static RECLAIM_GIT_SPAWNS: PoolCounters = Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
pub fn git_spawn_count_at_for_test(cwd: &str) -> u64 {
    pool_counter_count(&RECLAIM_GIT_SPAWNS, cwd)
}

fn note_git_spawn_at(_cwd: &str) {
    note_git_spawn();
    #[cfg(any(test, feature = "test-support"))]
    increment_pool_counter(&RECLAIM_GIT_SPAWNS, _cwd);
}

/// Git processes started per directory and subcommand, so a test can assert that a
/// maintenance pass ran, say, no `ls-files` in one checkout or one `worktree list` per
/// repository without counting unrelated git work in the same directory.
#[cfg(any(test, feature = "test-support"))]
static GIT_COMMANDS: PoolCounters = Mutex::new(std::collections::BTreeMap::new());

/// The subcommand a git argument list runs: the first argument that is not an option,
/// plus the next one for `worktree`, whose action (`list`, `add`, ...) is what matters.
#[cfg(any(test, feature = "test-support"))]
fn git_subcommand(args: &[&str]) -> String {
    let mut words = args.iter().skip_while(|arg| arg.starts_with('-'));
    match words.next() {
        Some(&"worktree") => format!("worktree {}", words.next().copied().unwrap_or_default()),
        Some(word) => (*word).to_string(),
        None => String::new(),
    }
}

/// Record that a git process runs `args` for directory `_cwd`. Only tests read the count.
pub fn note_git_command(_cwd: &str, _args: &[&str]) {
    #[cfg(any(test, feature = "test-support"))]
    increment_pool_counter(&GIT_COMMANDS, &format!("{_cwd}\0{}", git_subcommand(_args)));
}

/// How many `subcommand` git processes (`ls-files`, `worktree list`, `show`, ...) have run
/// for directory `cwd` in this test process.
#[cfg(any(test, feature = "test-support"))]
pub fn git_command_count_for_test(cwd: &str, subcommand: &str) -> u64 {
    pool_counter_count(&GIT_COMMANDS, &format!("{cwd}\0{subcommand}"))
}

fn note_git_spawn() {
    #[cfg(test)]
    GIT_SPAWNS.with(|count| count.set(count.get() + 1));
}

/// Return the regenerable build-output directories present in this checkout. A path qualifies only
/// when it is a directory or a build-output link reached without crossing another symlink, and
/// git tracks nothing inside it. Real directories must also be ignored. Link destinations are
/// removed only after a separate Cargo ownership check. `target` counts only
/// beside a `Cargo.toml`, because elsewhere the name is not necessarily build output.
pub fn terminal_worktree_cache_directories(worktree: &TaskWorktree) -> Vec<(String, PathBuf)> {
    terminal_cache_directories_at(&worktree.path)
}

/// `terminal_worktree_cache_directories` for one task's checkout, recording why paths were
/// refused. `None` means git could not list the checkout's ignored directories, so the scan
/// says nothing about whether build output is present.
pub fn terminal_worktree_cache_directories_for_task(
    worktree: &TaskWorktree,
    task: &str,
) -> Option<Vec<(String, PathBuf)>> {
    terminal_cache_scan(&worktree.path, Some(task))
}

#[cfg(any(test, feature = "test-support"))]
pub fn terminal_worktree_cargo_target_directories(
    worktree: &TaskWorktree,
) -> Vec<(String, PathBuf)> {
    cargo_target_directories_at(&worktree.path)
}

pub fn cargo_target_directories_at(worktree_path: &str) -> Vec<(String, PathBuf)> {
    cargo_target_directories_among(
        Path::new(worktree_path),
        terminal_cache_directories_at(worktree_path),
    )
}

/// The Cargo target directories among already discovered build-output directories, so a caller
/// that has run discovery once does not pay for a second git process to find them.
pub fn cargo_target_directories_among(
    root: &Path,
    directories: impl IntoIterator<Item = (String, PathBuf)>,
) -> Vec<(String, PathBuf)> {
    directories
        .into_iter()
        .filter(|(_, path)| {
            std::fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir())
                && owned_cargo_target(root, path)
        })
        .collect()
}

/// True when a Cargo project inside the checkout writes its build output to `path`: the
/// `target` beside a `Cargo.toml`, or a target directory the project's `.cargo` config names.
fn owned_cargo_target(root: &Path, path: &Path) -> bool {
    path.ancestors()
        .skip(1)
        .take_while(|owner| owner.starts_with(root))
        .any(|owner| {
            (owner.join("Cargo.toml").is_file() && owner.join("target") == *path)
                || configured_local_build_directory(owner)
                    .is_some_and(|directory| owner.join(directory) == *path)
                || configured_local_cargo_env_directory(owner)
                    .is_some_and(|directory| owner.join(directory) == *path)
        })
}

fn terminal_cache_directories_at(worktree_path: &str) -> Vec<(String, PathBuf)> {
    terminal_cache_directories_with_diagnostics(worktree_path, None)
}

/// Discovery costs one git process per checkout, however many source folders it has: a single
/// `git ls-files --others --ignored --exclude-standard --directory` names every wholly ignored
/// directory, and only build-output names among them are kept (see
/// `BUILD_OUTPUT_DIRECTORY_NAMES`). Git never folds a directory that holds a tracked file, so a
/// tracked fixture inside an ignored `node_modules` keeps that directory out of the list. The
/// remaining checks are a few `lstat` calls per candidate, not a walk of its contents.
fn terminal_cache_directories_with_diagnostics(
    worktree_path: &str,
    task: Option<&str>,
) -> Vec<(String, PathBuf)> {
    terminal_cache_scan(worktree_path, task).unwrap_or_default()
}

/// The build-output scan behind `terminal_cache_directories_with_diagnostics`; `None` when
/// git's listing of ignored directories failed.
fn terminal_cache_scan(worktree_path: &str, task: Option<&str>) -> Option<Vec<(String, PathBuf)>> {
    terminal_cache_scan_with(worktree_path, task, wholly_ignored_directories)
}

fn terminal_cache_scan_with(
    worktree_path: &str,
    task: Option<&str>,
    listing: impl FnOnce(&Path) -> Result<Vec<String>, String>,
) -> Option<Vec<(String, PathBuf)>> {
    let root = Path::new(worktree_path);
    let refused = |path: &Path, reason, detail: &str| {
        if let Some(task) = task {
            crate::worktree_runtime::cache_diagnostics::record(
                task,
                path,
                "selection",
                reason,
                detail,
            );
        }
    };
    if !std::fs::symlink_metadata(root)
        .is_ok_and(|metadata| metadata.is_dir() && !metadata.file_type().is_symlink())
    {
        refused(
            root,
            "unsafe_path",
            "checkout is not a real local directory",
        );
        return Some(Vec::new());
    }
    // Only a checkout with its own `.git` can have git-ignored output. Without one, git would
    // answer for whatever repository encloses the directory, which does not own its contents.
    if std::fs::symlink_metadata(root.join(".git")).is_err() {
        return Some(Vec::new());
    }
    let ignored = match listing(root) {
        Ok(ignored) => ignored,
        Err(error) => {
            refused(root, "discovery_failed", &error);
            return None;
        }
    };
    let configured = [
        configured_local_build_directory(root),
        configured_local_cargo_env_directory(root),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    let mut names = BTreeSet::new();
    // Directory-only ignore rules (such as `target/`) do not match a symlink at the checkout's
    // `target` path, even when it points to build output elsewhere.
    // Select known root links too; deletion still refuses tracked entries and linked ancestors.
    for name in REGENERABLE_BUILD_OUTPUT_PATHS
        .iter()
        .copied()
        .chain(configured.iter().map(String::as_str))
    {
        if build_output::is_local_link(root, Path::new(name))
            && (is_build_output_directory(root, Path::new(name))
                || configured.iter().any(|configured| configured == name))
        {
            names.insert(name.to_string());
        }
    }
    for directory in &ignored {
        let relative = Path::new(directory);
        if is_build_output_directory(root, relative)
            || owned_cargo_target(root, &root.join(relative))
        {
            names.insert(directory.clone());
        }
        // The configured Cargo target can sit inside a larger ignored directory (`build/` ignored,
        // target-dir `build/cargo`); being inside it means it is ignored and holds nothing tracked.
        for configured in &configured {
            if Path::new(configured).starts_with(relative) {
                names.insert(configured.clone());
            }
        }
    }
    let selected = names
        .into_iter()
        .filter_map(|name| {
            let mut path = root.to_path_buf();
            for component in name.split('/') {
                path.push(component);
                let metadata = std::fs::symlink_metadata(&path).ok()?;
                if path == root.join(&name) && metadata.file_type().is_symlink() {
                    return Some((name, path));
                }
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    refused(
                        &path,
                        "unsafe_path",
                        "cache crosses a symlink or is not a directory",
                    );
                    return None;
                }
                // A nested checkout owns its own artifacts, even when its parent ignores it.
                if path.join(".git").symlink_metadata().is_ok() {
                    refused(&path, "nested_checkout", "nested checkout owns its output");
                    return None;
                }
            }
            if let Some(nested) = shallow_nested_checkout(&path) {
                refused(
                    &nested,
                    "nested_checkout",
                    "dependency directory holds a checkout of its own",
                );
                return None;
            }
            Some((name, path))
        })
        .collect();
    Some(selected)
}

/// Every directory git reports as wholly ignored, relative to the checkout and without the
/// trailing `/`. One git process lists them all: with `--directory`, an ignored directory is a
/// single entry and git does not descend into it.
fn wholly_ignored_directories(root: &Path) -> Result<Vec<String>, String> {
    note_git_spawn();
    note_git_command(&root.to_string_lossy(), &["ls-files"]);
    #[cfg(test)]
    test_counts::listing(&IGNORED_DIRECTORY_LISTING.map(OsStr::new));
    let mut command =
        crate::git_policy::operation_command(root, "git".as_ref(), "ls-files".as_ref())?;
    command.args(IGNORED_DIRECTORY_LISTING);
    let stdout = match crate::bounded_process::run_bounded(
        command,
        Instant::now() + BUILD_OUTPUT_DISCOVERY_TIMEOUT,
        BUILD_OUTPUT_DISCOVERY_OUTPUT_CAP,
    ) {
        crate::bounded_process::BoundedOutput::Exited {
            success: true,
            stdout,
            truncated: false,
        } => stdout,
        crate::bounded_process::BoundedOutput::Exited {
            truncated: true, ..
        } => return Err("ignored-file listing exceeded its output cap".into()),
        crate::bounded_process::BoundedOutput::Exited { .. } => {
            return Err("git ls-files failed (not a git checkout, or git could not answer)".into())
        }
        crate::bounded_process::BoundedOutput::TimedOut => {
            return Err("git ls-files timed out".into())
        }
        crate::bounded_process::BoundedOutput::Failed(error) => {
            return Err(format!("git ls-files: {error}"))
        }
    };
    Ok(parse_wholly_ignored_directories(&stdout))
}

/// True when the ignored directory `relative` carries a build-output name. `target` counts only
/// beside a real `Cargo.toml`: elsewhere the name is not necessarily build output.
fn is_build_output_directory(root: &Path, relative: &Path) -> bool {
    let Some(name) = relative.file_name().and_then(|name| name.to_str()) else {
        return false;
    };
    if name == "target" {
        let manifest = root
            .join(relative.parent().unwrap_or(Path::new("")))
            .join("Cargo.toml");
        return std::fs::symlink_metadata(manifest)
            .is_ok_and(|metadata| metadata.is_file() && !metadata.file_type().is_symlink());
    }
    BUILD_OUTPUT_DIRECTORY_NAMES.contains(&name)
        || REGENERABLE_BUILD_OUTPUT_PATHS
            .iter()
            .any(|path| path.contains('/') && relative.ends_with(path))
}

/// A dependency directory can hold a checkout of its own (a package installed as a git clone).
/// Look at its immediate children, and one level further inside npm `@scope` folders, for a
/// `.git` entry. This reads one or two directory listings rather than the whole tree.
fn shallow_nested_checkout(directory: &Path) -> Option<PathBuf> {
    let mut pending = vec![(directory.to_path_buf(), true)];
    while let Some((parent, top)) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&parent) else {
            continue;
        };
        for entry in entries.flatten() {
            // `file_type` does not follow symlinks, so a linked package is not entered.
            if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                continue;
            }
            let path = entry.path();
            if path.join(".git").symlink_metadata().is_ok() {
                return Some(path);
            }
            if top && entry.file_name().to_string_lossy().starts_with('@') {
                pending.push((path, false));
            }
        }
    }
    None
}

/// Bytes that deleting `path` gives back to the filesystem. On APFS a hydrated directory is a
/// clonefile copy whose blocks are shared with the primary checkout, so the apparent or allocated
/// size overstates the saving many times over; there each file counts only its private
/// (unshared) bytes. Elsewhere the allocated blocks are counted. Symlinks are never followed, and
/// a file with several hard links inside the tree is counted once.
pub fn directory_reclaimable_bytes(path: &Path) -> std::io::Result<u64> {
    let mut seen_links = std::collections::HashSet::new();
    reclaimable_bytes_inner(path, &mut seen_links)
}

fn reclaimable_bytes_inner(
    path: &Path,
    seen_links: &mut std::collections::HashSet<(u64, u64)>,
) -> std::io::Result<u64> {
    #[cfg(test)]
    CACHE_ACCOUNTING_VISITS.with(|visits| visits.set(visits.get() + 1));
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.is_dir() {
        let mut bytes = 0_u64;
        for entry in std::fs::read_dir(path)? {
            bytes = bytes.saturating_add(reclaimable_bytes_inner(&entry?.path(), seen_links)?);
        }
        return Ok(bytes);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.nlink() > 1 && !seen_links.insert((metadata.dev(), metadata.ino())) {
            return Ok(0);
        }
        if metadata.is_file() {
            if let Some(private) = apfs_private_bytes(path) {
                return Ok(private);
            }
        }
        Ok(metadata.blocks().saturating_mul(512))
    }
    #[cfg(not(unix))]
    {
        let _ = seen_links;
        Ok(metadata.len())
    }
}

/// The APFS private size of one file: the bytes no clone shares, which is what deleting it frees.
/// None when the volume cannot report it (not APFS, or an older macOS).
#[cfg(target_os = "macos")]
fn apfs_private_bytes(path: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    // From <sys/attr.h>; the libc crate does not export the extended-common-attribute names.
    const ATTR_CMNEXT_PRIVATESIZE: u32 = 0x0000_0008;
    const FSOPT_ATTR_CMN_EXTENDED: u32 = 0x0000_0020;
    #[repr(C, packed(4))]
    struct Reply {
        length: u32,
        returned: libc::attribute_set_t,
        private_size: libc::off_t,
    }
    let path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut request: libc::attrlist = unsafe { std::mem::zeroed() };
    request.bitmapcount = libc::ATTR_BIT_MAP_COUNT;
    request.commonattr = libc::ATTR_CMN_RETURNED_ATTRS;
    // The extended common attributes travel in the fork-attribute slot when
    // FSOPT_ATTR_CMN_EXTENDED is set.
    request.forkattr = ATTR_CMNEXT_PRIVATESIZE;
    let mut reply: Reply = unsafe { std::mem::zeroed() };
    // SAFETY: `request` and `reply` are live, correctly sized buffers for the duration of the
    // call, and `path` is a NUL-terminated string.
    let status = unsafe {
        libc::getattrlist(
            path.as_ptr(),
            (&mut request as *mut libc::attrlist).cast(),
            (&mut reply as *mut Reply).cast(),
            std::mem::size_of::<Reply>(),
            FSOPT_ATTR_CMN_EXTENDED | libc::FSOPT_NOFOLLOW,
        )
    };
    let returned = reply.returned;
    let private_size = reply.private_size;
    (status == 0 && returned.forkattr & ATTR_CMNEXT_PRIVATESIZE != 0)
        .then(|| u64::try_from(private_size).unwrap_or(0))
}

#[cfg(all(unix, not(target_os = "macos")))]
fn apfs_private_bytes(_path: &Path) -> Option<u64> {
    None
}

/// Render a byte count for operators: `4.2 GB`, `310 MB`, `12 KB`, `512 B` (decimal units).
pub fn human_bytes(bytes: u64) -> String {
    const UNITS: &[(u64, &str)] = &[
        (1_000_000_000_000, "TB"),
        (1_000_000_000, "GB"),
        (1_000_000, "MB"),
        (1_000, "KB"),
    ];
    for (scale, unit) in UNITS {
        if bytes >= *scale {
            return format!("{:.1} {unit}", bytes as f64 / *scale as f64);
        }
    }
    format!("{bytes} B")
}

#[cfg(test)]
thread_local! {
    static CACHE_ACCOUNTING_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Read volume-level free space without opening the files in a cache. This is reporting only:
/// unavailable measurements and concurrent allocations must never prevent cache removal.
fn filesystem_free_bytes(path: &Path) -> Option<u64> {
    #[cfg(test)]
    CACHE_ACCOUNTING_VISITS.with(|visits| visits.set(visits.get() + 1));
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
        let mut stats: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: path is NUL-terminated and stats is a live, correctly sized output buffer.
        if unsafe { libc::statvfs(path.as_ptr(), &mut stats) } != 0 {
            return None;
        }
        Some((stats.f_bfree as u64).saturating_mul(stats.f_frsize as u64))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        None
    }
}

/// Delete only cache roots selected before the terminal-state CAS. Internal symlinks are removed as
/// links by `remove_dir_all`; they are never followed into shared package-store directories. Byte
/// reporting uses two volume free-space queries per root, not a separate traversal of its files.
/// The delta is approximate (other processes can allocate/free blocks), and zero if unavailable.
pub fn purge_terminal_worktree_caches(
    cache_directories: &[(String, PathBuf)],
) -> WorktreeCachePurgeResult {
    let mut result = WorktreeCachePurgeResult::default();
    for (name, path) in cache_directories {
        // Refuse substitutions between selection and deletion, including symlinked ancestors.
        let Some(root) = path.ancestors().nth(Path::new(name).components().count()) else {
            continue;
        };
        let mut current = root.to_path_buf();
        let safe = std::fs::symlink_metadata(&current)
            .is_ok_and(|metadata| metadata.is_dir() && !metadata.file_type().is_symlink())
            && Path::new(name).components().all(|component| {
                current.push(component);
                std::fs::symlink_metadata(&current).is_ok_and(|metadata| {
                    (current == *path && metadata.file_type().is_symlink())
                        || (metadata.is_dir()
                            && !metadata.file_type().is_symlink()
                            && current.join(".git").symlink_metadata().is_err())
                })
            });
        if !safe {
            result.errors.push(format!(
                "{}: cache path is not a real local directory",
                path.display()
            ));
            continue;
        }
        if let Err(error) = refuse_tracked_hydration_directory(root, Path::new(name)) {
            result.errors.push(error);
            continue;
        }
        let is_link =
            std::fs::symlink_metadata(path).is_ok_and(|metadata| metadata.file_type().is_symlink());
        if !is_link && !is_git_ignored(&root.to_string_lossy(), name).unwrap_or(false) {
            result.errors.push(format!(
                "{}: cache is no longer ignored, or git could not answer",
                path.display()
            ));
            continue;
        }
        if let Some(nested) = (!is_link).then(|| shallow_nested_checkout(path)).flatten() {
            result.errors.push(format!(
                "{}: cache holds a nested checkout at {}",
                path.display(),
                nested.display()
            ));
            continue;
        }
        let node_lease = if is_dependency_cache(name) {
            match node_hydration::lock_for_removal(root) {
                Ok(lease) => lease,
                Err(error) => {
                    result.retry = true;
                    result.errors.push(error);
                    continue;
                }
            }
        } else {
            None
        };
        // Build-output facts live beside the checkout, not inside its Git tree. A checkout-level
        // `.reclaimed` marker would falsely claim the delivery itself had been removed.
        let marker_subject = format!("{}.build-output-{}", root.display(), name.replace('/', "-"));
        if let Err(error) = write_reclaim_marker_before_removal(
            &marker_subject,
            None,
            None,
            "terminal_build_output_reclaim",
        ) {
            result.errors.push(error);
            continue;
        }
        let _qos = build_output::BackgroundQos::enter();
        #[cfg(any(test, feature = "test-support"))]
        run_reclaim_remove_hook_for_test(&path.to_string_lossy());
        if let Err(error) = refuse_tracked_hydration_directory(root, Path::new(name)) {
            result.errors.push(error);
            continue;
        }
        if let Some(lease) = &node_lease {
            if let Err(error) = lease.invalidate_receipt() {
                result.retry = true;
                result.errors.push(error);
                continue;
            }
        }
        let before = filesystem_free_bytes(root);
        match build_output::remove(root, path) {
            Ok(true) => {
                let bytes = before
                    .zip(filesystem_free_bytes(root))
                    .map_or(0, |(before, after)| after.saturating_sub(before));
                result.bytes_reclaimed = result.bytes_reclaimed.saturating_add(bytes);
                result.deletions.push((name.clone(), bytes));
            }
            Ok(false) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
                // The cache stays on disk and the other caches are still purged; name the
                // command that lets a later pass delete it.
                result.errors.push(format!(
                    "{}: cache deletion failed: {error}; fix: chmod -R u+rwX '{}'",
                    path.display(),
                    path.to_string_lossy().replace('\'', "'\\''")
                ))
            }
            Err(error) => result.errors.push(format!(
                "{}: cache deletion failed: {error}",
                path.display()
            )),
        }
    }
    result
}

fn patch_integration_evidence(
    repo_path: &str,
    branch_tip: &str,
    integrated_ref: &str,
    recorded_base: Option<&str>,
) -> Result<Option<Vec<String>>, Refusal> {
    static CACHE: OnceLock<Mutex<CommitKeyedCache<ContainmentVerdict>>> = OnceLock::new();
    cached_containment(
        &CACHE,
        repo_path,
        branch_tip,
        integrated_ref,
        recorded_base,
        |tip, target, base| patch_integration_evidence_uncached(repo_path, tip, target, base),
    )
}

fn patch_integration_evidence_uncached(
    repo_path: &str,
    branch_tip: &str,
    integrated_ref: &str,
    recorded_base: Option<&str>,
) -> Result<Option<Vec<String>>, Refusal> {
    let base = recorded_delivery_base(repo_path, branch_tip, recorded_base)?;
    // `git cherry <upstream> <head> <limit>` leaves out the limit and its ancestors.
    let mut args = vec!["cherry", integrated_ref, branch_tip];
    if let Some(base) = base.as_deref() {
        args.push(base);
    }
    let output = git_raw(repo_path, &args)?;
    if !output.status.success() {
        return Err(Refusal::new(
            "patch_equivalence_check_failed",
            format!(
                "git cherry could not compare `{branch_tip}` with `{integrated_ref}`: {}",
                git_failure(&output)
            ),
        ));
    }
    let listing = String::from_utf8_lossy(&output.stdout);
    if listing.lines().all(|line| !line.starts_with('+')) {
        return Ok(Some(Vec::new()));
    }
    combined_line_evidence(repo_path, branch_tip, integrated_ref, base.as_deref())
}

/// Maximum git diff processes when matching edits while ignoring unchanged
/// context lines. Bound the fallback so old unmerged branches cannot make
/// settlement or repeated worktree reclaim scans launch unbounded git processes.
const LINE_EQUIVALENCE_DIFF_LIMIT: usize = 64;

#[cfg(test)]
thread_local! {
    static LINE_EQUIVALENCE_DIFF_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// `git diff` and `git show` processes the line-equivalence search started.
    static LINE_EQUIVALENCE_GIT_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Compare net delivery changes with contiguous first-parent ranges on the target.
/// Using ranges rather than individual commits also admits squashes and deliveries
/// whose later commits revise earlier ones, without dropping intervening file changes.
/// `recorded_base`, already checked to be an ancestor of the tip, starts the
/// delivery when the merge base does not already descend from it. That covers a
/// worker based on a commit the target never received; when the target does
/// carry the base, the merge base is later or equal and keeps the delivery to
/// the part not yet merged by ancestry.
fn combined_line_evidence(
    repo_path: &str,
    branch_tip: &str,
    integrated_ref: &str,
    recorded_base: Option<&str>,
) -> Result<Option<Vec<String>>, Refusal> {
    let Some(fork) = common_ancestor(repo_path, branch_tip, integrated_ref)? else {
        // Exact path containment above handles squashes on rewritten histories.
        // A range search needs a fork and cannot certify an unrelated history.
        return Ok(None);
    };
    let base = match recorded_base {
        Some(recorded) if !is_ancestor(repo_path, recorded, &fork)? => recorded.to_string(),
        _ => fork.clone(),
    };
    let mut diff_calls = 0;
    let mut compare = |from: &str, to: &str| {
        if diff_calls == LINE_EQUIVALENCE_DIFF_LIMIT {
            return Err(Refusal::new(
                "line_equivalence_search_cut_off",
                format!("containment unproven by patch search; search cut off after {LINE_EQUIVALENCE_DIFF_LIMIT} git diffs"),
            ));
        }
        diff_calls += 1;
        changed_lines(repo_path, from, to)
    };
    let delivery = compare(&base, branch_tip)?;
    if delivery.exact.is_empty() {
        return Ok(None);
    }
    if delivery.substantive.is_empty() {
        return Ok(Some(
            delivery
                .noise
                .iter()
                .map(|(_, description)| description.clone())
                .collect(),
        ));
    }
    let delivery_count = git(
        repo_path,
        &["rev-list", "--count", &format!("{base}..{branch_tip}")],
    )
    .map_err(|error| Refusal::new("patch_equivalence_check_failed", error))?
    .parse::<usize>()
    .map_err(|error| Refusal::new("patch_equivalence_check_failed", error.to_string()))?;
    // Disable rename detection here so both old and new paths enter the filter.
    let paths = git_raw(
        repo_path,
        &[
            "diff-tree",
            "--no-commit-id",
            "--name-only",
            "--no-renames",
            "-r",
            "-z",
            &base,
            branch_tip,
            "--",
        ],
    )?;
    if !paths.status.success() {
        return Err(Refusal::new(
            "patch_equivalence_check_failed",
            git_failure(&paths),
        ));
    }
    let mut pathspecs = Vec::new();
    let mut pathspec_lengths = Vec::new();
    for path in paths
        .stdout
        .split(|byte| *byte == 0)
        .filter(|path| !path.is_empty())
    {
        pathspecs.push(
            platform::git_path(path).map_err(|error| {
                Refusal::new("patch_equivalence_check_failed", error.to_string())
            })?,
        );
        pathspec_lengths.push(path.len());
    }
    let batches = git_argument_batches_with_lengths(&pathspecs, pathspec_lengths.into_iter());
    let mut listing = String::new();
    let mut candidate_set = BTreeSet::new();
    for batch in &batches {
        let mut command = crate::git_policy::operation_command(
            Path::new(repo_path),
            "git".as_ref(),
            "rev-list".as_ref(),
        )
        .map_err(|error| Refusal::new("git_unavailable", error))?;
        command
            .env("GIT_LITERAL_PATHSPECS", "1")
            .args([
                "rev-list",
                "--first-parent",
                "--reverse",
                &format!("{fork}..{integrated_ref}"),
                "--",
            ])
            .args(*batch);
        note_git_spawn_at(repo_path);
        // A delivery listing applies its own shorter budget; elsewhere this is a
        // core Git command like any other.
        let output = if crate::task_lifecycle::work_list_git::in_delivery_scope() {
            crate::task_lifecycle::work_list_git::command_output(command)
        } else {
            run_core_git(command, None, Instant::now() + CORE_GIT_TIMEOUT)
        }
        .map_err(|error| Refusal::new("git_unavailable", error))?;
        if !output.status.success() {
            return Err(Refusal::new(
                "patch_equivalence_check_failed",
                git_failure(&output),
            ));
        }
        listing = String::from_utf8_lossy(&output.stdout).into_owned();
        if batches.len() > 1 {
            candidate_set.extend(listing.lines().map(str::to_string));
        }
    }
    if batches.len() > 1 {
        let output = git_raw(
            repo_path,
            &[
                "rev-list",
                "--first-parent",
                "--reverse",
                &format!("{fork}..{integrated_ref}"),
            ],
        )?;
        if !output.status.success() {
            return Err(Refusal::new(
                "patch_equivalence_check_failed",
                git_failure(&output),
            ));
        }
        listing = String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter(|commit| candidate_set.contains(*commit))
            .collect::<Vec<_>>()
            .join("\n");
    }
    let candidates: Vec<&str> = listing.lines().collect();
    for end in (0..candidates.len()).rev() {
        for start in (end.saturating_add(1).saturating_sub(delivery_count)..=end).rev() {
            // Keep the full range diff: filtering its paths would hide extra files
            // or unrelated changes between the candidate commits.
            let target = compare(&format!("{}^", candidates[start]), candidates[end])?;
            if target.exact == delivery.exact {
                return Ok(Some(Vec::new()));
            }
            if target.substantive == delivery.substantive {
                return Ok(Some(
                    delivery
                        .noise
                        .iter()
                        .filter(|(bytes, _)| !target.noise.iter().any(|(other, _)| other == bytes))
                        .map(|(_, description)| description.clone())
                        .collect(),
                ));
            }
        }
    }
    Ok(None)
}

#[derive(Default, Clone)]
struct ChangedLines {
    exact: Vec<Vec<u8>>,
    substantive: Vec<Vec<u8>>,
    noise: Vec<(Vec<Vec<u8>>, String)>,
}

/// Keep byte-exact ordered edits and file metadata, but not textual blob IDs or
/// hunk coordinates. Binary blob IDs remain exact: binary changes have no lines.
fn changed_lines(repo_path: &str, base: &str, tip: &str) -> Result<Arc<ChangedLines>, Refusal> {
    #[cfg(test)]
    LINE_EQUIVALENCE_DIFF_CALLS.with(|calls| calls.set(calls.get() + 1));
    static CACHE: OnceLock<Mutex<CommitKeyedCache<Arc<ChangedLines>>>> = OnceLock::new();
    let key = commit_cache_key(repo_path, &[base, tip]);
    if let Some(key) = &key {
        if let Some(lines) = CommitKeyedCache::get(&CACHE, key) {
            return Ok(lines);
        }
    }
    // Immutable commit diffs can be shared by concurrent comparisons instead of cloning
    // every normalized line on both cache insertion and each cache hit.
    let lines = Arc::new(changed_lines_uncached(repo_path, base, tip)?);
    if let Some(key) = key {
        let bytes = [&lines.exact, &lines.substantive]
            .into_iter()
            .flatten()
            .map(Vec::len)
            .chain(lines.noise.iter().flat_map(|(edits, description)| {
                edits.iter().map(Vec::len).chain([description.len()])
            }))
            .sum();
        CommitKeyedCache::put(&CACHE, key, lines.clone(), bytes);
    }
    Ok(lines)
}

/// Results of reading immutable commits, shared by reclaim and interactive callers.
/// Both parsed diffs and complete verdicts are cached: caching only individual
/// diffs still repeats the search and can churn the size-bounded diff cache.
/// Entries are bounded by total size; the whole map is dropped when full.
struct CommitKeyedCache<T> {
    entries: std::collections::HashMap<Vec<String>, (T, usize)>,
    bytes: usize,
}

const COMMIT_KEYED_CACHE_BYTES: usize = 32 * 1024 * 1024;

type ContainmentVerdict = Result<Option<Vec<String>>, Refusal>;

fn immutable_commit(repo: &str, reference: &str) -> Result<String, Refusal> {
    if is_full_sha(reference) {
        Ok(reference.to_string())
    } else {
        resolve_commit_ref(repo, reference, "containment ref")
    }
}

/// Freeze moving refs before comparing or caching them. Negative verdicts and
/// bounded-search cutoffs are immutable too; transient git failures are not.
fn cached_containment(
    cache: &OnceLock<Mutex<CommitKeyedCache<ContainmentVerdict>>>,
    repo: &str,
    tip: &str,
    target: &str,
    base: Option<&str>,
    compute: impl FnOnce(&str, &str, Option<&str>) -> ContainmentVerdict,
) -> ContainmentVerdict {
    let tip = immutable_commit(repo, tip)?;
    let target = immutable_commit(repo, target)?;
    // Preserve the existing fallback for absent or unrelated recorded bases.
    let base = match base.map(str::trim).filter(|base| !base.is_empty()) {
        Some(base) if is_full_sha(base) => Some(base.to_string()),
        Some(base) => optional_commit(repo, base)?,
        None => None,
    };
    let mut key = vec![repo.to_string(), tip.clone(), target.clone()];
    key.push(base.clone().unwrap_or_default());
    if let Some(verdict) = CommitKeyedCache::get(cache, &key) {
        return verdict;
    }
    // Reclaim and list/settle requests can miss concurrently. Serialize only
    // callers comparing the same frozen inputs, not unrelated repositories.
    type Flights = std::collections::HashMap<Vec<String>, Arc<Mutex<()>>>;
    static FLIGHTS: OnceLock<Mutex<Flights>> = OnceLock::new();
    let mut flight_key = key.clone();
    flight_key.push(format!("{cache:p}"));
    let flight = FLIGHTS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(flight_key.clone())
        .or_default()
        .clone();
    let _flight = flight.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(verdict) = CommitKeyedCache::get(cache, &key) {
        FLIGHTS
            .get()
            .unwrap()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&flight_key);
        return verdict;
    }
    let verdict = compute(&tip, &target, base.as_deref());
    if verdict.is_ok()
        || matches!(&verdict, Err(error) if error.code == "line_equivalence_search_cut_off")
    {
        let bytes = match &verdict {
            Ok(Some(notes)) => notes.iter().map(String::len).sum(),
            Ok(None) => 1,
            Err(error) => error.message.len(),
        };
        CommitKeyedCache::put(cache, key, verdict.clone(), bytes);
    }
    FLIGHTS
        .get()
        .unwrap()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&flight_key);
    verdict
}

impl<T: Clone> CommitKeyedCache<T> {
    fn get(cell: &OnceLock<Mutex<Self>>, key: &[String]) -> Option<T> {
        let cache = cell
            .get()?
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        cache.entries.get(key).map(|(value, _)| value.clone())
    }

    fn put(cell: &OnceLock<Mutex<Self>>, key: Vec<String>, value: T, value_bytes: usize) {
        let size = value_bytes + key.iter().map(String::len).sum::<usize>();
        if size > COMMIT_KEYED_CACHE_BYTES / 8 {
            return;
        }
        let mut cache = cell
            .get_or_init(|| {
                Mutex::new(Self {
                    entries: std::collections::HashMap::new(),
                    bytes: 0,
                })
            })
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if cache.bytes + size > COMMIT_KEYED_CACHE_BYTES {
            cache.entries.clear();
            cache.bytes = 0;
        }
        if let Some((_, previous)) = cache.entries.insert(key, (value, size)) {
            cache.bytes -= previous;
        }
        cache.bytes += size;
    }
}

/// A cache key for `revisions` in `repo_path`, or None when any revision is not
/// a full commit ID, optionally followed by `^` (its first parent). Branch and
/// ref names move, so results read through them are never cached.
fn commit_cache_key(repo_path: &str, revisions: &[&str]) -> Option<Vec<String>> {
    let immutable = |revision: &str| {
        let id = revision.strip_suffix('^').unwrap_or(revision);
        matches!(id.len(), 40 | 64)
            && id
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    };
    revisions
        .iter()
        .all(|revision| immutable(revision))
        .then(|| {
            std::iter::once(repo_path)
                .chain(revisions.iter().copied())
                .map(str::to_string)
                .collect()
        })
}

fn changed_lines_uncached(repo_path: &str, base: &str, tip: &str) -> Result<ChangedLines, Refusal> {
    #[cfg(test)]
    LINE_EQUIVALENCE_GIT_READS.with(|reads| reads.set(reads.get() + 1));
    let output = git_raw(
        repo_path,
        &[
            "-c",
            "diff.noprefix=false",
            "-c",
            "core.quotePath=true",
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--binary",
            "--full-index",
            "--no-color",
            "--unified=0",
            "--inter-hunk-context=0",
            "--diff-algorithm=myers",
            "--no-indent-heuristic",
            "--find-renames=50%",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            base,
            tip,
            "--",
        ],
    )?;
    if !output.status.success() {
        return Err(Refusal::new(
            "patch_equivalence_check_failed",
            git_failure(&output),
        ));
    }
    if output.stdout.is_empty() {
        return Ok(ChangedLines::default());
    }
    let lines: Vec<&[u8]> = output.stdout.split(|byte| *byte == b'\n').collect();
    let normalized = normalize_diff(&lines);
    let (substantive, noise) = strip_manifest_noise(repo_path, base, tip, &lines)?;
    Ok(ChangedLines {
        exact: normalized,
        substantive,
        noise,
    })
}

fn normalize_diff(lines: &[&[u8]]) -> Vec<Vec<u8>> {
    let mut normalized = Vec::new();
    let mut start = 0;
    while start < lines.len() {
        let end = (start + 1..lines.len())
            .find(|index| lines[*index].starts_with(b"diff --git "))
            .unwrap_or(lines.len());
        let binary = lines[start..end].contains(&b"GIT binary patch".as_slice());
        for line in &lines[start..end] {
            if line.is_empty() {
                continue;
            }
            if line.starts_with(b"@@") || line.starts_with(b"similarity index ") {
                continue;
            }
            if line.starts_with(b"index ") && !binary {
                // The optional mode on an index line matters even when unchanged.
                normalized.push(
                    line.rsplit(|byte| *byte == b' ')
                        .next()
                        .filter(|part| !part.contains(&b'.'))
                        .unwrap_or_default()
                        .to_vec(),
                );
            } else {
                normalized.push(line.to_vec());
            }
        }
        start = end;
    }
    normalized
}

/// Strip only version-only own-package hunks and lockfile contents. File modes,
/// renames and binary metadata stay strict even for a manifest.
fn strip_manifest_noise(
    repo: &str,
    base: &str,
    tip: &str,
    lines: &[&[u8]],
) -> Result<(Vec<Vec<u8>>, Vec<(Vec<Vec<u8>>, String)>), Refusal> {
    let mut manifests = BTreeSet::new();
    for block in lines.split(|line| line.starts_with(b"diff --git ")) {
        if let Some(path) = diff_block_path(block) {
            if matches!(path.rsplit('/').next(), Some("Cargo.toml" | "package.json")) {
                manifests.insert(path);
            }
        }
    }
    let manifests: Vec<_> = manifests.into_iter().collect();
    let old_manifests = show_files_at_revision(repo, base, &manifests)?;
    let new_manifests = show_files_at_revision(repo, tip, &manifests)?;
    let mut retained = Vec::new();
    let mut noise = Vec::new();
    let mut start = 0;
    while start < lines.len() {
        let end = (start + 1..lines.len())
            .find(|i| lines[*i].starts_with(b"diff --git "))
            .unwrap_or(lines.len());
        let block = &lines[start..end];
        let path = diff_block_path(block);
        let name = path.and_then(|p| p.rsplit('/').next()).unwrap_or("");
        if matches!(
            name,
            "Cargo.lock" | "bun.lock" | "package-lock.json" | "yarn.lock" | "pnpm-lock.yaml"
        ) {
            let hunks: Vec<_> = block
                .iter()
                .enumerate()
                .filter_map(|(i, l)| l.starts_with(b"@@").then_some(i))
                .collect();
            if hunks.is_empty() {
                noise.push((
                    normalize_diff(block),
                    format!(
                        "{}: {}",
                        path.unwrap(),
                        block
                            .iter()
                            .map(|l| String::from_utf8_lossy(l).into_owned())
                            .collect::<Vec<_>>()
                            .join("\n")
                    ),
                ));
            } else {
                for (index, h) in hunks.iter().enumerate() {
                    let next = hunks.get(index + 1).copied().unwrap_or(block.len());
                    let edits: Vec<_> = block[h + 1..next]
                        .iter()
                        .filter(|l| !l.is_empty())
                        .map(|l| l.to_vec())
                        .collect();
                    noise.push((
                        std::iter::once(path.unwrap().as_bytes().to_vec())
                            .chain(edits)
                            .collect(),
                        format!(
                            "{}: {}",
                            path.unwrap(),
                            block[*h..next]
                                .iter()
                                .filter(|l| !l.is_empty())
                                .map(|l| String::from_utf8_lossy(l).into_owned())
                                .collect::<Vec<_>>()
                                .join("\n")
                        ),
                    ));
                }
            }
            start = end;
            continue;
        }
        let first_hunk = block.iter().position(|l| l.starts_with(b"@@"));
        let mut body = Vec::new();
        if let (Some(path), Some(first)) = (path, first_hunk) {
            let mut h = first;
            while h < block.len() {
                let next = (h + 1..block.len())
                    .find(|i| block[*i].starts_with(b"@@"))
                    .unwrap_or(block.len());
                let header = String::from_utf8_lossy(block[h]);
                let coordinates: Vec<_> = header.split_whitespace().collect();
                let old = coordinates
                    .get(1)
                    .and_then(|s| {
                        s.trim_start_matches('-')
                            .split(',')
                            .next()?
                            .parse::<usize>()
                            .ok()
                    })
                    .unwrap_or(0);
                let new = coordinates
                    .get(2)
                    .and_then(|s| {
                        s.trim_start_matches('+')
                            .split(',')
                            .next()?
                            .parse::<usize>()
                            .ok()
                    })
                    .unwrap_or(0);
                let edits: Vec<_> = block[h + 1..next]
                    .iter()
                    .filter(|l| l.starts_with(b"+") || l.starts_with(b"-"))
                    .collect();
                let version_only = edits.len() == 2
                    && edits[0].starts_with(b"-")
                    && edits[1].starts_with(b"+")
                    && own_version_line(
                        old_manifests.get(path).map(String::as_str),
                        old,
                        name,
                        &edits[0][1..],
                    )
                    && own_version_line(
                        new_manifests.get(path).map(String::as_str),
                        new,
                        name,
                        &edits[1][1..],
                    );
                if version_only {
                    noise.push((
                        std::iter::once(path.as_bytes().to_vec())
                            .chain(edits.iter().map(|l| l.to_vec()))
                            .collect(),
                        format!(
                            "{path}: {header}\n{}",
                            edits
                                .iter()
                                .map(|l| String::from_utf8_lossy(l).into_owned())
                                .collect::<Vec<_>>()
                                .join("\n")
                        ),
                    ));
                } else {
                    body.extend_from_slice(&block[h..next]);
                }
                h = next;
            }
            let metadata_change = block[..first].iter().any(|l| {
                l.starts_with(b"old mode")
                    || l.starts_with(b"new mode")
                    || l.starts_with(b"new file")
                    || l.starts_with(b"deleted file")
                    || l.starts_with(b"rename ")
            });
            if !body.is_empty() || metadata_change {
                retained.extend_from_slice(&block[..first]);
                retained.extend(body);
            }
        } else {
            retained.extend_from_slice(block);
        }
        start = end;
    }
    Ok((normalize_diff(&retained), noise))
}

fn diff_block_path<'a>(block: &[&'a [u8]]) -> Option<&'a str> {
    block
        .iter()
        .find_map(|line| {
            line.strip_prefix(b"+++ b/")
                .or_else(|| line.strip_prefix(b"--- a/"))
        })
        .or_else(|| {
            block
                .first()?
                .strip_prefix(b"diff --git ")?
                .windows(3)
                .position(|w| w == b" b/")
                .map(|i| &block[0][11 + i + 3..])
        })
        .and_then(|path| std::str::from_utf8(path).ok())
}

/// Read manifests in bounded argument batches. Resolve blob sizes first so a
/// single `git show` can be split without interpreting the files' contents.
/// Immutable reads are cached because candidate ranges share endpoint commits.
fn show_files_at_revision(
    repo: &str,
    revision: &str,
    paths: &[&str],
) -> Result<BTreeMap<String, String>, Refusal> {
    static CACHE: OnceLock<Mutex<CommitKeyedCache<String>>> = OnceLock::new();
    let mut result = BTreeMap::new();
    let mut missing = Vec::new();
    for path in paths {
        let key = commit_cache_key(repo, &[revision]).map(|mut key| {
            key.push(path.to_string());
            key
        });
        if let Some(text) = key
            .as_ref()
            .and_then(|key| CommitKeyedCache::get(&CACHE, key))
        {
            result.insert(path.to_string(), text);
        } else {
            missing.push((path.to_string(), key));
        }
    }
    if missing.is_empty() {
        return Ok(result);
    }
    let paths: Vec<_> = missing.iter().map(|(path, _)| path.clone()).collect();
    let mut blobs = BTreeMap::new();
    for batch in git_argument_batches(&paths) {
        let mut args = vec![
            "--literal-pathspecs",
            "ls-tree",
            "-r",
            "-l",
            "-z",
            "--full-tree",
            revision,
            "--",
        ];
        args.extend(batch.iter().map(String::as_str));
        #[cfg(test)]
        LINE_EQUIVALENCE_GIT_READS.with(|reads| reads.set(reads.get() + 1));
        let output = git_raw(repo, &args)?;
        if !output.status.success() {
            continue;
        }
        for record in output
            .stdout
            .split(|byte| *byte == 0)
            .filter(|record| !record.is_empty())
        {
            let Some((metadata, path)) = std::str::from_utf8(record)
                .ok()
                .and_then(|record| record.split_once('\t'))
            else {
                continue;
            };
            let fields: Vec<_> = metadata.split_whitespace().collect();
            if fields.len() == 4 && fields[1] == "blob" {
                if let Ok(size) = fields[3].parse::<usize>() {
                    blobs.insert(path.to_string(), (fields[2].to_string(), size));
                }
            }
        }
    }
    let available: Vec<_> = missing
        .into_iter()
        .filter_map(|(path, key)| {
            let (object, size) = blobs.remove(&path)?;
            Some((path, key, object, size))
        })
        .collect();
    let objects: Vec<_> = available
        .iter()
        .map(|(_, _, object, _)| object.clone())
        .collect();
    let mut offset = 0;
    for batch in git_argument_batches(&objects) {
        let mut args = vec!["show", "--no-ext-diff", "--no-textconv"];
        args.extend(batch.iter().map(String::as_str));
        #[cfg(test)]
        LINE_EQUIVALENCE_GIT_READS.with(|reads| reads.set(reads.get() + 1));
        let output = git_raw(repo, &args)?;
        if output.status.success() {
            let mut bytes = output.stdout.as_slice();
            for (path, key, _, size) in &available[offset..offset + batch.len()] {
                let Some(content) = bytes.get(..*size) else {
                    return Err(Refusal::new(
                        "patch_equivalence_check_failed",
                        "git show returned truncated blob output",
                    ));
                };
                let text = String::from_utf8_lossy(content).into_owned();
                bytes = &bytes[*size..];
                if let Some(key) = key {
                    CommitKeyedCache::put(&CACHE, key.clone(), text.clone(), text.len());
                }
                result.insert(path.clone(), text);
            }
        }
        offset += batch.len();
    }
    Ok(result)
}

#[cfg(test)]
fn show_file_at_revision(
    repo: &str,
    revision: &str,
    path: &str,
) -> Result<Option<String>, Refusal> {
    Ok(show_files_at_revision(repo, revision, &[path])?.remove(path))
}

fn own_version_line(text: Option<&str>, line: usize, name: &str, bytes: &[u8]) -> bool {
    if !matches!(name, "Cargo.toml" | "package.json") {
        return false;
    }
    let Some(text) = text else {
        return false;
    };
    let edit = String::from_utf8_lossy(bytes);
    if name == "Cargo.toml" {
        let section = text
            .lines()
            .take(line.saturating_sub(1))
            .filter(|l| l.trim().starts_with('['))
            .last()
            .map(str::trim);
        let version = edit
            .trim()
            .strip_prefix("version")
            .and_then(|s| s.trim_start().strip_prefix('='))
            .map(str::trim);
        return section == Some("[package]")
            && version.is_some_and(|s| s.starts_with('"') && s.ends_with('"'));
    }
    // Parse the whole document and require the edited line to be at root depth,
    // so dependency objects named `version` cannot gain the same exemption.
    if serde_json::from_str::<serde_json::Value>(&text).is_err() {
        return false;
    }
    let mut depth = 0i32;
    let mut quoted = false;
    let mut escaped = false;
    for c in text
        .lines()
        .take(line.saturating_sub(1))
        .collect::<Vec<_>>()
        .join("\n")
        .chars()
    {
        if escaped {
            escaped = false;
            continue;
        }
        if quoted && c == '\\' {
            escaped = true;
            continue;
        }
        if c == '"' {
            quoted = !quoted;
        }
        if !quoted {
            if matches!(c, '{' | '[') {
                depth += 1;
            } else if matches!(c, '}' | ']') {
                depth -= 1;
            }
        }
    }
    let value = edit.trim().strip_suffix(',').unwrap_or(edit.trim());
    depth == 1
        && serde_json::from_str::<serde_json::Value>(&format!("{{{value}}}"))
            .ok()
            .is_some_and(|v| {
                v.as_object().is_some_and(|o| {
                    o.len() == 1 && o.get("version").is_some_and(|v| v.is_string())
                })
            })
}

/// What deleting this task branch would orphan: the tip SHA, whether it is already
/// merged into the repo's HEAD, and whether any OTHER ref still reaches it. Used to
/// make discard confirmations legible: "worktree cleanup scheduled" hid the exact
/// SHA a mistaken reject/cancel was about to strand.
pub fn branch_orphan_info(
    repo_root: &str,
    branch: &str,
    base_sha: &str,
) -> Option<BranchOrphanInfo> {
    let sha = git(
        repo_root,
        &["rev-parse", "--verify", &format!("refs/heads/{branch}")],
    )
    .ok()?
    .trim()
    .to_string();
    if sha.is_empty() {
        return None;
    }
    // A branch whose tip IS its base carries no worker commits: deleting it
    // strands nothing, and naming the base as an "orphaned commit" asserts
    // salvaged work where none existed (the tip is the caller's own history,
    // which reads as the worker having touched the tree). Absence renders as
    // absence.
    if !base_sha.is_empty() && sha == base_sha {
        return None;
    }
    let merged_into_head = git(repo_root, &["merge-base", "--is-ancestor", &sha, "HEAD"]).is_ok();
    let content_integrated = is_commit_integrated_in_repo(repo_root, &sha);
    let reachable_elsewhere = git(
        repo_root,
        &[
            "for-each-ref",
            "--format=%(refname:short)",
            "--contains",
            &sha,
        ],
    )
    .map(|out| {
        out.lines()
            .map(str::trim)
            .any(|r| !r.is_empty() && r != branch)
    })
    .unwrap_or(false);
    Some(BranchOrphanInfo {
        sha,
        merged_into_head,
        content_integrated,
        reachable_elsewhere,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchOrphanInfo {
    pub sha: String,
    pub merged_into_head: bool,
    pub content_integrated: bool,
    pub reachable_elsewhere: bool,
}

pub fn remove_task_worktree(worktree: &TaskWorktree, delete_branch: bool) -> WorktreeRemovalResult {
    let teardown_guard = match begin_worktree_teardown(&worktree.path) {
        Ok(guard) => guard,
        Err(message) => {
            return WorktreeRemovalResult {
                removed: false,
                branch_deleted: false,
                error: Some(format!("worktree_teardown_marker_failed: {message}")),
            }
        }
    };
    if teardown_guard.is_some() && is_worktree_bridge_alive(&worktree.path) {
        return WorktreeRemovalResult {
            removed: false,
            branch_deleted: false,
            error: Some(
                "worktree_bridge_alive: bridge pidfile is live after teardown marker; retry later"
                    .to_string(),
            ),
        };
    }
    remove_task_worktree_after_teardown(worktree, delete_branch)
}

/// Write the durable reclaim fact before any operation that can remove the directory.
/// A marker for a directory that still exists is ignored by consumers, so a failed
/// removal is safe; removing first would make a marker-write failure invisible.
fn write_reclaim_marker_before_removal(
    worktree_path: &str,
    branch: Option<&str>,
    repo_root: Option<&str>,
    reason: &str,
) -> Result<(), String> {
    let marker = worktree_reclaimed_marker_path(worktree_path);
    match std::fs::symlink_metadata(&marker) {
        Ok(metadata) if !metadata.is_file() => {
            return Err("reclaim marker is not a regular file".to_string())
        }
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            return Err(format!("reclaim marker inspection failed: {error}"))
        }
        _ => {}
    }
    let reclaimed_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_millis())
        .unwrap_or(0);
    let fact = serde_json::json!({
        "reclaimedAtMs": reclaimed_at_ms as u64,
        "branch": branch,
        "repoRoot": repo_root,
        "reason": reason,
    });
    crate::tracked_io::write(
        prefrontal_core::write_ledger::Domain::Other,
        "",
        &marker,
        format!("{fact}\n"),
    )
    .map_err(|error| format!("reclaim marker write failed: {error}"))
}

/// Remove a worktree after the caller has claimed and retained its teardown marker.
pub fn remove_task_worktree_after_teardown(
    worktree: &TaskWorktree,
    delete_branch: bool,
) -> WorktreeRemovalResult {
    let path_present = match Path::new(&worktree.path).try_exists() {
        Ok(present) => present,
        Err(error) => {
            return WorktreeRemovalResult {
                removed: false,
                branch_deleted: false,
                error: Some(format!("cannot inspect worktree before removal: {error}")),
            }
        }
    };
    if path_present {
        if let Err(error) =
            validate_registered_removal(&worktree.path, &worktree.repo_root, Some(&worktree.branch))
        {
            return WorktreeRemovalResult {
                removed: false,
                branch_deleted: false,
                error: Some(error),
            };
        }
    }

    if delete_branch {
        if let Err(refusal) = require_worktree_branch_ready(
            worktree,
            "remove the task worktree and delete its branch",
        ) {
            return WorktreeRemovalResult {
                removed: false,
                branch_deleted: false,
                error: Some(refusal.to_string()),
            };
        }
    }

    remove_admitted_worktree_after_teardown(
        &worktree.path,
        TeardownRemoval::Task {
            repo_root: &worktree.repo_root,
            branch: &worktree.branch,
            delete_branch,
        },
        |_| unreachable!("task worktrees are removed through Git"),
    )
}

/// A changed branch may be reclaimed without committing output only when Git reports no
/// tracked changes or non-ignored untracked files. Git operations in progress still veto removal.
pub fn clean_mismatched_worktree(worktree: &TaskWorktree) -> bool {
    let Ok(_git) = crate::git_policy::worker::task_scope(worktree, &worktree.branch) else {
        return false;
    };
    matches!(
        require_worktree_branch_ready(worktree, "finalize the task worktree"),
        Err(refusal) if refusal.code == "worktree_head_mismatch"
    ) && git(
        &worktree.path,
        &[
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--ignore-submodules=none",
        ],
    )
    .is_ok_and(|status| status.is_empty())
}

/// The caller has checked task/pool ownership and holds the teardown guard. Preserve a detached
/// tip before bypassing the recorded-branch check; the currently checked-out branch is never deleted.
pub fn remove_clean_mismatched_worktree_after_teardown(
    worktree: &TaskWorktree,
    task_id: &str,
    delete_branch: bool,
) -> WorktreeRemovalResult {
    let admitted = (|| -> Result<(), String> {
        let _git = crate::git_policy::worker::task_scope(worktree, task_id)?;
        validate_registered_removal(&worktree.path, &worktree.repo_root, None)?;
        if !clean_mismatched_worktree(worktree) {
            return Err("worktree_head_mismatch: the checkout is on a different branch and now holds uncommitted changes, so it was kept".into());
        }
        let head = git_raw(&worktree.path, &["symbolic-ref", "--quiet", "HEAD"])
            .map_err(|error| error.to_string())?;
        match head.status.code() {
            Some(0) => {}
            Some(1) => {
                let tip = resolve_commit_ref(&worktree.path, "HEAD", "detached checkout tip")
                    .map_err(|error| error.to_string())?;
                let reclaimed = reclaimed_delivery_ref(task_id);
                if !ref_contains_commit(
                    &worktree.repo_root,
                    &tip,
                    &format!("refs/heads/{}", worktree.branch),
                ) && !ref_contains_commit(&worktree.repo_root, &tip, &reclaimed)
                {
                    // Include the commit so a later retry cannot overwrite an earlier detached tip.
                    preserve_delivery_ref(
                        &worktree.repo_root,
                        format!("{reclaimed}-detached-head-{tip}"),
                        &tip,
                        "reclaimed",
                    )
                    .map_err(|error| error.to_string())?;
                }
            }
            _ => return Err(git_failure(&head)),
        }
        Ok(())
    })();
    if let Err(error) = admitted {
        return WorktreeRemovalResult {
            removed: false,
            branch_deleted: false,
            error: Some(error),
        };
    }
    remove_admitted_worktree_after_teardown(
        &worktree.path,
        TeardownRemoval::Task {
            repo_root: &worktree.repo_root,
            branch: &worktree.branch,
            delete_branch,
        },
        |_| unreachable!("task worktrees are removed through Git"),
    )
}

/// A partially cleaned task directory has no Git state to protect. It is safe to reclaim only when
/// the final path component is the exact task id recorded by the caller and the directory has no
/// `.git` entry at all. A present `.git` entry, including a file or symlink, is never a husk.
pub fn is_husk_worktree(worktree_path: &str, task_id: &str) -> bool {
    let path = Path::new(worktree_path);
    let Some(name) = path.file_name() else {
        return false;
    };
    if crate::disk_truth::parse_background_task_id(name)
        .ok()
        .as_deref()
        != Some(task_id)
    {
        return false;
    }
    let Ok(metadata) = std::fs::symlink_metadata(path) else {
        return false;
    };
    if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
        return false;
    }
    matches!(
        std::fs::symlink_metadata(path.join(".git")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    )
}

/// Reclaim a terminal task directory that lost its Git metadata during an earlier cleanup.
///
/// The directory and reclaim marker are the cleanup boundary for a husk. Parent-repository prune
/// and branch deletion are best effort because old husks can outlive or lose their source checkout;
/// neither failure should turn a successfully removed directory back into an infinite retry.
pub fn reclaim_husk_worktree_after_teardown(
    worktree: &TaskWorktree,
    task_id: &str,
    delete_branch: bool,
) -> WorktreeRemovalResult {
    if !is_husk_worktree(&worktree.path, task_id) {
        return WorktreeRemovalResult {
            removed: false,
            branch_deleted: false,
            error: Some("directory is not a hollow task worktree".to_string()),
        };
    }

    if let Err(error) = write_reclaim_marker_before_removal(
        &worktree.path,
        Some(&worktree.branch),
        Some(&worktree.repo_root),
        "husk_worktree_reclaim",
    ) {
        return WorktreeRemovalResult {
            removed: false,
            branch_deleted: false,
            error: Some(error),
        };
    }
    if let Err(error) = build_output::remove_links_before_reclaim(Path::new(&worktree.path)) {
        return WorktreeRemovalResult {
            removed: false,
            branch_deleted: false,
            error: Some(format!("build output link cleanup failed: {error}")),
        };
    }
    if let Err(error) = removal::prepare_checkout_removal(Path::new(&worktree.path)) {
        return WorktreeRemovalResult {
            removed: false,
            branch_deleted: false,
            error: Some(error),
        };
    }
    let removal = {
        let _qos = build_output::BackgroundQos::enter();
        std::fs::remove_dir_all(&worktree.path)
    };
    match removal {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return WorktreeRemovalResult {
                removed: false,
                branch_deleted: false,
                error: Some(format!("husk directory cleanup failed: {error}")),
            };
        }
    }

    remove_hydration_manifest(&worktree.path);
    let mut branch_deleted = !delete_branch;
    crate::remote_workspaces::drop_at_reclaim(&worktree.repo_root, &worktree.path);
    if !worktree.repo_root.is_empty() {
        let _ = git(&worktree.repo_root, &["worktree", "prune"]);
        if delete_branch {
            match git(&worktree.repo_root, &["branch", "-D", &worktree.branch]) {
                Ok(_) => branch_deleted = true,
                Err(_) if local_branch_ref_is_missing(&worktree.repo_root, &worktree.branch) => {
                    branch_deleted = true
                }
                Err(error) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: husk branch cleanup failed for {}: {}",
                    worktree.branch, error
                ),
            }
        }
    }

    WorktreeRemovalResult {
        removed: true,
        // The directory is the durable husk cleanup boundary. Branch deletion is best effort when
        // the source repository is unavailable, so callers must not retry the whole cleanup here.
        branch_deleted,
        error: None,
    }
}

fn remove_directory_after_teardown_with_reason(
    worktree_path: &str,
    repo_root: Option<&str>,
    branch: Option<&str>,
    reason: &str,
    remove_directory: impl FnOnce(&str) -> std::io::Result<()>,
) -> WorktreeRemovalResult {
    let ownership = match repo_root {
        Some(repo) => validate_registered_removal(worktree_path, repo, branch),
        None => match std::fs::symlink_metadata(Path::new(worktree_path).join(".git")) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(format!("cannot inspect candidate Git metadata: {error}")),
            Ok(_) => {
                Err("Git metadata is present; filesystem-only cleanup is not authorized".into())
            }
        },
    };
    if let Err(error) = ownership {
        return WorktreeRemovalResult {
            removed: false,
            branch_deleted: false,
            error: Some(error),
        };
    }
    remove_admitted_worktree_after_teardown(
        worktree_path,
        TeardownRemoval::Directory {
            repo_root,
            branch,
            reason,
        },
        remove_directory,
    )
}

#[derive(Clone, Copy)]
enum TeardownRemoval<'a> {
    Task {
        repo_root: &'a str,
        branch: &'a str,
        delete_branch: bool,
    },
    Directory {
        repo_root: Option<&'a str>,
        branch: Option<&'a str>,
        reason: &'a str,
    },
}

/// Run cleanup after ownership checks, while the caller holds the teardown guard
/// that excludes competing cleanup attempts. The separate reclaim marker records removal.
fn remove_admitted_worktree_after_teardown(
    worktree_path: &str,
    removal: TeardownRemoval<'_>,
    remove_directory: impl FnOnce(&str) -> std::io::Result<()>,
) -> WorktreeRemovalResult {
    let (repo_root, branch, reason) = match removal {
        TeardownRemoval::Task {
            repo_root, branch, ..
        } => (Some(repo_root), Some(branch), "task_worktree_reclaim"),
        TeardownRemoval::Directory {
            repo_root,
            branch,
            reason,
        } => (repo_root, branch, reason),
    };
    let cleanup = || -> Result<WorktreeRemovalResult, String> {
        let operation = checkout_lock::CheckoutOperation::claim(worktree_path)?;
        if let Some(repo_root) = repo_root {
            operation.is_initializing(repo_root)?;
        }
        let write_marker =
            || write_reclaim_marker_before_removal(worktree_path, branch, repo_root, reason);
        // Preserve failure ordering: task cleanup writes the reclaim marker before invalidating
        // node hydration; directory cleanup first acquires the lease that excludes node installs.
        if matches!(removal, TeardownRemoval::Task { .. }) {
            write_marker()?;
        }
        let _node_lease = node_hydration::invalidate_for_removal(Path::new(worktree_path))?;
        let qos = build_output::BackgroundQos::enter();
        if matches!(removal, TeardownRemoval::Directory { .. }) {
            write_marker()?;
            #[cfg(any(test, feature = "test-support"))]
            run_reclaim_remove_hook_for_test(worktree_path);
        }
        build_output::remove_links_before_reclaim(Path::new(worktree_path))
            .map_err(|error| format!("build output link cleanup failed: {error}"))?;

        removal::prepare_checkout_removal(Path::new(worktree_path))?;
        let seal =
            crate::git_policy::worker::CheckoutSealCleanup::capture(Path::new(worktree_path));

        let mut errors = Vec::new();
        let mut removed = false;
        if let Some(repo_root) = repo_root {
            (removed, errors) = removal::remove_registered_checkout(
                &operation,
                repo_root,
                worktree_path,
                branch,
                matches!(removal, TeardownRemoval::Task { .. }),
            )?;
        }
        // A Git error preserves the checkout. Only the independently admitted
        // filesystem-only arm may use recursive removal; never escalate a failure.
        if matches!(
            removal,
            TeardownRemoval::Directory {
                repo_root: None,
                ..
            }
        ) {
            match remove_directory(worktree_path) {
                Ok(()) => removed = true,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => removed = true,
                Err(error) => errors.push(format!("directory cleanup failed: {error}")),
            }
        }

        drop(qos);
        let mut branch_deleted = false;
        if removed {
            match removal {
                TeardownRemoval::Task {
                    repo_root,
                    branch,
                    delete_branch,
                } => {
                    if delete_branch {
                        match git(repo_root, &["branch", "-D", branch]) {
                            Ok(_) => branch_deleted = true,
                            Err(message) => {
                                if local_branch_ref_is_missing(repo_root, branch) {
                                    branch_deleted = true;
                                } else {
                                    errors.push(message);
                                }
                            }
                        }
                    }
                    crate::remote_workspaces::drop_at_reclaim(repo_root, worktree_path);
                    remove_hydration_manifest(worktree_path);
                    // The sibling reclaim marker keeps the parent non-empty until marker pruning,
                    // so processes still holding the removed root open can detect its removal.
                    if let Some(parent) = Path::new(worktree_path).parent() {
                        let _ = std::fs::remove_dir(parent); // non-recursive: fails if non-empty
                    }
                }
                TeardownRemoval::Directory { repo_root, .. } => {
                    remove_hydration_manifest(worktree_path);
                    crate::remote_workspaces::drop_at_reclaim(
                        repo_root.unwrap_or(""),
                        worktree_path,
                    );
                    if let Some(repo_root) = repo_root {
                        if let Err(error) = git(repo_root, &["worktree", "prune"]) {
                            errors.push(format!("git worktree prune failed: {error}"));
                        }
                    }
                }
            }
            seal.forget();
        }
        Ok(WorktreeRemovalResult {
            removed,
            branch_deleted,
            error: if errors.is_empty() {
                None
            } else {
                Some(errors.join("; "))
            },
        })
    };
    cleanup().unwrap_or_else(|error| WorktreeRemovalResult {
        removed: false,
        branch_deleted: false,
        error: Some(error),
    })
}

#[cfg(any(test, feature = "test-support"))]
static RECLAIM_REMOVE_HOOK: Mutex<Option<(String, fn(&str))>> = Mutex::new(None);

#[cfg(any(test, feature = "test-support"))]
pub fn set_reclaim_remove_hook_for_test(target_path: Option<String>, hook: Option<fn(&str)>) {
    *RECLAIM_REMOVE_HOOK
        .lock()
        .expect("reclaim remove hook poisoned") = target_path.zip(hook);
}

#[cfg(any(test, feature = "test-support"))]
fn run_reclaim_remove_hook_for_test(worktree_path: &str) {
    let hook = RECLAIM_REMOVE_HOOK
        .lock()
        .expect("reclaim remove hook poisoned")
        .as_ref()
        .filter(|(target, _)| target == worktree_path)
        .map(|(_, hook)| *hook);
    if let Some(hook) = hook {
        hook(worktree_path);
    }
}

fn remove_directory_after_teardown_with(
    worktree_path: &str,
    repo_root: Option<&str>,
    branch: Option<&str>,
    remove_directory: impl FnOnce(&str) -> std::io::Result<()>,
) -> WorktreeRemovalResult {
    remove_directory_after_teardown_with_reason(
        worktree_path,
        repo_root,
        branch,
        "disk_truth_reclaim_metadata_unavailable",
        remove_directory,
    )
}

/// Write the evidence reclaim marker and remove a checkout after its caller has retained both the
/// runtime operation slot and teardown marker through final disk/store/liveness revalidation.
pub fn remove_evidence_worktree_after_teardown(worktree_path: &Path) -> WorktreeRemovalResult {
    let repo_root = match std::fs::symlink_metadata(worktree_path.join(".git")) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        _ => match discover_git_common_directory(worktree_path) {
            Ok(common) => Some(common),
            Err(error) => {
                return WorktreeRemovalResult {
                    removed: false,
                    branch_deleted: false,
                    error: Some(error),
                }
            }
        },
    };
    remove_directory_after_teardown_with_reason(
        &worktree_path.to_string_lossy(),
        repo_root.as_deref(),
        None,
        "evidence_worktree_reclaim",
        |path| std::fs::remove_dir_all(path),
    )
}

/// Remove a directory only after it has already been verified as an eligible worktree candidate,
/// using filesystem-only cleanup only when Git metadata is absent. Git errors never grant removal
/// authority. The marker records unavailable identity as JSON nulls before deletion can begin.
pub fn remove_directory_after_teardown(
    worktree_path: &str,
    repo_root: Option<&str>,
    branch: Option<&str>,
) -> WorktreeRemovalResult {
    remove_directory_after_teardown_with(worktree_path, repo_root, branch, |path| {
        std::fs::remove_dir_all(path)
    })
}

/// A missing registration is a separate, positively admitted disk-truth case,
/// not a fallback for malformed Git metadata or a failed Git removal.
pub fn preserve_unregistered_checkout(
    candidate: &crate::disk_truth::DiskTruthCandidate,
    worktree: &TaskWorktree,
    recorded_tip: Option<&str>,
    output_dir: &Path,
) -> Result<(), String> {
    unregistered_checkout_files(
        candidate,
        worktree,
        recorded_tip,
        output_dir,
        UnregisteredCheckoutAction::Preserve,
    )
    .map(|_| ())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum UnregisteredCheckoutAction {
    Inspect,
    Preserve,
    Discard,
}

/// Read through a private index in the main repository, never through the missing gitdir.
/// Discard keeps the same surviving refs and tracked snapshot as reclaim, but also
/// deletes authored untracked files, because the task's work item has been settled or
/// discarded, so nobody can still claim them.
pub fn unregistered_checkout_files(
    candidate: &crate::disk_truth::DiskTruthCandidate,
    worktree: &TaskWorktree,
    recorded_tip: Option<&str>,
    output_dir: &Path,
    action: UnregisteredCheckoutAction,
) -> Result<Vec<String>, String> {
    crate::disk_truth::revalidate_candidate(candidate)?;
    let pointer =
        std::fs::read_to_string(candidate.path.join(".git")).map_err(|error| error.to_string())?;
    let gitdir = candidate.path.join(
        pointer
            .trim()
            .strip_prefix("gitdir: ")
            .ok_or("invalid gitdir pointer")?,
    );
    if !matches!(std::fs::symlink_metadata(&gitdir), Err(error) if error.kind() == std::io::ErrorKind::NotFound)
    {
        return Err(
            "checkout administration still exists; cannot infer its HEAD from main-repository refs"
                .into(),
        );
    }
    let common = gitdir
        .parent()
        .and_then(Path::parent)
        .ok_or("gitdir has no common directory")?
        .canonicalize()
        .map_err(|error| error.to_string())?;
    let main_common = discover_git_common_directory(Path::new(&worktree.repo_root))?;
    if common
        != Path::new(&main_common)
            .canonicalize()
            .map_err(|error| error.to_string())?
    {
        return Err("dangling gitdir belongs to a different repository".into());
    }
    // Losing the per-checkout index/HEAD does not lose objects held by main-repository refs.
    // Keep every known tip under its own ref; never rewrite an older preserved delivery away.
    let mut tips = Vec::new();
    if let Some(tip) = task_branch_tip_for_cleanup(worktree).map_err(|error| error.to_string())? {
        tips.push(tip);
    }
    for reference in recorded_tip.into_iter().map(str::to_string).chain([
        accepted_delivery_ref(&candidate.task_id),
        reclaimed_delivery_ref(&candidate.task_id),
        worktree.base_sha.clone(),
    ]) {
        let output = git_raw(
            &worktree.repo_root,
            &[
                "rev-parse",
                "--verify",
                "--quiet",
                &format!("{reference}^{{commit}}"),
            ],
        )
        .map_err(|error| error.to_string())?;
        if output.status.success() {
            let tip = String::from_utf8(output.stdout)
                .map_err(|error| error.to_string())?
                .trim()
                .to_string();
            if !tips.contains(&tip) {
                tips.push(tip);
            }
        } else if output.status.code() != Some(1) {
            return Err(format!(
                "cannot inspect recorded delivery: {}",
                git_failure(&output)
            ));
        }
    }
    let baseline = tips
        .first()
        .ok_or("no surviving task, delivery or base commit; tracked files cannot be identified")?;
    for tip in tips
        .iter()
        .filter(|_| action != UnregisteredCheckoutAction::Inspect)
    {
        preserve_delivery_ref(
            &worktree.repo_root,
            format!("refs/alfonso/reclaimed/{}-{tip}", candidate.task_id),
            tip,
            "unregistered checkout",
        )
        .map_err(|error| error.to_string())?;
    }
    std::fs::create_dir_all(output_dir).map_err(|error| error.to_string())?;
    let scratch = output_dir.join(format!(
        ".{}.reclaim-index-{}",
        candidate.task_id,
        std::process::id()
    ));
    std::fs::create_dir(&scratch)
        .map_err(|error| format!("create preservation index {}: {error}", scratch.display()))?;
    let preserve = || -> Result<Vec<String>, String> {
        let run = |args: &[&str]| -> Result<Vec<u8>, String> {
            let mut command =
                crate::git_policy::internal_command(&candidate.path, OsStr::new("git"));
            clear_git_identity_environment(&mut command);
            if args.first() == Some(&"commit-tree") {
                RepositoryCommitIdentity::resolve(|key| {
                    git(
                        &worktree.repo_root,
                        &RepositoryCommitIdentity::config_args(key),
                    )
                })?
                .apply(&mut command);
            }
            command
                .env("GIT_DIR", prefrontal_process::git_path(&common).as_os_str())
                .env(
                    "GIT_WORK_TREE",
                    prefrontal_process::git_path(&candidate.path).as_os_str(),
                )
                .env(
                    "GIT_INDEX_FILE",
                    prefrontal_process::git_path(&scratch.join("index")).as_os_str(),
                )
                .args(args);
            match crate::bounded_process::run_bounded(
                command,
                Instant::now() + Duration::from_secs(60),
                16 * 1024 * 1024,
            ) {
                crate::bounded_process::BoundedOutput::Exited {
                    success: true,
                    stdout,
                    truncated: false,
                } => Ok(stdout),
                other => Err(format!("unregistered checkout git {args:?}: {other:?}")),
            }
        };
        run(&["read-tree", baseline])?;
        let untracked = run(&[
            "ls-files",
            "--others",
            "--exclude-standard",
            "-z",
            "-x",
            "/target/",
            "-x",
            "/node_modules/",
        ])?;
        let manifest = read_hydration_manifest(&worktree.path);
        let mut offenders = Vec::new();
        for (code, listing) in [
            ("??", untracked),
            (
                "!!",
                run(&[
                    "ls-files",
                    "--others",
                    "--ignored",
                    "--exclude-standard",
                    "--directory",
                    "-z",
                ])?,
            ),
        ] {
            for name in listing
                .split(|byte| *byte == 0)
                .filter(|name| !name.is_empty())
            {
                let path = std::str::from_utf8(name)
                    .map_err(|_| "non-UTF-8 untracked path requires manual recovery")?;
                offenders.extend(authored_reclaim_entry_paths(
                    code,
                    path,
                    &candidate.path,
                    Path::new(&worktree.repo_root),
                    manifest.as_ref(),
                ));
            }
        }
        if let Some(manifest) = manifest.as_ref() {
            offenders.extend(
                manifest
                    .fallback_hidden_files
                    .iter()
                    .filter(|path| candidate.path.join(path).exists())
                    .cloned(),
            );
        }
        if !offenders.is_empty() && action == UnregisteredCheckoutAction::Preserve {
            return Err(format!(
                "untracked files cannot be reconstructed from surviving refs (including ignored authored files): {}",
                offenders.join(", ")
            ));
        }
        let mut removed_paths = offenders;
        let changed = run(&["diff", "--name-only", "-z", "--"])?;
        for path in changed
            .split(|byte| *byte == 0)
            .filter(|path| !path.is_empty())
        {
            removed_paths.push(
                std::str::from_utf8(path)
                    .map_err(|_| "non-UTF-8 tracked path requires manual recovery")?
                    .to_string(),
            );
        }
        removed_paths.sort();
        removed_paths.dedup();
        if action == UnregisteredCheckoutAction::Inspect {
            crate::disk_truth::revalidate_candidate_identity(candidate)?;
            return Ok(removed_paths);
        }
        // A private index can snapshot tracked files, including binary edits and deletions,
        // without recreating checkout administration or touching the main checkout's index.
        run(&["add", "--update", "--", "."])?;
        let tree = String::from_utf8(run(&["write-tree"])?).map_err(|error| error.to_string())?;
        let tip = String::from_utf8(run(&[
            "commit-tree",
            tree.trim(),
            "-p",
            baseline,
            "-m",
            "Preserve tracked files of an unregistered worker checkout",
        ])?)
        .map_err(|error| error.to_string())?;
        let reference = preserve_delivery_ref(
            &worktree.repo_root,
            format!(
                "refs/alfonso/reclaimed/{}-leftovers-{}",
                candidate.task_id,
                tip.trim()
            ),
            tip.trim(),
            "unregistered tracked leftovers",
        )
        .map_err(|error| error.to_string())?;
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] INFO: unregistered checkout {} tracked leftovers retained at {}",
            candidate.task_id, reference
        );
        crate::disk_truth::revalidate_candidate_identity(candidate)?;
        Ok(removed_paths)
    };
    let result = preserve();
    let _ = std::fs::remove_dir_all(&scratch);
    result
}

/// Remove a positively admitted lost-registration directory after its surviving work was preserved.
pub fn remove_unregistered_task_directory_after_teardown(
    candidate: &crate::disk_truth::DiskTruthCandidate,
    branch: Option<&str>,
) -> WorktreeRemovalResult {
    let remove = || -> Result<(), String> {
        crate::disk_truth::revalidate_candidate(candidate)?;
        if !crate::worktree_reclaim::has_missing_worktree_registration(candidate) {
            return Err("candidate no longer has a proven missing worktree registration".into());
        }
        let path = candidate.path.to_string_lossy();
        write_reclaim_marker_before_removal(
            &path,
            branch,
            None,
            "disk_truth_reclaim_metadata_unavailable",
        )?;
        crate::disk_truth::revalidate_candidate(candidate)?;
        if !crate::worktree_reclaim::has_missing_worktree_registration(candidate) {
            return Err("candidate worktree registration changed before removal".into());
        }
        build_output::remove_links_before_reclaim(&candidate.path)
            .map_err(|error| format!("build output link cleanup failed: {error}"))?;
        removal::prepare_checkout_removal(&candidate.path)?;
        {
            let _qos = build_output::BackgroundQos::enter();
            std::fs::remove_dir_all(&candidate.path).map_err(|error| error.to_string())?;
        }
        remove_hydration_manifest(&path);
        Ok(())
    };
    match remove() {
        Ok(()) => WorktreeRemovalResult {
            removed: true,
            branch_deleted: false,
            error: None,
        },
        Err(error) => WorktreeRemovalResult {
            removed: false,
            branch_deleted: false,
            error: Some(error),
        },
    }
}

fn local_branch_ref_is_missing(repo_root: &str, branch: &str) -> bool {
    git_raw(
        repo_root,
        &[
            "show-ref",
            "--verify",
            "--quiet",
            &format!("refs/heads/{branch}"),
        ],
    )
    .is_ok_and(|output| output.status.code() == Some(1))
}

// ── bridge liveness (the (c) ordering contract with AFT) ─────────────────────

/// The pidfile a task-bridge writes while it holds open handles for a worktree: a SIBLING
/// of the worktree dir (`<path>.aft-bridge.pid`), OUTSIDE the git tree (an inside-the-tree
/// pidfile would dirty git status).
pub fn worktree_bridge_pidfile_path(worktree_path: &str) -> String {
    format!("{worktree_path}.aft-bridge.pid")
}

/// The marker left behind when a worktree directory is reclaimed: a sibling file
/// (`<path>.reclaimed`) carrying `{reclaimedAtMs, branch, repoRoot}` JSON. It exists so
/// processes that held the directory open (AFT language servers, watchers) can learn the
/// root is gone from a durable fact instead of inferring it from an ENOENT.
///
/// The marker is READ-ONLY to consumers, and the writer owns its lifecycle;
/// `prune_stale_reclaim_markers` (7-day TTL) is the SOLE deletion path. A consumer unlinking it would make the marker shared mutable state
/// between daemons: with two holders of one root, the race's loser sees the signal
/// vanish mid-read, silently, which is the original missing-signal leak rebuilt one
/// level up. Consumers are idempotent, so re-observing an acted-on marker costs
/// nothing. Consumption clauses: the marker collapses the wait for a root already
/// confirmed absent but never causes a teardown on its own, and a marker for a root
/// whose directory still exists must be ignored (the destructive side takes the
/// stronger evidence).
pub fn worktree_reclaimed_marker_path(worktree_path: &str) -> String {
    format!("{worktree_path}.reclaimed")
}

pub use crate::worktree_reclaim::prune_stale_reclaim_markers;

fn sha256(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

// Preserve the former implementation only as an independent compatibility oracle.
#[cfg(test)]
fn legacy_sha256_reference(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64) * 8;
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for (i, word) in w.iter_mut().enumerate().take(16) {
            *word = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let mut v = h;
        for i in 0..64 {
            let s1 = v[4].rotate_right(6) ^ v[4].rotate_right(11) ^ v[4].rotate_right(25);
            let ch = (v[4] & v[5]) ^ ((!v[4]) & v[6]);
            let t1 = v[7]
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = v[0].rotate_right(2) ^ v[0].rotate_right(13) ^ v[0].rotate_right(22);
            let maj = (v[0] & v[1]) ^ (v[0] & v[2]) ^ (v[1] & v[2]);
            let t2 = s0.wrapping_add(maj);
            v[7] = v[6];
            v[6] = v[5];
            v[5] = v[4];
            v[4] = v[3].wrapping_add(t1);
            v[3] = v[2];
            v[2] = v[1];
            v[1] = v[0];
            v[0] = t1.wrapping_add(t2);
        }
        for i in 0..8 {
            h[i] = h[i].wrapping_add(v[i]);
        }
    }
    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

#[cfg(test)]
fn canonical_hydration_scratch(label: &str) -> (prefrontal_test_support::ScratchDir, PathBuf) {
    let scratch = prefrontal_test_support::ScratchDir::new(label);
    // Resolve the test-owned directory once, not selected files beneath it.
    // This removes macOS's /var alias without trusting fixture symlinks.
    let root = std::fs::canonicalize(scratch.join("")).unwrap();
    (scratch, root)
}

#[cfg(test)]
mod tests;

#[path = "worktree_prepare.rs"]
pub mod prepare;

#[path = "worktree_worker_guide.rs"]
pub mod worker_guide;
