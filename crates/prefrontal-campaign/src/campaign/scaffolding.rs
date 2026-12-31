//! Campaign orchestration methods.
//!
//! Campaign orchestration uses the domain's types without exposing its state
//! to the composition root.

pub const CAMPAIGN_LEASE_MS: i64 = 90_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveIqFloorConfig {
    pub audit: f64,
    design_review: f64,
    diagnose: f64,
    #[serde(default = "default_spec_iq_floor")]
    spec: f64,
    evaluate: f64,
    explain: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveRigorConfig {
    #[serde(default = "default_rigor_ceiling", alias = "user_ceiling")]
    pub user_ceiling: String,
}

pub fn default_rigor_ceiling() -> String {
    "r2".to_string()
}

/// The resolution path after cancellation grace expires is chosen by the phase
/// driver that owns the attempt's retry ladder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelGraceResolution {
    /// Recreate the same underlying request without spending a retry strike.
    ReplaceAtSameStrike,
    /// Mark the attempt failed so the phase-specific ladder creates its successor.
    ReenterPhaseLadder,
}

pub fn terminal_provider_error_code(reply: Option<&str>) -> &'static str {
    if reply.is_some_and(|value| !value.trim().is_empty()) {
        "terminal_provider_error_with_reply"
    } else {
        "confirmed_terminal_no_output"
    }
}

pub const DISPATCH_DETERMINISTIC_REFUSAL_STRIKE_CAP: u32 = 3;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaunchDeferral {
    pub code: Option<String>,
    pub error: Option<String>,
    pub detail: String,
}

pub fn launch_deferral_from_reply(reply: &Value) -> Option<LaunchDeferral> {
    if reply.get("ok").and_then(Value::as_bool) != Some(false) {
        return None;
    }
    let code = reply.get("code").and_then(Value::as_str).map(str::to_owned);
    let error = reply
        .get("error")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let detail = match (code.as_deref(), error.as_deref()) {
        (Some(code), Some(error)) => format!("{code}: {error}"),
        (Some(code), None) => code.to_string(),
        (None, Some(error)) => error.to_string(),
        (None, None) => "launch returned without a durable task".to_string(),
    };
    Some(LaunchDeferral {
        code,
        error,
        detail,
    })
}

pub fn is_deterministic_dispatch_refusal(code: &str) -> bool {
    // `parent_dirty` is the current launch error code. Accept the older namespaced form too, so
    // a module paired with an older launcher still reports the blocked parent instead of retrying indefinitely.
    matches!(code, "parent_dirty" | "worktree_parent_dirty")
}

pub fn campaign_dispatch_deferred_log(intent_id: &str, detail: &str) -> String {
    format!(
        "[{PREFRONTAL_MODULE_ID}] WARN: campaign dispatch {intent_id} launch deferred: {detail}"
    )
}

pub fn existing_crate_directories(project_root: &str) -> BTreeSet<String> {
    std::fs::read_dir(Path::new(project_root).join("crates"))
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .filter(|entry| entry.path().is_dir())
        .filter_map(|entry| entry.file_name().into_string().ok())
        .collect()
}

pub fn sha256_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn atomic_write(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let temp = path.with_extension(format!(
        "{}.tmp",
        path.extension()
            .and_then(|value| value.to_str())
            .unwrap_or("json")
    ));
    {
        let mut file = std::fs::File::create(&temp)?;
        std::io::Write::write_all(&mut file, bytes)?;
        prefrontal_core::write_ledger::credit(
            prefrontal_core::write_ledger::Domain::Artifacts,
            "",
            bytes.len() as u64,
            bytes.len() as u64,
        );
        file.sync_all()?;
    }
    std::fs::rename(temp, path)
}

#[cfg(any(test, feature = "test-support"))]
pub fn resolve_git_commit_oid(project_root: &Path, revision: &str) -> Result<String, String> {
    prefrontal_base::git_input::refuse_option(revision, "campaign base ref")?;
    if revision.trim().is_empty() {
        return Err("base_sha cannot be empty".to_string());
    }
    let output = Command::git()
        .arg("-C")
        .arg(prefrontal_process::git_path(project_root).as_ref())
        .args([
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{revision}^{{commit}}"),
        ])
        .output()
        .map_err(|error| format!("resolve base_sha to a commit: {error}"))?;
    if !output.status.success() {
        return Err("base_sha does not resolve to a commit".to_string());
    }
    let oid = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !matches!(oid.len(), 40 | 64) || !oid.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("git returned a non-canonical commit OID".to_string());
    }
    Ok(oid.to_ascii_lowercase())
}

/// Resolve a campaign's integration ref in the campaign's root: the caller's
/// directory, or the project root the draft named with `root:`.
///
/// The directory travels into the refusal because the same ref name resolves in
/// one checkout and not another: an owner reading "does not resolve" needs to
/// know WHERE it was looked for before deciding whether to create the branch,
/// fetch it, or fire from a different directory.
pub fn validate_campaign_integration_ref(
    campaign_root: &str,
    integration_ref: &str,
) -> Result<prefrontal_base::worktree::CampaignIntegrationBranch, ManagerOpError> {
    prefrontal_base::worktree::validate_campaign_integration_branch(campaign_root, integration_ref)
        .map_err(|error| {
            if error.code == "integration_ref_not_found" {
                ManagerOpError::integration_ref_not_found(
                    integration_ref,
                    format!("{} (resolved in {campaign_root})", error.message),
                )
            } else {
                ManagerOpError {
                    code: error.code,
                    message: format!("{} (resolved in {campaign_root})", error.message),
                }
            }
        })
}

pub fn resolve_campaign_integration_ref(
    campaign_root: &str,
    integration_ref: &str,
) -> Result<prefrontal_base::worktree::CampaignIntegrationBranch, ManagerOpError> {
    prefrontal_base::worktree::resolve_campaign_integration_branch(campaign_root, integration_ref)
        .map_err(|error| {
            if error.code == "integration_ref_not_found" {
                ManagerOpError::integration_ref_not_found(
                    integration_ref,
                    format!("{} (resolved in {campaign_root})", error.message),
                )
            } else {
                ManagerOpError {
                    code: error.code,
                    message: format!("{} (resolved in {campaign_root})", error.message),
                }
            }
        })
}

/// Resolve the ref a consult's evidence is pinned at to the commit it names now.
pub fn resolve_evidence_revision(
    repo_root: &Path,
    revision_name: &str,
) -> Result<String, ManagerOpError> {
    prefrontal_base::worktree::repository_ref_sha(&repo_root.to_string_lossy(), revision_name)
        .map_err(|_| {
            evidence_intake_error(
                "evidence_ref_unresolved",
                format!(
                    "evidence ref {revision_name} does not resolve in repository {}",
                    repo_root.display()
                ),
            )
        })
}

/// Whether a prompt token names `file`, reading a relative token against
/// `directory` and ignoring a `:line` citation suffix.
pub fn token_names_file_under(token: &str, directory: &str, file: &str) -> bool {
    let token = strip_citation_suffix(token);
    let candidate = if Path::new(token).is_absolute() {
        PathBuf::from(token)
    } else {
        Path::new(directory).join(token.trim_start_matches("./"))
    };
    match (
        std::fs::canonicalize(candidate),
        std::fs::canonicalize(file),
    ) {
        (Ok(candidate), Ok(file)) => candidate == file,
        _ => false,
    }
}

/// A live integration ref makes every shared-path slice cut its worktree from
/// the campaign branch tip. Spec graph minting adds a predecessor edge so the
/// next cut cannot start until the previous slice has settled and landed.
pub fn spec_slice_plan_execution(campaign: &CampaignRecord) -> SpecSlicePlanExecution {
    campaign
        .integration_ref
        .as_deref()
        .filter(|reference| !reference.trim().is_empty())
        .map_or(SpecSlicePlanExecution::Unserialized, |_| {
            SpecSlicePlanExecution::SerializedOnIntegrationRef
        })
}

pub fn campaign_lease_owner() -> String {
    prefrontal_core::campaign::lease::core_lease_owner()
}

/// Human-readable epic title for a spec campaign's minted graph. Prefers the
/// draft's frontmatter `title:` (read from the draft file on disk), falling
/// back to the draft file's basename, then a campaign-id label: the full
/// absolute path made an unreadable card header in the app's workflow view.
pub fn spec_epic_title(campaign: &CampaignRecord) -> String {
    if let Some(path) = campaign.spec_draft_path.as_deref() {
        if let Ok(text) = std::fs::read_to_string(path) {
            for line in text.lines().take(20) {
                if let Some(value) = line.strip_prefix("title:") {
                    let value = value.trim().trim_matches('"').trim_matches('\'');
                    if !value.is_empty() {
                        return value.to_string();
                    }
                }
            }
        }
        if let Some(name) = Path::new(path).file_stem().and_then(|stem| stem.to_str()) {
            return name.to_string();
        }
    }
    format!("Spec campaign {}", campaign.campaign_id)
}

/// Map a consult lifecycle phase to its token in the spec status view.
/// `SpecRoundsPending` uses the app-facing token `spec_rounds`; every other
/// phase uses its own token.
pub fn spec_status_phase_token(phase: LifecyclePhase) -> &'static str {
    match phase {
        LifecyclePhase::SpecRoundsPending => "spec_rounds",
        other => other.token(),
    }
}

/// Parse the numeric ordinal out of a slice campaign_role (`s1` → 1, `s10` →
/// 10). Non-slice roles sort after all real slices (returns `usize::MAX`).
pub fn slice_ordinal(role: &str) -> usize {
    crate::spec::slice_reports::slice_number(Some(role)).unwrap_or(usize::MAX)
}

/// Whether a drive-pass failure can ever succeed by retrying the identical input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DriveFailureClass {
    /// Retry-proof on the frozen input: the draft drifted past its classified digest, a
    /// persisted plan/draft value is corrupt or unparseable, or the store write shape itself
    /// violates a CHECK constraint or the schema. The first detection terminalizes the consult.
    Deterministic,
    /// An `invalid_request` wrapper reports an aggregator reply schema error.
    /// Confirm an identical repeat before treating the wrapper as retry-proof.
    DeterministicShape,
    /// May clear without any input change: store busy/locked, provider unavailable, channel
    /// loss, timeouts, outcome-unknown. These ride the consecutive-failure strike cap.
    Transient,
}

#[cfg(any(test, feature = "test-support"))]
fn evidence_intake_test_gates() -> &'static Mutex<HashMap<String, EvidenceIntakeTestGate>> {
    static GATES: std::sync::OnceLock<Mutex<HashMap<String, EvidenceIntakeTestGate>>> =
        std::sync::OnceLock::new();
    GATES.get_or_init(|| Mutex::new(HashMap::new()))
}

#[cfg(any(test, feature = "test-support"))]
struct EvidenceIntakeTestGate {
    entered: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

/// The DIAGNOSTIC ops drive internal machinery directly (start supervised raw campaigns, plant
/// a mid-flight state, force a gate eval / sweep): a test/boot seam, NOT a production surface.
/// A build without the `test-support` feature, such as a release build, always refuses them.
/// A test build also needs `PREFRONTAL_CORE_DIAGNOSTICS=1`, which only the e2e harness sets.
/// `force_state` additionally refuses terminal tokens even when enabled (defence in depth).
pub fn diagnostics_enabled() -> bool {
    cfg!(any(test, feature = "test-support"))
        && std::env::var("PREFRONTAL_CORE_DIAGNOSTICS").is_ok_and(|v| v == "1")
}

pub fn provider_snapshot_from_stamp(
    origin_dir: &str,
    outcome: ProjectStampOutcome,
    committed_at: i64,
) -> Result<ProjectIdentitySnapshot, ManagerOpError> {
    let (project_id, provisional) = match outcome {
        ProjectStampOutcome::Resolved { project_id, .. } => (project_id, false),
        ProjectStampOutcome::Unavailable { project_id, .. }
        | ProjectStampOutcome::Disabled { project_id }
        | ProjectStampOutcome::RegistryAbsent { project_id } => (project_id, true),
    };
    ProjectIdentitySnapshot::new(
        origin_dir,
        project_id,
        provisional,
        provisional.then_some(committed_at),
    )
    .map_err(|error| ManagerOpError::corrupt(error.to_string()))
}

use crate::campaign::default_branch::{
    require_repository_with_commit, unnamed_integration_ref, DefaultBranch,
    UNNAMED_INTEGRATION_REF_KEY,
};
use crate::campaign::{CampaignPorts, CampaignService};

/// The evidence of a consult in a folder that Git has nothing to read from: the panel
/// answers from the prompt, and the files it names stay where they are.
fn snapshot_without_repository(params: &AthenaConsultParams) -> PreparedEvidenceSnapshot {
    let caller = PathBuf::from(params.repository_directory());
    let caller = caller.canonicalize().unwrap_or(caller);
    let external = evidence_prompt_tokens(&params.prompt)
        .into_iter()
        .filter_map(|token| absolute_evidence_path(&token))
        .map(|path| path.canonicalize().unwrap_or(path))
        .filter(|path| !path.starts_with(&caller))
        .map(|path| {
            format!(
                "{}: caller has no Git evidence repository or registered workspace",
                path.display()
            )
        })
        .collect::<Vec<_>>();

    PreparedEvidenceSnapshot {
        package_ceiling_estimates: BTreeMap::new(),
        comparison: None,
        head_sha: String::new(),
        revision: None,
        includes: Vec::new(),
        named_paths: external
            .into_iter()
            .map(|reason| {
                mention_note(
                    reason,
                    crate::consult::named_paths::NamedPathMode::NotAttached,
                    Vec::new(),
                )
            })
            .collect(),
        draft_evidence_paths: None,
    }
}

fn spec_fire_reply(consult: &ConsultRecord, adopted: bool) -> Value {
    let mut reply = json!({
        "consultId": consult.consult_id,
        "state": "running",
        "kind": "spec",
        "specRoot": consult.repository_root(),
        "specEvidenceCommit": consult.evidence_head_sha,
    });
    if adopted {
        reply["adopted"] = json!(true);
    }
    let includes =
        serde_json::from_str::<Vec<EvidenceIncludeRecord>>(&consult.evidence_includes_json)
            .unwrap_or_default();
    let mut attached = includes
        .iter()
        .filter(|record| record.is_text() && record.skip_reason.is_none())
        .map(|record| {
            let path = record
                .foreign
                .as_ref()
                .map_or(record.path.as_str(), |source| source.original_path.as_str());
            (
                crate::consult::named_paths::estimated_tokens(record.bytes),
                path,
            )
        })
        .collect::<Vec<_>>();
    if !attached.is_empty() {
        attached.sort_unstable_by(|a, b| b.cmp(a));
        let tokens = attached.iter().map(|(tokens, _)| tokens).sum::<u64>();
        let largest = attached
            .iter()
            .take(3)
            .map(|(tokens, path)| json!({"path": path, "tokens": tokens}))
            .collect::<Vec<_>>();
        reply["specAttachedEvidence"] =
            json!({"files": attached.len(), "tokens": tokens, "largest": largest});
    }
    let skipped = includes.iter().filter_map(|record| {
        let reason = record.spec_start_skip_reason()?;
        let path = record
            .foreign
            .as_ref()
            .map_or(record.path.as_str(), |source| source.original_path.as_str());
        Some((path, reason))
    });
    let count = skipped.clone().count();
    if count > 0 {
        const SHOWN: usize = 10;
        let files = skipped
            .take(SHOWN)
            .map(|(path, reason)| json!({"path": path, "reason": reason}))
            .collect::<Vec<_>>();
        reply["specSkippedEvidence"] =
            json!({"files": files, "remaining": count.saturating_sub(SHOWN)});
    }
    reply
}

fn attach_draft_evidence_paths(
    params: &AthenaConsultParams,
    draft: &crate::spec::runtime::ValidatedSpecDraft,
    snapshot: &mut PreparedEvidenceSnapshot,
) -> Result<(), ManagerOpError> {
    use crate::spec::evidence_paths::{draft_path, prefix_matches, DraftEvidencePaths};
    use crate::spec::runtime::split_front_matter;

    if snapshot.head_sha.is_empty() {
        snapshot.draft_evidence_paths = Some(DraftEvidencePaths {
            excluded_prefixes: draft.evidence_excludes.clone(),
            ..DraftEvidencePaths::default()
        });
        return Ok(());
    }
    let repo = prefrontal_base::worktree::repository_root(params.repository_directory())
        .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
    let repo = Path::new(&repo);
    let text = std::str::from_utf8(&draft.bytes)
        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
    let body = split_front_matter(text).map_or(text, |(_, body)| body);
    let (mut paths, mut files) = DraftEvidencePaths::resolve(
        repo,
        &snapshot.head_sha,
        body,
        draft.evidence_excludes.clone(),
    );
    if let Some(draft_path) = draft_path(&draft.path, repo) {
        paths.named_files.remove(&draft_path);
        paths.missing_paths.remove(&draft_path);
    }
    let excluded = |path: &str| prefix_matches(&paths.excluded_prefixes, Path::new(path));
    snapshot
        .includes
        .retain(|include| include.record.foreign.is_some() || !excluded(&include.record.path));
    snapshot
        .named_paths
        .retain(|candidate| !excluded(&candidate.named.path));
    let named_files = paths
        .named_files
        .iter()
        .filter(|file| {
            !snapshot
                .named_paths
                .iter()
                .any(|candidate| &candidate.named.path == *file)
        })
        .filter_map(|file| files.remove_entry(file))
        .collect::<Vec<_>>();
    let symbols =
        crate::consult::named_paths::prompt_path_symbols(body, &|token| draft_path(token, repo));
    snapshot.named_paths.extend(read_prompt_named_files(
        repo,
        &snapshot.head_sha,
        &named_files,
        &snapshot.includes,
        &symbols,
    ));
    snapshot
        .named_paths
        .extend(paths.missing_paths.iter().map(|path| {
            mention_note(
                path.clone(),
                crate::consult::named_paths::NamedPathMode::NotInRepository,
                Vec::new(),
            )
        }));
    snapshot.draft_evidence_paths = (!paths.is_empty()).then_some(paths);
    Ok(())
}

/// Split a snapshot's drafts the way the store takes them: the comparison diff, when
/// there is one, is the first draft.
fn consult_admission<'a>(
    snapshot: &PreparedEvidenceSnapshot,
    drafts: &'a [EvidenceDraft],
) -> ConsultAdmission<'a> {
    let (comparison, includes) = drafts.split_at(usize::from(snapshot.comparison.is_some()));
    ConsultAdmission {
        comparison,
        includes,
        refire_decisions: &[],
    }
}

fn refuse_foreign_evidence(refused: Vec<String>) -> Result<(), ManagerOpError> {
    if refused.is_empty() {
        return Ok(());
    }
    Err(evidence_intake_error(
        "evidence_path_refused",
        format!(
            "evidence paths refused before consult submission:\n{}",
            refused.join("\n")
        ),
    ))
}

impl CampaignService {
    pub async fn prepare_athena_evidence(
        &self,
        ports: &dyn CampaignPorts,
        params: &AthenaConsultParams,
        served_draft_path: Option<&str>,
    ) -> Result<PreparedEvidenceSnapshot, ManagerOpError> {
        let repo_root =
            match prefrontal_base::worktree::repository_root(params.repository_directory()) {
                Ok(root) => PathBuf::from(root).canonicalize().map_err(|error| {
                    ManagerOpError::invalid(format!(
                        "cannot canonicalize evidence repository: {error}"
                    ))
                })?,
                Err(error)
                    if params.evidence.is_none()
                        && params.evidence_reused_from.is_none()
                        && match &error {
                            // A pinned commit can't be read without Git.
                            prefrontal_base::worktree::WorktreeError::GitUnavailable(_) => {
                                params.inherited_evidence_pin.is_none()
                            }
                            error => error.to_string().contains("not a git repository"),
                        } =>
                {
                    return Ok(snapshot_without_repository(params));
                }
                Err(error) => {
                    return Err(ManagerOpError::invalid(format!(
                        "cannot resolve evidence repository: {error}"
                    )))
                }
            };

        let mut public_evidence = params.evidence.clone().unwrap_or_default();
        // A refire that adds to its source's evidence list keeps what is frozen for the
        // entries it inherits; those must not depend on what the disk holds now.
        let keeps_frozen =
            params.evidence_reused_from.is_some() && !params.evidence_include_replaced;
        let mut kept_local = Vec::new();
        let mut kept_foreign = Vec::new();
        let mut foreign_requests = Vec::new();
        let mut path_refusals = Vec::new();
        public_evidence.include.retain_mut(|requested| {
            let kept = keeps_frozen
                && params
                    .evidence_include_inherited
                    .iter()
                    .any(|entry| evidence_refire::same_entry(entry, requested));
            let path = if let Some(rest) = requested.strip_prefix("~/") {
                prefrontal_base::user_home().map(|home| home.join(rest)).unwrap_or_else(|| PathBuf::from(&*requested))
            } else { PathBuf::from(&*requested) };
            let explicit_absolute = path.is_absolute();
            if kept && !explicit_absolute {
                kept_local.push(requested.clone());
                return true;
            }
            let requested_path = if explicit_absolute { path } else { repo_root.join(path) };
            let candidate = match evidence_range_path(&requested_path) {
                Ok((path, _)) => path,
                Err(_) if kept => requested_path.clone(),
                Err(error) => { path_refusals.push(error.message); return false; }
            };
            if candidate.canonicalize().unwrap_or_else(|_| candidate.clone()).starts_with(&repo_root) {
                if requested.starts_with("~/") { *requested = requested_path.to_string_lossy().into_owned(); }
                if kept { kept_local.push(requested.clone()); }
                true
            } else {
                if kept { kept_foreign.push(requested_path.to_string_lossy().into_owned()); }
                if !explicit_absolute {
                    path_refusals.push(format!("{requested}: relative evidence.include escapes the repository; name registered sibling evidence by absolute path"));
                } else {
                    foreign_requests.push(requested_path);
                }
                false
            }
        });
        let mut foreign_mentions = Vec::new();
        for token in evidence_prompt_tokens(&params.prompt) {
            if served_draft_path.is_some_and(|draft| {
                strip_citation_suffix(&token) == draft
                    || token_names_file_under(&token, &params.caller_directory, draft)
            }) {
                continue;
            }
            if let Some(path) = absolute_evidence_path(&token) {
                if !path
                    .canonicalize()
                    .unwrap_or_else(|_| path.clone())
                    .starts_with(&repo_root)
                {
                    foreign_mentions.push(path);
                }
            }
        }
        foreign_requests.sort();
        foreign_requests.dedup();
        // Only a spec campaign gives these files to workers in their checkouts.
        let mut images = served_draft_path.map(|_| ImageBudget::default());
        let inherited_foreign = if let Some(source_id) = &params.evidence_reused_from {
            let source = ports
                .store()
                .get_consult(source_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| {
                    ManagerOpError::corrupt(format!(
                        "refire evidence source {source_id} is missing"
                    ))
                })?;
            serde_json::from_str::<Vec<EvidenceIncludeRecord>>(&source.evidence_includes_json)
                .map_err(|error| {
                    ManagerOpError::corrupt(format!("refire evidence includes: {error}"))
                })?
        } else {
            Vec::new()
        };
        let foreign_to_read: Vec<PathBuf> = if keeps_frozen {
            // Frozen files of another project still need that project's approval.
            if let Err(error) = self
                .admit_kept_foreign_evidence(
                    ports,
                    &repo_root,
                    &evidence_refire::frozen_repositories(&foreign_requests, &inherited_foreign),
                )
                .await
            {
                path_refusals.push(error.message);
            }
            let added = foreign_requests
                .iter()
                .map(|path| path.to_string_lossy().into_owned())
                .filter(|path| !kept_foreign.contains(path))
                .collect::<Vec<_>>();
            evidence_refire::entries_to_read(&repo_root, &kept_foreign, &added, &inherited_foreign)
                .into_iter()
                .map(PathBuf::from)
                .collect()
        } else {
            foreign_requests.clone()
        };
        let mut foreign_includes = match self
            .prepare_foreign_athena_evidence(
                ports,
                &repo_root,
                &foreign_to_read,
                // The entries that match a frozen file are already left out here.
                if keeps_frozen {
                    &[]
                } else {
                    &inherited_foreign
                },
                images.as_mut(),
            )
            .await
        {
            Ok(includes) => includes,
            Err(error) => {
                path_refusals.push(error.message);
                Vec::new()
            }
        };
        if !path_refusals.is_empty() {
            return Err(evidence_intake_error(
                "evidence_path_refused",
                path_refusals.join("\n"),
            ));
        }
        let mut foreign_notes = Vec::new();
        foreign_mentions.sort();
        foreign_mentions.dedup();
        for path in foreign_mentions {
            if foreign_requests.iter().any(|requested| {
                evidence_range_path(requested)
                    .map(|(base, _)| base == path)
                    .unwrap_or(false)
            }) {
                continue;
            }
            let inherited_file = inherited_foreign.iter().any(|record| {
                record
                    .foreign
                    .as_ref()
                    .is_some_and(|source| Path::new(&source.original_path) == path)
            });
            let result = if !path.is_file() && !inherited_file {
                Err(ManagerOpError::invalid(if path.is_dir() {
                    "directory mention is a pointer, not an attachment"
                } else {
                    "mentioned file does not exist"
                }))
            } else {
                self.prepare_foreign_athena_evidence(
                    ports,
                    &repo_root,
                    &[path.clone()],
                    &inherited_foreign,
                    None,
                )
                .await
            };
            match result {
                Ok(mut files) => {
                    for file in &mut files {
                        file.record.prompt_named = true;
                        if let Some(source) = &file.record.foreign {
                            foreign_notes.push(mention_note(
                                path.to_string_lossy().into_owned(),
                                crate::consult::named_paths::NamedPathMode::AttachedForeign,
                                vec![format!(
                                    "prompt-mentioned; attached from {} at {}",
                                    source.repository, file.record.path
                                )],
                            ));
                        }
                    }
                    foreign_includes.extend(files);
                }
                Err(error) => foreign_notes.push(mention_note(
                    path.to_string_lossy().into_owned(),
                    crate::consult::named_paths::NamedPathMode::NotAttached,
                    vec![error.message],
                )),
            }
        }
        let requested_revision = public_evidence
            .revision
            .as_deref()
            .filter(|revision| !revision.is_empty())
            .map(str::to_string);
        let (head_sha, revision, includes, explicitly_pinned) = if let Some(source_id) =
            params.evidence_reused_from.as_deref()
        {
            let source = ports
                .store()
                .get_consult(source_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| {
                    ManagerOpError::corrupt(format!(
                        "refire evidence source {source_id} is missing"
                    ))
                })?;
            let source_head = source.evidence_head_sha.clone().ok_or_else(|| {
                ManagerOpError::corrupt(format!(
                    "refire evidence source {source_id} has no pinned SHA"
                ))
            })?;
            let records: Vec<EvidenceIncludeRecord> =
                serde_json::from_str(&source.evidence_includes_json).map_err(|error| {
                    ManagerOpError::corrupt(format!("refire evidence includes: {error}"))
                })?;
            let source_worktree = self
                .materialize_evidence_checkout(ports, &source, &source_head, &records)
                .await
                .map_err(|error| {
                    ManagerOpError::executor(format!(
                        "refire evidence checkout could not be materialized: {}",
                        error.message
                    ))
                })?;
            let mut includes = read_frozen_evidence_includes(&source_worktree, &records)?;
            // A refire whose rulings replaced the evidence list keeps only the
            // inherited files that list still names (a named directory covers
            // the files under it). Local includes are refreshed below; files
            // the prompt merely mentioned are not part of that list and stay.
            // A refire that only added entries keeps every inherited file, except one
            // frozen in part that an added entry selects more of.
            if params.evidence_include_replaced {
                let requested = params
                    .evidence
                    .as_ref()
                    .map(|evidence| evidence.include.as_slice())
                    .unwrap_or_default();
                includes.retain(|include| {
                    include.record.prompt_named
                        || requested_include_matches(&include.record, requested, &repo_root)
                });
            }
            let inherited_paths = includes
                .iter()
                .map(|include| prefrontal_process::git_relative_key(&include.record.path))
                .collect::<std::collections::HashSet<_>>();
            let additional = if keeps_frozen {
                let added = public_evidence
                    .include
                    .iter()
                    .filter(|entry| !kept_local.contains(entry))
                    .cloned()
                    .collect::<Vec<_>>();
                evidence_refire::entries_to_read(&repo_root, &kept_local, &added, &records)
            } else {
                public_evidence
                    .include
                    .iter()
                    .filter(|path| {
                        let requested = PathBuf::from(path);
                        let requested = if requested.is_absolute() {
                            requested
                        } else {
                            repo_root.join(requested)
                        };
                        let spelling = requested.to_string_lossy();
                        let base = evidence_range_suffix(&spelling)
                            .map(|(base, _)| PathBuf::from(base))
                            .unwrap_or_else(|| requested.clone());
                        // A replacing list refreshes files still on disk, but a
                        // deleted source file keeps its frozen attachment.
                        if base.exists() {
                            return true;
                        }
                        let literal = requested
                            .strip_prefix(&repo_root)
                            .unwrap_or(&requested)
                            .to_string_lossy();
                        if inherited_paths
                            .contains(prefrontal_process::git_relative_key(&literal).as_ref())
                        {
                            return false;
                        }
                        let relative = base
                            .strip_prefix(&repo_root)
                            .unwrap_or(&base)
                            .to_string_lossy();
                        !inherited_paths
                            .contains(prefrontal_process::git_relative_key(&relative).as_ref())
                    })
                    .cloned()
                    .collect::<Vec<_>>()
            };
            // Reuse carries the source's gathered evidence, so the pin must be
            // the source's commit. A spec refire whose integration ref now
            // names another commit is fired without reuse and gathers afresh
            // there; reaching this point with a different commit means the
            // ref moved between that decision and this read.
            let (head_sha, revision) = match requested_revision.as_deref() {
                Some(revision_name) => {
                    let resolved = resolve_evidence_revision(&repo_root, revision_name)?;
                    if resolved != source_head {
                        return Err(evidence_intake_error(
                                "evidence_ref_moved",
                                format!(
                                    "evidence ref {revision_name} now resolves to {resolved}, not to {source_head} where the reused evidence of {source_id} was gathered; refire again"
                                ),
                            ));
                    }
                    (resolved, requested_revision.clone())
                }
                None => {
                    let pinned = params.inherited_evidence_pin.as_ref();
                    let revision = pinned.map(|pin| pin.revision.clone());
                    (
                        source_head,
                        revision.or_else(|| source.evidence_ref.clone()),
                    )
                }
            };
            // An explicit local include list reads tracked files at the pin
            // and ignored or untracked files from disk, just like a first
            // fire. Replace inherited copies before deduplicating by path.
            let mut fresh = freeze_evidence_includes_with_images(
                &repo_root,
                &additional,
                &head_sha,
                images.as_mut(),
            )?;
            if keeps_frozen {
                evidence_refire::settle_fresh_reads(&mut includes, &mut fresh);
                evidence_refire::settle_fresh_reads(&mut includes, &mut foreign_includes);
            }
            let refreshed_paths = fresh
                .iter()
                .map(|include| include.record.path.as_str())
                .collect::<std::collections::HashSet<_>>();
            includes.retain(|include| !refreshed_paths.contains(include.record.path.as_str()));
            includes.extend(fresh);
            includes.sort_by(|left, right| left.record.path.cmp(&right.record.path));
            includes.dedup_by(|left, right| left.record.path == right.record.path);
            // The inherited and newly frozen files were measured separately;
            // the size limit applies to the set the refire actually carries.
            enforce_evidence_include_total(&includes)?;
            (head_sha, revision, includes, true)
        } else if let Some(pin) = params.inherited_evidence_pin.as_ref() {
            // A refire whose source gathered nothing is not reusing that
            // source's evidence, but it still reads at the commit the source
            // pinned rather than at wherever the ref points now.
            let head_sha = prefrontal_base::worktree::repository_ref_sha(
                    &repo_root.to_string_lossy(),
                    &pin.head_sha,
                )
                .map_err(|_| {
                    evidence_intake_error(
                        "evidence_ref_unresolved",
                        format!(
                            "inherited evidence commit {} (ref {}) no longer exists in repository {}; refire with integration_ref to pin a new commit",
                            pin.head_sha,
                            pin.revision,
                            repo_root.display()
                        ),
                    )
                })?;
            let includes = freeze_evidence_includes_with_images(
                &repo_root,
                &public_evidence.include,
                &head_sha,
                images.as_mut(),
            )?;
            (head_sha, Some(pin.revision.clone()), includes, true)
        } else {
            let revision_name = requested_revision.as_deref().unwrap_or("HEAD");
            let head_sha = match resolve_evidence_revision(&repo_root, revision_name) {
                // Before the first commit there is nothing to pin, as outside Git.
                Err(_)
                    if params.evidence.is_none()
                        && prefrontal_base::worktree::repository_has_no_commit(
                            &repo_root.to_string_lossy(),
                        ) =>
                {
                    return Ok(snapshot_without_repository(params));
                }
                resolved => resolved?,
            };
            // Freezing at the pinned commit is the same as freezing at the
            // checkout's HEAD when no ref is named.
            let includes = freeze_evidence_includes_with_images(
                &repo_root,
                &public_evidence.include,
                &head_sha,
                images.as_mut(),
            )?;
            (
                head_sha,
                requested_revision.clone(),
                includes,
                requested_revision.is_some(),
            )
        };
        let comparison_range = crate::consult::partition_scope::prompt_commit_range(
            &params.prompt,
            &repo_root,
            Some(&head_sha),
        );
        let included_paths = includes
            .iter()
            .map(|include| include.record.path.as_str())
            .collect::<std::collections::HashSet<_>>();
        let spellings = include_spellings(&repo_root, &public_evidence.include);
        let tokens = evidence_prompt_tokens(&params.prompt);
        // Local prompt mentions are read from the pinned commit. Files that fit
        // within the panel's input budget are sent whole; others are represented
        // by excerpts of named symbols or file pointers. Missing local mentions
        // stay prose for the gatherer, not submit errors. Explicit attachments
        // are admitted and frozen; foreign mentions are optional file pointers.
        let mentions = tokens
            .iter()
            .map(|token| {
                let relative = evidence_prompt_path(token, &repo_root)?;
                let served_as_draft = served_draft_path.is_some_and(|draft| {
                    evidence_prompt_path(draft, &repo_root).as_deref() == Some(relative.as_str())
                        // A campaign running in another root still keeps its draft
                        // under the caller's directory, so the prompt's `draft:`
                        // reference is resolved there, not in the pinned tree.
                        || (params.repository_root.is_some()
                            && token_names_file_under(token, &params.caller_directory, draft))
                });
                (!served_as_draft && !mention_is_included(&relative, &included_paths, &spellings))
                    .then_some(relative)
            })
            .collect::<Vec<_>>();
        let in_commit = prefrontal_base::commit_tree::find_entries(
            &repo_root,
            &head_sha,
            mentions.iter().flatten().map(String::as_str),
        );
        let mut prompt_named = Vec::<(String, prefrontal_base::commit_tree::CommitEntry)>::new();
        let mut not_in_repository = Vec::<(String, Vec<String>)>::new();
        for (index, (token, mention)) in tokens.iter().zip(mentions).enumerate() {
            if let Some(relative) = mention {
                let seen = prompt_named.iter().any(|(path, _)| path == &relative)
                    || not_in_repository.iter().any(|(path, _)| path == &relative)
                    || foreign_notes
                        .iter()
                        .any(|candidate| candidate.named.path == relative);
                if !seen {
                    let mut notes = Vec::new();
                    let entry = match in_commit.get(&relative) {
                        Some(Ok(entry)) => entry.clone(),
                        Some(Err(error)) => {
                            notes.push(format!(
                                "git could not look it up at the pinned commit: git: {error}"
                            ));
                            None
                        }
                        None => None,
                    };
                    if let Some(entry) = entry {
                        prompt_named.push((relative, entry));
                    } else {
                        if notes.is_empty() && repo_root.join(&relative).exists() {
                            notes.push(format!(
                                "it exists in the working tree but not at the pinned commit {head_sha}; pass it in evidence.include to send it to the panel"
                            ));
                        }
                        let matches = foreign_includes
                            .iter()
                            .chain(includes.iter())
                            .filter(|include| include.record.is_text())
                            .filter_map(|include| {
                                let source = include.record.foreign.as_ref()?;
                                let source_relative = Path::new(&source.original_path)
                                    .strip_prefix(&source.repository)
                                    .ok()?;
                                (source_relative == Path::new(&relative))
                                    .then_some((source, &include.record.path))
                            })
                            .collect::<Vec<_>>();
                        if matches.len() == 1 {
                            foreign_notes.push(mention_note(
                                relative,
                                crate::consult::named_paths::NamedPathMode::AttachedForeign,
                                vec![format!(
                                    "attached from {} at {}",
                                    matches[0].0.repository, matches[0].1
                                )],
                            ));
                        } else {
                            notes.extend(matches.iter().map(|source| {
                                format!(
                                    "candidate: {} (frozen at {})",
                                    source.0.original_path, source.1
                                )
                            }));
                            not_in_repository.push((relative, notes));
                        }
                    }
                }
            }
            if !explicitly_pinned
                && index > 0
                && matches!(
                    tokens[index - 1].to_ascii_lowercase().as_str(),
                    "branch" | "ref" | "tag" | "commit"
                )
            {
                if let Ok(named_sha) = prefrontal_base::worktree::repository_ref_sha(
                    &repo_root.to_string_lossy(),
                    token,
                ) {
                    if named_sha != head_sha
                        && !comparison_range
                            .as_ref()
                            .is_some_and(|(base, head)| &named_sha == base || &named_sha == head)
                    {
                        return Err(evidence_intake_error(
                            "evidence_ref_not_pinned",
                            format!(
                                "prompt names ref {token} at {named_sha}, but evidence is pinned at {head_sha}. The word {:?} before {token} marks it as a ref the review is about; pass evidence.ref = {token} to review it there, or reword the prompt if {token} is not meant as a ref",
                                tokens[index - 1]
                            ),
                        ));
                    }
                }
            }
        }

        // The pinned checkout is not materialized here: `git worktree add` can take
        // seconds on a large repository, and the caller's reply waited on it. The
        // pump materializes it in the consult's first phase and writes the frozen
        // include bytes into it from the include evidence the fire stores (see
        // materialize_evidence_checkout).
        let symbols = crate::consult::named_paths::prompt_path_symbols(&params.prompt, &|token| {
            evidence_prompt_path(token, &repo_root)
        });
        let mut named_paths =
            read_prompt_named_files(&repo_root, &head_sha, &prompt_named, &includes, &symbols);
        named_paths.extend(
            not_in_repository
                .into_iter()
                .map(|(path, notes)| NamedPathCandidate {
                    named: crate::consult::named_paths::NamedPath {
                        path,
                        bytes: 0,
                        sha256: String::new(),
                        symbols: Vec::new(),
                        mode: crate::consult::named_paths::NamedPathMode::NotInRepository,
                        notes,
                    },
                    bytes: Vec::new(),
                }),
        );
        let mut includes = includes;
        includes.extend(foreign_includes);
        includes.retain(|include| {
            if images.is_some() {
                return true;
            }
            if let Some(reason) = &include.record.skip_reason {
                let mode = if reason == "skipped (symlink)" {
                    crate::consult::named_paths::NamedPathMode::SkippedSymlink
                } else {
                    crate::consult::named_paths::NamedPathMode::SkippedBinary
                };
                foreign_notes.push(mention_note(
                    include
                        .record
                        .foreign
                        .as_ref()
                        .map(|source| source.original_path.clone())
                        .unwrap_or_else(|| include.record.path.clone()),
                    mode,
                    vec![reason.clone()],
                ));
                false
            } else {
                true
            }
        });
        named_paths.extend(foreign_notes);
        includes.sort_by(|left, right| left.record.path.cmp(&right.record.path));
        includes.dedup_by(|left, right| left.record.path == right.record.path);
        if images.is_some() {
            enforce_combined_image_budget(&mut includes);
        }
        enforce_evidence_include_total(&includes)?;
        Ok(PreparedEvidenceSnapshot {
            package_ceiling_estimates: BTreeMap::new(),
            comparison: None,
            head_sha,
            revision,
            includes,
            named_paths,
            draft_evidence_paths: None,
        })
    }

    /// The registered workspace of the checkout a consult reads, when it has one.
    async fn evidence_workspace(
        &self,
        ports: &dyn CampaignPorts,
        caller_root: &Path,
    ) -> Option<String> {
        use prefrontal_base::projects_consumer::{ProjectAdmission, ProjectResolveVia};
        let consumer = ports.projects_consumer();
        let admission = tokio::time::timeout(
            prefrontal_base::projects_consumer::PROJECTS_CONSUMER_TIMEOUT,
            consumer.resolve_admission(&caller_root.to_string_lossy(), None),
        )
        .await;
        match admission {
            Ok(ProjectAdmission::Resolved {
                workspace_root: Some(root),
                gone: Some(false),
                via,
                ..
            }) if via != ProjectResolveVia::Implicit => Some(root),
            _ => None,
        }
    }

    /// Check that a repository may supply evidence to a caller in `workspace`: it is
    /// registered there, and the operator has approved it.
    async fn admit_foreign_evidence_root(
        &self,
        ports: &dyn CampaignPorts,
        workspace: Option<&str>,
        foreign_root: &Path,
    ) -> Result<(), String> {
        use prefrontal_base::projects_consumer::{ProjectAdmission, ProjectResolveVia};
        let approval_root = super::foreign_evidence_checkout::approval_root(foreign_root)?;
        let approval_root = approval_root.to_string_lossy();
        let consumer = ports.projects_consumer();
        let foreign = tokio::time::timeout(
            prefrontal_base::projects_consumer::PROJECTS_CONSUMER_TIMEOUT,
            consumer.resolve_admission(&approval_root, None),
        )
        .await
        .map_err(|_| "project registry unavailable".to_string())?;
        let foreign_workspace = match foreign {
            ProjectAdmission::Resolved {
                workspace_root,
                gone: Some(false),
                via,
                ..
            } if via != ProjectResolveVia::Implicit => workspace_root,
            ProjectAdmission::NotAProject { .. } => {
                return Err("path is not in an Entorhinal-registered project".to_string())
            }
            _ => return Err("project identity unavailable".to_string()),
        };
        let caller_workspace = workspace.ok_or("caller has no registered workspace")?;
        if foreign_workspace.as_deref() != Some(caller_workspace) {
            return Err(
                "path belongs to another workspace (or has no registered workspace)".to_string(),
            );
        }
        // Require operator approval and verify the registered checkout's incarnation
        // against its on-disk token, using the secondary-root launch checks.
        prefrontal_base::task_lifecycle::launch_admission::admit(
            &self.ctx.projects_consumer,
            &approval_root,
            Some(&approval_root),
            true,
            false,
            None,
            true,
        )
        .await?;
        Ok(())
    }

    /// Repeat that check for the repositories of frozen files a refire keeps, without
    /// reading the files again. Each repository comes with one of its files, which a
    /// refusal names.
    async fn admit_kept_foreign_evidence(
        &self,
        ports: &dyn CampaignPorts,
        caller_root: &Path,
        repositories: &[(&str, &str)],
    ) -> Result<(), ManagerOpError> {
        if repositories.is_empty() {
            return Ok(());
        }
        let workspace = self.evidence_workspace(ports, caller_root).await;
        let mut refused = Vec::new();
        for (repository, file) in repositories {
            if let Err(reason) = self
                .admit_foreign_evidence_root(ports, workspace.as_deref(), Path::new(repository))
                .await
            {
                refused.push(format!("{file}: {reason}"));
            }
        }
        refuse_foreign_evidence(refused)
    }

    /// Read-only evidence may come from another registered project only within the
    /// caller's workspace. Its checkout must pass the identity and operator approval
    /// checks used for secondary launch roots; this operation does not launch work
    /// or attach a writable container to the foreign project.
    async fn prepare_foreign_athena_evidence(
        &self,
        ports: &dyn CampaignPorts,
        caller_root: &Path,
        requested: &[PathBuf],
        inherited: &[EvidenceIncludeRecord],
        mut images: Option<&mut ImageBudget>,
    ) -> Result<Vec<FrozenEvidenceInclude>, ManagerOpError> {
        if requested.is_empty() {
            return Ok(Vec::new());
        }
        let workspace = self.evidence_workspace(ports, caller_root).await;
        let mut refused = Vec::new();
        let mut frozen = Vec::new();
        let mut pins = std::collections::HashMap::<PathBuf, String>::new();
        let spellings = requested
            .iter()
            .map(|path| path.to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        let resolved_requests = requested
            .iter()
            .map(|path| {
                let spelling = path.to_string_lossy();
                evidence_range_suffix(&spelling)
                    .filter(|(base, _)| {
                        !Path::new(base).exists()
                            && inherited.iter().any(|record| {
                                record
                                    .foreign
                                    .as_ref()
                                    .is_some_and(|source| source.original_path == *base)
                                    && requested_include_matches(record, &spellings, caller_root)
                            })
                    })
                    .map(|(base, _)| PathBuf::from(base))
                    .unwrap_or_else(|| path.clone())
            })
            .collect::<Vec<_>>();
        for (path, ranges) in evidence_include_groups(&resolved_requests)? {
            prefrontal_base::call_keepalive::blocking::check()
                .map_err(|error| ManagerOpError::executor(error.to_string()))?;
            let path_started = std::time::Instant::now();
            let path = &path;
            let result = async {
                let saved = inherited
                    .iter()
                    .filter(|record| requested_include_matches(record, &spellings, caller_root))
                    .filter_map(|record| record.foreign.as_ref())
                    .find(|source| Path::new(&source.original_path) == path);
                let canonical = if saved.is_some() {
                    path.clone()
                } else {
                    path.canonicalize()
                        .map_err(|error| format!("path cannot be resolved: {error}. evidence.ref pins only the repository that your chat runs in. A path in another repository must exist in the checkout you name, for example in a worktree of the branch that has it."))?
                };
                let foreign_root = if let Some(source) = saved {
                    PathBuf::from(&source.repository)
                } else {
                    let directory = if canonical.is_dir() {
                        canonical.as_path()
                    } else {
                        canonical.parent().ok_or("path has no parent")?
                    };
                    super::foreign_evidence_checkout::checkout_root(directory)?
                };
                let registry_started = std::time::Instant::now();
                self.admit_foreign_evidence_root(ports, workspace.as_deref(), &foreign_root)
                    .await?;
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] foreign evidence admission elapsed_ms={} path={}",
                    registry_started.elapsed().as_millis(),
                    path.display()
                );
                if saved.is_some() {
                    return Ok(Vec::new());
                }
                let head = if let Some(pin) = pins.get(&foreign_root) {
                    pin.clone()
                } else {
                    let head = String::from_utf8(
                        foreign_evidence_git(&foreign_root, &["rev-parse", "HEAD"])
                            .map_err(|e| e.message)?,
                    )
                    .map_err(|_| "repository HEAD is not UTF-8".to_string())?
                    .trim()
                    .to_string();
                    pins.insert(foreign_root.clone(), head.clone());
                    head
                };
                let freeze_started = std::time::Instant::now();
                let result = freeze_repository_evidence_with_images(
                    &foreign_root,
                    &canonical,
                    &head,
                    &ranges,
                    canonical.is_dir(),
                    EvidenceCheckout::Foreign,
                    images.as_deref_mut(),
                )
                .and_then(|files| {
                    refuse_include_that_froze_nothing(&canonical, &files)?;
                    Ok(files)
                })
                .map_err(|e| e.message);
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] foreign evidence freeze elapsed_ms={} path={}",
                    freeze_started.elapsed().as_millis(),
                    path.display()
                );
                result
            }
            .await;
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] foreign evidence total elapsed_ms={} path={}",
                path_started.elapsed().as_millis(),
                path.display()
            );
            match result {
                Ok(files) => frozen.extend(files),
                Err(reason) => refused.push(format!("{}: {reason}", path.display())),
            }
        }
        refuse_foreign_evidence(refused)?;
        frozen.sort_by(|a, b| a.record.path.cmp(&b.record.path));
        frozen.dedup_by(|a, b| a.record.path == b.record.path);
        enforce_evidence_include_total(&frozen)?;
        Ok(frozen)
    }

    /// Admit the project root a spec draft names with `root:` and return the
    /// canonical root the campaign will run in.
    ///
    /// This is the admission `work run` applies to its `root`: the root must be a
    /// registered root of the caller's project, approved when the project is gated,
    /// and its physical identity must match the registration. The same refusal
    /// codes come back (`root_not_in_project`, `root_not_approved`,
    /// `project_identity_unavailable`, ...). Every slice launch later passes the
    /// root as its target and is admitted again, so a root removed or replaced
    /// after the fire refuses at dispatch rather than cutting from whatever now
    /// sits at that path.
    pub async fn admit_spec_campaign_root(
        &self,
        caller_directory: &str,
        root: &str,
    ) -> Result<String, ManagerOpError> {
        let admission = self
            .work
            .admit_launch_root(caller_directory, Some(root), true, None)
            .await?
            .ok_or_else(|| {
                ManagerOpError::invalid(format!("spec draft root {root} was not admitted"))
            })?;
        if let (true, Some(binding)) = (admission.gated, admission.binding.clone()) {
            let source = admission.source.clone();
            tokio::task::spawn_blocking(move || {
                prefrontal_base::task_lifecycle::launch_admission::verify_git_identity(
                    &source, &binding,
                )
            })
            .await
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .map_err(prefrontal_base::task_lifecycle::launch_admission::manager_error)?;
        }
        Ok(admission.source)
    }

    pub fn validate_athena_request_params(
        &self,
        params: &AthenaConsultParams,
        operation: &str,
    ) -> Result<(), ManagerOpError> {
        if params.prompt.trim().is_empty() {
            return Err(ManagerOpError::invalid(format!(
                "{operation} prompt must not be empty"
            )));
        }
        if params.caller_kind != "primary" {
            return Err(ManagerOpError::invalid(format!(
                "{operation} callerKind must be primary"
            )));
        }
        // A declared kind pins the pipeline the classifier would otherwise draw;
        // a misspelt one must refuse here rather than store as a string nothing
        // reads, which would be a silent fall-through to the classifier's draw.
        if let Some(kind) = params.requested_kind.as_deref() {
            if kind == "campaign" {
                return Err(ManagerOpError::invalid("Athena runs verdict consults only; experiment mode was removed. Send the request without requestedKind campaign."));
            }
            if kind != "spec" {
                return Err(ManagerOpError::invalid(format!(
                    "{operation} requestedKind must be spec, got {kind:?}"
                )));
            }
        }
        if params.available_models.is_empty() {
            return Err(ManagerOpError::invalid(format!(
                "{operation} {EMPTY_AVAILABLE_MODELS_REASON}"
            )));
        }
        if params.mode == SpecRefireMode::MintOnly
            && params.refire.is_none()
            && params.refired_from.is_none()
        {
            return Err(ManagerOpError::invalid(
                "athena.consult mint_only mode is valid only for a spec refire",
            ));
        }
        // A direct fire takes its integration ref from the draft's front matter,
        // which is the reviewed artifact. Accepting the parameter there too would
        // give one campaign two sources for the same field.
        if params.integration_ref.is_some()
            && params.refire.is_none()
            && params.refired_from.is_none()
        {
            return Err(ManagerOpError::invalid(
                "athena.consult integrationRef is valid only for a spec refire; a direct fire declares integration_ref in the draft front matter",
            ));
        }
        // A prompt file carries refire rulings read from disk at refire time. A
        // direct fire has no refire rulings; fire it from a draft instead.
        if params.prompt_file.is_some() && params.refire.is_none() && params.refired_from.is_none()
        {
            return Err(ManagerOpError::invalid(
                "athena.consult prompt_file is valid only for a spec refire; a direct fire declares its draft with the draft path",
            ));
        }
        if params.panel_spec_override.is_some() && !diagnostics_enabled() {
            return Err(ManagerOpError::invalid(format!(
                "{operation} panelSpecOverride is diagnostic-only (disabled)"
            )));
        }
        Ok(())
    }

    // Evidence readers mix registry awaits with synchronous Git and filesystem reads.
    // Poll the entire intake on a blocking thread so none of those reads stalls route
    // binds. Acquire the permit first, without occupying a blocking-pool thread while
    // queued; no store connection or jobs-map lock survives an intake await.
    pub fn start_evidence_job(
        &self,
        ports: Arc<dyn CampaignPorts>,
        params: AthenaConsultParams,
        draft: Option<crate::spec::runtime::ValidatedSpecDraft>,
        spec: bool,
        clean: bool,
    ) -> EvidenceIntakeJob {
        let slots = self.evidence_intake_slots.clone();
        let runtime = Arc::new(self.clone());
        use prefrontal_base::call_keepalive::{self, blocking};
        let controlled = spec && call_keepalive::is_tool_work();
        let sender = call_keepalive::work_sender().filter(|_| controlled);
        // The evidence job crosses executor and blocking threads before reading the store.
        let store_label = spec
            .then(prefrontal_core::write_ledger::current_store_label)
            .flatten();
        tokio::spawn(async move {
            let mut pulse = call_keepalive::Checkpoints::new(sender.as_deref());
            let permit = pulse
                .supervise(slots.acquire_owned())
                .await
                .map_err(|_| {
                    ManagerOpError::executor(
                        "The evidence intake was cancelled before it finished.",
                    )
                })?
                .map_err(|e| ManagerOpError::executor(e.to_string()))?;
            let handle = tokio::runtime::Handle::current();
            let intake = move || {
                let _permit = permit;
                let started = std::time::Instant::now();
                let work = async {
                    let checked =
                        || blocking::check().map_err(|e| ManagerOpError::executor(e.to_string()));
                    checked()?;
                    if clean {
                        let cleanliness = std::time::Instant::now();
                        let pinned_ref = params.inherited_evidence_pin.is_some()
                            || params
                                .evidence
                                .as_ref()
                                .and_then(|evidence| evidence.revision.as_deref())
                                .is_some_and(|revision| !revision.is_empty());
                        let result = runtime.require_clean_evidence_fire(
                            params.repository_directory(),
                            params
                                .evidence
                                .as_ref()
                                .map(|evidence| evidence.include.as_slice())
                                .unwrap_or_default(),
                            pinned_ref,
                        );
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] evidence cleanliness elapsed_ms={}",
                            cleanliness.elapsed().as_millis()
                        );
                        result?;
                    }
                    let preparation = std::time::Instant::now();
                    checked()?;
                    #[cfg(any(test, feature = "test-support"))]
                    if prefrontal_base::test_mode::active() {
                        if params.prompt.contains("slow-freeze-fixture") {
                            let gate = evidence_intake_test_gates()
                                .lock()
                                .expect("evidence intake test gates poisoned")
                                .remove(&params.prompt);
                            if let Some(gate) = gate {
                                let _ = gate.entered.send(());
                                gate.release
                                    .await
                                    .map_err(|error| ManagerOpError::executor(error.to_string()))?;
                            }
                        }
                    }
                    let prepared = runtime
                        .prepare_athena_evidence(
                            ports.as_ref(),
                            &params,
                            draft.as_ref().map(|draft| draft.path.as_str()),
                        )
                        .await;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] evidence preparation elapsed_ms={} root={}",
                        preparation.elapsed().as_millis(),
                        params.repository_directory()
                    );
                    let mut snapshot = prepared?;
                    if let Some(draft) = draft.as_ref() {
                        attach_draft_evidence_paths(&params, draft, &mut snapshot)?;
                    }
                    checked()?;
                    runtime
                        .prepare_comparison_at_fire(&params, &mut snapshot, spec)
                        .await?;
                    let capacity = std::time::Instant::now();
                    let result = runtime
                        .enforce_include_intake_ceiling(&params, &mut snapshot, spec)
                        .await;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] evidence capacity elapsed_ms={}",
                        capacity.elapsed().as_millis()
                    );
                    result?;
                    checked()?;
                    let placement = std::time::Instant::now();
                    runtime
                        .place_named_paths_at_fire(&params, &mut snapshot, spec)
                        .await;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] evidence placement elapsed_ms={}",
                        placement.elapsed().as_millis()
                    );
                    checked()?;
                    Ok(snapshot)
                };
                let work = async {
                    tokio::select! {
                        biased;
                        () = blocking::cancelled() => Err(ManagerOpError::executor("The evidence intake was cancelled before it finished.")),
                        result = work => result,
                    }
                };
                let result = match store_label {
                    Some(label) => {
                        handle.block_on(prefrontal_core::write_ledger::store_labelled(label, work))
                    }
                    None => handle.block_on(work),
                };
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] evidence intake elapsed_ms={} outcome={}",
                    started.elapsed().as_millis(),
                    if result.is_ok() { "ready" } else { "refused" }
                );
                // A size refusal carries its full file list; write it to the caller's
                // report directory so the reply names only the largest files.
                result.map_err(|error| publish_size_refusal_error(error, &params.caller_directory))
            };
            if controlled {
                blocking::run_until_cancel(sender, intake).await
            } else {
                tokio::task::spawn_blocking(intake).await
            }
            .map_err(|e| ManagerOpError::executor(e.to_string()))?
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn hold_slow_evidence_intake_for_test(
        prompt: &str,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release) = tokio::sync::oneshot::channel();
        let previous = evidence_intake_test_gates()
            .lock()
            .expect("evidence intake test gates poisoned")
            .insert(
                prompt.to_owned(),
                EvidenceIntakeTestGate { entered, release },
            );
        assert!(
            previous.is_none(),
            "evidence intake gate already installed for {prompt}"
        );
        (entered_rx, release_tx)
    }

    pub async fn finish_pending_evidence(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult: &ConsultRecord,
    ) -> Result<bool, ManagerOpError> {
        let mut envelope: Value = serde_json::from_str(&consult.prompt_json)
            .map_err(|e| ManagerOpError::corrupt(e.to_string()))?;
        let Some(pending) = envelope.get("pendingEvidence").cloned() else {
            return Ok(false);
        };
        let params: AthenaConsultParams =
            serde_json::from_value(pending).map_err(|e| ManagerOpError::corrupt(e.to_string()))?;
        // A live submit keeps its original job; after restart the persisted request is replayed.
        let job = self
            .evidence_intake_jobs
            .lock()
            .expect("evidence jobs poisoned")
            .remove(&consult.consult_id);
        let job = job.unwrap_or_else(|| {
            self.start_evidence_job(
                ports.clone(),
                params,
                None,
                false,
                envelope["evidenceCleanRequired"].as_bool().unwrap_or(false),
            )
        });
        let snapshot = job
            .await
            .map_err(|e| ManagerOpError::executor(e.to_string()))??;
        seed_frozen_include_evidence(ports.store().as_ref(), &consult.consult_id, &snapshot)?;
        envelope.as_object_mut().unwrap().remove("pendingEvidence");
        envelope
            .as_object_mut()
            .unwrap()
            .remove("evidenceCleanRequired");
        envelope["packageCeilingEstimates"] =
            serde_json::to_value(&snapshot.package_ceiling_estimates)
                .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        if !snapshot.named_paths.is_empty() {
            envelope["namedPaths"] = serde_json::to_value(
                snapshot
                    .named_paths
                    .iter()
                    .map(|p| &p.named)
                    .collect::<Vec<_>>(),
            )
            .map_err(|e| ManagerOpError::invalid(e.to_string()))?;
        }
        let includes = serde_json::to_string(
            &snapshot
                .includes
                .iter()
                .map(|i| &i.record)
                .collect::<Vec<_>>(),
        )
        .map_err(|e| ManagerOpError::invalid(e.to_string()))?;
        ports
            .store()
            .complete_pending_evidence(
                &consult.consult_id,
                &snapshot.head_sha,
                snapshot.revision.as_deref(),
                &includes,
                &envelope.to_string(),
                now_ms(),
            )
            .map_err(ManagerOpError::store)?;
        Ok(true)
    }

    pub async fn start_athena_request(
        &self,
        ports: Arc<dyn CampaignPorts>,
        params: AthenaConsultParams,
        operation: &str,
    ) -> Result<Value, ManagerOpError> {
        self.start_athena_request_with_post_commit(ports.clone(), params, operation, None)
            .await
    }

    pub async fn start_athena_request_with_post_commit(
        &self,
        ports: Arc<dyn CampaignPorts>,
        mut params: AthenaConsultParams,
        operation: &str,
        post_commit_draft: Option<(SpecRefireDraft, PathBuf)>,
    ) -> Result<Value, ManagerOpError> {
        ManagerOpError::require_current_computer(ports.store())?;
        self.validate_athena_request_params(&params, operation)?;
        let root = Path::new(&params.caller_directory);
        prefrontal_base::core_config::applied::refresh_process(root)
            .await
            .map_err(|refusal| ManagerOpError::invalid(refusal.message()))?;
        let view = prefrontal_base::core_config::applied::process_effective(Some(root))
            .map_err(|refusal| ManagerOpError::invalid(refusal.message()))?;
        let config = effective_athena_config(&view)?;
        let effective_config_json = Some(
            serde_json::to_string(&config)
                .map_err(|error| ManagerOpError::invalid(error.to_string()))?,
        );
        let draft_reference = draft_reference_from_prompt(
            &json!({ "prompt": params.prompt.as_str(), "draft": params.draft.as_deref() })
                .to_string(),
        );
        let caller_requested_draft = params.requested_kind.as_deref() == Some("spec");
        if draft_reference.is_some() && !caller_requested_draft {
            return Err(ManagerOpError::invalid(
                "A draft reference requires work spec; athena returns verdicts.",
            ));
        }
        // A prompt consult repeated while an identical one from the same session is
        // still live adopts that consult: a caller whose first reply never arrived
        // retries without starting a second panel. Spec fires dedupe on their
        // draft instead, and campaigns and refires are never prompt consults.
        let prompt_identity = (!caller_requested_draft
            && params.refired_from.is_none()
            && params.evidence_reused_from.is_none())
        .then(|| prompt_consult_identity(&params));
        if let Some(identity) = prompt_identity.as_ref() {
            if let Some(existing) = ports
                .store()
                .find_live_prompt_consult(
                    params.caller_session.as_deref(),
                    &params.caller_directory,
                    identity,
                )
                .map_err(ManagerOpError::store)?
            {
                return Ok(adopted_prompt_consult_reply(&existing.consult_id));
            }
        }
        let refire_known_sections = params
            .refired_from
            .as_deref()
            .map(|source_id| {
                let source = ports
                    .store()
                    .get_campaign(source_id)
                    .map_err(ManagerOpError::store)?
                    .ok_or_else(|| {
                        ManagerOpError::corrupt(format!(
                            "spec refire source campaign {source_id} disappeared"
                        ))
                    })?;
                let document = spec_refire_source_document(&source)?;
                Ok::<BTreeSet<String>, ManagerOpError>(spec_draft_known_section_names(
                    document.sections.keys().map(String::as_str),
                ))
            })
            .transpose()?;
        let mut validated_draft = if caller_requested_draft {
            if let Some((draft, path)) = post_commit_draft.as_ref() {
                let validated = if params.refired_from.is_some() {
                    validate_spec_draft_snapshot_with_section_gate_and_known_sections(
                        path.clone(),
                        draft.body.as_bytes().to_vec(),
                        None,
                        true,
                        refire_known_sections
                            .as_ref()
                            .expect("refire source sections were loaded"),
                    )
                    .map_err(ManagerOpError::draft_invalid)?
                } else {
                    validate_spec_draft_snapshot_for_fire(
                        path.clone(),
                        draft.body.as_bytes().to_vec(),
                        None,
                        true,
                    )?
                };
                Some(validated)
            } else {
                let reference = draft_reference.ok_or_else(|| {
                    ManagerOpError::draft_invalid(format_spec_draft_shape_refusal(&[
                        "prompt is missing a draft: <path> reference".to_string(),
                    ]))
                })?;
                let folders = self.spec_project_folders(&params.caller_directory).await;
                let (path, bytes) =
                    read_spec_draft_under_caller(&params.caller_directory, &folders, &reference)
                        .map_err(ManagerOpError::draft_invalid)?;
                if params.refired_from.is_some() {
                    Some(
                        validate_spec_draft_snapshot_with_section_gate_and_known_sections(
                            path,
                            bytes,
                            None,
                            true,
                            refire_known_sections
                                .as_ref()
                                .expect("refire source sections were loaded"),
                        )
                        .map_err(ManagerOpError::draft_invalid)?,
                    )
                } else {
                    Some(validate_spec_draft_snapshot_for_fire(
                        path, bytes, None, true,
                    )?)
                }
            }
        } else {
            None
        };
        // A generated refire draft rewrites its front matter. Keep the source
        // campaign's frozen exclusion policy when that generated draft has none.
        if post_commit_draft.is_some() {
            if let (Some(draft), Some(source)) = (&mut validated_draft, &params.refired_from) {
                if draft.evidence_excludes.is_empty() {
                    draft.evidence_excludes = ports
                        .store()
                        .get_consult(source)
                        .map_err(ManagerOpError::store)?
                        .as_ref()
                        .map(crate::gather_evidence::runtime::spec_evidence_exclusions)
                        .unwrap_or_default();
                }
            }
        }
        // A draft naming `root:` runs its campaign in that root of the caller's
        // project: evidence is pinned there, slices are cut, fenced and settled
        // there. The root is admitted here exactly as `work run`'s root is, so a
        // path outside the project, an unapproved root or an identity outage
        // refuses the fire before anything is recorded. Without `root:` the
        // campaign runs in the caller's directory, as every campaign did before.
        if let Some(root) = validated_draft
            .as_ref()
            .and_then(|draft| draft.root.as_deref())
        {
            params.repository_root = Some(
                self.admit_spec_campaign_root(&params.caller_directory, root)
                    .await?,
            );
        } else {
            use prefrontal_base::task_lifecycle::launch_admission::{
                manager_error, require_folder_approval,
            };
            require_folder_approval(
                &self.ctx.projects_consumer,
                params.repository_directory(),
                None,
                false,
            )
            .await
            .map_err(manager_error)?;
        }
        // A draft declaring `integration_ref: <ref>` is declaring the base every
        // slice will be cut from, so the fire is the moment to prove that ref
        // exists: the campaign row persists it, mint serializes shared paths on
        // it, and a ref that never resolved would only surface rounds later, at
        // mint, with the fold already paid for. A refire re-enters here with its
        // assembled draft, which is what re-checks a carried ref whose branch
        // may have been deleted since the predecessor fire.
        // A draft that names no branch is built on the default one, so that branch
        // takes the same checks and the same evidence pin. A validation-only draft
        // is never cut into slices and keeps reading what is checked out.
        let mut default_branch = None;
        if let Some(draft) = validated_draft
            .as_mut()
            .filter(|draft| !draft.validation_only)
        {
            require_repository_with_commit(params.repository_directory())?;
            if draft.integration_ref.is_none() {
                let resolved = DefaultBranch::resolve(params.repository_directory())?;
                draft.integration_ref = Some(resolved.branch.clone());
                default_branch = Some(resolved);
            }
        }
        let unnamed_integration_ref = default_branch
            .as_ref()
            .map(|default| default.branch.clone())
            .or_else(|| params.unnamed_integration_ref.take());
        let mut integration_notice = None;
        let mut integration_sha = None::<String>;
        if let Some(integration_ref) = validated_draft
            .as_ref()
            .and_then(|draft| draft.integration_ref.as_deref())
        {
            let prepare = if unnamed_integration_ref.as_deref() == Some(integration_ref) {
                prefrontal_base::worktree::prepare_default_campaign_branch
            } else {
                prefrontal_base::worktree::prepare_campaign_integration_branch
            };
            let (resolved, notice) = prepare(params.repository_directory(), integration_ref)
                .map_err(|error| ManagerOpError {
                    code: error.code,
                    message: error.message,
                })?;
            integration_notice = notice;
            integration_sha = Some(resolved.sha.clone());
            if let (Some(default), Some(draft)) = (&default_branch, &validated_draft) {
                let includes = params
                    .evidence
                    .as_ref()
                    .map(|evidence| evidence.include.as_slice())
                    .unwrap_or_default();
                default.refuse_paths_only_on_checkout(&resolved.sha, draft, includes)?;
                self.keep_source_evidence_on_default_branch(
                    ports.as_ref(),
                    &mut params,
                    integration_ref,
                    &resolved.sha,
                )?;
            }
            // Refresh can move the branch after refire chose evidence reuse.
            // A new evidence pin must not be paired with the source's old gather.
            if params.inherited_evidence_pin.is_none() {
                if let Some(source) = params.evidence_reused_from.as_deref() {
                    let source_head = ports
                        .store()
                        .get_consult(source)
                        .map_err(ManagerOpError::store)?
                        .and_then(|consult| consult.evidence_head_sha);
                    if source_head.as_deref() != Some(resolved.sha.as_str()) {
                        params.evidence_reused_from = None;
                    }
                }
            }
            // Slices are cut from the integration ref, so the panel must review
            // the code they will start from: evidence is pinned at the commit the
            // ref resolves to now, through the same `evidence.ref` pin a plain
            // athena consult uses. A refire that keeps its source's pinned commit
            // carries that commit instead and skips this, so a branch that moved
            // since the source fired does not move the refire's evidence.
            if params.inherited_evidence_pin.is_none() {
                let evidence = params
                    .evidence
                    .get_or_insert_with(AthenaEvidenceParams::default);
                if let Some(requested) = evidence
                    .revision
                    .as_deref()
                    .filter(|revision| !revision.is_empty() && *revision != integration_ref)
                {
                    return Err(ManagerOpError::invalid(if default_branch.is_some() {
                        format!("athena.consult evidence.ref `{requested}` conflicts with `{integration_ref}`, the default branch this campaign is reviewed and built on. Drop evidence.ref, or set `integration_ref: {requested}` in the draft to build on that branch.")
                    } else {
                        format!("athena.consult evidence.ref {requested} conflicts with the draft's integration_ref {integration_ref}; a spec campaign reads its evidence at its integration ref, so drop evidence.ref or name the same ref")
                    }));
                }
                evidence.revision = Some(integration_ref.to_string());
            }
        }
        // A `read_only` path names existing code the spec cites as context, so it
        // must exist where slices are cut from: the integration ref's commit when
        // the draft names one, the campaign root's working tree otherwise. A
        // misspelled path would otherwise set nothing aside and protect nothing.
        if let Some(draft) = validated_draft
            .as_ref()
            .filter(|draft| !draft.read_only.is_empty())
        {
            let missing = spec_read_only_paths_missing(
                Path::new(params.repository_directory()),
                integration_sha.as_deref(),
                &draft.read_only,
            );
            if !missing.is_empty() {
                let at = draft
                    .integration_ref
                    .as_deref()
                    .map(|reference| format!("integration ref {reference}"))
                    .unwrap_or_else(|| "the campaign root".to_string());
                return Err(ManagerOpError::draft_invalid(
                    format_spec_draft_shape_refusal(&[format!(
                        "front matter read_only paths do not exist at {at}: {}",
                        missing.join(", ")
                    )]),
                ));
            }
        }
        if let Some(draft) = validated_draft
            .as_ref()
            .filter(|draft| !draft.includes.is_empty())
        {
            params
                .evidence
                .get_or_insert_with(AthenaEvidenceParams::default)
                .include
                .extend(draft.includes.iter().cloned());
        }
        let spec_draft_snapshot = validated_draft.as_ref().map(|draft| SpecDraftSnapshot {
            draft_path: draft.path.clone(),
            draft_digest: draft.digest.clone(),
            draft_bytes: draft.bytes.clone(),
        });
        let consult_id = format!("ct_{}", mint_uuid_like());
        let evidence_bearing_hint = caller_requested_draft
            || params
                .panel_spec_override
                .as_ref()
                .is_some_and(|override_| {
                    override_.get("class").and_then(Value::as_str) == Some("audit")
                        || override_.get("gather").and_then(Value::as_bool) == Some(true)
                });
        // If intake finishes within two seconds, return any path or capacity
        // refusal directly to the caller. If it takes longer, persist the request
        // and reply; the driver freezes the include bytes and checks capacity
        // before sending any classification attempt.
        let mut job = self.start_evidence_job(
            ports.clone(),
            params.clone(),
            validated_draft.clone(),
            caller_requested_draft,
            evidence_bearing_hint,
        );
        let mut pending_job = None;
        let mut pending_params = None;
        let evidence_snapshot = if !caller_requested_draft {
            match tokio::time::timeout(std::time::Duration::from_secs(2), &mut job).await {
                Ok(result) => result.map_err(|e| ManagerOpError::executor(e.to_string()))??,
                Err(_) => {
                    pending_params = Some(
                        serde_json::to_value(&params)
                            .map_err(|e| ManagerOpError::invalid(e.to_string()))?,
                    );
                    pending_job = Some(job);
                    PreparedEvidenceSnapshot {
                        package_ceiling_estimates: BTreeMap::new(),
                        comparison: None,
                        head_sha: String::new(),
                        revision: None,
                        includes: Vec::new(),
                        named_paths: Vec::new(),
                        draft_evidence_paths: None,
                    }
                }
            }
        } else {
            struct AbortEvidence(tokio::task::AbortHandle);
            impl Drop for AbortEvidence {
                fn drop(&mut self) {
                    self.0.abort();
                }
            }
            let _cancel = prefrontal_base::call_keepalive::is_tool_work()
                .then(|| AbortEvidence(job.abort_handle()));
            job.await
                .map_err(|e| ManagerOpError::executor(e.to_string()))??
        };
        let draft_pin_gaps = match &validated_draft {
            Some(draft) => {
                crate::spec::slice_evidence::preflight_standalone_pins(
                    &self.ctx.projects_consumer,
                    Path::new(params.repository_directory()),
                    &draft.sections,
                    &evidence_snapshot.includes,
                )
                .await
            }
            None => String::new(),
        };
        let evidence_includes_json = serde_json::to_string(
            &evidence_snapshot
                .includes
                .iter()
                .map(|include| &include.record)
                .collect::<Vec<_>>(),
        )
        .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        // Consult rows refuse identity-less inserts (the
        // directory_to_project trigger), so the caller's project identity is
        // acquired once at this boundary and stamped onto whichever create
        // path runs below.
        let caller_stamp = ports
            .stamp_provider_identity(&params.caller_directory)
            .await?;
        let caller_identity =
            provider_snapshot_from_stamp(&params.caller_directory, caller_stamp, now_ms())?;
        let now = now_ms();
        let mut prompt_envelope = json!({
            "prompt": params.prompt,
            "panelSpecOverride": params.panel_spec_override,
                        "requestedKind": params.requested_kind,
            "refiredFrom": params.refired_from,
            "evidenceReusedFrom": params.evidence_reused_from,
            "specRefireMode": params.mode,
            "evidenceIncludeEntries": params.evidence.as_ref().map_or(0, |evidence| evidence.include.len()),
            "packageCeilingEstimates": evidence_snapshot.package_ceiling_estimates,
        });
        if let Some(ask) = params.refire_wall_ask.as_deref() {
            prompt_envelope["refireWallAsk"] = json!(ask);
            prompt_envelope["refirePanelExclusions"] = json!(params.refire_panel_exclusions);
        }
        if let Some(draft) = params.draft.as_deref() {
            prompt_envelope["draft"] = json!(draft);
        }
        if let Some(paths) = evidence_snapshot.draft_evidence_paths.as_ref() {
            prompt_envelope[crate::spec::evidence_paths::DRAFT_EVIDENCE_PATHS_KEY] = json!(paths);
        }
        // A spec refire names where its evidence list came from, so `work show`
        // can show it beside the frozen files.
        if let Some(source) = params.evidence_include_source.as_deref() {
            prompt_envelope["evidenceIncludeSource"] = json!(source);
        }
        if let Some(branch) = &unnamed_integration_ref {
            prompt_envelope[UNNAMED_INTEGRATION_REF_KEY] = json!(branch);
        }
        // Every file the prompt mentions, and whether the fire already sent it whole
        // or left it for the pump to place once the panel's ceiling is known.
        if !evidence_snapshot.named_paths.is_empty() {
            prompt_envelope["namedPaths"] = serde_json::to_value(
                evidence_snapshot
                    .named_paths
                    .iter()
                    .map(|candidate| &candidate.named)
                    .collect::<Vec<_>>(),
            )
            .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        }
        if let Some(pending) = pending_params {
            prompt_envelope["pendingEvidence"] = pending;
            prompt_envelope["evidenceCleanRequired"] = json!(evidence_bearing_hint);
        }
        let prompt_json = prompt_envelope.to_string();
        let available_models_json = serde_json::to_string(&params.available_models)
            .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        let exclude_route_keys_json = serde_json::to_string(&params.exclude_route_keys)
            .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        let subscription_keys_json = serde_json::to_string(&params.subscription_keys)
            .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        let roster_json = "[]".to_string();
        let role_pin_directory = params.caller_directory.clone();
        let consult_scope_json = json!({ "root": params.repository_directory() }).to_string();
        let role_pin_session = params.caller_session.clone();
        // Both arms still run their create + verification legs; the row itself
        // is not needed after mint now that classify preparation is pump-owned.
        struct EvidenceAdmissionGuard {
            id: Option<String>,
            jobs: Arc<Mutex<HashMap<String, EvidenceIntakeJob>>>,
        }
        impl Drop for EvidenceAdmissionGuard {
            fn drop(&mut self) {
                if let Some(id) = &self.id {
                    self.jobs.lock().expect("evidence jobs poisoned").remove(id);
                }
            }
        }
        let mut pending_guard = EvidenceAdmissionGuard {
            id: None,
            jobs: self.evidence_intake_jobs.clone(),
        };
        if let Some(job) = pending_job {
            self.evidence_intake_jobs
                .lock()
                .expect("evidence jobs poisoned")
                .insert(consult_id.clone(), job);
            pending_guard.id = Some(consult_id.clone());
        }
        let _consult = {
            let input = CreateConsultInput {
                consult_id: consult_id.clone(),
                caller_kind: params.caller_kind,
                caller_session: params.caller_session,
                caller_directory: params.caller_directory.clone(),
                prompt_json,
                panel_context: params
                    .panel_context
                    .clone()
                    .filter(|context| !context.trim().is_empty()),
                resolved_scope_json: consult_scope_json,
                roster_json,
                selection_mode: "class_policy".to_string(),
                effective_config_json,
                available_models_json,
                exclude_route_keys_json,
                subscription_keys_json,
                caller_provider_id: params.caller_provider_id,
                evidence_head_sha: evidence_snapshot.head_sha.clone(),
                evidence_ref: evidence_snapshot.revision.clone(),
                evidence_includes_json: evidence_includes_json.clone(),
                spec_draft_snapshot,
            };
            if caller_requested_draft {
                let mut reply = self.admit_spec_fire(
                    ports.clone(),
                    &input,
                    &caller_identity,
                    &Self::spec_fire_identity(&input),
                    post_commit_draft.as_ref(),
                    &evidence_snapshot,
                    &params.refire_ledger_entries,
                )?;
                let evidence_notice = (!draft_pin_gaps.is_empty()).then(|| {
                    format!(
                        "Pinned evidence that can't be frozen: {draft_pin_gaps}. Fix these \
                         citations before mint; mint stops on any that are still unresolved."
                    )
                });
                let mut branch_notice = default_branch.as_ref().and_then(DefaultBranch::notice);
                // What this fire resolved isn't true of a running campaign that has no
                // branch recorded.
                if reply["adopted"] == true
                    && reply["consultId"]
                        .as_str()
                        .and_then(|id| ports.store().get_consult(id).ok().flatten())
                        .is_some_and(|consult| consult.evidence_ref.is_none())
                {
                    branch_notice = None;
                    integration_notice = None;
                }
                // A mint-only refire runs no review that could show pictures.
                let picture_notice = (params.mode != SpecRefireMode::MintOnly)
                    .then(|| left_out_pictures_notice(&evidence_snapshot.includes))
                    .flatten();
                for notice in [
                    branch_notice,
                    integration_notice,
                    evidence_notice,
                    picture_notice,
                ]
                .into_iter()
                .flatten()
                {
                    let previous = reply["notice"].as_str().unwrap_or_default();
                    reply["notice"] = json!(if previous.is_empty() {
                        notice
                    } else {
                        format!("{previous}\n{notice}")
                    });
                }
                return Ok(reply);
            }
            let evidence = frozen_include_evidence_drafts(&evidence_snapshot)?;
            let admission = consult_admission(&evidence_snapshot, &evidence);
            match prompt_identity.as_ref() {
                Some(identity) => {
                    let (consult, adopted) = ports
                        .store()
                        .create_prompt_consult(&input, &caller_identity, identity, &admission, now)
                        .map_err(ManagerOpError::delegated_launch_store)?;
                    if adopted {
                        return Ok(adopted_prompt_consult_reply(&consult.consult_id));
                    }
                    consult
                }
                None => ports
                    .store()
                    .create_consult_fire(&input, &caller_identity, None, &admission, now)
                    .map_err(ManagerOpError::delegated_launch_store)?,
            }
        };
        if caller_requested_draft {
            // The consult row is already committed. A refused pin mint must not leave it
            // for the pump to drive with a partial pin set (a gather pinned, no member
            // pin): that consult gathers, then dies on "no pinned spec.member material"
            // under the caller's name, and the caller who saw the refusal never fired it.
            let minted = ports
                .require_live_tool_catalog("broca")
                .and_then(|tool_catalog| {
                    crate::campaign::role_pin_map::mint_spec_campaign_role_pins(
                        &*ports.store(),
                        &consult_id,
                        std::path::Path::new(&role_pin_directory),
                        role_pin_session.as_deref(),
                        &tool_catalog,
                    )
                    .map_err(|error| ManagerOpError {
                        code: error.code,
                        message: error.message,
                    })
                });
            if let Err(error) = minted {
                self.terminalize_refused_fire(
                    ports.as_ref(),
                    &consult_id,
                    "role_pin_mint_refused",
                    &error,
                )?;
                return Err(error);
            }
        }
        if _consult.evidence_head_sha.is_none() && !evidence_snapshot.head_sha.is_empty() {
            if let Err(error) = ports
                .store()
                .pin_evidence_head_sha(&consult_id, &evidence_snapshot.head_sha, now_ms())
                .map_err(ManagerOpError::store)
            {
                self.terminalize_refused_fire(
                    ports.as_ref(),
                    &consult_id,
                    "evidence_head_pin_refused",
                    &error,
                )?;
                return Err(error);
            }
        }
        if let Some((draft, path)) = post_commit_draft {
            if let Err(error) = draft.write_at(&path) {
                self.terminalize_refused_fire(
                    ports.as_ref(),
                    &consult_id,
                    "draft_publication_refused",
                    &error,
                )?;
                return Err(error);
            }
        }
        // The caller's reply carries no work beyond the mint: classify
        // preparation (which calls route.select) belongs to the pump, which
        // prepares any consult with zero attempts on its next wake. Awaiting it
        // here made the caller's reply depend on the routing module's latency
        // and could return an error AFTER the consult row committed: the caller would
        // see a failed call, retry, and mint a second consult while the first one ran
        // on as an orphan. Real later failures reach the caller through the terminal
        // consult notify wake.
        ports.rearm_recovery(if caller_requested_draft {
            RecoveryRearmSite::SpecCreate
        } else {
            RecoveryRearmSite::ConsultCreate
        });
        pending_guard.id = None;
        self.kick_consult(ports.as_ref(), consult_id.clone());
        Ok(json!({ "consultId": consult_id, "state": "running" }))
    }

    /// A refire of a campaign from before every campaign recorded its branch keeps
    /// the source's evidence when that commit is on the default branch: it is the
    /// code the source was reviewed on, as for a refire that carries its branch.
    /// Evidence from another branch is gathered again at the default one.
    fn keep_source_evidence_on_default_branch(
        &self,
        ports: &dyn CampaignPorts,
        params: &mut AthenaConsultParams,
        branch: &str,
        tip: &str,
    ) -> Result<(), ManagerOpError> {
        let Some(source) = params.evidence_reused_from.as_deref() else {
            return Ok(());
        };
        let head_sha = ports
            .store()
            .get_consult(source)
            .map_err(ManagerOpError::store)?
            .and_then(|consult| consult.evidence_head_sha)
            .filter(|head| {
                prefrontal_base::worktree::ref_contains_commit(
                    params.repository_directory(),
                    head,
                    tip,
                )
            });
        if let Some(head_sha) = head_sha.filter(|_| params.inherited_evidence_pin.is_none()) {
            params.inherited_evidence_pin = Some(crate::consult::runtime::InheritedEvidencePin {
                revision: branch.to_owned(),
                head_sha,
            });
        }
        Ok(())
    }

    pub fn spec_fire_identity(input: &CreateConsultInput) -> Value {
        let parsed =
            |text: &str| serde_json::from_str::<Value>(text).unwrap_or_else(|_| json!(text));
        let prompt = parsed(&input.prompt_json);
        json!({
            "draft_digest":input.spec_draft_snapshot.as_ref().map(|draft| &draft.draft_digest),
            "roster":parsed(&input.roster_json),
            "selection_mode":input.selection_mode,
            "effective_config_hash":input.effective_config_json.as_deref().map(|text| sha256_bytes(parsed(text).to_string().as_bytes())),
            "panel_context":input.panel_context,
            "exclusions":parsed(&input.exclude_route_keys_json),
            "available_models":parsed(&input.available_models_json),
            "subscriptions":parsed(&input.subscription_keys_json),
            "evidence_ref":input.evidence_ref,
            "evidence_includes":parsed(&input.evidence_includes_json),
            "prose":prompt["prompt"],
            "panel_override":prompt["panelSpecOverride"],
            "refire_mode":prompt["specRefireMode"],
            "refired_from":prompt["refiredFrom"],
            "evidence_reused_from":prompt["evidenceReusedFrom"],
        })
    }

    pub fn admit_spec_fire(
        &self,
        ports: Arc<dyn CampaignPorts>,
        input: &CreateConsultInput,
        caller_identity: &prefrontal_core_store::ProjectIdentitySnapshot,
        identity: &Value,
        publication: Option<&(SpecRefireDraft, PathBuf)>,
        evidence_snapshot: &PreparedEvidenceSnapshot,
        refire_decisions: &[InsertSpecDecisionInput],
    ) -> Result<Value, ManagerOpError> {
        let map_error = |error: prefrontal_core::consult::ConsultStoreError| {
            let message = error.to_string();
            if message.contains("spec_fire_conflict:") {
                ManagerOpError {
                    code: "spec_fire_conflict",
                    message,
                }
            } else {
                ManagerOpError::delegated_launch_store(error)
            }
        };
        let find = |identity: &Value| {
            ports
                .store()
                .find_consult_fire(input, identity)
                .map_err(map_error)
        };
        // A campaign fired before unnamed branches were recorded has none in its
        // identity. Repeating that fire still means the same campaign.
        let existing = find(identity).or_else(|conflict| {
            if unnamed_integration_ref(&input.prompt_json).is_none() {
                return Err(conflict);
            }
            let mut unrecorded = identity.clone();
            unrecorded["evidence_ref"] = Value::Null;
            find(&unrecorded).map_err(|_| conflict)
        })?;
        if let Some(existing) = existing {
            // A campaign fired by an older version may still lack its include bytes.
            seed_frozen_include_evidence(
                ports.store().as_ref(),
                &existing.consult_id,
                evidence_snapshot,
            )?;
            if self.finish_spec_fire(ports.clone(), &existing.consult_id)? {
                return Ok(spec_fire_reply(&existing, true));
            }
        }
        let catalog = ports.require_live_tool_catalog("broca")?;
        let pins = crate::campaign::role_pin_map::capture_spec_campaign_role_pins(
            ports.store(),
            &input.consult_id,
            Path::new(&input.caller_directory),
            input.caller_session.as_deref(),
            &catalog,
            &input.available_models_json,
        )
        .map_err(|error| ManagerOpError {
            code: error.code,
            message: error.message,
        })?;
        let completion = json!({
            "pins": pins,
            "evidence_head": input.evidence_head_sha,
            "publication": publication.map(|(draft, path)| json!({"path":path, "directory":draft.directory, "body":draft.body})),
        });
        let evidence = frozen_include_evidence_drafts(evidence_snapshot)?;
        let admission = ConsultAdmission {
            refire_decisions,
            ..consult_admission(evidence_snapshot, &evidence)
        };
        loop {
            let row = ports
                .store()
                .create_consult_fire(
                    input,
                    caller_identity,
                    Some((identity, &completion)),
                    &admission,
                    now_ms(),
                )
                .map_err(map_error)?;
            let adopted = row.consult_id != input.consult_id;
            if self.finish_spec_fire(ports.clone(), &row.consult_id)? {
                let mut reply = spec_fire_reply(&row, adopted);
                if adopted {
                    return Ok(reply);
                }
                self.record_campaign_fired(ports.as_ref(), &row);
                self.supersede_parked_campaigns_on_fresh_draft_fire(
                    ports.as_ref(),
                    input,
                    &mut reply,
                );
                return Ok(reply);
            }
            if !adopted {
                let failed = ports
                    .store()
                    .get_consult(&row.consult_id)
                    .map_err(ManagerOpError::store)?;
                return Err(ManagerOpError {
                    code: "fire_incomplete",
                    message: failed
                        .and_then(|row| row.terminal_reason)
                        .unwrap_or_else(|| format!("fire {} could not complete", row.consult_id)),
                });
            }
        }
    }

    fn record_campaign_fired(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::types::ConsultRecord,
    ) {
        use prefrontal_base::activity_ledger::Activity;
        let snapshot = ports
            .store()
            .get_spec_draft_snapshot(&consult.consult_id)
            .ok()
            .flatten();
        let prompt = serde_json::from_str::<Value>(&consult.prompt_json)
            .ok()
            .and_then(|prompt| prompt["prompt"].as_str().map(str::to_owned));
        let draft_title = snapshot.as_ref().and_then(|snapshot| {
            let text = std::str::from_utf8(&snapshot.draft_bytes).ok()?;
            let mut in_front_matter = false;
            for line in text.lines() {
                if line.trim() == "---" {
                    if in_front_matter {
                        break;
                    }
                    in_front_matter = true;
                    continue;
                }
                if in_front_matter {
                    if let Some(title) = line.trim().strip_prefix("title:") {
                        let title = title.trim().trim_matches(['\"', '\'']).trim();
                        if !title.is_empty() {
                            return Some(title.to_owned());
                        }
                    }
                } else if let Some(title) = line.strip_prefix("# ") {
                    let title = title.trim();
                    if !title.is_empty() {
                        return Some(title.to_owned());
                    }
                }
            }
            None
        });
        let title = draft_title
            .or_else(|| {
                prompt
                    .as_ref()
                    .filter(|prompt| !prompt.starts_with("draft: "))
                    .cloned()
            })
            .unwrap_or_else(|| consult.consult_id.clone());
        let draft = snapshot
            .as_ref()
            .and_then(|snapshot| std::path::Path::new(&snapshot.draft_path).file_name())
            .map(|name| name.to_string_lossy().into_owned())
            .or_else(|| {
                prompt
                    .as_deref()
                    .and_then(|prompt| prompt.strip_prefix("draft: "))
                    .and_then(|path| std::path::Path::new(path).file_name())
                    .map(|name| name.to_string_lossy().into_owned())
            });
        self.ctx.activity.record_for_session(
            Activity::campaign_fired(&consult.consult_id, &title, draft.as_deref()),
            Arc::clone(ports.store()),
            consult.caller_session.as_deref(),
        );
    }

    // A fresh root fired from a draft that an earlier campaign is parked on replaces
    // that campaign: left alone, the parked one sits at its park forever, holding its
    // pre-seated panel and presenting as live work. It is closed as superseded by the
    // new root, and the fire reply says so. A refire already supersedes its own
    // source, so only fresh roots take this path.
    pub fn supersede_parked_campaigns_on_fresh_draft_fire(
        &self,
        ports: &dyn CampaignPorts,
        input: &CreateConsultInput,
        reply: &mut Value,
    ) {
        let refired = serde_json::from_str::<Value>(&input.prompt_json)
            .ok()
            .is_some_and(|prompt| !prompt["refiredFrom"].is_null());
        let Some(draft) = input.spec_draft_snapshot.as_ref().filter(|_| !refired) else {
            return;
        };
        let parked = match ports
            .store()
            .parked_spec_campaigns_for_draft(&draft.draft_path, &input.consult_id)
        {
            Ok(parked) => parked,
            Err(error) => {
                eprintln!(
                    "[alfonso-core] WARN: parked-campaign lookup for draft {} failed: {error}",
                    draft.draft_path
                );
                return;
            }
        };
        let mut superseded = Vec::new();
        for source_id in parked {
            let now = now_ms();
            let correction = match ports.store().get_consult(&source_id) {
                Ok(Some(source)) => spec_supersession_correction_intent(
                    ports.store(),
                    &source,
                    &input.consult_id,
                    now,
                )
                .ok(),
                _ => None,
            };
            match ports.store().supersede_parked_spec_campaign(&source_id, &input.consult_id, correction.as_ref(), now) {
            Ok(true) => superseded.push(source_id),
            Ok(false) => {}
            Err(error) => eprintln!("[alfonso-core] WARN: could not supersede parked campaign {source_id} on fresh fire {}: {error}", input.consult_id),
        }
        }
        if !superseded.is_empty() {
            reply["supersededParked"] = json!(superseded);
            reply["notice"] = json!(format!(
            "Closed parked campaign(s) {} on the same draft as superseded by {}. To continue a parked fold instead, refire it rather than firing the draft again.",
            superseded.join(", "),
            input.consult_id
        ));
        }
    }

    // A failed adoption is compensated before another admission. Successful recovery
    // uses only retained inputs, even if the caller's persona files changed meanwhile.
    pub fn finish_spec_fire(
        &self,
        ports: Arc<dyn CampaignPorts>,
        id: &str,
    ) -> Result<bool, ManagerOpError> {
        if !self.recover_spec_fire_creation(ports.as_ref(), id)? {
            return Ok(false);
        }
        ports.rearm_recovery(RecoveryRearmSite::SpecCreate);
        self.kick_consult(ports.as_ref(), id.to_string());
        Ok(true)
    }

    // Admission and recovery share retained-input completion without scheduling another drive.
    pub fn recover_spec_fire_creation(
        &self,
        ports: &dyn CampaignPorts,
        id: &str,
    ) -> Result<bool, ManagerOpError> {
        ports
            .store()
            .quarantine_incomplete_spec_fire(id)
            .map_err(ManagerOpError::store)?;
        if !ports
            .store()
            .consult_fire_ready(id)
            .map_err(ManagerOpError::store)?
        {
            let result = self.complete_spec_fire_inputs(ports, id);
            if let Err(error) = result {
                if ports
                    .store()
                    .refuse_incomplete_consult_fire(
                        id,
                        &format!("fire_incomplete: {}", error.message),
                        now_ms(),
                    )
                    .map_err(ManagerOpError::store)?
                {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    pub fn complete_spec_fire_inputs(
        &self,
        ports: &dyn CampaignPorts,
        id: &str,
    ) -> Result<(), ManagerOpError> {
        let text = ports
            .store()
            .consult_fire_completion(id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| {
                ManagerOpError::corrupt("committed fire has no retained completion inputs")
            })?;
        let completion: Value = serde_json::from_str(&text).map_err(ManagerOpError::store)?;
        if completion["legacy_incomplete"] == true {
            return Err(ManagerOpError::corrupt("legacy row predates pin capture"));
        }
        let pins: Vec<prefrontal_base::persona::ops::CapturedCampaignRoleMaterial> =
            serde_json::from_value(completion["pins"].clone()).map_err(ManagerOpError::store)?;
        if pins.len() != 3
            || pins.iter().any(|pin| pin.campaign_id != id)
            || ["spec.gather", "spec.member", "spec.aggregator"]
                .iter()
                .any(|role| !pins.iter().any(|pin| pin.role_id == *role))
        {
            return Err(ManagerOpError::corrupt(
                "retained fire pins do not belong to this consult",
            ));
        }
        crate::campaign::role_pin_map::publish_spec_campaign_role_pins(ports.store(), &pins)
            .map_err(|error| ManagerOpError {
                code: error.code,
                message: error.message,
            })?;
        if !completion["publication"].is_null() {
            let publication = &completion["publication"];
            let path = publication["path"]
                .as_str()
                .ok_or_else(|| ManagerOpError::corrupt("fire publication path missing"))?;
            let body = publication["body"]
                .as_str()
                .ok_or_else(|| ManagerOpError::corrupt("fire publication body missing"))?;
            let directory = publication["directory"]
                .as_str()
                .ok_or_else(|| ManagerOpError::corrupt("fire publication directory missing"))?;
            SpecRefireDraft {
                directory: PathBuf::from(directory),
                stem: String::new(),
                lineage_depth: 0,
                body: body.to_string(),
            }
            .write_at(Path::new(path))?;
        }
        let head = completion["evidence_head"]
            .as_str()
            .ok_or_else(|| ManagerOpError::corrupt("fire evidence head missing"))?;
        ports
            .store()
            .complete_consult_fire(id, head, now_ms())
            .map_err(ManagerOpError::store)
    }

    // A refused fire owes no caller wake. Reload after a lost CAS because recovery may
    // have promoted a fresh verdict row to spec while a post-commit step was running.
    pub fn terminalize_refused_fire(
        &self,
        ports: &dyn CampaignPorts,
        consult_id: &str,
        step: &str,
        error: &ManagerOpError,
    ) -> Result<(), ManagerOpError> {
        let reason = format!("{step}: {}", error.message);
        loop {
            let row = ports
                .store()
                .get_consult(consult_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| ManagerOpError::corrupt("refused fire consult disappeared"))?;
            if matches!(
                row.phase,
                LifecyclePhase::Done | LifecyclePhase::Failed | LifecyclePhase::Superseded
            ) {
                return Ok(());
            }
            let applied = match row.kind {
                ConsultKind::Spec => {
                    let phase = CampaignPhase::parse(row.phase.token()).ok_or_else(|| {
                        ManagerOpError::corrupt("refused spec phase is unparseable")
                    })?;
                    ports
                        .store()
                        .cancel_spec(consult_id, phase, row.phase_epoch, &reason, now_ms())
                        .map_err(ManagerOpError::store)?
                        == MutationOutcome::Applied
                }
                ConsultKind::Verdict => {
                    let phase = ConsultPhase::parse(row.phase.token()).ok_or_else(|| {
                        ManagerOpError::corrupt("refused consult phase is unparseable")
                    })?;
                    matches!(
                        ports
                            .store()
                            .terminalize_consult_silent(
                                consult_id,
                                phase,
                                row.phase_epoch,
                                ConsultPhase::Failed,
                                &reason,
                                now_ms()
                            )
                            .map_err(ManagerOpError::store)?,
                        ConsultCasOutcome::Applied { .. }
                    )
                }
            };
            if applied {
                return Ok(());
            }
        }
    }

    pub async fn create_rerouted_sidekick_successor(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        predecessor: &LlmAttemptRecord,
    ) -> Result<Option<LlmAttemptRecord>, ManagerOpError> {
        use crate::consult::runtime::spend_recovery;
        if crate::consult::runtime::consult_send_is_final_unknown(predecessor)
            || spend_recovery::spending_declined(predecessor)
        {
            return Ok(None);
        }
        let available_models = serde_json::from_str(&snapshot.consult.available_models_json)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let mut excluded: BTreeSet<String> =
            serde_json::from_str::<Vec<String>>(&snapshot.consult.exclude_route_keys_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?
                .into_iter()
                .collect();
        let frozen_payload = ports
            .store()
            .get_llm_attempt_payload(&predecessor.attempt_id)
            .map_err(|error| ManagerOpError::store(error))?
            .ok_or_else(|| {
                ManagerOpError::corrupt(format!(
                    "frozen payload is missing for attempt {}",
                    predecessor.attempt_id
                ))
            })?;
        for attempt in snapshot.attempts.iter().filter(|attempt| {
            attempt.phase == predecessor.phase
                && attempt.round == predecessor.round
                && attempt.subject_key == predecessor.subject_key
        }) {
            let route_key = frozen_attempt_route_key(attempt).or_else(|| {
                (attempt.attempt_id == predecessor.attempt_id)
                    .then(|| frozen_attempt_route_key_from_payload(&frozen_payload))
                    .flatten()
            });
            if let Some(route_key) = route_key {
                excluded.insert(route_key);
            }
        }
        let consumer = match (snapshot.consult.kind, predecessor.phase) {
            (ConsultKind::Verdict | ConsultKind::Spec, ConsultPhase::Gather) => {
                prefrontal_core::module_name!(".athena.gather")
            }
            _ => prefrontal_core::module_name!(".lab"),
        };
        let completion = match predecessor.phase {
            ConsultPhase::Classify => Some(CompletionKind::FinalText),
            ConsultPhase::Gather | ConsultPhase::Merge => Some(CompletionKind::SubmitTool),
            _ => None,
        };
        let cost = spend_recovery::cost(&snapshot.consult, ports.recovery_clock().now_ms());
        let selection = self
            .ctx
            .route_cooldown_recorder
            .select_route(RouteSelectInput {
                cost,
                project_root: Some(snapshot.consult.caller_directory.clone()),
                tier_consumer: None,
                service_tier: None,
                target_agent: "explore".to_string(),
                consumer: Some(consumer.to_string()),
                executor: Some(WorkerSubstrate::Broca),
                workload: Some("sidekick.gather".to_string()),
                completion,
                pin: None,
                pin_origin: None,
                pin_fallback: None,
                requirements: json!({ "iq": 30, "eq": 0 }),
                available_models,
                substrate: Some(WorkerSubstrate::Broca),
                exclude_route_keys: excluded.into_iter().collect(),
                required_capabilities: None,
                subscription_keys: serde_json::from_str(&snapshot.consult.subscription_keys_json)
                    .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,

                prefer_prompt_cache: false,
                task_id: Some(snapshot.consult.consult_id.clone()),
                task_ref: None,
                parent_session_id: snapshot.consult.caller_session.clone(),
                send_id: None,
                concurrency_slots: None,
            })
            .await;
        let (mut selected, decision_id, decision_surface) = match selection {
            Ok(selection) => (
                selection.selected,
                selection.decision_id,
                selection.decision_surface,
            ),
            Err(error) if route_selection_exhausted(&error) => return Ok(None),
            Err(error) => return Err(ManagerOpError::executor(error)),
        };
        if cost.is_some() {
            if !self.runner_honors_cost(&selected.prompt_params).await {
                self.ctx
                    .route_cooldown_recorder
                    .cancel_route_decision(&decision_id)
                    .await
                    .map_err(ManagerOpError::executor)?;
                return Ok(None);
            }
            selected.prompt_params[spend_recovery::RESTRICTED_SEAT] = json!(true);
        } else if matches!(
            predecessor.phase,
            ConsultPhase::Gather | ConsultPhase::Merge
        ) && self
            .consult_spend_option(
                selected.prompt_params["pin_outcome"].is_string(),
                &selected.prompt_params,
            )
            .await
            .is_some()
        {
            selected.prompt_params[spend_recovery::REFUSE_SPEND] = json!(true);
        }
        self.create_consult_successor_with_payload(
            ports,
            &snapshot.consult,
            predecessor,
            &frozen_payload,
            Some(SelectedSuccessorRoute {
                route_key: &selected.route_key,
                prompt_params: &selected.prompt_params,
                capacity_key: (!selected.capacity_key.is_empty())
                    .then_some(selected.capacity_key.as_str()),
                decision_id: &decision_id,
                decision_surface,
            }),
        )
    }

    pub fn spawn_campaign_maintenance(
        &self,
        ports: Arc<dyn CampaignPorts>,
    ) -> tokio::task::JoinHandle<()> {
        self.spawn_campaign_maintenance_with_clock(ports.clone(), now_ms)
    }

    pub fn spawn_campaign_maintenance_with_clock<C>(
        &self,
        ports: Arc<dyn CampaignPorts>,
        clock: C,
    ) -> tokio::task::JoinHandle<()>
    where
        C: Fn() -> i64 + Send + Sync + 'static,
    {
        use prefrontal_core_store::background_pass::PassOwner;
        let rt = Arc::new(self.clone());
        let clock = Arc::new(clock);
        tokio::spawn(async move {
            let store = Arc::clone(ports.store());
            let pass_clock = Arc::clone(&clock);
            prefrontal_base::background_owner::serve_with_clock(
                store,
                PassOwner::CampaignMaintenance,
                move || {
                    let rt = Arc::clone(&rt);
                    let ports = ports.clone();
                    let now = pass_clock();
                    async move {
                        ports
                            .run_cadence_pass(
                                "campaign_maintenance",
                                Box::pin(rt.run_campaign_side_maintenance_at(ports.as_ref(), now)),
                            )
                            .await
                            .ok_or_else(|| "campaign maintenance panicked".to_owned())?
                    }
                },
                move || clock(),
            )
            .await;
        })
    }

    pub async fn run_campaign_side_maintenance_at(
        &self,
        ports: &dyn CampaignPorts,
        now: i64,
    ) -> Result<Option<i64>, String> {
        use prefrontal_core_store::background_pass::{with_own_pass_writes, PassOwner};
        if let Some(deadline) = ports.store().automatic_work_wait_until(now) {
            return Ok(Some(deadline));
        }
        if ports
            .store()
            .active_computer_replacement()
            .map_err(|e| e.to_string())?
            .is_some()
        {
            return Ok(Some(now.saturating_add(5_000)));
        }
        crate::campaign_waits::send_stall_notices_when_due(ports.store(), now);
        let owner = campaign_lease_owner();
        // This pass reads the leases it writes. Its own renewals are no new
        // input for it: the deadline it returns already covers them.
        let failed = with_own_pass_writes(PassOwner::CampaignMaintenance, || {
            let ids = ports
                .store()
                .campaign_maintenance_due_ids(&owner, now, CAMPAIGN_LEASE_MS / 2)
                .map_err(|error| error.to_string())?;
            let mut failed = false;
            let mut renewed = false;
            let mut seen = std::collections::HashSet::new();
            for id in ids {
                seen.insert(id.clone());
                match self.maintain_campaign_lease(ports, &id, now, CAMPAIGN_LEASE_MS / 2)? {
                    LeaseMaintenance::Renewed => renewed = true,
                    LeaseMaintenance::Unchanged => {}
                    LeaseMaintenance::Failed => failed = true,
                }
            }
            if renewed {
                // Renew every other lease this process holds in the same pass, so
                // the leases stay aligned and one renewal pass serves them all,
                // rather than one pass per lease at its own time.
                let held = ports
                    .store()
                    .campaign_maintenance_due_ids(&owner, now, CAMPAIGN_LEASE_MS)
                    .map_err(|error| error.to_string())?;
                for id in held.into_iter().filter(|id| !seen.contains(id)) {
                    if self.maintain_campaign_lease(ports, &id, now, CAMPAIGN_LEASE_MS)?
                        == LeaseMaintenance::Failed
                    {
                        failed = true;
                    }
                }
            }
            Ok::<bool, String>(failed)
        })?;
        if failed {
            return Err("campaign maintenance could not settle all due work".into());
        }
        let next = ports
            .store()
            .campaign_maintenance_next_action_at(&owner, now, CAMPAIGN_LEASE_MS / 2)
            .map_err(|error| error.to_string())?;
        Ok(Some(
            next.into_iter()
                .chain([
                    crate::campaign_waits::next_stall_sweep_at(now),
                    now.saturating_add(SLOW_SWEEP_MS as i64),
                ])
                .min()
                .unwrap()
                .max(now),
        ))
    }

    /// One campaign's lease step in the maintenance pass: renew this process's
    /// lease when it expires within `renew_within`, or take over an expired or
    /// dead owner's lease. Fire readiness is checked first, as before.
    fn maintain_campaign_lease(
        &self,
        ports: &dyn CampaignPorts,
        id: &str,
        now: i64,
        renew_within: i64,
    ) -> Result<LeaseMaintenance, String> {
        if !ports
            .store()
            .consult_fire_ready(id)
            .map_err(|error| error.to_string())?
        {
            return Ok(LeaseMaintenance::Unchanged);
        }
        let renew = || {
            let lease = ports
                .store()
                .campaign_lease_state(id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| ManagerOpError::corrupt("campaign follower is missing"))?;
            Self::ensure_campaign_lease_within(ports, id, &lease, now, renew_within)
        };
        match renew() {
            Ok(Some(MutationOutcome::Applied)) => Ok(LeaseMaintenance::Renewed),
            Ok(_) => Ok(LeaseMaintenance::Unchanged),
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: campaign lease recovery failed for {id}: {}",
                    error.message
                );
                Ok(
                    if error
                        .message
                        .contains(crate::campaign::CAMPAIGN_LEASE_HELD_MESSAGE)
                    {
                        LeaseMaintenance::Unchanged
                    } else {
                        LeaseMaintenance::Failed
                    },
                )
            }
        }
    }

    pub fn ensure_campaign_lease(
        &self,
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        now: i64,
    ) -> Result<CampaignRecord, ManagerOpError> {
        let campaign = ports
            .store()
            .get_campaign(campaign_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("campaign follower is missing"))?;
        let lease = prefrontal_core_store::CampaignLeaseState {
            owner_id: campaign.lease_owner_id.clone(),
            generation: campaign.lease_generation,
            expires_at: campaign.lease_expires_at,
        };
        if Self::ensure_campaign_lease_within(
            ports,
            campaign_id,
            &lease,
            now,
            CAMPAIGN_LEASE_MS / 2,
        )?
        .is_none()
        {
            return Ok(campaign);
        }
        ports
            .store()
            .get_campaign(campaign_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::corrupt("campaign disappeared after lease renewal"))
    }

    /// Apply the lease guards to either a full campaign read or a lease-only read.
    /// `None` means the current owner's lease is not yet due for renewal.
    fn ensure_campaign_lease_within(
        ports: &dyn CampaignPorts,
        campaign_id: &str,
        lease: &prefrontal_core_store::CampaignLeaseState,
        now: i64,
        renew_within: i64,
    ) -> Result<Option<MutationOutcome>, ManagerOpError> {
        let owner = campaign_lease_owner();
        let outcome = if lease.owner_id.as_deref() == Some(owner.as_str())
            && lease.expires_at.is_some_and(|expiry| expiry > now)
        {
            // Repeated table-change notifications can check the same campaign.
            // A current owner's lease needs a write only when renewal is due.
            if lease
                .expires_at
                .is_some_and(|expiry| expiry > now.saturating_add(renew_within))
            {
                return Ok(None);
            }
            ports.store().renew_campaign_lease(
                campaign_id,
                lease.generation,
                &owner,
                now + CAMPAIGN_LEASE_MS,
                now,
            )?
        } else if lease.expires_at.is_none_or(|expiry| expiry <= now)
            || lease
                .owner_id
                .as_deref()
                .is_some_and(prefrontal_core::campaign::lease::core_lease_owner_is_dead)
        {
            let generation = ports
                .store()
                .recover_campaign_lease(
                    campaign_id,
                    lease.generation,
                    &owner,
                    now + CAMPAIGN_LEASE_MS,
                    now,
                )?
                .ok_or_else(|| ManagerOpError::store("campaign lease recovery lost"))?;
            if generation != lease.generation + 1 {
                return Err(ManagerOpError::corrupt(
                    "campaign lease recovery returned an invalid generation",
                ));
            }
            MutationOutcome::Applied
        } else {
            return Err(ManagerOpError::store(
                crate::campaign::CAMPAIGN_LEASE_HELD_MESSAGE,
            ));
        };
        if !matches!(
            outcome,
            MutationOutcome::Applied | MutationOutcome::ExistingIdentical
        ) {
            return Err(ManagerOpError::store("campaign lease renewal lost"));
        }
        Ok(Some(outcome))
    }
}

/// What the maintenance pass did with one campaign's lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaseMaintenance {
    Renewed,
    Unchanged,
    Failed,
}

use crate::campaign::SLOW_SWEEP_MS;
use crate::consult::evidence_images::{
    enforce_combined_image_budget, left_out_pictures_notice, ImageBudget,
};
use crate::consult::evidence_refire;
use crate::consult::runtime::absolute_evidence_path;
use crate::consult::runtime::adopted_prompt_consult_reply;
use crate::consult::runtime::effective_athena_config;
use crate::consult::runtime::enforce_evidence_include_total;
use crate::consult::runtime::evidence_include_groups;
use crate::consult::runtime::evidence_intake_error;
use crate::consult::runtime::evidence_prompt_path;
use crate::consult::runtime::evidence_prompt_tokens;
use crate::consult::runtime::evidence_range_path;
use crate::consult::runtime::evidence_range_suffix;
use crate::consult::runtime::foreign_evidence_git;
use crate::consult::runtime::frozen_include_evidence_drafts;
use crate::consult::runtime::include_spellings;
use crate::consult::runtime::mention_is_included;
use crate::consult::runtime::mention_note;
use crate::consult::runtime::prompt_consult_identity;
use crate::consult::runtime::publish_size_refusal_error;
use crate::consult::runtime::read_frozen_evidence_includes;
use crate::consult::runtime::read_prompt_named_files;
use crate::consult::runtime::refuse_include_that_froze_nothing;
use crate::consult::runtime::requested_include_matches;
use crate::consult::runtime::seed_frozen_include_evidence;
use crate::consult::runtime::strip_citation_suffix;
use crate::consult::runtime::AthenaConsultParams;
use crate::consult::runtime::AthenaEvidenceParams;
use crate::consult::runtime::SelectedSuccessorRoute;
use crate::consult::runtime::{
    freeze_evidence_includes_with_images, freeze_repository_evidence_with_images, EvidenceCheckout,
};
use crate::spec::runtime::draft_reference_from_prompt;
use crate::spec::runtime::frozen_attempt_route_key;
use crate::spec::runtime::frozen_attempt_route_key_from_payload;
use crate::spec::runtime::read_spec_draft_under_caller;
use crate::spec::runtime::route_selection_exhausted;
use crate::spec::runtime::spec_draft_known_section_names;
use crate::spec::runtime::spec_read_only_paths_missing;
use crate::spec::runtime::spec_refire_source_document;
use crate::spec::runtime::spec_supersession_correction_intent;
use crate::spec::runtime::validate_spec_draft_snapshot_for_fire;
use crate::spec::runtime::validate_spec_draft_snapshot_with_section_gate_and_known_sections;
use crate::spec::runtime::SpecRefireDraft;
use crate::spec::runtime::SpecRefireMode;
use crate::spec::runtime::EMPTY_AVAILABLE_MODELS_REASON;
use prefrontal_base::clock::now_ms;
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::projects_consumer::ProjectStampOutcome;
use prefrontal_base::routing_cooldown::CompletionKind;
use prefrontal_base::routing_cooldown::RouteSelectInput;
use prefrontal_base::schedule_driver_contract::RecoveryRearmSite;
use prefrontal_core::campaign::format_spec_draft_shape_refusal;
use prefrontal_core::campaign::types::CampaignPhase;
use prefrontal_core::campaign::types::CampaignRecord;
use prefrontal_core::campaign::types::MutationOutcome;
use prefrontal_core::campaign::SpecSlicePlanExecution;
use prefrontal_core::consult::types::ConsultCasOutcome;
use prefrontal_core::consult::types::ConsultKind;
use prefrontal_core::consult::types::ConsultPhase;
use prefrontal_core::consult::types::ConsultRecord;
use prefrontal_core::consult::types::ConsultSnapshot;
use prefrontal_core::consult::types::CreateConsultInput;
use prefrontal_core::consult::types::EvidenceDraft;
use prefrontal_core::consult::types::LlmAttemptRecord;
use prefrontal_core::consult::types::SpecDraftSnapshot;
use prefrontal_core::consult::LifecyclePhase;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::ConsultAdmission;
use prefrontal_core_store::InsertSpecDecisionInput;
use prefrontal_core_store::ProjectIdentitySnapshot;
#[cfg(any(test, feature = "test-support"))]
use prefrontal_process::Command;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use serde_json::Value;
use sha2::Sha256;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use prefrontal_core::campaign::store::CampaignStore;
use prefrontal_core::consult::store::ConsultStore;
use sha2::Digest;

use crate::consult::service_items::{
    EvidenceIncludeRecord, EvidenceIntakeJob, FrozenEvidenceInclude, NamedPathCandidate,
    PreparedEvidenceSnapshot,
};
use crate::spec::runtime::default_spec_iq_floor;
use prefrontal_base::llm_runner_consumer::service_items::mint_uuid_like;
