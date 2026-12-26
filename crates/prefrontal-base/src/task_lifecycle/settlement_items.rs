use crate::op_error::ManagerOpError;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::work_graph::types::WorkSettlementContext;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::{AlfonsoCoreStore, CampaignRestampRefusal, CorrectionError};
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;

/// RUN-SCOPED finalization effect ids. The run discriminator is `started_at` (falling back to
/// `time_created` for a task that never started): stable WITHIN a run: a recovery re-terminalize
/// re-reads the same row and rebuilds the SAME id, preserving at-most-once, and DISTINCT across
/// runs: `claim_follow_up` resets `started_at`, so run 2's terminal mints fresh ids. Fresh ids are
/// load-bearing at BOTH dedup layers: the module intent log re-arms only retired rows, and the
/// PLUGIN's durable effect dedup replay-serves a previously-executed effect_id without re-running
/// host I/O: with a run-stable id, a follow-up run's completion wake was silently swallowed there.
pub fn run_scoped_finalization_ids(task: &ManagerTaskRecord) -> (String, String) {
    let task_id = &task.background_task_id;
    let run = task.started_at.unwrap_or(task.time_created);
    (
        format!("abort-{task_id}-r{run}"),
        format!("notify-{task_id}-r{run}"),
    )
}

/// Facts an owner-attested settle records about an execution that finished
/// without delivering a declaration to core.
pub struct UndeclaredExecutionAttestation {
    /// Why the execution's run is known to be over, in words for the reply.
    pub run_ended: String,
    /// Contract-stall asks that were open; the settlement withdraws them.
    pub stall_asks: Vec<String>,
}

/// The settlement store reports a refusal as a tagged message (`tag: detail`).
/// Known tags become the error code so callers can tell a refusal that names
/// the execution's state from a storage failure; anything else stays a store error.
pub fn settlement_store_refusal(
    error: prefrontal_core::work_graph::store::WorkGraphStoreError,
) -> ManagerOpError {
    const TAGS: [&str; 3] = [
        "settle_execution_not_finished",
        "settle_execution_changed",
        "owner_attestation_incomplete",
    ];
    TAGS.iter()
        .find_map(|tag| {
            error
                .0
                .strip_prefix(tag)
                .and_then(|rest| rest.strip_prefix(": "))
                .map(|message| ManagerOpError {
                    code: tag,
                    message: message.to_string(),
                })
        })
        .unwrap_or_else(|| ManagerOpError::store(error))
}

/// Repository identity is established only when both roots can be resolved.
pub fn require_settlement_repository(
    recorded: &str,
    execution: &str,
) -> Result<(), ManagerOpError> {
    let resolve = |role: &str, path: &str| {
        std::fs::canonicalize(path).map_err(|error| ManagerOpError {
        code: "settlement_repository_unavailable",
        message: format!("cannot resolve {role} repository {path}: {error}; restore the repository before settling"),
    })
    };
    let recorded_path = resolve("recorded", recorded)?;
    let execution_path = resolve("execution", execution)?;
    if recorded_path != execution_path {
        return Err(ManagerOpError {
            code: "settlement_repository_mismatch",
            message: format!(
                "recorded repository {recorded} differs from execution repository {execution}"
            ),
        });
    }
    Ok(())
}

pub fn settlement_effect_evidence(recovery: &Value, reason: &str) -> Value {
    let mut evidence = recovery.clone();
    evidence["failure"] = json!(reason);
    let repo = recovery["repo"].as_str().unwrap_or_default();
    for (field, reference) in [
        (
            "observedIntegrationHead",
            recovery["integrationRef"].as_str(),
        ),
        ("observedAcceptedRef", recovery["acceptedRef"].as_str()),
    ] {
        if let Some(reference) = reference {
            evidence[field] = match crate::worktree::repository_ref_sha(repo, reference) {
                Ok(sha) => json!({"ref": reference, "sha": sha}),
                Err(error) => json!({"ref": reference, "unavailable": error.to_string()}),
            };
        }
    }
    evidence
}

/// A failed restamp, and whether the reply should tell the caller to review the
/// work item before retrying.
#[derive(Debug)]
pub struct RestampError {
    pub error: ManagerOpError,
    pub advise_review: bool,
}

impl RestampError {
    /// The message already says what to do next, so general advice would only
    /// distract from it.
    pub(super) fn with_remedy(error: ManagerOpError) -> Self {
        Self {
            error,
            advise_review: false,
        }
    }
}

impl From<ManagerOpError> for RestampError {
    fn from(error: ManagerOpError) -> Self {
        Self {
            error,
            advise_review: true,
        }
    }
}

/// The reply code and text for a campaign restamp that recorded nothing.
pub(super) fn campaign_restamp_error(
    error: CorrectionError<CampaignRestampRefusal>,
) -> RestampError {
    let refusal = match error {
        CorrectionError::Refused(refusal) => refusal,
        // Reviewing the item can't repair a store fault, and text added around
        // the message would hide that the store was only busy.
        fault @ CorrectionError::Fault(_) => {
            return RestampError {
                error: ManagerOpError::store(fault),
                advise_review: false,
            }
        }
    };
    let error = ManagerOpError {
        code: "restamp_refused",
        message: refusal.to_string(),
    };
    match refusal {
        CampaignRestampRefusal::UnreadableDeliveries { .. } => RestampError::with_remedy(error),
        _ => error.into(),
    }
}

/// Undo the documents a failed settlement published, the last batch first, and add to its
/// error where rollback had to leave a version under another name.
pub fn with_document_rollback(
    mut error: ManagerOpError,
    copied: [Option<crate::internal_docs::CopiedDocs>; 2],
) -> ManagerOpError {
    for kept in copied
        .into_iter()
        .flatten()
        .flat_map(|docs| docs.roll_back())
    {
        let length = error.message.trim_end_matches('.').len();
        error.message.truncate(length);
        error.message.push_str("; ");
        error.message.push_str(&kept);
    }
    error
}

pub(super) fn restamp_integration_head<'a>(
    store: &AlfonsoCoreStore,
    context: &'a WorkSettlementContext,
    expected: Option<String>,
) -> Result<(Option<&'a str>, String), RestampError> {
    let repo = &context.repo_path;
    if let Some(reference) = context.integration_ref.as_deref() {
        let branch = reference.strip_prefix("refs/heads/").unwrap_or(reference);
        match crate::worktree::campaign_branch_tip(repo, branch) {
            Ok(head) => return Ok((Some(reference), expected.unwrap_or(head))),
            Err(error) => {
                let campaign = context.campaign_id.as_deref().ok_or_else(|| {
                    ManagerOpError::invalid(format!(
                        "campaign integration ref {reference} does not resolve: {}",
                        error.message
                    ))
                })?;
                let open = store
                    .open_campaign_restamp_slice_ids(campaign)
                    .map_err(ManagerOpError::store)?;
                if !open.is_empty() {
                    let ids = open.join(", ");
                    return Err(RestampError::with_remedy(ManagerOpError::invalid(format!(
                        "The campaign's integration branch {reference} no longer exists in {repo}, and these items are still open: {ids}. Set an existing branch with work(action=\"integrate\", id=\"{campaign}\", integration_ref=\"…\"), then restamp."
                    ))));
                }
            }
        }
    }
    let head = match expected {
        Some(head) => head,
        None => crate::worktree::current_repo_head(repo).map_err(|refusal| ManagerOpError {
            code: refusal.code,
            message: refusal.message,
        })?,
    };
    Ok((None, head))
}

/// The Git facts a settlement resolves before verifying its effect.
pub struct SettlementGitPlan {
    pub campaign_branch_ref: Option<String>,
    pub expected_integration_head: String,
    pub integration_head_at: std::time::Instant,
    pub provenance_ref: String,
    pub requested_merged_ref: String,
    pub merged_ref: String,
    pub merged_ref_read: Option<String>,
    pub landing_found: bool,
    pub landing_gap: Option<String>,
    pub landing_note: Option<String>,
    pub declared_delivery_paths: Option<Vec<String>>,
    /// `left_out` and `merged_with_changes` of the comparison the caller accepted by id.
    pub accepted_lists: Option<(Vec<String>, Vec<String>)>,
}

/// The owned inputs of a settlement's Git verification, so the prepare pass
/// and the apply pass can each run on the blocking pool.
#[derive(Clone)]
pub struct SettlementGitInput {
    pub repo_path: String,
    pub merged_ref: String,
    pub expected_integration_head: String,
    pub git_effect_policy: crate::worktree::GitEffectPolicy,
    pub left_out: Vec<String>,
    pub merged_with_changes: Vec<String>,
    pub superseded_branch: Option<String>,
    pub idempotency_key: String,
    pub integration_ref: Option<String>,
    pub delivery_tip: String,
    pub delivery_base: String,
}

impl SettlementGitInput {
    pub fn input(&self) -> crate::worktree::VerifyAndApplyGitEffectInput<'_> {
        crate::worktree::VerifyAndApplyGitEffectInput {
            repo_path: &self.repo_path,
            merged_ref: &self.merged_ref,
            expected_integration_head: &self.expected_integration_head,
            git_effect_policy: self.git_effect_policy,
            left_out: &self.left_out,
            merged_with_changes: &self.merged_with_changes,
            superseded_branch: self.superseded_branch.as_deref(),
            idempotency_key: &self.idempotency_key,
            integration_ref: self.integration_ref.as_deref(),
            delivery_tip: Some(&self.delivery_tip),
            delivery_base: Some(&self.delivery_base),
        }
    }
}

#[derive(Clone, Copy)]
pub enum SettlementPhase {
    Preparing,
    Claimed,
}

/// Run a settlement's synchronous Git and file work on the blocking pool, so it
/// never holds an async worker, while its store writer waits still count
/// toward the settlement's timing. A panic resumes in the caller.
pub async fn settlement_off_runtime<T: Send + 'static>(
    writer_wait: prefrontal_core_store::access_timing::WriterWaitTiming,
    phase: SettlementPhase,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ManagerOpError> {
    let job = move || writer_wait.scope_sync(work);
    let sender = crate::call_keepalive::work_sender();
    use crate::call_keepalive::blocking;
    let result = if !crate::call_keepalive::is_tool_work() {
        tokio::task::spawn_blocking(job).await
    } else if matches!(phase, SettlementPhase::Claimed) {
        blocking::run_committed(sender, job).await
    } else {
        blocking::run_until_cancel(sender, job).await
    };
    match result {
        Ok(value) => Ok(value),
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(ManagerOpError::store(format!("settle stopped during its git steps. Check the item with work(action=\"show\") before settling again: {error}"))),
    }
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn preclaim_git_stays_live_past_ninety_seconds_of_paused_time() {
    use crate::call_keepalive::{testing::Recording, with_work_sender};
    use std::time::{Duration, Instant as Wall};

    let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    assert!(prefrontal_process::Command::new("git")
        .current_dir(scratch.path())
        .args(["init", "-q"])
        .status()
        .unwrap()
        .success());
    let ready = scratch.path().join("ready");
    let release = scratch.path().join("release");
    let wire = std::sync::Arc::new(Recording::default());
    let sender = wire.clone();
    let directory = scratch.path().to_path_buf();
    let task = tokio::spawn(async move {
        with_work_sender(Some(sender), settlement_off_runtime(Default::default(), SettlementPhase::Preparing, move || {
            let mut command = crate::worktree::core_git_command(&directory);
            command.env("HOLD_DIR", &directory).args([
                "-c", "alias.hold=!touch \"$HOLD_DIR/ready\"; while test ! -f \"$HOLD_DIR/release\"; do sleep 0.01; done; printf finished", "hold",
            ]);
            crate::worktree::run_core_git_command(command)
        })).await.unwrap().unwrap()
    });
    let guard = Wall::now() + Duration::from_secs(5);
    while !ready.exists() {
        assert!(
            !task.is_finished() && Wall::now() < guard,
            "Git did not start"
        );
        tokio::task::yield_now().await;
    }
    for expected in 1..=3 {
        tokio::time::advance(Duration::from_secs(30)).await;
        while wire.0.lock().unwrap().len() < expected {
            assert!(
                !task.is_finished() && Wall::now() < guard,
                "Git did not report its checkpoint"
            );
            tokio::task::yield_now().await;
        }
    }
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(!task.is_finished());
    std::fs::write(release, b"").unwrap();
    let result = task.await.unwrap();
    assert!(result.status.success());
    assert_eq!(result.stdout, b"finished");
    tokio::time::advance(Duration::from_secs(90)).await;
    let frames = wire.0.lock().unwrap();
    assert_eq!(frames.len(), 3);
    for pair in frames.windows(2) {
        assert!(pair[1].0 - pair[0].0 <= Duration::from_secs(30));
    }
}

/// Which thread ran each settlement stage, per execution, so tests can check
/// that the Git stages left the async worker.
#[cfg(any(test, feature = "test-support"))]
pub mod settlement_threads {
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::thread::ThreadId;

    static STAGES: Mutex<Option<HashMap<String, Vec<(&'static str, ThreadId)>>>> = Mutex::new(None);

    pub fn record(task_id: &str, stage: &'static str) {
        STAGES
            .lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .entry(task_id.to_owned())
            .or_default()
            .push((stage, std::thread::current().id()));
    }

    pub fn stages(task_id: &str) -> Vec<(&'static str, ThreadId)> {
        STAGES
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|stages| stages.get(task_id).cloned())
            .unwrap_or_default()
    }
}

/// Whether a settlement claim belongs to this running core: the same process
/// and the same store open, whose random incarnation id the claim records next
/// to the PID. Claims are made and applied only inside the core that holds the
/// store, so a claim from any other owner can never finish. That includes an
/// earlier core that crashed and was restarted under the same PID, which is
/// common in containers, and a claim recorded before incarnations were.
pub fn settlement_claim_owner_is_live(store: &AlfonsoCoreStore, recovery: &Value) -> bool {
    recovery["ownerPid"].as_i64() == Some(i64::from(std::process::id()))
        && recovery["ownerIncarnation"].as_str() == Some(store.change_feed().incarnation())
}

pub struct WorkSettlementClaimGuard {
    pub store: Arc<AlfonsoCoreStore>,
    pub token: String,
    pub recovery: Value,
    pub armed: bool,
}

impl Drop for WorkSettlementClaimGuard {
    fn drop(&mut self) {
        if self.armed {
            let evidence = settlement_effect_evidence(
                &self.recovery,
                "settlement interrupted before completion",
            );
            if let Err(error) = self
                .store
                .fail_work_settlement(&self.token, &evidence.to_string())
            {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: settlement claim {} retained for recovery: {error}", self.token);
            }
        }
    }
}
