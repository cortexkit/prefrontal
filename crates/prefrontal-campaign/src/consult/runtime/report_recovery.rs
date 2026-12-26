//! Reports that are announced but not in place.
//!
//! A consult's ending and its caller's notice are one store transaction. The
//! report file follows right after it, so a program that stops in between, or a
//! full disk, leaves a notice that points to nothing. After a start, recovery
//! checks recent reports one page per pass and retries missing reports until
//! they are in place or their consult is too old.
//!
//! A report that somebody deleted comes back at the next start as well: the file
//! is theirs to delete, but for seven days a deleted file can't be told from one
//! that was never put in place. An empty file counts as missing, too. Any other
//! file stays as it is, however short: a report gets its name only once it is
//! finished, so somebody shortened it.

use super::report_folder::ReportApprovals;
use super::*;
use crate::consult::state::{DueReports, ReportPageRun};
use prefrontal_core_store::{AnnouncedConsultReport, FailedSpecReport};

/// How far back endings are checked. Older consults lose their model calls to
/// retention, and a report can't be rebuilt without them.
const REPORT_RECOVERY_WINDOW_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const REPORTS_PER_PASS: usize = 20;

impl CampaignService {
    /// A slow folder approval must not hold up the recovery of live consults.
    pub(super) fn start_report_recovery(&self, ports: Arc<dyn CampaignPorts>, now: i64) {
        let Some((run, due)) = self.consult.begin_report_page(now) else {
            return;
        };
        let service = self.clone();
        tokio::spawn(async move {
            service
                .recover_report_page(ports.as_ref(), now, run, due)
                .await;
        });
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn run_consult_report_recovery(&self, ports: &dyn CampaignPorts) {
        let now = ports.recovery_clock().now_ms();
        if let Some((run, due)) = self.consult.begin_report_page(now) {
            self.recover_report_page(ports, now, run, due).await;
        }
    }

    async fn recover_report_page(
        &self,
        ports: &dyn CampaignPorts,
        now: i64,
        mut run: ReportPageRun,
        due: DueReports,
    ) {
        let since = now.saturating_sub(REPORT_RECOVERY_WINDOW_MS);
        let ended = match ports.store().ended_consult_report_page(
            since,
            &due.cursor,
            due.owed_json(),
            REPORTS_PER_PASS,
        ) {
            Ok(ended) => ended,
            Err(error) => {
                tracing::warn!(%error, "the reports of ended consults could not be checked; the next recovery pass tries again");
                self.consult
                    .defer_recovery("consult-report-read".into(), now.saturating_add(30_000));
                return;
            }
        };
        let mut missing = HashSet::new();
        let mut approvals = ReportApprovals::new();
        for report in &ended.announced {
            let id = &report.consult_id;
            if !self
                .recover_announced_report(ports, report, &mut approvals)
                .await
            {
                missing.insert(id.clone());
            }
        }
        for report in &ended.failed_specs {
            let id = &report.campaign_id;
            if !self
                .recover_spec_failure_report(ports, report, &mut approvals)
                .await
            {
                missing.insert(id.clone());
            }
        }
        self.consult.finish_report_page(
            &mut run,
            ended.next,
            missing,
            ports.recovery_clock().now_ms(),
        );
    }

    /// Returns false if the report still has to be put in place.
    async fn recover_announced_report(
        &self,
        ports: &dyn CampaignPorts,
        report: &AnnouncedConsultReport,
        approvals: &mut ReportApprovals,
    ) -> bool {
        let path = prefrontal_core::stored_path::resolve_stored_path(&report.path);
        // A report that is there belongs to the ending that won. The folder existed
        // when the consult ended; if it is gone, its project was removed.
        if report_is_there(&path) || !path.parent().is_some_and(Path::is_dir) {
            return true;
        }
        let consult_id = &report.consult_id;
        let snapshot = match ports.store().get_consult_snapshot(consult_id) {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => return true,
            Err(error) => {
                log_consult_output_error(consult_id, Err(error.to_string()));
                return false;
            }
        };
        // Another checkout may stand at the announced address by now. The report
        // then goes to private storage, where readers of the consult look as well.
        let folder = self
            .announced_report_folder(ports, &snapshot.consult, &path, Some(approvals))
            .await;
        let target = folder.path.join(format!("consult-{consult_id}.md"));
        if report_is_there(&target) {
            return folder.answered;
        }
        let staged = report
            .staged
            .as_deref()
            .and_then(|folder| StagedConsultOutput::left_behind(&target, consult_id, folder))
            .filter(|staged| staged_is_whole(&staged.staged_path(), report.bytes));
        let written = match staged {
            Some(staged) => staged.publish(),
            None => self.rebuild_consult_report(ports, &snapshot, &folder.path),
        };
        let in_place = written.is_ok();
        log_consult_output_error(consult_id, written);
        // Without an answer about the folder this copy is for the meantime.
        in_place && folder.answered
    }

    /// Write the report of an ended consult again from its stored verdict.
    fn rebuild_consult_report(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        output_directory: &Path,
    ) -> Result<PathBuf, String> {
        let phase = ConsultPhase::parse(snapshot.consult.phase.token())
            .filter(|phase| phase.is_terminal())
            .ok_or("the consult has not ended")?;
        let reason = snapshot.consult.terminal_reason.as_deref().unwrap_or("");
        let refire_recovery = if phase == ConsultPhase::Failed {
            self.spec_refire_failure_recovery(ports, &snapshot.consult)
                .map_err(|error| error.message)?
        } else {
            String::new()
        };
        let result = self
            .terminal_consult_result(
                ports,
                snapshot,
                phase,
                reason,
                None,
                prefrontal_base::routing_cooldown::terminal_select_request_refusal(reason)
                    .is_some(),
                &refire_recovery,
            )
            .map_err(|error| error.message)?;
        stage_consult_output(output_directory, &snapshot.consult, &result, phase, reason)?.publish()
    }

    /// Returns false if the report still has to be put in place.
    async fn recover_spec_failure_report(
        &self,
        ports: &dyn CampaignPorts,
        report: &FailedSpecReport,
        approvals: &mut ReportApprovals,
    ) -> bool {
        let campaign_id = &report.campaign_id;
        let path = report
            .path
            .as_deref()
            .map(prefrontal_core::stored_path::resolve_stored_path);
        if path.as_deref().is_some_and(report_is_there) {
            return true;
        }
        let snapshot = match ports.store().get_consult_snapshot(campaign_id) {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => return true,
            Err(error) => {
                log_consult_output_error(campaign_id, Err(error.to_string()));
                return false;
            }
        };
        let consult = &snapshot.consult;
        let path = match path {
            Some(path) => path,
            None => {
                let path = published_consult_output_path(&consult.caller_directory, campaign_id);
                if report_is_there(&path) {
                    return true;
                }
                path
            }
        };
        let folder = self
            .announced_report_folder(ports, consult, &path, Some(approvals))
            .await;
        let target = folder.path.join(format!("consult-{campaign_id}.md"));
        if report_is_there(&target) {
            return folder.answered;
        }
        let written = self.restore_spec_failure_report(ports, &snapshot, &folder.path);
        let in_place = written.is_ok();
        log_consult_output_error(campaign_id, written);
        in_place && folder.answered
    }
}

/// Whether somebody can read a report at `path`, as it was written or edited since.
fn report_is_there(path: &Path) -> bool {
    staged_is_whole(path, None)
}

/// Whether the staged report at `path` is there and no shorter than it was announced.
/// Nobody edits a staged report, so a shorter one is an interrupted write.
fn staged_is_whole(path: &Path, announced_bytes: Option<u64>) -> bool {
    std::fs::metadata(path)
        .is_ok_and(|file| file.is_file() && file.len() >= announced_bytes.unwrap_or(1))
}
