//! Reports that a stopped program left out of place.
//!
//! A consult's ending and its caller's notice are one store transaction. The
//! report file follows right after it, so a program that stops in between leaves
//! a notice that points to nothing. The first recovery pass after a start puts
//! such a report in place.
//!
//! A report that somebody deleted comes back at the next start as well: the file
//! is theirs to delete, but for seven days a deleted file can't be told from one
//! that was never put in place.

use super::*;
use prefrontal_core_store::AnnouncedConsultReport;

/// How far back endings are checked. Older consults lose their model calls to
/// retention, and a report can't be rebuilt without them.
const REPORT_RECOVERY_WINDOW_MS: i64 = 7 * 24 * 60 * 60 * 1000;

impl CampaignService {
    /// Put the missing reports of recently ended consults in place, once per
    /// start. A pass whose list can't be read is tried again by the next one.
    pub(super) fn recover_missing_consult_reports(&self, ports: &dyn CampaignPorts, now: i64) {
        if self.consult.reports_recovered() {
            return;
        }
        let since = now.saturating_sub(REPORT_RECOVERY_WINDOW_MS);
        let ended = match ports.store().ended_consult_reports_since(since) {
            Ok(ended) => ended,
            Err(error) => {
                tracing::warn!(%error, "the reports of ended consults could not be checked; the next recovery pass tries again");
                return;
            }
        };
        self.consult.note_reports_recovered();
        for report in &ended.announced {
            self.recover_announced_report(ports, report);
        }
        for consult_id in &ended.failed_specs {
            self.recover_spec_failure_report(ports, consult_id);
        }
    }

    fn recover_announced_report(&self, ports: &dyn CampaignPorts, report: &AnnouncedConsultReport) {
        let path = prefrontal_core::stored_path::resolve_stored_path(&report.path);
        // A report that is there belongs to the ending that won. The folder existed
        // when the consult ended; if it is gone, its project was removed.
        if path.is_file() || !path.parent().is_some_and(Path::is_dir) {
            return;
        }
        let consult_id = &report.consult_id;
        let staged = report
            .staged
            .as_deref()
            .and_then(|folder| StagedConsultOutput::left_behind(&path, consult_id, folder));
        let written = match staged {
            Some(staged) => staged.publish(),
            None => self.rebuild_consult_report(ports, consult_id, &path),
        };
        log_consult_output_error(consult_id, written);
    }

    /// Write the report of an ended consult again from its stored verdict.
    fn rebuild_consult_report(
        &self,
        ports: &dyn CampaignPorts,
        consult_id: &str,
        path: &Path,
    ) -> Result<PathBuf, String> {
        let snapshot = ports
            .store()
            .get_consult_snapshot(consult_id)
            .map_err(|error| error.to_string())?
            .ok_or("the consult is no longer stored")?;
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
                &snapshot,
                phase,
                reason,
                None,
                prefrontal_base::routing_cooldown::terminal_select_request_refusal(reason)
                    .is_some(),
                &refire_recovery,
            )
            .map_err(|error| error.message)?;
        let directory = path.parent().ok_or("the report has no folder")?;
        write_consult_output_in(directory, &snapshot.consult, &result, phase, reason)
    }

    fn recover_spec_failure_report(&self, ports: &dyn CampaignPorts, consult_id: &str) {
        let snapshot = match ports.store().get_consult(consult_id) {
            Ok(Some(consult))
                if published_consult_output_path(&consult.caller_directory, consult_id)
                    .is_file() =>
            {
                return;
            }
            Ok(_) => ports.store().get_consult_snapshot(consult_id),
            Err(error) => Err(error),
        };
        let written = match snapshot {
            Ok(Some(snapshot)) => self.restore_spec_failure_report(ports, &snapshot),
            Ok(None) => return,
            Err(error) => Err(error.to_string()),
        };
        log_consult_output_error(consult_id, written);
    }
}
