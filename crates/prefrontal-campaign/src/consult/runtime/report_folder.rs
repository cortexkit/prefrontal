//! Where a consult's report may be written.
//!
//! A consult can run for hours, and the folder it started in can be moved
//! meanwhile. Another checkout may then stand at the same address, and a report
//! written there would hand one project's review to another. So the projects
//! registry is asked again right before a report is written into a repository.

use super::*;
use prefrontal_base::git_policy::execution_root::foreign_root_refusal;
use prefrontal_base::task_lifecycle::launch_admission::require_folder_approval;

pub(super) type ReportApprovals = std::collections::HashMap<PathBuf, Result<String, String>>;

/// The folder that takes a consult's report.
pub(crate) struct ReportFolder {
    pub(crate) path: PathBuf,
    /// False if the registry gave no answer. The report then goes to private
    /// storage, although its repository may be fine.
    pub(crate) answered: bool,
}

impl CampaignService {
    /// The consult's repository if it still belongs to the consult's project,
    /// checked as for a launch there, and private storage otherwise.
    pub(crate) async fn report_folder(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
    ) -> ReportFolder {
        Box::pin(self.checked_report_folder(ports, consult, None)).await
    }

    async fn checked_report_folder(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        approvals: Option<&mut ReportApprovals>,
    ) -> ReportFolder {
        let consult_id = &consult.consult_id;
        let folder = prefrontal_core::stored_path::resolve_stored_path(&consult.caller_directory);
        if !folder.is_dir() {
            return ReportFolder {
                path: consult_output_directory(&consult.caller_directory, consult_id),
                answered: true,
            };
        }
        // A consult that started while the registry was away has no project on
        // record. The folder's approval is then all that can be checked.
        let answer = match ports.store().consult_caller_project_id(consult_id) {
            Ok(project) => {
                let directory = folder.to_string_lossy().into_owned();
                let expected = project.as_deref();
                // Cache the folder's current project, not the verdict for a particular
                // consult: reports from different projects can name the same folder.
                let approval = if let Some(approvals) = approvals {
                    let key = std::fs::canonicalize(&folder).unwrap_or_else(|_| folder.clone());
                    let approval = match approvals.entry(key) {
                        std::collections::hash_map::Entry::Occupied(entry) => entry.get().clone(),
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            let answer = Box::pin(require_folder_approval(
                                &self.ctx.projects_consumer,
                                &directory,
                                None,
                                false,
                            ))
                            .await;
                            entry.insert(answer).clone()
                        }
                    };
                    approval.and_then(|owner| {
                        match expected.filter(|expected| *expected != owner.as_str()) {
                            Some(expected) => {
                                Err(foreign_root_refusal(&directory, &owner, expected))
                            }
                            None => Ok(owner),
                        }
                    })
                } else {
                    // Boxed, because the futures that end a consult hold this one.
                    Box::pin(require_folder_approval(
                        &self.ctx.projects_consumer,
                        &directory,
                        expected,
                        false,
                    ))
                    .await
                };
                approval.map_err(|refusal| {
                    let answered = !refusal.starts_with("project_identity_unavailable");
                    (refusal, answered)
                })
            }
            Err(error) => Err((error.to_string(), false)),
        };
        match answer {
            Ok(_) => ReportFolder {
                path: consult_output_directory(&consult.caller_directory, consult_id),
                answered: true,
            },
            Err((reason, answered)) => {
                tracing::warn!(consult_id = %consult_id, folder = %folder.display(), %reason,
                    "the consult's folder isn't confirmed as its project's; its report goes to private storage");
                ReportFolder {
                    path: default_task_output_directory(),
                    answered,
                }
            }
        }
    }

    /// Where a report belongs that was announced at `path`. One that already went
    /// to private storage stays there.
    pub(super) async fn announced_report_folder(
        &self,
        ports: &dyn CampaignPorts,
        consult: &ConsultRecord,
        path: &Path,
        approvals: Option<&mut ReportApprovals>,
    ) -> ReportFolder {
        let private = default_task_output_directory();
        if path.parent() == Some(private.as_path()) {
            return ReportFolder {
                path: private,
                answered: true,
            };
        }
        Box::pin(self.checked_report_folder(ports, consult, approvals)).await
    }
}
