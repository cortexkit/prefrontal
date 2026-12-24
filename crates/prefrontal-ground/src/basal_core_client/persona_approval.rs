use super::*;
use std::collections::HashMap;
use std::sync::Mutex as StdMutex;

const STATUS_RECHECK_MS: i64 = 60 * 60 * 1000;

type PackageVersion = (String, u64);
type Registration = Result<PackageRegisterReply, ErrorBody>;

// Reopening the client allows one fresh registration and probe per version to
// pick up approvals that arrived while prefrontal was offline. Terminal
// refusals are kept in the store and do not reopen on restart.
#[derive(Default)]
pub(super) struct PersonaApprovals(StdMutex<HashMap<PackageVersion, Arc<PackageApproval>>>);

impl PersonaApprovals {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("flow.persona_approvals", &self.0, |approvals, _| {
            let approval =
                std::mem::size_of::<PackageVersion>() + std::mem::size_of::<PackageApproval>();
            (approvals.len(), approvals.len() * approval)
        });
    }
}

#[derive(Default)]
pub(super) struct PackageApproval {
    pub(super) gate: Mutex<()>,
    pub(super) wait: StdMutex<PackageWait>,
}

#[derive(Default)]
pub(super) struct PackageWait {
    pub(super) epoch: u64,
    pub(super) registration: Option<(String, Registration)>,
    pub(super) final_refusal: bool,
    instantiate_pending: bool,
    check_at: Option<i64>,
}

impl PackageWait {
    pub(super) fn check_after(&mut self, now: i64) {
        self.check_at
            .get_or_insert(now.saturating_add(STATUS_RECHECK_MS));
    }

    fn clear(&mut self) {
        *self = Self {
            epoch: self.epoch.wrapping_add(1),
            ..Self::default()
        };
    }
}

impl PersonaApprovals {
    pub(super) fn entry(&self, package: &str, version: u64) -> Arc<PackageApproval> {
        self.0
            .lock()
            .unwrap()
            .entry((package.to_owned(), version))
            .or_default()
            .clone()
    }
}

pub struct PackageStatusCheck {
    pub package: String,
    pub version: u64,
    entry: Arc<PackageApproval>,
    epoch: u64,
}

impl PackageStatusCheck {
    /// Test helper: reads the given package version with a fresh approval entry.
    #[cfg(test)]
    pub(super) fn for_test(entry: Arc<PackageApproval>, package: &str, version: u64) -> Self {
        let epoch = entry.wait.lock().unwrap().epoch;
        Self {
            package: package.into(),
            version,
            entry,
            epoch,
        }
    }

    /// An event received during the status read takes precedence over that read.
    pub fn settle<E>(
        &self,
        final_refusal: bool,
        record: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        let mut wait = self.entry.wait.lock().unwrap();
        if wait.epoch != self.epoch {
            return Ok(());
        }
        record()?;
        wait.clear();
        wait.final_refusal = final_refusal;
        Ok(())
    }
}

#[derive(Serialize)]
struct InstallStatusParams<'a> {
    flow_id: &'a str,
    version: u64,
}

#[derive(Deserialize)]
pub struct InstallStatus {
    pub state: String,
    pub code_hash: Option<String>,
}

impl BasalCoreClient {
    pub fn persona_package_answered(&self, package: &str, version: u64) {
        let entries = self.persona_approvals.0.lock().unwrap();
        if let Some(entry) = entries.get(&(package.to_owned(), version)) {
            let mut wait = entry.wait.lock().unwrap();
            if !wait.final_refusal {
                wait.clear();
            }
        }
    }

    pub fn persona_package_status_due(&self, now: i64) -> bool {
        self.persona_approvals
            .0
            .lock()
            .unwrap()
            .values()
            .any(|entry| {
                entry
                    .wait
                    .lock()
                    .unwrap()
                    .check_at
                    .is_some_and(|at| at <= now)
            })
    }

    pub fn persona_package_checks_due(&self, now: i64) -> Vec<PackageStatusCheck> {
        let entries = self.persona_approvals.0.lock().unwrap();
        entries
            .iter()
            .filter_map(|((package, version), entry)| {
                let mut wait = entry.wait.lock().unwrap();
                if wait.check_at? > now {
                    return None;
                }
                wait.check_at = Some(now.saturating_add(STATUS_RECHECK_MS));
                Some(PackageStatusCheck {
                    package: package.clone(),
                    version: *version,
                    entry: entry.clone(),
                    epoch: wait.epoch,
                })
            })
            .collect()
    }

    pub async fn persona_template_install_status(
        &self,
        check: &PackageStatusCheck,
    ) -> Result<InstallStatus, BasalCoreError> {
        self.flow_install_status(&check.package, check.version)
            .await
    }

    pub(crate) async fn flow_install_status(
        &self,
        flow_id: &str,
        version: u64,
    ) -> Result<InstallStatus, BasalCoreError> {
        self.call(
            "flow.install_status",
            &InstallStatusParams { flow_id, version },
        )
        .await
    }

    pub async fn instantiate_persona_template(
        &self,
        request: &InstantiateParams,
        now: i64,
    ) -> Result<Option<(InstantiateReply, bool)>, BasalCoreError> {
        let entry = self
            .persona_approvals
            .entry(&request.template, request.version);
        let _gate = entry.gate.lock().await;
        let epoch = {
            let wait = entry.wait.lock().unwrap();
            if wait.instantiate_pending || wait.final_refusal {
                return Ok(None);
            }
            wait.epoch
        };
        match self.instantiate_following_move(request).await {
            Err(BasalCoreError::Refused(error)) if error.code == "version_pending" => {
                let mut wait = entry.wait.lock().unwrap();
                if wait.epoch == epoch {
                    wait.instantiate_pending = true;
                    wait.check_after(now);
                }
                Ok(None)
            }
            result => result.map(Some),
        }
    }
}
