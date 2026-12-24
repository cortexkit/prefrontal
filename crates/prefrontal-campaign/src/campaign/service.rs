use std::collections::HashMap;
#[cfg(any(test, feature = "test-support"))]
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex, OnceLock};

#[cfg(any(test, feature = "test-support"))]
use serde_json::Value;
use tokio::sync::Semaphore;

use crate::consult::service_items::{ConsultProbeScript, EvidenceIntakeJob};
use crate::consult::Consult;
use crate::gather_evidence::GatherEvidence;
use crate::spec::Spec;
use prefrontal_base::core_context::CoreContext;
use prefrontal_base::llm_runner_consumer::catalog_policy::CatalogPolicy;
#[cfg(any(test, feature = "test-support"))]
use prefrontal_base::llm_runner_consumer::{LlmRunnerRunResult, LlmRunnerStatusSnapshot};
use prefrontal_base::task_lifecycle::work_service::WorkService;

use super::CampaignPorts;

/// In-process coordination shared by consult, spec and evidence gathering.
#[derive(Clone)]
pub struct CampaignService {
    pub ctx: Arc<CoreContext>,
    pub work: Arc<WorkService>,
    pub consult: Consult,
    pub spec: Spec,
    /// Partial gathers are in memory; rendered packages and logs are durable.
    pub gather_evidence: GatherEvidence,
    /// Maps gather sessions to durable consult attempts.
    pub consult_gathers: Arc<Mutex<HashMap<String, String>>>,
    pub evidence_intake_jobs: Arc<Mutex<HashMap<String, EvidenceIntakeJob>>>,
    pub evidence_intake_slots: Arc<Semaphore>,
    /// Set once, at composition. Without it a seat's hold stays recorded and sends nothing.
    pub(crate) catalog_policy: Arc<OnceLock<Arc<CatalogPolicy>>>,
    /// Test-only: holds the named consult's drive at its start until released.
    #[cfg(any(test, feature = "test-support"))]
    pub consult_drive_stall: Arc<Mutex<Option<ConsultDriveStall>>>,
    /// Test-only transport responses for consult probe paths; production connects to the live engine.
    pub consult_probe_script: Arc<Mutex<Option<ConsultProbeScript>>>,
    /// Scripted `run.result` replies keyed by run id, used to harvest panel seats in tests.
    #[cfg(any(test, feature = "test-support"))]
    pub consult_run_results_script: Arc<Mutex<HashMap<String, LlmRunnerRunResult>>>,
    #[cfg(any(test, feature = "test-support"))]
    pub consult_run_status_probes: Arc<Mutex<Vec<Option<String>>>>,
    #[cfg(any(test, feature = "test-support"))]
    pub consult_run_statuses_script: Arc<Mutex<HashMap<String, LlmRunnerStatusSnapshot>>>,
    /// Test-only launch reply seam for dispatch-deferral cadence coverage.
    #[cfg(any(test, feature = "test-support"))]
    pub dispatch_launch_reply_override: Arc<Mutex<Option<Value>>>,
}

impl CampaignService {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        self.consult.held_memory(report);
        self.spec.held_memory(report);
        self.gather_evidence.held_memory(report);
        report.collection("evidence.gather_consults", &self.consult_gathers);
    }
}

impl CampaignService {
    pub fn new(ctx: Arc<CoreContext>, work: Arc<WorkService>) -> Self {
        Self {
            ctx,
            work,
            consult: Consult::default(),
            spec: Spec::default(),
            gather_evidence: GatherEvidence::default(),
            consult_gathers: Arc::new(Mutex::new(HashMap::new())),
            evidence_intake_jobs: Arc::new(Mutex::new(HashMap::new())),
            evidence_intake_slots: Arc::new(Semaphore::new(2)),
            catalog_policy: Arc::default(),
            #[cfg(any(test, feature = "test-support"))]
            consult_drive_stall: Arc::new(Mutex::new(None)),
            consult_probe_script: Arc::new(Mutex::new(None)),
            #[cfg(any(test, feature = "test-support"))]
            consult_run_results_script: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(any(test, feature = "test-support"))]
            consult_run_status_probes: Arc::new(Mutex::new(Vec::new())),
            #[cfg(any(test, feature = "test-support"))]
            consult_run_statuses_script: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(any(test, feature = "test-support"))]
            dispatch_launch_reply_override: Arc::new(Mutex::new(None)),
        }
    }
}

/// Keeps the service and caller-provided runtime dependencies alive for background work.
#[derive(Clone)]
pub struct OwnedCampaignCx {
    pub service: Arc<CampaignService>,
    pub ports: Arc<dyn CampaignPorts>,
}

pub struct CampaignEvidenceCx<'a> {
    pub service: &'a CampaignService,
    pub ports: &'a dyn CampaignPorts,
}

impl OwnedCampaignCx {
    pub fn new(service: &CampaignService, ports: Arc<dyn CampaignPorts>) -> Self {
        Self {
            service: Arc::new(service.clone()),
            ports,
        }
    }
}

/// Test-only stall that stands in for a slow campaign drive.
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone)]
pub struct ConsultDriveStall {
    pub consult_id: String,
    pub entered: Arc<AtomicUsize>,
    pub release: Arc<tokio::sync::Notify>,
    /// Replaces the recovery pass's inline drive wait while the stall is installed.
    pub inline_wait: std::time::Duration,
}
