//! Narrow seams supplied by the composition root to the specification domain.
//!
//! Each method names one established specification operation. The domain cannot
//! recover `SharedCtx`, `ManagerRuntime`, a mutex, or a catch-all store/effects
//! interface from these seams.

use serde_json::Value;

use prefrontal_core::consult::types::ConsultSnapshot;

use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::schedule_driver_contract::RecoveryBudget;

pub trait SpecCommandSeam: Send + Sync {
    fn refire_spec_command(
        &self,
        params: Value,
    ) -> impl std::future::Future<Output = Result<Value, ManagerOpError>> + Send;
}

pub trait SpecQuerySeam: Send + Sync {
    fn spec_status_query(&self, params: Value) -> Result<Value, ManagerOpError>;
}

/// The phase dispatcher owns the decision about which named spec operation is
/// valid for a spec row. The composition root supplies the concrete operation
/// without granting access to its residual state.
pub trait SpecPipelineSeam: Send + Sync {
    fn drive_spec_clarify(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> impl std::future::Future<Output = Result<bool, ManagerOpError>> + Send;
    fn drive_spec_rounds_pending(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> impl std::future::Future<Output = Result<bool, ManagerOpError>> + Send;
    fn drive_spec_fanout(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> impl std::future::Future<Output = Result<bool, ManagerOpError>> + Send;
    fn drive_spec_merge(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> impl std::future::Future<Output = Result<bool, ManagerOpError>> + Send;
    fn drive_spec_synthesize(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> impl std::future::Future<Output = Result<bool, ManagerOpError>> + Send;
    fn drive_spec_mint_pending(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> impl std::future::Future<Output = Result<bool, ManagerOpError>> + Send;
    fn drive_spec_mint(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> impl std::future::Future<Output = Result<bool, ManagerOpError>> + Send;
    fn drive_spec_dispatch(
        &self,
        snapshot: &ConsultSnapshot,
    ) -> impl std::future::Future<Output = Result<bool, ManagerOpError>> + Send;
}

/// The single-owner spec recovery pass receives only a finite budget and the
/// one composition-root operation that processes spec dispatch rows.
pub trait SpecRecoverySeam: Send + Sync {
    fn spec_recovery_now_ms(&self) -> i64;

    fn run_spec_recovery_rows(
        &self,
        budget: RecoveryBudget,
    ) -> impl std::future::Future<Output = usize> + Send;
}
