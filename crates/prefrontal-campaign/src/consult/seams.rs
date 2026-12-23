//! Narrow consult seams supplied by the composition root.
//!
//! Each operation is named for consult work. The domain receives neither the
//! manager, shared context, a mutex, nor a general store/effects facade.

use std::future::Future;

use serde_json::Value;

use prefrontal_base::op_error::ManagerOpError;
use prefrontal_base::schedule_driver_contract::RecoveryBudget;

pub trait ConsultDriveSeam: Send + Sync + 'static {
    fn run_consult_drive_seam(&self, consult_id: String) -> impl Future<Output = ()> + Send;

    /// A kick-driven drive runs outside the recovery pass, so the attempts it mints
    /// and sends are invisible to the wake the pass armed before the kick ran.
    /// The drive owner calls this when a drive ends so the recovery owner re-reads
    /// the earliest live attempt instead of sleeping its parked backstop.
    fn rearm_consult_recovery_after_drive(&self);
}

pub trait ConsultRecoverySeam: Send + Sync + 'static {
    fn consult_recovery_now_ms(&self) -> i64;

    fn run_consult_recovery_seam(
        &self,
        budget: RecoveryBudget,
    ) -> impl Future<Output = usize> + Send;

    /// The earliest moment a live attempt wants to be driven again, or None when
    /// no attempt is live. The driver turns it into its next wake.
    fn consult_recovery_next_action_ms(&self) -> Option<i64>;
}

pub trait ConsultQuerySeam: Send + Sync {
    fn list_consults_query(&self, params: Value) -> Result<Value, ManagerOpError>;
    fn get_consult_query(&self, params: Value) -> Result<Value, ManagerOpError>;
}
