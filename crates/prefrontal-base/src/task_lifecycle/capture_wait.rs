//! Wait until a finished delivery's report files are saved.
//!
//! The completion notice goes out with the terminal row, and saving the files
//! follows it. A head that acts on the notice at once would otherwise be refused
//! for the second or two that saving takes.

use super::work_service::WorkService;
use crate::op_error::ManagerOpError;
use prefrontal_core_store::delivery_snapshot::CaptureStatus;
use std::time::Duration;
use tokio::time::Instant;

pub(super) const LIMIT: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(50);
/// Reading a whole work item costs more than reading the one row.
pub(super) const REREAD: Duration = Duration::from_millis(250);

pub(super) const CODE: &str = "delivery_capture_pending";

pub const PENDING: &str = "This worker has just finished, and its report files are still being saved, so nothing was done. Send the same call again in a few seconds.";

pub fn pending() -> ManagerOpError {
    ManagerOpError {
        code: CODE,
        message: PENDING.into(),
    }
}

impl WorkService {
    /// False when the files still aren't saved after ten seconds.
    pub(super) async fn delivery_capture_done(
        &self,
        task_id: &str,
    ) -> Result<bool, ManagerOpError> {
        let deadline = Instant::now() + LIMIT;
        loop {
            let status = self
                .ctx
                .store
                .delivery_capture_status(task_id)
                .map_err(ManagerOpError::store)?;
            if !matches!(status, Some(CaptureStatus::Pending)) {
                return Ok(true);
            }
            if Instant::now() >= deadline {
                return Ok(false);
            }
            tokio::time::sleep(POLL).await;
        }
    }
}
