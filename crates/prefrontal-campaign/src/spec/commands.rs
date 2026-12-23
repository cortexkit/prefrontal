//! Specification-pipeline command entry points.
//!
//! Commands cross the composition root only through names that describe the
//! one operation they need. The domain never receives the manager or a generic
//! store/effects capability.

use serde_json::Value;

use prefrontal_core::consult::types::ConsultSnapshot;
use prefrontal_core::consult::LifecyclePhase;

use prefrontal_base::op_error::ManagerOpError;

use super::{Spec, SpecCommandSeam, SpecPipelineSeam};

impl Spec {
    /// Assemble and fire a refire from the durable specification fold.
    pub async fn refire<C>(&self, context: &C, params: Value) -> Result<Value, ManagerOpError>
    where
        C: SpecCommandSeam,
    {
        context.refire_spec_command(params).await
    }

    /// Drive exactly one specification pipeline phase through its directionally
    /// named seam. The consult owner still supplies the shared drive lifecycle;
    /// phase behavior cannot reach it except through these spec operations.
    pub async fn drive<C>(
        &self,
        context: &C,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError>
    where
        C: SpecPipelineSeam,
    {
        match snapshot.consult.phase {
            LifecyclePhase::Clarify => context.drive_spec_clarify(snapshot).await,
            LifecyclePhase::SpecRoundsPending => context.drive_spec_rounds_pending(snapshot).await,
            LifecyclePhase::Fanout => context.drive_spec_fanout(snapshot).await,
            LifecyclePhase::Merge => context.drive_spec_merge(snapshot).await,
            LifecyclePhase::Synthesize => context.drive_spec_synthesize(snapshot).await,
            LifecyclePhase::MintPending => context.drive_spec_mint_pending(snapshot).await,
            LifecyclePhase::Mint => context.drive_spec_mint(snapshot).await,
            LifecyclePhase::Dispatch => context.drive_spec_dispatch(snapshot).await,
            phase => Err(ManagerOpError {
                code: "invalid_request",
                message: format!(
                    "spec component cannot drive non-spec phase {}",
                    phase.token()
                ),
            }),
        }
    }
}
