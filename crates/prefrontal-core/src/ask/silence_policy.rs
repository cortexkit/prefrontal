//! Computes default_on_silence: given the asker-declared reversibility/
//! material-damage and the user's autonomy config, what happens if the user does
//! not answer, and when. The asker NEVER sets the timer (the keystone separation):
//! it declares stakes; the system computes the policy.

use serde::{Deserialize, Serialize};

use super::autonomy::{
    AutonomyConfig, AutonomyGuarantee, SilenceConstants, DEFAULT_SILENCE_CONSTANTS,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SilenceMode {
    Fyi,
    VetoWindow,
    Block,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SilencePolicy {
    pub mode: SilenceMode,
    /// For veto_window: ms to wait before proceeding on the default. fyi = 0,
    /// block = None (infinity).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<f64>,
    /// The effective autonomy after reversibility collapse: for audit/explanation.
    pub effective_autonomy: f64,
}

pub struct SilencePolicyInput {
    pub autonomy: AutonomyConfig,
    /// Reversibility in [0,1]: 1 = trivially undoable, 0 = irreversible.
    pub reversibility: f64,
    /// Potentially damaging actions require an explicit answer at every level.
    pub material_damage: bool,
    pub constants: Option<SilenceConstants>,
}

fn clamp01(n: f64) -> f64 {
    if n.is_nan() {
        0.0
    } else {
        n.clamp(0.0, 1.0)
    }
}

/// The locked model:
///  eff = a * r^k
///  eff >= FYI    -> fyi (wait 0)
///  eff <= BLOCK  -> block (infinity)
///  between       -> veto_window, wait = WAIT_MAX * (FYI - eff)/(FYI - BLOCK)
/// A hard block overrides the curve.
pub fn compute_silence_policy(input: &SilencePolicyInput) -> SilencePolicy {
    let c = input.constants.unwrap_or(DEFAULT_SILENCE_CONSTANTS);
    let a = clamp01(input.autonomy.a);
    let r = clamp01(input.reversibility);
    let eff = a * r.powf(c.k);

    // Hard guarantees (clamp after curve).
    if input.material_damage
        || matches!(
            input.autonomy.guarantee,
            AutonomyGuarantee::AlwaysBlock | AutonomyGuarantee::BlockUntilApproved
        )
    {
        return SilencePolicy {
            mode: SilenceMode::Block,
            wait_ms: None,
            effective_autonomy: eff,
        };
    }

    if eff >= c.fyi_threshold {
        return SilencePolicy {
            mode: SilenceMode::Fyi,
            wait_ms: Some(0.0),
            effective_autonomy: eff,
        };
    }
    if eff <= c.block_threshold {
        return SilencePolicy {
            mode: SilenceMode::Block,
            wait_ms: None,
            effective_autonomy: eff,
        };
    }

    let span = c.fyi_threshold - c.block_threshold;
    let wait_ms = ((c.wait_max_ms * (c.fyi_threshold - eff)) / span).round();
    SilencePolicy {
        mode: SilenceMode::VetoWindow,
        wait_ms: Some(wait_ms),
        effective_autonomy: eff,
    }
}
