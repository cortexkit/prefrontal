//! Autonomy model for the ask tool's default_on_silence. The Rust module is the
//! authority for this math so the plugin does not carry a second copy.
//!
//! The Initiator captures a DISCRETE preset at project init; it maps to a scalar
//! `a in [0,1]` (patience) AND a hard behavioral GUARANTEE (the named promise,
//! applied as a clamp so calibration drift can never violate it). The constants
//! are starting values, not calibrated ones.

use serde::{Deserialize, Serialize};

/// The discrete preset the user picks at init (framed by what it changes for them).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AutonomyPreset {
    HandsOff,
    PlanGate,
    Checkpoint,
    CloseWatch,
}

/// The hard behavioral guarantee a preset carries, applied AFTER the curve:
/// - always_block: never auto-proceeds, for any reversibility.
/// - block_until_approved: blocks until the plan/design is approved.
/// - graded: follows the curve (veto windows allowed).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AutonomyGuarantee {
    AlwaysBlock,
    BlockUntilApproved,
    Graded,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct AutonomyConfig {
    /// Patience scalar in [0,1]: 0 = approve everything, 1 = just do it.
    pub a: f64,
    pub guarantee: AutonomyGuarantee,
}

/// Curve + threshold constants. PLACEHOLDERS: tune from real response behavior.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SilenceConstants {
    /// Reversibility exponent (slightly > 1 so "kind of risky" pulls toward block).
    pub k: f64,
    /// eff >= this -> pure FYI (wait 0).
    pub fyi_threshold: f64,
    /// eff <= this -> hard block (wait infinity).
    pub block_threshold: f64,
    /// Max graded veto-window wait, in ms.
    pub wait_max_ms: f64,
}

pub const DEFAULT_SILENCE_CONSTANTS: SilenceConstants = SilenceConstants {
    k: 1.5,
    fyi_threshold: 0.7,
    block_threshold: 0.15,
    wait_max_ms: 30.0 * 60.0 * 1000.0,
};

/// The safe default when NO autonomy source is configured yet: a = 0 -> hard block.
pub const NO_AUTONOMY: AutonomyConfig = AutonomyConfig {
    a: 0.0,
    guarantee: AutonomyGuarantee::AlwaysBlock,
};

/// Resolve a preset (or None -> safe default) to its {a, guarantee}.
pub fn resolve_autonomy(preset: Option<AutonomyPreset>) -> AutonomyConfig {
    match preset {
        None => NO_AUTONOMY,
        Some(AutonomyPreset::HandsOff) => AutonomyConfig {
            a: 0.9,
            guarantee: AutonomyGuarantee::Graded,
        },
        Some(AutonomyPreset::PlanGate) => AutonomyConfig {
            a: 0.65,
            guarantee: AutonomyGuarantee::BlockUntilApproved,
        },
        Some(AutonomyPreset::Checkpoint) => AutonomyConfig {
            a: 0.4,
            guarantee: AutonomyGuarantee::Graded,
        },
        Some(AutonomyPreset::CloseWatch) => AutonomyConfig {
            a: 0.1,
            guarantee: AutonomyGuarantee::AlwaysBlock,
        },
    }
}

/// Map an arbitrary config string to a known preset, else None (spaces/dashes/case
/// normalized, matching the TS `parseAutonomyPreset`).
pub fn parse_autonomy_preset(raw: Option<&str>) -> Option<AutonomyPreset> {
    let raw = raw?;
    let normalized: String = raw
        .trim()
        .to_lowercase()
        .chars()
        .map(|c| if c == ' ' || c == '-' { '_' } else { c })
        .collect();
    // collapse repeated underscores (the TS regex is [\s-]+ -> single _)
    let mut collapsed = String::with_capacity(normalized.len());
    let mut prev_underscore = false;
    for ch in normalized.chars() {
        if ch == '_' {
            if !prev_underscore {
                collapsed.push(ch);
            }
            prev_underscore = true;
        } else {
            collapsed.push(ch);
            prev_underscore = false;
        }
    }
    match collapsed.as_str() {
        "hands_off" => Some(AutonomyPreset::HandsOff),
        "plan_gate" => Some(AutonomyPreset::PlanGate),
        "checkpoint" => Some(AutonomyPreset::Checkpoint),
        "close_watch" => Some(AutonomyPreset::CloseWatch),
        _ => None,
    }
}

/// Validate the constants: fail loud rather than silently misbehave:
/// 0 <= block < fyi <= 1, k > 0, waitMax > 0.
pub fn validate_silence_constants(c: &SilenceConstants) -> Result<(), String> {
    let mut errors: Vec<String> = Vec::new();
    if !(c.block_threshold >= 0.0 && c.block_threshold < c.fyi_threshold && c.fyi_threshold <= 1.0)
    {
        errors.push(format!(
            "require 0 <= blockThreshold({}) < fyiThreshold({}) <= 1",
            c.block_threshold, c.fyi_threshold
        ));
    }
    if c.k.is_nan() || c.k <= 0.0 {
        errors.push(format!("require k > 0 (got {})", c.k));
    }
    if c.wait_max_ms.is_nan() || c.wait_max_ms <= 0.0 {
        errors.push(format!("require waitMaxMs > 0 (got {})", c.wait_max_ms));
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(format!("invalid silence constants: {}", errors.join("; ")))
    }
}
