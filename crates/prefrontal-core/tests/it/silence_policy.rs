//! Silence-policy + autonomy math test-vectors. Pure math: same inputs/outputs
//! regardless of which caller records the ask.

use prefrontal_core::ask::autonomy::{
    parse_autonomy_preset, resolve_autonomy, validate_silence_constants, AutonomyConfig,
    AutonomyGuarantee, AutonomyPreset, DEFAULT_SILENCE_CONSTANTS, NO_AUTONOMY,
};
use prefrontal_core::ask::silence_policy::{
    compute_silence_policy, SilenceMode, SilencePolicyInput,
};

const C: prefrontal_core::ask::autonomy::SilenceConstants = DEFAULT_SILENCE_CONSTANTS;

fn input(autonomy: AutonomyConfig, reversibility: f64) -> SilencePolicyInput {
    SilencePolicyInput {
        autonomy,
        reversibility,
        material_damage: false,
        constants: None,
    }
}

// ── resolveAutonomy + presets ───────────────────────────────────────────────

#[test]
fn no_preset_is_safe_default() {
    assert_eq!(resolve_autonomy(None), NO_AUTONOMY);
    assert_eq!(NO_AUTONOMY.a, 0.0);
    assert_eq!(NO_AUTONOMY.guarantee, AutonomyGuarantee::AlwaysBlock);
}

#[test]
fn presets_map_cautious_to_bold() {
    assert_eq!(
        resolve_autonomy(Some(AutonomyPreset::CloseWatch)).guarantee,
        AutonomyGuarantee::AlwaysBlock
    );
    assert_eq!(
        resolve_autonomy(Some(AutonomyPreset::PlanGate)).guarantee,
        AutonomyGuarantee::BlockUntilApproved
    );
    assert_eq!(
        resolve_autonomy(Some(AutonomyPreset::Checkpoint)).guarantee,
        AutonomyGuarantee::Graded
    );
    assert_eq!(
        resolve_autonomy(Some(AutonomyPreset::HandsOff)).guarantee,
        AutonomyGuarantee::Graded
    );
    assert!(
        resolve_autonomy(Some(AutonomyPreset::CloseWatch)).a
            < resolve_autonomy(Some(AutonomyPreset::Checkpoint)).a
    );
    assert!(
        resolve_autonomy(Some(AutonomyPreset::Checkpoint)).a
            < resolve_autonomy(Some(AutonomyPreset::HandsOff)).a
    );
}

#[test]
fn parse_preset_normalizes_spaces_dashes_case() {
    assert_eq!(
        parse_autonomy_preset(Some("Hands-Off")),
        Some(AutonomyPreset::HandsOff)
    );
    assert_eq!(
        parse_autonomy_preset(Some("close watch")),
        Some(AutonomyPreset::CloseWatch)
    );
    assert_eq!(parse_autonomy_preset(Some("nonsense")), None);
    assert_eq!(parse_autonomy_preset(None), None);
}

#[test]
fn validate_constants_accepts_defaults_rejects_bad() {
    assert!(validate_silence_constants(&C).is_ok());
    assert!(
        validate_silence_constants(&prefrontal_core::ask::autonomy::SilenceConstants {
            block_threshold: 0.8,
            fyi_threshold: 0.7,
            ..C
        })
        .is_err()
    );
    assert!(
        validate_silence_constants(&prefrontal_core::ask::autonomy::SilenceConstants {
            k: 0.0,
            ..C
        })
        .is_err()
    );
    assert!(
        validate_silence_constants(&prefrontal_core::ask::autonomy::SilenceConstants {
            wait_max_ms: 0.0,
            ..C
        })
        .is_err()
    );
}

// ── guarantees (clamp after curve) ──────────────────────────────────────────

#[test]
fn guarantees_force_block() {
    assert_eq!(
        compute_silence_policy(&input(
            resolve_autonomy(Some(AutonomyPreset::CloseWatch)),
            1.0
        ))
        .mode,
        SilenceMode::Block
    );
    assert_eq!(
        compute_silence_policy(&input(
            resolve_autonomy(Some(AutonomyPreset::PlanGate)),
            1.0
        ))
        .mode,
        SilenceMode::Block
    );
    assert_eq!(
        compute_silence_policy(&input(NO_AUTONOMY, 1.0)).mode,
        SilenceMode::Block
    );
}

// ── graded curve ────────────────────────────────────────────────────────────

#[test]
fn high_autonomy_fully_reversible_is_fyi() {
    let hands_off = resolve_autonomy(Some(AutonomyPreset::HandsOff));
    let p = compute_silence_policy(&input(hands_off, 1.0));
    assert_eq!(p.mode, SilenceMode::Fyi);
    assert_eq!(p.wait_ms, Some(0.0));
}

#[test]
fn irreversible_collapses_to_block() {
    let hands_off = resolve_autonomy(Some(AutonomyPreset::HandsOff));
    let p = compute_silence_policy(&input(hands_off, 0.0));
    assert_eq!(p.mode, SilenceMode::Block);
    assert!((p.effective_autonomy - 0.0).abs() < 1e-5);
}

#[test]
fn mid_reversibility_is_bounded_veto_window() {
    let hands_off = resolve_autonomy(Some(AutonomyPreset::HandsOff));
    let r = 0.5;
    let p = compute_silence_policy(&input(hands_off, r));
    let eff = 0.9 * r.powf(C.k);
    if eff > C.block_threshold && eff < C.fyi_threshold {
        assert_eq!(p.mode, SilenceMode::VetoWindow);
        let w = p.wait_ms.unwrap();
        assert!(w > 0.0);
        assert!(w <= C.wait_max_ms);
    }
}

#[test]
fn wait_is_monotonic_lower_eff_longer_wait() {
    let hands_off = resolve_autonomy(Some(AutonomyPreset::HandsOff));
    let hi = compute_silence_policy(&input(hands_off, 0.7));
    let lo = compute_silence_policy(&input(hands_off, 0.45));
    if hi.mode == SilenceMode::VetoWindow && lo.mode == SilenceMode::VetoWindow {
        assert!(lo.wait_ms.unwrap() > hi.wait_ms.unwrap());
    }
}

#[test]
fn material_damage_blocks_even_at_maximum_autonomy() {
    for a in [0.9, 0.99, 1.0] {
        let mut input = input(
            AutonomyConfig {
                a,
                guarantee: AutonomyGuarantee::Graded,
            },
            1.0,
        );
        assert_eq!(compute_silence_policy(&input).mode, SilenceMode::Fyi);
        input.material_damage = true;
        let policy = compute_silence_policy(&input);
        assert_eq!(policy.mode, SilenceMode::Block, "autonomy {a}");
        assert_eq!(policy.wait_ms, None);
    }
}

#[test]
fn clamps_out_of_range_inputs() {
    let p = compute_silence_policy(&SilencePolicyInput {
        autonomy: AutonomyConfig {
            a: 5.0,
            guarantee: AutonomyGuarantee::Graded,
        },
        reversibility: -3.0,
        material_damage: false,
        constants: None,
    });
    assert_eq!(p.mode, SilenceMode::Block); // r clamped to 0 -> eff 0
    assert!(!p.effective_autonomy.is_nan());
}
