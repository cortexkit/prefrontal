use super::{verify_git_effect, Refusal, Verified, VerifyAndApplyGitEffectInput};

/// The function first verifies local git facts without mutation. It performs the
/// optional provenance merge only when the caller explicitly selects it, supplies
/// an immutable expected head, and provides an idempotency key for the merge receipt.
pub fn verify_and_apply_git_effect(
    input: VerifyAndApplyGitEffectInput<'_>,
) -> Result<Verified, Refusal> {
    verify_and_apply_git_effect_with_delivery_paths(input, None)
}

pub fn verify_and_apply_git_effect_with_delivery_paths(
    input: VerifyAndApplyGitEffectInput<'_>,
    declared_delivery_paths: Option<&[String]>,
) -> Result<Verified, Refusal> {
    verify_git_effect(
        input,
        declared_delivery_paths,
        false,
        None,
        GitEffectGuidance::Settle,
    )
}

/// Verify an item restamp without updating refs.
pub(crate) fn prepare_restamp_git_effect(
    input: VerifyAndApplyGitEffectInput<'_>,
    declared_delivery_paths: Option<&[String]>,
    preserves_anchor: bool,
) -> Result<Verified, Refusal> {
    verify_git_effect(
        input,
        declared_delivery_paths,
        true,
        None,
        GitEffectGuidance::Restamp { preserves_anchor },
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum GitEffectGuidance {
    Settle,
    Restamp { preserves_anchor: bool },
}

/// Verify an ordinary settle: `Some(has_notes)` enables derivation; `None` disables it.
pub(crate) fn prepare_settlement_git_effect(
    input: VerifyAndApplyGitEffectInput<'_>,
    declared_delivery_paths: Option<&[String]>,
    derive_partial_with_notes: Option<bool>,
) -> Result<Verified, Refusal> {
    verify_git_effect(
        input,
        declared_delivery_paths,
        true,
        derive_partial_with_notes,
        GitEffectGuidance::Settle,
    )
}
