use serde::{Deserialize, Serialize};

use super::types::{ConsultKind, ConsultPhase, ConsultRole, LlmAttemptState};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsultTransition {
    Advance { phase: ConsultPhase, round: i64 },
    Illegal,
}

/// The phase fold is the only legality authority used before a store CAS.
///
/// Standalone verdicts use Classify→Gather/Fanout→…→Done. Partition parents are
/// promoted into Plan (outside this fold) and then advance Plan→AwaitChildren→
/// Synthesize→Done once every child is terminal. SQL role/phase checks keep the
/// parent-only edges unreachable for standalone rows.
pub fn consult_transition(
    phase: ConsultPhase,
    round: i64,
    next_phase: ConsultPhase,
    next_round: i64,
) -> ConsultTransition {
    use ConsultPhase as P;
    let legal = match (phase, next_phase) {
        (P::Classify, P::Gather) => next_round == -1,
        (P::Classify, P::Fanout) => next_round == 0,
        (P::Gather, P::Fanout) => next_round == 0,
        (P::Fanout, P::Merge) => next_round == round,
        (P::Fanout, P::Synthesize) => next_round == -1,
        (P::Merge, P::Fanout) => next_round == round + 1 && next_round <= 4,
        (P::Merge, P::Synthesize) => next_round == -1,
        (P::Plan, P::AwaitChildren) => next_round == -1,
        (P::AwaitChildren, P::Synthesize) => next_round == -1,
        (P::Synthesize, P::Done) => next_round == -1,
        (_, P::Failed) => !phase.is_terminal() && next_round == -1,
        _ => false,
    };
    if legal {
        ConsultTransition::Advance {
            phase: next_phase,
            round: next_round,
        }
    } else {
        ConsultTransition::Illegal
    }
}

/// The phase vocabulary shared by the kind-dispatched lifecycle fold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecyclePhase {
    Classify,
    Gather,
    Clarify,
    Plan,
    AwaitChildren,
    Approval,
    Acquire,
    Provision,
    Fanout,
    Discuss,
    Execute,
    Bank,
    Teardown,
    Report,
    SpecRoundsPending,
    MintPending,
    Mint,
    Dispatch,
    Close,
    Merge,
    Synthesize,
    Done,
    Failed,
    Superseded,
}

impl LifecyclePhase {
    pub fn token(self) -> &'static str {
        match self {
            Self::Classify => "classify",
            Self::Gather => "gather",
            Self::Clarify => "clarify",
            Self::Plan => "plan",
            Self::AwaitChildren => "await_children",
            Self::Approval => "approval",
            Self::Acquire => "acquire",
            Self::Provision => "provision",
            Self::Fanout => "fanout",
            Self::Discuss => "discuss",
            Self::Execute => "execute",
            Self::Bank => "bank",
            Self::Teardown => "teardown",
            Self::Report => "report",
            Self::SpecRoundsPending => "spec_rounds_pending",
            Self::MintPending => "mint_pending",
            Self::Mint => "mint",
            Self::Dispatch => "dispatch",
            Self::Close => "close",
            Self::Merge => "merge",
            Self::Synthesize => "synthesize",
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Superseded => "superseded",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "classify" => Self::Classify,
            "gather" => Self::Gather,
            "clarify" => Self::Clarify,
            "plan" => Self::Plan,
            "await_children" => Self::AwaitChildren,
            "approval" => Self::Approval,
            "acquire" => Self::Acquire,
            "provision" => Self::Provision,
            "fanout" => Self::Fanout,
            "discuss" => Self::Discuss,
            "execute" => Self::Execute,
            "bank" => Self::Bank,
            "teardown" => Self::Teardown,
            "report" => Self::Report,
            "spec_rounds_pending" => Self::SpecRoundsPending,
            "mint_pending" => Self::MintPending,
            "mint" => Self::Mint,
            "dispatch" => Self::Dispatch,
            "close" => Self::Close,
            "merge" => Self::Merge,
            "synthesize" => Self::Synthesize,
            "done" => Self::Done,
            "failed" => Self::Failed,
            "superseded" => Self::Superseded,
            _ => return None,
        })
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Failed | Self::Superseded)
    }
}

impl From<ConsultPhase> for LifecyclePhase {
    fn from(value: ConsultPhase) -> Self {
        match value {
            ConsultPhase::Classify => Self::Classify,
            ConsultPhase::Gather => Self::Gather,
            ConsultPhase::Clarify => Self::Clarify,
            ConsultPhase::Plan => Self::Plan,
            ConsultPhase::AwaitChildren => Self::AwaitChildren,
            ConsultPhase::Approval => Self::Approval,
            ConsultPhase::Acquire => Self::Acquire,
            ConsultPhase::Fanout => Self::Fanout,
            ConsultPhase::Discuss => Self::Discuss,
            ConsultPhase::Merge => Self::Merge,
            ConsultPhase::Synthesize => Self::Synthesize,
            ConsultPhase::MintPending => Self::MintPending,
            ConsultPhase::Mint => Self::Mint,
            ConsultPhase::Dispatch => Self::Dispatch,
            ConsultPhase::Close => Self::Close,
            ConsultPhase::Done => Self::Done,
            ConsultPhase::Failed => Self::Failed,
            ConsultPhase::Superseded => Self::Superseded,
        }
    }
}

/// Standalone consults start in classify, partition children start in gather, and only the
/// dedicated promotion may change a standalone consult into a partition parent.
pub fn legal_role_transition(
    current: Option<ConsultRole>,
    next: ConsultRole,
    current_phase: Option<LifecyclePhase>,
    next_phase: LifecyclePhase,
) -> bool {
    match (current, next, current_phase, next_phase) {
        (None, ConsultRole::Standalone, None, LifecyclePhase::Classify) => true,
        (None, ConsultRole::PartitionChild, None, LifecyclePhase::Gather) => true,
        (
            Some(ConsultRole::Standalone),
            ConsultRole::PartitionParent,
            Some(LifecyclePhase::Classify),
            LifecyclePhase::Plan,
        ) => true,
        (Some(current), next, Some(_), _) => current == next,
        _ => false,
    }
}

/// Durable predicates required by the campaign lifecycle fold.
///
/// Verdict transitions ignore readiness fields. Campaign callers build this
/// context from rows read in the same transaction that performs the phase CAS.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TransitionContext {
    pub round: i64,
    pub next_round: i64,
    pub classified: bool,
    pub evidence_closed: bool,
    pub plan_ready: bool,
    pub round_banked: bool,
    pub report_ready: bool,
    /// A true `validation_only` marker is required for the validation-only
    /// `Synthesize -> Done` exit. Normal spec consults leave `validation_only`
    /// false and continue through the normal minting stages.
    pub validation_only: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KindTransition {
    Advance { phase: LifecyclePhase, round: i64 },
    Illegal,
}

/// Dispatch phase legality by consult kind without changing the verdict fold.
pub fn legal_transition(
    kind: ConsultKind,
    phase: LifecyclePhase,
    next_phase: LifecyclePhase,
    ctx: TransitionContext,
) -> KindTransition {
    if kind == ConsultKind::Verdict {
        if matches!(
            phase,
            LifecyclePhase::Plan
                | LifecyclePhase::AwaitChildren
                | LifecyclePhase::Approval
                | LifecyclePhase::Acquire
        ) || matches!(
            next_phase,
            LifecyclePhase::Plan
                | LifecyclePhase::AwaitChildren
                | LifecyclePhase::Approval
                | LifecyclePhase::Acquire
        ) {
            return KindTransition::Illegal;
        }
        let Some(phase) = ConsultPhase::parse(phase.token()) else {
            return KindTransition::Illegal;
        };
        let Some(next_phase) = ConsultPhase::parse(next_phase.token()) else {
            return KindTransition::Illegal;
        };
        return match consult_transition(phase, ctx.round, next_phase, ctx.next_round) {
            ConsultTransition::Advance { phase, round } => KindTransition::Advance {
                phase: phase.into(),
                round,
            },
            ConsultTransition::Illegal => KindTransition::Illegal,
        };
    }

    use LifecyclePhase as P;
    if kind == ConsultKind::Spec {
        let legal = match (phase, next_phase) {
            (P::Classify, P::Gather) => ctx.classified && ctx.next_round == -1,
            (P::Gather, P::SpecRoundsPending) => ctx.evidence_closed && ctx.next_round == -1,
            (P::Gather, P::Clarify) => ctx.evidence_closed && ctx.next_round == -1,
            (P::Clarify, P::SpecRoundsPending) => ctx.plan_ready && ctx.next_round == -1,
            (P::SpecRoundsPending, P::Fanout) => ctx.plan_ready && ctx.next_round >= 0,
            (P::Merge, P::Fanout) => ctx.plan_ready && ctx.next_round == ctx.round + 1,
            (P::Fanout, P::Merge) => ctx.round_banked && ctx.next_round == ctx.round,
            (P::Fanout, P::Synthesize) => ctx.round_banked && ctx.next_round == -1,
            (P::Merge, P::Synthesize) => ctx.round_banked && ctx.next_round == -1,
            (P::Synthesize, P::Done) => {
                ctx.report_ready && ctx.validation_only && ctx.next_round == -1
            }
            (P::Synthesize, P::MintPending) => {
                ctx.report_ready && !ctx.validation_only && ctx.next_round == -1
            }
            (P::MintPending, P::Mint)
            | (P::Mint, P::Dispatch)
            | (P::Dispatch, P::Close)
            | (P::Close, P::Done) => ctx.next_round == -1,
            _ => false,
        };
        return if legal {
            KindTransition::Advance {
                phase: next_phase,
                round: ctx.next_round,
            }
        } else {
            KindTransition::Illegal
        };
    }
    KindTransition::Illegal
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptTrigger {
    SendAcknowledged,
    SendRejected,
    BeginCancellation,
    ReplyAccepted,
    ReplyRejected,
    ConfirmedTerminalNoOutput,
    GraceExpiredWithoutProof,
    /// A cancellation exceeded its bounded runtime grace without a usable late reply.
    /// Superseding it permits a replacement at the same retry level, whether or not
    /// the request received a send timestamp.
    CancelingGraceReaped,
    SuccessorInserted,
    /// The attempt's consult reached a terminal phase while the attempt sat canceling.
    ParentTerminal,
    /// A spec owner park retired the generation that could have used this output.
    ParentParked,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptTransition {
    Advance(LlmAttemptState),
    Illegal,
}

/// This fold encodes the canonical transition table verbatim. Store mutations call
/// it before writing so no SQL call site can invent an extra edge.
pub fn llm_attempt_transition(
    state: LlmAttemptState,
    trigger: AttemptTrigger,
) -> AttemptTransition {
    use AttemptTrigger as T;
    use LlmAttemptState as S;
    let next = match (state, trigger) {
        (S::Prepared, T::SendAcknowledged) => S::Sent,
        (S::Prepared, T::SendRejected) => S::Failed,
        (S::Prepared, T::BeginCancellation) => S::Canceling,
        (S::Sent, T::ReplyAccepted) => S::Replied,
        (S::Sent, T::ReplyRejected) => S::Failed,
        (S::Sent, T::BeginCancellation) => S::Canceling,
        // A late reply harvested during the cancel window is still a reply: the
        // model finished after the deadline but before the grace expired, and
        // discarding completed valid output converts slowness into data loss.
        (S::Canceling, T::ReplyAccepted) => S::Replied,
        (S::Canceling, T::ReplyRejected) => S::Failed,
        (S::Canceling, T::ConfirmedTerminalNoOutput) => S::Failed,
        (S::Canceling, T::GraceExpiredWithoutProof) => S::Dead,
        (S::Canceling, T::CancelingGraceReaped) => S::Superseded,
        // A consult that reached done/failed can never harvest this attempt's output,
        // so the grace probe is pointless: settle deterministically instead of probing
        // a dead parent forever and accruing useless probe_attempts.
        (S::Canceling, T::ParentTerminal) => S::Canceled,
        (S::Canceling, T::ParentParked) => S::Canceled,
        (S::Failed | S::Dead, T::SuccessorInserted) => S::Superseded,
        _ => return AttemptTransition::Illegal,
    };
    AttemptTransition::Advance(next)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn verdict_dispatch_is_identical_to_the_v2_fold_for_every_vector() {
        let phases = [
            ConsultPhase::Classify,
            ConsultPhase::Gather,
            ConsultPhase::Fanout,
            ConsultPhase::Merge,
            ConsultPhase::Synthesize,
            ConsultPhase::Done,
            ConsultPhase::Failed,
        ];
        for phase in phases {
            for next_phase in phases {
                for round in -1..=5 {
                    for next_round in -1..=6 {
                        let dispatched = legal_transition(
                            ConsultKind::Verdict,
                            phase.into(),
                            next_phase.into(),
                            TransitionContext {
                                round,
                                next_round,
                                ..TransitionContext::default()
                            },
                        );
                        let expected =
                            match consult_transition(phase, round, next_phase, next_round) {
                                ConsultTransition::Advance { phase, round } => {
                                    KindTransition::Advance {
                                        phase: phase.into(),
                                        round,
                                    }
                                }
                                ConsultTransition::Illegal => KindTransition::Illegal,
                            };
                        assert_eq!(dispatched, expected);
                    }
                }
            }
        }
        for campaign_only in [
            LifecyclePhase::Plan,
            LifecyclePhase::AwaitChildren,
            LifecyclePhase::Approval,
            LifecyclePhase::Acquire,
        ] {
            assert_eq!(
                legal_transition(
                    ConsultKind::Verdict,
                    LifecyclePhase::Gather,
                    campaign_only,
                    TransitionContext {
                        round: -1,
                        next_round: -1,
                        ..TransitionContext::default()
                    },
                ),
                KindTransition::Illegal
            );
            assert_eq!(
                legal_transition(
                    ConsultKind::Verdict,
                    campaign_only,
                    LifecyclePhase::Failed,
                    TransitionContext {
                        round: -1,
                        next_round: -1,
                        ..TransitionContext::default()
                    },
                ),
                KindTransition::Illegal
            );
        }
    }

    #[test]
    fn spec_rounds_and_mint_pending_have_explicit_edges() {
        assert_eq!(
            legal_transition(
                ConsultKind::Spec,
                LifecyclePhase::Gather,
                LifecyclePhase::SpecRoundsPending,
                TransitionContext {
                    round: -1,
                    next_round: -1,
                    evidence_closed: true,
                    ..TransitionContext::default()
                },
            ),
            KindTransition::Advance {
                phase: LifecyclePhase::SpecRoundsPending,
                round: -1,
            }
        );
        assert_eq!(
            legal_transition(
                ConsultKind::Spec,
                LifecyclePhase::SpecRoundsPending,
                LifecyclePhase::Fanout,
                TransitionContext {
                    round: -1,
                    next_round: 0,
                    plan_ready: true,
                    ..TransitionContext::default()
                },
            ),
            KindTransition::Advance {
                phase: LifecyclePhase::Fanout,
                round: 0,
            }
        );
        assert_eq!(
            legal_transition(
                ConsultKind::Spec,
                LifecyclePhase::Synthesize,
                LifecyclePhase::MintPending,
                TransitionContext {
                    round: -1,
                    next_round: -1,
                    report_ready: true,
                    ..TransitionContext::default()
                },
            ),
            KindTransition::Advance {
                phase: LifecyclePhase::MintPending,
                round: -1,
            }
        );
    }

    #[test]
    fn validation_only_synthesis_exits_directly_without_minting() {
        let validation = TransitionContext {
            next_round: -1,
            report_ready: true,
            validation_only: true,
            ..TransitionContext::default()
        };
        assert_eq!(
            legal_transition(
                ConsultKind::Spec,
                LifecyclePhase::Synthesize,
                LifecyclePhase::Done,
                validation,
            ),
            KindTransition::Advance {
                phase: LifecyclePhase::Done,
                round: -1,
            }
        );
        assert_eq!(
            legal_transition(
                ConsultKind::Spec,
                LifecyclePhase::Synthesize,
                LifecyclePhase::MintPending,
                validation,
            ),
            KindTransition::Illegal
        );
        for next_phase in [
            LifecyclePhase::Mint,
            LifecyclePhase::Dispatch,
            LifecyclePhase::Close,
        ] {
            assert_eq!(
                legal_transition(
                    ConsultKind::Spec,
                    LifecyclePhase::Synthesize,
                    next_phase,
                    validation,
                ),
                KindTransition::Illegal,
                "validation-only synthesis must not enter {next_phase:?}",
            );
        }
    }

    #[test]
    fn validation_only_exit_requires_the_marker_and_normal_specs_keep_minting() {
        let report_ready = TransitionContext {
            next_round: -1,
            report_ready: true,
            ..TransitionContext::default()
        };
        assert_eq!(
            legal_transition(
                ConsultKind::Spec,
                LifecyclePhase::Synthesize,
                LifecyclePhase::Done,
                report_ready,
            ),
            KindTransition::Illegal
        );
        assert_eq!(
            legal_transition(
                ConsultKind::Spec,
                LifecyclePhase::Synthesize,
                LifecyclePhase::MintPending,
                report_ready,
            ),
            KindTransition::Advance {
                phase: LifecyclePhase::MintPending,
                round: -1,
            }
        );
        for context in [
            TransitionContext {
                next_round: -1,
                validation_only: true,
                ..TransitionContext::default()
            },
            TransitionContext {
                next_round: 0,
                report_ready: true,
                validation_only: true,
                ..TransitionContext::default()
            },
        ] {
            assert_eq!(
                legal_transition(
                    ConsultKind::Spec,
                    LifecyclePhase::Synthesize,
                    LifecyclePhase::Done,
                    context,
                ),
                KindTransition::Illegal
            );
        }
    }

    #[test]
    fn spec_never_enters_acquisition_phases() {
        for (phase, next_phase) in [
            (LifecyclePhase::Clarify, LifecyclePhase::Acquire),
            (LifecyclePhase::Acquire, LifecyclePhase::Provision),
            (LifecyclePhase::Provision, LifecyclePhase::Fanout),
        ] {
            assert_eq!(
                legal_transition(
                    ConsultKind::Spec,
                    phase,
                    next_phase,
                    TransitionContext {
                        classified: true,
                        evidence_closed: true,
                        ..TransitionContext::default()
                    },
                ),
                KindTransition::Illegal,
                "spec transition {phase:?} -> {next_phase:?} must remain unreachable",
            );
        }
    }

    #[test]
    fn canonical_attempt_table_allows_only_the_enumerated_edges() {
        let states = [
            LlmAttemptState::Prepared,
            LlmAttemptState::Sent,
            LlmAttemptState::Canceling,
            LlmAttemptState::Replied,
            LlmAttemptState::Failed,
            LlmAttemptState::Superseded,
            LlmAttemptState::Dead,
            LlmAttemptState::Canceled,
        ];
        let triggers = [
            AttemptTrigger::SendAcknowledged,
            AttemptTrigger::BeginCancellation,
            AttemptTrigger::ReplyAccepted,
            AttemptTrigger::ConfirmedTerminalNoOutput,
            AttemptTrigger::GraceExpiredWithoutProof,
            AttemptTrigger::CancelingGraceReaped,
            AttemptTrigger::SuccessorInserted,
            AttemptTrigger::ParentTerminal,
            AttemptTrigger::ParentParked,
        ];
        let legal = states
            .into_iter()
            .flat_map(|state| triggers.into_iter().map(move |trigger| (state, trigger)))
            .filter(|(state, trigger)| {
                matches!(
                    llm_attempt_transition(*state, *trigger),
                    AttemptTransition::Advance(_)
                )
            })
            .count();
        // The enumerated edges: Prepared->{Sent,Failed(SendRejected),Canceling},
        // Sent->{Replied,Canceling,Failed,Dead},
        // Canceling->{Replied,Failed,Dead,Superseded(grace reap),
        // Canceled(ParentTerminal/ParentParked)}, and {Failed,Dead}->Superseded (a rerouted
        // successor supersedes either terminal shape). Canceled has no outgoing edges.
        assert_eq!(legal, 12);
    }

    proptest! {
        #[test]
        fn role_transition_property_allows_only_births_and_parent_promotion(
            current_index in 0_usize..4,
            next_index in 0_usize..3,
            current_phase_index in 0_usize..5,
            next_phase_index in 0_usize..4,
        ) {
            let roles = [
                ConsultRole::Standalone,
                ConsultRole::PartitionParent,
                ConsultRole::PartitionChild,
            ];
            let phases = [
                LifecyclePhase::Classify,
                LifecyclePhase::Gather,
                LifecyclePhase::Plan,
                LifecyclePhase::AwaitChildren,
            ];
            let current = (current_index < roles.len()).then(|| roles[current_index]);
            let current_phase = (current_phase_index < phases.len()).then(|| phases[current_phase_index]);
            let next = roles[next_index];
            let next_phase = phases[next_phase_index];
            let expected = matches!(
                (current, next, current_phase, next_phase),
                (None, ConsultRole::Standalone, None, LifecyclePhase::Classify)
                    | (None, ConsultRole::PartitionChild, None, LifecyclePhase::Gather)
                    | (
                        Some(ConsultRole::Standalone),
                        ConsultRole::PartitionParent,
                        Some(LifecyclePhase::Classify),
                        LifecyclePhase::Plan,
                    )
            ) || matches!(
                (current, current_phase),
                (Some(current), Some(_)) if current == next
            );
            prop_assert_eq!(
                legal_role_transition(current, next, current_phase, next_phase),
                expected
            );
        }
    }

    #[test]
    fn partition_parent_phase_edges_are_legal() {
        assert!(matches!(
            consult_transition(ConsultPhase::Plan, -1, ConsultPhase::AwaitChildren, -1),
            ConsultTransition::Advance { .. }
        ));
        assert!(matches!(
            consult_transition(
                ConsultPhase::AwaitChildren,
                -1,
                ConsultPhase::Synthesize,
                -1
            ),
            ConsultTransition::Advance { .. }
        ));
        assert!(matches!(
            consult_transition(ConsultPhase::Plan, -1, ConsultPhase::Failed, -1),
            ConsultTransition::Advance { .. }
        ));
        assert!(matches!(
            consult_transition(ConsultPhase::AwaitChildren, -1, ConsultPhase::Failed, -1),
            ConsultTransition::Advance { .. }
        ));
        assert!(matches!(
            consult_transition(ConsultPhase::Plan, -1, ConsultPhase::Gather, -1),
            ConsultTransition::Illegal
        ));
    }

    #[test]
    fn active_attempt_cannot_be_superseded() {
        // Failed AND Dead are supersedable (the reroute machinery inserts a successor
        // over either terminal shape); active states never are.
        for state in [
            LlmAttemptState::Prepared,
            LlmAttemptState::Sent,
            LlmAttemptState::Canceling,
        ] {
            assert_eq!(
                llm_attempt_transition(state, AttemptTrigger::SuccessorInserted),
                AttemptTransition::Illegal
            );
        }
        for state in [LlmAttemptState::Failed, LlmAttemptState::Dead] {
            assert!(matches!(
                llm_attempt_transition(state, AttemptTrigger::SuccessorInserted),
                AttemptTransition::Advance(LlmAttemptState::Superseded)
            ));
        }
    }
}
