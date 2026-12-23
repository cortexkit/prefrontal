use std::collections::BTreeSet;

use prefrontal_core::harness::{
    AbortActor, CompletedStop, FailureClass, HarnessRunObservation, ProjectionFold,
    ProjectionObservation, PublicEvent, SessionEndKind, TurnOutcome, UndeterminedReason,
};
use prefrontal_core::manager::{CanonicalStatus, StopReason, TerminalKind};

fn turn_ended(outcome: TurnOutcome) -> PublicEvent {
    PublicEvent::TurnEnded { outcome }
}

fn undetermined(reason: UndeterminedReason) -> PublicEvent {
    turn_ended(TurnOutcome::Undetermined { reason })
}

fn active_fold() -> ProjectionFold {
    let mut fold = ProjectionFold::new();
    assert_eq!(
        fold.observe(ProjectionObservation::Status(CanonicalStatus::Active)),
        vec![PublicEvent::TurnStarted]
    );
    fold
}

fn idle_fold() -> ProjectionFold {
    let mut fold = ProjectionFold::new();
    assert!(fold
        .observe(ProjectionObservation::Status(CanonicalStatus::Idle))
        .is_empty());
    fold
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum StatusClass {
    Active,
    Idle,
    Terminal,
}

fn status_class(status: CanonicalStatus) -> StatusClass {
    match status {
        // The projection folds a parked run as an open turn, exactly like an active one.
        CanonicalStatus::Active | CanonicalStatus::Waiting { .. } => StatusClass::Active,
        CanonicalStatus::Idle => StatusClass::Idle,
        CanonicalStatus::Terminal { .. } => StatusClass::Terminal,
    }
}

fn canonical_status(class: StatusClass) -> CanonicalStatus {
    match class {
        StatusClass::Active => CanonicalStatus::Active,
        StatusClass::Idle => CanonicalStatus::Idle,
        StatusClass::Terminal => CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed,
        },
    }
}

#[test]
fn canonical_status_transition_table_is_closed_and_complete() {
    struct Row {
        from: StatusClass,
        to: StatusClass,
        resulting_status: StatusClass,
        expected: Vec<PublicEvent>,
    }

    let rows = vec![
        Row {
            from: StatusClass::Active,
            to: StatusClass::Active,
            resulting_status: StatusClass::Active,
            expected: vec![],
        },
        Row {
            from: StatusClass::Active,
            to: StatusClass::Idle,
            resulting_status: StatusClass::Idle,
            expected: vec![undetermined(UndeterminedReason::SourceLost)],
        },
        Row {
            from: StatusClass::Active,
            to: StatusClass::Terminal,
            resulting_status: StatusClass::Terminal,
            expected: vec![
                undetermined(UndeterminedReason::HarnessGap),
                PublicEvent::SessionEnded {
                    kind: SessionEndKind::Crashed,
                },
            ],
        },
        Row {
            from: StatusClass::Idle,
            to: StatusClass::Active,
            resulting_status: StatusClass::Active,
            expected: vec![PublicEvent::TurnStarted],
        },
        Row {
            from: StatusClass::Idle,
            to: StatusClass::Idle,
            resulting_status: StatusClass::Idle,
            expected: vec![],
        },
        Row {
            from: StatusClass::Idle,
            to: StatusClass::Terminal,
            resulting_status: StatusClass::Terminal,
            expected: vec![PublicEvent::SessionEnded {
                kind: SessionEndKind::Crashed,
            }],
        },
        Row {
            from: StatusClass::Terminal,
            to: StatusClass::Active,
            resulting_status: StatusClass::Terminal,
            expected: vec![],
        },
        Row {
            from: StatusClass::Terminal,
            to: StatusClass::Idle,
            resulting_status: StatusClass::Terminal,
            expected: vec![],
        },
        Row {
            from: StatusClass::Terminal,
            to: StatusClass::Terminal,
            resulting_status: StatusClass::Terminal,
            expected: vec![],
        },
    ];

    let mut seen = BTreeSet::new();
    for row in rows {
        let mut fold = ProjectionFold::new();
        let _ = fold.observe(ProjectionObservation::Status(canonical_status(row.from)));

        let events = fold.observe(ProjectionObservation::Status(canonical_status(row.to)));

        assert_eq!(events, row.expected, "{:?} -> {:?}", row.from, row.to);
        assert_eq!(
            fold.status().map(status_class),
            Some(row.resulting_status),
            "{:?} -> {:?} resulting status",
            row.from,
            row.to
        );
        assert!(seen.insert((row.from, row.to)), "duplicate transition row");
    }

    let expected_census = [
        StatusClass::Active,
        StatusClass::Idle,
        StatusClass::Terminal,
    ]
    .into_iter()
    .flat_map(|from| {
        [
            StatusClass::Active,
            StatusClass::Idle,
            StatusClass::Terminal,
        ]
        .into_iter()
        .map(move |to| (from, to))
    })
    .collect();
    assert_eq!(seen, expected_census);
}

fn lineage_variant(state: HarnessRunObservation) -> &'static str {
    match state {
        HarnessRunObservation::Idle => "idle",
        HarnessRunObservation::Active => "active",
        HarnessRunObservation::Paused => "paused",
        HarnessRunObservation::Interrupted => "interrupted",
        HarnessRunObservation::Completed => "completed",
        HarnessRunObservation::MaxSteps => "max_steps",
        HarnessRunObservation::Cancelled => "cancelled",
        HarnessRunObservation::Error => "error",
        HarnessRunObservation::TransformUnavailable => "transform_unavailable",
        HarnessRunObservation::Unknown => "unknown",
    }
}

#[test]
fn lineage_status_and_outcome_table_is_closed_and_complete() {
    struct Row {
        state: HarnessRunObservation,
        starts_active: bool,
        resulting_status: CanonicalStatus,
        expected: PublicEvent,
    }

    let rows = [
        Row {
            state: HarnessRunObservation::Idle,
            starts_active: true,
            resulting_status: CanonicalStatus::Idle,
            expected: undetermined(UndeterminedReason::SourceLost),
        },
        Row {
            state: HarnessRunObservation::Active,
            starts_active: false,
            resulting_status: CanonicalStatus::Active,
            expected: PublicEvent::TurnStarted,
        },
        Row {
            state: HarnessRunObservation::Paused,
            starts_active: false,
            resulting_status: CanonicalStatus::Active,
            expected: PublicEvent::TurnStarted,
        },
        Row {
            // Broca stopped the run on an ambiguous tool dispatch: no caller aborted it, and
            // whether the tool's effect happened is unknown.
            state: HarnessRunObservation::Interrupted,
            starts_active: true,
            resulting_status: CanonicalStatus::Idle,
            expected: undetermined(UndeterminedReason::HarnessGap),
        },
        Row {
            state: HarnessRunObservation::Completed,
            starts_active: true,
            resulting_status: CanonicalStatus::Idle,
            expected: turn_ended(TurnOutcome::Completed {
                stop: CompletedStop::Natural,
            }),
        },
        Row {
            state: HarnessRunObservation::MaxSteps,
            starts_active: true,
            resulting_status: CanonicalStatus::Idle,
            expected: turn_ended(TurnOutcome::Completed {
                stop: CompletedStop::Length,
            }),
        },
        Row {
            state: HarnessRunObservation::Cancelled,
            starts_active: true,
            resulting_status: CanonicalStatus::Idle,
            expected: turn_ended(TurnOutcome::Aborted {
                by: AbortActor::Caller,
            }),
        },
        Row {
            state: HarnessRunObservation::Error,
            starts_active: true,
            resulting_status: CanonicalStatus::Idle,
            expected: turn_ended(TurnOutcome::Failed {
                class: FailureClass::Unknown,
            }),
        },
        Row {
            state: HarnessRunObservation::TransformUnavailable,
            starts_active: true,
            resulting_status: CanonicalStatus::Idle,
            expected: turn_ended(TurnOutcome::Failed {
                class: FailureClass::SubstrateUnavailable,
            }),
        },
        Row {
            state: HarnessRunObservation::Unknown,
            starts_active: true,
            resulting_status: CanonicalStatus::Idle,
            expected: undetermined(UndeterminedReason::SourceLost),
        },
    ];

    let mut census = BTreeSet::new();
    for row in rows {
        let mut fold = if row.starts_active {
            active_fold()
        } else {
            idle_fold()
        };

        let events = fold.observe(ProjectionObservation::Lineage(row.state));

        assert_eq!(events, vec![row.expected], "{}", lineage_variant(row.state));
        assert_eq!(
            fold.status(),
            Some(row.resulting_status),
            "{} status fold",
            lineage_variant(row.state)
        );
        assert!(census.insert(lineage_variant(row.state)));
    }

    assert_eq!(
        census,
        BTreeSet::from([
            "active",
            "cancelled",
            "completed",
            "error",
            "idle",
            "interrupted",
            "max_steps",
            "paused",
            "transform_unavailable",
            "unknown",
        ])
    );
}

#[test]
fn stop_reason_outcome_table_is_total() {
    let rows = [
        (
            StopReason::Stop,
            TurnOutcome::Completed {
                stop: CompletedStop::Natural,
            },
        ),
        (
            StopReason::Length,
            TurnOutcome::Completed {
                stop: CompletedStop::Length,
            },
        ),
        (
            StopReason::Aborted,
            TurnOutcome::Aborted {
                by: AbortActor::Caller,
            },
        ),
    ];

    for (stop_reason, outcome) in rows {
        let mut fold = active_fold();
        assert!(fold
            .observe(ProjectionObservation::TurnEnded { stop_reason })
            .is_empty());
        assert_eq!(
            fold.observe(ProjectionObservation::Status(CanonicalStatus::Idle)),
            vec![turn_ended(outcome)],
            "{stop_reason:?}"
        );
    }
}

#[test]
fn session_terminal_kind_table_is_total() {
    let rows = [
        (TerminalKind::Interrupted, SessionEndKind::Aborted),
        (TerminalKind::Deleted, SessionEndKind::Deleted),
        (TerminalKind::Crashed, SessionEndKind::Crashed),
    ];

    for (terminal_kind, public_kind) in rows {
        let mut fold = idle_fold();
        assert_eq!(
            fold.observe(ProjectionObservation::Status(CanonicalStatus::Terminal {
                kind: terminal_kind,
            })),
            vec![PublicEvent::SessionEnded { kind: public_kind }],
            "{terminal_kind:?}"
        );
    }
}

#[test]
fn open_turn_never_inherits_session_terminal_kind() {
    let rows = [
        TerminalKind::Interrupted,
        TerminalKind::Deleted,
        TerminalKind::Crashed,
    ];

    for kind in rows {
        let mut fold = active_fold();
        assert_eq!(
            fold.observe(ProjectionObservation::Status(CanonicalStatus::Terminal {
                kind,
            })),
            vec![
                undetermined(UndeterminedReason::HarnessGap),
                PublicEvent::SessionEnded {
                    kind: match kind {
                        TerminalKind::Interrupted => SessionEndKind::Aborted,
                        TerminalKind::Deleted => SessionEndKind::Deleted,
                        TerminalKind::Crashed => SessionEndKind::Crashed,
                    },
                },
            ],
            "{kind:?} must not fabricate turn evidence"
        );
    }
}

#[test]
fn duplicate_observations_project_nothing() {
    let mut fold = ProjectionFold::new();
    assert_eq!(
        fold.observe(ProjectionObservation::Status(CanonicalStatus::Active)),
        vec![PublicEvent::TurnStarted]
    );
    assert!(fold
        .observe(ProjectionObservation::Status(CanonicalStatus::Active))
        .is_empty());

    assert_eq!(
        fold.observe(ProjectionObservation::SessionCompacted),
        vec![PublicEvent::CompactionMarker]
    );
    assert!(fold
        .observe(ProjectionObservation::SessionCompacted)
        .is_empty());

    assert_eq!(
        fold.observe(ProjectionObservation::Status(CanonicalStatus::Idle)),
        vec![undetermined(UndeterminedReason::SourceLost)]
    );
    assert!(fold
        .observe(ProjectionObservation::Status(CanonicalStatus::Idle))
        .is_empty());

    assert_eq!(
        fold.observe(ProjectionObservation::Status(CanonicalStatus::Terminal {
            kind: TerminalKind::Deleted,
        })),
        vec![PublicEvent::SessionEnded {
            kind: SessionEndKind::Deleted,
        }]
    );
    assert!(fold
        .observe(ProjectionObservation::Status(CanonicalStatus::Terminal {
            kind: TerminalKind::Deleted,
        }))
        .is_empty());
}

#[test]
fn resync_closes_open_turns_undetermined_before_marker() {
    let mut fold = active_fold();
    assert!(fold
        .observe(ProjectionObservation::TurnEnded {
            stop_reason: StopReason::Stop,
        })
        .is_empty());

    assert_eq!(
        fold.observe(ProjectionObservation::Resync {
            from_generation: 7,
            to_generation: 8,
            snapshot: CanonicalStatus::Active,
        }),
        vec![
            undetermined(UndeterminedReason::SourceLost),
            PublicEvent::ResyncMarker {
                from_generation: 7,
                to_generation: 8,
            },
            PublicEvent::TurnStarted,
        ]
    );
    assert_eq!(fold.status(), Some(CanonicalStatus::Active));
}

#[test]
fn unknown_lineage_maps_undetermined_never_failure() {
    let mut fold = active_fold();
    let events = fold.observe(ProjectionObservation::UnknownLineage {
        source: "future_terminal_state".into(),
    });

    assert_eq!(
        events,
        vec![undetermined(UndeterminedReason::MappingUnversioned)]
    );
    assert!(events.iter().all(|event| !matches!(
        event,
        PublicEvent::TurnEnded {
            outcome: TurnOutcome::Failed { .. }
        }
    )));
}

#[test]
fn most_recent_terminal_evidence_in_the_current_turn_wins() {
    let mut fold = active_fold();
    assert!(fold
        .observe(ProjectionObservation::TurnEnded {
            stop_reason: StopReason::Length,
        })
        .is_empty());
    assert!(fold
        .observe(ProjectionObservation::TurnEnded {
            stop_reason: StopReason::Stop,
        })
        .is_empty());
    assert_eq!(
        fold.observe(ProjectionObservation::Status(CanonicalStatus::Idle)),
        vec![turn_ended(TurnOutcome::Completed {
            stop: CompletedStop::Natural,
        })]
    );

    assert_eq!(
        fold.observe(ProjectionObservation::Status(CanonicalStatus::Active)),
        vec![PublicEvent::TurnStarted]
    );
    assert_eq!(
        fold.observe(ProjectionObservation::Status(CanonicalStatus::Idle)),
        vec![undetermined(UndeterminedReason::SourceLost)]
    );
}

#[test]
fn passthrough_projection_respects_lifecycle_guards() {
    let mut fold = idle_fold();
    let error = ProjectionObservation::SessionError {
        name: "ProviderNotice".into(),
        message: "retrying".into(),
    };
    assert_eq!(
        fold.observe(error.clone()),
        vec![PublicEvent::TurnError {
            name: "ProviderNotice".into(),
            message: "retrying".into(),
        }]
    );
    assert_eq!(fold.status(), Some(CanonicalStatus::Idle));

    let delta = ProjectionObservation::PartDelta {
        message_id: "message-1".into(),
        part_id: "part-1".into(),
        field: "text".into(),
        delta: "hello".into(),
    };
    assert!(fold.observe(delta.clone()).is_empty());
    assert_eq!(
        fold.observe(ProjectionObservation::Status(CanonicalStatus::Active)),
        vec![PublicEvent::TurnStarted]
    );
    assert_eq!(
        fold.observe(delta),
        vec![PublicEvent::PartDelta {
            message_id: "message-1".into(),
            part_id: "part-1".into(),
            field: "text".into(),
            delta: "hello".into(),
        }]
    );

    assert_eq!(
        fold.observe(ProjectionObservation::Status(CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed,
        })),
        vec![
            undetermined(UndeterminedReason::HarnessGap),
            PublicEvent::SessionEnded {
                kind: SessionEndKind::Crashed,
            },
        ]
    );
    assert!(fold.observe(error).is_empty());
}

#[test]
fn unknown_baseline_starts_a_turn_only_when_active() {
    let mut idle = ProjectionFold::new();
    assert!(idle
        .observe(ProjectionObservation::Status(CanonicalStatus::Idle))
        .is_empty());

    let mut active = ProjectionFold::new();
    assert_eq!(
        active.observe(ProjectionObservation::Status(CanonicalStatus::Active)),
        vec![PublicEvent::TurnStarted]
    );

    let mut terminal = ProjectionFold::new();
    assert!(terminal
        .observe(ProjectionObservation::Status(CanonicalStatus::Terminal {
            kind: TerminalKind::Deleted,
        }))
        .is_empty());
}
