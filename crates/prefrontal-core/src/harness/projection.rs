//! Pure projection from harness observations to the closed public event vocabulary.

use crate::manager::{CanonicalStatus, StopReason, TerminalKind};

use super::{
    AbortActor, CompletedStop, FailureClass, HarnessRunObservation, PublicEvent, SessionEndKind,
    TurnOutcome, UndeterminedReason,
};

/// An observation that can change a session's public projection or pass through as a public event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectionObservation {
    /// A canonical status used to update the projection's current lifecycle state.
    Status(CanonicalStatus),
    /// Evidence that a turn ended; a status observation determines the lifecycle transition.
    TurnEnded {
        stop_reason: StopReason,
    },
    /// A typed state read from the broca lineage.
    Lineage(HarnessRunObservation),
    /// A source lineage string not recognized by this version of the projection.
    UnknownLineage {
        source: String,
    },
    SessionCompacted,
    SessionError {
        name: String,
        message: String,
    },
    PartDelta {
        message_id: String,
        part_id: String,
        field: String,
        delta: String,
    },
    /// A continuity break followed by an authoritative canonical status snapshot.
    Resync {
        from_generation: u64,
        to_generation: u64,
        snapshot: CanonicalStatus,
    },
}

/// Per-session state for the public projection.
///
/// Callers must supply observations in source order. The fold performs no I/O and reads no clock.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProjectionFold {
    status: Option<CanonicalStatus>,
    latest_outcome: Option<TurnOutcome>,
    compaction_seen_in_status_fold: bool,
}

impl ProjectionFold {
    pub fn new() -> Self {
        Self::default()
    }

    /// The most recently folded status, or `None` before any status has been folded.
    pub fn status(&self) -> Option<CanonicalStatus> {
        self.status
    }

    /// Fold one observation and return only the public events caused by that observation.
    pub fn observe(&mut self, observation: ProjectionObservation) -> Vec<PublicEvent> {
        match observation {
            ProjectionObservation::Status(status) => self.project_status(status),
            ProjectionObservation::TurnEnded { stop_reason } => {
                self.remember_outcome(stop_reason_outcome(stop_reason));
                Vec::new()
            }
            ProjectionObservation::Lineage(state) => self.project_lineage(state),
            ProjectionObservation::UnknownLineage { .. } => {
                self.project_terminal_lineage(TurnOutcome::Undetermined {
                    reason: UndeterminedReason::MappingUnversioned,
                })
            }
            ProjectionObservation::SessionCompacted => {
                if self.status_is_terminal() || self.compaction_seen_in_status_fold {
                    Vec::new()
                } else {
                    self.compaction_seen_in_status_fold = true;
                    vec![PublicEvent::CompactionMarker]
                }
            }
            ProjectionObservation::SessionError { name, message } => {
                if self.status_is_terminal() {
                    Vec::new()
                } else {
                    vec![PublicEvent::TurnError { name, message }]
                }
            }
            ProjectionObservation::PartDelta {
                message_id,
                part_id,
                field,
                delta,
            } => {
                if self.status == Some(CanonicalStatus::Active) {
                    vec![PublicEvent::PartDelta {
                        message_id,
                        part_id,
                        field,
                        delta,
                    }]
                } else {
                    Vec::new()
                }
            }
            ProjectionObservation::Resync {
                from_generation,
                to_generation,
                snapshot,
            } => self.project_resync(from_generation, to_generation, snapshot),
        }
    }

    fn project_lineage(&mut self, state: HarnessRunObservation) -> Vec<PublicEvent> {
        match state {
            HarnessRunObservation::Idle => self.project_status(CanonicalStatus::Idle),
            HarnessRunObservation::Active | HarnessRunObservation::Paused => {
                self.project_status(CanonicalStatus::Active)
            }
            HarnessRunObservation::Completed => {
                self.project_terminal_lineage(TurnOutcome::Completed {
                    stop: CompletedStop::Natural,
                })
            }
            HarnessRunObservation::MaxSteps => {
                self.project_terminal_lineage(TurnOutcome::Completed {
                    stop: CompletedStop::Length,
                })
            }
            HarnessRunObservation::Cancelled => {
                self.project_terminal_lineage(TurnOutcome::Aborted {
                    by: AbortActor::Caller,
                })
            }
            // Broca stopped the run because a tool dispatch came back ambiguous: nobody
            // aborted it and it did not fail, and whether the tool's effect happened is not
            // known to the harness.
            HarnessRunObservation::Interrupted => {
                self.project_terminal_lineage(TurnOutcome::Undetermined {
                    reason: UndeterminedReason::HarnessGap,
                })
            }
            // The substrate holds no record of the run: its outcome was lost at the source.
            HarnessRunObservation::Unknown => {
                self.project_terminal_lineage(TurnOutcome::Undetermined {
                    reason: UndeterminedReason::SourceLost,
                })
            }
            HarnessRunObservation::Error => self.project_terminal_lineage(TurnOutcome::Failed {
                class: FailureClass::Unknown,
            }),
            HarnessRunObservation::TransformUnavailable => {
                self.project_terminal_lineage(TurnOutcome::Failed {
                    class: FailureClass::SubstrateUnavailable,
                })
            }
        }
    }

    fn project_terminal_lineage(&mut self, outcome: TurnOutcome) -> Vec<PublicEvent> {
        self.remember_outcome(outcome);
        self.project_status(CanonicalStatus::Idle)
    }

    fn project_status(&mut self, next: CanonicalStatus) -> Vec<PublicEvent> {
        // The public turn vocabulary has no parked state: a waiting run's turn is still open
        // (it resumes under the same run), so it projects exactly as an active one did before
        // the lifecycle learned to tell them apart.
        let next = match next {
            CanonicalStatus::Waiting { .. } => CanonicalStatus::Active,
            other => other,
        };
        if matches!(self.status, Some(CanonicalStatus::Terminal { .. })) {
            return Vec::new();
        }

        let previous = self.status;
        if previous == Some(next) {
            return Vec::new();
        }

        self.status = Some(next);
        self.compaction_seen_in_status_fold = false;

        match (previous, next) {
            (None | Some(CanonicalStatus::Idle), CanonicalStatus::Active) => {
                self.latest_outcome = None;
                vec![PublicEvent::TurnStarted]
            }
            (Some(CanonicalStatus::Active), CanonicalStatus::Idle) => {
                vec![self.end_turn(UndeterminedReason::SourceLost)]
            }
            (Some(CanonicalStatus::Active), CanonicalStatus::Terminal { kind }) => vec![
                self.end_turn(UndeterminedReason::HarnessGap),
                PublicEvent::SessionEnded {
                    kind: session_end_kind(kind),
                },
            ],
            (Some(CanonicalStatus::Idle), CanonicalStatus::Terminal { kind }) => {
                self.latest_outcome = None;
                vec![PublicEvent::SessionEnded {
                    kind: session_end_kind(kind),
                }]
            }
            (None, CanonicalStatus::Idle | CanonicalStatus::Terminal { .. }) => {
                self.latest_outcome = None;
                Vec::new()
            }
            (Some(CanonicalStatus::Active), CanonicalStatus::Active)
            | (Some(CanonicalStatus::Idle), CanonicalStatus::Idle)
            | (Some(CanonicalStatus::Terminal { .. }), _) => Vec::new(),
            // Normalized to Active above, so the fold never stores or receives a waiting status.
            (_, CanonicalStatus::Waiting { .. }) | (Some(CanonicalStatus::Waiting { .. }), _) => {
                Vec::new()
            }
        }
    }

    fn project_resync(
        &mut self,
        from_generation: u64,
        to_generation: u64,
        snapshot: CanonicalStatus,
    ) -> Vec<PublicEvent> {
        let mut events = Vec::new();
        if self.status == Some(CanonicalStatus::Active) {
            self.latest_outcome = None;
            events.push(self.end_turn(UndeterminedReason::SourceLost));
        }

        events.push(PublicEvent::ResyncMarker {
            from_generation,
            to_generation,
        });

        self.status = None;
        self.latest_outcome = None;
        self.compaction_seen_in_status_fold = false;
        events.extend(self.project_status(snapshot));
        events
    }

    fn remember_outcome(&mut self, outcome: TurnOutcome) {
        if self.status == Some(CanonicalStatus::Active) {
            self.latest_outcome = Some(outcome);
        }
    }

    fn end_turn(&mut self, missing_reason: UndeterminedReason) -> PublicEvent {
        let outcome = self
            .latest_outcome
            .take()
            .unwrap_or(TurnOutcome::Undetermined {
                reason: missing_reason,
            });
        PublicEvent::TurnEnded { outcome }
    }

    fn status_is_terminal(&self) -> bool {
        matches!(self.status, Some(CanonicalStatus::Terminal { .. }))
    }
}

fn stop_reason_outcome(stop_reason: StopReason) -> TurnOutcome {
    match stop_reason {
        StopReason::Stop => TurnOutcome::Completed {
            stop: CompletedStop::Natural,
        },
        StopReason::Length => TurnOutcome::Completed {
            stop: CompletedStop::Length,
        },
        StopReason::Aborted => TurnOutcome::Aborted {
            by: AbortActor::Caller,
        },
    }
}

fn session_end_kind(kind: TerminalKind) -> SessionEndKind {
    match kind {
        TerminalKind::Interrupted => SessionEndKind::Aborted,
        TerminalKind::Deleted => SessionEndKind::Deleted,
        TerminalKind::Crashed => SessionEndKind::Crashed,
    }
}
