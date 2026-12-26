//! The evidence text that every seat prepared in one visit reads.

use std::sync::OnceLock;

use crate::gather_evidence::runtime::{append_evidence_drift_context, EvidenceDriftContext};
use prefrontal_core::evidence::render::MemberViewParts;

/// Both forms of the evidence text, each rendered when the first seat needs it.
/// All seats of a visit read the same frozen units at the same watermarks. Only the
/// notice about a moved ref can differ, so each seat adds its own to a copy.
#[derive(Default)]
pub(super) struct SharedEvidence {
    full: OnceLock<MemberViewParts>,
    increment: OnceLock<MemberViewParts>,
}

impl SharedEvidence {
    /// The whole current state, as a seat's first round (or a rebuild) shows it.
    pub(super) fn full(
        &self,
        render: impl FnOnce() -> MemberViewParts,
        drift: Option<&EvidenceDriftContext>,
    ) -> MemberViewParts {
        let mut view = self.full.get_or_init(render).clone();
        append_evidence_drift_context(&mut view.package, drift);
        view
    }

    /// Only what this round adds to the seat's previous prompt.
    pub(super) fn increment(
        &self,
        render: impl FnOnce() -> MemberViewParts,
        drift: Option<&EvidenceDriftContext>,
    ) -> MemberViewParts {
        let mut view = self.increment.get_or_init(render).clone();
        append_evidence_drift_context(&mut view.package, drift);
        view.package = view.package.trim_start_matches('\n').to_string();
        view
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    /// The text a seat got when it rendered the evidence for itself.
    fn rendered_alone(
        mut view: MemberViewParts,
        drift: Option<&EvidenceDriftContext>,
        trim: bool,
    ) -> MemberViewParts {
        append_evidence_drift_context(&mut view.package, drift);
        if trim {
            view.package = view.package.trim_start_matches('\n').to_string();
        }
        view
    }

    #[test]
    fn six_seats_render_each_form_once_and_keep_their_own_drift_notice() {
        let drift = |head: &str| EvidenceDriftContext {
            line: format!("review now {head}"),
            instruction: None,
        };
        // The ref can move, and move back, between two seats of one visit.
        let seats = [
            None,
            Some(drift("b")),
            Some(drift("c")),
            None,
            Some(drift("b")),
            None,
        ];
        // An increment without new units is empty, and then starts with the notice.
        for increment_package in ["", "### Increment through ev-2\n"] {
            let view = |package: &str| MemberViewParts {
                package: package.into(),
                correction_digest: "digest\n".into(),
            };
            let renders = Cell::new((0, 0));
            let shared = SharedEvidence::default();
            for seat in &seats {
                let full = shared.full(
                    || {
                        renders.set((renders.get().0 + 1, renders.get().1));
                        view("## Current Snapshot\n")
                    },
                    seat.as_ref(),
                );
                let increment = shared.increment(
                    || {
                        renders.set((renders.get().0, renders.get().1 + 1));
                        view(increment_package)
                    },
                    seat.as_ref(),
                );
                assert_eq!(
                    full,
                    rendered_alone(view("## Current Snapshot\n"), seat.as_ref(), false)
                );
                assert_eq!(
                    increment,
                    rendered_alone(view(increment_package), seat.as_ref(), true)
                );
            }
            assert_eq!(renders.get(), (1, 1));
        }
    }
}
