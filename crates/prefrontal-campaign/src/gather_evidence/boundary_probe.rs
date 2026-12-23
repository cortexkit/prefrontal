//! Compile-fail probe for the gather/evidence private-state boundary.

use super::GatherEvidence;

#[cfg(compile_fail_probe_gather_evidence)]
fn gather_evidence_state_cannot_escape_its_owner(component: &GatherEvidence) {
    let _private_state = &component.active_evidence_gathers;
}
