//! Compile-fail probe for the consult private-state boundary.

use super::Consult;

#[cfg(compile_fail_probe_consult)]
fn consult_state_cannot_escape_its_owner(consult: &Consult) {
    let _private_state = &consult.consult_kicks;
}
