//! Compile-fail probe for the specification private-state boundary.

use super::Spec;

#[cfg(compile_fail_probe_spec)]
fn spec_state_cannot_escape_its_owner(spec: &Spec) {
    let _private_state = &spec.spec_dispatch_reprobes;
}
