//! Compile-fail probe for the wake/external-events private-state boundary.

use super::WakeExternalEvents;

#[allow(unexpected_cfgs)]
#[cfg(compile_fail_probe_wake_external_events)]
fn wake_external_events_state_cannot_escape_its_owner(component: &WakeExternalEvents) {
    let _private_state = &component.next_recovery_at;
}
