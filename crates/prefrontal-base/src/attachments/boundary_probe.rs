//! Compile-fail probe for the attachments private-state boundary.

use super::Attachments;

#[allow(unexpected_cfgs)]
#[cfg(compile_fail_probe_attachments)]
fn attachments_state_cannot_escape_its_owner(component: &Attachments) {
    let _private_state = &component.upload_locks;
}
