use std::time::Duration;

/// How long a lookup waits until this computer's installed worker roles have been read. A new one
/// is refused soon, because its caller can simply ask again. One that goes on after a restart has
/// steps behind it that a refusal would throw away, and right after a start the first read can
/// take much longer than usual.
pub(super) fn role_wait(goes_on_after_a_restart: bool) -> Duration {
    if goes_on_after_a_restart {
        Duration::from_secs(10 * 60)
    } else {
        crate::catalog_consumer::LOAD_BUDGET
    }
}
