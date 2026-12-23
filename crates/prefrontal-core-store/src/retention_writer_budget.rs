use std::time::{Duration, Instant};

pub(crate) const WRITE_BUDGET: Duration = Duration::from_millis(25);

/// Stop between candidates, leaving time for an in-flight mutation and commit.
/// Try at least one candidate so the pass still progresses after a slow transaction start.
pub(crate) fn apply_prefix<T>(
    candidates: &[T],
    deadline: Instant,
    apply: impl FnMut(&T) -> rusqlite::Result<usize>,
) -> rusqlite::Result<(usize, usize)> {
    apply_prefix_until(candidates, || Instant::now() >= deadline, apply)
}

pub(crate) fn apply_prefix_until<T>(
    candidates: &[T],
    mut expired: impl FnMut() -> bool,
    mut apply: impl FnMut(&T) -> rusqlite::Result<usize>,
) -> rusqlite::Result<(usize, usize)> {
    let mut changed = 0;
    let mut consumed = 0;
    for candidate in candidates {
        if consumed != 0 && expired() {
            break;
        }
        changed += apply(candidate)?;
        consumed += 1;
    }
    Ok((changed, consumed))
}
