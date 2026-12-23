mod native;

// The legacy lifecycle tests exercise POSIX flock, shell fixtures, modes and signals.
#[cfg(unix)]
mod wrapper;
