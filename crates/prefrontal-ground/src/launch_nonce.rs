//! This process's launch nonce, the secret that admits core's connections to
//! the daemon as `reserved:prefrontal-core`.
//!
//! The daemon hands the nonce over on an inherited pipe (and, while modules
//! move over, also in `SUBC_LAUNCH_NONCE`). `subc_os::launch_nonce()` reads
//! that pipe once, closes it and caches the answer for the life of the
//! process. Every reader in the process has to go through that one accessor:
//! once the pipe is closed its descriptor number is handed to the next socket
//! or file the process opens, so a second, independent reader would read and
//! close something unrelated. The HELLO inside subc-client-rs uses the
//! accessor; each route core opens with its reserved identity comes through
//! the functions here.

/// The nonce, or `Ok(None)` when this process was not launched with one. A
/// blank value counts as absent. An error means the daemon named a descriptor
/// that could not be read, which is also what a process spawned by a module
/// sees: it inherits the variable naming the pipe but not the pipe itself.
pub fn launch_nonce_value() -> Result<Option<String>, subc_os::LaunchNonceError> {
    Ok(subc_os::launch_nonce()?
        .map(|nonce| nonce.value().to_owned())
        .filter(|value| !value.trim().is_empty()))
}

/// The nonce, or a sentence saying why there is none, for a caller that must
/// not open its route without it.
pub fn required_launch_nonce() -> Result<String, String> {
    describe_nonce_read(launch_nonce_value())
}

fn describe_nonce_read(
    read: Result<Option<String>, subc_os::LaunchNonceError>,
) -> Result<String, String> {
    match read {
        Ok(Some(nonce)) => Ok(nonce),
        Ok(None) => Err("launch nonce is absent".to_string()),
        Err(error) => Err(format!("launch nonce could not be read: {error}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_or_unreadable_nonce_is_described_by_name() {
        assert_eq!(
            describe_nonce_read(Ok(Some("nonce".to_string()))),
            Ok("nonce".to_string())
        );
        assert_eq!(
            describe_nonce_read(Ok(None)),
            Err("launch nonce is absent".to_string())
        );
        let unreadable = describe_nonce_read(Err(subc_os::LaunchNonceError::NotAPipe { fd: 3 }))
            .expect_err("an unreadable descriptor is not a nonce");
        assert!(
            unreadable.starts_with("launch nonce could not be read: ")
                && unreadable.contains("descriptor 3"),
            "{unreadable}"
        );
    }
}
