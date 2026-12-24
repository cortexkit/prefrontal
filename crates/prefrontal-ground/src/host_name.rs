//! The system's own name for this computer.

/// Without its network domain. `None` when the system gives none.
pub fn host_name() -> Option<String> {
    let name = system_name()?;
    let name = name.split('.').next().unwrap_or_default().trim();
    (!name.is_empty()).then(|| name.to_owned())
}

#[cfg(windows)]
fn system_name() -> Option<String> {
    std::env::var("COMPUTERNAME").ok()
}

#[cfg(unix)]
fn system_name() -> Option<String> {
    let mut bytes = [0_u8; 256];
    // SAFETY: the buffer is writable for the length passed with it.
    if unsafe { libc::gethostname(bytes.as_mut_ptr().cast(), bytes.len()) } != 0 {
        return None;
    }
    let name = std::ffi::CStr::from_bytes_until_nul(&bytes).ok()?;
    Some(name.to_str().ok()?.to_owned())
}

#[cfg(test)]
mod tests {
    #[test]
    fn this_computer_has_a_name_without_a_domain() {
        let name = super::host_name().expect("the test computer has a name");
        assert!(!name.is_empty() && !name.contains('.'), "{name}");
    }
}
