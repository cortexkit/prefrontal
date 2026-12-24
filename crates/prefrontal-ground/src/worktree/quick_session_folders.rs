use std::{io, path::Path};

use super::hydration_fs::{self, Root};

pub const DIR: &str = "quick-sessions";

pub fn valid_id(id: &str) -> bool {
    id.starts_with("qs_")
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub fn remove(root: &Path, id: &str) -> io::Result<()> {
    if !valid_id(id) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid quick session id",
        ));
    }
    // Keep an open handle to each ancestor below the trusted root so swapping a
    // directory for a symlink during cleanup cannot redirect the recursive walk.
    let path = Path::new(DIR).join(id);
    match Root::open(root) {
        Ok(root) => hydration_fs::remove_real_directory(&root, &path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}
