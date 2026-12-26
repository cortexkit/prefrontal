//! What a launch notes about each file it copied, to tell later whether the main checkout still
//! holds that version. A record is the SHA-256 of the contents. For a script `:x` or `:-` follows,
//! whether its owner could execute it. A record without this part was made before scripts had it,
//! or on Windows, and says nothing about the bit.

use super::content_hash;

pub(super) fn launch_record(hash: &str, executable: Option<bool>) -> String {
    match executable {
        Some(true) => format!("{hash}:x"),
        Some(false) => format!("{hash}:-"),
        None => hash.to_string(),
    }
}

pub(super) fn is_launch_version(record: &str, bytes: &[u8], executable: bool) -> bool {
    let (hash, recorded) = match record.split_once(':') {
        Some((hash, mode)) => (hash, Some(mode == "x")),
        None => (record, None),
    };
    recorded.is_none_or(|recorded| recorded == executable) && content_hash(bytes) == hash
}
