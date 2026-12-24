//! Role identifier validation.
//!
//! Enforces the character set `[a-z0-9._]` before any path join, ensuring no `<lane>`
//! placeholder, traversal, or hyphenated seat name can reach a filesystem path.

/// Validate a role identifier.
///
/// Role ids must consist strictly of characters in `[a-z0-9._]`.
/// Any role id outside this set is rejected immediately without path construction.
pub fn is_valid_role_id(role: &str) -> bool {
    let bytes = role.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    // Cannot be "." or ".." or contain ".."
    if role == "." || role == ".." || role.contains("..") {
        return false;
    }
    // Characters must be strictly within [a-z0-9._]
    bytes
        .iter()
        .all(|&b| (b >= b'a' && b <= b'z') || (b >= b'0' && b <= b'9') || b == b'.' || b == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_valid_and_invalid_role_ids() {
        assert!(is_valid_role_id("spec.aggregator"));
        assert!(is_valid_role_id("spec.member"));
        assert!(is_valid_role_id("mason"));
        assert!(is_valid_role_id("explore"));
        assert!(is_valid_role_id("role_1"));
        assert!(is_valid_role_id("role.v2"));
        assert!(is_valid_role_id("a"));
        assert!(is_valid_role_id("z0.9_test"));

        // Hyphenated name is NOT allowed:
        assert!(!is_valid_role_id("spec-aggregator"));
        assert!(!is_valid_role_id("<lane>"));
        assert!(!is_valid_role_id("<role>"));
        assert!(!is_valid_role_id("lane>"));
        assert!(!is_valid_role_id("<lane"));
        assert!(!is_valid_role_id("../escape"));
        assert!(!is_valid_role_id("../../etc/passwd"));
        assert!(!is_valid_role_id("sub/dir"));
        assert!(!is_valid_role_id("sub\\dir"));
        assert!(!is_valid_role_id("ROLE"));
        assert!(!is_valid_role_id("spec Aggregator"));
        assert!(!is_valid_role_id("role#1"));
        assert!(!is_valid_role_id("role?query"));
        assert!(!is_valid_role_id(""));
        assert!(!is_valid_role_id("."));
        assert!(!is_valid_role_id(".."));
        assert!(!is_valid_role_id("role..path"));
    }
}
