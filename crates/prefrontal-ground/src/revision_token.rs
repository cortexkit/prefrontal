//! Shared lexical shape checks for Git revision tokens.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Hex,
    Decimal,
}

/// An abbreviated or full commit SHA. Without an explicit commit label, require
/// a digit and a letter to keep ordinary words ("defaced") and plain numbers out.
pub fn is_commit(word: &str, explicit_commit: bool) -> bool {
    is_commit_id(word)
        && (explicit_commit
            || (word.bytes().any(|b| b.is_ascii_digit())
                && word.bytes().any(|b| b.is_ascii_alphabetic())))
}

/// Accept hexadecimal revision IDs from 7 to 64 characters, including SHA-256 IDs.
pub fn is_commit_id(word: &str) -> bool {
    (7..=64).contains(&word.len()) && word.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Classify a complete 7-to-40-character hexadecimal token without deciding
/// whether its surrounding prose is actually selecting a Git revision.
pub fn classify(token: &str) -> Option<Kind> {
    if token.len() > 40 || !is_commit_id(token) {
        return None;
    }
    if token.bytes().all(|byte| byte.is_ascii_digit()) {
        Some(Kind::Decimal)
    } else {
        Some(Kind::Hex)
    }
}

/// Apply caller-specific context after the shared token-shape classification.
pub fn is_candidate(
    token: &str,
    unlabelled_hex_is_candidate: bool,
    explicitly_tagged: bool,
) -> bool {
    if explicitly_tagged {
        return token.len() <= 40 && is_commit(token, true);
    }
    unlabelled_hex_is_candidate && matches!(classify(token), Some(Kind::Hex))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_commits_accept_numeric_and_alphabetic_hex() {
        for token in ["0707916", "abcdefa", "AbCdEfA", "a123456"] {
            assert!(is_commit(token, true), "{token}");
            assert!(is_candidate(token, false, true), "{token}");
        }
        for token in ["0707916", "abcdefa"] {
            assert!(!is_commit(token, false), "{token}");
        }
        assert!(is_commit("a123456", false));
    }

    #[test]
    fn commit_shape_limits_remain_caller_specific() {
        for token in ["123456", "abcdefg", "1234567z", "", "<sha>"] {
            assert!(!is_commit(token, true), "{token}");
            assert!(!is_candidate(token, true, true), "{token}");
        }
        for length in [7, 40, 41, 64, 65] {
            let token = "a".repeat(length);
            assert_eq!(is_commit(&token, true), length <= 64, "{length}");
            assert_eq!(is_candidate(&token, true, true), length <= 40, "{length}");
        }
        assert!(is_candidate("defaced", true, false));
        assert!(!is_candidate("0707916", true, false));
    }
}
