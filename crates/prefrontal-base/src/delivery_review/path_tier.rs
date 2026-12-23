//! Which review tier a changed path belongs to, by its path alone.

use super::*;

pub(super) fn classify_path(path: &str, rename_from: Option<&str>) -> ReviewTier {
    if let Some(old_path) = rename_from {
        let old_tier = classify_single_path(old_path);
        let new_tier = classify_single_path(path);
        return match (old_tier, new_tier) {
            (ReviewTier::Verification, _) | (_, ReviewTier::Verification) => {
                ReviewTier::Verification
            }
            (ReviewTier::TrustBoundary, _) | (_, ReviewTier::TrustBoundary) => {
                ReviewTier::TrustBoundary
            }
            _ => ReviewTier::ChangedLogic,
        };
    }
    classify_single_path(path)
}

pub(super) fn classify_single_path(path: &str) -> ReviewTier {
    let normalized = path.trim_start_matches("./").replace('\\', "/");
    // A test directory stays verification even when a later trust-boundary
    // glob would also match (for example approval_tests/permission.rs).
    // Any segment ending in _tests or _test marks test code; bare words like
    // Contests do not, because the underscore is required.
    if normalized
        .split('/')
        .any(|segment| segment.ends_with("_tests") || segment.ends_with("_test"))
    {
        return ReviewTier::Verification;
    }
    for (tier, globs) in TIER_GLOB_TABLE {
        if globs
            .iter()
            .any(|pattern| path_glob_matches(pattern, &normalized))
        {
            return *tier;
        }
    }
    ReviewTier::ChangedLogic
}

pub(super) fn path_glob_matches(pattern: &str, path: &str) -> bool {
    if !pattern.contains('/') {
        return path
            .rsplit('/')
            .next()
            .is_some_and(|name| segment_glob_matches(pattern, name));
    }
    let pattern = pattern.split('/').collect::<Vec<_>>();
    let path = path.split('/').collect::<Vec<_>>();
    path_segments_match(&pattern, &path)
}

pub(super) fn path_segments_match(pattern: &[&str], path: &[&str]) -> bool {
    match pattern.split_first() {
        None => path.is_empty(),
        Some((&"**", rest)) => {
            path_segments_match(rest, path)
                || (!path.is_empty() && path_segments_match(pattern, &path[1..]))
        }
        Some((segment, rest)) => {
            !path.is_empty()
                && segment_glob_matches(segment, path[0])
                && path_segments_match(rest, &path[1..])
        }
    }
}

pub(super) fn segment_glob_matches(pattern: &str, value: &str) -> bool {
    let pattern = pattern.as_bytes();
    let value = value.as_bytes();
    let mut matched = vec![false; value.len() + 1];
    matched[0] = true;
    for token in pattern {
        if *token == b'*' {
            for index in 1..=value.len() {
                matched[index] = matched[index] || matched[index - 1];
            }
        } else {
            for index in (1..=value.len()).rev() {
                matched[index] = matched[index - 1] && value[index - 1] == *token;
            }
            matched[0] = false;
        }
    }
    matched[value.len()]
}
