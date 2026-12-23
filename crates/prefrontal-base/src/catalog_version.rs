//! Catalog package version bound (Agents and Projects catalog contract 9.1).
//!
//! A package version's major, minor and patch are each at most 2^53 - 1.
//! Prerelease numbers are unbounded, so they are never checked here: a huge
//! prerelease numeric still parses and is accepted.

/// Largest value a catalog version's major, minor or patch may name.
pub const CATALOG_VERSION_CORE_MAX: u64 = 9007199254740991;

/// A catalog version core part above [`CATALOG_VERSION_CORE_MAX`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogVersionCoreTooLarge {
    /// The first core part (major, then minor, then patch) above the bound.
    pub part: u64,
}

/// Refuse a parsed catalog version's major, minor and patch above the
/// contract bound. A caller with a requirement comparator passes its minor
/// and patch with `None` counting as zero: an absent part cannot exceed the
/// bound.
pub fn check_catalog_version_core(
    major: u64,
    minor: u64,
    patch: u64,
) -> Result<(), CatalogVersionCoreTooLarge> {
    for part in [major, minor, patch] {
        if part > CATALOG_VERSION_CORE_MAX {
            return Err(CatalogVersionCoreTooLarge { part });
        }
    }
    Ok(())
}

/// Refuse a parsed requirement whose comparator names a core part above the
/// contract bound. Prerelease numbers are unbounded, so they are not checked.
pub fn check_catalog_version_req(
    req: &semver::VersionReq,
) -> Result<(), CatalogVersionCoreTooLarge> {
    for comparator in &req.comparators {
        check_catalog_version_core(
            comparator.major,
            comparator.minor.unwrap_or(0),
            comparator.patch.unwrap_or(0),
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn core_parts_at_the_bound_are_accepted() {
        check_catalog_version_core(
            CATALOG_VERSION_CORE_MAX,
            CATALOG_VERSION_CORE_MAX,
            CATALOG_VERSION_CORE_MAX,
        )
        .unwrap();
        check_catalog_version_core(1, 0, 0).unwrap();
    }

    #[test]
    fn core_parts_above_the_bound_are_refused_in_order() {
        assert_eq!(
            check_catalog_version_core(9007199254740992, 0, 0).unwrap_err(),
            CatalogVersionCoreTooLarge {
                part: 9007199254740992
            }
        );
        assert_eq!(
            check_catalog_version_core(1, 9007199254740992, 0).unwrap_err(),
            CatalogVersionCoreTooLarge {
                part: 9007199254740992
            }
        );
        assert_eq!(
            check_catalog_version_core(1, 2, 9007199254740992).unwrap_err(),
            CatalogVersionCoreTooLarge {
                part: 9007199254740992
            }
        );
    }

    #[test]
    fn requirement_comparators_above_the_bound_are_refused() {
        check_catalog_version_req(&semver::VersionReq::parse(">=9007199254740991.0.0").unwrap())
            .unwrap();
        // A wildcarded minor and patch count as zero, not as over the bound.
        check_catalog_version_req(&semver::VersionReq::parse("1").unwrap()).unwrap();
        check_catalog_version_req(&semver::VersionReq::parse(">=1.9007199254740992, <3").unwrap())
            .unwrap_err();
        // Prerelease numbers are unbounded: only the core parts are checked.
        check_catalog_version_req(
            &semver::VersionReq::parse("1.0.0-alpha.9007199254740992").unwrap(),
        )
        .unwrap();
    }
}
