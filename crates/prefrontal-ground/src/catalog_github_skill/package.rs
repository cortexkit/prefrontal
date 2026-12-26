//! The marker of a skill package placed in the shared skills folder, and the
//! package as the install set wants it placed.

use super::{content_hash, Bundle, Entry, File};
use crate::catalog_blob::{valid_digest, BlobCache};
use crate::catalog_generation::{CatalogPin, CatalogRefusal, PackageKind};
use crate::catalog_skill::{checked_publisher, folder_name, ustar_members};
use serde::{Deserialize, Serialize};
use serde_json::json;

pub(super) const PACKAGE_MARKER: &str = ".prefrontal-skill-package.json";

/// What a placed package's folder says about itself.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PackageMarker {
    package: String,
    version: String,
    archive_sha256: String,
    /// The listing hash of the placed files, computed as for a GitHub skill.
    /// The archive hash can't be checked against a folder.
    content_sha256: String,
}

impl PackageMarker {
    pub fn package(&self) -> &str {
        &self.package
    }
    pub fn version(&self) -> &str {
        &self.version
    }
    pub fn archive_sha256(&self) -> &str {
        &self.archive_sha256
    }

    fn valid(&self) -> bool {
        folder_name(&self.package).is_some()
            && semver::Version::parse(&self.version).is_ok()
            && valid_digest(&self.archive_sha256)
            && valid_digest(&self.content_sha256)
    }
}

/// The source of a folder that Prefrontal placed in the shared skills folder.
/// Each kind keeps its own marker file.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Marker {
    Github(Entry),
    Package(PackageMarker),
}

impl Marker {
    pub(super) fn valid(&self) -> bool {
        match self {
            Self::Github(entry) => {
                super::entry_from_parts(entry.name(), entry.commit(), entry.content_sha256())
                    .is_some()
            }
            Self::Package(package) => package.valid(),
        }
    }

    /// The GitHub reference or the package name.
    pub fn name(&self) -> &str {
        match self {
            Self::Github(entry) => entry.name(),
            Self::Package(package) => package.package(),
        }
    }

    pub(super) fn folder(&self) -> &str {
        match self {
            Self::Github(entry) => entry.skill(),
            Self::Package(package) => {
                folder_name(package.package()).expect("validated package name")
            }
        }
    }

    pub(super) fn file_name(&self) -> &'static str {
        match self {
            Self::Github(_) => super::MARKER,
            Self::Package(_) => PACKAGE_MARKER,
        }
    }

    pub(super) fn content_sha256(&self) -> &str {
        match self {
            Self::Github(entry) => entry.content_sha256(),
            Self::Package(package) => &package.content_sha256,
        }
    }

    pub(super) fn refusal(&self, code: &str) -> CatalogRefusal {
        match self {
            Self::Github(entry) => super::refusal(entry, code),
            Self::Package(package) => refusal(&package.package, &package.version, code),
        }
    }
}

/// A skill the install set wants in the shared skills folder.
#[derive(Clone)]
pub enum Wanted {
    Github(Entry),
    Package(Package),
}

#[derive(Clone)]
pub struct Package {
    pin: CatalogPin,
    blobs: BlobCache,
}

impl Wanted {
    /// `None` for a pin that isn't a skill.
    pub fn from_pin(pin: &CatalogPin, blobs: &BlobCache) -> Option<Self> {
        if let Some(entry) = &pin.github {
            return Some(Self::Github(entry.clone()));
        }
        (pin.kind == PackageKind::Skill && folder_name(&pin.name).is_some()).then(|| {
            Self::Package(Package {
                pin: pin.clone(),
                blobs: blobs.clone(),
            })
        })
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Github(entry) => entry.name(),
            Self::Package(package) => &package.pin.name,
        }
    }

    pub(super) fn folder(&self) -> &str {
        match self {
            Self::Github(entry) => entry.skill(),
            Self::Package(package) => folder_name(&package.pin.name).expect("validated package"),
        }
    }

    /// Whether `marker` was written for exactly this version.
    pub(super) fn is_placed_as(&self, marker: &Marker) -> bool {
        match (self, marker) {
            (Self::Github(entry), Marker::Github(placed)) => entry == placed,
            (Self::Package(package), Marker::Package(placed)) => {
                package.pin.name == placed.package
                    && package.pin.version == placed.version
                    && package.pin.archive_sha256 == placed.archive_sha256
            }
            _ => false,
        }
    }

    pub fn placement_conflict(&self) -> CatalogRefusal {
        self.refusal(super::CONFLICT)
    }

    pub(super) fn folder_unusable(&self, reason: &str) -> CatalogRefusal {
        super::folder_unusable(self.refusal(super::FOLDER_UNUSABLE), reason)
    }

    pub(super) fn folder_changed(&self) -> CatalogRefusal {
        super::folder_changed(self.refusal(super::CONFLICT))
    }

    pub(super) fn refusal(&self, code: &str) -> CatalogRefusal {
        match self {
            Self::Github(entry) => super::refusal(entry, code),
            Self::Package(package) => refusal(&package.pin.name, &package.pin.version, code),
        }
    }
}

impl Package {
    /// The folder to place. The bytes were checked against the signed manifest
    /// when the package was loaded, and the cache checks the archive's hash.
    pub(super) fn bundle(&self) -> Result<(Marker, Bundle), CatalogRefusal> {
        // Without a verified publisher the package's text isn't served either.
        checked_publisher(&self.pin)?;
        let refused = |code| refusal(&self.pin.name, &self.pin.version, code);
        let archive = self
            .blobs
            .read(&self.pin.archive_sha256)?
            .ok_or_else(|| refused("skill_package_unavailable"))?;
        let files: Vec<_> = ustar_members(&archive)
            .map_err(|_| refused("skill_package_unsupported"))?
            .into_iter()
            .filter(|(path, _)| path != "ck.json")
            .map(|(path, member)| File {
                path,
                mode: if member.executable {
                    "100755"
                } else {
                    "100644"
                }
                .into(),
                bytes: member.bytes.to_vec(),
            })
            .collect();
        if !files.iter().any(|file| file.path == "SKILL.md")
            || files
                .iter()
                .any(|file| !super::placement::placeable(&file.path))
        {
            return Err(refused("skill_package_unsupported"));
        }
        let marker = Marker::Package(PackageMarker {
            package: self.pin.name.clone(),
            version: self.pin.version.clone(),
            archive_sha256: self.pin.archive_sha256.clone(),
            content_sha256: content_hash(&files)
                .map_err(|_| refused("skill_package_unsupported"))?,
        });
        Ok((
            marker,
            Bundle {
                folder: String::new(),
                files,
            },
        ))
    }
}

fn refusal(package: &str, version: &str, code: &str) -> CatalogRefusal {
    let message = match code {
        "skill_package_unavailable" => {
            "This skill package's files aren't on this computer yet, so it wasn't placed in ~/.agents/skills. The next install pass tries again."
        }
        "skill_package_unsupported" => {
            "This skill package has no SKILL.md, or a file name this computer can't store, so it wasn't placed in ~/.agents/skills. A Fonso can still open it with knowhow if it has a SKILL.md."
        }
        code => super::refusal_message(code),
    };
    CatalogRefusal {
        code: code.into(),
        message: message.into(),
        detail: json!({"name": package, "version": version}),
    }
}
