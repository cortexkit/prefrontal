//! Resolves the skills in one authorized snapshot. Discovery, validation of
//! installed bytes, and access to skill contents belong to the caller.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

use serde::Serialize;

use crate::catalog_github_skill::split_name;
use crate::catalog_skill::{folder_name, mapped_id};
use crate::digest_hex::sha256_hex;
use crate::persona_skill::{PersonaNeed, PersonaSkill, SkillDelivery};

#[cfg(test)]
mod tests;

pub const PIN_LIMIT: usize = 200;
use prefrontal_core_store::agent_configuration::SKILL_ROW_ID_PREFIX as ROW_ID_PREFIX;

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct RowId(String);

impl RowId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Even a malformed or unknown qualified key must not fall through to a bare lookup.
pub fn is_row_id_key(key: &str) -> bool {
    key.starts_with(ROW_ID_PREFIX)
}

/// A versioned plugin guide key must not open a same-named file after revocation.
pub fn is_plugin_guide_key(key: &str) -> bool {
    let Some((slug, version)) = key
        .strip_prefix("tool-plugin-")
        .and_then(|suffix| suffix.rsplit_once("-v"))
    else {
        return false;
    };
    !version.is_empty()
        && version.bytes().all(|byte| byte.is_ascii_digit())
        && slug.split('-').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        })
}

/// A folder that a private persona can name by its bare knowhow id, even when it is absent.
pub fn is_folder_skill_name(name: &str) -> bool {
    name.trim() == name
        && !name.contains(['@', '\0'])
        && !name.starts_with("github:")
        && !name.starts_with(crate::catalog_github_skill::STAGED_PREFIX)
        && !is_row_id_key(name)
        && !is_plugin_guide_key(name)
        && matches!(Path::new(name).components().next(), Some(Component::Normal(part)) if part == name)
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct GithubReference(String);

impl GithubReference {
    pub fn new(reference: &str) -> Option<Self> {
        split_name(reference)?;
        Some(Self(reference.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn short_name(&self) -> &str {
        split_name(self.as_str())
            .expect("validated GitHub reference")
            .1
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub struct PackageMember {
    pub package: String,
    pub member_key: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FileScope {
    /// The canonical main checkout admitted by the catalog, not the worktree.
    Project { checkout: PathBuf },
    /// The canonical skills directory, distinct for each shared or legacy root.
    Shared { root: PathBuf },
}

#[derive(Clone, Debug, Default)]
pub struct SkillMetadata {
    /// The readable title rather than the machine name used in aliases.
    pub readable_title: Option<String>,
    pub description: String,
}

#[derive(Clone, Debug, Default)]
pub struct VerifiedDisplay {
    pub title: Option<String>,
    pub publisher: Option<String>,
}

#[derive(Clone, Debug)]
pub enum MarkerVerdict {
    Unmarked,
    Unverified,
    Verified {
        reference: GithubReference,
        commit: String,
        content_sha256: String,
        display: VerifiedDisplay,
    },
    /// The folder of an installed skill package. It is never a skill of its own:
    /// it belongs to that package, and to nobody who isn't offered the package.
    Package {
        package: String,
        version: String,
        archive_sha256: String,
        /// Whether the files are still the ones the marker was written for.
        intact: bool,
    },
}

#[derive(Clone, Debug)]
pub struct FileSkill {
    pub scope: FileScope,
    /// Relative to the scope root. Include the skills directory itself for a
    /// project, so that its modern and legacy roots do not share an identity.
    pub relative_folder: PathBuf,
    pub metadata: SkillMetadata,
    pub marker: MarkerVerdict,
}

#[derive(Clone, Debug)]
pub enum PackagePin {
    /// Only packages already admitted for this agent belong in the snapshot.
    Member {
        member: PackageMember,
        installation: PackageInstallation,
    },
    /// An admitted catalog pin whose content is served by a verified folder.
    Github {
        package: String,
        reference: GithubReference,
    },
    /// A GitHub reference whose folder an installed package took. Naming the
    /// reference counts as naming the package.
    Replaced {
        reference: GithubReference,
        package: String,
    },
}

#[derive(Clone, Debug)]
pub enum PackageInstallation {
    Installed {
        revision: PackageRevision,
        metadata: SkillMetadata,
        display: VerifiedDisplay,
    },
    NotInstalled,
    Unavailable,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PackageRevision {
    pub version: String,
    pub manifest_sha256: String,
    pub archive_sha256: String,
}

#[derive(Clone, Debug)]
pub enum PluginListing {
    Accepted {
        revision: String,
        /// Only entries in currently available packages are admitted.
        skills: Vec<PluginSkill>,
        partial: bool,
    },
    Unavailable,
}

#[derive(Clone, Debug)]
pub struct PluginSkill {
    pub producer_id: String,
    pub name: String,
    pub package: String,
    pub plugin_title: String,
    pub title: Option<String>,
    pub description: String,
    pub guide: bool,
}

/// Existing verified package/tag matching, independent of any skill listing or
/// grant. It reserves a guide key even when the guide itself is unavailable.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct GuideKey {
    pub package: String,
    /// The already normalized suffix of the legacy `tool-plugin-` key.
    pub tag: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum PersonaTier {
    CatalogPin,
    Inherited,
    SkillSettings,
}

#[derive(Clone, Debug)]
pub struct PersonaEntry {
    pub tier: PersonaTier,
    pub skill: PersonaSkill,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    Off,
    Search,
    Pinned,
}

impl From<SkillDelivery> for Delivery {
    fn from(delivery: SkillDelivery) -> Self {
        match delivery {
            SkillDelivery::Search => Self::Search,
            SkillDelivery::Pinned => Self::Pinned,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct StoredChoices {
    /// Canonical and legacy `Skill` items in their original key space.
    pub skills: BTreeMap<String, Delivery>,
    /// Legacy `Plugin` deliveries by package. This never contains grants.
    pub plugin_guides: BTreeMap<String, Delivery>,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum LegacyKey {
    Skill(String),
    PluginGuide(String),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceKind {
    Project,
    Shared,
    Package,
    PluginPackage,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReasonCode {
    PersonaRequired,
    ConflictingChoices,
    PinLimit,
    NotInstalled,
    SourceUnavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnavailableSource {
    pub kind: SourceKind,
    pub reason_code: ReasonCode,
}

impl UnavailableSource {
    pub fn new(kind: SourceKind) -> Self {
        Self {
            kind,
            reason_code: ReasonCode::SourceUnavailable,
        }
    }
}

pub struct InventoryInputs {
    pub residence: String,
    /// In legacy lookup order (project before shared, modern before legacy
    /// within each scope). Include shadowed but independently admitted rows.
    pub files: Vec<FileSkill>,
    pub packages: Vec<PackagePin>,
    pub plugins: PluginListing,
    pub guide_keys: Vec<GuideKey>,
    /// Keep persona order for the catalog pin budget.
    pub persona: Vec<PersonaEntry>,
    pub choices: StoredChoices,
    pub unavailable_sources: BTreeSet<UnavailableSource>,
}

/// Display provenance. Private paths and producer routing keys are kept in
/// `Location`, not in a row view.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum Source {
    Project {
        relative_folder: String,
    },
    Shared {
        relative_folder: Option<String>,
        reference: Option<GithubReference>,
        publisher: Option<String>,
    },
    Package {
        package: String,
        version: Option<String>,
        publisher: Option<String>,
    },
    PluginPackage {
        package: String,
        plugin_title: String,
    },
}

/// Stable inventory fields. The running plan supplies pin state separately.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RowView {
    pub id: RowId,
    pub title: String,
    pub description: String,
    pub source: Source,
    pub persona_need: Option<PersonaNeed>,
    pub default: SkillDelivery,
    pub effective: Option<Delivery>,
    pub allowed: Vec<Delivery>,
    #[serde(rename = "override")]
    pub saved_override: Option<Delivery>,
    pub reason_code: Option<ReasonCode>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Location {
    File {
        scope: FileScope,
        relative_folder: PathBuf,
    },
    Package(PackageMember),
    Plugin {
        producer_id: String,
        guide: bool,
    },
}

#[derive(Clone, Debug)]
pub struct SkillRow {
    pub view: RowView,
    pub location: Option<Location>,
    pub explicit_in_persona: bool,
    pub canonical_override: Option<Delivery>,
    /// Only stored, currently verified items. These are the only candidates
    /// an explicit canonical save may retire.
    pub bound_legacy_choices: Vec<LegacyKey>,
    /// Existing catalog use identity, even when the content lives in a folder.
    pub catalog_package: Option<String>,
    pub file_alias: Option<String>,
    pub guide_key: Option<String>,
    preferred_alias: Option<String>,
    persona_order: usize,
    /// The choice saved for a GitHub reference this package stands in for. It
    /// holds until the package has a choice of its own, and isn't one itself.
    replaced_choice: Option<Delivery>,
}

impl SkillRow {
    pub fn visible(&self) -> bool {
        matches!(
            self.view.effective,
            Some(Delivery::Search | Delivery::Pinned)
        )
    }

    pub fn mandatory(&self) -> bool {
        self.view.persona_need == Some(PersonaNeed::Mandatory)
    }

    pub fn pin_in_prompt(&self) -> bool {
        self.view.effective == Some(Delivery::Pinned)
            && (self.explicit_in_persona || !self.mandatory())
    }
}

#[derive(Debug)]
pub struct Inventory {
    pub revision: String,
    /// A fingerprint of local file discovery, independent of stored choices,
    /// the authorized plugin listing, and the running prompt.
    pub local_revision: String,
    pub unavailable_sources: BTreeSet<UnavailableSource>,
    pub plugin_revision: Option<String>,
    rows: BTreeMap<String, SkillRow>,
    aliases: BTreeMap<String, RowId>,
    legacy: BTreeMap<LegacyKey, RowId>,
    reserved_guides: BTreeSet<String>,
    catalog_guides: BTreeSet<String>,
    catalog_pins: Vec<RowId>,
}

#[derive(Debug)]
pub enum Lookup<'a> {
    Visible(&'a SkillRow),
    Off,
    SourceUnavailable,
    NotFound,
}

impl Inventory {
    pub fn rows(&self) -> impl Iterator<Item = &SkillRow> {
        self.rows.values()
    }

    pub fn row(&self, id: &str) -> Option<&SkillRow> {
        self.rows.get(id)
    }

    /// Current precedence, without delivery masking. A pending removal and
    /// persona policy must still be attributed to the actual alias owner.
    pub fn alias_owner(&self, key: &str) -> Option<&SkillRow> {
        if is_row_id_key(key) {
            return self.row(key).filter(|row| row.location.is_some());
        }
        self.aliases.get(key).and_then(|id| self.row(id.as_str()))
    }

    pub fn lookup(&self, key: &str) -> Lookup<'_> {
        match self.alias_owner(key) {
            Some(row) if row.visible() => Lookup::Visible(row),
            Some(_) => Lookup::Off,
            None if self.catalog_guides.contains(key) => Lookup::NotFound,
            None if is_row_id_key(key)
                || key.starts_with("github:")
                || package_id(key).is_some()
                || is_plugin_guide_key(key)
                || self.reserved_guides.contains(key) =>
            {
                Lookup::SourceUnavailable
            }
            None => Lookup::NotFound,
        }
    }

    /// Let these guide ids be answered from a provider's tool catalog. Their
    /// plugins are on for the Fonso and have no guide among their skills, so
    /// the catalog's text stands in for no other.
    pub fn allow_catalog_guides(&mut self, ids: BTreeSet<String>) {
        self.catalog_guides = ids;
    }

    pub fn verified_legacy_row(&self, key: &LegacyKey) -> Option<&SkillRow> {
        self.legacy.get(key).and_then(|id| self.row(id.as_str()))
    }

    pub fn catalog_pins(&self) -> impl Iterator<Item = &SkillRow> {
        self.catalog_pins
            .iter()
            .filter_map(|id| self.row(id.as_str()))
    }

    pub fn reference_for<'a>(&self, row: &'a SkillRow) -> &'a str {
        row.preferred_alias
            .as_deref()
            .filter(|alias| match self.alias_owner(alias) {
                Some(owner) => owner.view.id == row.view.id,
                // A missing folder keeps the name the persona gave it.
                None => row.location.is_none(),
            })
            .unwrap_or(row.view.id.as_str())
    }
}

#[derive(Serialize)]
enum SourceRevision {
    Marker {
        commit: String,
        content_sha256: String,
    },
    Package(PackageRevision),
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Priority {
    File,
    Package,
    Guide,
}

struct Candidate {
    row: SkillRow,
    revision: Option<SourceRevision>,
    aliases: Vec<(String, Priority)>,
    legacy: Vec<LegacyKey>,
}

impl Candidate {
    fn new(id: RowId, source: Source, title: String, description: String) -> Self {
        Self {
            row: SkillRow {
                view: RowView {
                    id,
                    title,
                    description,
                    source,
                    persona_need: None,
                    default: SkillDelivery::Search,
                    effective: None,
                    allowed: Vec::new(),
                    saved_override: None,
                    reason_code: None,
                },
                location: None,
                explicit_in_persona: false,
                canonical_override: None,
                bound_legacy_choices: Vec::new(),
                catalog_package: None,
                file_alias: None,
                guide_key: None,
                preferred_alias: None,
                persona_order: usize::MAX,
                replaced_choice: None,
            },
            revision: None,
            aliases: Vec::new(),
            legacy: Vec::new(),
        }
    }

    fn folder_alias(&mut self, folder: String) {
        if !folder.starts_with("github:") {
            self.aliases.push((folder, Priority::File));
        }
    }

    fn package_alias(&mut self, package: String) {
        let Some(mapped) = package_id(&package) else {
            return;
        };
        if self.row.location.is_some() {
            self.aliases.push((package.clone(), Priority::Package));
            self.legacy.push(LegacyKey::Skill(package.clone()));
        }
        if matches!(self.row.view.source, Source::Package { .. }) && self.row.location.is_some() {
            self.aliases.push((mapped.clone(), Priority::Package));
            if let Some(tail) = package.strip_prefix("@cortexkit/") {
                self.aliases.push((tail.to_owned(), Priority::Package));
            }
            self.row.preferred_alias = Some(mapped);
        }
        // One GitHub origin may be named by several pins. Keep one budget entry.
        if self
            .row
            .catalog_package
            .as_ref()
            .is_none_or(|name| package < *name)
        {
            self.row.catalog_package = Some(package);
        }
    }
}

fn package_id(package: &str) -> Option<String> {
    package
        .starts_with('@')
        .then(|| mapped_id(package).ok())
        .flatten()
}

fn title(display: Option<&str>, readable: Option<&str>, short_name: &str) -> String {
    // File metadata can report the frontmatter machine name as its title.
    // Humanize that name without changing a supplied title or an acronym.
    let readable = readable.filter(|value| {
        value.trim() != short_name
            || !short_name
                .bytes()
                .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_'))
    });
    let supplied = [display, readable]
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|value| {
            !value.is_empty()
                && !value.starts_with(['/', '\\'])
                && !value.starts_with("github:")
                && !value.contains("://")
                && !is_row_id_key(value)
                && package_id(value).is_none()
        });
    supplied.map(str::to_owned).unwrap_or_else(|| {
        let label = short_name
            .rsplit(['/', '\\', '#', ':'])
            .find(|part| !part.is_empty())
            .unwrap_or_default()
            .split(['-', '_', ' '])
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join(" ");
        let mut chars = label.chars();
        chars
            .next()
            .into_iter()
            .flat_map(char::to_uppercase)
            .chain(chars)
            .collect()
    })
}

fn digest(value: &impl Serialize) -> String {
    sha256_hex(
        &serde_json::to_vec(value).expect("inventory fingerprints contain serializable fields"),
    )
}

fn row_id(domain: &str, identity: &impl Serialize) -> RowId {
    RowId(format!("{ROW_ID_PREFIX}{}", digest(&(domain, identity))))
}

fn relative_folder(path: &Path) -> Option<String> {
    let components = path
        .components()
        .map(|component| match component {
            Component::Normal(name) => name.to_str(),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    (!components.is_empty()).then(|| components.join("/"))
}

fn root_key(path: &Path) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        sha256_hex(path.as_os_str().as_bytes())
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        let bytes: Vec<_> = path
            .as_os_str()
            .encode_wide()
            .flat_map(u16::to_le_bytes)
            .collect();
        sha256_hex(&bytes)
    }
}

fn github_id(reference: &GithubReference) -> RowId {
    // The validated full reference already contains the exact repository and skill.
    row_id("github", reference)
}

fn file_candidate(residence: &str, file: FileSkill) -> Option<Candidate> {
    let relative = relative_folder(&file.relative_folder)?;
    let basename = file.relative_folder.file_name()?.to_str()?.to_owned();
    let mut revision = None;
    let mut verified_reference = None;
    let mut display = VerifiedDisplay::default();
    let (id, source) = match &file.scope {
        FileScope::Project { checkout } => (
            row_id("project", &(residence, root_key(checkout), &relative)),
            Source::Project {
                relative_folder: relative,
            },
        ),
        FileScope::Shared { root } => {
            let id = match file.marker {
                MarkerVerdict::Verified {
                    reference,
                    commit,
                    content_sha256,
                    display: verified,
                } => {
                    revision = Some(SourceRevision::Marker {
                        commit,
                        content_sha256,
                    });
                    display = verified;
                    let id = github_id(&reference);
                    verified_reference = Some(reference);
                    id
                }
                MarkerVerdict::Unmarked
                | MarkerVerdict::Unverified
                | MarkerVerdict::Package { .. } => {
                    row_id("shared", &(residence, root_key(root), &relative))
                }
            };
            (
                id,
                Source::Shared {
                    relative_folder: Some(relative),
                    reference: verified_reference.clone(),
                    publisher: display.publisher,
                },
            )
        }
    };
    let mut candidate = Candidate::new(
        id,
        source,
        title(
            display.title.as_deref(),
            file.metadata.readable_title.as_deref(),
            &basename,
        ),
        file.metadata.description,
    );
    candidate.row.location = Some(Location::File {
        scope: file.scope,
        relative_folder: file.relative_folder,
    });
    candidate.row.file_alias = Some(basename.clone());
    candidate.row.preferred_alias = Some(basename.clone());
    candidate.folder_alias(basename);
    if let Some(reference) = verified_reference {
        candidate
            .aliases
            .push((reference.0.clone(), Priority::File));
        candidate.legacy.push(LegacyKey::Skill(reference.0));
    }
    candidate.revision = revision;
    Some(candidate)
}

fn missing_github(reference: GithubReference, reason: ReasonCode) -> Candidate {
    let short = title(None, None, reference.short_name());
    let mut candidate = Candidate::new(
        github_id(&reference),
        Source::Shared {
            relative_folder: None,
            reference: Some(reference),
            publisher: None,
        },
        short,
        String::new(),
    );
    candidate.row.view.reason_code = Some(reason);
    candidate
}

/// Skills the persona lists by folder name that no source on this computer has.
fn missing_folders(
    residence: &str,
    candidates: &[Candidate],
    persona: &[PersonaEntry],
    reserved_guides: &BTreeSet<String>,
) -> Vec<Candidate> {
    let known: BTreeSet<_> = candidates
        .iter()
        .flat_map(|candidate| candidate.aliases.iter().map(|(alias, _)| alias.as_str()))
        .collect();
    let names: BTreeSet<_> = persona
        .iter()
        .map(|entry| entry.skill.skill.as_str())
        .filter(|name| {
            !known.contains(name)
                && !reserved_guides.contains(*name)
                && !is_plugin_guide_key(name)
                && !is_row_id_key(name)
                && !name.starts_with("github:")
                && package_id(name).is_none()
        })
        .collect();
    names
        .into_iter()
        .map(|name| {
            let mut candidate = Candidate::new(
                row_id("missing-folder", &(residence, name)),
                Source::Shared {
                    relative_folder: None,
                    reference: None,
                    publisher: None,
                },
                title(None, None, name),
                String::new(),
            );
            candidate.row.preferred_alias = Some(name.to_owned());
            candidate.row.view.reason_code = Some(ReasonCode::NotInstalled);
            candidate
        })
        .collect()
}

fn package_candidate(
    member: PackageMember,
    installation: PackageInstallation,
) -> Option<Candidate> {
    package_id(&member.package)?;
    let id = row_id("package", &(&member.package, &member.member_key));
    let short = folder_name(&member.package)?;
    let mut candidate = match installation {
        PackageInstallation::Installed {
            revision,
            metadata,
            display,
        } => {
            let mut candidate = Candidate::new(
                id,
                Source::Package {
                    package: member.package.clone(),
                    version: Some(revision.version.clone()),
                    publisher: display.publisher,
                },
                title(
                    display.title.as_deref(),
                    metadata.readable_title.as_deref(),
                    short,
                ),
                metadata.description,
            );
            candidate.row.location = Some(Location::Package(member.clone()));
            candidate.revision = Some(SourceRevision::Package(revision));
            candidate
        }
        PackageInstallation::NotInstalled | PackageInstallation::Unavailable => {
            let mut candidate = Candidate::new(
                id,
                Source::Package {
                    package: member.package.clone(),
                    version: None,
                    publisher: None,
                },
                title(None, None, short),
                String::new(),
            );
            candidate.row.view.reason_code = Some(match installation {
                PackageInstallation::NotInstalled => ReasonCode::NotInstalled,
                _ => ReasonCode::SourceUnavailable,
            });
            candidate
        }
    };
    candidate.package_alias(member.package);
    Some(candidate)
}

/// Gives each package's folder to that package, where the persona or the install
/// set admits it. A folder left over belongs to a package this agent isn't
/// offered, so it yields nothing.
struct PlacedPackages {
    installed: BTreeMap<String, (PackageMember, PackageInstallation)>,
    /// Folders whose files don't match the installed version. The package is
    /// then read from its archive, and the folder's name still finds it.
    unread_folders: BTreeMap<String, String>,
    /// The versions named by the folders of installed packages, for the local
    /// revision. It leaves out whether the files match: on Windows a reader
    /// without the blob cache can't tell, and the revision must not change with
    /// the reader.
    folders: BTreeSet<(String, String, String)>,
}

impl PlacedPackages {
    /// Takes the installed packages out of `packages`. The rest stay there.
    fn take(packages: &mut Vec<PackagePin>) -> Self {
        let mut installed = BTreeMap::new();
        packages.retain(|pin| match pin {
            PackagePin::Member {
                member,
                installation: installation @ PackageInstallation::Installed { .. },
            } if !installed.contains_key(&member.package) => {
                installed.insert(
                    member.package.clone(),
                    (member.clone(), installation.clone()),
                );
                false
            }
            _ => true,
        });
        Self {
            installed,
            unread_folders: BTreeMap::new(),
            folders: BTreeSet::new(),
        }
    }

    fn candidate(&mut self, file: FileSkill) -> Option<Candidate> {
        let MarkerVerdict::Package {
            package,
            version,
            archive_sha256,
            intact,
        } = file.marker
        else {
            return None;
        };
        let folder = file.relative_folder.file_name()?.to_str()?.to_owned();
        let (_, PackageInstallation::Installed { revision, .. }) = self.installed.get(&package)?
        else {
            return None;
        };
        self.folders
            .insert((package.clone(), version.clone(), archive_sha256.clone()));
        if !intact || revision.version != version || revision.archive_sha256 != archive_sha256 {
            self.unread_folders.insert(package, folder);
            return None;
        }
        let (member, mut installation) = self.installed.remove(&package)?;
        if let PackageInstallation::Installed { metadata, .. } = &mut installation {
            // An older package's file can lack a description, but never its summary.
            metadata.readable_title = file.metadata.readable_title;
            if !file.metadata.description.is_empty() {
                metadata.description = file.metadata.description;
            }
        }
        let mut candidate = package_candidate(member, installation)?;
        candidate.row.location = Some(Location::File {
            scope: file.scope,
            relative_folder: file.relative_folder,
        });
        candidate.folder_alias(folder);
        Some(candidate)
    }

    fn without_folder(self) -> impl Iterator<Item = Candidate> {
        let Self {
            installed,
            unread_folders,
            ..
        } = self;
        installed
            .into_iter()
            .filter_map(move |(package, (member, installation))| {
                let mut candidate = package_candidate(member, installation)?;
                if let Some(folder) = unread_folders.get(&package) {
                    candidate.folder_alias(folder.clone());
                }
                Some(candidate)
            })
    }
}

fn duplicate_ids(candidates: &[Candidate]) -> BTreeSet<RowId> {
    let mut seen = BTreeSet::new();
    candidates
        .iter()
        .filter_map(|candidate| {
            let id = &candidate.row.view.id;
            (!seen.insert(id)).then(|| id.clone())
        })
        .collect()
}

fn local_revision(
    residence: &str,
    files: &[Candidate],
    placed: &PlacedPackages,
    unavailable: &BTreeSet<UnavailableSource>,
) -> String {
    let local: BTreeMap<_, _> = files
        .iter()
        .filter(|candidate| !matches!(candidate.row.view.source, Source::Package { .. }))
        .map(|candidate| {
            (
                &candidate.row.view.id,
                (&candidate.row.view, &candidate.revision),
            )
        })
        .collect();
    let unavailable: Vec<_> = unavailable
        .iter()
        .filter(|source| matches!(source.kind, SourceKind::Project | SourceKind::Shared))
        .collect();
    let revision = digest(&("skill-local-inventory-v1", residence, local, unavailable));
    if placed.folders.is_empty() {
        revision
    } else {
        digest(&(revision, &placed.folders))
    }
}

fn collect_packages(
    candidates: &mut Vec<Candidate>,
    packages: Vec<PackagePin>,
    persona: &[PersonaEntry],
    ambiguous_files: &BTreeSet<RowId>,
    replaced: &Replaced,
) {
    let mut github: BTreeMap<_, _> = candidates
        .iter()
        .enumerate()
        .filter_map(|(index, candidate)| match &candidate.row.view.source {
            Source::Shared {
                reference: Some(reference),
                ..
            } => Some((reference.clone(), index)),
            _ => None,
        })
        .collect();
    for package in packages {
        match package {
            PackagePin::Member {
                member,
                installation,
            } => {
                candidates.extend(package_candidate(member, installation));
            }
            PackagePin::Github { package, reference } if package_id(&package).is_some() => {
                let index = *github.entry(reference.clone()).or_insert_with(|| {
                    let reason = if ambiguous_files.contains(&github_id(&reference)) {
                        ReasonCode::SourceUnavailable
                    } else {
                        ReasonCode::NotInstalled
                    };
                    candidates.push(missing_github(reference, reason));
                    candidates.len() - 1
                });
                candidates[index].package_alias(package);
            }
            PackagePin::Github { .. } | PackagePin::Replaced { .. } => {}
        }
    }
    for reference in persona
        .iter()
        .filter_map(|entry| GithubReference::new(&entry.skill.skill))
        .filter(|reference| !replaced.contains_key(reference))
    {
        github.entry(reference.clone()).or_insert_with(|| {
            candidates.push(missing_github(reference, ReasonCode::SourceUnavailable));
            candidates.len() - 1
        });
    }
}

fn collect_plugins(
    candidates: &mut Vec<Candidate>,
    listing: PluginListing,
    keys: Vec<GuideKey>,
    unavailable: &mut BTreeSet<UnavailableSource>,
) -> (Option<String>, BTreeSet<String>) {
    let keys: BTreeSet<_> = keys.into_iter().collect();
    let reserved = keys
        .iter()
        .map(|key| format!("tool-plugin-{}", key.tag))
        .collect();
    let source = UnavailableSource::new(SourceKind::PluginPackage);
    let PluginListing::Accepted {
        revision,
        skills,
        partial,
    } = listing
    else {
        unavailable.insert(source);
        return (None, reserved);
    };
    let mut ids = BTreeSet::new();
    if skills
        .iter()
        .any(|skill| skill.producer_id.is_empty() || !ids.insert(&skill.producer_id))
    {
        unavailable.insert(source);
        return (None, reserved);
    }
    if partial {
        unavailable.insert(source);
    }

    let mut guide_counts = BTreeMap::new();
    for skill in skills.iter().filter(|skill| skill.guide) {
        *guide_counts.entry(skill.package.as_str()).or_insert(0usize) += 1;
    }
    let mut tags_by_package = BTreeMap::<_, Vec<_>>::new();
    let mut packages_by_tag = BTreeMap::<_, Vec<_>>::new();
    for key in &keys {
        tags_by_package
            .entry(key.package.as_str())
            .or_default()
            .push(key.tag.as_str());
        packages_by_tag
            .entry(key.tag.as_str())
            .or_default()
            .push(key.package.as_str());
    }
    let matched_guides: BTreeMap<_, _> = tags_by_package
        .into_iter()
        .filter_map(|(package, tags)| {
            let [tag] = tags.as_slice() else { return None };
            (guide_counts.get(package) == Some(&1) && packages_by_tag.get(tag)?.len() == 1)
                .then(|| (package, format!("tool-plugin-{tag}")))
        })
        .collect();

    for skill in skills {
        let mut candidate = Candidate::new(
            row_id("plugin", &skill.producer_id),
            Source::PluginPackage {
                package: skill.package.clone(),
                plugin_title: skill.plugin_title,
            },
            title(skill.title.as_deref(), None, &skill.name),
            skill.description,
        );
        candidate.row.location = Some(Location::Plugin {
            producer_id: skill.producer_id,
            guide: skill.guide,
        });
        if let Some(key) = skill
            .guide
            .then(|| matched_guides.get(skill.package.as_str()))
            .flatten()
        {
            candidate.aliases.push((key.clone(), Priority::Guide));
            candidate.legacy.push(LegacyKey::PluginGuide(skill.package));
            candidate.row.preferred_alias = Some(key.clone());
            candidate.row.guide_key = Some(key.clone());
        }
        candidates.push(candidate);
    }
    (Some(revision), reserved)
}

type Aliases = BTreeMap<String, RowId>;
type LegacyAliases = BTreeMap<LegacyKey, RowId>;

fn alias_tables(
    candidates: &[Candidate],
    reserved_guides: &BTreeSet<String>,
) -> (Aliases, LegacyAliases) {
    let mut aliases = BTreeMap::<String, (Priority, Option<RowId>)>::new();
    let mut legacy = BTreeMap::<LegacyKey, Option<RowId>>::new();
    for candidate in candidates {
        let id = &candidate.row.view.id;
        for (alias, priority) in &candidate.aliases {
            if (is_plugin_guide_key(alias) || reserved_guides.contains(alias))
                && *priority != Priority::Guide
            {
                continue;
            }
            let entry = aliases
                .entry(alias.clone())
                .or_insert_with(|| (*priority, Some(id.clone())));
            if entry.0 < *priority {
                *entry = (*priority, Some(id.clone()));
            } else if entry.0 == *priority
                && entry.1.as_ref() != Some(id)
                && (alias.starts_with("github:") || package_id(alias).is_some())
            {
                entry.1 = None;
            }
        }
        for key in &candidate.legacy {
            let entry = legacy
                .entry(key.clone())
                .or_insert_with(|| Some(id.clone()));
            if entry.as_ref() != Some(id) {
                *entry = None;
            }
        }
    }
    (
        aliases
            .into_iter()
            .filter_map(|(key, (_, id))| Some((key, id?)))
            .collect(),
        legacy
            .into_iter()
            .filter_map(|(key, id)| Some((key, id?)))
            .collect(),
    )
}

/// GitHub references an admitted package stands in for, by reference.
type Replaced = BTreeMap<GithubReference, String>;

/// Take over what the persona and the person decided about the GitHub references
/// a package replaced, without touching anything that is stored.
fn bind_replaced(
    candidates: &mut [Candidate],
    persona: &[PersonaEntry],
    choices: &StoredChoices,
    replaced: &Replaced,
) {
    for (reference, package) in replaced {
        let Some(candidate) = candidates.iter_mut().find(|candidate| {
            matches!(&candidate.row.view.source, Source::Package { package: name, .. } if name == package)
                && candidate.row.location.is_some()
        }) else {
            continue;
        };
        let row = &mut candidate.row;
        for (order, policy) in persona.iter().enumerate() {
            if policy.skill.skill != reference.as_str() {
                continue;
            }
            // The persona names one skill in two ways: the stronger need and
            // the stronger delivery count.
            if row.view.persona_need.is_none()
                || policy.skill.default_delivery == SkillDelivery::Pinned
            {
                row.view.default = policy.skill.default_delivery;
            }
            row.view.persona_need = row.view.persona_need.max(Some(policy.skill.need));
            row.persona_order = row.persona_order.min(order);
            row.explicit_in_persona |= policy.tier == PersonaTier::SkillSettings;
        }
        let saved = [github_id(reference).as_str(), reference.as_str()]
            .map(|key| choices.skills.get(key).copied());
        let folder_off = choices.skills.get(reference.short_name()) == Some(&Delivery::Off);
        let choice = if saved.contains(&Some(Delivery::Off)) || (saved[0].is_none() && folder_off) {
            Some(Delivery::Off)
        } else {
            saved[0].or(saved[1])
        };
        // Two replaced references can disagree. An explicit Off stays off.
        if row.replaced_choice.is_none() || choice == Some(Delivery::Off) {
            row.replaced_choice = choice;
        }
    }
}

fn bind_persona(candidates: &mut [Candidate], persona: &[PersonaEntry], aliases: &Aliases) {
    let positions: BTreeMap<_, _> = candidates
        .iter()
        .enumerate()
        .filter(|(_, candidate)| candidate.row.location.is_some())
        .map(|(index, candidate)| (candidate.row.view.id.as_str().to_owned(), index))
        .collect();
    let mut winning_policy = vec![None; candidates.len()];
    for (order, policy) in persona.iter().enumerate() {
        let key = policy.skill.skill.as_str();
        let id = if is_row_id_key(key) {
            key
        } else if let Some(id) = aliases.get(key) {
            id.as_str()
        } else {
            continue;
        };
        let Some(&index) = positions.get(id) else {
            continue;
        };
        let row = &mut candidates[index].row;
        row.persona_order = row.persona_order.min(order);
        row.explicit_in_persona |= policy.tier == PersonaTier::SkillSettings;
        let rank = (
            policy.tier,
            policy.skill.need,
            policy.skill.default_delivery == SkillDelivery::Search,
        );
        if winning_policy[index].is_none_or(|winner| winner < rank) {
            winning_policy[index] = Some(rank);
            row.view.persona_need = Some(policy.skill.need);
            row.view.default = policy.skill.default_delivery;
        }
    }
}

fn apply_choices(candidates: &mut [Candidate], choices: &StoredChoices, legacy: &LegacyAliases) {
    for candidate in candidates {
        let row = &mut candidate.row;
        row.canonical_override = choices.skills.get(row.view.id.as_str()).copied();
        row.view.saved_override = row.canonical_override;
        if row.location.is_none() {
            continue;
        }
        let mut deliveries = BTreeSet::new();
        deliveries.extend(row.canonical_override);
        for key in &candidate.legacy {
            if legacy.get(key) != Some(&row.view.id) {
                continue;
            }
            let choice = match key {
                LegacyKey::Skill(key) => choices.skills.get(key),
                LegacyKey::PluginGuide(package) => choices.plugin_guides.get(package),
            };
            if let Some(&choice) = choice {
                row.bound_legacy_choices.push(key.clone());
                deliveries.insert(choice);
            }
        }
        row.bound_legacy_choices.sort();
        row.bound_legacy_choices.dedup();
        row.view.saved_override = if deliveries.contains(&Delivery::Off) {
            Some(Delivery::Off)
        } else {
            row.canonical_override
                .or_else(|| deliveries.first().copied())
        };
        let mandatory = row.mandatory();
        let bare_off = !mandatory
            && row.canonical_override.is_none()
            && row.file_alias.as_ref().is_some_and(|alias| {
                !is_row_id_key(alias)
                    && package_id(alias).is_none()
                    && choices.skills.get(alias) == Some(&Delivery::Off)
            });
        if bare_off {
            row.view.saved_override = None;
        }
        row.view.reason_code = if deliveries.len() > 1 || bare_off {
            Some(ReasonCode::ConflictingChoices)
        } else if mandatory {
            Some(ReasonCode::PersonaRequired)
        } else {
            None
        };
        if mandatory {
            row.view.effective = Some(Delivery::Pinned);
            row.view.allowed = vec![Delivery::Pinned];
        } else {
            row.view.effective = Some(if bare_off {
                Delivery::Off
            } else {
                row.view
                    .saved_override
                    .or(row.replaced_choice)
                    .unwrap_or_else(|| row.view.default.into())
            });
            row.view.allowed = vec![Delivery::Off, Delivery::Search, Delivery::Pinned];
        }
    }
}

fn apply_pin_limit(candidates: &mut [Candidate]) -> Vec<RowId> {
    let mut ranked: Vec<_> = candidates
        .iter_mut()
        .filter_map(|candidate| {
            let row = &mut candidate.row;
            if row.view.effective != Some(Delivery::Pinned) {
                return None;
            }
            let package = row.catalog_package.clone()?;
            let rank = if row.mandatory() {
                (0, row.persona_order, package)
            } else if row.view.saved_override == Some(Delivery::Pinned) {
                (1, 0, package)
            } else {
                (2, row.persona_order, package)
            };
            Some((rank, row))
        })
        .collect();
    ranked.sort_by(|(left_rank, left), (right_rank, right)| {
        (left_rank, &left.view.id).cmp(&(right_rank, &right.view.id))
    });
    let mut surviving = Vec::new();
    for (index, (_, row)) in ranked.into_iter().enumerate() {
        if index < PIN_LIMIT {
            surviving.push(row.view.id.clone());
        } else {
            row.view.effective = Some(Delivery::Search);
            if row.view.reason_code != Some(ReasonCode::ConflictingChoices) {
                row.view.reason_code = Some(ReasonCode::PinLimit);
            }
            if !row.mandatory() {
                row.view.allowed = vec![Delivery::Off, Delivery::Search];
            }
        }
    }
    surviving
}

/// Resolve one admitted inventory without doing any I/O or changing choices.
pub fn resolve(inputs: InventoryInputs) -> Inventory {
    let InventoryInputs {
        residence,
        files,
        mut packages,
        plugins,
        guide_keys,
        persona,
        choices,
        mut unavailable_sources,
    } = inputs;
    let mut placed = PlacedPackages::take(&mut packages);
    let replaced: Replaced = packages
        .iter()
        .filter_map(|pin| match pin {
            PackagePin::Replaced { reference, package }
                if placed.installed.contains_key(package) =>
            {
                Some((reference.clone(), package.clone()))
            }
            _ => None,
        })
        .collect();
    let mut candidates: Vec<_> = files
        .into_iter()
        .filter_map(|file| match file.marker {
            MarkerVerdict::Package { .. } => placed.candidate(file),
            _ => file_candidate(&residence, file),
        })
        .collect();
    let ambiguous_files = duplicate_ids(&candidates);
    candidates.retain(|candidate| {
        if ambiguous_files.contains(&candidate.row.view.id) {
            let kind = match candidate.row.view.source {
                Source::Project { .. } => SourceKind::Project,
                _ => SourceKind::Shared,
            };
            unavailable_sources.insert(UnavailableSource::new(kind));
            false
        } else {
            true
        }
    });
    let local_revision = local_revision(&residence, &candidates, &placed, &unavailable_sources);
    candidates.extend(placed.without_folder());
    collect_packages(
        &mut candidates,
        packages,
        &persona,
        &ambiguous_files,
        &replaced,
    );
    let ambiguous_packages = duplicate_ids(&candidates);
    if !ambiguous_packages.is_empty() {
        unavailable_sources.insert(UnavailableSource::new(SourceKind::Package));
        candidates.retain(|candidate| !ambiguous_packages.contains(&candidate.row.view.id));
    }
    let (plugin_revision, reserved_guides) = collect_plugins(
        &mut candidates,
        plugins,
        guide_keys,
        &mut unavailable_sources,
    );
    let missing = missing_folders(&residence, &candidates, &persona, &reserved_guides);
    candidates.extend(missing);
    let (aliases, legacy) = alias_tables(&candidates, &reserved_guides);
    bind_persona(&mut candidates, &persona, &aliases);
    bind_replaced(&mut candidates, &persona, &choices, &replaced);
    apply_choices(&mut candidates, &choices, &legacy);
    let catalog_pins = apply_pin_limit(&mut candidates);

    let by_id: BTreeMap<_, _> = candidates
        .into_iter()
        .map(|candidate| (candidate.row.view.id.as_str().to_owned(), candidate))
        .collect();
    let revision_data: Vec<_> = by_id
        .values()
        .map(|candidate| (&candidate.row.view, &candidate.revision))
        .collect();
    let revision = digest(&(
        "skill-inventory-v1",
        residence,
        &unavailable_sources,
        &plugin_revision,
        revision_data,
    ));
    Inventory {
        revision,
        local_revision,
        unavailable_sources,
        plugin_revision,
        rows: by_id
            .into_iter()
            .map(|(id, candidate)| (id, candidate.row))
            .collect(),
        aliases,
        legacy,
        reserved_guides,
        catalog_guides: BTreeSet::new(),
        catalog_pins,
    }
}
