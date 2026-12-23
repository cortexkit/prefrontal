use std::collections::{BTreeMap, BTreeSet};

use crate::catalog_consumer::CatalogConsumer;
use crate::catalog_install::InstalledPackages;
use crate::skill_inventory::{FileScope, Inventory, Location, Lookup, SkillRow, Source};

use super::{read_bundle, render_file, unknown_skill, CatalogEntry, SearchPlan, Skill};

pub(super) const PACKAGE_SOURCE: &str = "package";

/// Rank only the sources admitted by this request's inventory. Internal ids
/// stay source-qualified even when the result can use a shorter lookup key.
pub struct ResolvedSearch {
    pub(super) entries: Vec<CatalogEntry>,
    references: BTreeMap<String, String>,
    exact: Option<String>,
    packages: BTreeSet<String>,
    summaries: bool,
}

impl ResolvedSearch {
    pub fn new(
        inventory: &Inventory,
        installed: &InstalledPackages,
        query: &str,
        generated: Vec<Skill>,
    ) -> Self {
        let packages = searchable_packages(installed);
        let mut visible_packages = BTreeSet::new();
        let mut summaries = false;
        let mut references = BTreeMap::new();
        let mut entries: Vec<_> = inventory
            .rows()
            .filter(|row| row.visible())
            .filter_map(|row| {
                let mut skill = match row.location.as_ref()? {
                    Location::File { .. } => {
                        let skill = file_skill(row)?;
                        visible_packages.extend(placed_package(row).map(str::to_owned));
                        skill
                    }
                    Location::Package(member) if packages.contains(member.package.as_str()) => {
                        visible_packages.insert(member.package.clone());
                        summaries = true;
                        metadata_skill(row, PACKAGE_SOURCE)
                    }
                    Location::Package(_) => return None,
                    Location::Plugin { .. } => metadata_skill(row, "plugin_package"),
                };
                let reference = inventory.reference_for(row);
                skill.id = row.view.id.as_str().to_owned();
                if let Some(alias) = &row.file_alias {
                    skill.keywords.push(alias.clone());
                }
                skill.keywords.push(reference.to_owned());
                skill.keywords.push(skill.oneliner.clone());
                references.insert(skill.id.clone(), reference.to_owned());
                Some(CatalogEntry {
                    directory: Default::default(),
                    skill,
                })
            })
            .collect();
        let mut generated_ids = BTreeSet::new();
        entries.extend(
            generated
                .into_iter()
                .filter(|skill| matches!(inventory.lookup(&skill.id), Lookup::NotFound))
                .filter(|skill| generated_ids.insert(skill.id.clone()))
                .map(|skill| CatalogEntry {
                    directory: Default::default(),
                    skill,
                }),
        );
        let exact = match inventory.lookup(query.trim()) {
            Lookup::Visible(row) => Some(row.view.id.as_str().to_owned()),
            _ => None,
        };
        Self {
            entries,
            references,
            exact,
            packages: visible_packages,
            summaries,
        }
    }

    /// The installed skill packages this search can return.
    pub fn packages(&self) -> &BTreeSet<String> {
        &self.packages
    }

    /// Whether some of them have no folder, so that only their publisher's
    /// summary stands for them.
    pub fn has_package_summaries(&self) -> bool {
        self.summaries
    }

    pub(super) fn plan(&self, entries: Vec<Skill>, query: &str) -> SearchPlan {
        SearchPlan::with_references(
            entries,
            query,
            self.references.clone(),
            self.exact.as_deref(),
        )
    }

    pub fn unknown(inventory: &Inventory, installed: &InstalledPackages, id: &str) -> String {
        let packages = searchable_packages(installed);
        unknown_skill(
            id,
            inventory
                .rows()
                .filter(|row| row.visible())
                .filter(|row| match &row.location {
                    Some(Location::Package(member)) => packages.contains(member.package.as_str()),
                    _ => true,
                })
                .map(|row| inventory.reference_for(row)),
        )
    }
}

fn searchable_packages(installed: &InstalledPackages) -> BTreeSet<&str> {
    installed
        .pins()
        .filter(|pin| pin.github.is_none())
        .filter(|pin| {
            matches!(
                CatalogConsumer::installed_skill_search_summary(installed, pin),
                Ok(Some(_))
            )
        })
        .map(|pin| pin.name.as_str())
        .collect()
}

fn metadata_skill(row: &SkillRow, source: &str) -> Skill {
    Skill {
        id: row.view.id.as_str().to_owned(),
        name: None,
        title: row.view.title.clone(),
        oneliner: row.view.description.clone(),
        keywords: Vec::new(),
        body: String::new(),
        source: source.into(),
        root: Default::default(),
    }
}

/// Open the exact folder verified by this request's discovery, not a second
/// lookup by basename. An unreadable bundle cannot fall through to a shadow.
pub fn read_resolved_file(row: &SkillRow) -> Option<String> {
    row.visible()
        .then(|| file_skill(row))
        .flatten()
        .as_ref()
        .map(render_file)
}

/// The package a skill in the shared folder was placed from.
pub fn placed_package(row: &SkillRow) -> Option<&str> {
    match (&row.view.source, &row.location) {
        (Source::Package { package, .. }, Some(Location::File { .. })) => Some(package),
        _ => None,
    }
}

fn file_skill(row: &SkillRow) -> Option<Skill> {
    let Location::File {
        scope,
        relative_folder,
    } = row.location.as_ref()?
    else {
        return None;
    };
    let (parent, source) = match scope {
        FileScope::Project { checkout } => (checkout, "project"),
        FileScope::Shared { root } if placed_package(row).is_some() => (root, PACKAGE_SOURCE),
        FileScope::Shared { root } => {
            let legacy = crate::user_home()
                .map(|home| home.join(super::LEGACY_SKILLS_DIR))
                .and_then(|path| path.canonicalize().ok());
            (
                root,
                if legacy.as_ref() == Some(root) {
                    "user"
                } else {
                    "shared"
                },
            )
        }
    };
    let root = parent.join(relative_folder);
    let path = root.join("SKILL.md");
    if !path.metadata().ok()?.is_file() {
        return None;
    }
    let content = std::fs::read_to_string(path).ok()?;
    let folder = relative_folder.file_name()?.to_str()?;
    let (mut skill, _) = read_bundle(folder, source, &content, root).ok()?;
    if source == PACKAGE_SOURCE {
        skill.keywords.push(folder.to_owned());
    }
    if skill.oneliner.is_empty() {
        // An older package's file has no front matter. The package names it.
        skill.title.clone_from(&row.view.title);
        skill.oneliner.clone_from(&row.view.description);
    }
    Some(skill)
}
