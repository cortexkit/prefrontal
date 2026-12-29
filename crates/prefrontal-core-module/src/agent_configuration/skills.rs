use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use prefrontal_base::catalog_blob::BlobCache;
use prefrontal_base::catalog_generation::{package_marker, CatalogPin, PackageKind, SkillMarker};
use prefrontal_base::catalog_install::InstalledPackages;
use prefrontal_base::fetch_plan::head_selection::capability_knowhow_id;
use prefrontal_base::knowhow;
use prefrontal_base::skill_inventory::{
    self, FileScope, FileSkill, GithubReference, GuideKey, Inventory, InventoryInputs,
    MarkerVerdict, PackageInstallation, PackageMember, PackagePin, PackageRevision, PersonaEntry,
    PersonaTier, PluginListing, PluginSkill, SkillMetadata, SourceKind, UnavailableSource,
    VerifiedDisplay,
};
use prefrontal_core_store::agent_configuration::AgentConfigurationItem;
use prefrontal_core_store::agent_registry::AgentRow;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use serde_json::{json, Value};

use super::{persona, store_refusal, ManagerRuntime, PersonaLists};
use crate::plugin_access::{Plugin, State};
use crate::plugin_skills;

pub(super) mod choices;
#[cfg(test)]
mod tests;
pub(super) mod view;

const SKILL_DIRS: [&str; 2] = [".agents/skills", ".cortexkit/skills"];
pub(super) const PACKAGE_MEMBER: &str = "skill";

pub(super) fn project_folder<'a>(
    binding: Option<&'a RunnerHeadBinding>,
    initial: Option<&'a str>,
    address: Option<&'a Value>,
) -> Option<&'a Path> {
    [
        binding.map(|binding| binding.project_root.as_str()),
        initial,
        address.and_then(|address| address["project_root"].as_str()),
    ]
    .into_iter()
    .flatten()
    .map(Path::new)
    .find(|path| path.is_absolute() && *path != Path::new("/"))
}

pub(super) fn address(agent: &AgentRow) -> Option<Value> {
    serde_json::from_str(&agent.residence.as_ref()?.address_json).ok()
}

fn residence(agent: Option<&AgentRow>) -> String {
    agent
        .and_then(|agent| agent.residence.as_ref())
        .map(|residence| json!([residence.machine_id, residence.epoch]).to_string())
        .unwrap_or_default()
}

#[derive(Clone, Debug, Default)]
pub(super) struct LocalSources {
    // Files carry verified metadata and private routing paths, never bodies.
    pub files: Vec<FileSkill>,
    pub unavailable: BTreeSet<UnavailableSource>,
}

pub(super) type HomeFolders = BTreeMap<String, PathBuf>;

impl LocalSources {
    pub(super) fn home_folders(&self) -> HomeFolders {
        let mut seen = BTreeSet::new();
        let mut folders = BTreeMap::new();
        // Discovery puts Agent Skills first. A placed package or GitHub skill
        // occupies its folder name but is offered under its installed identity.
        for file in &self.files {
            let FileScope::Shared { root } = &file.scope else {
                continue;
            };
            if let Some(name) = file
                .relative_folder
                .to_str()
                .filter(|name| skill_inventory::is_folder_skill_name(name))
            {
                if seen.insert(name) && matches!(file.marker, MarkerVerdict::Unmarked) {
                    folders.insert(name.to_owned(), root.clone());
                }
            }
        }
        folders
    }
}

fn marker_verdict(root: &Path, cache: Option<&BlobCache>) -> Option<MarkerVerdict> {
    let verified = SkillMarker::verify_installed(root, None, cache);
    if let Some(SkillMarker::Github(entry)) = &verified {
        return Some(MarkerVerdict::Verified {
            reference: GithubReference::new(entry.name())?,
            commit: entry.commit().to_owned(),
            content_sha256: entry.content_sha256().to_owned(),
            display: VerifiedDisplay::default(),
        });
    }
    let package = package_marker(root)?;
    Some(MarkerVerdict::Package {
        package: package.package().to_owned(),
        version: package.version().to_owned(),
        archive_sha256: package.archive_sha256().to_owned(),
        intact: verified.is_some(),
    })
}

fn scan_directory(
    output: &mut Vec<FileSkill>,
    root: &Path,
    scope: FileScope,
    relative: &Path,
    verify_marker: bool,
    cache: Option<&BlobCache>,
) -> bool {
    let (skills, complete) = knowhow::scan_skill_directory(root, "");
    output.extend(skills.into_iter().map(|(skill, title)| {
        let marker = if verify_marker {
            marker_verdict(&skill.root, cache).unwrap_or(MarkerVerdict::Unmarked)
        } else {
            MarkerVerdict::Unmarked
        };
        FileSkill {
            scope: scope.clone(),
            relative_folder: relative.join(skill.id),
            metadata: SkillMetadata {
                readable_title: title.or(Some(skill.title)),
                description: skill.oneliner,
            },
            marker,
        }
    }));
    complete
}

fn discover(
    project: Option<&Path>,
    home: Option<&Path>,
    cache: Option<&BlobCache>,
) -> LocalSources {
    let mut sources = LocalSources::default();
    let mut scan = |root: &Path, scope, relative: &Path, verify, kind| {
        if !scan_directory(&mut sources.files, root, scope, relative, verify, cache) {
            sources.unavailable.insert(UnavailableSource::new(kind));
        }
    };
    if let Some(project) = project {
        let checkout =
            knowhow::main_checkout_root(project).unwrap_or_else(|| project.to_path_buf());
        let checkout = checkout.canonicalize().unwrap_or(checkout);
        for dir in SKILL_DIRS {
            scan(
                &checkout.join(dir),
                FileScope::Project {
                    checkout: checkout.clone(),
                },
                Path::new(dir),
                false,
                SourceKind::Project,
            );
        }
    }
    if let Some(home) = home.filter(|home| !home.as_os_str().is_empty()) {
        for dir in SKILL_DIRS {
            let path = home.join(dir);
            let root = path.canonicalize().unwrap_or_else(|_| path.clone());
            scan(
                &path,
                FileScope::Shared { root },
                Path::new(""),
                dir == SKILL_DIRS[0],
                SourceKind::Shared,
            );
        }
    }
    sources
}

pub(super) fn local_sources(project: Option<&Path>, cache: Option<&BlobCache>) -> LocalSources {
    discover(project, prefrontal_base::user_home().as_deref(), cache)
}

/// Whether the persona names an installed skill, itself or through a GitHub
/// reference whose folder it took.
fn listed(installed: &InstalledPackages, lists: &PersonaLists, name: &str) -> bool {
    let names = |name: &str| lists.skills.iter().any(|skill| skill.skill == name);
    names(name)
        || installed
            .replaced_skills()
            .any(|(reference, package)| package == name && names(reference))
}

/// The skill packages an agent on this persona is offered.
pub(super) fn packages(installed: &InstalledPackages, lists: &PersonaLists) -> Vec<PackagePin> {
    packages_where(installed, lists, |pin| {
        pin.root || listed(installed, lists, &pin.name)
    })
}

/// Every installed skill package, also those only another package brought.
pub(super) fn all_packages(installed: &InstalledPackages, lists: &PersonaLists) -> Vec<PackagePin> {
    packages_where(installed, lists, |_| true)
}

fn packages_where(
    installed: &InstalledPackages,
    lists: &PersonaLists,
    offered: impl Fn(&CatalogPin) -> bool,
) -> Vec<PackagePin> {
    let mut inputs: Vec<_> = installed
        .pins()
        .filter(|pin| pin.kind == PackageKind::Skill && offered(pin))
        .filter(|pin| {
            !installed
                .status(pin)
                .is_some_and(|status| status.state.blocked())
        })
        .filter_map(|pin| {
            if let Some(github) = &pin.github {
                return Some(PackagePin::Github {
                    package: pin.name.clone(),
                    reference: GithubReference::new(github.name())?,
                });
            }
            Some(PackagePin::Member {
                // The catalog skill format has one callable member. The archive's
                // mutable entry path is not a second independently selectable member.
                member: PackageMember {
                    package: pin.name.clone(),
                    member_key: PACKAGE_MEMBER.into(),
                },
                installation: PackageInstallation::Installed {
                    revision: PackageRevision {
                        version: pin.version.clone(),
                        manifest_sha256: pin.manifest_sha256.clone(),
                        archive_sha256: pin.archive_sha256.clone(),
                    },
                    metadata: SkillMetadata {
                        readable_title: None,
                        description: installed
                            .skill_description(&pin.name)
                            .unwrap_or_default()
                            .into(),
                    },
                    display: VerifiedDisplay {
                        title: installed.skill_title(&pin.name).map(str::to_owned),
                        publisher: pin
                            .publisher
                            .as_ref()
                            .map(|publisher| publisher.scope.clone()),
                    },
                },
            })
        })
        .collect();
    inputs.extend(
        installed
            .replaced_skills()
            .filter_map(|(reference, package)| {
                Some(PackagePin::Replaced {
                    reference: GithubReference::new(reference)?,
                    package: package.to_owned(),
                })
            }),
    );
    #[cfg(any(test, feature = "test-support"))]
    inputs.extend(super::test_support::skill_package_pins());
    let mut represented: BTreeSet<_> = inputs
        .iter()
        .filter_map(|pin| match pin {
            PackagePin::Member { member, .. } => Some(member.package.clone()),
            PackagePin::Github { package, .. } => Some(package.clone()),
            PackagePin::Replaced { .. } => None,
        })
        .collect();
    for skill in &lists.skills {
        let package = &skill.skill;
        if super::model::is_catalog(package) && represented.insert(package.clone()) {
            inputs.push(PackagePin::Member {
                member: PackageMember {
                    package: package.clone(),
                    member_key: PACKAGE_MEMBER.into(),
                },
                installation: if installed.blocked_package(package) {
                    PackageInstallation::Unavailable
                } else {
                    PackageInstallation::NotInstalled
                },
            });
        }
    }
    inputs
}

pub(super) fn persona_entries(lists: &PersonaLists) -> Vec<PersonaEntry> {
    lists
        .skills
        .iter()
        .cloned()
        .map(|skill| {
            let tier = if lists.explicit_skills.contains(&skill.skill) {
                PersonaTier::SkillSettings
            } else if lists.catalog_skill_defaults.contains(&skill.skill) {
                PersonaTier::CatalogPin
            } else {
                PersonaTier::Inherited
            };
            PersonaEntry { tier, skill }
        })
        .collect()
}

pub(super) fn resolve_local(
    agent: Option<&AgentRow>,
    local: LocalSources,
    packages: Vec<PackagePin>,
    lists: &PersonaLists,
    items: &[AgentConfigurationItem],
) -> Inventory {
    resolve(
        agent,
        local,
        packages,
        lists,
        items,
        PluginListing::Unavailable,
        Vec::new(),
    )
}

fn resolve(
    agent: Option<&AgentRow>,
    local: LocalSources,
    packages: Vec<PackagePin>,
    lists: &PersonaLists,
    items: &[AgentConfigurationItem],
    plugins: PluginListing,
    guide_keys: Vec<GuideKey>,
) -> Inventory {
    let inventory = skill_inventory::resolve(InventoryInputs {
        residence: residence(agent),
        files: local.files,
        packages,
        plugins,
        guide_keys,
        persona: persona_entries(lists),
        choices: choices::stored(items),
        unavailable_sources: local.unavailable,
    });
    if let Some(agent) = agent {
        crate::plugin_access::observe_local_skills(&agent.agent_id, &inventory.local_revision);
    }
    inventory
}

fn plugin_listing(snapshot: &plugin_skills::Snapshot) -> PluginListing {
    let Some(revision) = snapshot.revision.clone() else {
        return PluginListing::Unavailable;
    };
    PluginListing::Accepted {
        revision,
        partial: !snapshot.unavailable_sources.is_empty(),
        skills: snapshot
            .skills
            .iter()
            .map(|skill| PluginSkill {
                producer_id: skill.id.clone(),
                name: skill.name.clone(),
                package: skill.source.package.clone(),
                plugin_title: skill.source.plugin_title.clone(),
                title: skill.title.clone(),
                description: skill.description.clone(),
                guide: skill.guide,
            })
            .collect(),
    }
}

/// The plugins whose skills Service Connections couldn't read this time. Such a
/// skill is missing from the inventory without being gone.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum UnreadPlugins {
    /// Not even the plugins turned on for the Fonso are known.
    All,
    Packages(BTreeSet<String>),
}

impl UnreadPlugins {
    pub(super) fn is_empty(&self) -> bool {
        matches!(self, Self::Packages(packages) if packages.is_empty())
    }

    pub(super) fn may_hide(&self, package: &str) -> bool {
        match self {
            Self::All => true,
            Self::Packages(packages) => packages.contains(package),
        }
    }
}

pub(super) struct ResolvedSkills {
    pub inventory: Inventory,
    pub home_folders: HomeFolders,
    /// `None` when the plugins changed while they were listed, so what is
    /// missing from the inventory proves nothing.
    pub unread_plugins: Option<UnreadPlugins>,
    /// The plugin list the inventory was made from. A reader that also shows
    /// the plugins uses this one, so the two can't disagree.
    pub plugins: Result<Vec<Plugin>, String>,
    /// The capability tags of plugins that are on and whose guide only the tool
    /// catalog has. An MCP server that the person added is such a plugin: it has
    /// no package with skill files.
    pub catalog_guides: BTreeSet<String>,
}

impl ManagerRuntime {
    pub(super) async fn skill_project_folder(
        &self,
        agent: &AgentRow,
        binding: Option<&RunnerHeadBinding>,
    ) -> Option<PathBuf> {
        let address = address(agent);
        if let Some(folder) = project_folder(binding, None, address.as_ref()) {
            return Some(folder.to_path_buf());
        }
        self.inventory_head_folder(agent).await.map(PathBuf::from)
    }

    pub(super) async fn resolved_skills(
        &self,
        agent: &AgentRow,
        root: Option<&Path>,
        installed: &InstalledPackages,
        lists: &PersonaLists,
        items: &[AgentConfigurationItem],
    ) -> ResolvedSkills {
        self.resolved_skills_with_snapshot(agent, root, installed, lists, items, None)
            .await
            .0
    }

    pub(super) async fn resolved_skills_with_snapshot(
        &self,
        agent: &AgentRow,
        root: Option<&Path>,
        installed: &InstalledPackages,
        lists: &PersonaLists,
        items: &[AgentConfigurationItem],
        snapshot: Option<plugin_skills::Snapshot>,
    ) -> (ResolvedSkills, plugin_skills::Snapshot) {
        let client = self.plugin_skills();
        let listing = async {
            match snapshot {
                Some(snapshot) => snapshot,
                None => client.list(&agent.agent_id).await,
            }
        };
        let access = self.plugin_access();
        let cache = BlobCache::for_database(&self.core_ctx.sqlite_path);
        let root = root.map(Path::to_path_buf);
        let scan =
            tokio::task::spawn_blocking(move || local_sources(root.as_deref(), Some(&cache)));
        let granted = async {
            let plugins = access.list(&agent.agent_id).await;
            let tags = match plugins.clone() {
                Ok(plugins) => access.listed_tags(&agent.agent_id, plugins).await,
                Err(error) => Err(error),
            };
            (plugins, tags)
        };
        let (snapshot, (plugins, tags), local) = tokio::join!(listing, granted, scan);
        let local = local.unwrap_or_else(|error| {
            tracing::warn!(%error, "skill directory scan did not finish");
            LocalSources {
                files: Vec::new(),
                unavailable: [SourceKind::Project, SourceKind::Shared]
                    .map(UnavailableSource::new)
                    .into_iter()
                    .collect(),
            }
        });
        let packages = packages(installed, lists);
        let current = snapshot.ensure_current().is_ok();
        let unread_plugins = current.then(|| match (&plugins, &tags) {
            (Ok(plugins), Ok(_)) => {
                let unread = |package: &String| {
                    snapshot.revision.is_none()
                        || snapshot
                            .unavailable_sources
                            .iter()
                            .any(|source| source.package.as_ref() == Some(package))
                };
                UnreadPlugins::Packages(
                    plugins
                        .iter()
                        .filter(|plugin| plugin.state == State::Granted)
                        .map(|plugin| plugin.package.clone())
                        .filter(unread)
                        .collect(),
                )
            }
            _ => UnreadPlugins::All,
        });
        let catalog_guides: BTreeSet<_> = match (&unread_plugins, &tags) {
            (Some(unread), Ok(tags)) => tags
                .iter()
                .filter(|tag| {
                    cortexkit_role_tool_provider::plugin_package_for_tag(tag).is_some_and(
                        |package| {
                            !unread.may_hide(&package)
                                && !snapshot
                                    .skills
                                    .iter()
                                    .any(|skill| skill.guide && skill.source.package == package)
                        },
                    )
                })
                .cloned()
                .collect(),
            _ => BTreeSet::new(),
        };
        let guide_keys = tags
            .unwrap_or_default()
            .into_iter()
            .filter_map(|tag| {
                let package = cortexkit_role_tool_provider::plugin_package_for_tag(&tag)?;
                let id = capability_knowhow_id(&tag);
                let tag = id.strip_prefix("tool-plugin-")?.to_owned();
                Some(GuideKey { tag, package })
            })
            .collect::<Vec<_>>();
        let listing = if current {
            plugin_listing(&snapshot)
        } else {
            PluginListing::Unavailable
        };
        let home_folders = local.home_folders();
        let mut inventory = resolve(
            Some(agent),
            local,
            packages,
            lists,
            items,
            listing,
            guide_keys,
        );
        inventory.allow_catalog_guides(
            catalog_guides
                .iter()
                .map(|tag| capability_knowhow_id(tag))
                .collect(),
        );
        let resolved = ResolvedSkills {
            inventory,
            home_folders,
            catalog_guides,
            unread_plugins,
            plugins,
        };
        (resolved, snapshot)
    }
}

pub(super) fn applied_persona_matches(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    agent: &str,
    configured: &persona::Configured,
    installed: &InstalledPackages,
) -> Result<bool, subc_protocol::ErrorBody> {
    let applied = store.applied_catalog_plan(agent).map_err(store_refusal)?;
    let desired = match &configured.source {
        persona::Source::Local => configured.persona.version.as_deref(),
        persona::Source::Catalog { material_key, .. } => Some(material_key.as_str()),
        persona::Source::Unready => return Ok(false),
    };
    if let Some(applied) = applied {
        return Ok(
            applied.persona == configured.persona.id && applied.material_key.as_deref() == desired
        );
    }
    // Older catalog plans record the active persona revision but not the
    // applied package and material key used in the plan signature.
    let Some(known) = installed.persona(&configured.persona.id) else {
        return Ok(false);
    };
    let active = store
        .catalog_plan_inputs(agent)
        .map_err(store_refusal)?
        .applied_revision;
    Ok(active.as_deref() == Some(known.revision().source_revision_hash.as_str()))
}
