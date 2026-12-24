use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
    time::SystemTime,
};

type ConfigStamp = Vec<(PathBuf, Option<(u64, SystemTime)>)>;
type ConfigValue = Result<Option<String>, prefrontal_process::GitDeveloperToolsUnavailable>;

#[derive(Default)]
pub struct RepositoryCache {
    entries: Mutex<HashMap<PathBuf, (ConfigStamp, Option<Repository>)>>,
}

impl RepositoryCache {
    pub fn get(&self, root: &Path) -> Option<Repository> {
        self.read(root, config_value).ok().flatten()
    }

    fn read(
        &self,
        root: &Path,
        config_value: impl Fn(&Path, &str) -> ConfigValue,
    ) -> Result<Option<Repository>, prefrontal_process::GitDeveloperToolsUnavailable> {
        let configs = config_paths(root);
        let stamp: ConfigStamp = configs
            .iter()
            .map(|path| {
                let signature = std::fs::metadata(path)
                    .ok()
                    .and_then(|m| Some((m.len(), m.modified().ok()?)));
                (path.clone(), signature)
            })
            .collect();
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((previous, repository)) = entries.get(root) {
            if previous == &stamp {
                return Ok(repository.clone());
            }
        }
        // Read only checkout-local config: machine-wide remotes are not project identity.
        // Git handles config quoting; it is invoked only on a cold or changed config.
        let Some(config) = configs.first() else {
            entries.insert(root.to_owned(), (stamp, None));
            return Ok(None);
        };
        // A shim refusal is transient, not evidence that the remote is missing.
        let mut origin = config_value(config, "remote.origin.url")?;
        if let Some(worktree) = configs.get(1).filter(|path| path.is_file()) {
            let enabled = config_value(config, "extensions.worktreeConfig")?.is_some_and(|v| {
                matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "true" | "yes" | "on" | "1" | ""
                )
            });
            if enabled {
                origin = config_value(worktree, "remote.origin.url")?.or(origin);
            }
        }
        let repository = origin.as_deref().and_then(parse_remote);
        entries.insert(root.to_owned(), (stamp, repository.clone()));
        Ok(repository)
    }
}

fn config_value(config: &Path, key: &str) -> ConfigValue {
    if !config.is_file() {
        return Ok(None);
    }
    let output = match prefrontal_process::Command::git()
        .args(["config", "--file"])
        .arg(prefrontal_process::git_path(config).as_ref())
        .args(["--get", key])
        .env_remove("GIT_CONFIG_COUNT")
        .env_remove("GIT_CONFIG_PARAMETERS")
        .output()
    {
        Ok(output) => output,
        Err(error)
            if error.get_ref().is_some_and(|inner| {
                inner.is::<prefrontal_process::GitDeveloperToolsUnavailable>()
            }) =>
        {
            return Err(prefrontal_process::GitDeveloperToolsUnavailable);
        }
        Err(_) => return Ok(None),
    };
    Ok(output
        .status
        .success()
        .then(|| String::from_utf8(output.stdout).ok())
        .flatten())
}

pub fn for_root(root: &Path) -> Option<Repository> {
    static CACHE: OnceLock<RepositoryCache> = OnceLock::new();
    CACHE
        .get_or_init(|| {
            prefrontal_core::held_memory::register(|report| {
                if let Some(cache) = CACHE.get() {
                    report.collection("git.repositories", &cache.entries);
                }
            });
            RepositoryCache::default()
        })
        .get(root)
}

fn config_paths(root: &Path) -> Vec<PathBuf> {
    if !root.is_dir() {
        return Vec::new();
    }
    for ancestor in root.ancestors() {
        let dot_git = ancestor.join(".git");
        let git_dir = if dot_git.is_dir() {
            dot_git
        } else if let Ok(pointer) = std::fs::read_to_string(&dot_git) {
            let Some(path) = pointer.trim().strip_prefix("gitdir: ") else {
                return Vec::new();
            };
            ancestor.join(path)
        } else {
            continue;
        };
        let common = std::fs::read_to_string(git_dir.join("commondir"))
            .ok()
            .map(|path| git_dir.join(path.trim()))
            .unwrap_or_else(|| git_dir.clone());
        if !git_dir.join("HEAD").is_file() || !common.join("objects").is_dir() {
            return Vec::new();
        }
        return vec![common.join("config"), git_dir.join("config.worktree")];
    }
    Vec::new()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Repository {
    pub host: String,
    pub owner: String,
    pub name: String,
}
prefrontal_core::held_bytes!(Repository { host, owner, name });

/// Extract public repository coordinates, never URL credentials or a transport port.
pub fn parse_remote(remote: &str) -> Option<Repository> {
    let remote = remote.trim();
    if remote.chars().any(char::is_whitespace) {
        return None;
    }
    let normalized;
    let url = if let Some(scp) = remote.strip_prefix("git@") {
        let (host, path) = scp.split_once(':')?;
        if host.is_empty() || host.contains(['/', '@']) {
            return None;
        }
        normalized = format!("ssh://git@{host}/{path}");
        reqwest::Url::parse(&normalized).ok()?
    } else {
        reqwest::Url::parse(remote).ok()?
    };
    if !matches!(url.scheme(), "https" | "ssh") || url.query().is_some() || url.fragment().is_some()
    {
        return None;
    }
    let host = url.host_str()?.to_ascii_lowercase();
    let path = url.path().strip_prefix('/')?;
    let (owner, name) = path.rsplit_once('/')?;
    let suffix = name.len().saturating_sub(4);
    let name = if name
        .get(suffix..)
        .is_some_and(|tail| tail.eq_ignore_ascii_case(".git"))
    {
        &name[..suffix]
    } else {
        name
    };
    if owner
        .split('/')
        .chain(std::iter::once(name))
        .any(|segment| {
            segment.is_empty()
                || matches!(segment, "." | "..")
                || segment.contains(['%', ':', '@', '\\'])
        })
    {
        return None;
    }
    Some(Repository {
        host,
        owner: owner.to_owned(),
        name: name.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repository_cache_retries_after_shim_refusal_without_config_change() {
        let root = prefrontal_core_store::ScratchDir::new("project-repository-shim-refusal");
        let git_dir = root.join(".git");
        std::fs::create_dir_all(git_dir.join("objects")).unwrap();
        std::fs::write(git_dir.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        let config = git_dir.join("config");
        std::fs::write(
            &config,
            "[remote \"origin\"]\nurl = https://github.com/team/repo.git\n",
        )
        .unwrap();
        let cache = RepositoryCache::default();
        assert!(cache
            .read(root.path(), |_, _| Err(
                prefrontal_process::GitDeveloperToolsUnavailable
            ))
            .is_err());
        let repo = cache
            .read(root.path(), |path, key| {
                assert_eq!(path, config);
                assert_eq!(key, "remote.origin.url");
                Ok(Some("https://github.com/team/repo.git".into()))
            })
            .unwrap()
            .unwrap();
        assert_eq!(repo.name, "repo");
    }

    #[test]
    fn repository_cache_refreshes_when_git_config_changes() {
        let root = prefrontal_core_store::ScratchDir::new("project-repository-cache");
        assert!(prefrontal_process::Command::new("git")
            .args(["init", "--quiet"])
            .arg(root.path())
            .status()
            .unwrap()
            .success());
        let config = root.path().join(".git/config");
        let cache = RepositoryCache::default();
        assert_eq!(cache.get(root.path()), None);
        std::fs::write(
            &config,
            "[remote \"origin\"]\nurl = https://github.com/team/one.git\n",
        )
        .unwrap();
        let first = cache.get(root.path()).unwrap();
        assert_eq!(first.name, "one");
        assert_eq!(cache.get(root.path()), Some(first));
        assert_eq!(cache.get(&root.path().join("missing")), None);
        let metadata = std::fs::metadata(&config).unwrap();
        std::fs::write(
            &config,
            "[remote \"origin\"]\nurl = https://github.com/team/two.git\n",
        )
        .unwrap();
        std::fs::File::options()
            .write(true)
            .open(&config)
            .unwrap()
            .set_times(
                std::fs::FileTimes::new()
                    .set_modified(metadata.modified().unwrap() + std::time::Duration::from_secs(1)),
            )
            .unwrap();
        assert_eq!(std::fs::metadata(&config).unwrap().len(), metadata.len());
        assert_eq!(
            cache.get(root.path()).unwrap().name,
            "two",
            "mtime alone invalidates an equal-size config"
        );
        std::fs::write(
            &config,
            "[remote \"origin\"]\nurl = ssh://git@gitlab.example.com/group/subgroup/second.git\n",
        )
        .unwrap();
        let changed = cache.get(root.path()).unwrap();
        assert_eq!(changed.host, "gitlab.example.com");
        assert_eq!(changed.owner, "group/subgroup");
        assert_eq!(changed.name, "second");
        std::fs::write(&config, "[core]\nbare = false\n").unwrap();
        assert_eq!(cache.get(root.path()), None);
        let not_git = prefrontal_core_store::ScratchDir::new("project-repository-not-git");
        assert_eq!(cache.get(not_git.path()), None);
    }

    #[test]
    fn remote_coordinates_accept_transports_and_strip_credentials() {
        for remote in [
            "https://GitHub.COM/example/repository.git",
            "https://user:secret@github.com/example/repository",
            "git@GitHub.COM:example/repository.git",
            "ssh://git:secret@GitHub.COM:2222/example/repository.git",
            "ssh://GitHub.COM/example/repository",
        ] {
            let parsed = parse_remote(remote).unwrap();
            assert_eq!(parsed.host, "github.com", "{remote}");
            assert_eq!(parsed.owner, "example", "{remote}");
            assert_eq!(parsed.name, "repository", "{remote}");
            assert!(!serde_json::to_string(&parsed).unwrap().contains("secret"));
        }
        let parsed = parse_remote("git@gitlab.example.com:group/subgroup/project.git").unwrap();
        assert_eq!(parsed.host, "gitlab.example.com");
        assert_eq!(parsed.owner, "group/subgroup");
        assert_eq!(parsed.name, "project");
    }

    #[test]
    fn remote_coordinates_reject_non_repository_urls() {
        for remote in [
            "",
            "/local/repo",
            "../repo.git",
            "file:///owner/repo.git",
            "http://github.com/owner/repo",
            "git://github.com/owner/repo",
            "https://github.com/repo",
            "https://github.com/owner/",
            "https://github.com/owner/.git",
            "https://github.com/owner//repo",
            "https://github.com/owner/repo?token=secret",
            "https://github.com/owner/repo#readme",
            "user@example.com:owner/repo",
            "git@example.com:/owner/repo",
            "https://example.com/owner/re po",
        ] {
            assert!(parse_remote(remote).is_none(), "accepted {remote}");
        }
    }
}
