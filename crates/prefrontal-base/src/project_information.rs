use serde_json::{json, Value};

/// The optional project-information-v1 object shared by fleet and details reads.
pub fn value(
    id: Option<&str>,
    name: Option<&str>,
    roots: &[String],
    working_root: Option<&str>,
) -> Value {
    value_with_repository(id, name, roots, working_root, &mut |root| {
        crate::repository::for_root(std::path::Path::new(root))
    })
}

/// Share one config check across agents using the same root in a fleet rebuild.
pub fn repository_lookup() -> impl FnMut(&str) -> Option<crate::repository::Repository> {
    deduplicated_lookup(|root| crate::repository::for_root(std::path::Path::new(root)))
}

fn deduplicated_lookup(
    mut lookup: impl FnMut(&str) -> Option<crate::repository::Repository>,
) -> impl FnMut(&str) -> Option<crate::repository::Repository> {
    let mut repositories =
        std::collections::BTreeMap::<String, Option<crate::repository::Repository>>::new();
    move |root: &str| {
        if let Some(found) = repositories.get(root) {
            return found.clone();
        }
        let found = lookup(root);
        repositories.insert(root.to_owned(), found.clone());
        found
    }
}

pub fn value_with_repository(
    id: Option<&str>,
    name: Option<&str>,
    roots: &[String],
    working_root: Option<&str>,
    repository: &mut impl FnMut(&str) -> Option<crate::repository::Repository>,
) -> Value {
    let Some(id) = id else { return Value::Null };
    let mut project = json!({"id": id});
    if let Some(name) = name {
        project["name"] = json!(name);
    }
    if !roots.is_empty() {
        project["roots"] = json!(roots);
    }
    if let Some(working_root) = working_root {
        project["working_root"] = json!(working_root);
    }
    let root = working_or_single_root(roots, working_root);
    if let Some(repository) = root.and_then(repository) {
        project["repository"] = json!(repository);
    }
    project
}

/// Project roots have no primary. Without the agent's working root, a project
/// identifies a checkout only if it has exactly one registered root.
pub fn working_or_single_root<'a>(
    roots: &'a [String],
    working_root: Option<&'a str>,
) -> Option<&'a str> {
    working_root.or_else(|| match roots {
        [root] => Some(root.as_str()),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fleet_checks_each_distinct_root_only_once_including_missing_origins() {
        let mut checked = Vec::new();
        {
            let mut lookup = deduplicated_lookup(|root| {
                checked.push(root.to_owned());
                (root == "/known").then(|| crate::repository::Repository {
                    host: "github.com".into(),
                    owner: "team".into(),
                    name: "repo".into(),
                })
            });
            for _ in 0..40 {
                assert!(lookup("/known").is_some());
                assert!(lookup("/missing").is_none());
            }
        }
        assert_eq!(checked, ["/known", "/missing"]);
    }

    #[test]
    fn forty_agent_project_enrichment_cold_and_warm() {
        let root = prefrontal_core_store::ScratchDir::new("project-enrichment-timing");
        assert!(prefrontal_process::Command::new("git")
            .args(["init", "--quiet"])
            .arg(root.path())
            .status()
            .unwrap()
            .success());
        assert!(prefrontal_process::Command::new("git")
            .arg("-C")
            .arg(root.path())
            .args([
                "config",
                "remote.origin.url",
                "https://github.com/team/repository.git"
            ])
            .status()
            .unwrap()
            .success());
        let roots = vec![root.path().to_string_lossy().into_owned()];
        let start = std::time::Instant::now();
        for _ in 0..40 {
            std::hint::black_box(Value::Null);
        }
        let absent = start.elapsed();
        let start = std::time::Instant::now();
        let mut lookup = repository_lookup();
        let cold: Vec<_> = (0..40)
            .map(|_| {
                value_with_repository(Some("pj-timing"), Some("Timing"), &roots, None, &mut lookup)
            })
            .collect();
        let cold_time = start.elapsed();
        let start = std::time::Instant::now();
        let mut lookup = repository_lookup();
        let warm: Vec<_> = (0..40)
            .map(|_| {
                value_with_repository(Some("pj-timing"), Some("Timing"), &roots, None, &mut lookup)
            })
            .collect();
        let warm_time = start.elapsed();
        assert_eq!(cold, warm);
        assert_eq!(
            cold[0]["repository"],
            json!({"host":"github.com","owner":"team","name":"repository"})
        );
        println!(
            "PROJECT_ENRICHMENT_TIMING agents=40 unique_roots=1 absent_us={} cold_us={} warm_us={}",
            absent.as_micros(),
            cold_time.as_micros(),
            warm_time.as_micros()
        );
    }
}
