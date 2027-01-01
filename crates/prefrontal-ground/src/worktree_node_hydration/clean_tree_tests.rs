use super::*;
use std::fs;
use std::os::unix::fs::symlink;

#[test]
fn module_directory_probes_match_the_checkout_walk() {
    use super::super::{module_directories, skip_project_walk_name, workspace_packages};
    use std::collections::BTreeSet;

    fn walk(
        root: &Path,
        directory: &Path,
        packages: &BTreeSet<PathBuf>,
        paths: &mut Vec<PathBuf>,
    ) -> Result<(), String> {
        for entry in fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            if entry.file_name() == "node_modules" {
                let relative = path.strip_prefix(root).unwrap();
                if super::super::super::refuse_tracked_hydration_directory(root, relative).is_ok()
                    && packages.contains(relative.parent().unwrap())
                {
                    if !kind.is_dir() {
                        return Err(format!(
                            "worktree_node_install_incomplete: expected a real directory at {}",
                            path.display()
                        ));
                    }
                    paths.push(relative.to_owned());
                }
            } else if kind.is_dir()
                && !skip_project_walk_name(&path)
                && !super::super::super::hydration_context::excluded_directory(&path)
            {
                walk(root, &path, packages, paths)?;
            }
        }
        Ok(())
    }

    let scratch = prefrontal_core_store::ScratchDir::new("module-directory-probes");
    let root = scratch.path();
    super::super::super::git(root.to_str().unwrap(), &["init", "-q"]).unwrap();
    fs::write(
        root.join("package.json"),
        r#"{"workspaces":["packages/**"]}"#,
    )
    .unwrap();
    let outer = "packages/outer";
    let nested = "packages/outer/deep/inner";
    let wrong_case = "packages/wrong-case";
    let empty = "packages/empty";
    let embedded = "packages/embedded";
    for package in [outer, nested, wrong_case, empty, embedded] {
        let path = root.join(package);
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("package.json"), b"{}").unwrap();
    }
    fs::write(root.join(embedded).join(".git"), b"nested checkout").unwrap();
    fs::create_dir(root.join(wrong_case).join("Node_Modules")).unwrap();
    for package in ["", outer, nested, embedded, "unrelated"] {
        fs::create_dir_all(root.join(package).join("node_modules")).unwrap();
    }
    let packages = workspace_packages(root).unwrap();
    assert!(packages.contains(Path::new(empty)));
    assert!(packages.contains(Path::new(nested)));

    let mut walked = Vec::new();
    walk(root, root, &packages, &mut walked).unwrap();
    walked.sort();
    assert_eq!(module_directories(root).unwrap(), walked);
    assert_eq!(
        walked,
        [
            "node_modules",
            "packages/outer/deep/inner/node_modules",
            "packages/outer/node_modules"
        ]
        .map(PathBuf::from)
    );

    // The old walk rejects a workspace dependency root that is a symlink.
    symlink(
        root.join("node_modules"),
        root.join(empty).join("node_modules"),
    )
    .unwrap();
    assert_eq!(
        module_directories(root).unwrap_err(),
        walk(root, root, &packages, &mut Vec::new()).unwrap_err()
    );
}

#[test]
fn installed_facts_match_logical_payload_without_path_metadata_per_file() {
    let scratch = prefrontal_core_store::ScratchDir::new("installed-facts");
    let root = scratch.path();
    let target = root.join("node_modules");
    let member = root.join("packages/app/node_modules");
    let package = target.join(".bun/pkg@1.0.0/node_modules/pkg");
    super::super::super::git(root.to_str().unwrap(), &["init", "-q"]).unwrap();
    fs::create_dir_all(&package).unwrap();
    fs::create_dir_all(member.join("pkg")).unwrap();
    fs::write(
        root.join("package.json"),
        r#"{"workspaces":["packages/*"]}"#,
    )
    .unwrap();
    fs::write(root.join("packages/app/package.json"), r#"{"name":"app"}"#).unwrap();
    fs::write(package.join("index.js"), b"package").unwrap();
    fs::write(member.join("pkg/index.js"), b"member").unwrap();
    fs::write(root.join("outside.bin"), [0; 1024]).unwrap();
    symlink(".bun/pkg@1.0.0/node_modules/pkg", target.join("pkg")).unwrap();
    symlink(root.join("outside.bin"), package.join("external")).unwrap();
    symlink("missing", package.join("dangling")).unwrap();

    let expected = [
        (PathBuf::from("node_modules"), 7),
        (PathBuf::from("packages/app/node_modules"), 6),
    ];
    for (path, bytes) in &expected {
        assert_eq!(tracked_io::tree_payload(&root.join(path)), *bytes);
    }
    let directories = super::super::module_directories(root).unwrap();
    tracked_io::take_tree_payload_entries();
    let (facts, clean) =
        installed_facts(root, &directories, Some(&mut tree_stamp::Stamp::default()));
    assert_eq!(
        tracked_io::take_tree_payload_entries(),
        0,
        "clean installs must not stat files by path"
    );
    assert!(clean.is_ok());
    assert_eq!(facts.len(), expected.len());
    for (path, bytes) in expected {
        assert!(facts[&path].clean_tree);
        assert_eq!(facts[&path].payload_bytes, Some(bytes));
    }

    fs::write(package.join(".git"), b"nested checkout").unwrap();
    let (facts, clean) =
        installed_facts(root, &directories, Some(&mut tree_stamp::Stamp::default()));
    assert!(clean.is_err(), "an embedded checkout cannot seed a clone");
    assert!(!facts[Path::new("node_modules")].clean_tree);
    assert_eq!(facts[Path::new("node_modules")].payload_bytes, Some(22));
    assert!(facts[Path::new("packages/app/node_modules")].clean_tree);
}
