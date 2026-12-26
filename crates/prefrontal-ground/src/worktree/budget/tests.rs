use super::*;
use crate::core_config::applied::fixtures::scoped_user;
use intent::CrashPoint;
use prefrontal_test_support::ScratchDir;
use std::fs;
use std::path::PathBuf;

struct Fixture {
    scratch: ScratchDir,
    repo: PathBuf,
    parent: PathBuf,
    cfg: WorktreesConfig,
}

impl Fixture {
    fn new() -> Self {
        let scratch = ScratchDir::new("build-budget-intent");
        let repo = scratch.path().join("repo");
        fs::create_dir(&repo).unwrap();
        let repo = repo.canonicalize().unwrap();
        fs::write(repo.join("Cargo.toml"), "[workspace]\n").unwrap();
        for args in [
            &["init", "-q", "-b", "main"][..],
            &["add", "Cargo.toml"],
            &[
                "-c",
                "user.name=Budget Test",
                "-c",
                "user.email=budget@example.com",
                "commit",
                "-qm",
                "init",
            ],
        ] {
            assert!(prefrontal_process::Command::new("git")
                .current_dir(&repo)
                .args(args)
                .status()
                .unwrap()
                .success());
        }
        let root = scratch.path().join("worktrees");
        let parent = root.join(super::super::sha256_hex16(repo.to_str().unwrap()));
        fs::create_dir_all(&parent).unwrap();
        let cfg = WorktreesConfig {
            root: Some(root.to_str().unwrap().into()),
            ..Default::default()
        };
        Self {
            scratch,
            repo,
            parent,
            cfg,
        }
    }

    fn create_checkout(&self, parent: &Path) -> TaskWorktree {
        fs::create_dir_all(parent).unwrap();
        let path = parent.join("task");
        assert!(prefrontal_process::Command::new("git")
            .current_dir(&self.repo)
            .args(["worktree", "add", "--detach", "-q"])
            .arg(&path)
            .status()
            .unwrap()
            .success());
        TaskWorktree::new(
            path.to_str().unwrap().into(),
            String::new(),
            String::new(),
            self.repo.to_str().unwrap().into(),
            false,
            false,
            Vec::new(),
        )
    }

    fn cargo(&self, name: &str) -> PathBuf {
        self.parent.join(".cargo").join(name)
    }

    fn prepare(&self, worktree: &TaskWorktree) -> Result<(), String> {
        ensure_worktree_build_budget(worktree, &self.cfg)
    }
}

fn threads(count: u64) -> impl Drop {
    scoped_user(serde_json::json!({"workers":{"test_threads":count}}))
}

#[cfg(unix)]
#[test]
fn legacy_container_alias_requires_source_registration_before_any_budget_write() {
    use std::os::unix::fs::symlink;
    let fixture = Fixture::new();
    let foreign = Fixture::new();
    let _settings = scoped_user(serde_json::json!({}));
    let alias = fixture.scratch.path().join("container-alias");
    let mut worktree = fixture.create_checkout(&fixture.parent);
    let other = foreign.create_checkout(&foreign.parent);
    symlink(&foreign.parent, &alias).unwrap();
    worktree.path = alias.join("task").to_str().unwrap().into();
    maybe_write_worktree_cargo_config(fixture.repo.to_str().unwrap(), &alias);
    assert!(!foreign.parent.join(".cargo").exists());
    assert!(fixture
        .prepare(&worktree)
        .unwrap_err()
        .contains("unregistered checkout"));
    assert!(!foreign.parent.join(".cargo").exists());
    assert!(Path::new(&other.path).join(".git").exists());
    fs::remove_file(&alias).unwrap();
    symlink(&fixture.parent, &alias).unwrap();
    fixture.prepare(&worktree).unwrap();
    assert!(fixture.cargo(CONFIG).is_file());
}

#[test]
fn fresh_budget_intent_recovers_after_config_was_published_before_git_created_the_checkout() {
    let fixture = Fixture::new();
    let _settings = scoped_user(serde_json::json!({"workers":{"build_jobs":4}}));
    intent::interrupt_next(CrashPoint::Config);
    assert!(converge(&fixture.repo, &fixture.parent, None)
        .unwrap_err()
        .contains("simulated"));
    let published = fs::read_to_string(fixture.cargo(CONFIG)).unwrap();
    assert!(published.contains("RUST_TEST_THREADS = \"2\""));
    assert!(published.contains("rustc-wrapper ="));
    assert!(!fixture.cargo(MARKER).exists());
    let journal = fs::read_to_string(fixture.cargo(intent::NAME)).unwrap();
    assert!(
        !journal.contains("RUST_TEST_THREADS") && !journal.contains(fixture.repo.to_str().unwrap())
    );
    converge(&fixture.repo, &fixture.parent, None).unwrap();
    assert_eq!(
        fs::read_to_string(fixture.cargo(intent::NAME)).unwrap(),
        journal
    );
    assert!(!fixture.cargo(MARKER).exists());

    let worker = fixture.create_checkout(&fixture.parent);
    {
        let cargo = open_root(&fixture.parent.join(".cargo")).unwrap();
        let active = files::open_intent(&cargo).unwrap();
        active.try_lock().unwrap();
        assert!(fixture.prepare(&worker).is_err());
        assert!(!fixture.cargo(MARKER).exists());
    }
    fixture.prepare(&worker).unwrap();
    assert_eq!(
        fs::read_to_string(fixture.cargo(CONFIG)).unwrap(),
        published
    );
    assert_eq!(fs::read_to_string(fixture.cargo(MARKER)).unwrap(), "2\n");
    assert!(!fixture.cargo(intent::NAME).exists());
}

#[test]
fn reused_budget_pair_recovers_at_each_publication_boundary() {
    for (point, config_changed, marker_changed) in [
        (CrashPoint::Intent, false, false),
        (CrashPoint::Config, true, false),
        (CrashPoint::Marker, true, true),
    ] {
        let fixture = Fixture::new();
        let worker = fixture.create_checkout(&fixture.parent);
        {
            let _settings = threads(4);
            fixture.prepare(&worker).unwrap();
        }
        let before = fs::read_to_string(fixture.cargo(CONFIG)).unwrap();
        let before = format!("{before}\n[target.example]\nkept = true\n");
        fs::write(fixture.cargo(CONFIG), &before).unwrap();
        let after = before.replace("TEST_THREADS = \"4\"", "TEST_THREADS = \"2\"");
        let _settings = threads(2);
        intent::interrupt_next(point);
        assert!(
            fixture.prepare(&worker).unwrap_err().contains("simulated"),
            "{point:?}"
        );
        assert_eq!(
            fs::read_to_string(fixture.cargo(CONFIG)).unwrap(),
            if config_changed {
                after.as_str()
            } else {
                before.as_str()
            }
        );
        assert_eq!(
            fs::read_to_string(fixture.cargo(MARKER)).unwrap(),
            if marker_changed { "2\n" } else { "4\n" }
        );
        assert!(fixture.cargo(intent::NAME).is_file());
        fixture.prepare(&worker).unwrap();
        assert_eq!(fs::read_to_string(fixture.cargo(CONFIG)).unwrap(), after);
        assert_eq!(fs::read_to_string(fixture.cargo(MARKER)).unwrap(), "2\n");
        assert!(!fixture.cargo(intent::NAME).exists());
    }
}

#[test]
fn interrupted_budget_pair_refuses_unrecognized_config_marker_or_publication_order() {
    for changed in ["config", "marker", "order", "intent"] {
        let fixture = Fixture::new();
        let worker = fixture.create_checkout(&fixture.parent);
        {
            let _settings = threads(4);
            fixture.prepare(&worker).unwrap();
        }
        let _settings = threads(2);
        intent::interrupt_next(if changed == "order" {
            CrashPoint::Intent
        } else {
            CrashPoint::Config
        });
        assert!(fixture.prepare(&worker).unwrap_err().contains("simulated"));
        let config_path = fixture.cargo(CONFIG);
        let marker_path = fixture.cargo(MARKER);
        let mut existing = fs::read_to_string(&config_path).unwrap();
        let mut marker = fs::read_to_string(&marker_path).unwrap();
        if changed == "config" {
            existing.push_str("# caller edit\n");
            fs::write(&config_path, &existing).unwrap();
        } else if changed != "intent" {
            marker = if changed == "marker" { "3\n" } else { "2\n" }.into();
            fs::write(&marker_path, &marker).unwrap();
        }
        if changed == "intent" {
            let forged = fs::read_to_string(fixture.cargo(intent::NAME))
                .unwrap()
                .replace("\"threads_after\":2", "\"threads_after\":3");
            fs::write(fixture.cargo(intent::NAME), forged).unwrap();
        }
        let intent = fs::read_to_string(fixture.cargo(intent::NAME)).unwrap();
        assert!(fixture.prepare(&worker).is_err(), "{changed}");
        assert_eq!(fs::read_to_string(&config_path).unwrap(), existing);
        assert_eq!(fs::read_to_string(&marker_path).unwrap(), marker);
        assert_eq!(
            fs::read_to_string(fixture.cargo(intent::NAME)).unwrap(),
            intent
        );
    }
}

#[test]
fn only_checkouts_whose_cargo_runs_the_launcher_take_their_own_slots() {
    for name in ["RUSTC_WRAPPER", "CARGO_BUILD_RUSTC_WRAPPER"] {
        std::env::remove_var(name);
    }
    let fixture = Fixture::new();
    let worker = fixture.create_checkout(&fixture.parent);
    let checkout = Path::new(&worker.path);
    {
        let _settings = threads(4);
        fixture.prepare(&worker).unwrap();
        assert!(!compilers_take_slots(checkout), "no launcher installed");
    }
    let _settings = scoped_user(serde_json::json!({"workers":{"build_jobs":4,"test_threads":4}}));
    fixture.prepare(&worker).unwrap();
    assert!(compilers_take_slots(checkout));

    let own = checkout.join(".cargo");
    fs::create_dir(&own).unwrap();
    fs::write(own.join(CONFIG), "[build]\nincremental = true\n").unwrap();
    assert!(compilers_take_slots(checkout), "no wrapper of its own");
    fs::write(own.join(CONFIG), "[build]\nrustc-wrapper = \"sccache\"\n").unwrap();
    assert!(
        !compilers_take_slots(checkout),
        "the checkout's wrapper wins"
    );

    // The same setting is not read from a huge file or through a link, so the container's
    // configuration decides.
    let other = fs::read_to_string(own.join(CONFIG)).unwrap();
    let huge = format!("{other}# {}\n", "x".repeat(1024 * 1024));
    fs::write(own.join(CONFIG), huge).unwrap();
    assert!(compilers_take_slots(checkout), "too large to read");
    #[cfg(unix)]
    {
        let target = fixture.scratch.path().join("linked.toml");
        fs::write(&target, &other).unwrap();
        fs::remove_file(own.join(CONFIG)).unwrap();
        std::os::unix::fs::symlink(target, own.join(CONFIG)).unwrap();
        assert!(compilers_take_slots(checkout), "a link is not followed");
    }
    fs::remove_dir_all(own).unwrap();
    assert!(compilers_take_slots(checkout));

    std::env::set_var("RUSTC_WRAPPER", "");
    assert!(!compilers_take_slots(checkout), "no wrapper at all");
}

#[test]
fn copied_budget_intent_cannot_authorize_edits_in_an_unrelated_checkout_parent() {
    let fixture = Fixture::new();
    let worker = fixture.create_checkout(&fixture.parent);
    {
        let _settings = threads(4);
        fixture.prepare(&worker).unwrap();
    }
    let _settings = threads(2);
    intent::interrupt_next(CrashPoint::Config);
    assert!(fixture.prepare(&worker).unwrap_err().contains("simulated"));

    let unrelated = fixture.scratch.path().join("unrelated");
    let unrelated_worker = fixture.create_checkout(&unrelated);
    let cargo = unrelated.join(".cargo");
    fs::create_dir(&cargo).unwrap();
    for name in [CONFIG, MARKER, intent::NAME] {
        fs::copy(fixture.cargo(name), cargo.join(name)).unwrap();
    }
    assert!(fixture
        .prepare(&unrelated_worker)
        .unwrap_err()
        .contains("unverified worker container"));
    for name in [CONFIG, MARKER, intent::NAME] {
        assert_eq!(
            fs::read(fixture.cargo(name)).unwrap(),
            fs::read(cargo.join(name)).unwrap()
        );
    }
}

#[test]
fn cargo_wrapper_insertion_creates_a_missing_build_table() {
    let initial = format!("{HEADER}\n[env]\nKEEP = \"1\"\n");
    let (result, _) = update_config(
        &initial,
        Path::new("/unused"),
        None,
        Some("/bin/wrapper"),
        None,
    )
    .unwrap();
    assert_eq!(
        result,
        format!("{initial}[build]\nrustc-wrapper = \"/bin/wrapper\"\n")
    );
}

#[test]
fn cargo_wrapper_insertion_stays_in_build_before_another_table() {
    let build = format!("{HEADER}\n[build]\nincremental = false\n");
    let other = "[target.example]\nrustc-wrapper = \"user-wrapper\"\n# Keep this comment.\n";
    let (result, _) = update_config(
        &format!("{build}{other}"),
        Path::new("/unused"),
        None,
        Some("/bin/wrapper"),
        None,
    )
    .unwrap();
    assert_eq!(
        result,
        format!("{build}rustc-wrapper = \"/bin/wrapper\"\n{other}")
    );
}

#[test]
fn budget_update_refuses_noncanonical_unproven_assignments() {
    let initial =
        format!("{HEADER}\n[env]\n'RUST_TEST_THREADS' = \"4\"\nNEXTEST_TEST_THREADS = \"4\"\n");
    assert!(update_config(&initial, Path::new("/unused"), Some("4"), None, Some("2")).is_err());
}
