use super::{
    check_mint_fence_citations, check_owner_candidate_fence_citations,
    validate_campaign_integration_ref, SpecDocument, CITATION_IS_DIRECTORY,
    READ_ONLY_FENCE_REFUSED,
};
use prefrontal_core::campaign::spec::{SlicePlanRejectionClass, SpecSlice, SpecSlicePlan};
use prefrontal_process::git_path;
use prefrontal_test_support::{fenced_command, ScratchDir};
use std::{fs, io, path::Path};

fn git(scratch: &Path, root: &Path, args: &[&str]) -> String {
    let hooks = scratch.join("no-hooks");
    let mut command = fenced_command("git", scratch);
    #[cfg(windows)]
    command.args(["-c", "core.longpaths=true"]);
    let output = command
        .current_dir(root)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CEILING_DIRECTORIES", git_path(scratch).as_ref())
        .arg("-c")
        .arg(format!("core.hooksPath={}", git_path(&hooks).display()))
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn write_file(root: &Path, path: &str) {
    let path = root.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, "fixture\n").unwrap();
}

fn commit(scratch: &Path, root: &Path, message: &str) {
    git(scratch, root, &["add", "--all"]);
    git(
        scratch,
        root,
        &[
            "-c",
            "user.name=Mint Fence Test",
            "-c",
            "user.email=mint-fence@example.test",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-qm",
            message,
        ],
    );
}

struct Repo {
    scratch: ScratchDir,
    launch: String,
    integration: String,
    base: String,
}

impl Repo {
    fn new() -> Self {
        let scratch = ScratchDir::new("mint-fence");
        let launch = scratch.path().join("launch");
        let integration = scratch.path().join("integration");
        fs::create_dir(&launch).unwrap();
        assert_eq!(
            fs::symlink_metadata(launch.join(".git"))
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
        git(
            scratch.path(),
            &launch,
            &["init", "-q", "-b", "main", "--template="],
        );
        write_file(&launch, "README.md");
        commit(scratch.path(), &launch, "common base");
        let base = git(scratch.path(), &launch, &["rev-parse", "HEAD"]);
        let launch = launch.to_str().unwrap().to_owned();
        let integration = integration.to_str().unwrap().to_owned();
        let integration_arg = git_path(Path::new(&integration));
        git(
            scratch.path(),
            Path::new(&launch),
            &[
                "worktree",
                "add",
                "-qb",
                "integration",
                integration_arg.to_str().unwrap(),
            ],
        );
        Self {
            scratch,
            launch,
            integration,
            base,
        }
    }

    fn git(&self, root: &Path, args: &[&str]) -> String {
        git(self.scratch.path(), root, args)
    }

    fn commit(&self, root: &Path, message: &str) {
        commit(self.scratch.path(), root, message);
    }

    fn pin(&self) -> String {
        validate_campaign_integration_ref(&self.launch, "integration")
            .unwrap()
            .sha
    }

    async fn refusal(
        &self,
        fence: &str,
        pin: Option<&str>,
        document: &SpecDocument,
    ) -> Option<String> {
        check_mint_fence_citations(
            plan(fence),
            document.clone(),
            self.launch.clone(),
            pin.map(str::to_owned),
        )
        .await
        .unwrap()
        .1
        .map(|rejection| {
            assert_eq!(
                rejection.classes,
                [SlicePlanRejectionClass::FenceCitationRefused]
            );
            rejection.detail
        })
    }
}

fn plan(fence: &str) -> SpecSlicePlan {
    SpecSlicePlan {
        schema: 1,
        slices: vec![SpecSlice {
            id: "files".into(),
            acceptance_criteria: vec!["Change files".into()],
            dependencies: Vec::new(),
            file_fence: vec![fence.into()],
        }],
        declared_slice_count: Some(1),
        shared_serialized_paths: Vec::new(),
    }
}

#[tokio::test]
async fn integration_only_nested_glob_reaches_both_mint_checks() {
    let repo = Repo::new();
    let integration = Path::new(&repo.integration);
    write_file(integration, "crates/ui/src/persona_editor/served.rs");
    repo.commit(integration, "integration-only nested file");
    let pin = repo.git(integration, &["rev-parse", "HEAD"]);
    assert_ne!(pin, repo.base);
    let plan = plan("**/persona_editor/served.rs");
    let document = SpecDocument::new();

    let (_, rejection) = check_mint_fence_citations(
        plan.clone(),
        document.clone(),
        repo.launch.clone(),
        Some(pin.clone()),
    )
    .await
    .unwrap();
    assert!(rejection.is_none(), "final mint refused: {rejection:?}");
    let rejection = check_owner_candidate_fence_citations(&plan, &document, repo.launch, Some(pin))
        .await
        .unwrap();
    assert!(
        rejection.is_none(),
        "owner candidate refused: {rejection:?}"
    );
}

#[tokio::test]
async fn pinned_glob_ignores_launch_index_untracked_files_and_later_branch_tip() {
    let repo = Repo::new();
    let integration = Path::new(&repo.integration);
    let launch = Path::new(&repo.launch);
    write_file(integration, "src/at_pin.rs");
    repo.commit(integration, "integration pin");
    let pin = repo.pin();

    fs::remove_dir_all(integration.join("src")).unwrap();
    write_file(integration, "src");
    write_file(integration, "later/added.rs");
    repo.commit(integration, "integration advances past pin");
    let current = repo.pin();
    assert_ne!(current, pin);

    write_file(launch, "launch/only.rs");
    repo.commit(launch, "launch-only file");
    write_file(launch, "staged/only.rs");
    repo.git(launch, &["add", "staged/only.rs"]);
    write_file(launch, "untracked/only.rs");

    let doc = SpecDocument::new();
    for fence in ["src/*.rs", "src/"] {
        assert_eq!(repo.refusal(fence, Some(&pin), &doc).await, None, "{fence}");
        assert!(
            repo.refusal(fence, Some(&current), &doc).await.is_some(),
            "{fence}"
        );
    }
    for (fence, index_accepts) in [
        ("launch/*.rs", true),
        ("staged/*.rs", true),
        ("untracked/*.rs", false),
        ("later/*.rs", false),
    ] {
        let refusal = repo.refusal(fence, Some(&pin), &doc).await.unwrap();
        assert!(
            refusal.contains("glob matches no repository files"),
            "{refusal}"
        );
        assert_eq!(
            repo.refusal(fence, None, &doc).await.is_none(),
            index_accepts,
            "{fence}"
        );
    }
    assert_eq!(repo.refusal("later/*.rs", Some(&current), &doc).await, None);
}

#[tokio::test]
async fn pinned_fences_keep_read_only_directory_and_outside_root_rules() {
    let repo = Repo::new();
    let integration = Path::new(&repo.integration);
    write_file(integration, "editor/served.rs");
    repo.commit(integration, "editor tree");
    let pin = repo.pin();
    let mut doc = SpecDocument::new();
    for fence in ["generated.rs", "generated/", "generated/**"] {
        assert_eq!(repo.refusal(fence, Some(&pin), &doc).await, None, "{fence}");
    }
    let absolute = format!("{}/**/served.rs", repo.integration);
    for (fence, reason) in [
        ("editor/served.rs/", CITATION_IS_DIRECTORY),
        ("../**/served.rs", "path is outside the repository"),
        (&absolute, "path is outside the repository"),
    ] {
        let refusal = repo.refusal(fence, Some(&pin), &doc).await.unwrap();
        assert!(refusal.contains(reason), "{refusal}");
    }
    doc.read_only = vec!["editor/".into()];
    let refusal = repo.refusal("editor/*.rs", Some(&pin), &doc).await.unwrap();
    assert!(refusal.contains(READ_ONLY_FENCE_REFUSED), "{refusal}");
}

#[cfg(unix)]
#[tokio::test]
async fn pinned_glob_refuses_a_tracked_match_resolving_outside_launch_root() {
    let repo = Repo::new();
    let integration = Path::new(&repo.integration);
    let external = ScratchDir::new("mint-fence-external");
    write_file(integration, "linked/served.rs");
    repo.commit(integration, "editor tree");
    let pin = repo.pin();
    write_file(external.path(), "served.rs");
    write_file(external.path(), "outside_only.rs");
    std::os::unix::fs::symlink(external.path(), Path::new(&repo.launch).join("linked")).unwrap();

    let doc = SpecDocument::new();
    let refusal = repo
        .refusal("**/served.rs", Some(&pin), &doc)
        .await
        .unwrap();
    assert!(
        refusal.contains("glob resolves outside the repository"),
        "{refusal}"
    );
    let refusal = repo
        .refusal("**/outside_only.rs", Some(&pin), &doc)
        .await
        .unwrap();
    assert!(
        refusal.contains("glob matches no repository files"),
        "{refusal}"
    );
}

#[tokio::test]
async fn pinned_glob_fails_closed_when_git_cannot_read_the_commit() {
    let repo = Repo::new();
    let launch = Path::new(&repo.launch);
    write_file(launch, "src/staged.rs");
    repo.git(launch, &["add", "src/staged.rs"]);
    let doc = SpecDocument::new();
    let missing = "0".repeat(repo.base.len());

    let refusal = repo
        .refusal("src/*.rs", Some(&missing), &doc)
        .await
        .unwrap();
    assert!(
        refusal.contains("Git could not list the repository's tracked files"),
        "{refusal}"
    );
    assert_eq!(repo.refusal("src/*.rs", None, &doc).await, None);
}

#[tokio::test]
async fn integration_fence_checks_do_not_fetch_missing_promisor_objects() {
    let repo = Repo::new();
    let launch = Path::new(&repo.launch);
    let integration = Path::new(&repo.integration);
    write_file(integration, "src/editor.rs");
    repo.commit(integration, "editor tree");
    let pin = repo.pin();
    let tree = repo.git(launch, &["rev-parse", &format!("{pin}^{{tree}}")]);

    let mirror = repo.scratch.path().join("mirror.git");
    let mirror_arg = git_path(&mirror);
    let mirror_arg = mirror_arg.to_str().unwrap();
    repo.git(
        launch,
        &[
            "clone",
            "-q",
            "--bare",
            "--no-hardlinks",
            "--template=",
            ".",
            mirror_arg,
        ],
    );
    let launch_git_dir = launch.canonicalize().unwrap().join(".git");
    let mirror_git_dir = mirror.canonicalize().unwrap();
    let set_config = |root: &Path, git_dir: &Path, key: &str, value: &str| {
        let actual = repo.git(root, &["rev-parse", "--absolute-git-dir"]);
        assert_eq!(Path::new(&actual).canonicalize().unwrap(), git_dir);
        let config = git_dir.join("config");
        assert!(fs::symlink_metadata(&config).unwrap().is_file());
        let config = git_path(&config);
        repo.git(
            root,
            &["config", "--file", config.to_str().unwrap(), key, value],
        );
    };
    set_config(
        &mirror,
        &mirror_git_dir,
        "uploadpack.allowAnySHA1InWant",
        "true",
    );
    set_config(launch, &launch_git_dir, "remote.fixture.url", mirror_arg);
    set_config(launch, &launch_git_dir, "remote.fixture.promisor", "true");
    let delete_local_object = |oid: &str| {
        fs::remove_file(
            launch_git_dir
                .join("objects")
                .join(&oid[..2])
                .join(&oid[2..]),
        )
        .unwrap();
    };

    delete_local_object(&tree);
    let doc = SpecDocument::new();
    let glob = repo.refusal("src/*.rs", Some(&pin), &doc).await.unwrap();
    assert!(
        glob.contains("Git could not list the repository's tracked files"),
        "{glob}"
    );
    let directory = repo.refusal("src/", Some(&pin), &doc).await.unwrap();
    assert!(
        directory.contains("cannot verify directory fence"),
        "{directory}"
    );

    delete_local_object(&pin);
    assert!(validate_campaign_integration_ref(&repo.launch, "integration").is_err());
}
