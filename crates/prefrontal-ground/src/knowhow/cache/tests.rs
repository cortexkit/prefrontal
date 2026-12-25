use super::*;
use crate::knowhow::{
    load_catalog, SearchPlan, AGENTS_SKILLS_DIR, LEGACY_SKILLS_DIR, TEST_ENV_LOCK,
};
use prefrontal_test_support::{ScratchDir, NATIVE_USER_HOME_ENV};
use std::fs;

struct Fixture {
    store: AlfonsoCoreStore,
    scratch: ScratchDir,
}

impl Fixture {
    fn new() -> Self {
        let scratch = ScratchDir::new("knowhow-cache");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "knowhow-cache-test",
            scratch.path().join("store.db").to_string_lossy(),
        );
        let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
        Self { store, scratch }
    }

    fn source(&self, folder: &str, origin: &str) -> SkillSourceDirectory {
        SkillSourceDirectory {
            directory: self.scratch.path().join(folder),
            origin: origin.to_owned(),
        }
    }

    fn load(&self, sources: &[&SkillSourceDirectory], identity: &ModelIdentity) -> CachedCatalog {
        load_from_sources(
            &self.store,
            sources.iter().map(|&source| source.clone()),
            identity,
            NonZeroUsize::new(8192).unwrap(),
            |_| None,
        )
        .unwrap()
    }

    fn fill(&self, catalog: &CachedCatalog, values: &[f32]) {
        for piece in &catalog.missing {
            assert!(piece.save_if_current(&self.store, values).unwrap());
        }
    }

    fn stored_count(&self, source: &SkillSourceDirectory) -> usize {
        self.store
            .knowhow_list_pieces(&source.directory)
            .unwrap()
            .len()
    }
}

struct TestHome(Option<std::ffi::OsString>);

impl TestHome {
    fn set(path: &Path) -> Self {
        let home = Self(std::env::var_os(NATIVE_USER_HOME_ENV));
        std::env::set_var(NATIVE_USER_HOME_ENV, path);
        home
    }
}

impl Drop for TestHome {
    fn drop(&mut self) {
        if let Some(home) = &self.0 {
            std::env::set_var(NATIVE_USER_HOME_ENV, home);
        } else {
            std::env::remove_var(NATIVE_USER_HOME_ENV);
        }
    }
}

fn identity(lane_id: &str) -> ModelIdentity {
    ModelIdentity::Synapse {
        lane_id: lane_id.to_owned(),
        fingerprint: "test-fingerprint".to_owned(),
        table_epoch: 1,
        chunking_version: 1,
    }
}

fn write_skill(directory: &Path, id: &str, body: &str) {
    let root = directory.join(id);
    fs::create_dir_all(&root).unwrap();
    fs::write(
        root.join("SKILL.md"),
        format!("---\nname: Title\ndescription: Summary\n---\n{body}"),
    )
    .unwrap();
}

fn read_stored(
    fixture: &Fixture,
    piece: &PreparedPiece,
    identity: &ModelIdentity,
) -> Option<Vec<f32>> {
    fixture
        .store
        .knowhow_read_vector(
            piece.key(),
            &serde_json::to_string(identity).unwrap(),
            piece.text_sha256(),
        )
        .unwrap()
}

#[test]
fn prepares_two_exact_texts_and_cuts_either_piece_at_the_input_limit() {
    let fixture = Fixture::new();
    let source = fixture.source("a", "project");
    let body = "abcdeé long body ".repeat(800);
    write_skill(&source.directory, "foo", &body);
    let assets = source.directory.join("foo/references");
    fs::create_dir(&assets).unwrap();
    fs::write(assets.join("extra.md"), "not embedded").unwrap();
    let model = identity("lane-a");
    let full = fixture.load(&[&source], &model);
    assert_eq!(full.missing.len(), 2);
    assert_eq!(full.missing[0].key().kind, PieceKind::TitleAndSummary);
    assert_eq!(full.missing[0].text(), "Title\nSummary");
    assert_eq!(full.missing[1].key().kind, PieceKind::WholeSkill);
    assert_eq!(full.missing[1].text(), format!("Title\nSummary\n\n{body}"));

    let limited = |tokens| {
        load_from_sources(
            &fixture.store,
            [source.clone()],
            &model,
            NonZeroUsize::new(tokens).unwrap(),
            |_| None,
        )
        .unwrap()
    };
    let short = limited(7);
    let whole = &short.missing[1];
    assert_eq!(whole.text(), "Title\nSummary\n\nabcde");
    let expected_hash: [u8; 32] = Sha256::digest(b"Title\nSummary\n\nabcde").into();
    assert_eq!(whole.text_sha256(), &expected_hash);
    assert!(limited(1).missing.iter().all(|piece| piece.text() == "Tit"));
    assert!(whole.save_if_current(&fixture.store, &[7.0]).unwrap());
    assert_eq!(limited(7).vectors[0].values, [7.0]);
    assert!(fixture.load(&[&source], &model).vectors.is_empty());
}

#[test]
fn project_a_b_a_reuses_vectors_without_filling_or_pruning_shadowed_foo() {
    let _guard = TEST_ENV_LOCK.lock().unwrap();
    let fixture = Fixture::new();
    let root = fixture.scratch.path().canonicalize().unwrap();
    let a = root.join("a");
    let b = root.join("b");
    let home = root.join("home");
    let _home = TestHome::set(&home);
    let a_directory = a.join(LEGACY_SKILLS_DIR);
    let user = SkillSourceDirectory {
        directory: home.join(LEGACY_SKILLS_DIR),
        origin: "user".into(),
    };
    // Identical texts across both owners ensure even identical hashes cannot
    // cause the user vector to stand in for the project vector.
    write_skill(&a_directory, "foo", "Same body");
    write_skill(&user.directory, "foo", "Same body");
    write_skill(&b.join(LEGACY_SKILLS_DIR), "bar", "Other project");
    let model = identity("lane-a");
    let search = |project: &Path| {
        load_cached_catalog(
            &fixture.store,
            Some(project),
            &model,
            NonZeroUsize::new(8192).unwrap(),
        )
        .unwrap()
    };
    let warm_a = search(&a);
    assert_eq!(warm_a.missing.len(), 2);
    assert!(warm_a
        .missing
        .iter()
        .all(|p| p.key().directory == a_directory));
    fixture.fill(&warm_a, &[1.0]);
    assert_eq!(fixture.stored_count(&user), 0);

    let warm_b = search(&b);
    assert_eq!(warm_b.missing.len(), 4);
    fixture.fill(&warm_b, &[2.0]);

    for (project, source_label, values) in [
        (&a, "project", [1.0]),
        (&b, "user", [2.0]),
        (&a, "project", [1.0]),
    ] {
        let search = search(project);
        assert!(search.missing.is_empty(), "no piece should re-embed");
        let foo = search
            .entries
            .iter()
            .find(|entry| entry.id == "foo")
            .unwrap();
        assert_eq!(foo.source, source_label);
        let foo_vectors: Vec<_> = search
            .vectors
            .iter()
            .filter(|v| v.skill_id == "foo")
            .collect();
        assert_eq!(foo_vectors.len(), 2);
        assert!(foo_vectors.iter().all(|v| v.values == values));
    }
    for user_foo in warm_b.missing.iter().filter(|p| p.key().skill_id == "foo") {
        assert_eq!(read_stored(&fixture, user_foo, &model), Some(vec![2.0]));
    }
}

#[test]
fn switching_model_ignores_other_vectors_and_switching_back_reuses_them() {
    let fixture = Fixture::new();
    let a = fixture.source("a", "project");
    write_skill(&a.directory, "foo", "Body");
    let old = identity("old-lane");
    let new = identity("new-lane");
    fixture.fill(&fixture.load(&[&a], &old), &[1.0]);
    let changed = fixture.load(&[&a], &new);
    assert!(changed.vectors.is_empty());
    assert_eq!(changed.missing.len(), 2);
    fixture.fill(&changed, &[2.0]);

    for (model, values) in [(&old, [1.0]), (&new, [2.0]), (&old, [1.0])] {
        let search = fixture.load(&[&a], model);
        assert!(search.missing.is_empty());
        assert_eq!(search.vectors.len(), 2);
        assert!(search.vectors.iter().all(|v| v.values == values));
    }
}

#[test]
fn an_edit_invalidates_only_changed_text_and_discards_stale_replies() {
    let fixture = Fixture::new();
    let a = fixture.source("a", "project");
    write_skill(&a.directory, "foo", "First body");
    let model = identity("lane-a");
    let first = fixture.load(&[&a], &model);
    fixture.fill(&first, &[1.0]);
    let old_whole = &first.missing[1];

    write_skill(&a.directory, "foo", "Second body");
    let changed = fixture.load(&[&a], &model);
    assert_eq!(changed.vectors.len(), 1);
    assert_eq!(changed.vectors[0].kind, PieceKind::TitleAndSummary);
    assert_eq!(changed.vectors[0].values, [1.0]);
    assert_eq!(changed.missing.len(), 1);
    assert_eq!(changed.missing[0].key().kind, PieceKind::WholeSkill);
    assert!(!old_whole.save_if_current(&fixture.store, &[3.0]).unwrap());
    assert_eq!(read_stored(&fixture, old_whole, &model), Some(vec![1.0]));

    fixture.fill(&changed, &[2.0]);
    assert_eq!(read_stored(&fixture, old_whole, &model), None);
    let updated = fixture.load(&[&a], &model);
    assert!(updated.missing.is_empty());
    assert_eq!(updated.vectors[1].values, [2.0]);
}

#[test]
fn empty_scan_prunes_only_its_own_directory_and_late_replies_do_not_recreate_rows() {
    let fixture = Fixture::new();
    let a = fixture.source("a", "project");
    let b = fixture.source("b", "project");
    let user = fixture.source("user", "user");
    for source in [&a, &b, &user] {
        write_skill(
            &source.directory,
            "foo",
            "Identical title, summary and body",
        );
    }
    let model = identity("lane-a");
    let other_model = identity("lane-b");
    let saved_a = fixture.load(&[&a], &model);
    fixture.fill(&saved_a, &[1.0]);
    let other_a = fixture.load(&[&a], &other_model);
    fixture.fill(&other_a, &[2.0]);
    let saved_b = fixture.load(&[&b], &model);
    fixture.fill(&saved_b, &[3.0]);
    let saved_user = fixture.load(&[&user], &model);
    fixture.fill(&saved_user, &[4.0]);

    fs::remove_dir_all(a.directory.join("foo")).unwrap();
    fs::remove_dir_all(b.directory.join("foo")).unwrap();
    let after = fixture.load(&[&a, &user], &model);
    assert_eq!(fixture.stored_count(&a), 0);
    assert_eq!(fixture.stored_count(&b), 2, "B was not scanned");
    assert_eq!(fixture.stored_count(&user), 2);
    assert_eq!(after.entries[0].source, "user");
    assert_eq!(after.vectors.len(), 2);
    assert!(after.vectors.iter().all(|v| v.values == [4.0]));
    assert!(after.missing.is_empty());
    for piece in saved_a.missing.iter().chain(&other_a.missing) {
        assert!(!piece.save_if_current(&fixture.store, &[9.0]).unwrap());
    }
    assert_eq!(fixture.stored_count(&a), 0);

    // A source directory that was itself deleted is an empty scan too.
    fs::remove_dir(&b.directory).unwrap();
    assert!(fixture.load(&[&b], &model).entries.is_empty());
    assert_eq!(fixture.stored_count(&b), 0);
}

#[test]
fn unreadable_directory_does_not_count_as_an_empty_scan() {
    let fixture = Fixture::new();
    let source = fixture.source("a", "project");
    write_skill(&source.directory, "foo", "Body");
    let model = identity("lane-a");
    fixture.fill(&fixture.load(&[&source], &model), &[1.0]);
    fs::remove_dir_all(&source.directory).unwrap();
    fs::write(
        &source.directory,
        "a file instead of the expected directory",
    )
    .unwrap();
    assert!(fixture.load(&[&source], &model).entries.is_empty());
    assert_eq!(fixture.stored_count(&source), 2);
}

#[test]
fn linked_worktree_reuses_main_checkout_pieces() {
    let fixture = Fixture::new();
    let main = fixture.scratch.path().join("main");
    let worktree = fixture.scratch.path().join("linked");
    fs::create_dir_all(main.join(".git/worktrees/linked")).unwrap();
    fs::create_dir(&worktree).unwrap();
    fs::write(
        worktree.join(".git"),
        "gitdir: ../main/.git/worktrees/linked\n",
    )
    .unwrap();
    let model = identity("lane-a");
    let directory = main.canonicalize().unwrap().join(AGENTS_SKILLS_DIR);
    write_skill(&directory, "foo", "Body");
    let load_project_only = |root: &Path| {
        let sources = source_directories(Some(root));
        fixture.load(&[&sources[0]], &model)
    };
    let main_catalog = load_project_only(&main);
    assert_eq!(main_catalog.missing.len(), 2);
    assert!(main_catalog
        .missing
        .iter()
        .all(|piece| piece.key().directory == directory));
    fixture.fill(&main_catalog, &[1.0]);
    let linked_catalog = load_project_only(&worktree);
    assert!(linked_catalog.missing.is_empty());
    assert_eq!(linked_catalog.vectors.len(), 2);
    assert!(linked_catalog.vectors.iter().all(|v| v.values == [1.0]));
}

#[test]
fn words_only_search_leaves_vectors_untouched() {
    let _guard = TEST_ENV_LOCK.lock().unwrap();
    let fixture = Fixture::new();
    let root = fixture.scratch.path().canonicalize().unwrap();
    let _home = TestHome::set(&root.join("home"));
    let project = SkillSourceDirectory {
        directory: root.join(LEGACY_SKILLS_DIR),
        origin: "project".into(),
    };
    write_skill(&project.directory, "stale-foo", "First skill");
    let model = identity("lane-a");
    let initial = fixture.load(&[&project], &model);
    fixture.fill(&initial, &[1.0]);
    fs::remove_dir_all(project.directory.join("stale-foo")).unwrap();
    write_skill(&project.directory, "fresh-foo", "New skill");

    let plan = SearchPlan::from_entries(load_catalog(Some(&root)), "fresh-foo");
    assert!(plan.lexical_text().starts_with("id=fresh-foo"));
    assert_eq!(fixture.stored_count(&project), 2);
    for piece in &initial.missing {
        assert_eq!(read_stored(&fixture, piece, &model), Some(vec![1.0]));
    }
}

/// A generated tool skill is stored under a key made from its text, so each
/// changed tool description gets a new row. Searches keep the current text's
/// rows in use; the retention sweep removes a superseded text's row once it
/// has gone unused for thirty days.
#[test]
fn a_superseded_generated_tool_skill_version_is_swept_once_unused() {
    let fixture = Fixture::new();
    let model = identity("lane-a");
    let tool_skill = |body: &str| Skill {
        id: "capability-repository-read".into(),
        name: None,
        title: "Repository read".into(),
        oneliner: "Read files from the repository".into(),
        keywords: vec!["repository-read".into()],
        body: body.into(),
        source: super::super::TOOL_SKILL_SOURCE.into(),
        root: PathBuf::new(),
    };
    let load = |skill: &Skill| {
        load_with_tools(
            &fixture.store,
            std::iter::empty(),
            std::slice::from_ref(skill),
            &model,
            NonZeroUsize::new(8192).unwrap(),
            |_| None,
        )
        .unwrap()
    };
    let first = load(&tool_skill("## read\n\nRead one file."));
    fixture.fill(&first, &[1.0]);
    let whole_skill_key = |catalog: &CachedCatalog| {
        catalog
            .missing
            .iter()
            .find(|piece| piece.key().kind == PieceKind::WholeSkill)
            .map(|piece| piece.key().directory.to_path_buf())
    };
    let superseded = whole_skill_key(&first).expect("the first text is embedded");
    // The provider's next release changes the tool's description; the title
    // and summary piece keeps its text and its vector.
    let second = load(&tool_skill("## read\n\nRead one file or a line range."));
    assert_eq!(second.missing.len(), 1, "only the whole-skill text changed");
    assert_ne!(whole_skill_key(&second), Some(superseded.clone()));
    fixture.fill(&second, &[2.0]);
    // Searching with the current text again finds its vectors.
    let third = load(&tool_skill("## read\n\nRead one file or a line range."));
    assert!(third.missing.is_empty());
    let now = crate::clock::now_ms();
    assert_eq!(prune_unused_generated(&fixture.store, now).unwrap(), 0);
    assert_eq!(
        fixture
            .store
            .knowhow_list_pieces(&superseded)
            .unwrap()
            .len(),
        1
    );

    // A month passes in which no search shows the old text.
    rusqlite::Connection::open(fixture.scratch.path().join("store.db"))
        .unwrap()
        .execute(
            "UPDATE knowhow_vector SET last_used_at = ?1 WHERE directory = ?2",
            rusqlite::params![
                now - 31 * 24 * 60 * 60 * 1000,
                superseded.as_os_str().as_encoded_bytes()
            ],
        )
        .unwrap();
    assert_eq!(prune_unused_generated(&fixture.store, now).unwrap(), 1);
    assert_eq!(
        fixture
            .store
            .knowhow_list_pieces(&superseded)
            .unwrap()
            .len(),
        0,
        "the superseded tool text's row is swept"
    );
    let fourth = load(&tool_skill("## read\n\nRead one file or a line range."));
    assert!(
        fourth.missing.is_empty(),
        "the current text keeps its vectors"
    );
}
