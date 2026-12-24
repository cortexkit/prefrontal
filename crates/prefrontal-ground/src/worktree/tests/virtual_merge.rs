use super::*;
use crate::worktree::virtual_merge::{virtual_merge_by, MergeWay, MERGE_FAILED};
use DeliveryConflict::{Contents, Other};

struct Fixture {
    repo: PathBuf,
    path: String,
    base: String,
    objects: git_commands::MergeObjects,
}

impl Fixture {
    /// A repository whose first commit holds `files`.
    fn new(prefix: &str, files: &[(&str, &str)]) -> Self {
        let repo = unique_tmp(prefix);
        init_repo(&repo);
        for (file, text) in files {
            write(&repo, file, text);
        }
        fixture_git(&repo, &["add", "-A"]);
        fixture_git(&repo, &["commit", "-qm", "base"]);
        let path = repo.to_string_lossy().into_owned();
        Self {
            base: fixture_git(&repo, &["rev-parse", "HEAD"]),
            objects: git_commands::MergeObjects::for_raw(&path).unwrap(),
            path,
            repo,
        }
    }

    /// A commit on top of the base, with what `edit` changes in the checkout.
    fn commit(&self, edit: impl FnOnce(&Path)) -> String {
        fixture_git(&self.repo, &["checkout", "-qf", "--detach", &self.base]);
        edit(&self.repo);
        fixture_git(&self.repo, &["add", "-A"]);
        fixture_git(&self.repo, &["commit", "-qm", "side", "--allow-empty"]);
        fixture_git(&self.repo, &["rev-parse", "HEAD"])
    }

    fn writes(&self, file: &str, text: &str) -> String {
        self.commit(|repo| write(repo, file, text))
    }

    fn merge(
        &self,
        way: MergeWay,
        base: Option<&str>,
        sides: [&str; 2],
    ) -> Result<VirtualMerge, Refusal> {
        virtual_merge_by(
            way,
            &mut |step| self.objects.step(&self.path, step),
            base,
            sides,
        )
    }

    /// Mode and object of every file in the merge's tree.
    fn files(&self, merge: &VirtualMerge) -> BTreeMap<String, String> {
        let tree = merge.tree.as_deref().unwrap();
        let listing = self
            .objects
            .git_raw(&self.path, &["ls-tree", "-r", "-z", tree])
            .unwrap();
        assert!(listing.status.success(), "{listing:?}");
        String::from_utf8(listing.stdout)
            .unwrap()
            .split_terminator('\0')
            .map(|record| {
                let (facts, path) = record.split_once('\t').unwrap();
                (path.to_owned(), facts.to_owned())
            })
            .collect()
    }

    fn text(&self, merge: &VirtualMerge, file: &str) -> String {
        let object = format!("{}:{file}", merge.tree.as_deref().unwrap());
        let shown = self
            .objects
            .git_raw(&self.path, &["cat-file", "blob", &object])
            .unwrap();
        String::from_utf8(shown.stdout).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.repo);
    }
}

fn write(repo: &Path, file: &str, text: impl AsRef<[u8]>) {
    let file = repo.join(file);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(file, text).unwrap();
}

fn conflicts(paths: &[(&str, DeliveryConflict)]) -> Option<BTreeMap<String, DeliveryConflict>> {
    Some(
        paths
            .iter()
            .map(|(path, kind)| ((*path).to_owned(), *kind))
            .collect(),
    )
}

/// How the merge that this Git makes with `merge-tree` compares with the one
/// from the index.
#[derive(Clone, Copy, PartialEq)]
enum Same {
    /// The same tree and the same conflicts.
    All,
    /// The same paths in conflict, and the same tree apart from them.
    PathsInConflict,
    /// `merge-tree` moves a file that is in a folder's way to a new name, and
    /// reports both. Apart from them the tree is the same.
    ExceptMovedAside,
    /// `merge-tree` merges cleanly what the merge in the index reports as a conflict.
    CleanInMergeTree,
}

const LINES: &str = "one\ntwo\nthree\nfour\nfive\nsix\nseven\neight\n";

#[test]
fn a_merge_in_an_index_is_the_one_merge_tree_makes() {
    // Windows allows no quote in a file name.
    let odd = if cfg!(windows) {
        "an odd größe.txt"
    } else {
        "an \"odd\" größe.txt"
    };
    let fixture = Fixture::new(
        "wt-index-merge",
        &[
            ("lines.txt", LINES),
            ("moved.txt", LINES),
            ("script.sh", LINES),
            (odd, LINES),
            ("spot", "a file\n"),
            ("folder/file.txt", LINES),
        ],
    );
    let top = LINES.replace("one", "ONE");
    let bottom = LINES.replace("eight", "EIGHT");
    let other_top = LINES.replace("one", "1");
    let chmod = |file: &'static str| {
        move |repo: &Path| {
            // Setting the bit in the index works on file systems without one.
            fixture_git(repo, &["config", "core.fileMode", "false"]);
            fixture_git(repo, &["update-index", "--chmod=+x", file]);
        }
    };
    let remove =
        |file: &'static str| move |repo: &Path| std::fs::remove_file(repo.join(file)).unwrap();
    let nothing = || fixture.base.clone();
    let folder_at_spot = || {
        fixture.commit(|repo| {
            std::fs::remove_file(repo.join("spot")).unwrap();
            write(repo, "spot/inside.txt", "in a folder\n");
        })
    };
    let file_at_folder = || {
        fixture.commit(|repo| {
            std::fs::remove_dir_all(repo.join("folder")).unwrap();
            write(repo, "folder", "a file now\n");
        })
    };
    // The delivery is in our history, but we took its file back.
    let delivery = fixture.writes("delivered.txt", "delivered\n");
    let took_back = fixture_git(
        &fixture.repo,
        &[
            "commit-tree",
            &format!("{}^{{tree}}", fixture.base),
            "-p",
            &fixture.base,
            "-p",
            &delivery,
            "-m",
            "took it back",
        ],
    );

    let cases = [
        (
            "both sides change other lines and other files",
            [
                fixture.writes("lines.txt", &top),
                fixture.commit(|repo| {
                    write(repo, "lines.txt", &bottom);
                    write(repo, "new.txt", "new\n");
                    std::fs::remove_file(repo.join("moved.txt")).unwrap();
                }),
            ],
            conflicts(&[]),
            Same::All,
        ),
        (
            "both sides change one line",
            [
                fixture.writes("lines.txt", &top),
                fixture.writes("lines.txt", &other_top),
            ],
            conflicts(&[("lines.txt", Contents)]),
            Same::All,
        ),
        // `merge-tree` puts both versions into one file with markers.
        (
            "both sides add a file",
            [
                fixture.writes("new.txt", "ours\n"),
                fixture.writes("new.txt", "theirs\n"),
            ],
            conflicts(&[("new.txt", Other)]),
            Same::PathsInConflict,
        ),
        (
            "both sides add the same file",
            [
                fixture.writes("new.txt", "same\n"),
                fixture.writes("new.txt", "same\n"),
            ],
            conflicts(&[]),
            Same::All,
        ),
        (
            "we change what they delete",
            [
                fixture.writes("lines.txt", &top),
                fixture.commit(remove("lines.txt")),
            ],
            conflicts(&[("lines.txt", Other)]),
            Same::All,
        ),
        // `merge-tree` keeps their version.
        (
            "we delete what they change",
            [
                fixture.commit(remove("lines.txt")),
                fixture.writes("lines.txt", &top),
            ],
            conflicts(&[("lines.txt", Other)]),
            Same::PathsInConflict,
        ),
        (
            "one side makes a file executable",
            [nothing(), fixture.commit(chmod("script.sh"))],
            conflicts(&[]),
            Same::All,
        ),
        // On purpose: sides that disagree on the mode are not merged.
        (
            "one side makes a file executable that the other changes",
            [
                fixture.commit(chmod("script.sh")),
                fixture.writes("script.sh", &top),
            ],
            conflicts(&[("script.sh", Other)]),
            Same::CleanInMergeTree,
        ),
        (
            "both sides change a binary file",
            [
                fixture.commit(|repo| write(repo, "lines.txt", b"ours\0")),
                fixture.commit(|repo| write(repo, "lines.txt", b"theirs\0")),
            ],
            conflicts(&[("lines.txt", Other)]),
            Same::PathsInConflict,
        ),
        (
            "both sides change other lines under an odd name",
            [fixture.writes(odd, &top), fixture.writes(odd, &bottom)],
            conflicts(&[]),
            Same::All,
        ),
        (
            "both sides change one line under an odd name",
            [fixture.writes(odd, &top), fixture.writes(odd, &other_top)],
            conflicts(&[(odd, Contents)]),
            Same::All,
        ),
        (
            "they replace a file by a folder",
            [fixture.writes("lines.txt", &top), folder_at_spot()],
            conflicts(&[]),
            Same::All,
        ),
        (
            "we replace a folder by a file",
            [file_at_folder(), fixture.writes("lines.txt", &top)],
            conflicts(&[]),
            Same::All,
        ),
        (
            "they replace a file we change by a folder",
            [fixture.writes("spot", "changed\n"), folder_at_spot()],
            conflicts(&[("spot", Other)]),
            Same::ExceptMovedAside,
        ),
        (
            "we replace a file they change by a folder",
            [folder_at_spot(), fixture.writes("spot", "changed\n")],
            conflicts(&[("spot", Other)]),
            Same::ExceptMovedAside,
        ),
        (
            "we replace a folder by a file, they change a file in it",
            [file_at_folder(), fixture.writes("folder/file.txt", &top)],
            conflicts(&[("folder", Other), ("folder/file.txt", Other)]),
            Same::ExceptMovedAside,
        ),
        (
            "the base isn't the merge base of the history",
            [took_back, delivery],
            conflicts(&[]),
            Same::All,
        ),
        // On purpose: the index way finds no renames.
        (
            "we move a file they change",
            [
                fixture.commit(|repo| {
                    std::fs::rename(repo.join("moved.txt"), repo.join("elsewhere.txt")).unwrap();
                }),
                fixture.writes("moved.txt", &top),
            ],
            conflicts(&[("moved.txt", Other)]),
            Same::CleanInMergeTree,
        ),
    ];

    let count = || fixture_git(&fixture.repo, &["count-objects"]);
    let kept = count();
    for (name, [ours, theirs], expected, same) in &cases {
        let merge = |way| {
            fixture
                .merge(way, Some(&fixture.base), [ours, theirs])
                .unwrap()
        };
        let index = merge(MergeWay::Index);
        assert_eq!(index.conflicts, *expected, "{name}");
        assert_eq!(index.clean, expected.as_ref().unwrap().is_empty(), "{name}");
        // There is nothing to compare with where Git has no `merge-tree --write-tree`.
        if !prefrontal_process::git_at_least(2, 38) {
            continue;
        }
        let way = if prefrontal_process::git_at_least(2, 40) {
            MergeWay::MergeTree
        } else {
            MergeWay::MergeTreeFindsBase
        };
        let reference = merge(way);
        let reported = reference.conflicts.as_ref().unwrap();
        let found = index.conflicts.as_ref().unwrap();
        let without = |files: BTreeMap<String, String>| -> BTreeMap<_, _> {
            files
                .into_iter()
                .filter(|(path, _)| !reported.contains_key(path) && !found.contains_key(path))
                .collect()
        };
        assert_eq!(
            reference.clean,
            index.clean || *same == Same::CleanInMergeTree,
            "{name}"
        );
        match same {
            // Without a way to name the base, the conflict markers name other commits.
            Same::All if way == MergeWay::MergeTree || index.clean => {
                assert_eq!(reference, index, "{name}");
            }
            Same::All | Same::PathsInConflict => {
                assert!(reported.keys().eq(found.keys()), "{name}: {reported:?}");
            }
            Same::ExceptMovedAside => {
                let mut moved = reported.keys().filter(|path| !found.contains_key(*path));
                assert!(moved.all(|path| path.contains('~')), "{name}: {reported:?}");
                assert!(found.keys().all(|path| reported.contains_key(path)));
            }
            Same::CleanInMergeTree => continue,
        }
        assert_eq!(
            without(fixture.files(&reference)),
            without(fixture.files(&index)),
            "{name}"
        );
    }
    assert_eq!(count(), kept, "a merge wrote into the repository");
}

#[test]
fn a_merge_in_an_index_finds_the_base_and_refuses_unrelated_histories() {
    let fixture = Fixture::new("wt-index-merge-base", &[("lines.txt", LINES)]);
    let ours = fixture.writes("ours.txt", "ours\n");
    let theirs = fixture.writes("theirs.txt", "theirs\n");
    let merge = fixture
        .merge(MergeWay::Index, None, [&ours, &theirs])
        .unwrap();
    assert!(merge.clean);
    assert_eq!(fixture.text(&merge, "ours.txt"), "ours\n");
    assert_eq!(fixture.text(&merge, "theirs.txt"), "theirs\n");

    let tree = format!("{theirs}^{{tree}}");
    let unrelated = fixture_git(&fixture.repo, &["commit-tree", &tree, "-m", "root"]);
    let ways = [
        Some(MergeWay::Index),
        prefrontal_process::git_at_least(2, 38).then_some(MergeWay::MergeTree),
    ];
    for way in ways.into_iter().flatten() {
        let refusal = fixture.merge(way, None, [&ours, &unrelated]).unwrap_err();
        assert_eq!(refusal.code, MERGE_FAILED);
        assert_eq!(
            refusal.message,
            "fatal: refusing to merge unrelated histories"
        );
    }
}

/// `merge-file` exits with the number of conflicts. Within the time a task list
/// has for Git, any other exit code above 1 means that Git failed.
#[test]
fn several_conflicts_in_one_file_are_an_answer_to_a_task_list() {
    let fixture = Fixture::new("wt-index-merge-listing", &[("lines.txt", LINES)]);
    let change = |text: &str| {
        let lines = LINES.replace("one", text).replace("eight", text);
        fixture.writes("lines.txt", &lines)
    };
    let sides = [change("ours"), change("theirs")];
    let (merge, timed_out) = crate::git_policy::work_list_git::with_deadline(
        Instant::now() + Duration::from_secs(60),
        || fixture.merge(MergeWay::Index, None, [&sides[0], &sides[1]]),
    );
    let merge = merge.unwrap();
    assert!(!timed_out);
    assert_eq!(merge.conflicts, conflicts(&[("lines.txt", Contents)]));
    assert_eq!(
        fixture.text(&merge, "lines.txt").matches("<<<<<<<").count(),
        2
    );
}

#[cfg(unix)]
#[test]
fn a_merge_in_an_index_starts_no_program_of_the_repository() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = Fixture::new(
        "wt-index-merge-programs",
        &[
            ("lines.txt", LINES),
            (".gitattributes", "*.txt merge=mark filter=mark diff=mark\n"),
        ],
    );
    let ours = fixture.writes("lines.txt", &LINES.replace("one", "ours"));
    let theirs = fixture.writes("lines.txt", &LINES.replace("eight", "theirs"));
    let git_dir = fixture.repo.join(".git");
    let mark = |name: &str| git_dir.join(format!("{name}-ran"));
    let program = |name: &str| format!("touch '{}'; cat", mark(name).display());
    for (key, name) in [
        ("merge.mark.driver", "driver"),
        ("filter.mark.clean", "clean"),
        ("filter.mark.smudge", "smudge"),
        ("diff.mark.textconv", "textconv"),
        ("core.fsmonitor", "monitor"),
    ] {
        fixture_git(&fixture.repo, &["config", key, &program(name)]);
    }
    let hook = git_dir.join("hooks/post-index-change");
    write(
        &git_dir,
        "hooks/post-index-change",
        format!("#!/bin/sh\n{}\n", program("hook")),
    );
    std::fs::set_permissions(hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    let index = std::fs::read(git_dir.join("index")).unwrap();

    let merge = fixture
        .merge(MergeWay::Index, None, [&ours, &theirs])
        .unwrap();

    assert!(merge.clean, "{merge:?}");
    assert_eq!(
        fixture.text(&merge, "lines.txt"),
        LINES.replace("one", "ours").replace("eight", "theirs")
    );
    let ran = || -> Vec<_> {
        ["driver", "clean", "smudge", "textconv", "monitor", "hook"]
            .into_iter()
            .filter(|name| mark(name).exists())
            .collect()
    };
    assert_eq!(ran(), Vec::<&str>::new());
    assert_eq!(std::fs::read(git_dir.join("index")).unwrap(), index);

    // An ordinary checkout and merge start them, so the marks could have appeared.
    fixture_git(&fixture.repo, &["checkout", "-qf", &ours]);
    let merged = prefrontal_process::native_git_command()
        .args(["-c", "user.name=t", "-c", "user.email=t@t.t"])
        .args(["merge", "-q", "-m", "merge", &theirs])
        .current_dir(&fixture.repo)
        .output()
        .unwrap();
    for name in ["driver", "smudge", "hook"] {
        assert!(ran().contains(&name), "{name}: {merged:?}");
    }
}
