use super::server::{gzip, refusing_address, Archive, Reply, Server};
use super::*;
use std::io::Read;
use std::sync::atomic::{AtomicBool, Ordering};
use tar::EntryType;

const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
/// Content hashes computed with `git ls-tree -r` from a repository with these files.
const SKILLS_HASH: &str = "26dc11bab1e3a036e214fc44b4088ec67a22a9c23daa5cac80d67aa63b352ed3";
const NAMED_HASH: &str = "e5bcd73ed1f20fef0dfda24dddff34f1a69d2393c38c9ae24f90c32343ad72ca";
const ROOT_HASH: &str = "aa34ea51b4502721719098571b07b8b91b000c5b4af28a81231a9aab4d20d5bc";

fn entry(hash: &str) -> Entry {
    entry_from_parts("github:example-org/demo#folder-check", COMMIT, hash).unwrap()
}

struct Fixture {
    scratch: ScratchDir,
    source: Sources,
}

impl Fixture {
    fn new(server: &str) -> Self {
        let scratch = ScratchDir::new("github-skill-archive");
        let home = scratch.path().join("home");
        fs::create_dir(&home).unwrap();
        let source = Sources::test(scratch.path().join("data"), home, server);
        Self { scratch, source }
    }

    /// Tries to place the skill and returns the refusal, with nothing left behind.
    fn refused(&self, entry: &Entry) -> CatalogRefusal {
        let refusal = self
            .source
            .reconcile(&[entry])
            .remove(entry.name())
            .unwrap();
        assert!(!self.placed().exists());
        assert!(!self.source.cache_path(entry).exists());
        let left = fs::read_dir(self.scratch.path().join("data/scratch"));
        assert_eq!(left.map_or(0, Iterator::count), 0, "a download was left");
        refusal
    }

    fn placed(&self) -> PathBuf {
        self.scratch.path().join("home/.agents/skills/folder-check")
    }
}

/// The skill in `skills/`, with names too long for the plain name field: one
/// that fits when split, and one that needs an extended header.
fn skills_folder(archive: Archive) -> Archive {
    let long = "references/a-folder-name-that-takes-forty-characters/and-another-one-that-takes-forty-letters";
    archive
        .folder("skills")
        .folder("skills/folder-check")
        .file("skills/folder-check/SKILL.md", FIRST_TEXT)
        .file(
            &format!("skills/folder-check/{}.md", "long-name-".repeat(11)),
            b"long\n",
        )
        .folder("skills/folder-check/references")
        .folder("skills/folder-check/references/a-folder-name-that-takes-forty-characters")
        .folder(&format!("skills/folder-check/{long}"))
        .file(&format!("skills/folder-check/{long}/notes.md"), b"notes\n")
        .folder("skills/folder-check/scripts")
        .executable(
            "skills/folder-check/scripts/run.sh",
            b"#!/bin/sh\necho checked\n",
        )
}

fn root_files() -> Archive {
    Archive::of(COMMIT)
        .file("SKILL.md", NEXT_TEXT)
        .folder("docs")
        .file("docs/index.md", b"docs\n")
}

fn named_folder(archive: Archive) -> Archive {
    archive
        .folder("folder-check")
        .file("folder-check/SKILL.md", NEXT_TEXT)
}

#[test]
fn github_archives_give_the_content_hashes_git_gives_in_folder_order() {
    let archives = [
        (
            skills_folder(named_folder(root_files())),
            "skills/folder-check",
            SKILLS_HASH,
        ),
        (named_folder(root_files()), "folder-check", NAMED_HASH),
        (root_files(), "", ROOT_HASH),
    ];
    for (archive, folder, hash) in archives {
        let fixture = Fixture::new(&Server::archives([archive]).url);
        let entry = entry(hash);
        let bundle = fixture.source.checked(&entry).unwrap();
        assert_eq!(bundle.folder, folder);
        assert!(fixture.source.reconcile(&[&entry]).is_empty());
        assert!(fixture.placed().join("SKILL.md").is_file());
        #[cfg(unix)]
        if folder == "skills/folder-check" {
            use std::os::unix::fs::PermissionsExt;
            let script = fs::metadata(fixture.placed().join("scripts/run.sh")).unwrap();
            assert_eq!(script.permissions().mode() & 0o777, 0o755);
        }
    }
}

#[test]
fn a_root_skill_with_another_name_is_not_this_skill() {
    let other = b"---\nname: other-skill\ndescription: Another.\n---\nText\n";
    let archive = Archive::of(COMMIT).file("SKILL.md", other);
    let fixture = Fixture::new(&Server::archives([archive]).url);
    let refusal = fixture.refused(&entry(ROOT_HASH));
    assert_eq!(refusal.detail["reason"], "not_found");
}

#[test]
fn unusable_github_archives_are_refused_and_nothing_is_placed() {
    let skill = || named_folder(Archive::of(COMMIT));
    let with = |kind, path: &str, link: &str| skill().entry(kind, path, 0o777, link, b"");
    let cut_tar = {
        // The archive itself ends inside a file, under an intact compression.
        let mut tar = Vec::new();
        flate2::read::GzDecoder::new(
            skill()
                .file("folder-check/notes.md", &[b'x'; 2000])
                .gzip()
                .as_slice(),
        )
        .read_to_end(&mut tar)
        .unwrap();
        gzip(&tar[..tar.len() - 1024 - 1000])
    };
    let cut_gzip = |cut| {
        let mut bytes = skill().gzip();
        bytes.truncate(bytes.len() - cut);
        bytes
    };
    let unsupported = "skill_source_unsupported";
    let unavailable = "skill_source_unavailable";
    let cases = [
        (
            "another commit",
            Archive::of(&"9".repeat(40))
                .folder("folder-check")
                .file("folder-check/SKILL.md", NEXT_TEXT)
                .gzip(),
            unavailable,
        ),
        (
            "no header",
            named_folder(Archive::without_header(COMMIT)).gzip(),
            unavailable,
        ),
        (
            "header without a commit",
            named_folder(Archive::with_header(COMMIT, "11 mtime=1\n")).gzip(),
            unavailable,
        ),
        (
            "header with much more than a commit",
            named_folder(Archive::with_header(
                COMMIT,
                &format!("52 comment={COMMIT}\n5012 note={}\n", "x".repeat(5001)),
            ))
            .gzip(),
            unavailable,
        ),
        (
            "nothing inside",
            Archive::without_header(COMMIT).gzip(),
            unavailable,
        ),
        ("not an archive", b"<html></html>".to_vec(), unavailable),
        ("cut inside a file", cut_tar, unavailable),
        ("cut in the middle", cut_gzip(40), unavailable),
        ("cut before the checksum", cut_gzip(8), unavailable),
        (
            "symlink",
            with(EntryType::Symlink, "folder-check/link", "SKILL.md").gzip(),
            unsupported,
        ),
        (
            "hard link",
            with(EntryType::Link, "folder-check/link", "SKILL.md").gzip(),
            unsupported,
        ),
        (
            "named pipe",
            with(EntryType::Fifo, "folder-check/pipe", "").gzip(),
            unsupported,
        ),
        (
            "empty folder",
            skill().folder("folder-check/vendor").gzip(),
            unsupported,
        ),
        (
            "path above the skill",
            skill().file("folder-check/../above.md", b"above\n").gzip(),
            unsupported,
        ),
        (
            "skill folder is a symlink",
            with(EntryType::Symlink, "skills/folder-check", "../folder-check").gzip(),
            unsupported,
        ),
        (
            "skill folder is a submodule",
            skill().folder("skills/folder-check").gzip(),
            unsupported,
        ),
        (
            "SKILL.md is a symlink",
            with(
                EntryType::Symlink,
                "skills/folder-check/SKILL.md",
                "../../SKILL.md",
            )
            .gzip(),
            unsupported,
        ),
    ];
    for (name, body, code) in cases {
        let server = Server::start(move |_| Reply::archive(body.clone()));
        let refusal = Fixture::new(&server.url).refused(&entry(NAMED_HASH));
        assert_eq!(refusal.code, code, "{name}: {refusal:?}");
        if code == unavailable {
            assert_eq!(refusal.detail["reason"], "busy", "{name}");
        }
    }

    // A special entry elsewhere in the repository doesn't concern the skill.
    let elsewhere = with(EntryType::Symlink, "other/link", "../folder-check").folder("vendor");
    let fixture = Fixture::new(&Server::archives([elsewhere]).url);
    fixture.source.checked(&entry(NAMED_HASH)).unwrap();
}

#[test]
fn github_archives_over_a_size_limit_are_refused() {
    let archive =
        |file: &str, size| named_folder(Archive::of(COMMIT)).file(file, &vec![b'x'; size]);
    let mib = 1024 * 1024;
    let server = |archive| Server::archives([archive]);
    let refused = |server: Server, limit: &dyn Fn(&mut archive::Archives)| {
        let mut fixture = Fixture::new(&server.url);
        limit(&mut fixture.source.archives);
        assert_eq!(
            fixture.refused(&entry(NAMED_HASH)).code,
            "skill_source_unsupported"
        );
    };
    refused(server(archive("other.md", 10)), &|limits| {
        limits.compressed_bytes = 100;
    });
    refused(server(archive("other.md", 2 * mib)), &|limits| {
        limits.unpacked_bytes = mib as u64;
    });
    refused(
        server(archive("folder-check/large.md", 2 * mib)),
        &|limits| {
            limits.files_bytes = mib as u64;
        },
    );
    // The same large file outside the skill's folder doesn't count toward it.
    let mut fixture = Fixture::new(&server(archive("other.md", 2 * mib)).url);
    fixture.source.archives.files_bytes = mib as u64;
    fixture.source.checked(&entry(NAMED_HASH)).unwrap();
}

#[test]
fn each_github_failure_names_its_cause() {
    const NOT_FOUND: &str = "GitHub has no public repository with this skill at that commit, so nothing was placed. Prefrontal tries again within a few minutes.";
    const UNREACHABLE: &str = "This computer couldn't reach GitHub to fetch this skill. Check its internet connection. Prefrontal tries again within a few minutes.";
    const BUSY: &str =
        "GitHub didn't deliver this skill right now. Prefrontal tries again within a few minutes.";
    const LOCAL: &str = "This computer couldn't save this skill. Check the free disk space. Prefrontal tries again within a few minutes.";

    let archive = || named_folder(Archive::of(COMMIT)).gzip();
    let reply = |reply: Reply| Server::start(move |_| reply.clone()).url;
    let elsewhere = Server::archives([named_folder(Archive::of(COMMIT))]);
    let moved = Reply {
        location: Some(format!(
            "{}/example-org/demo/tar.gz/{COMMIT}",
            elsewhere.url
        )),
        ..Reply::status(302)
    };
    let cut_off = Reply {
        missing: 10,
        ..Reply::archive(archive())
    };
    let stalled = Reply {
        stalls: true,
        ..cut_off.clone()
    };
    for (name, server, reason, message) in [
        ("404", reply(Reply::status(404)), "not_found", NOT_FOUND),
        ("503", reply(Reply::status(503)), "busy", BUSY),
        ("429", reply(Reply::status(429)), "busy", BUSY),
        ("redirect", reply(moved), "busy", BUSY),
        ("refused", refusing_address(), "unreachable", UNREACHABLE),
        ("cut off", reply(cut_off), "unreachable", UNREACHABLE),
        ("stalled", reply(stalled), "unreachable", UNREACHABLE),
    ] {
        let mut fixture = Fixture::new(&server);
        if name == "stalled" {
            fixture.source.archives.timeout = Duration::from_millis(500);
        }
        let started = Instant::now();
        let refusal = fixture.refused(&entry(NAMED_HASH));
        assert!(started.elapsed() < Duration::from_secs(10), "{name}");
        assert_eq!(refusal.code, "skill_source_unavailable", "{name}");
        assert_eq!(refusal.detail["reason"], reason, "{name}");
        assert_eq!(refusal.message, message, "{name}");
    }

    // A file where the scratch folder or the cache belongs stops all writing there.
    for blocked in ["scratch", "content"] {
        let fixture = Fixture::new(&reply(Reply::archive(archive())));
        let data = fixture.scratch.path().join("data");
        fs::create_dir(&data).unwrap();
        fs::write(data.join(blocked), b"in the way").unwrap();
        let failures = fixture.source.reconcile(&[&entry(NAMED_HASH)]);
        let refusal = failures.values().next().unwrap();
        assert_eq!(refusal.code, "skill_source_unavailable", "{blocked}");
        assert_eq!(refusal.detail["reason"], "local", "{blocked}");
        assert_eq!(refusal.message, LOCAL, "{blocked}");
        assert!(!fixture.placed().exists());
    }
}

#[test]
fn reading_a_github_archive_ends_at_the_deadline_too() {
    let scratch = ScratchDir::new("github-skill-late");
    let path = scratch.path().join("archive.tar.gz");
    fs::write(&path, named_folder(Archive::of(COMMIT)).gzip()).unwrap();
    let limits = archive::Archives::default();
    let find = |deadline| {
        let saved = archive::Saved {
            path: &path,
            commit: COMMIT,
            limits: &limits,
            deadline,
        };
        saved.find_folder("folder-check")
    };
    let now = Instant::now();
    assert_eq!(find(now + Duration::from_secs(60)).unwrap(), "folder-check");
    let refusal = find(now).unwrap_err().refusal(&entry(NAMED_HASH));
    assert_eq!(refusal.detail["reason"], "unreachable");
}

#[test]
fn a_failed_github_fetch_is_tried_again_within_five_minutes_and_can_succeed() {
    let fixed = Arc::new(AtomicBool::new(false));
    let body = named_folder(Archive::of(COMMIT)).gzip();
    let server = Server::start({
        let fixed = Arc::clone(&fixed);
        move |_| {
            if fixed.load(Ordering::SeqCst) {
                Reply::archive(body.clone())
            } else {
                Reply::status(503)
            }
        }
    });
    let fixture = Fixture::new(&server.url);
    let entry = entry(NAMED_HASH);
    let pass = |time| *fixture.source.failed.ahead.lock().unwrap() += time;
    fixture.refused(&entry);
    pass(Duration::from_secs(30));
    fixture.refused(&entry);
    assert_eq!(fixture.source.fetches(), 1, "fetched again at once");
    for fetches in 2..=10 {
        pass(Duration::from_secs(5 * 60));
        fixture.refused(&entry);
        assert_eq!(fixture.source.fetches(), fetches);
    }
    fixed.store(true, Ordering::SeqCst);
    pass(Duration::from_secs(5 * 60));
    assert!(fixture.source.reconcile(&[&entry]).is_empty());
    assert!(fixture.placed().join("SKILL.md").is_file());
}

/// Runs one test of this module again in its own process. The environment is
/// shared by every test in a process, so a test can't change it for itself.
fn rerun(test: &str, vars: &[(&str, &str)]) {
    let mut command =
        std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap());
    for proxy in ["ALL_PROXY", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY"] {
        command.env_remove(proxy).env_remove(proxy.to_lowercase());
    }
    let test = format!("catalog_github_skill::tests::{test}");
    let output = command
        .env_remove("REQUEST_METHOD")
        .envs(vars.iter().copied())
        .args(["--exact", &test, "--nocapture"])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed; 0 failed"),
        "{test}: {stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn github_skills_install_where_no_program_can_be_found() {
    for test in [
        "github_skill_fetch_update_cache_conflict_and_removal",
        "fetch_tests::github_archives_give_the_content_hashes_git_gives_in_folder_order",
    ] {
        rerun(test, &[("PATH", "")]);
    }
}

#[test]
fn github_archives_are_fetched_through_the_proxy_the_environment_names() {
    const PROXIED: &str = "PREFRONTAL_TEST_GITHUB_PROXY";
    if std::env::var_os(PROXIED).is_none() {
        // Only the proxy can answer for this name, because it doesn't exist.
        let proxy = Server::start(|target| {
            assert_eq!(
                target,
                format!("http://github.invalid/example-org/demo/tar.gz/{COMMIT}")
            );
            Reply::archive(named_folder(Archive::of(COMMIT)).gzip())
        });
        for variable in ["http_proxy", "ALL_PROXY"] {
            rerun(
                "fetch_tests::github_archives_are_fetched_through_the_proxy_the_environment_names",
                &[(PROXIED, "1"), (variable, &proxy.url)],
            );
        }
        return;
    }
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let fixture = Fixture::new("http://github.invalid");
    fixture.source.checked(&entry(NAMED_HASH)).unwrap();
}

#[test]
fn a_skill_change_is_shown_as_a_unified_patch_with_three_lines_of_context() {
    let old: Vec<_> = (1..=20).map(|line| format!("line {line}\n")).collect();
    let mut new = old.clone();
    new[1] = "changed 2\n".into();
    new[14] = "line 15\ragain\n".into();
    new[19] = "line 20".into();
    let patch = text_diff(old.concat().as_bytes(), new.concat().as_bytes());
    assert_eq!(
        patch,
        "--- a/old/SKILL.md\n+++ b/new/SKILL.md\n\
         @@ -1,5 +1,5 @@\n line 1\n-line 2\n+changed 2\n line 3\n line 4\n line 5\n\
         @@ -12,9 +12,9 @@\n line 12\n line 13\n line 14\n-line 15\n+line 15\ragain\n\
         \x20line 16\n line 17\n line 18\n line 19\n-line 20\n+line 20\n\
         \\ No newline at end of file\n"
    );
    assert_eq!(
        text_diff(old.concat().as_bytes(), old.concat().as_bytes()),
        ""
    );
}
