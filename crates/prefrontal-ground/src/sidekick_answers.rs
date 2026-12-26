//! Research answers saved in the checkout's `.cortexkit/sidekick-answers` directory.

#[cfg(windows)]
use crate::worktree::hydration_fs::windows as rooted;
#[cfg(unix)]
use std::ffi::CString;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Write};
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

pub const DIRECTORY: &str = ".cortexkit/sidekick-answers";
/// Space reserved for delivery prose, including the saved answer's location.
pub const NOTICE_FRAME_BYTES: usize = 2_048;
/// The ignore rule that keeps saved answers (and the ignore file itself) out of Git.
/// This is the single source for the rule: the writer and the attach path both use it.
pub const IGNORE_CONTENTS: &[u8] = b"*\n";
const RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// An answer is saved right after its request ends. A file that changed later than
/// this after the end was changed by someone else.
const SAVE_DELAY: Duration = Duration::from_secs(60);

/// When the request with this id ended, if it is on record.
pub type AnswerTimes = Arc<dyn Fn(&str) -> Option<SystemTime> + Send + Sync>;

#[derive(Clone)]
pub struct Checkout {
    pub path: std::path::PathBuf,
    /// Set to clear old answers from this checkout with each save.
    pub prune: Option<AnswerTimes>,
}

impl Checkout {
    pub fn save_note(&self, request_id: &str, answer: &str) -> io::Result<String> {
        save(&self.path, self.prune.as_ref(), request_id, answer)
            .map(|path| format!("Full answer saved at {path}"))
    }
}

#[derive(Clone, Copy)]
pub enum WorkShowCopy<'a> {
    Readable(&'a Path),
    Hidden(&'a Path),
}

impl WorkShowCopy<'_> {
    fn save(self, request_id: &str, answer: &str) -> io::Result<()> {
        let directory = match self {
            Self::Readable(directory) | Self::Hidden(directory) => directory,
        };
        save_for_work_show(directory, request_id, answer)
    }

    fn readable_path(self, request_id: &str) -> Option<String> {
        match self {
            Self::Readable(directory) => {
                Some(answer_path(directory, request_id).display().to_string())
            }
            Self::Hidden(_) => None,
        }
    }
}

fn answer_path(directory: &Path, request_id: &str) -> std::path::PathBuf {
    directory.join(format!("{request_id}.md"))
}

fn checkout_answer_path(request_id: &str) -> String {
    format!("{DIRECTORY}/{request_id}.md")
}

fn valid_request_id(request_id: &str) -> bool {
    !request_id.is_empty()
        && request_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

/// Look for the checkout copy first, then the module's readable fallback.
pub fn saved_head_answer_path(
    checkout: Option<&Checkout>,
    fallback: &Path,
    request_id: &str,
) -> Option<String> {
    if !valid_request_id(request_id) {
        return None;
    }
    let is_file = |path: &Path| std::fs::symlink_metadata(path).is_ok_and(|info| info.is_file());
    let relative = checkout_answer_path(request_id);
    if checkout.is_some_and(|checkout| is_file(&checkout.path.join(&relative))) {
        return Some(relative);
    }
    let fallback = answer_path(fallback, request_id);
    is_file(&fallback).then(|| fallback.display().to_string())
}

pub fn with_saved_answer(checkout: Option<&Checkout>, request_id: &str, answer: &str) -> String {
    match checkout {
        Some(checkout) => {
            let note = checkout
                .save_note(request_id, answer)
                .unwrap_or_else(|_| "Full answer file couldn't be written.".into());
            format!("{answer}\n\n{note}")
        }
        None => answer.into(),
    }
}

/// Deliver the bounded map preview, but put the complete rendering in its file.
/// Detached calls also keep a copy for `work(show)` after the checkout goes away.
pub fn bounded_map_answer(
    checkout: Option<&Checkout>,
    work_show_copy: WorkShowCopy<'_>,
    request_id: &str,
    preview: &str,
    full: &str,
    detached: bool,
) -> io::Result<String> {
    let checkout_path = checkout
        .and_then(|checkout| save(&checkout.path, checkout.prune.as_ref(), request_id, full).ok());
    let path = match checkout_path {
        Some(path) => {
            if detached {
                let _ = work_show_copy.save(request_id, full);
            }
            path
        }
        None => {
            let saved = work_show_copy.save(request_id, full);
            let path = work_show_copy.readable_path(request_id).ok_or_else(|| {
                io::Error::other(
                    "it couldn't be written to your checkout. That's a storage failure: report it rather than running the research again",
                )
            })?;
            saved?;
            path
        }
    };
    let inline = format!("{preview}\n\nFull answer saved at {path}");
    use crate::tool_result_pages as pages;
    if pages::fits(&inline, pages::MAX_MODEL_VISIBLE_BYTES) {
        Ok(inline)
    } else {
        page_to_file(&inline, &path).map_err(io::Error::other)
    }
}

/// Foreground answers have no detached work handle. Their continuation is the
/// saved file, rather than a new sidekick call that would repeat the research.
pub fn tool_answer(
    checkout: Option<&Checkout>,
    work_show_copy: WorkShowCopy<'_>,
    request_id: &str,
    answer: &str,
) -> Result<String, String> {
    let saved =
        checkout.map(|checkout| save(&checkout.path, checkout.prune.as_ref(), request_id, answer));
    let inline = match &saved {
        Some(Ok(path)) => format!("{answer}\n\nFull answer saved at {path}"),
        Some(Err(_)) => format!("{answer}\n\nFull answer file couldn't be written."),
        None => answer.to_owned(),
    };
    if crate::tool_result_pages::fits(&inline, crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES) {
        return Ok(inline);
    }
    let path = saved
        .and_then(Result::ok)
        .or_else(|| {
            work_show_copy.save(request_id, answer).ok()?;
            work_show_copy.readable_path(request_id)
        })
        .ok_or_else(|| match work_show_copy {
            WorkShowCopy::Hidden(_) => "The answer is too large to return at once and couldn't be saved in your checkout. That's a storage failure: report it rather than running the research again.".to_string(),
            WorkShowCopy::Readable(_) => "The answer is too large to return at once and couldn't be saved to a file. That's a storage failure: report it rather than running the research again.".to_string(),
        })?;
    page_to_file(answer, &path)
}

fn page_to_file(answer: &str, path: &str) -> Result<String, String> {
    crate::tool_result_pages::page_with_source(
        answer,
        0,
        &[],
        crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES,
        serde_json::json!({"path":path}),
        |_| serde_json::json!({"read_saved_path":path}),
    )
    // The model reads the page as text: the answer's first part, then where the
    // rest is. The page's own JSON stays out of the reply.
    .map(|page| crate::tool_result_pages::page_text(&page))
}

pub fn save(
    checkout: &Path,
    prune: Option<&AnswerTimes>,
    request_id: &str,
    answer: &str,
) -> io::Result<String> {
    if !valid_request_id(request_id) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid request id",
        ));
    }
    let root = open_root(checkout)?;
    let cortexkit = directory(&root, ".cortexkit")?;
    let answers = directory(&cortexkit, "sidekick-answers")?;
    write_ignore_file(&answers)?;
    if let Some(times) = prune {
        prune_old(&answers, SystemTime::now(), times);
    }
    let name = format!("{request_id}.md");
    regular_file_exists(&answers, &name)?;
    atomic_write(&answers, &name, answer.as_bytes())?;
    credit(request_id, answer);
    Ok(checkout_answer_path(request_id))
}

/// Recreate the writer's ignore rule in a fresh worktree before the attach
/// would-commit check runs. A new worktree created by `git worktree add` never
/// contains the answers directory: the ignore file itself is ignored, so it is
/// never committed and never checked out. Without this step the check sees a
/// saved answer as a file that would show up in `git status` and refuses it.
/// Uses the same secure directory primitives and the same [`IGNORE_CONTENTS`]
/// as [`save`], so the rule stays defined in one place.
pub fn ensure_ignored(worktree: &Path) -> io::Result<()> {
    let root = open_root(worktree)?;
    let cortexkit = directory(&root, ".cortexkit")?;
    let answers = directory(&cortexkit, "sidekick-answers")?;
    write_ignore_file(&answers)
}

/// Ignore the answers and the ignore file itself, even when the checkout has no
/// .cortexkit rules. An ignore file that is there already may hold the person's
/// own rules and stays as it is.
fn write_ignore_file(answers: &File) -> io::Result<()> {
    if regular_file_exists(answers, ".gitignore")? {
        return Ok(());
    }
    atomic_write(answers, ".gitignore", IGNORE_CONTENTS)
}

pub fn save_for_work_show(directory: &Path, request_id: &str, answer: &str) -> io::Result<()> {
    crate::private_state::create_private_dir(directory)?;
    let directory = open_root(directory)?;
    atomic_write(&directory, &format!("{request_id}.md"), answer.as_bytes())?;
    credit(request_id, answer);
    Ok(())
}

fn credit(request_id: &str, answer: &str) {
    prefrontal_core::write_ledger::credit(
        prefrontal_core::write_ledger::Domain::Artifacts,
        request_id,
        answer.len() as u64,
        answer.len() as u64,
    );
}

#[cfg(unix)]
fn open_root(path: &Path) -> io::Result<File> {
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
}

#[cfg(windows)]
use rooted::open_directory_path as open_root;

#[cfg(unix)]
fn directory(parent: &File, name: &str) -> io::Result<File> {
    let c_name = CString::new(name)?;
    if unsafe { libc::mkdirat(parent.as_raw_fd(), c_name.as_ptr(), 0o700) } != 0 {
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::AlreadyExists {
            return Err(error);
        }
    }
    // Directory descriptors prevent a substituted symlink from redirecting a write.
    crate::internal_docs::open_at(parent, OsStr::new(name), libc::O_RDONLY | libc::O_DIRECTORY)
}

#[cfg(windows)]
fn directory(parent: &File, name: &str) -> io::Result<File> {
    rooted::private_child_directory(parent, OsStr::new(name)).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("could not open the sidekick answer folder {name}: {error}"),
        )
    })
}

/// Whether `name` is there. Anything but a regular file at that name is refused.
#[cfg(unix)]
fn regular_file_exists(directory: &File, name: &str) -> io::Result<bool> {
    let name = CString::new(name)?;
    let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
    if unsafe {
        libc::fstatat(
            directory.as_raw_fd(),
            name.as_ptr(),
            stat.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        let error = io::Error::last_os_error();
        return if error.kind() == io::ErrorKind::NotFound {
            Ok(false)
        } else {
            Err(error)
        };
    }
    if unsafe { stat.assume_init() }.st_mode & libc::S_IFMT != libc::S_IFREG {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "answer destination is not a regular file",
        ));
    }
    Ok(true)
}

#[cfg(windows)]
fn regular_file_exists(directory: &File, name: &str) -> io::Result<bool> {
    match rooted::inspect_child(directory, OsStr::new(name)) {
        Ok(file) if file.metadata()?.is_file() => Ok(true),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "answer destination is not a regular file",
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn temporary_name() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        ".answer-{}-{}.tmp",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

#[cfg(unix)]
fn atomic_write(directory: &File, name: &str, bytes: &[u8]) -> io::Result<()> {
    let temporary = temporary_name();
    let mut file = crate::internal_docs::open_at(
        directory,
        OsStr::new(&temporary),
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL,
    )?;
    let temporary = CString::new(temporary)?;
    let result = (|| {
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        file.write_all(bytes)?;
        file.sync_all()?;
        regular_file_exists(directory, name)?;
        let name = CString::new(name)?;
        // renameat publishes all bytes at once and never dereferences the destination.
        if unsafe {
            libc::renameat(
                directory.as_raw_fd(),
                temporary.as_ptr(),
                directory.as_raw_fd(),
                name.as_ptr(),
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    })();
    if result.is_err() {
        unsafe { libc::unlinkat(directory.as_raw_fd(), temporary.as_ptr(), 0) };
    }
    result
}

#[cfg(windows)]
fn atomic_write(directory: &File, name: &str, bytes: &[u8]) -> io::Result<()> {
    let temporary = temporary_name();
    let mut file =
        rooted::create_private_regular(directory, OsStr::new(&temporary)).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("could not create the temporary file for sidekick answer {name}: {error}"),
            )
        })?;
    let result = (|| {
        file.write_all(bytes)?;
        file.sync_all()?;
        let destination = OsStr::new(name);
        let replace = match rooted::inspect_child(directory, destination) {
            Ok(existing) if existing.metadata()?.is_file() => true,
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "answer destination is not a regular file",
                ))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => false,
            Err(error) => return Err(error),
        };
        rooted::publish(&file, directory, destination, replace).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("could not move sidekick answer {name} into place: {error}"),
            )
        })
    })();
    if result.is_err() {
        let _ = rooted::delete_open_windows_entry(&file);
    }
    result
}

/// Remove the old answers that nobody has changed. The folder lies in the person's
/// checkout and may hold notes of theirs, or answers they have edited. So a file
/// goes only if its name is a request's id and it is as old as that request's end.
fn prune_old(directory: &File, now: SystemTime, times: &AnswerTimes) {
    let Ok(names) = crate::internal_docs::names(directory) else {
        return;
    };
    for name in names {
        let Some(ended) = name
            .to_str()
            .and_then(|name| name.strip_suffix(".md"))
            .filter(|id| id.starts_with("sk_") && valid_request_id(id))
            .and_then(|id| times(id))
        else {
            continue;
        };
        #[cfg(unix)]
        let opened =
            crate::internal_docs::open_at(directory, &name, libc::O_RDONLY | libc::O_NONBLOCK);
        #[cfg(windows)]
        let opened = rooted::open_for_rename(directory, &name);
        let Ok(file) = opened else {
            continue;
        };
        let Ok(metadata) = file.metadata() else {
            continue;
        };
        let old_and_ours = metadata.is_file()
            && metadata.modified().is_ok_and(|modified| {
                modified <= ended + SAVE_DELAY
                    && now
                        .duration_since(modified)
                        .is_ok_and(|age| age > RETENTION)
            });
        if old_and_ours {
            #[cfg(unix)]
            let _ = remove_unchanged(directory, &name, &metadata);
            #[cfg(windows)]
            let _ = rooted::delete_open_windows_entry(&file);
        }
    }
}

/// Remove the file that was checked, and not one that an editor saved under its
/// name since. Unix removes by name, so the file is moved aside and looked at first.
#[cfg(unix)]
fn remove_unchanged(directory: &File, name: &OsStr, checked: &std::fs::Metadata) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;

    let state = |file: &std::fs::Metadata| {
        (
            file.dev(),
            file.ino(),
            file.mtime(),
            file.mtime_nsec(),
            file.len(),
        )
    };
    let aside = temporary_name();
    let c_aside = CString::new(aside.as_str())?;
    let c_name = CString::new(name.as_bytes())?;
    let fd = directory.as_raw_fd();
    if unsafe { libc::renameat(fd, c_name.as_ptr(), fd, c_aside.as_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let unchanged = crate::internal_docs::open_at(
        directory,
        OsStr::new(&aside),
        libc::O_RDONLY | libc::O_NONBLOCK,
    )
    .and_then(|file| file.metadata())
    .is_ok_and(|moved| state(&moved) == state(checked));
    // A changed file gets its name back. If yet another one has taken the name,
    // the link fails and both stay.
    if unchanged || unsafe { libc::linkat(fd, c_aside.as_ptr(), fd, c_name.as_ptr(), 0) } == 0 {
        unsafe { libc::unlinkat(fd, c_aside.as_ptr(), 0) };
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn work_list_finds_a_foreground_answer_saved_in_the_module_fallback() {
        let dir = scratch();
        let fallback = dir.path().join("sidekick-answers");
        let request = "sk_123";
        assert_eq!(saved_head_answer_path(None, &fallback, request), None);

        let answer = "A line from the review.\n".repeat(4_000);
        let reply = tool_answer(None, WorkShowCopy::Readable(&fallback), request, &answer)
            .expect("an oversized answer without a checkout uses the module copy");
        let path = saved_head_answer_path(None, &fallback, request).expect("fallback answer path");
        let next: serde_json::Value = serde_json::from_str(reply.lines().last().unwrap()).unwrap();
        assert_eq!(
            next["read_saved_path"].as_str(),
            Some(path.as_str()),
            "work list must find the same path the reply named"
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), answer);
    }
    #[test]
    fn sidekick_model_budget_keeps_the_saved_answer_continuation() {
        use crate::tool_result_pages as pages;
        let dir = scratch();
        for answer in ["x\n".repeat(2001), "🌍".repeat(12_801)] {
            let reply =
                tool_answer(None, WorkShowCopy::Readable(dir.path()), "sk_long", &answer).unwrap();
            assert!(pages::fits(&reply, pages::MAX_MODEL_VISIBLE_BYTES));
            let next: serde_json::Value =
                serde_json::from_str(reply.lines().last().unwrap()).unwrap();
            assert!(reply.contains(pages::MORE_NOTICE));
            assert_eq!(
                fs::read_to_string(next["read_saved_path"].as_str().unwrap()).unwrap(),
                answer
            );
        }
    }

    fn scratch() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("sidekick-answers-")
            .tempdir_in(prefrontal_test_support::scratch_root())
            .unwrap()
    }

    // A real file symlink needs privileges that are not required for the Windows junction test.
    #[cfg(unix)]
    #[test]
    fn answer_destination_symlinks_are_refused_without_following() {
        let root = scratch();
        let path = save(root.path(), None, "sk_test", "original").unwrap();
        let outside = root.path().join("outside.md");
        fs::write(&outside, "untouched").unwrap();
        fs::remove_file(root.path().join(&path)).unwrap();
        std::os::unix::fs::symlink(&outside, root.path().join(&path)).unwrap();

        assert!(save(root.path(), None, "sk_test", "replacement").is_err());
        assert_eq!(fs::read_to_string(&outside).unwrap(), "untouched");
        assert!(fs::symlink_metadata(root.path().join(path))
            .unwrap()
            .file_type()
            .is_symlink());
    }

    #[test]
    fn answer_directory_symlinks_and_unsafe_ids_are_refused() {
        let root = scratch();
        let outside = scratch();
        #[cfg(unix)]
        std::os::unix::fs::symlink(outside.path(), root.path().join(".cortexkit")).unwrap();
        #[cfg(windows)]
        rooted::junction_for_test(outside.path(), &root.path().join(".cortexkit"));
        assert!(save(root.path(), None, "sk_test", "answer").is_err());
        assert_eq!(fs::read_dir(outside.path()).unwrap().count(), 0);
        assert!(save(outside.path(), None, "../escape", "answer").is_err());
    }

    fn set_age(path: &Path, age: Duration) {
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(SystemTime::now() - age))
            .unwrap();
    }

    #[test]
    fn head_prunes_only_its_own_unchanged_old_answers() {
        const DAY: Duration = Duration::from_secs(24 * 60 * 60);
        let root = scratch();
        let folder = root.path().join(DIRECTORY);
        for id in ["sk_old", "sk_edited", "sk_unrecorded", "sk_recent"] {
            save(root.path(), None, id, "answer").unwrap();
        }
        fs::write(folder.join("notes.md"), "my notes").unwrap();
        fs::write(folder.join(".gitignore"), "*\n!notes.md\n").unwrap();
        for (name, days) in [
            ("sk_old.md", 9),
            ("sk_edited.md", 8),
            ("sk_unrecorded.md", 9),
            ("notes.md", 9),
        ] {
            set_age(&folder.join(name), DAY * days);
        }
        let times: AnswerTimes = Arc::new(|id: &str| {
            assert_ne!(id, "notes");
            let days = match id {
                "sk_unrecorded" => return None,
                "sk_recent" => 0,
                _ => 9,
            };
            Some(SystemTime::now() - DAY * days)
        });

        save(root.path(), None, "sk_worker", "new").unwrap();
        assert!(
            folder.join("sk_old.md").exists(),
            "worktrees retain their answers until disposal"
        );
        save(root.path(), Some(&times), "sk_new", "new").unwrap();
        let mut left = fs::read_dir(&folder)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<Vec<_>>();
        left.sort();
        assert_eq!(
            left,
            [
                ".gitignore",
                "notes.md",
                "sk_edited.md",
                "sk_new.md",
                "sk_recent.md",
                "sk_unrecorded.md",
                "sk_worker.md",
            ]
        );
        assert_eq!(
            fs::read_to_string(folder.join(".gitignore")).unwrap(),
            "*\n!notes.md\n"
        );
    }

    #[test]
    fn retry_atomically_replaces_the_answer_without_leaving_temporary_files() {
        let root = scratch();
        let path = save(root.path(), None, "sk_test", "first").unwrap();
        save(root.path(), None, "sk_test", "second\n完整答案\n").unwrap();
        assert_eq!(
            fs::read(root.path().join(path)).unwrap(),
            "second\n完整答案\n".as_bytes()
        );
        assert_eq!(
            fs::read_dir(root.path().join(DIRECTORY)).unwrap().count(),
            2
        );
        assert_eq!(
            fs::read(root.path().join(DIRECTORY).join(".gitignore")).unwrap(),
            b"*\n"
        );
    }
}
