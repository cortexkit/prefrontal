//! Reads one skill's folder from the archive GitHub serves for a commit.
//!
//! An archive follows the repository's `.gitattributes`: it leaves out files
//! marked `export-ignore`, fills in `export-subst` and converts line ends for
//! `eol=crlf`. A skill with such files doesn't match the content hash its install
//! set recorded, so it isn't placed.

use super::{supported, Bundle, Entry, File, SourceError, Sources, Unavailable};
use std::collections::BTreeSet;
use std::fs;
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tar::EntryType;

const ARCHIVE: &str = "archive.tar.gz";
const MIB: u64 = 1024 * 1024;
/// Git writes only the commit into the global header, so a longer one isn't its.
const GLOBAL_HEADER_BYTES: u64 = 4 * 1024;

/// Where archives come from and how much of one is read.
#[derive(Clone)]
pub(super) struct Archives {
    server: String,
    /// For the whole fetch: the download and both readings of the archive.
    pub(super) timeout: Duration,
    pub(super) compressed_bytes: u64,
    pub(super) unpacked_bytes: u64,
    /// The most the files of one skill may hold together.
    pub(super) files_bytes: u64,
}

impl Default for Archives {
    fn default() -> Self {
        Self::at("https://codeload.github.com")
    }
}

impl Archives {
    pub(super) fn at(server: &str) -> Self {
        Self {
            server: server.into(),
            timeout: Duration::from_secs(60),
            compressed_bytes: 256 * MIB,
            unpacked_bytes: 1024 * MIB,
            files_bytes: 64 * MIB,
        }
    }

    fn download(&self, entry: &Entry, to: &Path, deadline: Instant) -> Result<(), SourceError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| SourceError::because(Unavailable::Local, &error))?;
        let received = runtime.block_on(async {
            tokio::time::timeout_at(deadline.into(), self.receive(entry, to))
                .await
                .unwrap_or_else(|_| Err(late()))
        });
        // Dropping the runtime would wait for a name lookup that is still
        // running, and so exceed the deadline.
        runtime.shutdown_background();
        received
    }

    async fn receive(&self, entry: &Entry, to: &Path) -> Result<(), SourceError> {
        let unreachable = |error: reqwest::Error| match crate::internet_http::proxy_error(&error) {
            Some(proxy) => SourceError::because(Unavailable::Unreachable, &proxy),
            None => SourceError::because(Unavailable::Unreachable, &error),
        };
        let local = |error: io::Error| SourceError::because(Unavailable::Local, &error);
        // A redirect could lead to another host, so none is followed.
        let client = crate::internet_http::client_builder()
            .map_err(|error| SourceError::because(Unavailable::Unreachable, &error))?
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(unreachable)?;
        let mut response = client
            .get(format!(
                "{}/{}/tar.gz/{}",
                self.server,
                entry.repository(),
                entry.commit()
            ))
            .send()
            .await
            .map_err(unreachable)?;
        let status = response.status();
        if status != reqwest::StatusCode::OK {
            let reason = if status == reqwest::StatusCode::NOT_FOUND {
                Unavailable::NotFound
            } else {
                Unavailable::Busy
            };
            return Err(SourceError::Unavailable(
                reason,
                format!("GitHub answered with status {status}"),
            ));
        }
        let mut file = fs::File::create(to).map_err(local)?;
        let mut received = 0;
        while let Some(chunk) = response.chunk().await.map_err(unreachable)? {
            received += chunk.len() as u64;
            if received > self.compressed_bytes {
                return Err(SourceError::Unsupported(
                    "the repository's archive is too large to download",
                ));
            }
            file.write_all(&chunk).map_err(local)?;
        }
        Ok(())
    }
}

/// The archive of one repository at one commit, in a folder that is deleted
/// with this value, or why it couldn't be downloaded.
pub(super) struct Download {
    repository: String,
    commit: String,
    scratch: Result<tempfile::TempDir, SourceError>,
}

impl Download {
    fn holds(&self, entry: &Entry) -> bool {
        self.repository == entry.repository() && self.commit == entry.commit()
    }
}

/// The last download of one check, prefetch or placement pass.
pub(super) type LastDownload = Arc<Mutex<Option<Download>>>;

impl Sources {
    /// Sources for one check, prefetch or placement pass. Its skills from one
    /// repository and commit share a single download, also a failed one. An
    /// archive can be large, so only the last one is kept, and it is deleted
    /// together with the returned value and its clones.
    pub fn for_one_run(&self) -> Self {
        Self {
            last_download: Some(LastDownload::default()),
            ..self.clone()
        }
    }

    pub(super) fn bundle(&self, entry: &Entry) -> Result<Bundle, SourceError> {
        let deadline = Instant::now() + self.archives.timeout;
        let single_use = LastDownload::default();
        let mut last = self
            .last_download
            .as_ref()
            .unwrap_or(&single_use)
            .lock()
            .unwrap();
        if !last.as_ref().is_some_and(|last| last.holds(entry)) {
            // Delete the previous archive before the next one takes up space.
            *last = None;
        }
        let download = last.get_or_insert_with(|| Download {
            repository: entry.repository().into(),
            commit: entry.commit().into(),
            scratch: self.download(entry, deadline),
        });
        let scratch = download.scratch.as_ref().map_err(Clone::clone)?;
        let saved = Saved {
            path: &scratch.path().join(ARCHIVE),
            commit: entry.commit(),
            limits: &self.archives,
            deadline,
        };
        let folder = saved.find_folder(entry.skill())?;
        let files = saved.read_files(&folder)?;
        Ok(Bundle { folder, files })
    }

    fn download(&self, entry: &Entry, deadline: Instant) -> Result<tempfile::TempDir, SourceError> {
        let scratch = self
            .scratch()
            .map_err(|error| SourceError::because(Unavailable::Local, &error))?;
        self.archives
            .download(entry, &scratch.path().join(ARCHIVE), deadline)?;
        Ok(scratch)
    }
}

fn late() -> SourceError {
    SourceError::Unavailable(
        Unavailable::Unreachable,
        "the archive wasn't fetched and read in time".into(),
    )
}

fn unusable(cause: &str) -> SourceError {
    SourceError::Unavailable(Unavailable::Busy, cause.into())
}

/// Every error while reading the saved archive passes through here: either one
/// that [`Bounded`] raised, or damage in the archive itself.
impl From<io::Error> for SourceError {
    fn from(error: io::Error) -> Self {
        error
            .downcast::<SourceError>()
            .unwrap_or_else(|error| SourceError::because(Unavailable::Busy, &error))
    }
}

/// Stops a small archive that unpacks to a huge one.
struct Bounded<R> {
    inner: R,
    remaining: u64,
    deadline: Instant,
}

impl<R: Read> Read for Bounded<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if Instant::now() >= self.deadline {
            return Err(io::Error::other(late()));
        }
        let read = self.inner.read(buffer)?;
        self.remaining = self.remaining.checked_sub(read as u64).ok_or_else(|| {
            io::Error::other(SourceError::Unsupported(
                "the repository's archive is too large when unpacked",
            ))
        })?;
        Ok(read)
    }
}

type Item<'a> = tar::Entry<'a, Bounded<flate2::read::GzDecoder<io::BufReader<fs::File>>>>;

/// What the archive holds at one of the folders a skill may be in.
#[derive(Default)]
struct Candidate {
    folder: Option<EntryType>,
    filled: bool,
    skill: Option<EntryType>,
}

/// A downloaded archive. It is only ever read as a stream, never unpacked.
pub(super) struct Saved<'a> {
    pub(super) path: &'a Path,
    pub(super) commit: &'a str,
    pub(super) limits: &'a Archives,
    pub(super) deadline: Instant,
}

impl Saved<'_> {
    /// Visits every entry with its path in the repository, which is the path in
    /// the archive without the one top folder.
    fn visit(
        &self,
        mut visit: impl FnMut(&[u8], &mut Item<'_>) -> Result<(), SourceError>,
    ) -> Result<(), SourceError> {
        let saved = fs::File::open(self.path)
            .map_err(|error| SourceError::because(Unavailable::Local, &error))?;
        let mut archive = tar::Archive::new(Bounded {
            inner: flate2::read::GzDecoder::new(io::BufReader::new(saved)),
            remaining: self.limits.unpacked_bytes,
            deadline: self.deadline,
        });
        let mut commit_checked = false;
        for item in archive.entries()? {
            let mut item = item?;
            let kind = item.header().entry_type();
            if kind == EntryType::XGlobalHeader {
                self.check_commit(&mut item)?;
                commit_checked = true;
                continue;
            }
            if !commit_checked {
                break;
            }
            let path = item.path_bytes().into_owned();
            let path = match kind {
                EntryType::Directory => path.strip_suffix(b"/").unwrap_or(&path),
                _ => &path,
            };
            if let Some(slash) = path.iter().position(|&byte| byte == b'/') {
                visit(&path[slash + 1..], &mut item)?;
            }
        }
        if !commit_checked {
            return Err(unusable("the archive doesn't name its commit"));
        }
        // The last entry ends before the archive does. Read on, so that a cut-off
        // end is noticed and the checksum of the whole is compared.
        io::copy(&mut archive.into_inner(), &mut io::sink())?;
        Ok(())
    }

    fn check_commit(&self, header: &mut Item<'_>) -> Result<(), SourceError> {
        if header.size() > GLOBAL_HEADER_BYTES {
            return Err(unusable("the archive's global header is too long"));
        }
        if let Some(records) = header.pax_extensions()? {
            for record in records {
                let record = record?;
                if record.key_bytes() == b"comment" {
                    return if record.value_bytes() == self.commit.as_bytes() {
                        Ok(())
                    } else {
                        Err(unusable("the archive is of another commit"))
                    };
                }
            }
        }
        Err(unusable("the archive doesn't name its commit"))
    }

    pub(super) fn find_folder(&self, skill: &str) -> Result<String, SourceError> {
        let folders = [format!("skills/{skill}"), skill.to_owned(), String::new()];
        let mut found = [(); 3].map(|()| Candidate::default());
        let mut root_text = Vec::new();
        self.visit(|path, item| {
            let kind = item.header().entry_type();
            for (folder, candidate) in folders.iter().zip(&mut found) {
                let Some(inside) = path.strip_prefix(folder.as_bytes()) else {
                    continue;
                };
                let inside = if folder.is_empty() {
                    inside
                } else if inside.is_empty() {
                    candidate.folder = Some(kind);
                    continue;
                } else if let Some(inside) = inside.strip_prefix(b"/") {
                    inside
                } else {
                    continue;
                };
                candidate.filled = true;
                if inside == b"SKILL.md" {
                    candidate.skill = Some(kind);
                    if folder.is_empty() {
                        item.take(self.limits.files_bytes)
                            .read_to_end(&mut root_text)?;
                    }
                }
            }
            Ok(())
        })?;
        for (folder, candidate) in folders.into_iter().zip(found) {
            if !candidate.filled {
                match candidate.folder {
                    None | Some(EntryType::Regular) => continue,
                    // An empty folder is a submodule, because Git stores no others.
                    Some(_) => {
                        return Err(SourceError::Unsupported(
                            "the skill's folder is a link or a submodule",
                        ))
                    }
                }
            }
            match candidate.skill {
                None => continue,
                Some(EntryType::Regular) => {}
                Some(_) => {
                    return Err(SourceError::Unsupported(
                        "the skill's SKILL.md isn't a regular file",
                    ))
                }
            }
            if folder.is_empty() {
                let text = std::str::from_utf8(&root_text)
                    .map_err(|_| SourceError::Unsupported("the skill's SKILL.md isn't UTF-8"))?;
                if crate::knowhow::frontmatter(text)
                    .ok()
                    .and_then(|(mut fields, _)| fields.remove("name"))
                    .as_deref()
                    != Some(skill)
                {
                    continue;
                }
            }
            return Ok(folder);
        }
        Err(SourceError::Unavailable(
            Unavailable::NotFound,
            "the repository has no folder with this skill at that commit".into(),
        ))
    }

    fn read_files(&self, folder: &str) -> Result<Vec<File>, SourceError> {
        let mut files = Vec::new();
        let mut folders = BTreeSet::new();
        let mut filled = BTreeSet::new();
        let mut remaining = self.limits.files_bytes;
        self.visit(|path, item| {
            let inside = if folder.is_empty() {
                Some(path)
            } else {
                path.strip_prefix(folder.as_bytes())
                    .and_then(|rest| rest.strip_prefix(b"/"))
            };
            let Some(path) = inside else {
                return Ok(());
            };
            let path = std::str::from_utf8(path).map_err(|_| {
                SourceError::Unsupported("the skill's folder holds a path that isn't UTF-8")
            })?;
            match item.header().entry_type() {
                EntryType::Regular => {}
                EntryType::Directory => {
                    folders.insert(path.to_owned());
                    return Ok(());
                }
                _ => {
                    return Err(SourceError::Unsupported(
                        "the skill's folder holds a link or a special file",
                    ))
                }
            }
            // GitHub's archives also set group bits, which Git doesn't store.
            let mode = if item.header().mode()? & 0o100 != 0 {
                "100755"
            } else {
                "100644"
            };
            supported(path, mode)?;
            remaining = remaining
                .checked_sub(item.size())
                .ok_or(SourceError::Unsupported(
                    "the skill's files are too large together",
                ))?;
            let mut bytes = Vec::new();
            item.read_to_end(&mut bytes)?;
            filled.extend(
                path.match_indices('/')
                    .map(|(slash, _)| path[..slash].to_owned()),
            );
            files.push(File {
                path: path.into(),
                mode: mode.into(),
                bytes,
            });
            Ok(())
        })?;
        if !folders.is_subset(&filled) {
            return Err(SourceError::Unsupported(
                "the skill's folder holds an empty folder, which is a submodule",
            ));
        }
        Ok(files)
    }
}
