//! Private copies of local files on their way into the artifact store.
//!
//! A file that an agent attaches by path can be large, and it can change at any moment. Its bytes
//! are read once, into a private file beside the store. The checksums, a look at a picture and the
//! stored artifact all come from that copy, so none of them needs the file in memory.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Duration;

use prefrontal_core::write_ledger;
use prefrontal_core_store::{
    AlfonsoCoreStore, ArtifactKind, ArtifactRecord, CreateArtifact, ImageDimensions,
};
use sha2::{Digest as _, Sha256};

use super::{
    artifact_store_location, blob_lifecycle_lock, cas_path, now_ms, refined_agent_file_mime,
    require_nonempty, too_large, unlink_if_present, ArtifactCaller, ArtifactOpError, TempFile,
    PREFRONTAL_MODULE_ID,
};
use crate::attachment_thumbnail::ImageHeader;

/// A copy lives only while the message or question that it belongs to is prepared. An older one was
/// left by a process that crashed; a younger one may belong to a process that is still shutting down.
const ABANDONED_AFTER: Duration = Duration::from_secs(60 * 60);

/// Enough of a file to recognize a picture by its signature.
const SIGNATURE_BYTES: u64 = 16;

#[derive(Debug)]
pub enum CopyFailure {
    /// The source couldn't be read.
    Source(io::Error),
    /// The source is over the limit. Its length isn't known when it grew past the limit while it
    /// was copied.
    TooLarge { known_length: Option<u64> },
    /// The copy couldn't be written.
    Store(ArtifactOpError),
}

impl From<io::Error> for CopyFailure {
    fn from(error: io::Error) -> Self {
        Self::Source(error)
    }
}

impl CopyFailure {
    pub fn into_op_error(self, max_bytes: u64) -> ArtifactOpError {
        match self {
            Self::Source(error) => ArtifactOpError::store(error),
            Self::TooLarge { known_length } => {
                let bytes = |count: u64| i64::try_from(count).unwrap_or(i64::MAX);
                too_large(
                    bytes(known_length.unwrap_or(max_bytes.saturating_add(1))),
                    bytes(max_bytes),
                )
            }
            Self::Store(error) => error,
        }
    }
}

/// Takes the bytes of one copy piece by piece and refuses to go over the limit. Dropping it
/// unfinished removes the file.
pub struct PrivateCopyWriter {
    // Declared before `temp`, so that the file is closed when `temp` removes it.
    file: File,
    temp: TempFile,
    max_bytes: u64,
    byte_count: u64,
    digest: blake3::Hasher,
    sha256: Sha256,
    image_header: ImageHeader,
    written: write_ledger::Counter,
}

impl PrivateCopyWriter {
    pub fn create(max_bytes: u64) -> Result<Self, CopyFailure> {
        let (temp, file) =
            TempFile::create(&artifact_store_location(), "copy").map_err(CopyFailure::Store)?;
        Ok(Self {
            file,
            temp,
            max_bytes,
            byte_count: 0,
            digest: blake3::Hasher::new(),
            sha256: Sha256::new(),
            image_header: ImageHeader::default(),
            written: write_ledger::register(write_ledger::Domain::Artifacts, ""),
        })
    }

    pub fn append(&mut self, bytes: &[u8]) -> Result<(), CopyFailure> {
        let count = bytes.len() as u64;
        if self.byte_count + count > self.max_bytes {
            return Err(CopyFailure::TooLarge { known_length: None });
        }
        self.file
            .write_all(bytes)
            .map_err(|error| CopyFailure::Store(ArtifactOpError::store(error)))?;
        self.written.credit(count, count);
        self.byte_count += count;
        self.digest.update(bytes);
        self.sha256.update(bytes);
        self.image_header.append(bytes);
        Ok(())
    }

    pub fn finish(self) -> PrivateCopy {
        PrivateCopy {
            file: self.file,
            temp: self.temp,
            byte_count: self.byte_count,
            digest: self.digest.finalize().to_hex().to_string(),
            sha256: format!("{:x}", self.sha256.finalize()),
            image_dimensions: self.image_header.dimensions(),
        }
    }
}

/// A complete private copy. Dropping it instead of publishing it removes the file.
#[derive(Debug)]
pub struct PrivateCopy {
    // Declared before `temp`, so that the file is closed when `temp` removes it.
    file: File,
    temp: TempFile,
    byte_count: u64,
    digest: String,
    sha256: String,
    image_dimensions: Option<ImageDimensions>,
}

impl PrivateCopy {
    /// Copy a file that was just opened. One that is already over the limit is refused unread.
    pub fn of_file(file: &File, max_bytes: u64) -> Result<Self, CopyFailure> {
        let length = file.metadata()?.len();
        if length > max_bytes {
            return Err(CopyFailure::TooLarge {
                known_length: Some(length),
            });
        }
        Self::of(file, max_bytes)
    }

    pub fn of(source: impl Read, max_bytes: u64) -> Result<Self, CopyFailure> {
        let mut copy = PrivateCopyWriter::create(max_bytes)?;
        // One byte over the limit is enough to tell that a growing source passed it.
        let mut source = source.take(max_bytes.saturating_add(1));
        let mut buffer = [0_u8; 64 * 1024];
        loop {
            // Inside a supervised tool call this reports progress, and it ends the copy once
            // nobody waits for the call any more.
            crate::call_keepalive::blocking::check()?;
            match source.read(&mut buffer) {
                Ok(0) => return Ok(copy.finish()),
                Ok(count) => copy.append(&buffer[..count])?,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    pub fn byte_count(&self) -> u64 {
        self.byte_count
    }

    /// The BLAKE3 digest that addresses these bytes in the artifact store.
    pub fn digest(&self) -> &str {
        &self.digest
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    /// The copy, read from its start.
    pub fn reader(&self) -> io::Result<&File> {
        let mut file = &self.file;
        file.seek(SeekFrom::Start(0))?;
        Ok(file)
    }

    /// Everything of a PNG, JPEG or WebP, whose end and size have to be checked, and only the first
    /// few bytes of any other file, however large it is.
    pub fn picture_bytes(&self) -> io::Result<Vec<u8>> {
        let mut file = self.reader()?;
        let mut bytes = Vec::new();
        Read::by_ref(&mut file)
            .take(SIGNATURE_BYTES)
            .read_to_end(&mut bytes)?;
        if matches!(
            image::guess_format(&bytes),
            Ok(image::ImageFormat::Png | image::ImageFormat::Jpeg | image::ImageFormat::WebP)
        ) {
            file.read_to_end(&mut bytes)?;
        }
        Ok(bytes)
    }

    /// Move the copy into the store and record its artifact, reusing a recent one that has the same
    /// owner, title, source and bytes. The flag says whether one was reused.
    pub fn publish(
        self,
        store: &AlfonsoCoreStore,
        caller: &ArtifactCaller,
        title: &str,
        mime: &str,
        source_path: Option<&Path>,
    ) -> Result<(ArtifactRecord, bool), ArtifactOpError> {
        require_nonempty(title, "title")?;
        require_nonempty(mime, "mime")?;
        let byte_count = i64::try_from(self.byte_count).map_err(ArtifactOpError::store)?;
        // Every other publication waits for the lock, so the slow steps come before it.
        let mime =
            refined_agent_file_mime(title, mime, self.reader().map_err(ArtifactOpError::store)?)?;
        self.file.sync_all().map_err(ArtifactOpError::store)?;

        let root = artifact_store_location();
        let _blob_guard = blob_lifecycle_lock(&root)?;
        let path = cas_path(&root, &self.digest);
        crate::private_state::create_private_dir(path.parent().expect("CAS path has parent"))
            .map_err(ArtifactOpError::store)?;
        self.temp.publish(&path)?;
        let now = now_ms();
        store
            .create_artifact_deduplicated_with_sha256(
                &CreateArtifact {
                    owner_agent_id: caller.agent_id.clone(),
                    project_id: caller.project_id.clone(),
                    title: title.to_owned(),
                    mime,
                    kind: ArtifactKind::File,
                    sealed: true,
                    digest: Some(self.digest),
                    byte_count: Some(byte_count),
                    url: None,
                    staged_from: None,
                    source_path: source_path.map(|path| path.to_string_lossy().into_owned()),
                    declared_size: Some(byte_count),
                    created_at: now,
                    sealed_at: Some(now),
                },
                &self.sha256,
                self.image_dimensions,
            )
            .map_err(ArtifactOpError::store)
    }
}

/// Remove the temporary files that a crash left behind. Unfinished uploads are kept in `.staging`
/// and stay: whoever started one can still continue it.
pub fn remove_abandoned_copies() {
    remove_abandoned_copies_at(&artifact_store_location());
}

fn remove_abandoned_copies_at(root: &Path) {
    let entries = match std::fs::read_dir(root.join(".tmp")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return,
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: temporary artifact files can't be listed: {error}"
            );
            return;
        }
    };
    for entry in entries.flatten() {
        let abandoned = entry
            .metadata()
            .and_then(|metadata| metadata.modified())
            .ok()
            .and_then(|changed| changed.elapsed().ok())
            .is_some_and(|age| age >= ABANDONED_AFTER);
        if !abandoned {
            continue;
        }
        if let Err(error) = unlink_if_present(&entry.path()) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: an abandoned temporary artifact file stays: {} {error}",
                entry.path().display()
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn copies() -> usize {
        std::fs::read_dir(artifact_store_location().join(".tmp"))
            .unwrap()
            .count()
    }

    #[test]
    fn a_source_over_the_limit_is_read_one_byte_too_far_and_leaves_no_copy() {
        struct Endless(u64);
        impl Read for Endless {
            fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
                self.0 += buffer.len() as u64;
                Ok(buffer.len())
            }
        }
        const LIMIT: u64 = 200_000;

        let whole = PrivateCopy::of(io::repeat(7).take(LIMIT), LIMIT).unwrap();
        assert_eq!(whole.byte_count(), LIMIT);
        assert_eq!(copies(), 1);
        drop(whole);
        assert_eq!(copies(), 0);

        let mut source = Endless(0);
        let refused = PrivateCopy::of(&mut source, LIMIT).unwrap_err();
        assert!(
            matches!(refused, CopyFailure::TooLarge { known_length: None }),
            "{refused:?}"
        );
        assert_eq!(source.0, LIMIT + 1);
        assert_eq!(copies(), 0);
    }

    #[test]
    fn only_a_picture_is_read_into_memory() {
        let mut film = b"\0\0\0\x18ftypmp42".to_vec();
        film.resize(100_000, 0);
        let mut picture = b"\x89PNG\r\n\x1a\n".to_vec();
        picture.resize(100_000, 0);

        let film = PrivateCopy::of(film.as_slice(), u64::MAX).unwrap();
        assert_eq!(film.picture_bytes().unwrap().len() as u64, SIGNATURE_BYTES);
        let copy = PrivateCopy::of(picture.as_slice(), u64::MAX).unwrap();
        assert_eq!(copy.picture_bytes().unwrap(), picture);
    }

    #[test]
    fn the_start_removes_old_copies_and_keeps_young_ones_and_uploads() {
        let root = prefrontal_core_store::ScratchDir::new("abandoned-copies");
        let file = |folder: &str, name: &str, age: Duration| {
            std::fs::create_dir_all(root.join(folder)).unwrap();
            let path = root.join(folder).join(name);
            let file = File::create(&path).unwrap();
            file.set_modified(std::time::SystemTime::now() - age)
                .unwrap();
            path
        };
        let old = file(".tmp", "copy-1-1-1", ABANDONED_AFTER * 2);
        let young = file(".tmp", "copy-2-2-2", ABANDONED_AFTER / 2);
        let upload = file(".staging", "art_0123456789abcdef", ABANDONED_AFTER * 2);

        remove_abandoned_copies_at(&root);

        assert!(!old.exists());
        assert!(young.exists());
        assert!(upload.exists());
    }
}
