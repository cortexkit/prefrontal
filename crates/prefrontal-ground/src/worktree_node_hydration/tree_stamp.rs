use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

pub(super) const SIDECAR: &str = "alfonso-node-tree-v1.bin";
const MAX_BYTES: u64 = 128 * 1024 * 1024;
const MAX_PATH: usize = 64 * 1024;
pub(super) type Digest = [u8; 32];

// Sidecar records are sorted by path components, with a directory before its
// descendants. Each record is path length, lossless path, and metadata digest.
// The receipt authenticates the same stream independently of the sidecar.
#[derive(Default)]
pub(super) struct Stamp {
    hash: blake3::Hasher,
    output: Option<BufWriter<tempfile::NamedTempFile>>,
    written: u64,
}

pub(super) struct Recorded {
    pub(super) digest: Digest,
    file: Option<tempfile::NamedTempFile>,
}

impl Stamp {
    pub(super) fn writing(directory: &Path) -> io::Result<Self> {
        Ok(Self {
            output: Some(BufWriter::with_capacity(
                64 * 1024,
                tempfile::NamedTempFile::new_in(directory)?,
            )),
            ..Self::default()
        })
    }

    pub(super) fn entry(&mut self, path: &Path, digest: Digest) -> io::Result<()> {
        let path = path_bytes(path);
        let len = (path.len() as u32).to_le_bytes();
        for part in [&len[..], &path, &digest] {
            self.hash.update(part);
        }
        self.written += 4 + path.len() as u64 + 32;
        if self.written > MAX_BYTES || path.len() > MAX_PATH {
            self.output = None;
        }
        if let Some(output) = &mut self.output {
            output.write_all(&len)?;
            output.write_all(&path)?;
            output.write_all(&digest)?;
        }
        Ok(())
    }

    pub(super) fn digest(&self) -> Digest {
        *self.hash.finalize().as_bytes()
    }

    pub(super) fn finish(self) -> io::Result<Recorded> {
        let digest = self.digest();
        let file = self.output.map(BufWriter::into_inner).transpose()?;
        Ok(Recorded { digest, file })
    }
}

impl Recorded {
    pub(super) fn publish(self, directory: &Path) -> io::Result<Digest> {
        if let Some(file) = self.file {
            file.persist(directory.join(SIDECAR))?;
        } else {
            remove(directory)?;
        }
        Ok(self.digest)
    }
}

pub(super) fn remove(directory: &Path) -> io::Result<()> {
    match fs::remove_file(directory.join(SIDECAR)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

pub(super) fn open(directory: &Path) -> Option<File> {
    let path = directory.join(SIDECAR);
    let metadata = fs::symlink_metadata(&path).ok()?;
    (metadata.is_file() && metadata.len() <= MAX_BYTES)
        .then(|| File::open(path).ok())
        .flatten()
}

pub(super) fn copy(mut file: File, directory: &Path) -> io::Result<()> {
    let mut temp = tempfile::NamedTempFile::new_in(directory)?;
    if io::copy(&mut (&mut file).take(MAX_BYTES + 1), &mut temp)? <= MAX_BYTES {
        temp.persist(directory.join(SIDECAR))?;
    }
    Ok(())
}

/// Only a file's size and time count. What a folder holds is in the records after it, and a
/// link's target is in its own; their times would add nothing and aren't stable: Windows
/// updates the time of a folder in its parent's listing some time after the change, and
/// `clonefile` gives every cloned folder a new one.
pub(super) fn metadata_digest(
    kind: u8,
    size: u64,
    mtime_ns: i128,
    target: Option<&Path>,
) -> Digest {
    let mut hash = blake3::Hasher::new();
    let (size, mtime_ns) = match kind {
        b'd' | b'l' | b'j' => (0, 0),
        _ => (size, mtime_ns),
    };
    hash.update(&[kind]);
    hash.update(&size.to_le_bytes());
    hash.update(&mtime_ns.to_le_bytes());
    if let Some(target) = target {
        hash.update(&path_bytes(target));
    }
    *hash.finalize().as_bytes()
}

#[cfg(unix)]
fn path_bytes(path: &Path) -> std::borrow::Cow<'_, [u8]> {
    use std::os::unix::ffi::OsStrExt;
    path.as_os_str().as_bytes().into()
}

#[cfg(windows)]
fn path_bytes(path: &Path) -> std::borrow::Cow<'_, [u8]> {
    use std::os::windows::ffi::OsStrExt;
    std::borrow::Cow::Owned(
        path.as_os_str()
            .encode_wide()
            .flat_map(u16::to_le_bytes)
            .collect(),
    )
}

#[cfg(unix)]
fn path_from_bytes(bytes: Vec<u8>) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStringExt;
    Some(std::ffi::OsString::from_vec(bytes).into())
}

#[cfg(windows)]
fn path_from_bytes(bytes: Vec<u8>) -> Option<PathBuf> {
    use std::os::windows::ffi::OsStringExt;
    let (units, remainder) = bytes.as_chunks::<2>();
    remainder.is_empty().then(|| {
        std::ffi::OsString::from_wide(
            &units
                .iter()
                .copied()
                .map(u16::from_le_bytes)
                .collect::<Vec<_>>(),
        )
        .into()
    })
}

pub(super) struct Difference {
    reader: BufReader<io::Take<File>>,
    hash: blake3::Hasher,
    first: Option<PathBuf>,
}

impl Difference {
    pub(super) fn open(directory: &Path) -> Option<Self> {
        Some(Self {
            reader: BufReader::new(open(directory)?.take(MAX_BYTES + 1)),
            hash: blake3::Hasher::new(),
            first: None,
        })
    }

    fn next_record(&mut self) -> io::Result<Option<(PathBuf, Digest)>> {
        let mut length = [0; 4];
        if self.reader.read(&mut length[..1])? == 0 {
            return Ok(None);
        }
        self.reader.read_exact(&mut length[1..])?;
        let len = u32::from_le_bytes(length) as usize;
        if len == 0 || len > MAX_PATH {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut path = vec![0; len];
        self.reader.read_exact(&mut path)?;
        let mut digest = [0; 32];
        self.reader.read_exact(&mut digest)?;
        self.hash.update(&length);
        self.hash.update(&path);
        self.hash.update(&digest);
        let path = path_from_bytes(path).ok_or(io::ErrorKind::InvalidData)?;
        Ok(Some((path, digest)))
    }

    // Stop comparing at the first difference; finish reading the original
    // stream to check that it really describes the receipt before logging it.
    pub(super) fn entry(&mut self, path: &Path, digest: Digest) -> io::Result<()> {
        if self.first.is_none() {
            self.first = match self.next_record()? {
                Some((old, stamp)) if old == path && stamp == digest => None,
                Some((old, _)) if old.as_path() < path => Some(old),
                _ => Some(path.to_owned()),
            };
        }
        Ok(())
    }

    pub(super) fn finish(mut self, expected: Digest) -> Option<PathBuf> {
        while let Some((path, _)) = self.next_record().ok()? {
            self.first.get_or_insert(path);
        }
        (self.reader.get_ref().limit() != 0 && self.hash.finalize().as_bytes() == &expected)
            .then_some(self.first)
            .flatten()
    }
}
