use std::io::{Cursor, Read};
use std::path::{Path, PathBuf};

use cortexkit_role_tool_display::message::{MessageMedia, MessageRange};
use prefrontal_core_store::artifact::{ArtifactKind, ArtifactRecord};
use prefrontal_core_store::AlfonsoCoreStore;

use super::diff::{self, DiffRevision};
use super::error::SayError;
use super::input::Media;
use crate::artifacts_v2::{self, ArtifactCaller, CopyFailure, PrivateCopy};
use crate::projects_consumer::SharedProjectsConsumer;

pub enum PreparedMedia {
    Existing(MessageMedia),
    Local {
        path: PathBuf,
        copy: PrivateCopy,
        name: String,
        format: Format,
    },
    Diff(diff::Diff),
}

/// Check every item and put the bytes of new files into private copies. Nothing is published before
/// all items are good, so a refusal of the last one leaves nothing of the others.
pub async fn prepare_all(
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    projects: &SharedProjectsConsumer,
    folder: Option<&Path>,
    media: Vec<Media>,
) -> Result<Vec<PreparedMedia>, SayError> {
    let max =
        u64::try_from(artifacts_v2::load_max_bytes(store).map_err(|_| SayError::MediaStoreFailed)?)
            .map_err(|_| SayError::MediaStoreFailed)?;
    let mut prepared = Vec::with_capacity(media.len());
    let sender = crate::call_keepalive::work_sender();
    let mut pulse = crate::call_keepalive::Checkpoints::new(sender.as_deref());
    for item in media {
        pulse
            .checked()
            .await
            .map_err(|_| SayError::MediaStoreFailed)?;
        prepared.push(match item {
            Media::Link {
                url,
                title,
                description,
            } => {
                let valid = reqwest::Url::parse(&url).is_ok_and(|parsed| {
                    matches!(parsed.scheme(), "http" | "https") && parsed.host_str().is_some()
                });
                if !valid {
                    return Err(SayError::BadUrl { url });
                }
                PreparedMedia::Existing(MessageMedia::Link {
                    url,
                    title,
                    description,
                })
            }
            Media::Artifact { artifact_id } => {
                let record = existing(store, caller, &artifact_id)?;
                if record.kind == ArtifactKind::Link {
                    PreparedMedia::Existing(existing_link(record)?)
                } else {
                    crate::call_keepalive::blocking::run_until_cancel(sender.clone(), move || {
                        existing_file(record)
                    })
                    .await
                    .map_err(|_| SayError::ArtifactReadFailed { id: artifact_id })?
                    .map(PreparedMedia::Existing)?
                }
            }
            Media::Path { path, name } => {
                let folder = folder.map(Path::to_owned);
                let failed_path = path.clone();
                crate::call_keepalive::blocking::run_until_cancel(sender.clone(), move || {
                    crate::call_keepalive::blocking::check()
                        .map_err(|_| SayError::PathReadFailed { path: path.clone() })?;
                    let resolved = resolve_path(folder.as_deref(), &path)?;
                    let copy = copy_file(&resolved, &path, max)?;
                    let filename = Path::new(&path)
                        .file_name()
                        .or_else(|| resolved.file_name())
                        .ok_or_else(|| SayError::PathNotRegularFile { path: path.clone() })?
                        .to_string_lossy();
                    let name = name
                        .filter(|name| !name.trim().is_empty())
                        .unwrap_or_else(|| filename.into_owned());
                    let looked_at = copy
                        .picture_bytes()
                        .map_err(|_| SayError::MediaStoreFailed)?;
                    let format = Format::detect(&resolved, &looked_at, &path)?;
                    Ok::<_, SayError>(PreparedMedia::Local {
                        path: resolved,
                        copy,
                        name,
                        format,
                    })
                })
                .await
                .map_err(|_| SayError::PathReadFailed { path: failed_path })??
            }
            Media::Diff {
                repo,
                commit,
                range,
                pr,
            } => {
                if let Some(pr) = pr {
                    return Err(SayError::PrDiffUnsupported { repo, pr });
                }
                if commit.is_some() == range.is_some() {
                    return Err(SayError::InvalidArguments);
                }
                let unregistered = || SayError::UnregisteredRepo { repo: repo.clone() };
                let root = prefrontal_ground::launch_admission::registered_checkout_for_read(
                    projects,
                    folder.ok_or_else(unregistered)?,
                    &repo,
                )
                .await
                .ok_or_else(unregistered)?;
                let result =
                    crate::call_keepalive::blocking::run_until_cancel(sender.clone(), move || {
                        diff::prepare(&root, &repo, commit.as_deref(), range.as_deref(), max)
                    })
                    .await
                    .map_err(|_| SayError::DiffFailed)??;
                PreparedMedia::Diff(result)
            }
        });
    }
    Ok(prepared)
}

fn resolve_path(folder: Option<&Path>, input: &str) -> Result<PathBuf, SayError> {
    let outside = || SayError::PathOutsideReadableFolders { path: input.into() };
    let checkout = folder.ok_or_else(outside)?;
    let folder = checkout.canonicalize().map_err(|_| outside())?;
    let path = Path::new(input);
    let resolved = if path.is_absolute() {
        path.to_owned()
    } else if let Some(rest) = input.strip_prefix("~/") {
        crate::user_home().ok_or_else(outside)?.join(rest)
    } else if input.is_empty() || input.starts_with('~') {
        return Err(SayError::InvalidArguments);
    } else {
        folder.join(path)
    };
    let resolved = match resolved.strip_prefix(checkout) {
        Ok(relative) => folder.join(relative),
        Err(_) => resolved,
    };
    if !resolved.starts_with(&folder)
        || resolved
            .components()
            .any(|component| component == std::path::Component::ParentDir)
    {
        return Err(outside());
    }
    let resolved = resolved
        .canonicalize()
        .map_err(|error| path_error(input, error))?;
    if !resolved.starts_with(&folder) {
        return Err(outside());
    }
    Ok(resolved)
}

fn path_error(input: &str, error: std::io::Error) -> SayError {
    use std::io::ErrorKind;
    let path = input.into();
    match error.kind() {
        ErrorKind::NotFound | ErrorKind::NotADirectory => SayError::PathNotFound { path },
        _ => SayError::PathReadFailed { path },
    }
}

fn copy_file(path: &Path, input: &str, max: u64) -> Result<PrivateCopy, SayError> {
    let metadata = path.metadata().map_err(|error| path_error(input, error))?;
    if !metadata.is_file() {
        return Err(SayError::PathNotRegularFile { path: input.into() });
    }
    let file = std::fs::File::open(path).map_err(|error| path_error(input, error))?;
    PrivateCopy::of_file(&file, max).map_err(|failure| match failure {
        CopyFailure::Source(error) => path_error(input, error),
        CopyFailure::TooLarge { .. } => SayError::FileTooLarge {
            path: input.into(),
            limit: max,
        },
        CopyFailure::Store(_) => SayError::MediaStoreFailed,
    })
}

fn existing(
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    id: &str,
) -> Result<ArtifactRecord, SayError> {
    let record = artifacts_v2::authorized_reader_artifact(store, id, Some(caller), false, false)
        .map_err(|error| match error.code {
            "artifact_id_invalid"
            | "artifact_unknown"
            | "artifact_foreign_project"
            | "artifact_unauthorized" => SayError::UnknownArtifact { id: id.into() },
            _ => SayError::ArtifactReadFailed { id: id.into() },
        })?;
    if !record.sealed {
        return Err(SayError::UnsealedArtifact { id: id.into() });
    }
    Ok(record)
}

fn existing_link(record: ArtifactRecord) -> Result<MessageMedia, SayError> {
    Ok(MessageMedia::Link {
        url: record.url.ok_or(SayError::ArtifactReadFailed {
            id: record.artifact_id,
        })?,
        title: Some(record.title),
        description: None,
    })
}

/// Read a stored file to its end once, so that a missing or damaged one is refused before the
/// message goes out and not when somebody opens it. Only a picture has to be in memory for its size.
fn existing_file(record: ArtifactRecord) -> Result<MessageMedia, SayError> {
    let read_failed = || SayError::ArtifactReadFailed {
        id: record.artifact_id.clone(),
    };
    let mut file = artifacts_v2::open_authorized_file(&record).map_err(|_| read_failed())?;
    let is_image = record.mime.starts_with("image/");
    let mut image = Vec::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        crate::call_keepalive::blocking::check().map_err(|_| read_failed())?;
        let count = file.read(&mut buffer).map_err(|_| read_failed())?;
        if count == 0 {
            break;
        }
        if is_image {
            image.extend_from_slice(&buffer[..count]);
        }
    }
    let format = if is_image {
        Format::detect(Path::new(&record.title), &image, &record.artifact_id)?
    } else {
        Format::File(record.mime.clone())
    };
    let artifact = artifact(&record).ok_or_else(read_failed)?;
    Ok(format.resolve(artifact, record.title))
}

struct Artifact {
    artifact_id: String,
    mime: String,
    byte_count: u64,
}

fn artifact(record: &ArtifactRecord) -> Option<Artifact> {
    Some(Artifact {
        artifact_id: record.artifact_id.clone(),
        mime: record.mime.clone(),
        byte_count: record
            .byte_count
            .and_then(|count| u64::try_from(count).ok())?,
    })
}

pub fn persist_all(
    store: &AlfonsoCoreStore,
    caller: &ArtifactCaller,
    media: Vec<PreparedMedia>,
) -> Result<Vec<MessageMedia>, SayError> {
    let save = |title: &str, mime: &str, copy: PrivateCopy, path: Option<&Path>| {
        let (record, _) = copy
            .publish(store, caller, title, mime, path)
            .map_err(|_| SayError::MediaStoreFailed)?;
        artifact(&record).ok_or(SayError::MediaStoreFailed)
    };
    media
        .into_iter()
        .map(|item| {
            Ok(match item {
                PreparedMedia::Existing(item) => item,
                PreparedMedia::Local {
                    path,
                    copy,
                    name,
                    format,
                } => {
                    let artifact = save(&name, format.mime(), copy, Some(path.as_path()))?;
                    format.resolve(artifact, name)
                }
                PreparedMedia::Diff(diff) => {
                    let (commit, range) = match diff.revision {
                        DiffRevision::Commit(commit) => (Some(commit), None),
                        DiffRevision::Range { base, head } => {
                            (None, Some(MessageRange::new(base, head)))
                        }
                    };
                    MessageMedia::Diff {
                        artifact: save("diff.patch", "text/x-diff", diff.patch, None)?.artifact_id,
                        repo: diff.repo,
                        commit,
                        range,
                        pr: None,
                        files: diff.files,
                        added: diff.totals.added,
                        removed: diff.totals.removed,
                    }
                }
            })
        })
        .collect()
}

pub enum Format {
    File(String),
    Image {
        mime: &'static str,
        width: u32,
        height: u32,
    },
}

impl Format {
    fn detect(path: &Path, bytes: &[u8], source: &str) -> Result<Self, SayError> {
        let invalid = || SayError::InvalidImage {
            source: source.into(),
        };
        if let Ok(
            format
            @ (image::ImageFormat::Png | image::ImageFormat::Jpeg | image::ImageFormat::WebP),
        ) = image::guess_format(bytes)
        {
            let (width, height) = image::ImageReader::with_format(Cursor::new(bytes), format)
                .into_dimensions()
                .map_err(|_| invalid())?;
            return Ok(Self::Image {
                mime: format.to_mime_type(),
                width,
                height,
            });
        }
        if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
            let dimensions = bytes.get(6..10).ok_or_else(invalid)?;
            let width = u16::from_le_bytes([dimensions[0], dimensions[1]]) as u32;
            let height = u16::from_le_bytes([dimensions[2], dimensions[3]]) as u32;
            return if width > 0 && height > 0 {
                Ok(Self::Image {
                    mime: "image/gif",
                    width,
                    height,
                })
            } else {
                Err(invalid())
            };
        }
        let mime = artifacts_v2::text_mime_for_path(path).unwrap_or_else(|| {
            match path
                .extension()
                .and_then(|ext| ext.to_str())
                .unwrap_or_default()
                .to_ascii_lowercase()
                .as_str()
            {
                "pdf" => "application/pdf",
                "md" | "markdown" => "text/markdown",
                "json" => "application/json",
                "html" | "htm" => "text/html",
                "csv" => "text/csv",
                "mp4" | "m4v" => "video/mp4",
                "mov" => "video/quicktime",
                "webm" => "video/webm",
                _ => "application/octet-stream",
            }
        });
        Ok(Self::File(mime.to_owned()))
    }

    fn mime(&self) -> &str {
        match self {
            Self::File(mime) => mime,
            Self::Image { mime, .. } => mime,
        }
    }

    fn resolve(self, artifact: Artifact, name: String) -> MessageMedia {
        let Artifact {
            artifact_id: artifact,
            mime,
            byte_count,
        } = artifact;
        match self {
            Self::File(_) => MessageMedia::File {
                artifact,
                mime,
                byte_count,
                name,
            },
            Self::Image { width, height, .. } => MessageMedia::Image {
                artifact,
                mime,
                byte_count,
                width: width.into(),
                height: height.into(),
                title: None,
            },
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn path_failures_keep_the_original_argument_and_size_limit() {
        let root = prefrontal_core_store::ScratchDir::new("say-path-refusals");
        let outside = prefrontal_core_store::ScratchDir::new("say-outside-folder");
        std::fs::write(root.join("large.txt"), b"12345").unwrap();
        std::fs::write(outside.join("outside.txt"), b"private").unwrap();
        std::fs::create_dir(root.join("directory")).unwrap();
        std::os::unix::fs::symlink(outside.join("outside.txt"), root.join("escape")).unwrap();

        assert_eq!(
            resolve_path(Some(&root), "missing"),
            Err(SayError::PathNotFound {
                path: "missing".into()
            })
        );
        assert_eq!(
            resolve_path(Some(&root), "escape"),
            Err(SayError::PathOutsideReadableFolders {
                path: "escape".into()
            })
        );
        let directory = resolve_path(Some(&root), "directory").unwrap();
        assert_eq!(
            copy_file(&directory, "directory", 4).unwrap_err(),
            SayError::PathNotRegularFile {
                path: "directory".into()
            }
        );
        let file = resolve_path(Some(&root), "large.txt").unwrap();
        let error = copy_file(&file, "large.txt", 4).unwrap_err();
        assert_eq!(
            error,
            SayError::FileTooLarge {
                path: "large.txt".into(),
                limit: 4
            }
        );
        let result = super::super::refused(error);
        assert_eq!(result["errorCode"], "say_file_too_large");
        assert_eq!(
            result["structuredContent"],
            serde_json::json!({"path":"large.txt","limit":4})
        );
    }

    /// The stored file is a named pipe here: it gives its bytes to one reader, and a second one
    /// would wait for ever.
    #[test]
    fn a_stored_picture_is_opened_and_read_once() {
        use std::os::unix::ffi::OsStrExt;

        let scratch = prefrontal_core_store::ScratchDir::new("say-stored-once");
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "say-stored-once",
                scratch.join("store.db").to_string_lossy(),
            ))
            .unwrap();
        let caller = ArtifactCaller {
            agent_id: "media-head".into(),
            project_id: None,
        };
        let mut picture = Vec::new();
        image::DynamicImage::new_rgb8(3, 4)
            .write_to(&mut Cursor::new(&mut picture), image::ImageFormat::Png)
            .unwrap();
        let (record, _) = PrivateCopy::of(picture.as_slice(), u64::MAX)
            .unwrap()
            .publish(&store, &caller, "picture.png", "image/png", None)
            .unwrap();
        let stored = artifacts_v2::cas_path(
            &artifacts_v2::artifact_store_location(),
            record.digest.as_deref().unwrap(),
        );
        std::fs::remove_file(&stored).unwrap();
        let pipe = std::ffi::CString::new(stored.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(pipe.as_ptr(), 0o600) }, 0);

        let (done, read) = std::sync::mpsc::channel();
        std::thread::spawn(move || done.send(existing_file(record)));
        std::thread::spawn(move || std::fs::write(stored, picture).unwrap());
        let media = read
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the file was opened a second time")
            .unwrap();
        assert!(matches!(
            media,
            MessageMedia::Image {
                width: 3,
                height: 4,
                ..
            }
        ));
    }

    #[test]
    fn webp_media_goes_out_as_webp_image_with_dimensions() {
        let image = image::DynamicImage::ImageRgb8(image::ImageBuffer::from_fn(37, 19, |x, y| {
            image::Rgb([(x % 251) as u8, (y % 239) as u8, ((x + y) % 233) as u8])
        }));
        let mut webp = Vec::new();
        image
            .write_to(
                &mut std::io::Cursor::new(&mut webp),
                image::ImageFormat::WebP,
            )
            .unwrap();

        for path in ["shot.webp", "misleading.png"] {
            let format = Format::detect(Path::new(path), &webp, path).unwrap();
            assert_eq!(format.mime(), "image/webp");
            let artifact = Artifact {
                artifact_id: "art_0123456789abcdef".to_owned(),
                mime: format.mime().to_owned(),
                byte_count: webp.len() as u64,
            };
            match format.resolve(artifact, path.to_owned()) {
                MessageMedia::Image {
                    mime,
                    byte_count,
                    width,
                    height,
                    ..
                } => {
                    assert_eq!(mime, "image/webp");
                    assert_eq!(byte_count, webp.len() as u64);
                    assert_eq!((width, height), (37, 19));
                }
                _ => panic!("WebP media should resolve as an image"),
            }
        }

        let broken = Format::detect(
            Path::new("broken.webp"),
            b"RIFF\x04\x00\x00\x00WEBP",
            "broken.webp",
        );
        assert!(matches!(
            broken,
            Err(SayError::InvalidImage { source }) if source == "broken.webp"
        ));
    }
}
