use std::io::{BufReader, Read};

use prefrontal_core_module::{artifacts_v2, attachment_full, tool_result_pages as pages};
use prefrontal_core_store::{ArtifactKind, ArtifactRecord};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{run_attachment_io, AttachmentBody, ProgramReply, SharedStore};

const IMAGE_BYTES: usize = 2 * 1024 * 1024;

/// The caller has already passed the question's read-authority check. Membership
/// in the question, not ownership of the artifact, grants access to the file.
pub(super) async fn read(
    store: &SharedStore,
    ask_id: &str,
    artifact_id: &str,
    args: &Value,
) -> Result<ProgramReply, ErrorBody> {
    let store = store.clone();
    let ask_id = ask_id.to_owned();
    let artifact_id = artifact_id.to_owned();
    let args = args.clone();
    run_attachment_io(move || {
        if !store.ask_has_artifact(&ask_id, &artifact_id).map_err(store_error)? {
            return Err(invalid(format!(
                "{artifact_id} isn't attached to this question. ask(action=\"read\") lists its attachments."
            )));
        }
        let record = store.artifact(&artifact_id).map_err(store_error)?
            .ok_or_else(|| ErrorBody::new("store_error", "this file's record is missing. Read the question again to see its attachments."))?;
        render(&record, &args)
    }).await?
}

fn render(record: &ArtifactRecord, args: &Value) -> Result<ProgramReply, ErrorBody> {
    let size = usize::try_from(record.byte_count.unwrap_or_default()).map_err(store_error)?;
    let header = format!("{} · {} · {size} bytes", record.title, record.mime);
    let description = format!("{} is a {} file of {size} bytes", record.title, record.mime);
    let media = artifacts_v2::media_type(&record.mime);
    let unsupported = || {
        invalid(format!(
            "{description}; only text and images can be read here."
        ))
    };
    let bad_picture = || invalid(format!("{description}; it couldn't be read as a picture."));
    if record.kind != ArtifactKind::File {
        return Err(unsupported());
    }
    let (text, attachment) = match media.as_str() {
        "image/png" | "image/jpeg" | "image/webp" => {
            let file = artifacts_v2::open_authorized_file(record).map_err(|_| bad_picture())?;
            let (encoded, (width, height)) =
                attachment_full::encode_with_byte_budget(BufReader::new(file), size, IMAGE_BYTES)
                    .map_err(|_| bad_picture())?;
            let text = if encoded.bounded {
                format!(
                    "{header}. Shown smaller: {}×{} instead of {width}×{height}.",
                    encoded.width, encoded.height
                )
            } else {
                header
            };
            (
                text,
                AttachmentBody::Image {
                    mime: encoded.mime,
                    bytes: encoded.bytes,
                    width: encoded.width,
                    height: encoded.height,
                },
            )
        }
        "image/gif" => {
            if size > IMAGE_BYTES {
                return Err(invalid(format!(
                    "{description}; that's too large to read here."
                )));
            }
            let mut bytes = vec![0; size];
            let mut file = artifacts_v2::open_authorized_file(record).map_err(|_| bad_picture())?;
            file.read_exact(&mut bytes).map_err(|_| bad_picture())?;
            if image::guess_format(&bytes)
                .map(|format| format.to_mime_type())
                .ok()
                != Some(media.as_str())
            {
                return Err(bad_picture());
            }
            // A GIF's width and height follow its six-byte signature.
            let side = |at: usize| {
                let bytes = bytes.get(at..at + 2)?.try_into().ok()?;
                Some(u32::from(u16::from_le_bytes(bytes))).filter(|side| *side > 0)
            };
            let (width, height) = side(6).zip(side(8)).ok_or_else(bad_picture)?;
            (
                header,
                AttachmentBody::Image {
                    mime: media,
                    bytes,
                    width,
                    height,
                },
            )
        }
        _ if artifacts_v2::is_text_media_type(&media) => (
            text_page(record, size, format!("{header}\n"), args)?,
            AttachmentBody::Text,
        ),
        _ => return Err(unsupported()),
    };
    Ok(ProgramReply {
        text,
        structured: None,
        attachment: Some(attachment),
    })
}

fn text_page(
    record: &ArtifactRecord,
    size: usize,
    header: String,
    args: &Value,
) -> Result<String, ErrorBody> {
    let offset = pages::offset(args).map_err(invalid)?;
    let file_offset = offset.saturating_sub(header.len());
    if file_offset > size || (offset < header.len() && !header.is_char_boundary(offset)) {
        return Err(bad_offset());
    }
    // Keep only one page of bytes in memory, with room for a partial UTF-8 scalar
    // at its far edge and the byte before the cursor for line-fragment detection.
    let skip = usize::from(file_offset > 0);
    let start = file_offset - skip;
    let bytes = artifacts_v2::read_authorized_range(
        record,
        start as i64,
        (pages::MAX_MODEL_VISIBLE_BYTES + 4 + skip) as i64,
    )
    .map_err(|error| ErrorBody::new(error.code, error.message))?;
    let more = start + bytes.len() < size;
    let (mut window, local_offset) = if offset < header.len() {
        (header, offset)
    } else {
        let preceding = match (skip, bytes.first()) {
            (0, _) | (_, Some(b'\n')) => "\n".to_owned(),
            _ => " ".to_owned(),
        };
        (preceding, 1)
    };
    let body = &bytes[skip..];
    if body
        .first()
        .is_some_and(|byte| byte & 0b1100_0000 == 0b1000_0000)
        && file_offset > 0
    {
        return Err(bad_offset());
    }
    let body = match std::str::from_utf8(body) {
        Ok(body) => body,
        // A window can end inside a scalar; the next one will read the full scalar.
        Err(error) if more && error.error_len().is_none() => {
            std::str::from_utf8(&body[..error.valid_up_to()]).unwrap()
        }
        Err(_) => {
            return Err(invalid(
                "this file isn't valid UTF-8 text, so it can't be shown here.",
            ))
        }
    };
    window.push_str(body);
    if offset == 0 && pages::fits(&window, pages::MAX_MODEL_VISIBLE_BYTES) {
        return Ok(window);
    }
    let page = pages::page(
        &window,
        local_offset,
        &[],
        pages::MAX_MODEL_VISIBLE_BYTES,
        |end| {
            let mut next = args.clone();
            next["offset"] = json!(offset + end - local_offset);
            next
        },
    )
    .map_err(invalid)?;
    Ok(pages::page_text(&page))
}

fn bad_offset() -> ErrorBody {
    invalid("this offset doesn't start a page; call again with the previous page's next as the arguments")
}

fn invalid(message: impl Into<String>) -> ErrorBody {
    ErrorBody::new("invalid_request", message)
}

fn store_error(error: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new("store_error", error.to_string())
}
