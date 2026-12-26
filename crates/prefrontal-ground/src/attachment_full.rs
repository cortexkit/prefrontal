use std::io::{BufRead, Cursor, Seek};
use std::path::{Path, PathBuf};

use image::{
    codecs::jpeg::JpegEncoder, imageops::FilterType, metadata::Orientation, DynamicImage,
    ImageDecoder, ImageFormat, ImageReader, ImageResult, Limits,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;

pub const MAX_LONG_EDGE: u32 = 2048;
// Fed accepts a 16 MiB logical call-frame body and splits it across Noise records. Keeping raw
// bytes below 11 MiB leaves base64 and the JSON envelope safely inside that logical-frame policy.
pub const MAX_OUTPUT_BYTES: usize = 11 * 1024 * 1024;
/// JPEG quality for re-encoded originals that do not keep PNG and must fit the byte cap.
const BOUNDED_JPEG_QUALITY: u8 = 88;
/// Safety margin applied on top of the byte-ratio estimate when an encode is still over the cap.
/// Encoded size only roughly follows pixel count, so each retry aims 10% below the estimate; an
/// encode only slightly over the cap therefore shrinks each edge to 9/10, as a fixed step would.
const BOUNDED_SHRINK_HEADROOM: f64 = 0.9;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedAttachmentFull {
    pub bytes: Vec<u8>,
    pub mime: String,
    pub width: u32,
    pub height: u32,
    pub bounded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachmentReference {
    AttachmentId(String),
    MessagePart {
        message_id: String,
        part_index: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredOriginal {
    pub bytes: Vec<u8>,
    pub mime: String,
    pub source_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OriginalAbsence {
    pub code: &'static str,
    pub detail: String,
}

pub fn parse_reference(params: &Value) -> Result<AttachmentReference, String> {
    let reference = params
        .get("ref")
        .and_then(Value::as_object)
        .ok_or_else(|| "ref must be an object".to_string())?;
    let attachment_id = reference
        .get("attachmentId")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty());
    let message_id = reference
        .get("messageId")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty());

    if attachment_id.is_some() == message_id.is_some() {
        return Err("ref must contain exactly one of attachmentId or messageId".to_string());
    }
    if let Some(attachment_id) = attachment_id {
        if reference.len() != 1 {
            return Err("attachmentId ref accepts no ordinal or part fields".to_string());
        }
        if !crate::attachments::Attachments::is_attachment_id(attachment_id) {
            return Err("attachmentId must use the stable att_<hex> grammar".to_string());
        }
        return Ok(AttachmentReference::AttachmentId(attachment_id.to_string()));
    }

    if reference.len() != 2 {
        return Err("messageId ref accepts only messageId and partIndex; ordinals are not stable references".to_string());
    }
    let part_index = reference
        .get("partIndex")
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(|| "messageId ref requires a non-negative integer partIndex".to_string())?;
    Ok(AttachmentReference::MessagePart {
        message_id: message_id.expect("validated message id arm").to_string(),
        part_index,
    })
}

/// Format for a re-encoded image: a PNG stays lossless PNG, and any picture with an alpha
/// channel becomes PNG so transparency survives and the JPEG encoder never sees alpha.
pub(crate) fn keeps_png(format: ImageFormat, image: &DynamicImage) -> bool {
    format == ImageFormat::Png || image.color().has_alpha()
}

/// Bound an original for deliberate full-resolution viewing. Small images pass through byte-for-byte
/// unless their base64 form would exceed the Fed logical-frame policy. The reported MIME and the
/// output codec follow the format detected from the bytes, never the caller's label or file name:
/// a provider rejects an image whose declared media type disagrees with its bytes. A fitting WebP
/// passes through as `image/webp`. An original that must shrink becomes PNG when it is a PNG or has
/// alpha (lossless for PNG, and JPEG never receives an alpha channel); other supported raster
/// sources such as JPEG and non-alpha WebP are resized and JPEG-encoded.
pub fn encode_full(
    bytes: &[u8],
    source_mime: Option<&str>,
    source_name: Option<&str>,
) -> Result<EncodedAttachmentFull, String> {
    encode(
        Cursor::new(bytes),
        bytes.len(),
        source_mime,
        source_name,
        MAX_OUTPUT_BYTES,
        false,
    )
    .map(|(encoded, _)| encoded)
}

/// Keep a fitting original at its original dimensions, or encode a smaller copy.
/// Return the source dimensions too so the caller can disclose any resizing.
pub fn encode_with_byte_budget(
    input: impl BufRead + Seek,
    size: usize,
    max_bytes: usize,
) -> Result<(EncodedAttachmentFull, (u32, u32)), String> {
    encode(input, size, None, None, max_bytes, true)
}

/// Decode a picture and turn it the way it is meant to be seen. A phone stores the pixels as its
/// sensor lay and the rotation beside them; the smaller copy carries no such note, so it has to be
/// turned before it is measured and encoded again.
fn decode_upright(reader: ImageReader<impl BufRead + Seek>) -> ImageResult<DynamicImage> {
    let mut decoder = reader.into_decoder()?;
    // `ImageReader::decode` makes this check itself; a decoder taken from the reader does not.
    Limits::default().reserve(decoder.total_bytes())?;
    // An unreadable note is no reason to refuse a picture whose pixels are fine.
    let orientation = decoder.orientation().unwrap_or(Orientation::NoTransforms);
    let mut decoded = DynamicImage::from_decoder(decoder)?;
    decoded.apply_orientation(orientation);
    Ok(decoded)
}

fn encode(
    mut input: impl BufRead + Seek,
    size: usize,
    source_mime: Option<&str>,
    source_name: Option<&str>,
    max_bytes: usize,
    keep_large_dimensions: bool,
) -> Result<(EncodedAttachmentFull, (u32, u32)), String> {
    let hint = format_hint(source_mime, source_name);
    let reader = ImageReader::new(&mut input)
        .with_guessed_format()
        .map_err(|error| format!("unsupported image format {hint}: {error}"))?;
    let detected_format = reader.format();
    let decoded = decode_upright(reader)
        .map_err(|error| format!("unsupported image format {hint}: {error}"))?;
    // `decode_upright` refuses bytes whose format was not recognised, so a successful decode always
    // carries a detected format; the error arm only keeps that guarantee out of a panic.
    let detected_format =
        detected_format.ok_or_else(|| format!("unsupported image format {hint}"))?;
    let (source_width, source_height) = (decoded.width(), decoded.height());
    if size <= max_bytes
        && (keep_large_dimensions
            || (source_width <= MAX_LONG_EDGE && source_height <= MAX_LONG_EDGE))
    {
        let mut bytes = vec![0; size];
        input
            .rewind()
            .and_then(|()| input.read_exact(&mut bytes))
            .map_err(|err| err.to_string())?;
        return Ok((
            EncodedAttachmentFull {
                bytes,
                mime: detected_format.to_mime_type().to_string(),
                width: source_width,
                height: source_height,
                bounded: false,
            },
            (source_width, source_height),
        ));
    }

    let bounded = if keep_large_dimensions {
        // A byte-heavy original might already be below the app's long-edge cap.
        // Do not enlarge it before trying to fit the smaller reply budget.
        let shrink = |edge: u32| {
            edge.saturating_sub((edge / 10).max(1))
                .clamp(1, MAX_LONG_EDGE)
        };
        decoded.thumbnail(shrink(source_width), shrink(source_height))
    } else {
        decoded.thumbnail(MAX_LONG_EDGE, MAX_LONG_EDGE)
    };
    let keep_png = keeps_png(detected_format, &decoded);
    // Every retry resamples the long-edge-bounded image once, so quality does not degrade
    // through a chain of repeated Lanczos passes.
    let mut resized: Option<image::DynamicImage> = None;
    loop {
        let candidate = resized.as_ref().unwrap_or(&bounded);
        let (encoded, mime) = if keep_png {
            let mut encoded = Vec::new();
            candidate
                .write_to(&mut Cursor::new(&mut encoded), ImageFormat::Png)
                .map_err(|error| format!("could not encode bounded PNG: {error}"))?;
            (encoded, "image/png")
        } else {
            let mut encoded = Vec::new();
            let rgb = candidate.to_rgb8();
            JpegEncoder::new_with_quality(&mut encoded, BOUNDED_JPEG_QUALITY)
                .encode_image(&rgb)
                .map_err(|error| format!("could not encode bounded JPEG: {error}"))?;
            (encoded, "image/jpeg")
        };
        if encoded.len() <= max_bytes {
            return Ok((
                EncodedAttachmentFull {
                    bytes: encoded,
                    mime: mime.to_string(),
                    width: candidate.width(),
                    height: candidate.height(),
                    bounded: true,
                },
                (source_width, source_height),
            ));
        }
        let Some((width, height)) = next_bounded_dimensions(
            candidate.width(),
            candidate.height(),
            encoded.len(),
            max_bytes,
        ) else {
            return Err(format!(
                "bounded image remains larger than {max_bytes} bytes"
            ));
        };
        resized = Some(bounded.resize_exact(width, height, FilterType::Lanczos3));
    }
}

/// Size the next attempt for an encode of `encoded_len` bytes that exceeded `cap`. Encoded size
/// tracks pixel count roughly, so both edges scale by the square root of the byte ratio (less the
/// headroom margin): one retry usually lands under the cap instead of many fixed small steps.
/// Every step strictly shrinks both edges, so the retry loop terminates; `None` means an edge is
/// already a single pixel and cannot shrink further.
fn next_bounded_dimensions(
    width: u32,
    height: u32,
    encoded_len: usize,
    cap: usize,
) -> Option<(u32, u32)> {
    if width <= 1 || height <= 1 {
        return None;
    }
    let scale = (cap as f64 / encoded_len as f64).sqrt() * BOUNDED_SHRINK_HEADROOM;
    let shrink = |edge: u32| ((f64::from(edge) * scale) as u32).clamp(1, edge - 1);
    Some((shrink(width), shrink(height)))
}

pub fn read_attachment_id_at(
    store: &AlfonsoCoreStore,
    attachment_id: &str,
    spool_root: &Path,
    artifact_root: &Path,
    now: i64,
) -> Result<Result<StoredOriginal, OriginalAbsence>, String> {
    let adopted = store
        .artifact_staged_from(attachment_id)
        .map_err(|error| error.to_string())?;
    let mut adopted_missing = false;
    if let Some(artifact) = adopted {
        if artifact.sealed {
            if let Some(digest) = artifact.digest.as_deref() {
                match std::fs::read(cas_path(artifact_root, digest)) {
                    Ok(bytes) => {
                        return Ok(Ok(StoredOriginal {
                            bytes,
                            mime: artifact.mime,
                            source_name: Some(artifact.title),
                        }))
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        adopted_missing = true;
                    }
                    Err(error) => return Err(error.to_string()),
                }
            }
        }
    }

    let upload = store
        .attachment_upload(attachment_id)
        .map_err(|error| error.to_string())?;
    if let Some(upload) = upload {
        if upload.state == "committed" {
            match std::fs::read(spool_root.join(attachment_id)) {
                Ok(bytes) => {
                    return Ok(Ok(StoredOriginal {
                        bytes,
                        mime: upload.mime,
                        source_name: None,
                    }))
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.to_string()),
            }
        }
        let expired = adopted_missing || upload.state == "expired" || upload.expires_at <= now;
        return Ok(Err(OriginalAbsence {
            code: if expired {
                "attachment_expired"
            } else {
                "attachment_unknown"
            },
            detail: if expired {
                format!("attachment {attachment_id} original is no longer held")
            } else {
                format!("attachment {attachment_id} has no committed original")
            },
        }));
    }

    Ok(Err(OriginalAbsence {
        code: if adopted_missing {
            "attachment_expired"
        } else {
            "attachment_unknown"
        },
        detail: if adopted_missing {
            format!("attachment {attachment_id} durable original is missing")
        } else {
            format!("attachment {attachment_id} is unknown")
        },
    }))
}

/// Slicing the first two bytes is safe because the store decodes every artifact row through its
/// shape check, which refuses a digest that is not 64 lowercase hex characters
/// (`prefrontal_core_store::valid_artifact_digest`); a malformed row surfaces as a store error
/// before this point.
fn cas_path(root: &Path, digest: &str) -> PathBuf {
    root.join(&digest[..2]).join(digest)
}

fn format_hint(source_mime: Option<&str>, source_name: Option<&str>) -> String {
    source_mime
        .filter(|mime| !mime.trim().is_empty())
        .map(str::to_owned)
        .or_else(|| source_name.map(str::to_owned))
        .unwrap_or_else(|| "unknown".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{DynamicImage, ImageBuffer, Rgb, Rgba};
    use prefrontal_core_store::CreateAttachmentUpload;
    use sha2::{Digest, Sha256};

    fn now_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64
    }

    fn png(width: u32, height: u32) -> Vec<u8> {
        let image = DynamicImage::ImageRgb8(ImageBuffer::from_fn(width, height, |x, y| {
            Rgb([(x % 251) as u8, (y % 239) as u8, ((x + y) % 233) as u8])
        }));
        let mut bytes = Vec::new();
        image
            .write_to(&mut Cursor::new(&mut bytes), ImageFormat::Png)
            .unwrap();
        bytes
    }

    fn rig(label: &str) -> (AlfonsoCoreStore, PathBuf) {
        let root = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-full-attachment-{label}-{}-{}",
            std::process::id(),
            now_ms()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                prefrontal_core::MODULE_ID,
                root.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap();
        (store, root)
    }

    fn create_upload(
        store: &AlfonsoCoreStore,
        bytes: &[u8],
        mime: &str,
        expires_at: i64,
    ) -> prefrontal_core_store::AttachmentUploadRecord {
        store
            .create_attachment_upload(&CreateAttachmentUpload {
                sha256: Sha256::digest(bytes)
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect(),
                size: bytes.len() as i64,
                mime: mime.to_string(),
                chunk_bytes: crate::attachments::ATTACHMENT_CHUNK_BYTES,
                created_at: 1,
                expires_at,
            })
            .unwrap()
    }

    #[test]
    fn full_res_read_of_over_2048_fixture_serves_bounded_bytes_with_honest_dimensions() {
        let source = png(3000, 1500);
        let result = encode_full(&source, Some("image/png"), Some("wide.png")).unwrap();
        assert!(result.bounded);
        assert_eq!((result.width, result.height), (2048, 1024));
        assert_eq!(result.mime, "image/png");
        let decoded = image::load_from_memory(&result.bytes).unwrap();
        assert_eq!((decoded.width(), decoded.height()), (2048, 1024));
    }

    #[test]
    fn small_original_passes_through_untouched_and_reports_unbounded() {
        let source = png(1200, 800);
        let result = encode_full(&source, Some("image/png"), Some("small.png")).unwrap();
        assert!(!result.bounded);
        assert_eq!(result.bytes, source);
        assert_eq!((result.width, result.height), (1200, 800));
    }

    fn jpeg(width: u32, height: u32) -> Vec<u8> {
        let image = ImageBuffer::from_fn(width, height, |x, y| {
            Rgb([(x % 251) as u8, (y % 239) as u8, ((x + y) % 233) as u8])
        });
        let mut bytes = Vec::new();
        JpegEncoder::new_with_quality(&mut bytes, 90)
            .encode_image(&image)
            .unwrap();
        bytes
    }

    /// A photo taken upright: the stored pixels lie on their side, and a note beside them says
    /// to turn them clockwise. The pixels' left edge is the top of the picture.
    #[test]
    fn a_photo_is_turned_upright_before_it_is_shrunk() {
        use image::ImageEncoder as _;
        let stored = ImageBuffer::from_fn(600, 400, |x, _| {
            if x < 300 {
                Rgb([230_u8, 20, 20])
            } else {
                Rgb([20, 20, 230])
            }
        });
        let mut photo = Vec::new();
        let mut encoder = JpegEncoder::new_with_quality(&mut photo, 90);
        // One TIFF entry: the orientation tag (0x0112), a single short, with the value 6.
        encoder
            .set_exif_metadata(
                b"II*\0\x08\0\0\0\x01\0\x12\x01\x03\0\x01\0\0\0\x06\0\0\0\0\0\0\0".to_vec(),
            )
            .unwrap();
        encoder.encode_image(&stored).unwrap();
        let cap = 4 * 1024;
        assert!(photo.len() > cap, "the photo exceeds the cap");

        let (encoded, source_dims) =
            encode_with_byte_budget(Cursor::new(&photo), photo.len(), cap).unwrap();
        assert!(encoded.bounded);
        assert_eq!(source_dims, (400, 600));
        let shown = image::load_from_memory(&encoded.bytes).unwrap().to_rgb8();
        assert_eq!(shown.dimensions(), (encoded.width, encoded.height));
        assert!(encoded.width < encoded.height);
        let top = shown.get_pixel(encoded.width / 2, 0).0;
        let bottom = shown.get_pixel(encoded.width / 2, encoded.height - 1).0;
        assert!(top[0] > 150 && top[2] < 100, "top {top:?}");
        assert!(bottom[2] > 150 && bottom[0] < 100, "bottom {bottom:?}");
    }

    /// A model provider rejects an image whose declared media type disagrees with its bytes, so a
    /// pass-through original reports the detected format whatever the caller labelled it.
    #[test]
    fn passthrough_mime_follows_the_detected_bytes_not_the_label() {
        let photo = jpeg(64, 32);
        for (label, name) in [
            (Some("image/png"), Some("photo.png")),
            (None, None),
            (Some(""), None),
        ] {
            let result = encode_full(&photo, label, name).unwrap();
            assert_eq!(result.mime, "image/jpeg", "label {label:?}");
            assert_eq!(result.bytes, photo);
        }
        let diagram = png(64, 32);
        for label in [Some("image/jpeg"), Some("image/x-anything"), None] {
            let result = encode_full(&diagram, label, None).unwrap();
            assert_eq!(result.mime, "image/png", "label {label:?}");
        }
        for webp in [webp_rgb(64, 32), webp_rgba(64, 32)] {
            for (label, name) in [
                (Some("image/png"), Some("shot.png")),
                (Some("image/jpeg"), Some("shot.jpg")),
                (None, None),
            ] {
                let result = encode_full(&webp, label, name).unwrap();
                assert_eq!(result.mime, "image/webp", "label {label:?}");
                assert_eq!(result.bytes, webp);
                assert!(!result.bounded);
                assert_eq!((result.width, result.height), (64, 32));
            }
        }

        // GIF magic is recognised, but no GIF decoder is built in, so GIF originals
        // are refused rather than decoded or passed through.
        let gif = b"GIF89a\x01\x00\x01\x00\x00\x00\x00;";
        let error = encode_full(gif, None, None).unwrap_err();
        assert!(error.contains("unsupported image format"), "{error}");
    }

    /// Built-in decoders are PNG, JPEG and WebP. Alpha routing keeps PNG and any
    /// alpha-carrying source on PNG, so the JPEG encoder never sees alpha.
    #[test]
    fn png_jpeg_and_webp_decoders_are_enabled() {
        let readable: Vec<ImageFormat> = ImageFormat::all()
            .filter(|format| format.reading_enabled())
            .collect();
        assert_eq!(
            readable,
            vec![ImageFormat::Jpeg, ImageFormat::Png, ImageFormat::WebP]
        );
    }

    fn webp_rgb(width: u32, height: u32) -> Vec<u8> {
        let image = DynamicImage::ImageRgb8(ImageBuffer::from_fn(width, height, |x, y| {
            Rgb([(x % 251) as u8, (y % 239) as u8, ((x + y) % 233) as u8])
        }));
        let mut bytes = Vec::new();
        image
            .write_to(&mut Cursor::new(&mut bytes), ImageFormat::WebP)
            .unwrap();
        bytes
    }

    fn webp_rgba(width: u32, height: u32) -> Vec<u8> {
        let image = DynamicImage::ImageRgba8(ImageBuffer::from_fn(width, height, |x, _| {
            if x < width / 2 {
                Rgba([0, 0, 0, 0])
            } else {
                Rgba([200, 40, 40, 255])
            }
        }));
        let mut bytes = Vec::new();
        image
            .write_to(&mut Cursor::new(&mut bytes), ImageFormat::WebP)
            .unwrap();
        bytes
    }

    #[test]
    fn webp_full_view_resizes_by_alpha_and_format() {
        let opaque = webp_rgb(2_400, 1_200);
        let result = encode_full(&opaque, Some("image/webp"), Some("wide.webp")).unwrap();
        assert!(result.bounded);
        assert_eq!((result.width, result.height), (2_048, 1_024));
        assert_eq!(result.mime, "image/jpeg");
        assert!(result.bytes.len() <= MAX_OUTPUT_BYTES);
        let decoded = image::load_from_memory(&result.bytes).unwrap();
        assert_eq!((decoded.width(), decoded.height()), (2_048, 1_024));
        assert!(!decoded.color().has_alpha());

        let alpha = webp_rgba(2_400, 1_200);
        for (label, name) in [
            (Some("image/webp"), Some("wide.webp")),
            (Some("image/jpeg"), Some("misleading.jpg")),
        ] {
            let result = encode_full(&alpha, label, name).unwrap();
            assert!(result.bounded);
            assert_eq!((result.width, result.height), (2_048, 1_024));
            assert_eq!(result.mime, "image/png");
            assert!(result.bytes.len() <= MAX_OUTPUT_BYTES);
            let decoded = image::load_from_memory(&result.bytes).unwrap().to_rgba8();
            assert_eq!(decoded.get_pixel(0, 0)[3], 0, "transparent pixel kept");
            assert_eq!(decoded.get_pixel(decoded.width() - 1, 0)[3], 255);
        }
    }

    #[test]
    fn webp_byte_budget_shrinks_without_sending_alpha_to_jpeg() {
        let noisy_rgb = DynamicImage::ImageRgb8(ImageBuffer::from_fn(600, 500, |x, y| {
            let noise = ((x.wrapping_mul(73_856_093) ^ y.wrapping_mul(19_349_663)) >> 8) as u8;
            Rgb([noise, noise.wrapping_mul(31), noise.wrapping_add(97)])
        }));
        let mut opaque = Vec::new();
        noisy_rgb
            .write_to(&mut Cursor::new(&mut opaque), ImageFormat::WebP)
            .unwrap();
        let cap = 32 * 1024;
        assert!(opaque.len() > cap, "byte-heavy WebP exceeds cap");
        let (encoded, source_dims) =
            encode_with_byte_budget(Cursor::new(&opaque), opaque.len(), cap).unwrap();
        assert!(encoded.bounded);
        assert_eq!(source_dims, (600, 500));
        assert_eq!(encoded.mime, "image/jpeg");
        assert!(encoded.bytes.len() <= cap);
        let decoded = image::load_from_memory(&encoded.bytes).unwrap();
        assert!(!decoded.color().has_alpha());

        let alpha_image = DynamicImage::ImageRgba8(ImageBuffer::from_fn(600, 500, |x, y| {
            let noise = ((x.wrapping_mul(73_856_093) ^ y.wrapping_mul(19_349_663)) >> 8) as u8;
            Rgba([
                noise,
                noise.wrapping_mul(31),
                noise.wrapping_add(97),
                if x % 3 == 0 { 128 } else { 255 },
            ])
        }));
        let mut alpha = Vec::new();
        alpha_image
            .write_to(&mut Cursor::new(&mut alpha), ImageFormat::WebP)
            .unwrap();
        assert!(alpha.len() > cap, "byte-heavy alpha WebP exceeds cap");
        let (encoded, _) = encode_with_byte_budget(Cursor::new(&alpha), alpha.len(), cap).unwrap();
        assert!(encoded.bounded);
        assert_eq!(encoded.mime, "image/png");
        assert!(encoded.bytes.len() <= cap);
        assert!(image::load_from_memory(&encoded.bytes)
            .unwrap()
            .color()
            .has_alpha());
    }

    #[test]
    fn broken_and_truncated_webp_full_view_are_refused_not_passed_through() {
        let source = webp_rgb(128, 96);
        let truncated = &source[..32];
        let inputs: [&[u8]; 5] = [
            b"RIFF\x04\x00\x00\x00WEBP",
            b"RIFF\xff\xff\xff\xffWEBP",
            b"RIFF\x1a\x00\x00\x00WEBPVP8L\x2f\xff",
            b"RIFF\x1a\x00\x00\x00WEBPVP8 \x00\x00\x00",
            truncated,
        ];
        for input in inputs {
            let error = encode_full(input, Some("image/webp"), Some("bad.webp")).unwrap_err();
            assert!(error.contains("unsupported image format"), "{error}");
            assert!(encode_with_byte_budget(Cursor::new(input), input.len(), 1024).is_err());
        }
    }

    #[test]
    fn animated_webp_full_view_passes_through_or_shrinks_first_frame() {
        let small_first =
            DynamicImage::ImageRgb8(ImageBuffer::from_pixel(64, 40, Rgb([10, 30, 200])));
        let small_second =
            DynamicImage::ImageRgb8(ImageBuffer::from_pixel(64, 40, Rgb([240, 10, 10])));
        let small_animated =
            crate::attachment_thumbnail::animated_webp_fixture(&small_first, &small_second);
        let passthrough =
            encode_full(&small_animated, Some("image/webp"), Some("anim.webp")).unwrap();
        assert!(!passthrough.bounded);
        assert_eq!(passthrough.mime, "image/webp");
        assert_eq!(passthrough.bytes, small_animated);

        let first =
            DynamicImage::ImageRgb8(ImageBuffer::from_pixel(2_400, 1_200, Rgb([10, 30, 200])));
        let second =
            DynamicImage::ImageRgb8(ImageBuffer::from_pixel(2_400, 1_200, Rgb([240, 10, 10])));
        let animated = crate::attachment_thumbnail::animated_webp_fixture(&first, &second);
        let bounded = encode_full(&animated, Some("image/webp"), Some("anim.webp")).unwrap();
        assert!(bounded.bounded);
        assert_eq!(bounded.mime, "image/jpeg");
        assert_eq!((bounded.width, bounded.height), (2_048, 1_024));
        let decoded = image::load_from_memory(&bounded.bytes).unwrap().to_rgb8();
        let pixel = decoded
            .get_pixel(decoded.width() / 2, decoded.height() / 2)
            .0;
        assert!(
            pixel[2] > 150 && pixel[0] < 80,
            "first frame colour {pixel:?}"
        );
    }

    #[test]
    fn oversized_encode_shrinks_by_the_byte_ratio_in_one_step() {
        let cap = MAX_OUTPUT_BYTES;
        // Four times over the cap: a quarter of the pixels, less headroom, so each edge goes to
        // 0.5 * 0.9 of its size in a single step rather than through a chain of 9/10 steps.
        assert_eq!(
            next_bounded_dimensions(2000, 1000, cap * 4, cap),
            Some((900, 450))
        );
        // Barely over the cap: the headroom alone still shrinks both edges strictly.
        assert_eq!(
            next_bounded_dimensions(2000, 1000, cap + 1, cap),
            Some((1799, 899))
        );
        assert_eq!(next_bounded_dimensions(2, 2, cap + 1, cap), Some((1, 1)));
        assert_eq!(next_bounded_dimensions(1, 500, cap * 4, cap), None);
        assert_eq!(next_bounded_dimensions(500, 1, cap * 4, cap), None);
    }

    /// `cas_path` slices the stored digest's first two bytes; that is sound only while the store
    /// refuses an artifact row whose digest breaks the 64-lowercase-hex grammar.
    #[test]
    fn malformed_stored_digest_is_refused_by_the_store_before_the_cas_slice() {
        let (store, root) = rig("bad-digest");
        let spool = root.join("spool");
        let artifacts = root.join("artifacts");
        std::fs::create_dir_all(&spool).unwrap();
        let bytes = png(16, 16);
        let upload = create_upload(&store, &bytes, "image/png", i64::MAX);
        std::fs::write(spool.join(&upload.attachment_id), &bytes).unwrap();
        store
            .record_attachment_offset(&upload.attachment_id, 0)
            .unwrap();
        store
            .mark_attachment_committed(&upload.attachment_id, 2)
            .unwrap();
        crate::artifacts_v2::adopt_committed_attachment_at(
            &store,
            &crate::artifacts_v2::ArtifactCaller {
                agent_id: "agent-reader".to_string(),
                project_id: None,
            },
            &upload.attachment_id,
            "durable.png",
            "image/png",
            &spool,
            &artifacts,
        )
        .unwrap();
        let raw = rusqlite::Connection::open(root.join("store.sqlite")).unwrap();
        raw.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
        for corrupt in ["a", "\u{e9}0123", "../../../../etc/passwd"] {
            let changed = raw
                .execute(
                    "UPDATE artifact SET digest=?1 WHERE staged_from=?2",
                    rusqlite::params![corrupt, upload.attachment_id],
                )
                .unwrap();
            assert_eq!(changed, 1);
            let error = read_attachment_id_at(&store, &upload.attachment_id, &spool, &artifacts, 3)
                .unwrap_err();
            assert!(!error.is_empty(), "{corrupt}");
        }
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn expired_spool_reference_serves_typed_absence_never_thumbnail_bytes() {
        let (store, root) = rig("expired");
        let upload = create_upload(&store, b"expired original", "image/jpeg", 2);
        let absence = read_attachment_id_at(
            &store,
            &upload.attachment_id,
            &root.join("spool"),
            &root.join("artifacts"),
            3,
        )
        .unwrap()
        .unwrap_err();
        assert_eq!(absence.code, "attachment_expired");
        assert!(absence.detail.contains("no longer held"));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn adopted_attachment_reads_durable_cas_before_the_released_spool() {
        let (store, root) = rig("adopted");
        let spool = root.join("spool");
        let artifacts = root.join("artifacts");
        std::fs::create_dir_all(&spool).unwrap();
        let bytes = png(64, 32);
        let upload = create_upload(&store, &bytes, "image/png", i64::MAX);
        std::fs::write(spool.join(&upload.attachment_id), &bytes).unwrap();
        store
            .record_attachment_offset(&upload.attachment_id, 0)
            .unwrap();
        store
            .mark_attachment_committed(&upload.attachment_id, 2)
            .unwrap();
        crate::artifacts_v2::adopt_committed_attachment_at(
            &store,
            &crate::artifacts_v2::ArtifactCaller {
                agent_id: "agent-reader".to_string(),
                project_id: None,
            },
            &upload.attachment_id,
            "durable.png",
            "image/png",
            &spool,
            &artifacts,
        )
        .unwrap();

        let original = read_attachment_id_at(&store, &upload.attachment_id, &spool, &artifacts, 3)
            .unwrap()
            .unwrap();
        assert_eq!(original.bytes, bytes);
        assert_eq!(original.source_name.as_deref(), Some("durable.png"));
        assert!(!spool.join(&upload.attachment_id).exists());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn reference_grammar_rejects_ordinal_shapes() {
        let error = parse_reference(&serde_json::json!({
            "ref": { "messageId": "msg_stable", "partIndex": 0, "ordinal": 42 }
        }))
        .unwrap_err();
        assert!(
            error.contains("ordinals are not stable references"),
            "{error}"
        );
    }

    /// The viewer must accept exactly the ids the attachments domain accepts:
    /// a second copy of the grammar could drift and admit an id the staging
    /// commands refuse, or refuse one they mint.
    #[test]
    fn attachment_id_references_follow_the_attachments_domain_grammar() {
        let corpus = [
            ("att_0123456789abcdef", true),
            ("att_ABCDEF", true),
            ("att_", false),
            ("att_xyz", false),
            ("att_ab-cd", false),
            ("att_ab/../cd", false),
            ("ATT_ab", false),
            ("attab", false),
        ];
        for (attachment_id, expected) in corpus {
            let parsed = parse_reference(&serde_json::json!({
                "ref": { "attachmentId": attachment_id }
            }));
            assert_eq!(parsed.is_ok(), expected, "{attachment_id}: {parsed:?}");
            assert_eq!(
                crate::attachments::Attachments::is_attachment_id(attachment_id),
                expected,
                "{attachment_id}"
            );
        }
    }
}
