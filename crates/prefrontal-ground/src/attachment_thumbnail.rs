//! Bounded transcript attachment thumbnails.
//!
//! The thumbnail is deliberately produced in the module, where both attachment-store bytes
//! and the host-recorded file path converge. Callers receive only the bounded image bytes;
//! no filesystem path is ever accepted as input to this module.

use std::io::Cursor;

use crate::attachment_full::keeps_png;
use image::{
    codecs::jpeg::JpegEncoder, imageops::FilterType, metadata::Orientation, ImageDecoder,
    ImageFormat, ImageReader, Limits,
};
use prefrontal_core_store::ImageDimensions;

const MAX_HEADER_BYTES: usize = 256 * 1024;
/// WebP's `RIFF....WEBP` signature is 12 bytes, longer than PNG's 8 bytes.
const SIGNATURE_BYTES: usize = 12;
const MAX_IMAGE_EDGE: u32 = u16::MAX as u32;
const MAX_IMAGE_PIXELS: u64 = 256 * 1024 * 1024;

/// A bounded prefix collected while the producer is already reading the bytes.
#[derive(Default)]
pub struct ImageHeader {
    bytes: Vec<u8>,
    unsupported: bool,
}

impl ImageHeader {
    pub fn append(&mut self, bytes: &[u8]) {
        if self.unsupported {
            return;
        }
        // Avoid keeping a prefix for uploads that have no supported signature. Judge
        // only once all 12 signature bytes are buffered so a partial RIFF header is
        // not rejected before its WEBP tag arrives.
        let probe_len = bytes
            .len()
            .min(SIGNATURE_BYTES.saturating_sub(self.bytes.len()));
        self.bytes.extend_from_slice(&bytes[..probe_len]);
        if self.bytes.len() == SIGNATURE_BYTES && !supported_image(&self.bytes) {
            self.unsupported = true;
            self.bytes.clear();
            return;
        }
        let take = bytes
            .len()
            .min(probe_len + MAX_HEADER_BYTES - self.bytes.len());
        self.bytes.extend_from_slice(&bytes[probe_len..take]);
    }

    pub fn dimensions(&self) -> Option<ImageDimensions> {
        image_dimensions(&self.bytes)
    }
}

fn supported_image(bytes: &[u8]) -> bool {
    matches!(
        image::guess_format(bytes),
        Ok(ImageFormat::Jpeg | ImageFormat::Png | ImageFormat::WebP)
    )
}

pub fn image_dimensions(bytes: &[u8]) -> Option<ImageDimensions> {
    if !supported_image(bytes) {
        return None;
    }
    // The JPEG decoder copies its input even for header-only calls. Bound that
    // copy independently of the size declared by the image or upload.
    let prefix = &bytes[..bytes.len().min(MAX_HEADER_BYTES)];
    let mut reader = ImageReader::new(Cursor::new(prefix))
        .with_guessed_format()
        .ok()?;
    let mut limits = Limits::default();
    limits.max_image_width = Some(MAX_IMAGE_EDGE);
    limits.max_image_height = Some(MAX_IMAGE_EDGE);
    limits.max_alloc = Some(MAX_HEADER_BYTES as u64);
    reader.limits(limits);
    let mut decoder = reader.into_decoder().ok()?;
    let (width, height) = decoder.dimensions();
    if width == 0 || height == 0 || u64::from(width) * u64::from(height) > MAX_IMAGE_PIXELS {
        return None;
    }
    let swaps_axes = matches!(
        decoder.orientation().ok()?,
        Orientation::Rotate90
            | Orientation::Rotate270
            | Orientation::Rotate90FlipH
            | Orientation::Rotate270FlipH
    );
    let (width, height) = if swaps_axes {
        (height, width)
    } else {
        (width, height)
    };
    Some(ImageDimensions { width, height })
}

/// Whether a PNG, JPEG or WebP ends before its own end mark, as one does that was
/// copied while a program was still writing it. Its header is complete by then, so
/// its size can be read and nothing else would notice. Other bytes are never cut off.
pub fn image_is_cut_off(bytes: &[u8]) -> bool {
    let u32_at = |at: usize| -> Option<[u8; 4]> { bytes.get(at..at + 4)?.try_into().ok() };
    match image::guess_format(bytes) {
        Ok(ImageFormat::Png) => {
            // A chunk is its length, its type, that many bytes and a checksum.
            let mut at = 8;
            loop {
                let (Some(length), Some(kind)) = (u32_at(at), u32_at(at + 4)) else {
                    return true;
                };
                at += 12 + u32::from_be_bytes(length) as usize;
                if at > bytes.len() {
                    return true;
                }
                if &kind == b"IEND" {
                    return false;
                }
            }
        }
        // The size in the header doesn't count its first eight bytes.
        Ok(ImageFormat::WebP) => {
            u32_at(4).is_none_or(|length| u32::from_le_bytes(length) as usize + 8 > bytes.len())
        }
        Ok(ImageFormat::Jpeg) => {
            // The segments before the scan can hold a small preview with an end mark
            // of its own, so only one after the start of the scan counts.
            let mut at = 2;
            loop {
                let Some(&[mark, kind, high, low]) = bytes.get(at..at + 4) else {
                    return true;
                };
                if mark != 0xff {
                    // Not laid out as expected; whoever opens it decides.
                    return false;
                }
                if kind == 0xff {
                    at += 1;
                    continue;
                }
                at += 2 + usize::from(u16::from_be_bytes([high, low]));
                if kind == 0xda {
                    return !bytes
                        .get(at..)
                        .is_some_and(|scan| scan.windows(2).any(|pair| pair == [0xff, 0xd9]));
                }
            }
        }
        _ => false,
    }
}

pub const MAX_LONG_EDGE: u32 = 512;
pub const MAX_OUTPUT_BYTES: usize = 300 * 1024;
/// JPEG qualities tried in order until the thumbnail fits `MAX_OUTPUT_BYTES`.
const JPEG_QUALITY_STEPS: [u8; 8] = [85, 75, 65, 55, 45, 35, 25, 15];
/// Each PNG retry scales both edges by this fraction (numerator, denominator).
const PNG_SHRINK_STEP: (u32, u32) = (4, 5);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedThumbnail {
    pub bytes: Vec<u8>,
    pub mime: &'static str,
    pub width: u32,
    pub height: u32,
}

/// Decode and bound one image. The output format follows the detected bytes and alpha channel:
/// a PNG or a picture with an alpha channel becomes PNG, and everything else becomes JPEG. Routing
/// every alpha-carrying picture to PNG keeps transparency and the JPEG encoder never receives an
/// alpha channel. The source MIME and name only label decode errors.
pub fn encode_thumbnail(
    bytes: &[u8],
    source_mime: Option<&str>,
    source_name: Option<&str>,
) -> Result<EncodedThumbnail, String> {
    let hint = format_hint(source_mime, source_name);
    let reader = ImageReader::new(Cursor::new(bytes))
        .with_guessed_format()
        .map_err(|error| format!("unsupported image format {hint}: {error}"))?;
    let detected_format = reader.format();
    let decoded = reader
        .decode()
        .map_err(|error| format!("unsupported image format {hint}: {error}"))?;
    let thumbnail = decoded.thumbnail(MAX_LONG_EDGE, MAX_LONG_EDGE);
    let (width, height) = (thumbnail.width(), thumbnail.height());
    let keep_png = detected_format.is_some_and(|format| keeps_png(format, &decoded));

    if keep_png {
        let mut candidate = thumbnail;
        loop {
            let mut encoded = Vec::new();
            candidate
                .write_to(&mut Cursor::new(&mut encoded), ImageFormat::Png)
                .map_err(|error| format!("could not encode PNG thumbnail: {error}"))?;
            if encoded.len() <= MAX_OUTPUT_BYTES {
                return Ok(EncodedThumbnail {
                    bytes: encoded,
                    mime: "image/png",
                    width: candidate.width(),
                    height: candidate.height(),
                });
            }
            if candidate.width() <= 1 || candidate.height() <= 1 {
                return Err(format!(
                    "PNG thumbnail remains larger than {} bytes after downsample",
                    MAX_OUTPUT_BYTES
                ));
            }
            let (numerator, denominator) = PNG_SHRINK_STEP;
            let next_width = (candidate.width() * numerator / denominator).max(1);
            let next_height = (candidate.height() * numerator / denominator).max(1);
            candidate = candidate.resize_exact(next_width, next_height, FilterType::Triangle);
        }
    }

    // JPEG quality is stepped down only after the long-edge bound, so a large source cannot
    // evade the dimension contract and a detailed photo still gets the best fitting quality.
    let rgb = thumbnail.to_rgb8();
    for quality in JPEG_QUALITY_STEPS {
        let mut encoded = Vec::new();
        JpegEncoder::new_with_quality(&mut encoded, quality)
            .encode_image(&rgb)
            .map_err(|error| format!("could not encode JPEG thumbnail: {error}"))?;
        if encoded.len() <= MAX_OUTPUT_BYTES {
            return Ok(EncodedThumbnail {
                bytes: encoded,
                mime: "image/jpeg",
                width,
                height,
            });
        }
    }

    Err(format!(
        "JPEG thumbnail remains larger than {} bytes after quality reduction",
        MAX_OUTPUT_BYTES
    ))
}

/// `image` encodes only still WebP, so wrap two image-encoded lossless frames in a RIFF
/// animation container for first-frame tests without binary fixtures.
#[cfg(test)]
pub(crate) fn animated_webp_fixture(
    first: &image::DynamicImage,
    second: &image::DynamicImage,
) -> Vec<u8> {
    fn u24(out: &mut Vec<u8>, value: u32) {
        out.extend_from_slice(&value.to_le_bytes()[..3]);
    }
    fn chunk(tag: &[u8; 4], payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(tag);
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        out.extend_from_slice(payload);
        if payload.len() % 2 != 0 {
            out.push(0);
        }
        out
    }

    let (width, height) = (first.width(), first.height());
    assert_eq!((second.width(), second.height()), (width, height));
    let alpha = first.color().has_alpha() || second.color().has_alpha();
    let mut body = Vec::new();

    // VP8X flags: bit 4 is alpha, bit 1 is animation.
    let mut vp8x = vec![if alpha { 0x12 } else { 0x02 }, 0, 0, 0];
    u24(&mut vp8x, width - 1);
    u24(&mut vp8x, height - 1);
    body.extend_from_slice(&chunk(b"VP8X", &vp8x));
    // ANIM: background colour and loop count 0 (loop forever).
    body.extend_from_slice(&chunk(b"ANIM", &[0, 0, 0, 0, 0, 0]));

    for frame in [first, second] {
        let mut still = Vec::new();
        frame
            .write_to(&mut Cursor::new(&mut still), ImageFormat::WebP)
            .unwrap();
        assert_eq!(still.get(0..4), Some(&b"RIFF"[..]));
        assert_eq!(still.get(8..12), Some(&b"WEBP"[..]));
        let mut anmf = Vec::new();
        u24(&mut anmf, 0); // frame x / 2
        u24(&mut anmf, 0); // frame y / 2
        u24(&mut anmf, width - 1);
        u24(&mut anmf, height - 1);
        u24(&mut anmf, 100); // duration in ms
        anmf.push(0x02); // full-frame replace without blending
                         // A simple still WebP is RIFF + size + WEBP followed by one VP8L chunk.
        anmf.extend_from_slice(&still[12..]);
        body.extend_from_slice(&chunk(b"ANMF", &anmf));
    }

    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"RIFF");
    bytes.extend_from_slice(&((4 + body.len()) as u32).to_le_bytes());
    bytes.extend_from_slice(b"WEBP");
    bytes.extend_from_slice(&body);
    bytes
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
    use image::{DynamicImage, ImageBuffer, ImageFormat, Rgb, Rgba};
    use sha2::{Digest, Sha256};
    use std::io::Cursor;

    fn large_png() -> Vec<u8> {
        let image = DynamicImage::ImageRgb8(ImageBuffer::from_fn(1_024, 768, |x, y| {
            Rgb([(x % 251) as u8, (y % 251) as u8, ((x + y) % 251) as u8])
        }));
        let mut bytes = Vec::new();
        image
            .write_to(&mut Cursor::new(&mut bytes), ImageFormat::Png)
            .unwrap();
        bytes
    }

    #[test]
    fn a_picture_is_cut_off_until_its_last_byte_is_there() {
        let picture = image::load_from_memory(&large_png()).unwrap();
        for format in [ImageFormat::Png, ImageFormat::Jpeg, ImageFormat::WebP] {
            let mut bytes = Vec::new();
            picture
                .write_to(&mut Cursor::new(&mut bytes), format)
                .unwrap();
            assert!(!image_is_cut_off(&bytes), "{format:?}");
            for end in (SIGNATURE_BYTES..bytes.len()).step_by(997) {
                assert!(image_is_cut_off(&bytes[..end]), "{format:?} up to {end}");
            }
            assert!(image_is_cut_off(&bytes[..bytes.len() - 1]), "{format:?}");
            // A picture with something appended is complete.
            bytes.extend_from_slice(b"appended");
            assert!(!image_is_cut_off(&bytes), "{format:?}");
        }
        assert!(!image_is_cut_off(b"# A note"));
        assert!(!image_is_cut_off(b""));
    }

    #[test]
    fn the_end_of_a_preview_is_not_the_end_of_a_jpeg() {
        let picture = image::load_from_memory(&large_png()).unwrap();
        let mut bytes = Vec::new();
        picture
            .write_to(&mut Cursor::new(&mut bytes), ImageFormat::Jpeg)
            .unwrap();
        // A segment for programs (APP1) whose content ends like a picture.
        bytes.splice(2..2, [0xff, 0xe1, 0x00, 0x04, 0xff, 0xd9]);
        assert!(!image_is_cut_off(&bytes));
        assert!(image_is_cut_off(&bytes[..bytes.len() / 2]));
    }

    #[test]
    fn thumbnail_by_attachment_id_serves_bounded_bytes() {
        let bytes = large_png();
        // nanos: cross-run uniqueness under pid reuse
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let base = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-thumbnail-attachment-{}-{nanos}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                prefrontal_core::MODULE_ID,
                base.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap();
        let attachment = store
            .create_attachment_upload(&prefrontal_core_store::CreateAttachmentUpload {
                sha256: Sha256::digest(&bytes)
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect(),
                size: bytes.len() as i64,
                mime: "image/png".to_string(),
                chunk_bytes: 47_613,
                created_at: 1,
                expires_at: 2,
            })
            .unwrap();
        let spool = base.join("attachments");
        std::fs::create_dir_all(&spool).unwrap();
        std::fs::write(spool.join(&attachment.attachment_id), &bytes).unwrap();
        store
            .mark_attachment_committed(&attachment.attachment_id, 3)
            .unwrap();
        let committed = crate::attachments::read_committed_attachment_at(
            &store,
            &attachment.attachment_id,
            &spool,
        )
        .unwrap()
        .unwrap();
        let result =
            encode_thumbnail(&committed.bytes, Some(&committed.mime), Some("photo.png")).unwrap();
        assert_eq!(result.mime, "image/png");
        assert!(result.width <= MAX_LONG_EDGE);
        assert!(result.height <= MAX_LONG_EDGE);
        assert!(result.bytes.len() <= MAX_OUTPUT_BYTES);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn undecodable_format_returns_no_thumbnail_with_detail() {
        let error =
            encode_thumbnail(b"not an image", Some("image/heic"), Some("photo.heic")).unwrap_err();
        assert!(error.contains("image/heic"), "{error}");
        assert!(error.contains("unsupported image format"), "{error}");
    }

    /// The output format follows the detected bytes, so a PNG that arrives without a MIME label
    /// or `.png` name keeps its transparency instead of being flattened into JPEG.
    #[test]
    fn unlabeled_transparent_png_stays_png_with_its_alpha() {
        let image = DynamicImage::ImageRgba8(ImageBuffer::from_fn(32, 32, |x, _| {
            if x < 16 {
                Rgba([0, 0, 0, 0])
            } else {
                Rgba([200, 40, 40, 255])
            }
        }));
        let mut bytes = Vec::new();
        image
            .write_to(&mut Cursor::new(&mut bytes), ImageFormat::Png)
            .unwrap();
        for (mime, name) in [
            (None, None),
            (Some(""), Some("upload")),
            (Some("image/jpeg"), Some("photo.jpg")),
        ] {
            let result = encode_thumbnail(&bytes, mime, name).unwrap();
            assert_eq!(result.mime, "image/png", "label {mime:?} {name:?}");
            let decoded = image::load_from_memory(&result.bytes).unwrap().to_rgba8();
            assert_eq!(decoded.get_pixel(0, 0)[3], 0, "transparent pixel kept");
            assert_eq!(decoded.get_pixel(decoded.width() - 1, 0)[3], 255);
        }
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
    fn webp_dimensions_work_for_every_chunk_size_including_one_byte() {
        let bytes = webp_rgb(640, 359);
        let expected = Some(ImageDimensions {
            width: 640,
            height: 359,
        });
        assert_eq!(image_dimensions(&bytes), expected);

        // The old 8-byte probe judged RIFF headers before WEBP arrived; an 8-byte
        // first chunk must neither mark WebP unsupported nor drop its bytes.
        let mut split_at_eight = ImageHeader::default();
        split_at_eight.append(&bytes[..8]);
        assert_eq!(split_at_eight.dimensions(), None);
        split_at_eight.append(&bytes[8..]);
        assert_eq!(split_at_eight.dimensions(), expected);

        let mut one_byte = ImageHeader::default();
        for byte in &bytes[..11] {
            one_byte.append(std::slice::from_ref(byte));
            assert!(!one_byte.unsupported);
        }
        assert_eq!(one_byte.dimensions(), None);
        for byte in &bytes[11..] {
            one_byte.append(std::slice::from_ref(byte));
        }
        assert_eq!(one_byte.dimensions(), expected);

        for chunk_size in [1_usize, 2, 3, 7, 11, 12, 13, 64, 65_537, bytes.len()] {
            let mut header = ImageHeader::default();
            for chunk in bytes.chunks(chunk_size.max(1)) {
                header.append(chunk);
            }
            assert_eq!(header.dimensions(), expected, "chunk size {chunk_size}");
        }
    }

    #[test]
    fn webp_alpha_controls_thumbnail_format_and_broken_webp_is_refused() {
        let opaque = webp_rgb(1_000, 600);
        for (mime, name) in [
            (Some("image/webp"), Some("shot.webp")),
            (Some("image/png"), Some("misleading.png")),
            (None, None),
        ] {
            let result = encode_thumbnail(&opaque, mime, name).unwrap();
            assert_eq!(result.mime, "image/jpeg", "label {mime:?} {name:?}");
            assert_eq!(
                image::guess_format(&result.bytes).ok(),
                Some(ImageFormat::Jpeg)
            );
            assert!(result.width <= MAX_LONG_EDGE && result.height <= MAX_LONG_EDGE);
            assert!(result.bytes.len() <= MAX_OUTPUT_BYTES);
            let decoded = image::load_from_memory(&result.bytes).unwrap();
            assert_eq!(
                (decoded.width(), decoded.height()),
                (result.width, result.height)
            );
            assert!(!decoded.color().has_alpha());
        }

        let alpha = webp_rgba(900, 600);
        for (mime, name) in [
            (Some("image/webp"), Some("shot.webp")),
            (Some("image/jpeg"), Some("misleading.jpg")),
            (None, None),
        ] {
            let result = encode_thumbnail(&alpha, mime, name).unwrap();
            assert_eq!(result.mime, "image/png", "label {mime:?} {name:?}");
            assert_eq!(
                image::guess_format(&result.bytes).ok(),
                Some(ImageFormat::Png)
            );
            assert!(result.width <= MAX_LONG_EDGE && result.height <= MAX_LONG_EDGE);
            assert!(result.bytes.len() <= MAX_OUTPUT_BYTES);
            let decoded = image::load_from_memory(&result.bytes).unwrap().to_rgba8();
            assert_eq!(
                (decoded.width(), decoded.height()),
                (result.width, result.height)
            );
            assert_eq!(decoded.get_pixel(0, 0).0, [0, 0, 0, 0]);
            assert_eq!(
                decoded.get_pixel(decoded.width() - 1, 0).0,
                [200, 40, 40, 255]
            );
        }

        // Broken and truncated WebP fail as unreadable images instead of panicking.
        let broken_headers: [&[u8]; 3] = [
            b"RIFF\x04\x00\x00\x00WEBP",
            b"RIFF\xff\xff\xff\xffWEBP",
            b"RIFF\x1a\x00\x00\x00WEBPVP8L\x2f\xff",
        ];
        for broken in broken_headers {
            assert_eq!(image_dimensions(broken), None);
            let error = encode_thumbnail(broken, Some("image/webp"), Some("bad.webp")).unwrap_err();
            assert!(error.contains("unsupported image format"), "{error}");
        }
        let truncated = &opaque[..32];
        assert!(encode_thumbnail(truncated, Some("image/webp"), None).is_err());
    }

    #[test]
    fn unsupported_uploads_are_still_dropped_early() {
        let text =
            b"plain text payload that is not an image and keeps going past the signature probe";
        let mut header = ImageHeader::default();
        for byte in &text[..12] {
            header.append(std::slice::from_ref(byte));
        }
        assert!(header.unsupported);
        assert!(header.bytes.is_empty());
        assert_eq!(header.dimensions(), None);
        header.append(&vec![b'x'; MAX_HEADER_BYTES]);
        assert!(header.bytes.is_empty(), "unsupported bytes stay discarded");

        for riff_non_webp in [
            b"RIFF\x10\x00\x00\x00WAVE" as &[u8],
            b"GIF89a\x01\x00\x01\x00\x00\x00\x00",
        ] {
            let mut header = ImageHeader::default();
            for byte in riff_non_webp {
                header.append(std::slice::from_ref(byte));
            }
            assert!(header.unsupported);
            assert_eq!(header.dimensions(), None);
            assert_eq!(image_dimensions(riff_non_webp), None);
        }
    }

    #[test]
    fn animated_webp_counts_as_its_first_frame() {
        let first =
            DynamicImage::ImageRgba8(ImageBuffer::from_pixel(64, 40, Rgba([10, 30, 200, 255])));
        let second =
            DynamicImage::ImageRgba8(ImageBuffer::from_pixel(64, 40, Rgba([240, 10, 10, 255])));
        let animated = animated_webp_fixture(&first, &second);
        let expected = Some(ImageDimensions {
            width: 64,
            height: 40,
        });
        assert_eq!(image_dimensions(&animated), expected);

        let mut header = ImageHeader::default();
        for byte in &animated {
            header.append(std::slice::from_ref(byte));
        }
        assert_eq!(header.dimensions(), expected);

        let thumbnail = encode_thumbnail(&animated, Some("image/webp"), Some("anim.webp")).unwrap();
        assert_eq!(thumbnail.mime, "image/png");
        assert_eq!((thumbnail.width, thumbnail.height), (512, 320));
        let decoded = image::load_from_memory(&thumbnail.bytes)
            .unwrap()
            .to_rgba8();
        assert_eq!(decoded.get_pixel(32, 20).0, [10, 30, 200, 255]);

        let first_rgb =
            DynamicImage::ImageRgb8(ImageBuffer::from_pixel(64, 40, Rgb([10, 30, 200])));
        let second_rgb =
            DynamicImage::ImageRgb8(ImageBuffer::from_pixel(64, 40, Rgb([240, 10, 10])));
        let opaque_animated = animated_webp_fixture(&first_rgb, &second_rgb);
        assert_eq!(image_dimensions(&opaque_animated), expected);
        let thumbnail = encode_thumbnail(&opaque_animated, None, None).unwrap();
        assert_eq!(thumbnail.mime, "image/jpeg");
        let decoded = image::load_from_memory(&thumbnail.bytes).unwrap().to_rgb8();
        let pixel = decoded.get_pixel(32, 20).0;
        assert!(
            pixel[2] > 150 && pixel[0] < 80,
            "first frame colour {pixel:?}"
        );
    }
}
