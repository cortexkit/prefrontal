//! Bounded transcript attachment thumbnails.
//!
//! The thumbnail is deliberately produced in the module, where both attachment-store bytes
//! and the host-recorded file path converge. Callers receive only the bounded image bytes;
//! no filesystem path is ever accepted as input to this module.

use std::io::Cursor;

use image::{
    codecs::jpeg::JpegEncoder, imageops::FilterType, metadata::Orientation, ImageDecoder,
    ImageFormat, ImageReader, Limits,
};
use prefrontal_core_store::ImageDimensions;

const MAX_HEADER_BYTES: usize = 256 * 1024;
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
        // Avoid keeping a prefix for uploads that have no supported signature.
        let probe_len = bytes.len().min(8_usize.saturating_sub(self.bytes.len()));
        self.bytes.extend_from_slice(&bytes[..probe_len]);
        if self.bytes.len() == 8 && !supported_image(&self.bytes) {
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
        Ok(ImageFormat::Jpeg | ImageFormat::Png)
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

/// Decode and bound one image. The output format follows the format detected from the bytes:
/// PNG remains PNG, while photographs and other decodable image formats become JPEG. PNG is the
/// only enabled decoder that carries alpha, so routing every detected PNG to the PNG encoder keeps
/// transparency and the JPEG encoder never receives an alpha channel. The source MIME and name
/// only label decode errors.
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
    let is_png = detected_format == Some(ImageFormat::Png);

    if is_png {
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
    for quality in JPEG_QUALITY_STEPS {
        let mut encoded = Vec::new();
        JpegEncoder::new_with_quality(&mut encoded, quality)
            .encode_image(&thumbnail)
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
}
