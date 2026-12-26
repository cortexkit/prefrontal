use std::io::{BufRead, Cursor, Seek};

use image::{
    codecs::jpeg::JpegEncoder, imageops::FilterType, metadata::Orientation, DynamicImage,
    ImageDecoder, ImageFormat, ImageReader, ImageResult, Limits,
};

const MAX_LONG_EDGE: u32 = 2048;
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

/// Format for a re-encoded image: a PNG stays lossless PNG, and any picture with an alpha
/// channel becomes PNG so transparency survives and the JPEG encoder never sees alpha.
fn keeps_png(format: ImageFormat, image: &DynamicImage) -> bool {
    format == ImageFormat::Png || image.color().has_alpha()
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

/// Keep a fitting original at its original dimensions, or encode a smaller copy.
/// Return the source dimensions too so the caller can disclose any resizing.
///
/// The reported media type follows the bytes, because a provider rejects an image whose
/// declared type disagrees with them. A smaller copy of a PNG, or of a picture with an
/// alpha channel, is a PNG, and any other is a JPEG.
pub fn encode_with_byte_budget(
    mut input: impl BufRead + Seek,
    size: usize,
    max_bytes: usize,
) -> Result<(EncodedAttachmentFull, (u32, u32)), String> {
    let reader = ImageReader::new(&mut input)
        .with_guessed_format()
        .map_err(|error| format!("unsupported image format: {error}"))?;
    let detected_format = reader.format();
    let decoded =
        decode_upright(reader).map_err(|error| format!("unsupported image format: {error}"))?;
    // `decode_upright` refuses bytes whose format was not recognised, so a successful decode always
    // carries a detected format; the error arm only keeps that guarantee out of a panic.
    let detected_format = detected_format.ok_or_else(|| "unsupported image format".to_string())?;
    let (source_width, source_height) = (decoded.width(), decoded.height());
    if size <= max_bytes {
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

    // A byte-heavy original might already be below the long-edge cap.
    // Do not enlarge it before trying to fit the smaller reply budget.
    let shrink = |edge: u32| {
        edge.saturating_sub((edge / 10).max(1))
            .clamp(1, MAX_LONG_EDGE)
    };
    let bounded = decoded.thumbnail(shrink(source_width), shrink(source_height));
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

#[cfg(test)]
mod tests {
    use super::*;
    use image::{DynamicImage, ImageBuffer, Rgb, Rgba};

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
    fn an_original_within_the_budget_passes_through_with_the_type_of_its_bytes() {
        for (picture, mime) in [
            (png(2_400, 32), "image/png"),
            (jpeg(64, 32), "image/jpeg"),
            (webp_rgb(64, 32), "image/webp"),
            (webp_rgba(64, 32), "image/webp"),
        ] {
            let source = image_size(&picture);
            let (result, dimensions) =
                encode_with_byte_budget(Cursor::new(&picture), picture.len(), picture.len())
                    .unwrap();
            assert_eq!(result.mime, mime);
            assert_eq!(result.bytes, picture);
            assert!(!result.bounded);
            assert_eq!((result.width, result.height), source);
            assert_eq!(dimensions, source);
        }

        // GIF magic is recognised, but no GIF decoder is built in, so GIF originals
        // are refused rather than decoded or passed through.
        let gif = b"GIF89a\x01\x00\x01\x00\x00\x00\x00;";
        let error = encode_with_byte_budget(Cursor::new(gif), gif.len(), 1024).unwrap_err();
        assert!(error.contains("unsupported image format"), "{error}");
    }

    fn image_size(bytes: &[u8]) -> (u32, u32) {
        let decoded = image::load_from_memory(bytes).unwrap();
        (decoded.width(), decoded.height())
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
            let error = encode_with_byte_budget(Cursor::new(input), input.len(), 1024).unwrap_err();
            assert!(error.contains("unsupported image format"), "{error}");
        }
    }

    #[test]
    fn an_animated_webp_passes_through_or_shrinks_to_its_first_frame() {
        // Noise in the green channel makes both frames byte-heavy.
        let frame = |red: u8, blue: u8| {
            DynamicImage::ImageRgb8(ImageBuffer::from_fn(600, 500, |x, y| {
                let noise = ((x.wrapping_mul(73_856_093) ^ y.wrapping_mul(19_349_663)) >> 8) as u8;
                Rgb([red, noise / 4, blue])
            }))
        };
        let animated =
            crate::attachment_thumbnail::animated_webp_fixture(&frame(10, 200), &frame(240, 10));
        let encode = |budget| {
            encode_with_byte_budget(Cursor::new(&animated), animated.len(), budget)
                .unwrap()
                .0
        };
        let whole = encode(animated.len());
        assert!(!whole.bounded);
        assert_eq!(whole.mime, "image/webp");
        assert_eq!(whole.bytes, animated);

        let cap = 32 * 1024;
        assert!(animated.len() > cap, "byte-heavy WebP exceeds cap");
        let shrunk = encode(cap);
        assert!(shrunk.bounded);
        assert_eq!(shrunk.mime, "image/jpeg");
        let decoded = image::load_from_memory(&shrunk.bytes).unwrap().to_rgb8();
        let pixels = u64::from(decoded.width()) * u64::from(decoded.height());
        let mean = |channel: usize| {
            decoded
                .pixels()
                .map(|pixel| u64::from(pixel.0[channel]))
                .sum::<u64>()
                / pixels
        };
        assert!(mean(0) < 80 && mean(2) > 150, "the first frame is blue");
    }

    #[test]
    fn oversized_encode_shrinks_by_the_byte_ratio_in_one_step() {
        let cap = 1024 * 1024;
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
}
