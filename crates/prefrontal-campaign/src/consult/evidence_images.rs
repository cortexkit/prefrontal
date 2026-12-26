use std::collections::HashSet;
use std::path::{Path, PathBuf};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use prefrontal_base::op_error::ManagerOpError;
use prefrontal_core::consult::evidence_record_to_unit;
use prefrontal_core::consult::types::{ConsultKind, ConsultRecord};
use prefrontal_core::evidence::types::{EvidencePayload, ImageIncludeEvidence};
use prefrontal_core_store::AlfonsoCoreStore;
use sha2::{Digest, Sha256};

use super::evidence_intake_items::{parse_evidence_includes, skipped_evidence_include};
use super::service_items::{EvidenceIncludeRecord, FrozenEvidenceInclude};

pub(crate) const MAX_IMAGE_BYTES: u64 = 8 * 1024 * 1024;
const CAMPAIGN_IMAGE_BYTES: u64 = 64 * 1024 * 1024;
pub(crate) const IMAGE_TOO_LARGE: &str = "skipped (too large)";
pub(crate) const IMAGE_BUDGET_EXHAUSTED: &str = "skipped (campaign image budget)";
/// How many pictures one review seat gets as images. It gets the others by name.
pub(crate) const MAX_SHOWN_PICTURES: usize = 8;
// BROCA admits at most 32 MiB per image, even though its upload store accepts 64 MiB.
pub(crate) const MAX_SHOWN_PICTURE_BYTES: u64 = 32 * 1024 * 1024;
/// How many left-out pictures a launch reply names.
const NAMED_PICTURES: usize = 20;

pub(crate) fn has_image_signature(bytes: &[u8]) -> bool {
    picture_mime(bytes).is_some() || bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a")
}

fn picture_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Some("image/jpeg")
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Some("image/webp")
    } else {
        None
    }
}

/// Sniff only the frozen payload's prefix when choosing a route. Full decoding and
/// digest verification belong at delivery, not in every routing estimate.
pub(crate) fn frozen_picture_mime(image: &ImageIncludeEvidence) -> Option<&'static str> {
    let encoded = image.base64_bytes.as_bytes();
    // 16 base64 characters decode to 12 bytes, enough for WebP's RIFF....WEBP tag.
    let encoded = &encoded[..encoded.len().min(16)];
    let mut prefix = [0; 12];
    let length = STANDARD.decode_slice(encoded, &mut prefix).ok()?;
    picture_mime(&prefix[..length])
}

/// Whether a picture of this size and type can go to a seat as an image.
pub(crate) fn can_be_shown(bytes: u64, mime: Option<&str>) -> bool {
    mime.is_some() && (1..=MAX_SHOWN_PICTURE_BYTES).contains(&bytes)
}

/// What a campaign's launch reply says about pictures that no review seat gets as an
/// image: how many each seat gets, and which it only gets by name. The seats take the
/// frozen files in this order. `None` when none is left out.
pub(crate) fn left_out_pictures_notice(includes: &[FrozenEvidenceInclude]) -> Option<String> {
    let mut shown = 0;
    let mut named = Vec::new();
    for FrozenEvidenceInclude { record, bytes } in includes
        .iter()
        .filter(|include| include.record.image && include.record.is_frozen())
    {
        if shown < MAX_SHOWN_PICTURES && can_be_shown(record.bytes, picture_mime(bytes)) {
            shown += 1;
        } else {
            named.push(
                record
                    .foreign
                    .as_ref()
                    .map_or(record.path.as_str(), |source| source.original_path.as_str()),
            );
        }
    }
    if named.is_empty() {
        return None;
    }
    let mut names = named[..named.len().min(NAMED_PICTURES)].join(", ");
    if named.len() > NAMED_PICTURES {
        names.push_str(&format!(", and {} more", named.len() - NAMED_PICTURES));
    }
    let seen = match shown {
        0 => "None of the pictures reaches the reviewers as an image.".to_owned(),
        1 => "Each reviewer sees 1 of the pictures.".to_owned(),
        shown => format!("Each reviewer sees {shown} of the pictures."),
    };
    Some(format!(
        "{seen} They only get the names of: {names}. A reviewer sees at most {MAX_SHOWN_PICTURES} PNG, JPEG or WebP pictures of up to {} MB each, so say in words what matters in the others.",
        MAX_SHOWN_PICTURE_BYTES / (1024 * 1024)
    ))
}

/// The campaign's frozen pictures that a seat with this evidence watermark sees.
pub(crate) fn frozen_pictures(
    store: &AlfonsoCoreStore,
    consult_id: &str,
    watermark: i64,
) -> Result<Vec<ImageIncludeEvidence>, ManagerOpError> {
    store
        .list_consult_picture_evidence(consult_id, watermark)
        .map_err(ManagerOpError::store)?
        .iter()
        .filter_map(|record| match evidence_record_to_unit(record) {
            Ok(unit) => match unit.payload {
                EvidencePayload::ImageInclude(image) => Some(Ok(image)),
                _ => None,
            },
            Err(error) => Some(Err(ManagerOpError::corrupt(error))),
        })
        .collect()
}

/// Whether the seats of this consult have a picture that a runner can show. Only
/// spec campaigns deliver pictures. The recorded file list answers for the others
/// without loading any picture.
pub(crate) fn has_pictures_to_show(
    store: &AlfonsoCoreStore,
    consult: &ConsultRecord,
    watermark: i64,
) -> Result<bool, ManagerOpError> {
    if consult.kind != ConsultKind::Spec
        || !parse_evidence_includes(consult)?
            .iter()
            .any(|record| record.image && record.is_frozen())
    {
        return Ok(false);
    }
    Ok(frozen_pictures(store, &consult.consult_id, watermark)?
        .iter()
        .any(|image| frozen_picture_mime(image).is_some()))
}

pub(crate) fn legacy_picture_note(path: &str, bytes: u64) -> String {
    format!("Picture {path:?} ({bytes} bytes) is part of this campaign's frozen evidence, but it isn't attached to this review. Don't report it as missing; judge it only from what the text evidence and the specification say about it.")
}

#[derive(Default)]
pub(crate) struct ImageBudget {
    used: u64,
    paths: HashSet<PathBuf>,
}

impl ImageBudget {
    pub(crate) fn skip_reason(&mut self, path: &Path, bytes: u64) -> Option<&'static str> {
        if bytes > MAX_IMAGE_BYTES {
            return Some(IMAGE_TOO_LARGE);
        }
        if self.paths.contains(path) {
            return None;
        }
        if self.used + bytes > CAMPAIGN_IMAGE_BYTES {
            return Some(IMAGE_BUDGET_EXHAUSTED);
        }
        self.paths.insert(path.to_path_buf());
        self.used += bytes;
        None
    }
}

/// A refire may add files to already frozen includes. Measure the combined,
/// deduplicated set rather than charging the same path for both copies.
pub(crate) fn enforce_combined_image_budget(includes: &mut [FrozenEvidenceInclude]) {
    let mut budget = ImageBudget::default();
    for include in includes.iter_mut().filter(|include| include.record.image) {
        let record = &include.record;
        if let Some(reason) = budget.skip_reason(Path::new(&record.path), record.bytes) {
            *include =
                skipped_evidence_include(record.path.clone(), record.foreign.clone(), reason);
        }
    }
}

/// Match a frozen attachment to its manifest record before using its payload.
pub(crate) fn attachment_bytes(
    record: &EvidenceIncludeRecord,
    payload: &EvidencePayload,
) -> Option<Result<Vec<u8>, String>> {
    let bytes = match payload {
        EvidencePayload::Include(file)
            if !record.image && file.path == record.path && file.sha256 == record.sha256 =>
        {
            return Some(Ok(file.text.as_bytes().to_vec()));
        }
        EvidencePayload::ImageInclude(file)
            if record.image && file.path == record.path && file.sha256 == record.sha256 =>
        {
            STANDARD.decode(&file.base64_bytes)
        }
        _ => return None,
    };
    Some(bytes.map_err(|error| error.to_string()).and_then(|bytes| {
        if bytes.len() as u64 != record.bytes
            || format!("{:x}", Sha256::digest(&bytes)) != record.sha256
        {
            return Err(format!("frozen image bytes do not match {}", record.path));
        }
        Ok(bytes)
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_signatures_do_not_depend_on_extensions() {
        for bytes in [
            b"\x89PNG\r\n\x1a\n".as_slice(),
            b"\xff\xd8\xff",
            b"GIF87a",
            b"GIF89a",
            b"RIFF\x00\x00\x00\x00WEBP",
        ] {
            assert!(has_image_signature(bytes), "{bytes:?}");
        }
        assert!(!has_image_signature(b"RIFF\x00\x00\x00\x00WAVE"));
        assert!(!has_image_signature(b"\x89PNG"));
    }

    #[test]
    fn frozen_picture_mime_reads_png_jpeg_and_webp_by_bytes() {
        let mut webp_with_payload = b"RIFF\x40\x00\x00\x00WEBPVP8L\x2f".to_vec();
        webp_with_payload.extend_from_slice(&[7_u8; 80]);
        for (path, bytes, expected) in [
            (
                "misleading.gif",
                b"\x89PNG\r\n\x1a\nextra".as_slice(),
                Some("image/png"),
            ),
            ("no-extension", b"\xff\xd8\xff", Some("image/jpeg")),
            ("webp.jpeg", b"RIFF\x00\x00\x00\x00WEBP", Some("image/webp")),
            ("shot.png", webp_with_payload.as_slice(), Some("image/webp")),
            ("short-webp.png", b"RIFF\x00\x00\x00\x00WEB", None),
            ("wave.png", b"RIFF\x00\x00\x00\x00WAVE", None),
            ("gif.png", b"GIF89a", None),
            ("not-a-picture.png", b"text", None),
        ] {
            let image = ImageIncludeEvidence {
                path: path.into(),
                sha256: String::new(),
                bytes: bytes.len() as u64,
                base64_bytes: STANDARD.encode(bytes),
            };
            assert_eq!(frozen_picture_mime(&image), expected, "{path}");
        }
    }

    #[test]
    fn a_launch_names_the_pictures_past_the_limit_and_those_no_runner_shows() {
        let include = |path: &str, bytes: &[u8]| FrozenEvidenceInclude {
            record: serde_json::from_value(serde_json::json!({
                "path": path, "sha256": "frozen", "bytes": bytes.len(), "image": true,
            }))
            .unwrap(),
            bytes: bytes.to_vec(),
        };
        let png = b"\x89PNG\r\n\x1a\n";
        let mut includes = vec![include("a.gif", b"GIF89a")];
        includes.extend((0..8).map(|index| include(&format!("shot{index}.png"), png)));
        let notice = left_out_pictures_notice(&includes).unwrap();
        assert!(
            notice.starts_with("Each reviewer sees 8 of the pictures. They only get the names of: a.gif. A reviewer sees at most 8 PNG, JPEG or WebP pictures of up to 32 MB each"),
            "{notice}"
        );
        assert!(!notice.contains(".png"), "{notice}");

        includes.push(include("shot8.png", png));
        let notice = left_out_pictures_notice(&includes).unwrap();
        assert!(
            notice.contains("the names of: a.gif, shot8.png."),
            "{notice}"
        );

        assert_eq!(left_out_pictures_notice(&includes[1..9]), None);
    }

    #[test]
    fn image_budget_counts_distinct_admitted_files_and_reports_each_limit() {
        let mut budget = ImageBudget::default();
        assert_eq!(
            budget.skip_reason(Path::new("oversized"), MAX_IMAGE_BYTES + 1),
            Some("skipped (too large)")
        );
        for index in 0..8 {
            let name = index.to_string();
            assert_eq!(budget.skip_reason(Path::new(&name), MAX_IMAGE_BYTES), None);
            assert_eq!(budget.skip_reason(Path::new(&name), MAX_IMAGE_BYTES), None);
        }
        assert_eq!(
            budget.skip_reason(Path::new("last"), 1),
            Some("skipped (campaign image budget)")
        );
    }
}
