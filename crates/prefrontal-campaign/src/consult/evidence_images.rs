use std::collections::HashSet;
use std::path::{Path, PathBuf};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use prefrontal_core::evidence::types::{EvidencePayload, ImageIncludeEvidence};
use sha2::{Digest, Sha256};

use super::evidence_intake_items::skipped_evidence_include;
use super::service_items::{EvidenceIncludeRecord, FrozenEvidenceInclude};

pub(crate) const MAX_IMAGE_BYTES: u64 = 8 * 1024 * 1024;
const CAMPAIGN_IMAGE_BYTES: u64 = 64 * 1024 * 1024;
pub(crate) const IMAGE_TOO_LARGE: &str = "skipped (too large)";
pub(crate) const IMAGE_BUDGET_EXHAUSTED: &str = "skipped (campaign image budget)";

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

pub(crate) fn legacy_picture_note(path: &str, bytes: u64) -> String {
    format!("Picture {path:?} ({bytes} bytes) is part of this campaign's frozen evidence, but it isn't attached to this review. Don't report it as missing; judge it only from what the text evidence and the specification say about it.")
}

/// Stop reading once the prefix proves this is an over-limit image. Text
/// evidence can still need the rest of the file for a line-range excerpt.
pub(crate) fn read_with_image_limit(path: &Path) -> std::io::Result<Option<Vec<u8>>> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut bytes = Vec::new();
    file.by_ref()
        .take(MAX_IMAGE_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_IMAGE_BYTES {
        if has_image_signature(&bytes) {
            return Ok(None);
        }
        file.read_to_end(&mut bytes)?;
    }
    Ok(Some(bytes))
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
