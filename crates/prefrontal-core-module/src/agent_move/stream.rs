use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{self, BufReader, Read, Write};
use std::path::Path;

use cortexkit_role_agent_data::errors::{Detail, ErrorBody, IncompatibleVersionDetail};
use prefrontal_core_store::agent_move::{MoveContent, MoveHeader, MoveSnapshot};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use prefrontal_core_store::agent_move::{PRIVATE_FILES, READ_FORMATS, WRITE_FORMAT};

use super::private_files::export::ExportFiles;
pub const MAX_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug)]
pub(super) enum Encoded {
    OverCap(u64),
    Stream { len: u64, digest: String },
}

pub(super) type MemberDigests = Vec<(String, String, String)>;

struct Encoder {
    file: File,
    len: u64,
    digest: Sha256,
}

impl Encoder {
    fn new(file: File) -> Self {
        Self {
            file,
            len: 0,
            digest: Sha256::new(),
        }
    }

    fn emit(&mut self, bytes: &[u8]) -> io::Result<bool> {
        let fits = bytes.len() as u64 <= MAX_BYTES - self.len;
        let count = bytes.len().min((MAX_BYTES - self.len) as usize);
        self.file.write_all(&bytes[..count])?;
        self.digest.update(&bytes[..count]);
        self.len += count as u64;
        Ok(fits)
    }

    fn record(&mut self, bytes: &[u8]) -> io::Result<bool> {
        Ok(self.emit(&(bytes.len() as u64).to_be_bytes())? && self.emit(bytes)?)
    }

    fn finish(self) -> Encoded {
        Encoded::Stream {
            len: self.len,
            digest: format!("{:x}", self.digest.finalize()),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct BlobHeader<'a> {
    digest: &'a str,
}

pub(super) struct Decoded<'a> {
    pub header: MoveHeader,
    pub content: MoveContent,
    pub blobs: Vec<(&'a str, &'a [u8])>,
    pub private_blobs: BTreeMap<&'a str, &'a [u8]>,
}

fn frame<'a>(stream: &mut &'a [u8]) -> Result<&'a [u8], ErrorBody> {
    let damaged = super::door::damaged;
    let (count, rest) = stream
        .split_first_chunk::<8>()
        .ok_or_else(|| damaged("move stream is missing a frame length"))?;
    let len = usize::try_from(u64::from_be_bytes(*count))
        .map_err(|_| damaged("invalid move frame length"))?;
    let (record, rest) = rest
        .split_at_checked(len)
        .ok_or_else(|| damaged("truncated move stream frame"))?;
    *stream = rest;
    Ok(record)
}

pub(super) fn wrong_move() -> ErrorBody {
    super::door::damaged("This agent data belongs to a different move than the one being imported.")
}

fn decode_header(
    header_bytes: &[u8],
    read_formats: &[&str],
    write_format: &str,
) -> Result<MoveHeader, ErrorBody> {
    let version: serde_json::Value = serde_json::from_slice(header_bytes)
        .map_err(|err| super::door::damaged(err.to_string()))?;
    const RETIRED_BOARD_ROWS: &str = "board_cutover_identity";
    let retired_count = version["counts"][RETIRED_BOARD_ROWS].as_u64();
    if let Some(found) = version["format"]
        .as_str()
        .filter(|found| !read_formats.contains(found) || retired_count.is_some_and(|n| n > 0))
    {
        return Err(ErrorBody::with_typed_detail(
            Detail::IncompatibleVersion(IncompatibleVersionDetail::new(found, write_format)),
            "this computer cannot read the move stream format",
        ));
    }
    let mut header: MoveHeader =
        serde_json::from_value(version).map_err(|err| super::door::damaged(err.to_string()))?;
    // Older senders can list the retired table even when there are no row frames for it.
    if retired_count == Some(0) {
        header.counts.remove(RETIRED_BOARD_ROWS);
    }
    Ok(header)
}

pub(super) fn decode<'a>(
    mut bytes: &'a [u8],
    agent: &str,
    cut: &str,
    source_cut: Option<&str>,
) -> Result<Decoded<'a>, ErrorBody> {
    let header = decode_header(frame(&mut bytes)?, &READ_FORMATS, WRITE_FORMAT)?;
    if header.cut_id != cut && Some(header.cut_id.as_str()) != source_cut {
        return Err(wrong_move());
    }
    if header.home().is_none() {
        return Err(super::door::damaged(
            "move stream doesn't name the one project or workspace its agent belongs to",
        ));
    }
    if header.agent_id != agent || header.residence_epoch.checked_add(1).is_none() {
        return Err(super::door::damaged(
            "move stream names a different agent or an invalid epoch",
        ));
    }
    let mut frames = Vec::new();
    for count in header.counts.values() {
        for _ in 0..*count {
            frames.push(frame(&mut bytes)?);
        }
    }
    let content = MoveContent::decode(&header, frames)
        .map_err(|err| super::door::damaged(err.to_string()))?;
    let mut blobs = Vec::new();
    let mut private_blobs = BTreeMap::new();
    let mut needed: BTreeMap<&str, u64> = content
        .private_files()
        .iter()
        .map(|file| (file.digest.as_str(), file.size))
        .collect();
    for expected in content.blobs() {
        let (digest, data) = blob(&mut bytes, &expected.digest, expected.byte_count)?;
        if needed.remove(digest).is_some() {
            private_blobs.insert(digest, data);
        }
        blobs.push((digest, data));
    }
    for (digest, size) in needed {
        let (digest, data) = blob(&mut bytes, digest, size)?;
        private_blobs.insert(digest, data);
    }
    if !bytes.is_empty() {
        return Err(super::door::damaged("extra frames after carried blobs"));
    }
    Ok(Decoded {
        header,
        content,
        blobs,
        private_blobs,
    })
}

fn blob<'a>(
    bytes: &mut &'a [u8],
    expected: &str,
    size: u64,
) -> Result<(&'a str, &'a [u8]), ErrorBody> {
    let meta: BlobHeader<'_> = serde_json::from_slice(frame(bytes)?)
        .map_err(|err| super::door::damaged(err.to_string()))?;
    let data = frame(bytes)?;
    if meta.digest != expected
        || data.len() as u64 != size
        || blake3::hash(data).to_hex().as_str() != expected
    {
        return Err(super::door::damaged(
            "carried blob does not match its digest and size",
        ));
    }
    Ok((meta.digest, data))
}

#[cfg(test)]
#[test]
fn format_two_reader_refuses_format_three_with_incompatible_version_detail() {
    use cortexkit_role_agent_data::errors::RefusalCode;
    use prefrontal_core_store::agent_move::{FORMAT_V1, FORMAT_V2, FORMAT_V3};

    let header = serde_json::to_vec(&serde_json::json!({"format": FORMAT_V3})).unwrap();
    let refusal = decode_header(&header, &[FORMAT_V1, FORMAT_V2], FORMAT_V2).unwrap_err();
    assert_eq!(refusal.code, RefusalCode::IncompatibleVersion);
    let expected = ErrorBody::with_typed_detail(
        Detail::IncompatibleVersion(IncompatibleVersionDetail::new(FORMAT_V3, FORMAT_V2)),
        "",
    );
    let expected = serde_json::to_value(expected).unwrap();
    assert_eq!(
        serde_json::to_value(refusal).unwrap().get("detail"),
        Some(expected.get("detail").unwrap())
    );
}

/// The first frame is the JSON header; the header's counts delimit the JSON
/// row frames. The remaining frames come in pairs: digest JSON, then raw bytes.
/// Every frame starts with an unsigned 64-bit big-endian byte count.
pub(super) fn encode(
    root: &Path,
    header: &MoveHeader,
    snapshot: &MoveSnapshot,
    private: &ExportFiles,
    templates: &prefrontal_base::inbox::family_a::CoreTemplates,
    file: File,
) -> io::Result<(Encoded, MemberDigests)> {
    use prefrontal_base::inbox::render::{render_body, RenderMode};
    let mut stream = Encoder::new(file);
    let over = || (Encoded::OverCap(MAX_BYTES + 1), Vec::new());
    if !stream.record(&serde_json::to_vec(header)?)? {
        return Ok(over());
    }
    let mut members = Vec::with_capacity(snapshot.records.len());
    for record in &snapshot.records {
        let text_record = record
            .text_notice
            .as_ref()
            .map(|item| {
                let text = render_body(item, None, RenderMode::Idle, templates)
                    .map_err(|error| io::Error::other(format!("{error:?}")))?;
                record
                    .render_as_handoff(item, text)
                    .map_err(io::Error::other)
            })
            .transpose()?;
        if !stream.record(text_record.as_deref().unwrap_or(&record.json))? {
            return Ok(over());
        }
        // Keep the original source row: when the source later releases its
        // copy, it compares against that row, not the portable form.
        members.push((
            record.table.clone(),
            record.key.clone(),
            format!("{:x}", Sha256::digest(&record.json)),
        ));
    }
    for row in &private.rows {
        let record = serde_json::json!({"table": PRIVATE_FILES, "row": row});
        if !stream.record(&serde_json::to_vec(&record)?)? {
            return Ok(over());
        }
    }
    let mut buffer = vec![0; 64 * 1024];
    let artifact_digests: BTreeSet<_> = snapshot.blobs.iter().map(|b| b.digest.as_str()).collect();
    for blob in &snapshot.blobs {
        let meta = serde_json::to_vec(&BlobHeader {
            digest: &blob.digest,
        })?;
        if !stream.record(&meta)? || !stream.emit(&blob.byte_count.to_be_bytes())? {
            return Ok(over());
        }
        let mut file = BufReader::new(File::open(prefrontal_base::artifacts_v2::cas_path(
            root,
            &blob.digest,
        ))?);
        let mut size = 0_u64;
        let mut digest = blake3::Hasher::new();
        loop {
            let next = buffer.len().min((MAX_BYTES + 1 - stream.len) as usize);
            let count = file.read(&mut buffer[..next])?;
            if count == 0 {
                break;
            }
            if !stream.emit(&buffer[..count])? {
                return Ok(over());
            }
            size += count as u64;
            digest.update(&buffer[..count]);
        }
        if size != blob.byte_count || digest.finalize().to_hex().as_str() != blob.digest {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "artifact blob {} does not match its store record",
                    blob.digest
                ),
            ));
        }
    }
    for (digest, data) in &private.blobs {
        if artifact_digests.contains(digest.as_str()) {
            continue;
        }
        if !stream.record(&serde_json::to_vec(&BlobHeader { digest })?)? || !stream.record(data)? {
            return Ok(over());
        }
    }
    Ok((stream.finish(), members))
}
