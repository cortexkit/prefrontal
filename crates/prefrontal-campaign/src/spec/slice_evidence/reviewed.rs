use std::collections::VecDeque;
use std::sync::{Arc, LazyLock, Mutex};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Value};

use super::{
    cited_internal_docs, sha256_hex, spec_section_key, ContextPathCandidate, FrozenFile,
    OmittedFile, SliceEvidence,
};
use crate::spec::SPEC_REFIRE_RULINGS_SECTION;

pub(super) struct FrozenReferences {
    pub(super) files: Vec<FrozenFile>,
    pub(super) omitted: Vec<OmittedFile>,
}

pub(super) struct ReviewedDocument {
    pub(super) cited_docs: Vec<ContextPathCandidate>,
    pub(super) legacy_sections: Vec<String>,
    pub(super) frozen: Result<Option<Arc<FrozenReferences>>, String>,
}

impl ReviewedDocument {
    pub(super) fn from_value(mut document: Value, revision: i64) -> Self {
        let cited_docs = cited_internal_docs(&document);
        let legacy_sections = if document.get("frozenSliceEvidence").is_none() {
            // Recorded rulings can quote retracted citations. Check only
            // citations that remain in the reviewed spec.
            document
                .get_mut("sections")
                .and_then(Value::as_object_mut)
                .into_iter()
                .flatten()
                .filter(|(section, _)| spec_section_key(section) != SPEC_REFIRE_RULINGS_SECTION)
                .filter_map(|(_, text)| match text.take() {
                    Value::String(text) => Some(text),
                    _ => None,
                })
                .collect()
        } else {
            Vec::new()
        };
        let frozen = document
            .get_mut("frozenSliceEvidence")
            .map(|frozen| verify_frozen(frozen.take(), revision))
            .transpose();
        Self {
            cited_docs,
            legacy_sections,
            frozen,
        }
    }
}

pub(super) fn freeze(evidence: SliceEvidence, revision: i64) -> Value {
    let files = evidence
        .files
        .into_iter()
        .filter(|file| file.provenance["kind"] == "pinnedReference")
        .map(|file| {
            let mut entry = json!({"path": file.path, "provenance": file.provenance});
            match String::from_utf8(file.bytes) {
                Ok(text) => entry["text"] = Value::String(text),
                Err(error) => {
                    // The byte cap can split a UTF-8 character in an otherwise text file.
                    entry["encoding"] = json!("base64");
                    entry["bytes"] = Value::String(STANDARD.encode(error.as_bytes()));
                }
            }
            entry
        })
        .collect();
    let omitted = evidence
        .omitted
        .into_iter()
        .filter(|file| file.provenance["kind"] == "pinnedReference")
        .collect::<Vec<_>>();
    let mut frozen = json!({"revision": revision});
    frozen["files"] = Value::Array(files);
    if !omitted.is_empty() {
        frozen["omitted"] = json!(omitted);
    }
    frozen
}

fn decode_bytes(file: &mut Value) -> Result<Vec<u8>, String> {
    let mut take = |key: &str| file.get_mut(key).map(Value::take).unwrap_or_default();
    match (take("text"), take("encoding"), take("bytes")) {
        (Value::String(text), Value::Null, Value::Null) => Ok(text.into_bytes()),
        (Value::Null, Value::String(encoding), Value::String(bytes)) if encoding == "base64" => {
            STANDARD
                .decode(bytes)
                .map_err(|e| format!("frozen slice evidence bytes: {e}"))
        }
        // Existing campaign rows used unmarked arrays of byte numbers.
        (Value::Null, Value::Null, bytes @ Value::Array(_)) => {
            serde_json::from_value(bytes).map_err(|e| format!("frozen slice evidence bytes: {e}"))
        }
        _ => Err("frozen slice evidence bytes: invalid encoding or payload".into()),
    }
}

fn verify_frozen(mut frozen: Value, revision: i64) -> Result<Arc<FrozenReferences>, String> {
    if frozen["revision"].as_i64() != Some(revision) {
        return Err("frozen slice evidence revision does not match the reviewed spec".into());
    }
    let mut omitted = frozen
        .get_mut("omitted")
        .map(|entries| serde_json::from_value::<Vec<OmittedFile>>(entries.take()))
        .transpose()
        .map_err(|e| format!("frozen slice evidence omissions: {e}"))?
        .unwrap_or_default();
    let entries = frozen
        .get_mut("files")
        .and_then(Value::as_array_mut)
        .ok_or("frozen slice evidence files missing")?;
    let mut files = Vec::new();
    for entry in entries {
        let path = entry["path"]
            .as_str()
            .ok_or("frozen slice evidence path missing")?
            .to_owned();
        let bytes = decode_bytes(entry)?;
        let provenance = entry["provenance"].take();
        #[cfg(test)]
        FROZEN_DIGESTS.with(|count| count.set(count.get() + 1));
        if provenance["sha256"] != sha256_hex(&bytes) {
            return Err(format!("frozen slice evidence is corrupt: {path}"));
        }
        let cap_omission =
            bytes.is_empty() && provenance["truncated"]["keptBytes"].as_u64() == Some(0);
        let file = FrozenFile {
            path,
            bytes,
            provenance,
        };
        if cap_omission {
            // Legacy rows stored omitted files as checked, zero-byte payloads.
            omitted.push(file.into());
        } else {
            files.push(file);
        }
    }
    Ok(Arc::new(FrozenReferences { files, omitted }))
}

// Retain the recent immutable inputs, not entire parsed documents, and bound
// both their count and the combined size of their serialized input.
const MAX_ENTRIES: usize = 8;
const MAX_INPUT_BYTES: usize = 64 * 1024 * 1024;

type DocumentKey = (i64, blake3::Hash);
type Decoded = Result<Arc<ReviewedDocument>, String>;

#[derive(Default)]
struct Cache {
    entries: VecDeque<(DocumentKey, usize, Decoded)>,
    input_bytes: usize,
}

impl prefrontal_core::held_memory::HeldBytes for Cache {
    /// The decoded documents hold the same text as the input they came from.
    fn held_bytes(&self, _: &mut prefrontal_core::held_memory::Meter) -> usize {
        self.input_bytes
    }
}

impl prefrontal_core::held_memory::Collection for Cache {
    fn entries(&self) -> usize {
        self.entries.len()
    }
}

impl Cache {
    fn get(&mut self, key: DocumentKey, raw: &str) -> Decoded {
        if let Some(position) = self
            .entries
            .iter()
            .position(|(cached, _, _)| *cached == key)
        {
            let entry = self.entries.remove(position).unwrap();
            let decoded = entry.2.clone();
            self.entries.push_back(entry);
            return decoded;
        }
        let decoded = decode(raw, key.0);
        while self.entries.len() >= MAX_ENTRIES || self.input_bytes + raw.len() > MAX_INPUT_BYTES {
            self.input_bytes -= self.entries.pop_front().unwrap().1;
        }
        self.input_bytes += raw.len();
        self.entries.push_back((key, raw.len(), decoded.clone()));
        decoded
    }
}

static CACHE: LazyLock<Mutex<Cache>> =
    LazyLock::new(|| prefrontal_core::held_memory::lazy("spec.reviewed_documents", &CACHE));

pub(super) fn load(raw: &str, revision: i64) -> Decoded {
    if raw.len() > MAX_INPUT_BYTES {
        return decode(raw, revision);
    }
    // The revision is checked independently of the exact document bytes, so
    // a replaced payload or a differently numbered round cannot reuse a hit.
    let key = (revision, blake3::hash(raw.as_bytes()));
    CACHE.lock().unwrap().get(key, raw)
}

fn decode(raw: &str, revision: i64) -> Decoded {
    #[cfg(test)]
    DOCUMENT_PARSES.with(|count| count.set(count.get() + 1));
    let document = serde_json::from_str(raw).map_err(|e| format!("slice spec document: {e}"))?;
    Ok(Arc::new(ReviewedDocument::from_value(document, revision)))
}

#[cfg(test)]
thread_local! {
    static DOCUMENT_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static FROZEN_DIGESTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn work_counts() -> (usize, usize) {
    (
        DOCUMENT_PARSES.with(std::cell::Cell::get),
        FROZEN_DIGESTS.with(std::cell::Cell::get),
    )
}
