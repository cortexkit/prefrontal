use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use super::types::EvidenceRecord;
use crate::evidence::types::EvidenceUnit;

fn canonical_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<_> = map.keys().collect();
            keys.sort();
            let mut out = Map::new();
            for key in keys {
                out.insert(key.clone(), canonical_value(&map[key]));
            }
            Value::Object(out)
        }
        Value::Array(values) => Value::Array(values.iter().map(canonical_value).collect()),
        other => other.clone(),
    }
}

pub fn canonical_json_bytes(value: &Value) -> Vec<u8> {
    let mut output = String::new();
    write_canonical_json(&mut output, value);
    output.into_bytes()
}

fn write_canonical_json(output: &mut String, value: &Value) {
    match value {
        Value::Null => output.push_str("null"),
        Value::Bool(true) => output.push_str("true"),
        Value::Bool(false) => output.push_str("false"),
        Value::Number(number) => write_canonical_number(output, number),
        Value::String(text) => output
            .push_str(&serde_json::to_string(text).expect("JSON string serialization cannot fail")),
        Value::Array(values) => {
            output.push('[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                write_canonical_json(output, value);
            }
            output.push(']');
        }
        Value::Object(map) => {
            let mut keys = map.keys().collect::<Vec<_>>();
            keys.sort();
            output.push('{');
            for (index, key) in keys.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                output.push_str(
                    &serde_json::to_string(key).expect("JSON object keys are valid strings"),
                );
                output.push(':');
                write_canonical_json(output, &map[*key]);
            }
            output.push('}');
        }
    }
}

fn write_canonical_number(output: &mut String, number: &serde_json::Number) {
    // Integers round-trip exactly through their decimal spelling.
    if number.is_i64() || number.is_u64() {
        output.push_str(&number.to_string());
        return;
    }
    // Floats normalize through the f64 VALUE, not the spelling: shortest-round-trip
    // formatting (Ryu) guarantees parse(format(f)) == f, so formatting the parsed
    // value once is idempotent by construction. Spelling-chasing (reparse until the
    // string stabilizes) is not: an over-precise spelling can parse to an adjacent
    // f64 whose stable spelling differs, which broke digest verification on live
    // partition assessments.
    let value = number
        .as_f64()
        .expect("a non-integer JSON number is an f64");
    let normalized = serde_json::Number::from_f64(value).expect("a parsed JSON float is finite");
    output.push_str(&normalized.to_string());
}

fn text(value: &Value, names: &[&str]) -> String {
    names
        .iter()
        .find_map(|name| value.get(*name))
        .map(|v| match v {
            Value::String(s) => s.clone(),
            other => String::from_utf8_lossy(&canonical_json_bytes(other)).into_owned(),
        })
        .unwrap_or_default()
}

/// Computes the kind-specific source fingerprint, not the identity of the complete unit.
pub fn evidence_source_fingerprint(unit: &Value) -> Result<String, String> {
    let kind = text(unit, &["kind"]);
    if kind.is_empty() {
        return Err("evidence unit has no kind".into());
    }
    let source = unit
        .get("source")
        .ok_or_else(|| "evidence unit has no source".to_string())?;
    let tool = text(source, &["tool"]);
    let args = source.get("args").cloned().unwrap_or(Value::Null);
    let locator = match kind.as_str() {
        "include" | "image_include" => {
            format!("{}:{}", text(unit, &["path"]), text(unit, &["sha256"]))
        }
        "snippet" => format!(
            "{}:{}-{}",
            text(unit, &["path"]),
            text(unit, &["startLine"]),
            text(unit, &["endLine"])
        ),
        "signature" => format!(
            "{}:{}",
            text(unit, &["path"]),
            text(unit, &["symbol", "name"])
        ),
        "relation" => format!(
            "{}:{}:{}",
            text(unit, &["from"]),
            text(unit, &["edge"]),
            text(unit, &["to"])
        ),
        "search_trace" => format!("{}:{}", text(unit, &["query"]), text(unit, &["lane"])),
        "git_fact" => format!(
            "{}:{}",
            text(unit, &["fact", "factKind"]),
            text(unit, &["ref", "reference"])
        ),
        "omission" => {
            serde_json::json!([unit.get("what"), unit.get("why"), unit.get("detail")]).to_string()
        }
        "interpretation" => text(unit, &["requestAsUnderstood"]),
        _ => return Err(format!("unsupported evidence kind {kind}")),
    };
    let normalized = Value::Array(vec![
        Value::String(kind),
        Value::String(tool),
        canonical_value(&args),
        Value::String(locator),
    ]);
    let digest = Sha256::digest(canonical_json_bytes(&normalized));
    Ok(format!("{digest:x}"))
}

pub fn payload_digest(payload: &str) -> Result<String, String> {
    let value: Value = serde_json::from_str(payload).map_err(|e| e.to_string())?;
    let digest = Sha256::digest(canonical_json_bytes(&value));
    Ok(format!("{digest:x}"))
}

pub fn evidence_record_to_unit(record: &EvidenceRecord) -> Result<EvidenceUnit, String> {
    let unit: EvidenceUnit = serde_json::from_str(&record.unit_json)
        .map_err(|error| format!("invalid Evidence IR for {}: {error}", record.unit_id))?;
    if unit.id != record.unit_id {
        return Err(format!(
            "Evidence IR id mismatch: row {} contains {}",
            record.unit_id, unit.id
        ));
    }
    if unit.kind() != record.kind {
        return Err(format!(
            "Evidence IR kind mismatch for {}: row {} contains {}",
            record.unit_id,
            record.kind,
            unit.kind()
        ));
    }
    Ok(unit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn canonical_numbers_stabilize_serde_parse_drift() {
        // The float_roundtrip feature makes serde_json parse every spelling to its
        // exact nearest f64, so parse-then-serialize is spelling-stable even for an
        // extreme exponent, which the default fast-float parser can reparse to an
        // adjacent f64 and so to another digest.
        let value = json!({"jaccard": 2.3636755148262334e201_f64});
        let before = serde_json::to_string(&value).unwrap();
        let reparsed: Value = serde_json::from_str(&before).unwrap();
        let after = serde_json::to_string(&reparsed).unwrap();
        assert_eq!(before, after);

        let canonical = canonical_json_bytes(&value);
        let reparsed: Value = serde_json::from_slice(&canonical).unwrap();
        assert_eq!(canonical_json_bytes(&reparsed), canonical);
    }

    #[test]
    fn fingerprint_is_kind_specific_and_json_order_stable() {
        let a = json!({"kind":"snippet","path":"a.rs","startLine":1,"endLine":2,"source":{"tool":"read","args":{"b":2,"a":1}}});
        let b = json!({"source":{"args":{"a":1,"b":2},"tool":"read"},"endLine":2,"startLine":1,"path":"a.rs","kind":"snippet"});
        let signature = json!({"kind":"signature","path":"a.rs","symbol":"x","source":{"tool":"read","args":{"a":1,"b":2}}});
        assert_eq!(
            evidence_source_fingerprint(&a),
            evidence_source_fingerprint(&b)
        );
        assert_ne!(
            evidence_source_fingerprint(&a),
            evidence_source_fingerprint(&signature)
        );
        let include = json!({
            "kind": "include",
            "path": "docs/rulings.md",
            "sha256": "abc",
            "source": {"tool": "evidence.include", "args": {"path": "docs/rulings.md"}}
        });
        assert!(evidence_source_fingerprint(&include).is_ok());
        let unknown = json!({
            "kind": "future_kind",
            "source": {"tool": "future", "args": {}}
        });
        assert_eq!(
            evidence_source_fingerprint(&unknown).unwrap_err(),
            "unsupported evidence kind future_kind"
        );
    }

    #[test]
    fn fingerprint_uses_serialized_locators() {
        let snippet = json!({
            "kind": "snippet", "path": "a.rs", "startLine": 1, "endLine": 2,
            "source": {"tool": "read", "args": {"path": "a.rs"}}
        });
        let omission = json!({
            "kind": "omission", "what": "a.rs", "why": "budget", "detail": "not included",
            "source": {"tool": "gather.context", "args": {}}
        });
        let interpretation = json!({
            "kind": "interpretation", "requestAsUnderstood": "Review a.rs",
            "source": {"tool": "gather.context", "args": {}}
        });
        for (original, field, changed) in [
            (&snippet, "startLine", json!(2)),
            (&snippet, "endLine", json!(3)),
            (&omission, "what", json!("b.rs")),
            (&omission, "why", json!("depth_limit")),
            (&omission, "detail", json!("not read")),
            (&interpretation, "requestAsUnderstood", json!("Review b.rs")),
        ] {
            let mut other = original.clone();
            other[field] = changed;
            assert_ne!(
                evidence_source_fingerprint(original).unwrap(),
                evidence_source_fingerprint(&other).unwrap(),
                "{field} must distinguish units with the same source"
            );
        }
    }
}

#[cfg(test)]
mod record_adapter_tests {
    use super::*;
    use serde_json::json;

    fn record(unit_json: String) -> EvidenceRecord {
        EvidenceRecord {
            consult_id: "ct".to_string(),
            unit_id: "ev-1".to_string(),
            unit_seq: 1,
            kind: "snippet".to_string(),
            unit_json,
            superseded_by: None,
            producer_key: "gather".to_string(),
            source_fingerprint: "fp".to_string(),
            created_at: 1,
        }
    }

    #[test]
    fn evidence_record_adapter_checks_ir_identity_and_kind() {
        let value = json!({
            "id": "ev-1",
            "kind": "snippet",
            "path": "src/lib.rs",
            "lang": "rust",
            "startLine": 1,
            "endLine": 1,
            "contentSha256": "sha",
            "text": "line\n",
            "source": {"tool": "read", "args": {"filePath": "src/lib.rs"}},
            "gatheredAtGitHead": "head"
        });
        assert_eq!(
            evidence_record_to_unit(&record(value.to_string()))
                .unwrap()
                .id,
            "ev-1"
        );

        let mut wrong_id = value.clone();
        wrong_id["id"] = json!("ev-2");
        assert!(evidence_record_to_unit(&record(wrong_id.to_string()))
            .unwrap_err()
            .contains("id mismatch"));
        let mut wrong_kind = value;
        wrong_kind["kind"] = json!("signature");
        assert!(evidence_record_to_unit(&record(wrong_kind.to_string())).is_err());
    }
}
