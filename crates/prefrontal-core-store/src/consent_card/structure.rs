use super::{ConsentRequest, Fact, Refusal};
use serde::{Deserialize, Deserializer, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Comparison {
    pub against: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub note: Option<String>,
    pub rows: Vec<ComparisonRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ComparisonRow {
    pub label: String,
    pub change: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub before: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub after: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Capabilities {
    pub rows: Vec<Fact>,
}

// Missing optional members are omitted; an explicit null is not an absent member.
pub(super) fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

pub(super) fn validate(request: &ConsentRequest) -> Result<(), Refusal> {
    let text = |value: &str, max: usize, newline: bool| {
        !value.is_empty()
            && value.len() <= max
            && value
                .chars()
                .all(|c| !c.is_control() || (newline && c == '\n'))
    };
    let valid = request.warnings.as_ref().is_none_or(|items| {
        (1..=4).contains(&items.len()) && items.iter().all(|item| text(item, 300, false))
    }) && request.comparison.as_ref().is_none_or(|comparison| {
        text(&comparison.against, 120, false)
            && comparison
                .note
                .as_ref()
                .is_none_or(|note| text(note, 1200, true))
            && (1..=24).contains(&comparison.rows.len())
            && comparison.rows.iter().all(|row| {
                text(&row.label, 64, false)
                    && text(&row.change, 32, false)
                    && row
                        .change
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b == b'_')
                    && row.before.as_ref().is_none_or(|v| text(v, 1200, true))
                    && row.after.as_ref().is_none_or(|v| text(v, 1200, true))
                    && match row.change.as_str() {
                        "changed" => row.after.is_some(),
                        "added" => row.after.is_some() && row.before.is_none(),
                        "removed" => row.before.is_some() && row.after.is_none(),
                        _ => row.before.is_some() || row.after.is_some(),
                    }
            })
    }) && request.capabilities.as_ref().is_none_or(|capabilities| {
        (1..=24).contains(&capabilities.rows.len())
            && capabilities
                .rows
                .iter()
                .all(|row| text(&row.label, 64, false) && text(&row.value, 1200, true))
    });
    if valid {
        Ok(())
    } else {
        Err(Refusal::new(
            "elicitation_invalid_request",
            "invalid structured flow-card content",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn sample(name: &str) -> Value {
        serde_json::from_str(match name {
            "update" => {
                include_str!("../../../../test-vectors/flow-card-structure-v1/update-request.json")
            }
            _ => {
                include_str!("../../../../test-vectors/flow-card-structure-v1/install-request.json")
            }
        })
        .unwrap()
    }

    fn valid(body: Value) -> bool {
        serde_json::from_value::<ConsentRequest>(body).is_ok_and(|r| validate(&r).is_ok())
    }

    #[test]
    fn pinned_structured_requests_roundtrip_without_changing_members() {
        for name in ["update", "install"] {
            let body = sample(name);
            let request: ConsentRequest = serde_json::from_value(body.clone()).unwrap();
            validate(&request).unwrap();
            let encoded = serde_json::to_value(request).unwrap();
            for key in ["warnings", "comparison", "capabilities"] {
                assert_eq!(encoded.get(key), body.get(key));
            }
        }
    }

    #[test]
    fn structured_contract_rejects_null_unknown_fields_and_bad_row_shapes() {
        for key in ["warnings", "comparison", "capabilities"] {
            let mut body = sample("install");
            body[key] = Value::Null;
            assert!(!valid(body), "{key}");
        }
        for row in [
            json!({"label":"x","change":"added","after":"a","before":"b"}),
            json!({"label":"x","change":"removed","after":"a","before":"b"}),
            json!({"label":"x","change":"changed","before":"b"}),
            json!({"label":"x","change":"changed","after":null}),
            json!({"label":"x","change":"changed","after":"a","extra":true}),
            json!({"label":"x","change":"Changed","after":"a"}),
            json!({"label":"x","change":"future"}),
        ] {
            let mut body = sample("update");
            body["comparison"]["rows"] = json!([row]);
            assert!(!valid(body));
        }
        let mut body = sample("update");
        body["comparison"]["rows"] = json!([{"label":"x","change":"future_kind","after":"a"}]);
        assert!(valid(body));
    }

    #[test]
    fn structured_contract_enforces_bytes_counts_and_control_rules() {
        let mut body = sample("update");
        for value in [
            json!([]),
            json!(["a", "b", "c", "d", "e"]),
            json!(["界".repeat(101)]),
            json!([""]),
        ] {
            body["warnings"] = value;
            assert!(!valid(body.clone()));
        }
        body["warnings"] = json!(["界".repeat(100)]);
        assert!(valid(body.clone()));
        for (field, max) in [("against", 120), ("note", 1200)] {
            let mut body = sample("update");
            body["comparison"][field] = json!("é".repeat(max / 2 + 1));
            assert!(!valid(body));
        }
        for count in [0, 25] {
            let mut body = sample("update");
            body["comparison"]["rows"] = json!(vec![
                json!({"label":"x","change":"added","after":"a"});
                count
            ]);
            assert!(!valid(body));
            let mut body = sample("install");
            body["capabilities"]["rows"] = json!(vec![json!({"label":"x","value":"a"}); count]);
            assert!(!valid(body));
        }
        for code in (0..=0x9f)
            .filter_map(char::from_u32)
            .filter(|c| c.is_control())
        {
            for pointer in [
                "/warnings/0",
                "/comparison/against",
                "/comparison/rows/0/label",
                "/comparison/rows/0/change",
            ] {
                let mut body = sample("update");
                *body.pointer_mut(pointer).unwrap() = json!(format!("x{code}"));
                assert!(!valid(body), "{pointer} {code:?}");
            }
            for pointer in [
                "/comparison/note",
                "/comparison/rows/0/before",
                "/comparison/rows/0/after",
            ] {
                let mut body = sample("update");
                *body.pointer_mut(pointer).unwrap() = json!(format!("x{code}"));
                assert_eq!(valid(body), code == '\n', "{pointer} {code:?}");
            }
            let mut body = sample("install");
            body["capabilities"]["rows"][0]["value"] = json!(format!("x{code}"));
            assert_eq!(valid(body), code == '\n');
        }
        for (key, max) in [("label", 64), ("before", 1200), ("after", 1200)] {
            let mut body = sample("update");
            body["comparison"]["rows"][0][key] = json!("é".repeat(max / 2 + 1));
            assert!(!valid(body));
        }
    }
}
