use prefrontal_base::structured_output::tests::strict_subset_violations;
use prefrontal_core_store::SeatRecordInput;

use super::*;

mod fixture;
mod harvest;

use fixture::NOW;

fn claim(id: &str, statement: &str) -> Value {
    json!({
        "id": id, "statement": statement, "stance": "support", "target_claim_id": null,
        "confidence": 0.8, "evidence_refs": [], "contra_evidence_refs": [],
        "withdrawn": null, "reason": null,
    })
}

fn finding(id: Option<&str>, detail: &str) -> Value {
    json!({
        "id": id, "category": "coherence", "section": null, "blocking": true,
        "detail": detail, "question": null, "where": null,
        "withdrawn": null, "reason": null,
    })
}

fn withdrawal(mut item: Value, reason: &str) -> Value {
    let id = item["id"].take();
    for field in item.as_object_mut().unwrap().values_mut() {
        *field = Value::Null;
    }
    item["id"] = id;
    item["withdrawn"] = json!(true);
    item["reason"] = json!(reason);
    item
}

#[test]
fn tool_schemas_are_closed_required_and_nullable_except_id() {
    for (tool, item) in [
        (SeatRecordTool::Claim, claim("x", "statement")),
        (SeatRecordTool::Finding, finding(Some("x"), "detail")),
    ] {
        let declaration = seat_record_tool_declaration(tool);
        assert_eq!(declaration["name"], tool.tool_name());
        assert_eq!(declaration["module"], prefrontal_core::MODULE_ID);
        let schema = &declaration["input_schema"];
        assert_eq!(schema["additionalProperties"], false);
        let violations = strict_subset_violations(schema);
        assert!(violations.is_empty(), "{violations:?}");
        let validator = jsonschema::validator_for(schema).unwrap();
        assert!(validator.is_valid(&item), "{schema}");
        assert!(validator.is_valid(&withdrawal(item.clone(), "withdrawn")));
        let fields = item.as_object().unwrap();
        assert_eq!(
            schema["properties"].as_object().unwrap().len(),
            fields.len()
        );
        for field in fields.keys() {
            let mut absent = item.clone();
            absent.as_object_mut().unwrap().remove(field);
            assert!(!validator.is_valid(&absent), "{field} must be present");
            let mut null = item.clone();
            null[field] = Value::Null;
            assert_eq!(validator.is_valid(&null), field != "id", "{field}");
        }
    }
}

#[test]
fn record_strictly_checks_fields_without_stamping_or_defaulting() {
    for (tool, valid, field, invalid) in [
        (
            SeatRecordTool::Claim,
            claim("x", "statement"),
            "statement",
            Value::Null,
        ),
        (
            SeatRecordTool::Claim,
            claim("x", "statement"),
            "evidence_refs",
            json!(["E1", 1]),
        ),
        (
            SeatRecordTool::Claim,
            claim("x", "statement"),
            "confidence",
            json!(1.5),
        ),
        (
            SeatRecordTool::Finding,
            finding(Some("x"), "detail"),
            "blocking",
            Value::Null,
        ),
        (
            SeatRecordTool::Finding,
            finding(Some("x"), "detail"),
            "detail",
            json!(" "),
        ),
    ] {
        let mut item = valid;
        item[field] = invalid;
        assert_eq!(
            input::decode(tool, &item),
            Err(SeatRecordRefusal::ItemInvalid {
                field: field.into()
            })
        );
    }
    let mut missing = finding(Some("x"), "detail");
    missing.as_object_mut().unwrap().remove("detail");
    assert_eq!(
        input::decode(SeatRecordTool::Finding, &missing)
            .unwrap_err()
            .code(),
        "item_invalid"
    );
    assert_eq!(
        input::decode(SeatRecordTool::Finding, &finding(None, "detail"))
            .unwrap_err()
            .code(),
        "id_missing"
    );
    assert_eq!(
        input::decode(SeatRecordTool::Claim, &claim(" \t", "statement"))
            .unwrap_err()
            .code(),
        "id_missing"
    );

    let mut record = claim(" x ", "statement");
    record["reason"] = json!("not withdrawing");
    assert_eq!(
        input::decode(SeatRecordTool::Claim, &record)
            .unwrap_err()
            .code(),
        "reason_without_withdraw"
    );
    let mut withdraw = withdrawal(record, "  ");
    withdraw["confidence"] = json!("ignored on withdrawal");
    assert_eq!(
        input::decode(SeatRecordTool::Claim, &withdraw)
            .unwrap_err()
            .code(),
        "reason_missing"
    );
    withdraw["reason"] = json!("retracted");
    assert_eq!(
        input::decode(SeatRecordTool::Claim, &withdraw).unwrap(),
        SeatRecordInput::Withdraw {
            item_id: " x ".into(),
            reason: "retracted".into(),
        }
    );
}

#[test]
fn bounds_use_compact_stored_utf8_and_not_the_tool_input() {
    let (_scratch, store, attempt) = fixture::sent_seat(SeatRecordTool::Finding, true);
    let compact_empty =
        r#"{"id":"x","category":"coherence","detail":"","blocking":true,"section":null}"#;
    let bytes = 8192 - compact_empty.len();
    let detail = "é".repeat(bytes / 2) + &"x".repeat(bytes % 2);
    let exact = finding(Some("x"), &detail);
    assert!(serde_json::to_string(&exact).unwrap().len() > 8192);
    let record = |item: &Value, now| {
        record_seat_item(
            &store,
            &attempt.session_id,
            SeatRecordTool::Finding,
            item,
            NOW + now,
        )
        .unwrap()
    };
    assert_eq!(record(&exact, 8).unwrap().live_count, 1);
    let rows = || store.list_seat_record_items(&attempt.attempt_id).unwrap();
    assert_eq!(
        rows()[0].body_json,
        compact_empty.replace("\"detail\":\"\"", &format!("\"detail\":\"{detail}\""))
    );
    assert_eq!(rows()[0].body_json.len(), 8192);
    assert_eq!(
        record(&finding(Some("x"), &(detail + "x")), 9)
            .unwrap_err()
            .code(),
        "item_too_large"
    );
    assert_eq!(rows()[0].updated_at, NOW + 8);
    assert_eq!(
        record(&withdrawal(exact.clone(), &"é".repeat(512)), 10)
            .unwrap()
            .live_count,
        0
    );
    assert_eq!(
        record(&withdrawal(exact, &("é".repeat(512) + "x")), 11)
            .unwrap_err()
            .code(),
        "reason_too_large"
    );
    assert_eq!(rows()[0].updated_at, NOW + 10);
}
