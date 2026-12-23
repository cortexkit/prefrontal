#[test]
fn spec_seat_history_reads_only_prompt_inputs_on_one_reader() {
    let db = TestDb::new("spec-seat-history");
    let store = db.open();
    for campaign in ["this-campaign", "other-campaign"] {
        store.seed_spec_campaign(&input(campaign), 1).unwrap();
    }
    let wide = json!({"unused": "x".repeat(150_000)}).to_string();
    store.with_conn(|conn| {
        for (campaign, round, findings, accepted) in [
            ("this-campaign", 0, wide.as_str(), r#"{"design":"first"}"#),
            ("this-campaign", 1, wide.as_str(), r#"{"design":"second"}"#),
            ("this-campaign", 2, r#"[{"detail":"carry this"}]"#, wide.as_str()),
            ("this-campaign", 3, wide.as_str(), wide.as_str()),
            ("other-campaign", 0, wide.as_str(), wide.as_str()),
        ] {
            conn.execute(
                "INSERT INTO spec_round
                 (campaign_id, round, findings_json, accepted_sections_json, finding_counts_json, validation_json, aggregator_json, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?5, 1)",
                params![campaign, round, findings, accepted, wide],
            )?;
        }
        Ok(())
    }).unwrap();

    let writers = store.writer_access_call_count();
    let reads = store.connection_access_call_count();
    let history = store.spec_seat_history("this-campaign", 3).unwrap();
    assert_eq!(store.writer_access_call_count(), writers);
    assert_eq!(store.connection_access_call_count() - reads, 1);
    assert_eq!(history.earlier_accepted_sections, [r#"{"design":"first"}"#, r#"{"design":"second"}"#]);
    assert_eq!(history.previous_findings.as_deref(), Some(r#"[{"detail":"carry this"}]"#));

    let first = store.spec_seat_history("this-campaign", 0).unwrap();
    assert!(first.earlier_accepted_sections.is_empty());
    assert!(first.previous_findings.is_none());
    let gap = store.spec_seat_history("this-campaign", 5).unwrap();
    assert_eq!(gap.earlier_accepted_sections.len(), 4);
    assert!(gap.previous_findings.is_none());
}
