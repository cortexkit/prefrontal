fn follow_up_fixture(label: &str) -> Fixture {
    let fixture = Fixture::new(label);
    fixture.add_head("agent_owner", "pj-a", "ses_owner");
    fixture.store().with_conn(|connection| {
        connection.execute("INSERT INTO consult
            (consult_id,consult_kind,consult_role,caller_kind,caller_session,caller_directory,prompt_json,
             resolved_scope_json,roster_json,selection_mode,available_models_json,exclude_route_keys_json,
             subscription_keys_json,caller_provider_id,phase,phase_epoch,round,created_at,updated_at,
             caller_origin_dir,caller_project_id,caller_project_id_provisional)
            VALUES('consult-read','verdict','standalone','primary','ses_owner','/caller','{}','{}','[]','roster',
             '[]','[]','[]','provider-test','classify',0,-1,1,1,'/caller','pj-consult',0)", [])?;
        Ok(())
    }).unwrap();
    fixture
}

#[test]
fn consult_follow_up_scope_reuses_exact_root_and_ends_with_consult() {
    let mut fixture = follow_up_fixture("consult-follow-up");
    let first = fixture.store().register_consult_follow_up_scope_at("consult-read", "/evidence/overlay", 10).unwrap().unwrap();
    assert_eq!(first.kind, SessionScopeKind::Worker);
    assert_eq!(first.harness, ScopeHarness::Broca);
    assert_eq!(first.parent.as_ref().unwrap().scope_ref, fixture.head("agent_owner").scope_ref);
    assert_eq!(fixture.store().session_scope_workdir(&first.scope_ref).unwrap().as_deref(), Some("/evidence/overlay"));
    assert_eq!(fixture.store().consult_follow_up_scope_location(&first.scope_ref).unwrap(), Some(("/evidence/overlay".into(), Some("pj-consult".into()))));
    assert_eq!(fixture.store().register_consult_follow_up_scope_at("consult-read", "/evidence/overlay", 11).unwrap().unwrap(), first);
    let other = fixture.store().register_consult_follow_up_scope_at("consult-read", "/evidence/include-origin", 12).unwrap().unwrap();
    assert_ne!(other.scope_ref, first.scope_ref);
    fixture.reopen();
    assert_eq!(fixture.store().register_consult_follow_up_scope_at("consult-read", "/evidence/overlay", 15).unwrap().unwrap(), first);
    fixture.store().with_conn(|connection| {
        connection.execute("UPDATE consult SET phase='failed',updated_at=20 WHERE consult_id='consult-read'", [])?;
        Ok(())
    }).unwrap();
    for row in [first, other] {
        assert_eq!(fixture.store().session_scope_for_ref(&row.scope_ref).unwrap().unwrap().removed_at, Some(20));
    }
    assert!(fixture.store().register_consult_follow_up_scope_at("consult-read", "/evidence/overlay", 21).unwrap().is_none());
}

#[test]
fn consult_follow_up_scope_boot_recovery_withdraws_terminal_leftovers() {
    let mut fixture = follow_up_fixture("consult-follow-up-recovery");
    let row = fixture.store().register_consult_follow_up_scope_at("consult-read", "/evidence/frozen", 10).unwrap().unwrap();
    fixture.store().with_conn(|connection| {
        connection.execute_batch("DROP TRIGGER session_scope_consult_read_ended;
            UPDATE consult SET phase='done',updated_at=20 WHERE consult_id='consult-read';")?;
        Ok(())
    }).unwrap();
    fixture.reopen();
    assert_eq!(fixture.store().recover_terminal_consult_follow_up_scopes(30).unwrap(), 1);
    assert_eq!(fixture.store().session_scope_for_ref(&row.scope_ref).unwrap().unwrap().removed_at, Some(30));
    assert_eq!(fixture.store().recover_terminal_consult_follow_up_scopes(31).unwrap(), 0);
}
