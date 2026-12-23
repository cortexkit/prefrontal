use super::*;

fn store(cut: bool) -> AlfonsoCoreStore {
    let scratch = crate::ScratchDir::new("persona-flow-due");
    let descriptor = crate::dev_descriptor(
        "persona-flow-due",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = if cut {
        crate::open_cut_migrated_for_tests(&descriptor)
    } else {
        crate::open_migrated_for_tests(&descriptor)
    }
    .unwrap()
    .with_test_scratch(scratch);
    store.with_board_write_for_test(|c| {
        if cut {
            c.execute_batch("INSERT INTO agent_identity_replica_agent
                (agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
                VALUES('owner','owner',1,1,'owner','[]','head','project',1,1,1,'{}');")?;
        } else {
            c.execute_batch("INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms)
                VALUES('owner','owner','owner','head','project',1,1);")?;
        }
        c.execute_batch(r#"
            INSERT INTO persona_source_content VALUES('bundle','{}');
            INSERT INTO persona_source_revision VALUES('revision','head',
                '{"manifest":{"flows":[{"package":"sample","version":1,"instance":{}}]}}','bundle',1);
            INSERT INTO persona_activation_event VALUES('activation','operator','operator','agent:owner',1,'test');
            INSERT INTO persona_active_revision VALUES('agent:owner','head','revision','activation',1);
            INSERT INTO flow_package(package,version,code_hash,manifest_json,registered_at_ms,approval_state)
                VALUES('sample',1,'0000000000000000000000000000000000000000000000000000000000000000','{}',1,'approved');
            INSERT INTO persona_flow_binding VALUES('owner','sample',1,'project','{}','flow',101,1);
        "#)
    }).unwrap();
    store
}

fn change(store: &AlfonsoCoreStore, sql: &str) {
    store
        .with_board_write_for_test(|c| c.execute_batch(sql))
        .unwrap();
}

#[test]
fn due_results_match_on_legacy_and_replica() {
    for cut in [false, true] {
        let store = store(cut);
        let owner = if cut {
            "agent_identity_replica_agent"
        } else {
            "agent"
        };
        let due = |expected, label| {
            assert_eq!(
                store.persona_flow_bindings_due(100).unwrap(),
                expected,
                "{label}, cut={cut}"
            )
        };
        due(false, "fresh");
        change(&store, "UPDATE persona_flow_binding SET expires_at_ms=100");
        due(true, "expiry boundary");
        change(
            &store,
            "UPDATE persona_flow_binding SET expires_at_ms=101, version=2",
        );
        due(true, "wrong version");
        change(
            &store,
            "UPDATE persona_flow_binding SET version=1, project_id='old'",
        );
        due(true, "moved owner");
        change(
            &store,
            "UPDATE persona_flow_binding SET project_id='project'",
        );
        change(&store, &format!("UPDATE {owner} SET terminal_reason='deleted',terminal_at_ms=1 WHERE agent_id='owner'"));
        due(true, "terminal owner");
        change(&store, &format!("UPDATE {owner} SET terminal_reason=NULL,terminal_at_ms=NULL WHERE agent_id='owner'"));
        change(&store, "DELETE FROM persona_flow_binding");
        due(true, "missing binding, approved declaration");
        change(
            &store,
            "INSERT INTO persona_flow_version_refusal VALUES('sample',1,'declined')",
        );
        due(false, "declined declaration");
        change(&store, "DELETE FROM persona_flow_version_refusal; INSERT INTO persona_flow_binding VALUES('owner','sample',1,'project','{}','flow',101,1)");
        change(
            &store,
            &format!("DELETE FROM {owner} WHERE agent_id='owner'"),
        );
        due(true, "missing owner");
    }
}

#[test]
fn due_falls_back_when_cover_is_missing() {
    let store = store(true);
    change(
        &store,
        "DROP INDEX replica_agent_list_cover; DELETE FROM persona_flow_binding",
    );
    assert!(store.persona_flow_bindings_due(100).unwrap());
}
