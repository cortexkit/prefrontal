use prefrontal_core::write_ledger::with_store_label;

use super::*;
use crate::app_read_pages_tests::{migrated_store, print_plan};
use crate::write_ledger::IsolatedRegistry;

#[test]
fn registry_point_read_for_agent_details_uses_the_avatar_free_index() {
    let ledger = IsolatedRegistry::install();
    let store = migrated_store();
    assert!(store.is_agent_identity_cut());
    let github = serde_json::to_string(&GithubIdentity::UserToken {
        login: "fixture".into(),
        credential_ref: "keychain:fixture".into(),
        coauthor_line: None,
    })
    .unwrap();
    store
        .with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            tx.execute(
                "INSERT INTO agent_identity_replica_agent
           (agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,
            avatar_genome,github_identity_json,created_at_ms,updated_at_ms,generation,row_json)
         VALUES('head','Head',1,1,'fixture','[]','head','project',printf('%.*c',30500,'g'),?1,10,20,1,'{}')",
                [&github],
            )?;
            tx.commit()
        })
        .unwrap();

    let chill = || {
        store
            .with_read(|conn| conn.execute_batch("PRAGMA shrink_memory"))
            .unwrap()
    };
    let pages = |label| {
        ledger
            .registry
            .pending()
            .iter()
            .find(|row| row.domain == format!("store:{label}"))
            .map_or(0, |row| row.read_bytes / 4096)
    };
    let conn = store.open_scan_connection().unwrap().unwrap();
    print_plan(
        &conn,
        &format!("{SELECT_AGENT} WHERE agent_id=?1"),
        ["head"],
    );
    print_plan(&conn, read::LOAD_BOARD_AGENT_SQL, ["head"]);
    chill();
    let view = with_store_label("view.registry.point", || {
        store.with_read(|conn| load_agent(conn, "head"))
    })
    .unwrap()
    .unwrap();
    chill();
    let covered = with_store_label("covered.registry.point", || store.get_agent_row("head"))
        .unwrap()
        .unwrap();

    assert_eq!(view, covered);
    assert!(matches!(
        covered.github_identity,
        Some(GithubIdentity::UserToken { .. })
    ));
    let (before, after) = (
        pages("view.registry.point"),
        pages("covered.registry.point"),
    );
    assert!(
        before >= after + 2,
        "registry point cold pages: {before} -> {after}"
    );
    eprintln!("agent.details registry point: {before} -> {after} pages");
}
