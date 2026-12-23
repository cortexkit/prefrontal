//! Deterministic content rows for app-watch handler tests and wire samples.

use rusqlite::params;

use crate::{AlfonsoCoreStore, CoreStoreError};

pub const AGENT: &str = "agent_aaaaaaaa";
pub const OTHER_AGENT: &str = "agent_bbbbbbbb";

pub fn seed(store: &AlfonsoCoreStore) -> Result<(), CoreStoreError> {
    let machine = store
        .ensure_local_machine_binding()
        .map_err(|e| CoreStoreError::new(e.to_string()))?;
    store.with_board_write_for_test(|c| {
        c.execute("INSERT INTO agent_placement(project_id,workspace_id,roots_json) VALUES('watch-project','watch-workspace','[\"/fixture/project\"]')", [])?;
        for (agent, session) in [(AGENT, "watch-agent"), (OTHER_AGENT, "watch-other-agent")] {
            c.execute("INSERT INTO agent(agent_id, name, tag, role, project_id, workspace_id, residence_machine_id, residence_harness, residence_address_json, residence_epoch, residence_state, created_at_ms, updated_at_ms)
                VALUES(?1,?1,'fixture','hiree','watch-project','watch-workspace',?2,'opencode',?3,0,'live',100,100)",
                params![agent,machine.machine_id,serde_json::json!({"server":"local","session":session,"version":1}).to_string()])?;
        }
        Ok(())
    })
}

pub fn insert(
    store: &AlfonsoCoreStore,
    n: usize,
    agent: &str,
    title: &str,
) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        let artifact = format!("art_{n:016x}");
        let review = format!("rev_watch_{n}");
        c.execute("INSERT INTO artifact(artifact_id,owner_agent_id,project_id,title,mime,kind,sealed,url,created_at) VALUES(?1,?2,'watch-project',?3,'text/html','link',1,'https://example.com/document',100)", params![artifact,agent,title])?;
        c.execute("INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,created_at_ms,updated_at_ms) VALUES(?1,?2,'user','artifact',?3,100,100)", params![review,agent,serde_json::json!({"kind":"artifact","artifact":artifact}).to_string()])?;
        c.execute("INSERT INTO review_round(review_id,number,version,sender_kind,created_at_ms) VALUES(?1,1,'fixture','user',100)", [&review])?;
        c.execute("INSERT INTO review_note(review_id,note_id,seq,round,author_kind,kind,text,created_at_ms) VALUES(?1,'n1',1,1,'user','comment','Check the heading',100)", [&review])?;
        Ok(())
    })
}

pub fn rename(store: &AlfonsoCoreStore, n: usize, title: &str) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        c.execute(
            "UPDATE artifact SET title=?2 WHERE artifact_id=?1",
            params![format!("art_{n:016x}"), title],
        )?;
        Ok(())
    })
}

pub fn remove_artifact(store: &AlfonsoCoreStore, n: usize) -> Result<(), CoreStoreError> {
    store.with_board_write_for_test(|c| {
        c.execute(
            "DELETE FROM artifact WHERE artifact_id=?1",
            [format!("art_{n:016x}")],
        )?;
        Ok(())
    })
}
