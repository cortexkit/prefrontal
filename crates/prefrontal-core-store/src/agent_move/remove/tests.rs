use std::cell::Cell;

use super::*;
use crate::statement_count::counted;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

thread_local! {
    /// How often this thread read what every question, inbox item and review names.
    pub(in crate::agent_move) static REFERENCE_READS: Cell<usize> = const { Cell::new(0) };
}

fn artifact_id(number: usize) -> String {
    format!("art_{number:016x}")
}

/// Questions and reviews are kept for good, so a release may not run a statement for
/// each of them while it holds the writer.
#[test]
fn every_kind_of_reference_is_found_in_a_fixed_number_of_statements() {
    let dir = ScratchDir::new("artifact-references");
    let store = open_migrated_for_tests(&dev_descriptor(
        "artifact-references",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    store
        .with_conn(|c| {
            for number in 1..=9 {
                c.execute(
                    "INSERT INTO artifact(artifact_id,owner_agent_id,title,mime,kind,sealed,url,created_at)
                     VALUES(?1,'owner','Link','text/plain','link',1,'https://example.com',1)",
                    [artifact_id(number)],
                )?;
            }
            let pointer = |number| {
                serde_json::json!([{"artifactId":artifact_id(number),"title":"Link","mime":"text/plain","kind":"link","url":"https://example.com","sealed":true}])
                    .to_string()
            };
            let ask = "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,
                           attachments_json,thread_json,answer_artifact_ids_json)
                       VALUES(?1,'user','session','?',1,?2,?3,?4)";
            let none = Option::<String>::None;
            c.execute(ask, params!["attached", pointer(1), none, none])?;
            c.execute(
                ask,
                params![
                    "threaded",
                    "[]",
                    serde_json::json!([{"who":"user","text":"See this","atMs":1,"artifactIds":[artifact_id(2)]}])
                        .to_string(),
                    none
                ],
            )?;
            c.execute(
                ask,
                params!["answered", none, none, serde_json::json!([artifact_id(3)]).to_string()],
            )?;
            c.execute(ask, params!["linked", none, none, none])?;
            c.execute(
                "INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES('linked',0,?1)",
                [artifact_id(4)],
            )?;
            c.execute(
                "INSERT INTO ask_artifact_replacement(request_id,replaced_artifact_id,replacing_artifact_id,revision)
                 VALUES('linked',?1,?2,1)",
                [artifact_id(5), artifact_id(6)],
            )?;
            c.execute(
                "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                     source_json,idempotency_key,notice_json,attention,deliver_after_ms,created_at_ms,state,terminal_at_ms)
                 VALUES('ii','core','test','head','other','test',?1,'key','{}','ride',0,0,'landed',1)",
                [serde_json::json!({"file_parts":[{"artifact_id":artifact_id(7)}]}).to_string()],
            )?;
            c.execute(
                "INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,created_at_ms,updated_at_ms)
                 VALUES('review','other','agent','diff','{}',1,1)",
                [],
            )?;
            c.execute(
                "INSERT INTO review_round(review_id,number,version,sender_kind,snapshot_artifact_id,created_at_ms)
                 VALUES('review',1,'v','agent',?1,1)",
                [artifact_id(8)],
            )?;
            c.execute(
                "INSERT INTO review_note(review_id,note_id,seq,round,author_kind,kind,text,attachments_json,created_at_ms)
                 VALUES('review','note',1,1,'agent','comment','Look',?1,1)",
                [serde_json::json!([artifact_id(9)]).to_string()],
            )?;

            let expected: BTreeSet<_> = (1..=9).map(artifact_id).collect();
            let (refs, short) = counted(c, || artifact_references(c));
            assert_eq!(refs?, expected);
            c.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<200)
                 INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
                 SELECT 'old_'||i,'user','session','?',1 FROM n;
                 WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<200)
                 INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,created_at_ms,updated_at_ms)
                 SELECT 'old_'||i,'other','agent','diff','{}',1,1 FROM n;",
            )?;
            let (refs, long) = counted(c, || artifact_references(c));
            assert_eq!(refs?, expected);
            assert_eq!(long, short, "older questions or reviews added statements");

            // It may name the very file that a release would delete.
            c.execute(
                "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,thread_json)
                 VALUES('damaged','user','session','?',1,'')",
                [],
            )?;
            assert!(artifact_references(c).is_err());
            Ok(())
        })
        .unwrap();
}
