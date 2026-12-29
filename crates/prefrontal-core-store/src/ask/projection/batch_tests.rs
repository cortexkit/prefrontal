use super::*;
use crate::app_read_pages_tests::migrated_store;
use serde_json::json;

#[test]
fn batched_ask_projection_matches_keyed_reads_and_seeks_associations() {
    let store = migrated_store();
    store.with_conn(|conn| conn.execute_batch(
        "BEGIN;
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at,deliver)
             VALUES ('form','user','session','Old title',1,'desktop'),
                    ('plain','user','session','Plain?',2,NULL);
         UPDATE ask_requests SET revision=3,updated_at=4,revision_deliver_revision=3,
           revision_deliver='none',form_title='Latest title',form_round=2,form_rounds_json='[]',
           answer_source='desktop_app',owner_seen_at_ms=5,answer_artifact_ids_json='[\"art_0000000000000002\"]'
           WHERE request_id='form';
         INSERT INTO artifact(artifact_id,owner_agent_id,title,mime,kind,sealed,url,created_at)
             VALUES ('art_0000000000000001','owner','First','text/plain','link',1,'https://example.com/1',1),
                    ('art_0000000000000002','owner','Last','text/plain','link',1,'https://example.com/2',1),
                    ('art_0000000000000003','owner','Removed','text/plain','link',1,'https://example.com/3',1);
         INSERT INTO ask_artifact(request_id,ordinal,artifact_id,is_current,current_ordinal)
             VALUES ('form',0,'art_0000000000000002',1,1),('form',1,'art_0000000000000001',1,0),
                    ('form',2,'art_0000000000000003',0,NULL);
         INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,
                            ask_request_id,created_at_ms,updated_at_ms)
             VALUES('review-form','owner','user','artifact','{}','form',1,1);
         COMMIT;"
    )).unwrap();

    store
        .with_read(|conn| {
            let asks =
                ["plain", "form"].map(|id| crate::ask::ask_by_id_in(conn, id).unwrap().unwrap());
            let keyed = asks
                .iter()
                .map(|ask| {
                    let mut row = serde_json::to_value(ask).unwrap();
                    row["answerPhotos"] = json!(true);
                    let deliver: Option<String> = conn
                        .query_row(
                            "SELECT deliver FROM ask_requests WHERE request_id=?1",
                            [&ask.request_id],
                            |row| row.get(0),
                        )
                        .unwrap();
                    if let Some(deliver) = deliver {
                        row["deliver"] = json!(deliver);
                    }
                    crate::ask::add_ask_extras_to_projection(conn, ask, &mut row).unwrap();
                    if ask.request_id == "form" {
                        row["answerSource"] = json!("desktop_app");
                        row["ownerSeenAtMs"] = json!(5);
                        row["review"] = json!(crate::reviews::review_id_for_ask(conn, "form")
                            .unwrap()
                            .unwrap());
                        row["reviews"] =
                            json!([{"id":"review-form", "openNotes":0, "agentReplies":0}]);
                    }
                    row
                })
                .collect::<Vec<_>>();
            let batch = ask_wire_projections_in(conn, &asks, true)?;
            assert_eq!(
                serde_json::to_string(&batch).unwrap(),
                serde_json::to_string(&keyed).unwrap()
            );
            assert_eq!(
                batch[1]["attachments"][0]["artifactId"],
                "art_0000000000000001"
            );
            assert_eq!(
                batch[1]["attachments"][1]["artifactId"],
                "art_0000000000000002"
            );
            assert_eq!(batch[1]["attachments"].as_array().unwrap().len(), 2);

            let plan = |sql: &str| {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map([r#"["plain","form"]"#], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            };
            let metadata_plan = plan(&metadata_sql())?;
            assert!(
                metadata_plan
                    .iter()
                    .any(|entry| entry.starts_with("SEARCH a USING")
                        && entry.contains("(request_id=?)")),
                "{metadata_plan:?}"
            );
            assert!(
                metadata_plan
                    .iter()
                    .any(|entry| entry.starts_with("SEARCH review USING")
                        && entry.contains("(ask_request_id=?)")),
                "{metadata_plan:?}"
            );
            let artifact_plan = plan(ARTIFACT_LINKS_SQL)?;
            assert!(
                artifact_plan
                    .iter()
                    .any(|entry| entry.starts_with("SEARCH ask_artifact USING")
                        && entry.contains("(request_id=?)")),
                "{artifact_plan:?}"
            );
            let review_plan = plan(&review_news::summaries_sql())?;
            assert!(
                review_plan
                    .iter()
                    .any(|entry| entry.starts_with("SEARCH r USING INDEX review_by_linked_ask")),
                "{review_plan:?}"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn ask_review_news_projection_caps_reviews_and_reads_older_attachment_links() {
    let store = migrated_store();
    store.with_conn(|conn| conn.execute_batch(
        "BEGIN;
          INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,question,asked_at)
              VALUES ('ask','user','session','Continue?',1);
          WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<11)
          INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,
              attachment_source_json,created_at_ms,updated_at_ms)
          SELECT 'review-' || i,'head','user','artifact',
              json_object('artifact','previous-' || i,'askRevision',1,'ask',CASE WHEN i%2=0 THEN 'ask' END),
              CASE WHEN i%2=1 THEN '{\"ask\":\"ask\"}' END,i,20-i FROM n;
          COMMIT;"
    )).unwrap();
    store
        .with_read(|conn| {
            let ask = crate::ask::ask_by_id_in(conn, "ask")?.unwrap();
            let row = ask_wire_projection_in(conn, &ask, false)?;
            let ids = row["reviews"]
                .as_array()
                .unwrap()
                .iter()
                .map(|review| review["id"].as_str().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                ids,
                (2..=11)
                    .rev()
                    .map(|i| format!("review-{i}"))
                    .collect::<Vec<_>>()
            );
            assert_eq!(row["reviews"][0]["artifact"], "previous-11");
            assert_eq!(row["reviews"][0]["askRevision"], 1);
            Ok(())
        })
        .unwrap();
}
