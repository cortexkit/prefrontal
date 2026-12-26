use super::*;
use crate::agent_move::remove::tests::REFERENCE_READS;

/// A Fonso can leave both files it carried and uploads it never finished. The release
/// decides about both with one look at what stays.
#[test]
fn a_release_reads_the_staying_references_once_for_files_and_uploads() {
    let a = first_computer();
    a.sql(
        "INSERT INTO artifact(artifact_id,owner_agent_id,title,mime,kind,sealed,url,created_at) VALUES
            ('art_0000000000000001','head','Carried','text/plain','link',1,'https://example.com/1',1),
            ('art_0000000000000002','head','Shared','text/plain','link',1,'https://example.com/2',1);
         INSERT INTO artifact(artifact_id,owner_agent_id,title,mime,kind,sealed,byte_count,created_at) VALUES
            ('art_0000000000000003','head','Upload','text/plain','file',0,0,1),
            ('art_0000000000000004','head','Awaited upload','text/plain','file',0,0,1);
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,asked_at) VALUES
            ('carried','user','ses_a','head','?',1),
            ('staying','user','ses_other','other','?',1);
         INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES
            ('carried',0,'art_0000000000000001'),
            ('carried',1,'art_0000000000000002'),
            ('staying',0,'art_0000000000000002'),
            ('staying',1,'art_0000000000000004');",
    );
    a.export(FIRST_CUT);
    REFERENCE_READS.set(0);
    let released = a.release(FIRST_CUT, End::Moved, 102);
    assert!(matches!(released, MoveRelease::Committed(_)));
    assert_eq!(REFERENCE_READS.get(), 1);
    assert_eq!(
        a.list("SELECT artifact_id FROM artifact ORDER BY artifact_id"),
        ["art_0000000000000002", "art_0000000000000004"]
    );
    assert_eq!(
        a.store.agent_move_upload_garbage().unwrap(),
        ["art_0000000000000003"]
    );
}
