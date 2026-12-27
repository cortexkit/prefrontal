use crate::agent_move::chat_switches::tests::{computer, first_computer, Computer, FIRST_CUT};

const DRAFT: &str = "art_00000000000000a1";
const EVIDENCE: &str = "art_00000000000000a2";
const REVISED: &str = "art_00000000000000a3";

fn attach(computer: &Computer, ordinal: usize, artifact: &str, name: &str) {
    // A source path is absolute, which on Windows needs a drive.
    let folder = if cfg!(windows) { r"C:\out\" } else { "/out/" };
    let path = format!("{folder}{name}");
    let digest = format!("{:064x}", ordinal + 1);
    computer.sql(&format!(
        "INSERT INTO artifact_blob(digest,byte_count,refcount,created_at) VALUES('{digest}',5,1,1);
         INSERT INTO artifact(artifact_id,owner_agent_id,project_id,title,mime,kind,sealed,digest,
            byte_count,created_at,sealed_at,source_path)
         VALUES('{artifact}','head','project','Report {ordinal}','text/plain','file',1,'{digest}',5,1,1,'{path}');
         INSERT INTO ask_artifact(request_id,ordinal,artifact_id,current_ordinal,added_revision)
         VALUES('ask',{ordinal},'{artifact}',{ordinal},1);"
    ));
}

#[test]
fn an_imported_attachment_names_no_file_here_and_hides_the_same_older_copy() {
    let a = first_computer();
    a.sql(
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,asked_at)
         VALUES('ask','user','ses_a','head','Send it?',2);",
    );
    attach(&a, 0, DRAFT, "report.md");
    attach(&a, 1, EVIDENCE, "evidence.md");
    attach(&a, 2, REVISED, "report.md");
    let shown = |computer: &Computer| {
        let shown = computer.store.ask_artifact_refresh_candidates("ask");
        shown
            .unwrap()
            .into_iter()
            .map(|(place, pointer)| (place, pointer.artifact_id))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        shown(&a),
        [(1, EVIDENCE.to_owned()), (2, REVISED.to_owned())]
    );

    let b = computer("b");
    b.receive(&a.export(FIRST_CUT), "/b");

    assert_eq!(
        shown(&b),
        [(0, REVISED.to_owned()), (1, EVIDENCE.to_owned())]
    );
    let files = "SELECT artifact_id||' '||title||' '||digest FROM artifact ORDER BY artifact_id";
    assert_eq!(b.list(files), a.list(files));
    let sources = "SELECT artifact_id FROM artifact WHERE source_path IS NOT NULL";
    assert_eq!(a.list(sources).len(), 3);
    assert!(b.list(sources).is_empty());
}
