use super::*;
use crate::{dev_descriptor, open_cut_migrated_for_tests, ScratchDir};

const NOW: i64 = 60_000;

fn open(dir: &ScratchDir, name: &str) -> AlfonsoCoreStore {
    open_cut_migrated_for_tests(&dev_descriptor(
        name,
        dir.join(format!("{name}.db")).to_string_lossy(),
    ))
    .unwrap()
}

/// A source computer where `head` is live and exportable, with persona
/// revision `fixture-persona` and two asks of its own.
fn source(dir: &ScratchDir) -> AlfonsoCoreStore {
    let store = open(dir, "dry-run-source");
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('source-machine','local','local');
                 INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
                 VALUES('head','Head',1,1,'head','[]','head','project',1,1,1,'{}');
                 INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,updated_at_ms)
                 VALUES('head','source-machine','broca','{\"connection_epoch\":1,\"generation\":7,\"project_root\":\"/fixture\",\"registration_id\":\"fixture-registration\",\"route\":\"pi_plugin\",\"session\":\"session-head\",\"v\":1}',1,'live',1);
                 INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES('head','held_here',1,1);
                 INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,
                    project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
                 VALUES('head','thalamus','broca','session-head','/fixture','{}','{}','fixture',0,0,0);
                 INSERT INTO persona_source_content(digest,source_utf8) VALUES('fixture-template','{}');
                 INSERT INTO persona_source_revision(source_revision_hash,role,payload_json,template_bundle_digest,created_at)
                 VALUES('fixture-persona','head','{}','fixture-template',3);
                 INSERT INTO persona_activation_event(activation_id,actor_subject,actor_id,selector,created_at,reason)
                 VALUES('fixture-activation','operator','person','agent:head',4,'fixture');
                 INSERT INTO persona_active_revision(target,role,source_revision_hash,activation_id,updated_at)
                 VALUES('agent:head','head','fixture-persona','fixture-activation',4);
                 INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,asked_at)
                 VALUES('ask-one','user','session-head','head','Continue?',2),
                       ('ask-two','user','session-head','head','Ship it?',2);",
            )
        })
        .unwrap();
    store
}

/// A destination computer where agent `other` already uses revision
/// `fixture-persona`, stored here at time 99 with `payload`.
fn destination(dir: &ScratchDir, payload: &str, sql: &str) -> AlfonsoCoreStore {
    let store = open(dir, "dry-run-destination");
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('destination-machine','local','local');
                 INSERT INTO persona_source_content(digest,source_utf8) VALUES('fixture-template','{}');
                 INSERT INTO persona_activation_event(activation_id,actor_subject,actor_id,selector,created_at,reason)
                 VALUES('other-activation','operator','person','agent:other',98,'fixture');",
            )?;
            c.execute(
                "INSERT INTO persona_source_revision(source_revision_hash,role,payload_json,template_bundle_digest,created_at)
                 VALUES('fixture-persona','head',?1,'fixture-template',99)",
                [payload],
            )?;
            c.execute_batch(
                "INSERT INTO persona_active_revision(target,role,source_revision_hash,activation_id,updated_at)
                 VALUES('agent:other','head','fixture-persona','other-activation',99);",
            )?;
            c.execute_batch(sql)
        })
        .unwrap();
    store
}

fn export_head(store: &AlfonsoCoreStore) -> (DryRunExport, MoveContent) {
    let export = store
        .dry_run_move_export("head", "cut-dry-run", NOW)
        .unwrap()
        .unwrap();
    let content =
        MoveContent::decode(&export.header, export.frames.iter().map(Vec::as_slice)).unwrap();
    (export, content)
}

fn trial(
    dir: &ScratchDir,
    store: &AlfonsoCoreStore,
    header: &MoveHeader,
    content: &MoveContent,
    incoming: &MoveImport<'_>,
) -> MoveDryRunReport {
    let path = dir.join("trial");
    let report = store
        .dry_run_trial_import(
            &path,
            |path| AlfonsoCoreStore::open_cut_release(&dev_descriptor("dry-run-destination", path)),
            header,
            content,
            incoming,
            NOW,
        )
        .unwrap();
    assert!(!path.exists(), "the trial directory is deleted");
    report
}

#[test]
fn agent_move_dry_run_lists_every_refusal_not_only_the_first() {
    let dir = ScratchDir::new("agent-move-dry-run-all");
    let source = source(&dir);
    let (export, content) = export_head(&source);
    assert!(!export.reused_freeze);
    // A second run reuses the freeze and reads the same frames.
    let (again, _) = export_head(&source);
    assert!(again.reused_freeze);
    assert_eq!(again.header.cut_id, "cut-dry-run");
    assert_eq!(again.frames, export.frames);

    // No identity row for `head`, another payload under the shared persona
    // hash, and both carried ask ids already used by another agent.
    let destination = destination(
        &dir,
        r#"{"tone":"other"}"#,
        "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,asked_at)
         VALUES('ask-one','user','session-other','other','Other?',2),
               ('ask-two','user','session-other','other','Other?',2);",
    );
    let header = &export.header;
    let incoming = MoveImport {
        cut: &header.cut_id,
        len: 1,
        digest: "dry-run",
    };
    let report = destination
        .dry_run_move_import(header, &content, &incoming, NOW)
        .unwrap();
    let found: Vec<_> = report
        .findings
        .iter()
        .map(|finding| (finding.table.as_str(), finding.key.as_str()))
        .collect();
    assert_eq!(
        found,
        [
            ("agent_identity_replica_agent", "head"),
            ("persona_source_revision", r#"["fixture-persona"]"#),
            ("ask_requests", r#"["ask-one"]"#),
            ("ask_requests", r#"["ask-two"]"#),
        ],
        "{report:?}"
    );
    assert!(report.findings[0].reason.starts_with("identity_behind:"));
    assert!(report.findings[1..]
        .iter()
        .all(|finding| finding.reason.starts_with("collision:")));
    // The import's own check stops at the first refusal.
    assert!(matches!(
        destination
            .check_move_import(header, &content, &incoming, NOW)
            .unwrap(),
        Err(IncomingRefusal::IdentityBehind)
    ));

    let trial = trial(&dir, &destination, header, &content, &incoming);
    assert_eq!(trial.findings.len(), 1, "{trial:?}");
    assert_eq!(
        trial.findings[0].reason,
        "trial stage refused: IdentityBehind"
    );
}

#[test]
fn agent_move_dry_run_accepts_a_leftover_agent_and_a_shared_persona_revision() {
    let dir = ScratchDir::new("agent-move-dry-run-leftover");
    let source = source(&dir);
    let (export, content) = export_head(&source);
    // `head` left this computer without the release being recorded: its
    // binding and its own ask remain, and Entorhinal holds it elsewhere.
    // The shared persona revision differs only in when it was stored here.
    let destination = destination(
        &dir,
        "{}",
        "INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
         VALUES('head','Head',1,1,'head','[]','head','project',1,1,1,'{}');
         INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES('head','held_elsewhere',2,1);
         INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,
            project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
         VALUES('head','thalamus','broca','session-old','/fixture','{}','{}','fixture',0,0,0);
         INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,asked_at)
         VALUES('ask-one','user','session-old','head','Continue?',1);",
    );
    let header = &export.header;
    let incoming = MoveImport {
        cut: &header.cut_id,
        len: 1,
        digest: "dry-run",
    };
    let report = destination
        .dry_run_move_import(header, &content, &incoming, NOW)
        .unwrap();
    assert!(report.findings.is_empty(), "{report:?}");
    assert!(
        report
            .notes
            .iter()
            .any(|note| note.starts_with("leftover agent")),
        "{report:?}"
    );
    let trial = trial(&dir, &destination, header, &content, &incoming);
    assert!(trial.findings.is_empty(), "{trial:?}");
    // The check left the destination copy as it was.
    let leftover_session: String = destination
        .with_read(|c| {
            c.query_row(
                "SELECT native_session FROM runner_head_binding WHERE agent_id='head'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(leftover_session, "session-old");
}
