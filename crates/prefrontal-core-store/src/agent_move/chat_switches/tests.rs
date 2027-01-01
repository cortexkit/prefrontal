//! A Fonso whose chat switched harness moves to another computer and back.
//! Computer A knew it first, B is the other one. The chat starts in `ses_a`,
//! switches to `ses_b` on A, and to `ses_c` on B.

use rusqlite::params;
use serde_json::json;
use sha2::{Digest, Sha256};

use super::*;
use crate::agent_move::{
    IncomingRefusal, IncomingStage, IncomingStep, MoveCheckoutPlan, MoveContent, MoveImport,
    MovePrepareCheckpoint, MoveRelease, MoveReleaseTarget, PrepareSource,
};
use crate::runner_session_release::reason;
use crate::{dev_descriptor, open_cut_migrated_for_tests, AlfonsoCoreStore, ScratchDir};

mod registered_parts;
mod release_files;
mod retired;
mod tool_choice;

const HEAD: &str = "head";
pub(in crate::agent_move) const FIRST_CUT: &str = "cut-there";
pub(in crate::agent_move) const SECOND_CUT: &str = "cut-back";
const THIRD_CUT: &str = "cut-there-again";

const SES_A: (&str, &str, &str) = ("thalamus-harness", "opencode2", "ses_a");
const SES_B: (&str, &str, &str) = ("thalamus-harness", "claude-code", "ses_b");
const SES_C: (&str, &str, &str) = ("broca", "broca", "ses_c");

#[test]
fn mail_notice_does_not_move_with_the_fonso() {
    use crate::mail_notice::{BatchReply, MailAssignment, MailNoticeAbout, SubmitReply};
    let a = first_computer();
    a.store
        .replace_mail_assignments(
            &[MailAssignment {
                assignment_id: "assigned".into(),
                agent_id: HEAD.into(),
                source: "gmail".into(),
                module_id: "plexus".into(),
                address: "billing@example.com".into(),
                revision: "1".into(),
            }],
            90,
        )
        .unwrap();
    let about = MailNoticeAbout {
        assignment_id: "assigned".into(),
        source: "gmail".into(),
        address: "billing@example.com".into(),
        revision: "1".into(),
        count: 1,
        checked_at_ms: 91,
        reference: "local-mail-ref".into(),
    };
    let reply = a
        .store
        .submit_mail_notice("batch", &about, 91)
        .unwrap()
        .unwrap();
    assert_eq!(
        reply,
        SubmitReply::Accepted {
            accepted_at_ms: 91,
            replayed: false
        }
    );
    let mail = a
        .store
        .inbox_pending_items(&crate::inbox::InboxTarget::Head(HEAD.into()))
        .unwrap()
        .into_iter()
        .find(|item| item.family == crate::mail_notice::FAMILY)
        .unwrap();
    let (_, rows) = a.export(FIRST_CUT);
    assert!(!rows
        .iter()
        .any(|row| String::from_utf8_lossy(row).contains("local-mail-ref")));
    assert_eq!(
        a.store
            .inbox_get(&mail.item_id)
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("mail_assignment_changed")
    );
    assert_eq!(
        a.store.read_mail_notice("batch").unwrap(),
        BatchReply::Withdrawn { accepted_at_ms: 91 }
    );
    assert_eq!(
        a.store
            .submit_mail_notice("late", &about, 102)
            .unwrap_err()
            .refusal(),
        Some(crate::StoreRefusal::AgentMoveFrozen)
    );
    assert_eq!(
        a.store.read_mail_notice("late").unwrap(),
        BatchReply::Unknown
    );
    a.release(FIRST_CUT, End::Moved, 110);
    assert_eq!(
        a.store
            .with_read(|conn| conn.query_row(
                "SELECT count(*) FROM mail_assignment WHERE agent_id=?1",
                [HEAD],
                |row| row.get::<_, i64>(0),
            ))
            .unwrap(),
        0
    );
}

pub(in crate::agent_move) struct Computer {
    pub(in crate::agent_move) store: AlfonsoCoreStore,
    _dir: ScratchDir,
}

pub(in crate::agent_move) fn computer(name: &str) -> Computer {
    crate::enable_test_ambient_root();
    let dir = ScratchDir::new(&format!("chat-switches-{name}"));
    let store = open_cut_migrated_for_tests(&dev_descriptor(
        &format!("chat-switches-{name}"),
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    let computer = Computer { store, _dir: dir };
    computer.sql(&format!(
        "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('{name}','local','local');
         INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
         VALUES('head','Head',1,1,'head','[]','head','project',1,1,1,'{{}}'),
               ('other','Other',1,1,'other','[]','head','project-other',1,1,1,'{{}}');"
    ));
    computer
}

/// Computer A, where the Fonso lives in `ses_a`.
pub(in crate::agent_move) fn first_computer() -> Computer {
    let a = computer("a");
    a.sql(
        "INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,updated_at_ms)
         VALUES('head','a','opencode2','{\"project_root\":\"/a\",\"session\":\"ses_a\"}',1,'live',1);
         INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES('head','held_here',1,1);
         INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
            model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
         VALUES('head','thalamus-harness','opencode2','ses_a','/a','{}','{}','plan',1,1,1);",
    );
    a
}

fn sealed(parts: &[&str]) -> String {
    let parts: Vec<_> = parts
        .iter()
        .map(|part| {
            json!({
                "store": "thalamus-harness", "locator": part, "incarnation": "one", "position": "end",
                "first": 1, "tag_before": 0,
                "through": {"ordinal": 5, "mid": "m5", "tag_checkpoint": 5},
            })
        })
        .collect();
    json!({"parts": parts, "fits": true, "through": {"mid": "m9", "source_entry": 9}, "newer": 1})
        .to_string()
}

fn name(chat: (&str, &str, &str)) -> ChatName {
    ChatName {
        runner_module: chat.0.into(),
        harness: chat.1.into(),
        session: chat.2.into(),
    }
}

/// How a move ends at the computer it left.
#[derive(Clone, Copy)]
pub(in crate::agent_move) enum End {
    Moved,
    Archived,
}

impl Computer {
    pub(in crate::agent_move) fn sql(&self, sql: &str) {
        self.store
            .with_board_write_for_test(|c| c.execute_batch(sql))
            .unwrap_or_else(|error| panic!("{error}: {sql}"));
    }

    pub(in crate::agent_move) fn list(&self, sql: &str) -> Vec<String> {
        self.store
            .with_read(|c| {
                c.prepare(sql)?
                    .query_map([], |row| row.get(0))?
                    .collect::<rusqlite::Result<_>>()
            })
            .unwrap()
    }

    /// An app switch that ran and finished here. It is a copy without `parts`.
    fn switch(
        &self,
        id: &str,
        from: (&str, &str, &str),
        to: (&str, &str, &str),
        parts: Option<&[&str]>,
        at: i64,
    ) {
        let binding = |chat: (&str, &str, &str), root: &str| {
            json!({
                "agent_id": HEAD, "runner_module": chat.0, "harness": chat.1, "native_session": chat.2,
                "project_root": root, "model": {"provider": "p", "model": "m"},
                "plan": {"secret": "of this computer"}, "plan_identity": "plan",
                "host_started_at_ms": at, "adopted_at_ms": at,
            })
            .to_string()
        };
        self.store
            .with_board_write_for_test(|c| {
                let root: String = c.query_row(
                    "SELECT project_root FROM runner_head_binding WHERE agent_id='head'",
                    [],
                    |r| r.get(0),
                )?;
                c.execute(
                    "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,
                        target_harness,target_model_json,destination_binding_json,phase,state,origin,step,
                        step_states_json,started_at_ms,ended_at_ms,point_of_no_return_at_ms,history,
                        sealed_json,done_notice_sent,held_at_ms)
                     SELECT ?1,'head',?2,residence_epoch,?3,'{\"model\":\"m\",\"provider\":\"p\"}',?4,'committed',
                        'done','app','start','{}',?5-2,?5+3,?5-1,?6,?7,0,?5-2
                     FROM agent_residence WHERE agent_id='head'",
                    params![
                        id,
                        binding(from, &root),
                        to.1,
                        binding(to, &root),
                        at,
                        if parts.is_some() { "sealed" } else { "copy" },
                        parts.map(sealed),
                    ],
                )?;
                c.execute(
                    "UPDATE runner_head_binding SET runner_module=?1,harness=?2,native_session=?3 WHERE agent_id='head'",
                    params![to.0, to.1, to.2],
                )?;
                c.execute(
                    "UPDATE agent_residence SET residence_harness=?1,residence_epoch=residence_epoch+1,
                        residence_address_json=json_set(residence_address_json,'$.session',?2) WHERE agent_id='head'",
                    params![to.1, to.2],
                )
            })
            .unwrap();
    }

    /// Freeze and export the Fonso. The answer is what the other computer reads.
    pub(in crate::agent_move) fn export(&self, cut: &str) -> (MoveHeader, Vec<Vec<u8>>) {
        let request = json!({ "cut": cut });
        let PrepareSource::Frozen(header) = self
            .store
            .begin_agent_move_with_sealed_parts(HEAD, cut, &json!([]), &request, 100)
            .unwrap()
        else {
            panic!("{cut} didn't freeze the Fonso");
        };
        let records = self
            .store
            .agent_move_snapshot(&header)
            .unwrap()
            .unwrap()
            .records;
        let members: Vec<_> = records
            .iter()
            .map(|record| {
                (
                    record.table.clone(),
                    record.key.clone(),
                    format!("{:x}", Sha256::digest(&record.json)),
                )
            })
            .collect();
        let staged = MovePrepareCheckpoint {
            spool_name: Some("spool".into()),
            len: 1,
            digest: Some("digest".into()),
            reply: json!({}),
        };
        assert!(self
            .store
            .save_move_prepare_checkpoint(&header, &staged, &members)
            .unwrap());
        self.store.finish_move_prepare(&header, &request).unwrap();
        assert!(self
            .store
            .finish_move_export(cut, &request, &json!({}), "prefrontal", 101)
            .unwrap());
        let wire = serde_json::to_vec(&header).unwrap();
        (
            serde_json::from_slice(&wire).unwrap(),
            records.into_iter().map(|record| record.json).collect(),
        )
    }

    pub(in crate::agent_move) fn release(&self, cut: &str, end: End, now: i64) -> MoveRelease {
        if let Some(stamp) = self.store.unconfirmed_move_scope_removal(cut).unwrap() {
            self.store.confirm_move_scope_removal(cut, &stamp).unwrap();
        }
        let target = match end {
            End::Moved => MoveReleaseTarget::Holder(Some("0123456789abcdef0123456789abcdef")),
            End::Archived => MoveReleaseTarget::Archive("0123456789abcdef0123456789abcdef"),
        };
        let released = self
            .store
            .release_agent_move(cut, target, &json!({}), &json!({}), now)
            .unwrap();
        self.sql("UPDATE entorhinal_residence SET status='held_elsewhere' WHERE agent_id='head'");
        released
    }

    fn stage(&self, package: &(MoveHeader, Vec<Vec<u8>>), root: &str) -> MoveContent {
        let (header, frames) = package;
        let content = MoveContent::decode(header, frames.iter().map(Vec::as_slice)).unwrap();
        let stage = IncomingStage {
            step: IncomingStep::Staged,
            staged_name: format!("staged-{}", header.cut_id),
            plan: MoveCheckoutPlan {
                project_root: root.into(),
                plan: json!({"plan": 1}),
                identity: "plan".into(),
                catalog_guard: None,
                missing_tool_providers: Default::default(),
                route_projection: None,
            },
            resume_head: false,
        };
        self.store
            .stage_move_import(
                header,
                &content,
                &stage,
                &incoming(header),
                &json!([]),
                &json!({}),
                &json!({}),
                200,
            )
            .unwrap()
            .unwrap();
        content
    }

    /// Write the staged Fonso and let its chat run here.
    fn activate(&self, header: &MoveHeader, content: &MoveContent) {
        let cut = &header.cut_id;
        self.store
            .install_move_incoming(header, content, &incoming(header), || Ok(None), 201)
            .unwrap()
            .unwrap();
        assert!(self.store.confirm_move_adopt(cut, "plan", 0, 202).unwrap());
        assert!(self
            .store
            .finish_move_activation(cut, &json!({}), &json!({}), 203)
            .unwrap());
        self.store
            .with_board_write_for_test(|c| {
                c.execute(
                    "INSERT OR REPLACE INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms)
                     VALUES('head','held_here',?1,1)",
                    [header.entorhinal_epoch + 1],
                )
            })
            .unwrap();
    }

    pub(in crate::agent_move) fn receive(&self, package: &(MoveHeader, Vec<Vec<u8>>), root: &str) {
        let content = self.stage(package, root);
        self.activate(&package.0, &content);
    }

    /// Everything that callers ask about the chat's older messages.
    fn answers(&self) -> serde_json::Value {
        let parts = self.store.runner_head_sealed_parts(HEAD).unwrap();
        let left: Vec<_> = self
            .store
            .runner_head_left_sessions(HEAD)
            .unwrap()
            .into_iter()
            .map(|left| {
                assert_eq!(left.agent_id, HEAD);
                (left.runner_module, left.harness, left.native_session)
            })
            .collect();
        let binding = self.store.runner_head_binding(HEAD).unwrap().unwrap();
        json!({
            "parts": parts,
            "left": left,
            "depends": self.store.runner_head_chat_depends_on_parts(&binding).unwrap(),
            "switched_at": self.list(
                "SELECT switch_id||' '||(destination_binding_json->>'$.adopted_at_ms')
                 FROM runner_head_harness_switch WHERE phase='committed' ORDER BY source_epoch"),
        })
    }

    fn roots(&self) -> Vec<String> {
        self.list(
            "SELECT switch_id||' '||(source_binding_json->>'$.project_root')||' '
                ||(destination_binding_json->>'$.project_root')
             FROM runner_head_harness_switch WHERE phase='committed' ORDER BY source_epoch",
        )
    }

    /// Nobody works on a switch here or tells the person about one.
    fn assert_no_switch_ran_here(&self) {
        let store = &self.store;
        assert!(store.latest_app_runner_head_switch(HEAD).unwrap().is_none());
        assert!(store
            .app_runner_head_switches_needing_driver()
            .unwrap()
            .is_empty());
        assert!(!store.runner_head_switch_open(HEAD).unwrap());
        store.enqueue_abandoned_switch_source_releases(300).unwrap();
        assert!(store.list_runner_session_releases().unwrap().is_empty());
    }

    fn queued_sessions(&self) -> Vec<String> {
        self.list("SELECT session_id FROM runner_session_release ORDER BY session_id")
    }

    fn queued_parts(&self) -> Vec<String> {
        self.list("SELECT locator FROM runner_history_part_release ORDER BY locator")
    }

    fn due(&self, now: i64) -> (Vec<String>, Vec<String>) {
        let mut sessions: Vec<_> = self
            .store
            .due_runner_session_releases(now, 10)
            .unwrap()
            .into_iter()
            .map(|row| row.session_id)
            .collect();
        let mut parts: Vec<_> = self
            .store
            .due_history_part_releases(now, 10)
            .unwrap()
            .into_iter()
            .map(|row| row.part.locator)
            .collect();
        sessions.sort();
        parts.sort();
        (sessions, parts)
    }
}

fn incoming(header: &MoveHeader) -> MoveImport<'_> {
    MoveImport {
        cut: &header.cut_id,
        len: 1,
        digest: "digest",
    }
}

fn part(locator: &str) -> HistoryPart {
    HistoryPart {
        store: "thalamus-harness".into(),
        locator: locator.into(),
        incarnation: "one".into(),
    }
}

fn texts(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).into()).collect()
}

/// A Fonso on A that switched once, with its older messages in the part `old`.
fn switched_once() -> Computer {
    let a = first_computer();
    a.switch("switch-a", SES_A, SES_B, Some(&["old"]), 20);
    a
}

#[test]
fn a_chat_keeps_its_switches_there_and_back() {
    let a = first_computer();
    // An older switch that stopped, which the app had shown.
    a.switch("stopped", SES_A, SES_B, None, 10);
    a.sql(
        "UPDATE runner_head_harness_switch SET phase='aborted',state='aborted',done_notice_sent=1;
           UPDATE runner_head_binding SET harness='opencode2',native_session='ses_a';
           UPDATE agent_residence SET residence_harness='opencode2',
               residence_address_json=json_set(residence_address_json,'$.session','ses_a');",
    );
    a.switch("switch-a", SES_A, SES_B, Some(&["old"]), 20);
    let before = a.answers();
    assert_eq!(before["depends"], true);
    let b = computer("b");

    let there = a.export(FIRST_CUT);
    let first = ChatSwitch {
        switch_id: "switch-a".into(),
        history: SwitchHistory::Sealed,
        source_epoch: 2,
        at_ms: Some(20),
        from: name(SES_A),
        to: name(SES_B),
        sealed_json: Some(sealed(&["old"])),
    };
    assert_eq!(there.0.chat_switches, [first.clone()]);
    let wire = serde_json::to_string(&there.0).unwrap();
    assert!(!wire.contains("of this computer"), "{wire}");

    b.receive(&there, "/b");
    assert_eq!(b.answers(), before);
    assert_eq!(b.roots(), ["switch-a /b /b"]);
    b.assert_no_switch_ran_here();
    a.release(FIRST_CUT, End::Moved, 110);

    b.switch("switch-b", SES_B, SES_C, Some(&["old", "new"]), 30);
    let before = b.answers();
    let back = b.export(SECOND_CUT);
    assert_eq!(
        back.0.chat_switches[0], first,
        "the second hop changes nothing"
    );
    let ids: Vec<_> = back.0.chat_switches.iter().map(|s| &s.switch_id).collect();
    assert_eq!(ids, ["switch-a", "switch-b"]);

    a.receive(&back, "/a-again");
    assert_eq!(a.answers(), before);
    // The first session still lies where it ran on this computer.
    assert_eq!(a.roots(), ["switch-a /a /a", "switch-b /a-again /a-again"]);
    a.assert_no_switch_ran_here();
}

#[test]
fn a_switch_id_of_another_fonso_refuses_the_import() {
    let a = switched_once();
    let b = computer("b");
    b.sql(
        "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,
            target_harness,target_model_json,phase,state)
         VALUES('switch-a','other','{}',1,'broca','{}','committed','done');",
    );
    let (header, frames) = a.export(FIRST_CUT);
    let content = MoveContent::decode(&header, frames.iter().map(Vec::as_slice)).unwrap();
    let Err(IncomingRefusal::Collision(row)) = b
        .store
        .check_move_import(&header, &content, &incoming(&header), 200)
        .unwrap()
    else {
        panic!("the other Fonso's switch would be overwritten");
    };
    assert_eq!((row.table, row.key.as_str()), (SUBJECT, "[\"switch-a\"]"));
}

/// Older rows can lack the chat that a switch led to and the time. The next
/// switch, or the current chat, then says where it led.
#[test]
fn a_switch_without_its_destination_names_the_chat_that_followed() {
    let a = first_computer();
    a.switch("first", SES_A, SES_B, None, 20);
    a.switch("second", SES_B, SES_C, Some(&[]), 30);
    a.sql(
        "UPDATE runner_head_harness_switch SET destination_binding_json=NULL,
           ended_at_ms=CASE switch_id WHEN 'second' THEN 33 END;",
    );
    let switches = a.export(FIRST_CUT).0.chat_switches;
    assert_eq!((&switches[0].to, switches[0].at_ms), (&name(SES_B), None));
    assert_eq!(
        (&switches[1].to, switches[1].at_ms),
        (&name(SES_C), Some(33))
    );
    assert_eq!(switches[0].sealed_json, None);
}

#[test]
fn a_package_without_switches_stays_as_it_was_and_unknown_members_are_ignored() {
    let a = first_computer();
    let (header, frames) = a.export(FIRST_CUT);
    let mut wire = serde_json::to_value(&header).unwrap();
    assert!(wire.get("chat_switches").is_none(), "{wire}");

    // A computer from before `chat_switches` reads a header with it like this one
    // reads a header with a member of a later version.
    wire["member_of_a_later_version"] = json!([{"switch_id": "x"}]);
    let header: MoveHeader = serde_json::from_value(wire).unwrap();
    assert!(header.chat_switches.is_empty());
    let b = computer("b");
    b.receive(&(header, frames), "/b");
    assert_eq!(b.store.runner_head_sealed_parts(HEAD).unwrap(), None);
    assert!(b.store.runner_head_left_sessions(HEAD).unwrap().is_empty());
}

#[test]
fn a_sealed_switch_without_a_readable_list_refuses_the_export_and_the_import() {
    for stored in ["NULL", "'{}'", r#"'{"parts":{},"fits":true}'"#] {
        let a = switched_once();
        a.sql(&format!(
            "UPDATE runner_head_harness_switch SET sealed_json={stored}"
        ));
        let begun = a
            .store
            .begin_agent_move_with_sealed_parts(HEAD, FIRST_CUT, &json!([]), &json!({}), 100)
            .unwrap();
        assert!(
            matches!(begun, PrepareSource::NotExportable(UNREADABLE_PARTS)),
            "{stored}: {begun:?}"
        );
        assert!(a.store.agent_move_cut(FIRST_CUT).unwrap().is_none());
    }

    let (mut header, frames) = switched_once().export(FIRST_CUT);
    header.chat_switches[0].sealed_json = None;
    assert!(MoveContent::decode(&header, frames.iter().map(Vec::as_slice)).is_err());
}

#[test]
fn only_the_release_of_a_move_queues_what_the_chat_left() {
    let a = switched_once();
    a.export(FIRST_CUT);
    let nothing = (Vec::<String>::new(), Vec::<String>::new());
    assert_eq!((a.queued_sessions(), a.queued_parts()), nothing);

    assert!(matches!(
        a.release(FIRST_CUT, End::Moved, 110),
        MoveRelease::Committed(_)
    ));
    let sessions = a.store.list_runner_session_releases().unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(
        (
            sessions[0].session_id.as_str(),
            sessions[0].reason.as_str(),
            sessions[0].project_root.as_str(),
            sessions[0].history_agent_id.as_deref()
        ),
        ("ses_a", reason::LEFT_SESSION, "/a", Some(HEAD)),
        "the move itself ends the current session"
    );
    let parts = a.store.list_history_part_releases().unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].part, part("old"));

    assert!(matches!(
        a.release(FIRST_CUT, End::Moved, 120),
        MoveRelease::AlreadyReleased
    ));
    assert_eq!(a.store.list_runner_session_releases().unwrap(), sessions);
    assert_eq!(a.store.list_history_part_releases().unwrap(), parts);

    // The rows have to say everything once the Fonso is gone from here.
    a.sql(
        "DELETE FROM runner_head_harness_switch;
         DELETE FROM agent_identity_replica_agent WHERE agent_id='head';",
    );
    assert_eq!(a.due(110), (texts(&["ses_a"]), texts(&["old"])));
    assert!(a.store.history_part_release_waits(&part("old")).unwrap());
    assert!(a
        .store
        .history_session_release_waits("/a", "ses_a")
        .unwrap());
}

#[test]
fn an_aborted_move_and_an_archive_queue_nothing() {
    let a = switched_once();
    a.export(FIRST_CUT);
    if let Some(stamp) = a.store.unconfirmed_move_scope_removal(FIRST_CUT).unwrap() {
        panic!("the fixture has no scope to restore: {stamp:?}");
    }
    assert!(a
        .store
        .abort_agent_move(
            HEAD,
            FIRST_CUT,
            &json!([]),
            &json!({}),
            &json!({}),
            105,
            None
        )
        .unwrap());
    assert!(a.queued_sessions().is_empty() && a.queued_parts().is_empty());

    let header = a.export(SECOND_CUT).0;
    assert_eq!(header.chat_switches.len(), 1, "an archive carries them too");
    assert!(matches!(
        a.release(SECOND_CUT, End::Archived, 110),
        MoveRelease::Committed(_)
    ));
    assert!(a.queued_sessions().is_empty() && a.queued_parts().is_empty());
}

/// A cut from before `chat_switches`, or one that named fewer parts.
#[test]
fn a_part_the_package_did_not_name_stays_at_the_source() {
    for (edit, sessions) in [
        ("json_remove(header_json,'$.chat_switches')", texts(&[])),
        (
            "json_set(header_json,'$.chat_switches[0].sealed_json',
                json_remove(header_json->>'$.chat_switches[0].sealed_json','$.parts[1]')||'')",
            texts(&["ses_a"]),
        ),
    ] {
        let a = first_computer();
        a.switch("switch-a", SES_A, SES_B, Some(&["old", "missing"]), 20);
        a.export(FIRST_CUT);
        a.sql(&format!("UPDATE agent_move_cut SET header_json={edit}"));
        a.release(FIRST_CUT, End::Moved, 110);
        assert_eq!(a.queued_sessions(), sessions, "{edit}");
        let named = if sessions.is_empty() {
            texts(&[])
        } else {
            texts(&["old"])
        };
        assert_eq!(a.queued_parts(), named, "{edit}");
    }
}

#[test]
fn a_part_that_another_chat_names_stays_when_the_fonso_moves_away() {
    let a = first_computer();
    a.switch("switch-a", SES_A, SES_B, Some(&["own", "shared"]), 20);
    a.store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,
                    target_harness,target_model_json,phase,state,history,sealed_json)
                 VALUES('others','other','{}',1,'broca','{}','committed','done','sealed',?1)",
                [sealed(&["shared"])],
            )
        })
        .unwrap();
    a.export(FIRST_CUT);
    a.release(FIRST_CUT, End::Moved, 110);
    assert_eq!(a.queued_parts(), ["own"]);
}

/// What is still queued here would delete the chat that just came home. The
/// other computer can also run a version that doesn't name the switches.
#[test]
fn a_returning_fonso_drops_the_queue_and_its_next_departure_fills_it_again() {
    for (finished, names_switches) in [(false, true), (true, true), (false, false)] {
        let case = format!("finished {finished}, names switches {names_switches}");
        let a = switched_once();
        let b = computer("b");
        let there = a.export(FIRST_CUT);
        b.receive(&there, "/b");
        a.release(FIRST_CUT, End::Moved, 110);
        a.sql(
            "INSERT INTO runner_history_part_release(store,locator,incarnation,agent_id,request_key,
                requested_at_ms,next_attempt_at_ms)
             VALUES('thalamus-harness','theirs','one','other','key',1,1),
                   ('thalamus-harness','new','one','other','key-new',1,1);
             INSERT INTO runner_session_release(project_root,session_id,reason,requested_at_ms,
                next_attempt_at_ms,runner,harness,history_agent_id)
             VALUES('/a','ses_theirs','left_session',1,1,'broca','broca','other');",
        );
        if finished {
            assert!(a
                .store
                .finish_runner_session_release("/a", "ses_a", "deleted", 111)
                .unwrap());
            assert!(a
                .store
                .finish_history_part_release(&part("old"), "released", 111)
                .unwrap());
        }
        b.switch("switch-b", SES_B, SES_C, Some(&["old", "new"]), 30);
        let mut back = b.export(SECOND_CUT);
        if !names_switches {
            back.0.chat_switches.clear();
        }

        // The runners may have the chat back before its rows are here.
        let content = a.stage(&back, "/a-again");
        let due = a.due(1_000);
        assert_eq!(due.0, ["ses_theirs"], "{case}");
        assert!(!due.1.contains(&"old".to_owned()), "{case}");
        assert!(!a.store.history_part_release_waits(&part("old")).unwrap());
        assert!(!a
            .store
            .history_session_release_waits("/a", "ses_a")
            .unwrap());

        // Dropping the queue and writing the Fonso are one transaction.
        let queued = (a.queued_sessions(), a.queued_parts());
        a.sql("CREATE TRIGGER fault BEFORE INSERT ON agent_move_incoming_fence BEGIN SELECT RAISE(ABORT,'fault'); END;");
        assert!(a
            .store
            .install_move_incoming(&back.0, &content, &incoming(&back.0), || Ok(None), 201)
            .is_err());
        assert_eq!((a.queued_sessions(), a.queued_parts()), queued, "{case}");
        a.sql("DROP TRIGGER fault");

        a.activate(&back.0, &content);
        assert_eq!(a.queued_sessions(), ["ses_theirs"], "{case}");
        let others: &[&str] = if names_switches {
            &["theirs"]
        } else {
            &["new", "theirs"]
        };
        assert_eq!(a.queued_parts(), others, "{case}");
        if !names_switches {
            continue;
        }

        a.export(THIRD_CUT);
        a.release(THIRD_CUT, End::Moved, 310);
        assert_eq!(
            a.due(310),
            (
                texts(&["ses_a", "ses_b", "ses_theirs"]),
                texts(&["new", "old", "theirs"])
            ),
            "{case}"
        );
    }
}
