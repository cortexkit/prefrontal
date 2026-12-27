use super::carried_content::{export, package};
use super::incoming::{receive, two_stores, Receiver};
use super::release::{release_request, BOX_A, BOX_B};
use super::vectors::{check_package_sample, NOTICE_MUTES};
use super::*;
use prefrontal_core_store::agent_move::FROZEN_REFUSAL;
use prefrontal_core_store::flow_instance::instance_flow_id;
use prefrontal_core_store::user_notice::NewUserNotice;

type Mute = (String, String, String, Option<String>, Option<i64>);

fn mutes(rig: &Rig) -> Vec<Mute> {
    rig.conn()
        .prepare("SELECT sender_kind,sender_id,scope,prefix,until FROM user_notice_mute ORDER BY 1,2,3,4")
        .unwrap()
        .query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn mute(kind: &str, sender: &str, prefix: Option<&str>, until: Option<i64>) -> Mute {
    let scope = if prefix.is_some() { "prefix" } else { "sender" };
    (
        kind.into(),
        sender.into(),
        scope.into(),
        prefix.map(Into::into),
        until,
    )
}

async fn take_over(from: &Rig, to: &Rig, cut: &str, holder: &str, during: &str) -> Door {
    let (_, door) = export(from, cut).await;
    from.sql(during);
    let receiver = Receiver::new(to);
    for op in ["agent_data.import", "agent_data.activate"] {
        receive(to, &door, &receiver, op, cut).await.unwrap();
    }
    from.call(&door, "agent_data.release", &release_request(cut, holder))
        .await
        .unwrap();
    door
}

/// Mutes belong to the person. Those of the head and of its own flows go with
/// it, and everybody else's stay.
#[tokio::test]
async fn mutes_of_a_head_and_its_flows_move_with_it_and_come_back() {
    let (a, b) = two_stores();
    let flow = instance_flow_id("nightly-watch", AGENT);
    let foreign = instance_flow_id("nightly-watch", "other");
    a.sql(&format!(
        "INSERT INTO flow_instance(flow_id,package,agent_id,updated_at_ms)
           VALUES('{flow}','nightly-watch','head',1),('{foreign}','nightly-watch','other',1);
         INSERT INTO user_notice_mute(sender_kind,sender_id,scope,prefix,until) VALUES
           ('agent','other','sender',NULL,NULL),
           ('agent','head','sender',NULL,5000),
           ('agent','head','prefix','',7000),
           ('agent','head','prefix','build',NULL),
           ('flow','{flow}','sender',NULL,NULL),
           ('flow','{foreign}','sender',NULL,NULL),
           ('system','system','prefix','update',NULL);"
    ));
    // The person muted this head here before, for longer.
    b.sql(
        "INSERT INTO user_notice_mute(sender_kind,sender_id,scope,until)
         VALUES('agent','head','sender',9000)",
    );

    let door = take_over(&a, &b, CUT, BOX_B, "").await;
    let carried: Vec<_> = package(&door)
        .1
        .into_iter()
        .filter(|record| record["table"] == "user_notice_mute")
        .collect();
    check_package_sample(NOTICE_MUTES, &json!(carried));
    let moved = [
        mute("agent", "head", Some(""), Some(7000)),
        mute("agent", "head", Some("build"), None),
        mute("agent", "head", None, Some(9000)),
        mute("flow", &flow, None, None),
    ];
    assert_eq!(mutes(&b), moved);
    let mut staying = vec![
        mute("agent", "other", None, None),
        mute("flow", &foreign, None, None),
        mute("system", "system", Some("update"), None),
    ];
    assert_eq!(mutes(&a), staying);

    // The flow is set up again on the new computer, under the same id.
    b.sql(&format!(
        "INSERT INTO flow_instance(flow_id,package,agent_id,updated_at_ms)
           VALUES('{flow}','nightly-watch','head',1)"
    ));
    take_over(&b, &a, OTHER_CUT, BOX_A, "").await;
    assert!(mutes(&b).is_empty());
    staying.extend(moved);
    staying.sort();
    let mut back = mutes(&a);
    back.sort();
    assert_eq!(back, staying);
}

fn notice_from(rig: &Rig, kind: &str, sender: &str) -> i64 {
    rig.store
        .create_user_notice(&NewUserNotice {
            words_json: None,
            sender_kind: kind.into(),
            sender_id: sender.into(),
            subject_agent_id: Some("head".into()),
            key: Some("build:x".into()),
            requested_severity: "attention".into(),
            delivered_severity: "attention".into(),
            rate_limit_mark: "none".into(),
            title: "fixture".into(),
            body: None,
            attachments: None,
            now: 10,
        })
        .unwrap()
        .id
}

/// The mutes of a leaving head and of its flows are already on their way, so the
/// person changes them once the head has arrived. Every other mute still changes here.
#[test]
fn mutes_of_a_frozen_head_do_not_change() {
    let rig = Rig::new();
    let flow = instance_flow_id("nightly-watch", AGENT);
    rig.sql(&format!(
        "INSERT INTO flow_instance(flow_id,package,agent_id,updated_at_ms)
           VALUES('{flow}','nightly-watch','head',1);
         INSERT INTO user_notice_mute(id,sender_kind,sender_id,scope,until) VALUES
           (1,'agent','head','sender',5000),(2,'flow','{flow}','sender',NULL),
           (3,'agent','other','sender',NULL);"
    ));
    let mute_all = |sender_notice: i64| {
        (
            "notice.mute",
            json!({"noticeId":sender_notice,"scope":"sender","duration":"forever"}),
        )
    };
    let own = notice_from(&rig, "agent", "head");
    let of_flow = notice_from(&rig, "flow", &flow);
    let foreign = notice_from(&rig, "agent", "other");
    let before = mutes(&rig);
    rig.freeze();

    let call = |(method, params): (&str, Value)| match method {
        "notice.mute" => crate::notice_app::mute(&rig.store, &params, 30),
        "notice.unmute" => crate::notice_app::unmute(&rig.store, &params),
        _ => panic!("unknown notice test method {method}"),
    };
    for change in [
        mute_all(own),
        mute_all(of_flow),
        ("notice.unmute", json!({"muteId":1})),
        ("notice.unmute", json!({"muteId":2})),
    ] {
        let refused = call(change).unwrap_err();
        assert_eq!(refused.code, "agent_move_frozen");
        assert_eq!(refused.message, FROZEN_REFUSAL);
    }
    assert_eq!(mutes(&rig), before);

    call(("notice.unmute", json!({"muteId":3}))).unwrap();
    call(mute_all(foreign)).unwrap();
}

/// A mute's row id is given out again after the mute is gone. Whatever stands under
/// the id when the head leaves stays, unless it is still what the head took along.
#[tokio::test]
async fn a_release_leaves_a_mute_that_is_not_the_exported_one() {
    let (a, b) = two_stores();
    a.sql(
        "INSERT INTO user_notice_mute(sender_kind,sender_id,scope) VALUES('agent','head','sender')",
    );
    take_over(
        &a,
        &b,
        CUT,
        BOX_B,
        "DELETE FROM user_notice_mute;
         INSERT INTO user_notice_mute(sender_kind,sender_id,scope) VALUES('agent','other','sender')",
    )
    .await;
    assert_eq!(mutes(&a), [mute("agent", "other", None, None)]);
    assert_eq!(mutes(&b), [mute("agent", "head", None, None)]);

    // What stayed doesn't keep the head from coming back.
    take_over(&b, &a, OTHER_CUT, BOX_A, "").await;
    assert_eq!(mutes(&a).len(), 2);
}
