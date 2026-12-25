use super::carried_content::{export, package};
use super::incoming::{receive, two_stores, Receiver};
use super::release::{release_request, BOX_A, BOX_B};
use super::vectors::{check_package_sample, NOTICE_MUTES};
use super::*;
use prefrontal_core_store::flow_instance::instance_flow_id;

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

    // Unmuting during the freeze doesn't reach the cut any more.
    let door = take_over(
        &a,
        &b,
        CUT,
        BOX_B,
        "UPDATE user_notice_mute SET until=6000 WHERE sender_id='head' AND prefix=''",
    )
    .await;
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
