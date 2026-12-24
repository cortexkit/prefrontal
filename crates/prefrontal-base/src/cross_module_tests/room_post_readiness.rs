use crate::wake_external_events::room_posts::fixture::*;
use cortexkit_role_agent_inbox::post::Attention;
use std::sync::Arc;

#[test]
fn addressed_post_wakes_despite_a_persisted_room_mute() {
    use crate::inbox::scheduler::{FamilyReadiness, Readiness};
    let (test, _, member) = audit_fixture("retired-mute");
    // Simulate a member row written before room muting was removed.
    let connection = rusqlite::Connection::open(test.root.join("core.sqlite")).unwrap();
    assert_eq!(
        connection
            .execute(
                "UPDATE room_members SET muted_until=?1 WHERE room_id='audit-room' AND agent_id=?2",
                rusqlite::params![at(18, 0), member.agent_id],
            )
            .unwrap(),
        1
    );
    let event = post(
        &test,
        "audit-room",
        "chair",
        "@MEMBER normal",
        None,
        false,
        at(10, 0),
    );
    let items = inbox_items(&test, &member.agent_id);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].notice.attention, Attention::Wake);
    let readiness =
        crate::inbox::family_f::OperationalReadiness::new(Arc::clone(&test.store), Arc::default());
    assert_eq!(readiness.readiness(&items[0], at(10, 1)), Readiness::Ready);
    let claim =
        claim_inbox(&test, &member.agent_id, at(10, 1)).expect("the addressed post wakes now");
    assert_eq!(snapshot_seqs(&claim), vec![event.seq]);
}
