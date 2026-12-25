//! What a move does to the list of sealed parts that Agents and Projects has,
//! and what that list decides about a move.

use super::*;
use crate::sealed_part_registration::KeptPart;

impl Computer {
    /// The lists that have to go out, whatever pause they are in.
    fn to_register(&self) -> Vec<(String, Vec<KeptPart>)> {
        self.store
            .sealed_parts_to_register(i64::MAX)
            .unwrap()
            .into_iter()
            .map(|work| (work.agent_id, work.parts.unwrap()))
            .collect()
    }

    fn register(&self) {
        for (agent, parts) in self.to_register() {
            self.store
                .record_sealed_parts_registered(&agent, &parts)
                .unwrap();
        }
    }

    fn prepare(&self, cut: &str, registry_takes_parts: bool) -> PrepareSource {
        let request = json!({ "cut": cut });
        let store = &self.store;
        if registry_takes_parts {
            store.begin_agent_move_with_registered_parts(HEAD, cut, &json!([]), &request, 100)
        } else {
            store.begin_agent_move(HEAD, cut, &json!([]), &request, 100)
        }
        .unwrap()
    }
}

fn list(locators: &[&str]) -> Vec<(String, Vec<KeptPart>)> {
    let part = |locator: &&str| KeptPart {
        store: "thalamus-harness".into(),
        locator: (*locator).into(),
    };
    vec![(HEAD.into(), locators.iter().map(part).collect())]
}

#[test]
fn an_arrival_sends_the_list_again_and_a_source_release_sends_nothing() {
    for end in [End::Moved, End::Archived] {
        let a = switched_once();
        assert_eq!(a.to_register(), list(&["old"]));
        a.register();
        assert!(a.to_register().is_empty());

        let there = a.export(FIRST_CUT);
        a.release(FIRST_CUT, end, 110);
        for locator in a.due(1_000).1 {
            assert!(a
                .store
                .finish_history_part_release(&part(&locator), "released", 111)
                .unwrap());
        }
        assert!(a.to_register().is_empty());

        let b = computer("b");
        let content = b.stage(&there, "/b");
        assert!(b.to_register().is_empty());
        b.activate(&there.0, &content);
        assert_eq!(b.to_register(), list(&["old"]));
        b.register();

        // Back home, where the same list was confirmed before.
        let back = b.export(SECOND_CUT);
        a.receive(&back, "/a-again");
        assert_eq!(a.to_register(), list(&["old"]));
    }
}

#[test]
fn a_refusal_while_the_fonso_was_away_ends_with_its_arrival() {
    let a = switched_once();
    let there = a.export(FIRST_CUT);
    a.release(FIRST_CUT, End::Moved, 110);
    let b = computer("b");
    b.receive(&there, "/b");
    a.store
        .record_sealed_parts_refused(HEAD, &list(&["old"])[0].1, "agent_held_elsewhere")
        .unwrap();
    a.receive(&b.export(SECOND_CUT), "/a-again");
    assert_eq!(a.to_register(), list(&["old"]));
}

#[test]
fn a_move_waits_until_exactly_todays_list_is_confirmed() {
    let refused = |answer| matches!(answer, PrepareSource::SealedHistory);
    let a = switched_once();
    assert!(refused(a.prepare(FIRST_CUT, true)));
    a.register();
    assert!(refused(a.prepare(FIRST_CUT, false)));

    a.switch("switch-again", SES_B, SES_C, Some(&["old", "new"]), 30);
    assert!(refused(a.prepare(FIRST_CUT, true)));
    // The answer to the longer list is lost.
    a.store
        .defer_sealed_parts_registration(HEAD, "timeout", 1)
        .unwrap();
    assert!(refused(a.prepare(FIRST_CUT, true)));
    a.register();
    assert!(matches!(
        a.prepare(FIRST_CUT, true),
        PrepareSource::Frozen(_)
    ));
}

/// The package names only the Fonso's own switches, so the next computer
/// couldn't find the parts of an agent that was merged into it.
#[test]
fn the_parts_of_a_merged_agent_are_registered_but_keep_the_fonso_here() {
    let a = switched_once();
    a.switch("switch-theirs", SES_B, SES_C, Some(&["theirs"]), 30);
    a.sql(
        "UPDATE runner_head_harness_switch SET agent_id='other' WHERE switch_id='switch-theirs';
         UPDATE agent_identity_replica_agent SET terminal_reason='merged',terminal_at_ms=31,
            merged_into_agent_id='head' WHERE agent_id='other';",
    );
    assert_eq!(a.to_register(), list(&["old", "theirs"]));
    a.register();
    assert!(a.to_register().is_empty());
    assert!(matches!(
        a.prepare(FIRST_CUT, true),
        PrepareSource::SealedHistory
    ));
}
