//! Replays what Approvals serves for these cards and rows, recorded from its
//! own handlers.

use std::collections::BTreeSet;

use super::*;

fn sample(name: &str) -> Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/cingulate-module-card-v1")
        .join(name);
    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
}

fn members(value: &Value) -> BTreeSet<&str> {
    let object = value.as_object().unwrap();
    object.keys().map(String::as_str).collect()
}

#[tokio::test]
async fn our_filing_has_the_members_that_approvals_takes() {
    let computer = Computer::new("module-permissions-served-filing");
    computer
        .pass(vec![guard(json!([
            {"hook":"pre_user","ops":["replace"]},
            {"hook":"pre_tool","phase":"validate","ops":[],"tools":["bash"],"on_unavailable":"pass"},
        ]))])
        .await;
    let ours = &computer.approvals.filings()[0];
    let taken = &sample("filing.json")["params"];
    assert_eq!(members(ours), members(taken));
    for same in [
        "kind",
        "default",
        "on_expiry",
        "late_execution",
        "material_damage",
        "require_presence",
        "options",
        "target",
        "urgency",
    ] {
        assert_eq!(ours[same], taken[same], "{same}");
    }
    for fact in ours["facts"].as_array().unwrap() {
        assert_eq!(members(fact), BTreeSet::from(["label", "value"]));
    }
}

#[tokio::test]
async fn the_recorded_answers_are_read_as_what_they_are() {
    for (name, allowed, declined) in [
        ("phone-approval-requester-get-reply.json", true, false),
        ("paired-approval-requester-get-reply.json", true, false),
        ("desktop-approval-requester-get-reply.json", true, false),
        ("decline-requester-get-reply.json", false, true),
        ("replace-old-requester-get-reply.json", false, false),
        ("withdraw-withdraw-reply.json", false, false),
    ] {
        let computer = Computer::new("module-permissions-served-answers");
        let hooks = text(masks()).to_string();
        computer
            .store
            .save_module_hook_card(GUARD, "el_1", &hooks)
            .unwrap();
        *computer.approvals.cards.lock().unwrap() = vec![sample(name)["result"].clone()];
        computer.pass(vec![guard(masks())]).await;
        let row = computer.row();
        assert_eq!(row.allowed.is_some(), allowed, "{name}");
        assert_eq!(row.declined.is_some(), declined, "{name}");
        for answer in row.allowed.iter().chain(&row.declined) {
            assert_eq!(answer.at_ms, 11_000);
            assert_eq!(answer.hooks, hooks);
        }
        // A card that closed without an answer is asked again.
        let asks_again = !allowed && !declined;
        assert_eq!(row.card.is_some(), asks_again, "{name}");
    }
}

/// Approvals asks its provider with the row's id and passes the reply on.
#[tokio::test]
async fn the_recorded_removals_find_our_rows() {
    let recorded = sample("provider-list.json");
    let recorded_rows = &recorded["calls"][0]["reply"]["grants"];
    for (name, id) in [
        ("revoke-allow.json", ALLOW_ID),
        ("revoke-deny.json", DENY_ID),
    ] {
        let computer = Computer::new("module-permissions-served-removals");
        computer.pass(vec![guard(adds())]).await;
        computer.approvals.answer(card::ALLOW, true);
        computer.pass(vec![guard(adds())]).await;
        computer.pass(vec![guard(masks())]).await;
        computer.approvals.answer(card::DENY, false);
        computer.pass(vec![guard(masks())]).await;

        let rows = |params: &Value| list(&computer.store, &computer.state, params).unwrap();
        for call in recorded["calls"].as_array().unwrap() {
            let ours = rows(&call["request"]);
            let theirs = &call["reply"];
            assert_eq!(members(&ours), members(theirs));
            assert_eq!(
                ours["grants"].as_array().unwrap().len(),
                theirs["grants"].as_array().unwrap().len()
            );
        }
        let ours = rows(&json!({}));
        for (ours, theirs) in ours["grants"]
            .as_array()
            .unwrap()
            .iter()
            .zip(recorded_rows.as_array().unwrap())
        {
            assert!(members(ours).is_superset(&members(theirs)), "{ours}");
            assert_eq!(ours["module"], theirs["module"]);
            assert_eq!(ours["holder"]["kind"], theirs["holder"]["kind"]);
            assert_eq!(ours["holder"]["module_id"], theirs["holder"]["module_id"]);
            assert_eq!(ours.get("effect"), theirs.get("effect"));
            assert_eq!(ours["subject_label"], theirs["subject_label"]);
        }

        let removal = sample(name);
        let sent = removal["provider_calls"]
            .as_array()
            .unwrap()
            .iter()
            .find(|call| call["method"] == REVOKE)
            .unwrap();
        // An id is opaque to Approvals: it sends the one of the row it was given.
        let mut params = sent["params"].clone();
        assert_eq!(members(&params), BTreeSet::from(["id"]));
        params["id"] = json!(format!("{id}{GUARD}"));
        let reply = revoke(&computer.store, &computer.state, &params).unwrap();
        assert_eq!(reply, removal["reply"]);
        // The other row stays. Taking a yes away turns it into the no.
        let left = rows(&json!({}));
        let effects: Vec<_> = left["grants"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row.get("effect").is_some())
            .collect();
        assert_eq!(effects, [id == ALLOW_ID], "{left}");
    }
}
