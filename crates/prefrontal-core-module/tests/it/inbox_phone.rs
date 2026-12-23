//! User-layer controls use real DND transactions; only route admission is
//! supplied here. The management-route and watch tests live in phone_watch.rs.

use prefrontal_core_module::inbox::phone::{dispatch, dispatch_operator, operations, status};
use prefrontal_core_store::{
    dev_descriptor,
    inbox::{DndLayerKey, DndRefusal, MoveHoldOwner},
    open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};

const NOW: i64 = 1_000_000;

struct Fixture {
    store: AlfonsoCoreStore,
    _dir: ScratchDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-phone");
        let path = dir.join("store.sqlite");
        let store = open_migrated_for_tests(&dev_descriptor("inbox-phone", path.to_string_lossy()))
            .unwrap();
        let conn = Connection::open(path).unwrap();
        conn.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('test-machine','local','local')", []).unwrap();
        for (agent, role) in [("a", "head"), ("b", "head"), ("hiree", "hiree")] {
            conn.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
                VALUES(?1,?1,'fixture',?2,?1,'test-machine','pi','{}',1,'live',1,1)", params![agent, role]).unwrap();
        }
        Self { store, _dir: dir }
    }

    fn call(&self, method: &str, params: Value) -> Value {
        dispatch(method, params, &self.store, true, NOW).unwrap()
    }

    fn row(&self, agent: &str) -> Value {
        serde_json::to_value(status(&self.store.inbox_dnd_layers().unwrap(), agent)).unwrap()
    }
}

#[test]
fn user_scopes_set_replace_and_clear_only_their_own_layer() {
    let f = Fixture::new();
    f.store
        .inbox_dnd_set(&DndLayerKey::AgentSelf("a".into()), NOW + 300, NOW)
        .unwrap()
        .unwrap();
    assert_eq!(
        f.call(
            "dnd.set",
            json!({"scope":{"kind":"fleet"},"until_ms":NOW+100})
        ),
        json!({"ok":true,"replaced_until_ms":null})
    );
    f.call(
        "dnd.set",
        json!({"scope":{"kind":"agent","agent_id":"a"},"until_ms":NOW+200}),
    );
    assert_eq!(
        f.row("a"),
        json!({"dnd_until_ms":NOW+300,"dnd_layers":[
            {"layer":"user_fleet","until_ms":NOW+100},
            {"layer":"user_agent","until_ms":NOW+200},
            {"layer":"agent_self","until_ms":NOW+300}
        ]})
    );
    assert_eq!(f.row("b")["dnd_layers"].as_array().unwrap().len(), 1);
    assert_eq!(
        f.call(
            "dnd.set",
            json!({"scope":{"kind":"fleet"},"until_ms":NOW+500})
        )["replaced_until_ms"],
        NOW + 100
    );
    assert_eq!(f.row("a")["dnd_until_ms"], NOW + 500);
    assert_eq!(
        f.call("dnd.clear", json!({"scope":{"kind":"fleet"}})),
        json!({"ok":true,"cleared":true})
    );
    f.call(
        "dnd.clear",
        json!({"scope":{"kind":"agent","agent_id":"a"}}),
    );
    assert_eq!(
        f.row("a"),
        json!({"dnd_until_ms":NOW+300,"dnd_layers":[{"layer":"agent_self","until_ms":NOW+300}]})
    );
    assert_eq!(f.row("b"), json!({}));
    assert_eq!(
        f.call("dnd.clear", json!({"scope":{"kind":"fleet"}}))["cleared"],
        false
    );
}

#[test]
fn person_can_replace_indefinite_dnd_without_a_previous_deadline() {
    let f = Fixture::new();
    let set = |params, now| {
        dispatch_operator(
            "dnd.set",
            params,
            &f.store,
            true,
            Some(MoveHoldOwner::Person),
            now,
        )
        .unwrap()
    };
    assert_eq!(
        set(json!({"scope":{"kind":"fleet"}}), NOW),
        json!({"ok":true,"replaced_until_ms":null})
    );
    f.store.inbox_dnd_commit_expiries(NOW + 1).unwrap();
    assert_eq!(f.row("a"), json!({"dnd_layers":[{"layer":"user_fleet"}]}));
    assert_eq!(
        set(
            json!({"scope":{"kind":"fleet"},"until_ms":NOW+100}),
            NOW + 1
        ),
        json!({"ok":true,"replaced_until_ms":null})
    );
    assert_eq!(f.row("a")["dnd_until_ms"], NOW + 100);
}

#[test]
fn non_users_cannot_set_or_clear_even_with_spoofed_principal_fields() {
    let f = Fixture::new();
    f.call(
        "dnd.set",
        json!({"scope":{"kind":"fleet"},"until_ms":NOW+100}),
    );
    let before = f.store.inbox_dnd_layers().unwrap();
    for method in ["dnd.set", "dnd.clear"] {
        for scope in [
            json!({"kind":"fleet"}),
            json!({"kind":"agent","agent_id":"a"}),
        ] {
            let error = dispatch(
                method,
                json!({"scope":scope,"until_ms":NOW+200,"user":true,"principal":"user"}),
                &f.store,
                false,
                NOW,
            )
            .unwrap_err();
            assert_eq!(error.code, "operator_required");
            assert_eq!(f.store.inbox_dnd_layers().unwrap(), before);
        }
    }
}

#[test]
fn malformed_scopes_and_deadlines_cannot_reach_an_agent_self_layer() {
    let f = Fixture::new();
    let agent_self = DndLayerKey::AgentSelf("a".into());
    assert_eq!(
        f.store
            .inbox_dnd_set_for(&agent_self, None, NOW, MoveHoldOwner::Person)
            .unwrap(),
        Err(DndRefusal::MissingDeadline)
    );
    f.store
        .inbox_dnd_set(&agent_self, NOW + 300, NOW)
        .unwrap()
        .unwrap();
    let before = f.store.inbox_dnd_layers().unwrap();
    for scope in [
        json!({"kind":"agent_self","agent_id":"a"}),
        json!({"kind":"fleet","layer":"agent_self"}),
        json!({"kind":"agent","agent_id":"a","layer":"agent_self"}),
        json!({"kind":"agent"}),
        json!({"kind":"agent","agent_id":" "}),
    ] {
        for method in ["dnd.set", "dnd.clear"] {
            let mut params = json!({"scope":scope});
            if method == "dnd.set" {
                params["until_ms"] = json!(NOW + 100);
            }
            assert_eq!(
                dispatch(method, params, &f.store, true, NOW)
                    .unwrap_err()
                    .code,
                "invalid_request"
            );
        }
    }
    for until in [
        Value::Null,
        json!("100"),
        json!(1.5),
        json!(NOW),
        json!(NOW - 1),
    ] {
        assert!(dispatch(
            "dnd.set",
            json!({"scope":{"kind":"fleet"},"until_ms":until}),
            &f.store,
            true,
            NOW
        )
        .is_err());
    }
    assert_eq!(
        dispatch(
            "dnd.set",
            json!({"scope":{"kind":"agent","agent_id":"missing"},"until_ms":NOW+100}),
            &f.store,
            true,
            NOW
        )
        .unwrap_err()
        .code,
        "unknown_head"
    );
    assert_eq!(f.store.inbox_dnd_layers().unwrap(), before);
    f.call(
        "dnd.set",
        json!({"scope":{"kind":"agent","agent_id":"hiree"},"until_ms":NOW+100}),
    );
    assert_eq!(f.row("hiree")["dnd_until_ms"], NOW + 100);
    assert_eq!(operations().len(), 2);
}

#[test]
fn projection_changes_only_after_the_expiry_write_and_uses_the_latest_layer() {
    let f = Fixture::new();
    f.call(
        "dnd.set",
        json!({"scope":{"kind":"fleet"},"until_ms":NOW+100}),
    );
    f.call(
        "dnd.set",
        json!({"scope":{"kind":"agent","agent_id":"a"},"until_ms":NOW+200}),
    );
    f.store.inbox_dnd_commit_expiries(NOW + 100).unwrap();
    assert_eq!(
        f.row("a"),
        json!({"dnd_until_ms":NOW+200,"dnd_layers":[{"layer":"user_agent","until_ms":NOW+200}]})
    );
    assert_eq!(f.row("b"), json!({}));
    f.store.inbox_dnd_commit_expiries(NOW + 200).unwrap();
    assert_eq!(f.row("a"), json!({}));
}

#[test]
fn ckios_refusal_samples_match_real_handler() {
    let f = Fixture::new();
    // Use the sample set's normalized clock for reproducible request deadlines.
    let now = 1_700_000_000_000_i64;
    let mut root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/agent-dnd-v1");
    let write = std::env::var("DND_PHONE_WRITE_REFUSAL_VECTORS").as_deref() == Ok("1");
    if write {
        if let Some(output) = std::env::var_os("DND_PHONE_REFUSAL_VECTOR_DIR") {
            root = std::path::PathBuf::from(output);
            std::fs::create_dir_all(&root).unwrap();
        }
    }
    for (file, method, params, user, code) in [
        (
            "refused-until-not-in-future.json",
            "dnd.set",
            json!({"scope":{"kind":"fleet"},"until_ms":now}),
            true,
            "until_not_in_future",
        ),
        (
            "refused-unknown-head.json",
            "dnd.set",
            json!({"scope":{"kind":"agent","agent_id":"missing"},"until_ms":now+60_000}),
            true,
            "unknown_head",
        ),
        (
            "refused-blank-agent.json",
            "dnd.set",
            json!({"scope":{"kind":"agent","agent_id":""},"until_ms":now+60_000}),
            true,
            "invalid_request",
        ),
        (
            "refused-unknown-scope-kind.json",
            "dnd.set",
            json!({"scope":{"kind":"agent_self"},"until_ms":now+60_000}),
            true,
            "invalid_request",
        ),
        (
            "refused-not-operator.json",
            "dnd.clear",
            json!({"scope":{"kind":"fleet"}}),
            false,
            "operator_required",
        ),
        (
            "refused-person-route-required.json",
            "dnd.set",
            json!({"scope":{"kind":"agent_move","agent_id":"a"}}),
            true,
            "person_route_required",
        ),
    ] {
        let error = dispatch(method, params.clone(), &f.store, user, now).unwrap_err();
        assert_eq!(error.code, code, "{file}");
        let sample = json!({
            "request": {"method": method, "params": params},
            "frame": "error",
            "reply": {"code": error.code, "message": error.message},
        });
        let bytes = format!("{}\n", serde_json::to_string(&sample).unwrap()).into_bytes();
        let path = root.join(file);
        if write {
            std::fs::write(&path, &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display())),
            bytes,
            "{file} drifted from the handler; regenerate with DND_PHONE_WRITE_REFUSAL_VECTORS=1"
        );
    }
    assert!(f.store.inbox_dnd_layers().unwrap().is_empty());
}

#[test]
fn ckios_samples_have_a_complete_checksum_manifest() {
    use sha2::{Digest, Sha256};
    use std::{collections::BTreeSet, path::PathBuf};
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/agent-dnd-v1");
    let expected: BTreeSet<_> = [
        "set-fleet.json",
        "set-agent.json",
        "clear-agent.json",
        "fleet-three-layers-active.json",
        "watch-partial-expiry.json",
        "watch-agent-self-remains.json",
        "watch-full-expiry.json",
        "refused-until-not-in-future.json",
        "refused-unknown-head.json",
        "refused-blank-agent.json",
        "refused-unknown-scope-kind.json",
        "refused-not-operator.json",
        "refused-person-route-required.json",
        "person-hold.json",
        "restart-hold.json",
        "restart-clear.json",
        "restart-clear-no-claim.json",
        "person-clear.json",
        "person-wake-move-remains.json",
        "fleet-person-hold.json",
        "fleet-restart-hold.json",
        "fleet-restart-clear.json",
        "fleet-person-clear.json",
        "set-agent-indefinite.json",
        "set-fleet-indefinite.json",
        "fleet-user-layers-indefinite.json",
        "refused-user-dnd-person-route-required.json",
        "clear-fleet-indefinite.json",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let mut listed = BTreeSet::new();
    for line in std::fs::read_to_string(root.join("SHA256SUMS"))
        .unwrap()
        .lines()
    {
        let (digest, file) = line.split_once("  ").unwrap();
        assert!(listed.insert(file.to_owned()), "duplicate checksum: {file}");
        let bytes = std::fs::read(root.join(file)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{file}");
        assert!(serde_json::from_slice::<Value>(&bytes).unwrap().is_object());
    }
    assert_eq!(listed, expected);
}
