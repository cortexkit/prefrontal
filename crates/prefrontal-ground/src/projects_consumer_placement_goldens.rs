use super::*;
use sha2::{Digest, Sha256};

/// Reader check for Entorhinal's `project-computers-v1` and paired-app-actions
/// v1.1 (`project-placement-v1.1`) served vectors.
///
/// Prefrontal's only reader in this reply family is the `enumerate` project
/// registry replica decoder: `decode_enumerate_envelope` /
/// `classify_enumerate` / `validate_enumerate`, fed by
/// `LazyProjectsConsumer::enumerate_registry` through
/// `SharedProjectsConsumer::enumerate` into `refresh_agent_placement`, which
/// persists the placement via `replace_agent_placement_from_census` (read back
/// through `agent_placement_snapshot`, `stored_agent_placement` and
/// `placement_enumeration`). Prefrontal never sends `project.computers`,
/// `register`, `assign_workspace` or `set_workspace_root` to the projects
/// registry and has no wire decoder for their replies (the `register` in
/// `entorhinal_sessions` targets the session service, and the callosum
/// provider `Inventory::computers` is an unrelated phone inventory), so every
/// success reply below must fail closed as `Decode`: no roots, rootless flag,
/// workspace or project id may leak out of a foreign op shape. Each refusal
/// must map through the decoder's real refusal path to `AuthorityError`, so
/// an unfamiliar code never becomes a positive project answer.
#[test]
fn entorhinal_project_computers_and_placement_samples_decode() {
    let computers = [
        (
            include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-project-computers-v1/fleet.json"),
            "ed901707a64f142be9f8e767df550fbf5a22824985abb7a1191f6f2664691c7e",
        ),
        (
            include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-project-computers-v1/old-member.json"),
            "53cf4ea17142815ab5d8c546249d5559cf231dacb786fe6bcc98ffbffc39eb31",
        ),
        (
            include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-project-computers-v1/sharing-disabled.json"),
            "b30ca703431e4ca35c0ee260ed17546dae1091b45e0730c5fc2e8112087dc597",
        ),
    ];
    let placement = [
        (
            include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-paired-app-actions-v1/project-placement-v1.1.json"),
            "191613b695d10a57a0b904ed2aa95c0ba569187568007ddb5fceaf17a977280c",
        ),
        (
            include_str!("../../prefrontal-core-module/tests/fixtures/entorhinal-paired-app-actions-v1/project-placement-refusals-v1.1.json"),
            "16f5aea2df5684c06d5bcd98d31188613aa6c6584d630649007620398338f9ce",
        ),
    ];
    for (bytes, digest) in computers.iter().chain(placement.iter()) {
        assert_eq!(format!("{:x}", Sha256::digest(bytes.as_bytes())), *digest);
    }

    // `project.computers` success replies describe per-computer root keys and
    // unkeyed folders, not the enumerate census: the fleet file shares a keyed
    // project across two computers, mixes keyed and unkeyed folders, and lists
    // workspaces on one or two computers, while the other files cover the
    // empty read and the unnamed single-computer folder. None of them carries
    // the census members the decoder requires, so each must fail closed.
    let mut computer_records = 0;
    for bytes in computers.map(|(bytes, _)| bytes) {
        let records: Value = serde_json::from_str(bytes).unwrap();
        for record in records.as_array().unwrap() {
            assert_eq!(record["op"], "project.computers");
            assert_eq!(
                decode_enumerate_envelope(record["reply"].clone()),
                Err(UnavailableCause::Decode)
            );
            computer_records += 1;
        }
    }
    assert_eq!(computer_records, 3);

    // `register`, `assign_workspace` and `set_workspace_root` success replies
    // report roots, the rootless flag, workspace ids and project ids for the
    // paired-desktop flow, in an op shape prefrontal never reads. The decoder
    // must not mistake them for a census either.
    let replies: Value = serde_json::from_str(placement[0].0).unwrap();
    let records = replies.as_array().unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| record["op"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "register",
            "register",
            "assign_workspace",
            "set_workspace_root",
            "set_workspace_root",
            "assign_workspace",
        ]
    );
    // The registry reports the rootless project with no roots and the placed
    // project with its workspace; pin those values so a silent sample change
    // that reshapes placement reads fails in this pinning test instead of
    // surfacing as a changed roster.
    assert_eq!(replies[1]["reply"]["result"]["rootless"], true);
    assert_eq!(replies[1]["reply"]["result"]["roots"], json!([]));
    assert_eq!(
        replies[2]["reply"]["result"]["workspaceId"],
        json!("wk-garden")
    );
    for record in records {
        assert_eq!(
            decode_enumerate_envelope(record["reply"].clone()),
            Err(UnavailableCause::Decode)
        );
    }

    // The paired-desktop refusals carry the codes the operator flow surfaces.
    // Each must decode through the refusal path to the generic authority
    // error, preserving the code without minting an identity answer.
    let refusals: Value = serde_json::from_str(placement[1].0).unwrap();
    let records = refusals.as_array().unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| record["reply"]["code"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "operator_declined",
            "operator_presence_unavailable",
            "write_not_permitted",
        ]
    );
    assert_eq!(refusals[1]["reply"]["detail"]["reason"], json!("no_key"));
    for record in records {
        assert_eq!(record["op"], "register");
        assert_eq!(
            decode_enumerate_envelope(record["reply"].clone()),
            Err(UnavailableCause::AuthorityError)
        );
    }
}
