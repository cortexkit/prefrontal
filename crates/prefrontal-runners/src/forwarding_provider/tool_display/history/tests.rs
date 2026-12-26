use super::*;
use crate::forwarding_provider::{ask_catalog_tool, shipped_pins};
use cortexkit_role_tool_provider::{call::ToolMajorPin, catalog::CatalogTool};
use std::collections::BTreeSet;

const FROZEN_ASK_PIN: &str =
    "tp2:ask:030bdd05068eadd2413204dcfc5498dd5ce6350a4bd6098cb2cda7a20bbbdd39:1";

const OCCIPITAL_REPORTED_PINS: &[&str] = &[
    "tp1:ask:e3ab43b4e51860203db2688a813d6bbf4d5a8b590b011c16aeb7117ecdaad087:1",
    "tp1:peer_send:dd43baf58f01ab56a10f4ae569ac00aef371725456daae31e4f0f53cb1dc5c9b:1",
    "tp1:ask:a7196294faa662ecca5ed170ab5645ac11a1d6c4ff1da24b00c75daaa72ea7c6:1",
    "tp1:peer_send:6b7aa77979e7b4c4ab4a75c5ad161a3ba54655470a84fe947c48f48d3292c73e:1",
    "tp1:room:37f1bfadc8c82398dbc1eca072145d07b210f988f6cc9bd2bb53504e2e3b3159:1",
    "tp1:board:18e07ce46b40e34fd1a74dd4cbd830cadc27c6befed6a17e5bb6c84291e2de07:1",
    "tp1:work:656bdd80b52a88b3799f1ba8eeaf490977a9c6560d31f036e67b56dcb6ef492d:1",
    "tp1:board:eaee64b764df1b4591f9f8fd0906e927f6dc9caae62aca428c479a85c9f131dd:1",
    "tp1:work:ed4b0c6fea3bbad541c5f2c83211d9d2e2c4b04d4254301a8311209b52b6e765:1",
    "tp1:work:da0a851c6475e182789391871cbfa4105a22c3c33172f737c38441c0a5b2eb1b:1",
    "tp1:work:725ab6c2930a7cb6b864fddf069c84040f16dcad471563b5719f70f9105ebada:1",
];

// Together with Occipital's reported pins, this is the append-only list. Keep
// every existing pin when adding a new catalog schema to views/history.json.
const OTHER_PUBLISHED_PINS: &[&str] = &[
    "tp1:work:fa8dbcb6125c2f893ebda5dc01372fb5fbd24244a2bf69406999e4bc773b6ff8:1",
    "tp1:work:a510284fd2cde74fc162d12be5149bb5e43038dab5bc2057da7c3771251ca1da:1",
    "tp1:work:0ef01bc524cc84bb441a761ca198ccb8e1ce339048ded70ff2c02f3f58f529ad:1",
    "tp1:work:5d622e8ac28e0af9df2622d47a47d639b6e57a4d5df12e5e0dde88ca0c23dcb0:1",
    "tp1:work:6af043a6ad6a6df5745ac0f07f9b4ead6c5aa1a4e16079bb23d5a4e7742232cd:1",
    "tp1:ask:030bdd05068eadd2413204dcfc5498dd5ce6350a4bd6098cb2cda7a20bbbdd39:1",
    "tp1:ask:59f71404a7805c902437657336bf911f29c4be7efff0deff9e182bb45788a29d:1",
    "tp1:ask:b7730c6ca14ebce88fb13624c3c4f71e327a47aa29838c1ddb4aef7152fd1e1b:1",
    "tp1:ask:95fbf787b28a290b7244d6b17f37b5c30ba45b401a2f604f57c589417ab2b2eb:1",
    "tp1:ask:9de1cd9fe6983522685b17060de8ec70f227eafd3cbdb4237191f498f3a673fc:1",
    "tp1:ask:7a2244dbcff350adf2dabad9f354f7cba5b9e5633477317c448810a0dc4526cb:1",
    "tp1:peer_send:86e79372ef12077dc820fbe672dd9b944d79bfbe49dd35df8887d74e8d32dcfa:1",
    "tp1:room:a4f504bc99cfb94cfaf9d92dd031a3dc059de7808a977be04f5886baa5332a0b:1",
    "tp1:room:51b9069a4695e361c45f20d8fbfc952e03ba00aebcb59d860255bd2d90869ef0:1",
    "tp1:board:7014abd236f8d2f56e0d9e2130effc70d6d898677f6f7da0aca78c0e1d7393e2:1",
    "tp1:board:eb6517089f7bca3f7c7ea4cea4c39e999f3f9a123928e40eb86c0e09bef89367:1",
    "tp1:peer_send:fd7251a7343b1b088bfa7dc3c1a8014b74a3083c4796b38b77f971772113e3ca:1",
    "tp1:room:db23b48c000f59ed70668b0e6a596a0b1f0ea2bc6cc291d236f0d3ca94c7067f:1",
    "tp1:room:d0d269063046949a4dcb26a0b7b1c7c6820573a89d9e28e169ed20a3b4f9e34a:1",
    "tp1:room:2155f71dc26f3d0165d74db6607bf5323c6bc268500408fd14c26c7da0793f8a:1",
    "tp1:board:fc01b6598a912f79a0374f458b9e4d747eb62a502b6cb803f1dcdf453d0c3826:1",
];

fn current_view_tools() -> impl Iterator<Item = CatalogTool> {
    crate::runner_head_tools::catalog_tools()
        .into_iter()
        .chain(crate::codemode_head::catalog_tools())
        .chain([ask_catalog_tool()])
        .filter(|tool| view_manifest(&tool.name).is_some())
}

fn missing_current_tp1(history_pins: &BTreeSet<String>) -> BTreeSet<String> {
    current_view_tools()
        .map(|tool| {
            SchemaPin::new(tool.name, tool.schema_digest, tool.semantics)
                .encode()
                .unwrap()
        })
        .filter(|pin| !history_pins.contains(pin))
        .collect()
}

#[test]
fn tool_views_history_keeps_every_pin_and_covers_the_current_catalog() {
    let pins: BTreeSet<_> = HISTORY.iter().map(Entry::tp1_pin).collect();
    let missing = missing_current_tp1(&pins);
    assert!(
        missing.is_empty(),
        "Add the current tp1 pins to views/history.json without removing any older pins: {missing:?}"
    );
    assert_eq!(pins.len(), HISTORY.len(), "duplicate tp1 view history pin");
    let published: BTreeSet<_> = OCCIPITAL_REPORTED_PINS
        .iter()
        .chain(OTHER_PUBLISHED_PINS)
        .map(|pin| (*pin).to_owned())
        .collect();
    assert_eq!(pins, published, "the published view pin list only grows");

    let mut frozen = BTreeMap::new();
    for entry in HISTORY.iter() {
        for (wire, view) in &entry.wire_overrides {
            let version = view.tool.version;
            let pin = ToolMajorPin::new(&entry.tool, &entry.schema_digest, version.major)
                .encode()
                .unwrap();
            assert_eq!(wire, &pin, "a frozen view must match its history entry");
            assert!(
                shipped_pins::contains_version(wire, version),
                "the frozen view for {wire} must use a shipped version"
            );
            assert!(frozen.insert(wire.as_str(), view).is_none(), "{wire}");
        }
    }
    for (wire, version) in shipped_pins::versioned_pins() {
        let VersionedSchemaPin::Tp2(pin) = VersionedSchemaPin::parse(wire).unwrap() else {
            panic!("shipped_pins.json versions must contain only tp2 pins");
        };
        if view_manifest(&pin.tool).is_some() || HISTORY.iter().any(|entry| entry.tool == pin.tool)
        {
            let wire_view = view(wire).unwrap_or_else(|| {
                panic!("Keep the schema for versioned view pin {wire} in views/history.json")
            });
            let tool: ViewTool = serde_json::from_value(wire_view["tool"].clone()).unwrap();
            let expected = frozen.get(wire).map_or(version, |frozen| {
                assert_eq!(wire_view["template_revision"], frozen.template_revision);
                frozen.tool.version
            });
            assert_eq!(tool.version, Some(expected), "{wire}");
            assert_eq!(tool.schema_pin().unwrap(), wire);
        }
    }
}

#[test]
fn tool_views_history_gate_detects_a_missing_current_pin() {
    let mut pins: BTreeSet<_> = HISTORY.iter().map(Entry::tp1_pin).collect();
    let worker_ask = ask_catalog_tool();
    let pin = SchemaPin::new(
        worker_ask.name,
        worker_ask.schema_digest,
        worker_ask.semantics,
    )
    .encode()
    .unwrap();
    assert!(pins.remove(&pin));
    assert_eq!(missing_current_tp1(&pins), BTreeSet::from([pin]));
}

#[test]
fn tool_views_answers_all_occipital_reported_pins_and_keeps_unknown_pins_unknown() {
    let unknown = format!("tp1:peer_send:{}:1", "0".repeat(64));
    let pins: Vec<_> = OCCIPITAL_REPORTED_PINS
        .iter()
        .copied()
        .chain([unknown.as_str()])
        .collect();
    let answer = super::super::answer_views(&json!({"pins": pins})).unwrap();
    assert_eq!(answer["views"][&unknown], "unknown");
    for pin in OCCIPITAL_REPORTED_PINS {
        let view: ViewManifest = serde_json::from_value(answer["views"][pin].clone())
            .unwrap_or_else(|err| panic!("{pin} did not answer a view: {err}"));
        assert_eq!(view.tool.unwrap().schema_pin().unwrap(), *pin);
        if matches!(pin.split(':').nth(1), Some("board" | "work")) {
            assert_eq!(view.template, json!({}), "{pin}");
        } else {
            assert_eq!(view.template["row"]["profile"], "tool_row", "{pin}");
            assert_eq!(view.template["page"]["profile"], "tool_page", "{pin}");
        }
    }
}

#[test]
fn tool_views_can_recover_a_retired_tp2_pin_only_if_it_shipped() {
    let entry = HISTORY
        .iter()
        .find(|entry| entry.tp1_pin() == OCCIPITAL_REPORTED_PINS[0])
        .unwrap();
    let version = ToolVersion::new(1, 0, 0);
    let pin = ToolMajorPin::new(&entry.tool, &entry.schema_digest, version.major)
        .encode()
        .unwrap();
    assert!(
        view(&pin).is_none(),
        "the legacy ask digest never shipped as tp2"
    );

    // Simulate the older schema having shipped before a subsequent schema change.
    let views = index(std::slice::from_ref(entry), [(pin.as_str(), version)]);
    let tool: ViewTool = serde_json::from_value(views[&pin]["tool"].clone()).unwrap();
    assert_eq!(tool.input_schema, entry.input_schema);
    assert_eq!(tool.version, Some(version));
    assert_eq!(tool.schema_pin().unwrap(), pin);
}

#[test]
fn room_views_keep_the_mute_header_only_on_schemas_with_mute() {
    let room = crate::runner_head_tools::catalog_tool("room").unwrap();
    let pin = room.schema_pin().encode().unwrap();
    let current = view(&pin).unwrap();
    assert_eq!(current["template_revision"], 7);
    assert!(!current["template"]["row"]["source"]
        .as_str()
        .unwrap()
        .contains("Muted a room"));

    for entry in HISTORY.iter().filter(|entry| entry.tool == "room") {
        let has_mute = entry.input_schema["properties"]["action"]["enum"]
            .as_array()
            .unwrap()
            .iter()
            .any(|value| value == "mute");
        let historical = view(&entry.tp1_pin()).unwrap();
        // Moving the templates to the catalog digest 91c70fc8 (each template's
        // `catalog.digest`) raised every room view to revision 6. The views
        // that serve the current room.json moved to 7 when the room 2.1.1
        // attest text reached the served tool definition; a saved view kept
        // in history stays at 6.
        let expected = if entry.view.is_some() { 6 } else { 7 };
        assert_eq!(historical["template_revision"], expected);
        assert_eq!(
            historical["template"]["row"]["source"]
                .as_str()
                .unwrap()
                .contains("Muted a room"),
            has_mute
        );
    }
}

#[test]
fn tool_views_history_schemas_recompute_and_manifests_pass_occipital_check() {
    let checker = std::env::var_os("OCCIPITAL_CHECK").filter(|binary| !binary.is_empty());
    let scratch = checker
        .as_ref()
        .map(|_| prefrontal_test_support::ScratchDir::new("occipital-view-history"));
    for entry in HISTORY.iter() {
        let pin = entry.tp1_pin();
        let wire_view = view(&pin).unwrap();
        let manifest: ViewManifest = serde_json::from_value(wire_view.clone()).unwrap();
        manifest.record_schema.validate().unwrap();
        let served = manifest.tool.unwrap();
        assert_eq!(served.input_schema, entry.input_schema, "{pin}");
        // ViewTool computes the digest with the same function the catalog uses.
        assert_eq!(served.schema_pin().unwrap(), pin);

        if let Some((binary, scratch)) = checker.as_ref().zip(scratch.as_ref()) {
            let file = scratch.path().join(format!("{}.json", entry.tool));
            let check = json!({"input_schema": served.input_schema, "view": wire_view});
            std::fs::write(&file, serde_json::to_vec(&check).unwrap()).unwrap();
            let output = std::process::Command::new(binary)
                .arg(file)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{pin}: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            println!("{pin}: occipital-check passed");
        }
    }
}

#[test]
fn tool_views_frozen_wire_matches_occipital_kept_ask_vector() {
    let kept = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/tool-views-ask-v1/tp2-030bdd05.json"
    ));
    let answer = super::super::answer_views(&json!({"pins": [FROZEN_ASK_PIN]})).unwrap();
    let body = &answer["views"][FROZEN_ASK_PIN];
    assert_eq!(body["template_revision"], 6);
    assert_eq!(body["tool"]["version"], "1.0.0");
    assert_eq!(
        format!("{}\n", serde_json::to_string_pretty(body).unwrap()),
        kept,
        "the published view must match Occipital's kept body exactly"
    );
}

#[test]
fn ask_tool_view_vectors_pin_every_published_ask_pin() {
    use sha2::Digest;
    use std::path::Path;

    // The exact `tool.views` bodies prefrontal serves for `ask`, pinned byte
    // for byte. The file name qualifies the 8-char schema-digest short with
    // the pin family because the same digest ships under both encodings.
    const DIRECTORY: &str = "../../test-vectors/tool-views-ask-v1";
    const UPDATE_VARIABLE: &str = "UPDATE_TOOL_VIEWS_ASK_VECTORS";

    // Every `ask` pin the publisher serves on this branch: each tp1 pin kept
    // in the view history, plus each versioned tp2 pin the shipped ledger
    // resolves to a history schema. This enumerates the same sources the
    // publishing index reads, so a new `ask` pin fails here until its vector
    // is recorded.
    let mut served: Vec<(String, String, Option<ToolVersion>)> = Vec::new();
    for entry in HISTORY.iter().filter(|entry| entry.tool == "ask") {
        let short = entry.schema_digest[..8].to_owned();
        served.push((entry.tp1_pin(), format!("tp1-{short}.json"), None));
    }
    for (wire, version) in shipped_pins::versioned_pins() {
        let Ok(VersionedSchemaPin::Tp2(pin)) = VersionedSchemaPin::parse(wire) else {
            continue;
        };
        if pin.tool != "ask" {
            continue;
        }
        assert!(
            view(wire).is_some(),
            "shipped ask pin {wire} must resolve to a view history schema"
        );
        let short = pin.schema_digest[..8].to_owned();
        served.push((wire.to_owned(), format!("tp2-{short}.json"), Some(version)));
    }
    served.sort_by(|left, right| left.1.cmp(&right.1));
    let mut files: Vec<&str> = served.iter().map(|(_, file, _)| file.as_str()).collect();
    files.sort();
    files.dedup();
    assert_eq!(
        files.len(),
        served.len(),
        "every served ask pin needs a distinct vector file: {served:?}"
    );

    // Build the bodies through the real publishing path: the served
    // `tool.views` answer over the history index.
    let wires: Vec<&str> = served.iter().map(|(pin, _, _)| pin.as_str()).collect();
    let answer = super::super::answer_views(&json!({"pins": wires})).unwrap();
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join(DIRECTORY);
    let update = std::env::var_os(UPDATE_VARIABLE).is_some();
    let mut sums = String::new();
    for (pin, file, expected_version) in &served {
        let body = &answer["views"][pin];
        assert!(
            body.is_object(),
            "{pin} must serve a view body, not \"unknown\""
        );
        let manifest: ViewManifest = serde_json::from_value(body.clone())
            .unwrap_or_else(|err| panic!("{pin} must decode as a view: {err}"));
        let served_tool = manifest
            .tool
            .as_ref()
            .expect("every served view names its tool");
        assert_eq!(served_tool.name, "ask", "{pin}");
        // The compat surface Occipital checks at an equal template_revision:
        // the record schema, the reads, the template and the whole tool
        // member. These asserts name the field a byte diff changed.
        assert_eq!(manifest.record_schema.name, "core.ask", "{pin}");
        let kept = pin.contains(":030bdd05");
        assert_eq!(
            manifest.record_schema.revision,
            if kept { 2 } else { 3 },
            "{pin}"
        );
        assert!(manifest.reads.is_empty(), "{pin}");
        // The current view shows who was asked; the saved view stays as it was.
        let revision = if kept { 6 } else { 8 };
        assert_eq!(manifest.template_revision, revision, "{pin}");
        // The served tool recomputes to the pin it was served under.
        assert_eq!(&served_tool.schema_pin().unwrap(), pin, "{pin}");
        let expected_version = if pin == FROZEN_ASK_PIN {
            Some(ToolVersion::new(1, 0, 0))
        } else {
            *expected_version
        };
        assert_eq!(served_tool.version, expected_version, "{pin}");
        // Canonical bytes: pretty JSON with sorted keys and a trailing
        // newline, the same form `shasum -a 256 -c SHA256SUMS` checks.
        let bytes = format!("{}\n", serde_json::to_string_pretty(body).unwrap()).into_bytes();
        // A frozen vector records the consumer's kept view, not today's output.
        if update && pin != FROZEN_ASK_PIN {
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join(file), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(directory.join(file)).unwrap(),
            bytes,
            "served ask view for {pin} differs from {file}; only unfrozen vectors may be regenerated with {UPDATE_VARIABLE}=1"
        );
        sums.push_str(&format!("{:x}  {file}\n", sha2::Sha256::digest(&bytes)));
    }
    if update {
        std::fs::write(directory.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
        sums,
        "SHA256SUMS must pin every served ask view vector"
    );
    let mut extra: Vec<String> = std::fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".json"))
        .collect();
    extra.sort();
    assert_eq!(
        extra, files,
        "the vector directory must hold exactly the served ask pins"
    );
}

// The tp2 pins the room 2.1.1 and peer_send 1.1.1 attest text shipped under.
// Their schema digests ignore description text, so the text edit kept the
// 2.1.0 and 1.1.0 pins.
const ATTEST_EDIT_PINS: &[(&str, ToolVersion)] = &[
    (
        "tp2:peer_send:fd7251a7343b1b088bfa7dc3c1a8014b74a3083c4796b38b77f971772113e3ca:1",
        ToolVersion::new(1, 1, 0),
    ),
    (
        "tp2:room:db23b48c000f59ed70668b0e6a596a0b1f0ea2bc6cc291d236f0d3ca94c7067f:2",
        ToolVersion::new(2, 1, 0),
    ),
];

// Description text the 1.1.0 and 2.1.0 views carried, which Occipital keeps
// at revision 6 for the pins above.
const ATTEST_BEFORE_EDIT: &str = "The user's exact words to show with this message: {\"ask\": \"<ask id>\"} for an answered ask, or {\"user_message\": {\"tag\": N}} for their chat message with tag N. To quote clarifications the user wrote on an ask, add \"entries\": [N, \u{2026}] with their numbers from ask(action=\"read\"); this also works on an ask not answered yet. Use it whenever the message relies on what the user said or approved; never paraphrase them as your authority. An entry that can't be verified refuses the whole send.";
const ROOM_INVITEES_BEFORE_EDIT: &str =
    "{agent} or {agent_id}, with optional display_name and role";

/// The view Occipital kept for one of the pins above before the attest text
/// edit: revision 6, the older version, and the older description text.
fn kept_before_attest_edit(
    pin: &str,
    version: ToolVersion,
) -> cortexkit_role_tool_provider::views::ViewManifest {
    let mut kept = view(pin).unwrap().clone();
    kept["template_revision"] = json!(6);
    kept["tool"]["version"] = json!(version);
    let schema = &mut kept["tool"]["input_schema"]["properties"];
    schema["attest"]["description"] = json!(ATTEST_BEFORE_EDIT);
    if pin.starts_with("tp2:room:") {
        schema["invitees"]["description"] = json!(ROOM_INVITEES_BEFORE_EDIT);
    }
    serde_json::from_value(kept).unwrap()
}

#[test]
fn attest_text_views_replace_the_view_occipital_kept_at_revision_6() {
    use cortexkit_role_tool_provider::views::{ViewChange, ViewManifest as ProviderView};
    for &(pin, kept_version) in ATTEST_EDIT_PINS {
        let kept = kept_before_attest_edit(pin, kept_version);
        let served: ProviderView = serde_json::from_value(view(pin).unwrap().clone()).unwrap();
        let tool = served.tool.as_ref().unwrap();
        assert!(tool.version > Some(kept_version), "{pin}");
        assert_ne!(
            tool.input_schema,
            kept.tool.as_ref().unwrap().input_schema,
            "{pin}: the served definition carries the newer description text"
        );
        assert!(served.template_revision > kept.template_revision, "{pin}");
        assert_eq!(
            served.compare_with_kept(&kept),
            ViewChange::NewerTemplate,
            "{pin}: a consumer holding the revision 6 view must take the served one"
        );

        // The two ways this pin was or could have been served, both refused:
        // the newer tool at the kept revision, and a higher revision whose
        // newer version still carries the kept input schema.
        let mut same_revision = served.clone();
        same_revision.template_revision = kept.template_revision;
        assert_eq!(
            same_revision.compare_with_kept(&kept),
            ViewChange::Conflict,
            "{pin}"
        );
        let mut stale_schema = served.clone();
        stale_schema.tool.as_mut().unwrap().input_schema =
            kept.tool.as_ref().unwrap().input_schema.clone();
        assert_eq!(
            stale_schema.compare_with_kept(&kept),
            ViewChange::Conflict,
            "{pin}"
        );
    }
}

#[test]
fn current_catalog_tools_serve_their_exact_definition() {
    // A tool's description text and version can change while its schema
    // digest, and so its pin, stays the same. The view must then carry the
    // new definition, and a consumer takes it only at a higher revision.
    let frozen: BTreeSet<&str> = HISTORY
        .iter()
        .flat_map(|entry| entry.wire_overrides.keys().map(String::as_str))
        .collect();
    for tool in current_view_tools() {
        let pin = tool.schema_pin().encode().unwrap();
        if frozen.contains(pin.as_str()) {
            continue;
        }
        let served = view(&pin).unwrap_or_else(|| panic!("{pin} serves no view"));
        assert_eq!(
            served["tool"],
            json!(ViewTool::from(&tool)),
            "{pin}: copy the current input_schema into views/history.json and raise the template_revision of views/{}.json",
            tool.name
        );
    }
}

// Every served view with the revision it is served at and a digest of its
// body. A consumer keeps a view and replaces it only at a higher
// template_revision, so a served body may change only with a higher revision.
const SERVED_REVISIONS: &str = "../prefrontal-core-module/views/served_revisions.json";
const SERVED_REVISIONS_UPDATE: &str = "UPDATE_TOOL_VIEW_REVISIONS";

#[derive(Clone, Debug, PartialEq, serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ServedRevision {
    template_revision: u64,
    sha256: String,
}

fn served_revision(body: &Value) -> ServedRevision {
    use sha2::Digest;
    ServedRevision {
        template_revision: body["template_revision"].as_u64().unwrap_or(0),
        sha256: format!(
            "{:x}",
            sha2::Sha256::digest(serde_json::to_vec(body).unwrap())
        ),
    }
}

/// Pins whose served body differs from the recorded one without a higher
/// template revision. A consumer that kept the recorded view refuses them.
fn unraised_changes(
    recorded: &BTreeMap<String, ServedRevision>,
    served: &BTreeMap<String, ServedRevision>,
) -> Vec<String> {
    served
        .iter()
        .filter_map(|(pin, now)| {
            let before = recorded.get(pin)?;
            (now.sha256 != before.sha256 && now.template_revision <= before.template_revision).then(
                || {
                    format!(
                        "{pin}: served at revision {}, recorded at {}",
                        now.template_revision, before.template_revision
                    )
                },
            )
        })
        .collect()
}

#[test]
fn served_views_change_only_with_a_higher_template_revision() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(SERVED_REVISIONS);
    let read_recorded = || -> BTreeMap<String, ServedRevision> {
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap()
    };
    let recorded = read_recorded();
    let served: BTreeMap<String, ServedRevision> = VIEWS
        .iter()
        .map(|(pin, body)| (pin.clone(), served_revision(body)))
        .collect();
    let unraised = unraised_changes(&recorded, &served);
    // Checked before any update, so regenerating the record can't accept a
    // changed view at the revision a consumer already keeps.
    assert!(
        unraised.is_empty(),
        "these views changed without a higher template_revision; raise it, or keep the old view for the wire in views/history.json: {unraised:?}"
    );
    if std::env::var_os(SERVED_REVISIONS_UPDATE).is_some() {
        let text = format!("{}\n", serde_json::to_string_pretty(&served).unwrap());
        std::fs::write(&path, text).unwrap();
    }
    assert_eq!(
        served,
        read_recorded(),
        "record the served views with {SERVED_REVISIONS_UPDATE}=1; it refuses a change at an unchanged revision"
    );
}

#[test]
fn served_view_revision_gate_flags_a_tool_change_at_the_kept_revision() {
    // The attest text edit served peer_send 1.1.1 under the pin that served
    // 1.1.0, still at revision 6.
    let (pin, kept_version) = ATTEST_EDIT_PINS[0];
    let mut kept = view(pin).unwrap().clone();
    kept["template_revision"] = json!(6);
    kept["tool"]["version"] = json!(kept_version);
    let recorded = BTreeMap::from([(pin.to_owned(), served_revision(&kept))]);

    let mut same_revision = view(pin).unwrap().clone();
    same_revision["template_revision"] = json!(6);
    let flagged = unraised_changes(
        &recorded,
        &BTreeMap::from([(pin.to_owned(), served_revision(&same_revision))]),
    );
    assert_eq!(flagged.len(), 1, "{flagged:?}");

    let raised = BTreeMap::from([(pin.to_owned(), served_revision(view(pin).unwrap()))]);
    assert!(unraised_changes(&recorded, &raised).is_empty());
    assert!(unraised_changes(&recorded, &recorded.clone()).is_empty());
}

#[test]
fn the_parsed_history_and_its_views_are_in_the_memory_report() {
    assert!(view("no such pin").is_none());
    let rows = prefrontal_core::held_memory::HeldReport::of_process().into_rows();
    for (name, entries) in [
        ("tool_views.history", HISTORY.len()),
        ("tool_views.by_pin", VIEWS.len()),
    ] {
        let row = rows.iter().find(|row| row.name == name).unwrap();
        println!("{row:?}");
        assert_eq!(row.entries, entries);
        assert!(row.bytes > entries * 500, "{row:?}");
    }
}
